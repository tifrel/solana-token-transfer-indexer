//! Maps full `getBlock` JSON entries to the live decoder's protobuf input.
//! Mirrors `vote: false`, `failed: false`, and `accountInclude` with `matchMints`:
//! https://www.helius.dev/docs/laserstream/mint-filtering

use helius_laserstream::{
    grpc::{SubscribeUpdateTransaction, SubscribeUpdateTransactionInfo},
    solana::storage::confirmed_block::{
        CompiledInstruction, InnerInstruction, InnerInstructions, Message, TokenBalance,
        Transaction, TransactionStatusMeta,
    },
};
use serde::Deserialize;
use serde_json::Value;

use crate::Result;

const VOTE_PROGRAM: &str = "Vote111111111111111111111111111111111111111";

/// The full transaction list must be enumerated before filtering to retain block indexes.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RpcBlock {
    pub transactions: Vec<RpcTransaction>,
}

/// One full transaction entry from `getBlock` with `encoding: "json"`.
#[derive(Deserialize)]
pub struct RpcTransaction {
    transaction: RpcTransactionBody,
    meta: Option<RpcMeta>,
    version: Value,
}

#[derive(Deserialize)]
struct RpcTransactionBody {
    signatures: Vec<String>,
    message: RpcMessage,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RpcMessage {
    account_keys: Vec<String>,
    instructions: Vec<RpcInstruction>,
    #[serde(default)]
    address_table_lookups: Vec<RpcLookup>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RpcLookup {
    writable_indexes: Vec<u8>,
    readonly_indexes: Vec<u8>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RpcInstruction {
    program_id_index: u32,
    accounts: Vec<u8>,
    data: String,
    stack_height: Option<u32>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RpcMeta {
    err: Value,
    inner_instructions: Option<Vec<RpcInnerInstructions>>,
    pre_token_balances: Option<Vec<RpcTokenBalance>>,
    post_token_balances: Option<Vec<RpcTokenBalance>>,
    loaded_addresses: Option<RpcLoadedAddresses>,
}

#[derive(Deserialize)]
struct RpcInnerInstructions {
    index: u32,
    instructions: Vec<RpcInstruction>,
}

#[derive(Default, Deserialize)]
struct RpcLoadedAddresses {
    writable: Vec<String>,
    readonly: Vec<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RpcTokenBalance {
    account_index: u32,
    mint: String,
    owner: Option<String>,
    program_id: Option<String>,
}

/// Filter a finalized entry, then normalize only the fields used by `extract_transfers`.
/// `transaction_index` is the entry's index in the unfiltered block, not the match count.
pub fn transaction_update(
    slot: u64,
    transaction_index: usize,
    transaction: RpcTransaction,
    mint_address: &str,
) -> Result<Option<SubscribeUpdateTransaction>> {
    let RpcTransaction {
        transaction,
        meta,
        version,
    } = transaction;
    let meta = meta.ok_or("missing transaction meta; success cannot be established")?;
    if !meta.err.is_null() {
        return Ok(None);
    }
    let message = transaction.message;
    // Runtime is_simple_vote uses only legacy messages, signature count, and the sole outer call.
    let is_vote = version == "legacy"
        && transaction.signatures.len() < 3
        && message.instructions.len() == 1
        && message
            .account_keys
            .get(message.instructions[0].program_id_index as usize)
            .is_some_and(|program| program == VOTE_PROGRAM);
    if is_vote {
        return Ok(None);
    }

    let loaded = meta.loaded_addresses.unwrap_or_default();
    // Lookup accountKey is the table itself, never a resolved transaction key.
    // Counts ensure missing/partial ALT resolution cannot silently omit a mint match.
    if !message.address_table_lookups.is_empty() {
        let writable: usize = message
            .address_table_lookups
            .iter()
            .map(|lookup| lookup.writable_indexes.len())
            .sum();
        let readonly: usize = message
            .address_table_lookups
            .iter()
            .map(|lookup| lookup.readonly_indexes.len())
            .sum();
        if loaded.writable.len() != writable || loaded.readonly.len() != readonly {
            return Err("missing or incomplete loadedAddresses for address table lookups".into());
        }
    }
    let pre = meta.pre_token_balances.unwrap_or_default();
    let post = meta.post_token_balances.unwrap_or_default();
    let matches = message
        .account_keys
        .iter()
        .chain(&loaded.writable)
        .chain(&loaded.readonly)
        .any(|key| key == mint_address)
        || pre
            .iter()
            .chain(&post)
            .any(|balance| balance.mint == mint_address);
    if !matches {
        return Ok(None);
    }

    let signatures = decode_keys(transaction.signatures)?;
    let signature = signatures
        .first()
        .ok_or("missing transaction signature")?
        .clone();
    // JSON null/missing means recording was unavailable; [] means recorded with no CPIs.
    let inner_instructions_none = meta.inner_instructions.is_none();
    let inner_instructions = meta
        .inner_instructions
        .unwrap_or_default()
        .into_iter()
        .map(|group| {
            Ok(InnerInstructions {
                index: group.index,
                instructions: group
                    .instructions
                    .into_iter()
                    .map(|instruction| {
                        Ok(InnerInstruction {
                            program_id_index: instruction.program_id_index,
                            accounts: instruction.accounts,
                            data: bs58::decode(instruction.data).into_vec()?,
                            stack_height: instruction.stack_height,
                        })
                    })
                    .collect::<Result<_>>()?,
            })
        })
        .collect::<Result<_>>()?;
    let instructions = message
        .instructions
        .into_iter()
        .map(|instruction| {
            Ok(CompiledInstruction {
                program_id_index: instruction.program_id_index,
                accounts: instruction.accounts,
                data: bs58::decode(instruction.data).into_vec()?,
            })
        })
        .collect::<Result<_>>()?;

    Ok(Some(SubscribeUpdateTransaction {
        slot,
        transaction: Some(SubscribeUpdateTransactionInfo {
            signature,
            index: transaction_index.try_into()?,
            transaction: Some(Transaction {
                signatures,
                message: Some(Message {
                    account_keys: decode_keys(message.account_keys)?,
                    instructions,
                    ..Default::default()
                }),
            }),
            meta: Some(TransactionStatusMeta {
                inner_instructions,
                inner_instructions_none,
                pre_token_balances: pre.into_iter().map(token_balance).collect(),
                post_token_balances: post.into_iter().map(token_balance).collect(),
                // The decoder resolves indexes in static + writable + readonly order.
                loaded_writable_addresses: decode_keys(loaded.writable)?,
                loaded_readonly_addresses: decode_keys(loaded.readonly)?,
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    }))
}

/// RPC base58 keys and signatures become the bytes expected by the protobuf decoder.
fn decode_keys(keys: Vec<String>) -> Result<Vec<Vec<u8>>> {
    keys.into_iter()
        .map(|key| Ok(bs58::decode(key).into_vec()?))
        .collect()
}

/// Keep identity and ownership metadata; transfer amounts come from instruction bytes.
fn token_balance(balance: RpcTokenBalance) -> TokenBalance {
    // Amounts are intentionally unused: transfer amounts come from instruction data.
    TokenBalance {
        account_index: balance.account_index,
        mint: balance.mint,
        owner: balance.owner.unwrap_or_default(),
        program_id: balance.program_id.unwrap_or_default(),
        ..Default::default()
    }
}

#[cfg(test)]
mod tests;
