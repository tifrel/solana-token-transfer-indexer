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
use solana_transaction::versioned::TransactionVersion;
use solana_transaction_status_client_types::{
    EncodedTransaction, EncodedTransactionWithStatusMeta, UiInstruction, UiMessage,
    UiTransactionTokenBalance,
};

use crate::Result;

const VOTE_PROGRAM: &str = "Vote111111111111111111111111111111111111111";

/// Filter a finalized entry, then normalize only the fields used by `extract_transfers`.
/// `transaction_index` is the entry's index in the unfiltered block, not the match count.
pub fn transaction_update(
    slot: u64,
    transaction_index: usize,
    transaction: EncodedTransactionWithStatusMeta,
    mint_address: &str,
) -> Result<Option<SubscribeUpdateTransaction>> {
    let EncodedTransactionWithStatusMeta {
        transaction,
        meta,
        version,
    } = transaction;
    let meta = meta.ok_or("missing transaction meta; success cannot be established")?;
    if meta.err.is_some() {
        return Ok(None);
    }
    let EncodedTransaction::Json(transaction) = transaction else {
        return Err("expected JSON transaction from getBlock".into());
    };
    let UiMessage::Raw(message) = transaction.message else {
        return Err("expected raw message for getBlock encoding json".into());
    };
    // Runtime is_simple_vote uses only legacy messages, signature count, and the sole outer call.
    let is_vote = version == Some(TransactionVersion::LEGACY)
        && transaction.signatures.len() < 3
        && message.instructions.len() == 1
        && message
            .account_keys
            .get(usize::from(message.instructions[0].program_id_index))
            .is_some_and(|program| program == VOTE_PROGRAM);
    if is_vote {
        return Ok(None);
    }

    let loaded = meta.loaded_addresses.unwrap_or_else(Default::default);
    // Lookup accountKey is the table itself, never a resolved transaction key.
    // Counts ensure missing/partial ALT resolution cannot silently omit a mint match.
    let lookups = message.address_table_lookups.as_deref().unwrap_or_default();
    if !lookups.is_empty() {
        let writable: usize = lookups
            .iter()
            .map(|lookup| lookup.writable_indexes.len())
            .sum();
        let readonly: usize = lookups
            .iter()
            .map(|lookup| lookup.readonly_indexes.len())
            .sum();
        if loaded.writable.len() != writable || loaded.readonly.len() != readonly {
            return Err("missing or incomplete loadedAddresses for address table lookups".into());
        }
    }
    let pre = meta.pre_token_balances.unwrap_or_else(Vec::new);
    let post = meta.post_token_balances.unwrap_or_else(Vec::new);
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
    let inner_instructions_none = !meta.inner_instructions.is_some();
    let inner_instructions = meta
        .inner_instructions
        .unwrap_or_else(Vec::new)
        .into_iter()
        .map(|group| {
            Ok(InnerInstructions {
                index: u32::from(group.index),
                instructions: group
                    .instructions
                    .into_iter()
                    .map(|instruction| {
                        let UiInstruction::Compiled(instruction) = instruction else {
                            return Err(
                                "expected compiled inner instruction for getBlock encoding json"
                                    .into(),
                            );
                        };
                        Ok(InnerInstruction {
                            program_id_index: u32::from(instruction.program_id_index),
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
                program_id_index: u32::from(instruction.program_id_index),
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
fn token_balance(balance: UiTransactionTokenBalance) -> TokenBalance {
    // Amounts are intentionally unused: transfer amounts come from instruction data.
    TokenBalance {
        account_index: u32::from(balance.account_index),
        mint: balance.mint,
        owner: balance.owner.unwrap_or_else(String::new),
        program_id: balance.program_id.unwrap_or_else(String::new),
        ..Default::default()
    }
}

#[cfg(test)]
mod tests;
