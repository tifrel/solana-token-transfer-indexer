//! Decodes public token-transfer instructions, not balance deltas, from finalized updates.
//! Unsupported and confidential instructions are ignored. Only explicit Token-2022
//! fees are reported; implicit fees cannot be recovered from instruction data.
//! Successful meta establishes CPI success, so logs (which may be truncated) are unused.
//! Historical JSON converges through `rpc` into this same gRPC decoder; filtering
//! happens before normalization, while transfer interpretation stays shared.

pub mod rpc;

use helius_laserstream::{
    grpc::SubscribeUpdateTransaction,
    solana::storage::confirmed_block::{InnerInstruction, TokenBalance},
};
use spl_token_2022_interface::{
    extension::transfer_fee::instruction::TransferFeeInstruction, instruction::TokenInstruction,
};

use crate::{
    Result,
    model::{Mint, TokenStandard, Transfer, TransferType},
};

const SPL_TOKEN: &str = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA";
const TOKEN_2022: &str = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb";

/// Extract this mint's public transfers; votes and failed transactions return an empty vector.
/// Successful transactions may have no matching transfers. Mint properties come from
/// the registry; account ownership comes from pre/post balance snapshots.
pub fn extract_transfers(
    update: &SubscribeUpdateTransaction,
    mint: &Mint,
) -> Result<Vec<Transfer>> {
    let info = update
        .transaction
        .as_ref()
        .ok_or("missing transaction info")?;
    if info.is_vote {
        return Ok(Vec::new());
    }
    let meta = info.meta.as_ref().ok_or("missing transaction metadata")?;
    if meta.err.is_some() {
        return Ok(Vec::new());
    }
    let message = info
        .transaction
        .as_ref()
        .ok_or("missing transaction body")?
        .message
        .as_ref()
        .ok_or("missing transaction message")?;
    // Finalized successful transactions are already sanitized by the runtime.
    // Resolve indexes in static + loaded writable + loaded readonly key order.
    let keys = message
        .account_keys
        .iter()
        .chain(&meta.loaded_writable_addresses)
        .chain(&meta.loaded_readonly_addresses)
        .map(|bytes| bs58::encode(bytes).into_string())
        .collect::<Vec<_>>();
    if meta.inner_instructions_none {
        return Err("inner instruction recording unavailable".into());
    }

    // account_index addresses the resolved keys, not the token-balance row position.
    // Keep both snapshots: created accounts may appear only post, closed accounts only pre.
    let mut balances = vec![[None; 2]; keys.len()];
    for (side, snapshot) in [&meta.pre_token_balances, &meta.post_token_balances]
        .into_iter()
        .enumerate()
    {
        for balance in snapshot {
            balances[balance.account_index as usize][side] = Some(balance);
        }
    }
    // Each CPI group's index identifies its parent in message.instructions.
    let mut inner: Vec<Option<&[InnerInstruction]>> = vec![None; message.instructions.len()];
    for group in &meta.inner_instructions {
        inner[group.index as usize] = Some(&group.instructions);
    }

    let signature = bs58::encode(&info.signature).into_string();
    let decoder = Decoder {
        slot: update.slot,
        signature,
        transaction_index: info.index,
        keys: &keys,
        balances: &balances,
        watched_mint: mint,
    };
    let mut transfers = Vec::new();
    // Outer and inner gRPC instructions share account-index and data layouts;
    // their positions become Transfer's outer/CPI indexes for replay identity.
    for (outer_index, instruction) in message.instructions.iter().enumerate() {
        transfers.extend(
            decoder
                .instruction(
                    instruction.program_id_index,
                    &instruction.accounts,
                    &instruction.data,
                    outer_index as u32,
                    None,
                )
                .map_err(|error| format!("outer instruction {outer_index}: {error}"))?,
        );
        if let Some(instructions) = inner[outer_index] {
            for (inner_index, instruction) in instructions.iter().enumerate() {
                transfers.extend(
                    decoder
                        .instruction(
                            instruction.program_id_index,
                            &instruction.accounts,
                            &instruction.data,
                            outer_index as u32,
                            Some(inner_index as u32),
                        )
                        .map_err(|error| {
                            format!(
                                "outer instruction {outer_index}, inner instruction {inner_index}: {error}"
                            )
                        })?,
                );
            }
        }
    }
    Ok(transfers)
}

/// Reuses resolved account keys and balance snapshots across a transaction's instructions.
struct Decoder<'a> {
    slot: u64,
    signature: String,
    transaction_index: u64,
    keys: &'a [String],
    balances: &'a [[Option<&'a TokenBalance>; 2]],
    watched_mint: &'a Mint,
}

impl Decoder<'_> {
    /// Decode a supported instruction into a transfer for the tracked mint.
    fn instruction(
        &self,
        program_index: u32,
        accounts: &[u8],
        data: &[u8],
        instruction_index: u32,
        inner_instruction_index: Option<u32>,
    ) -> Result<Option<Transfer>> {
        let program = self
            .keys
            .get(program_index as usize)
            .ok_or_else(|| format!("program id index {program_index} is out of bounds"))?;
        let standard = match program.as_str() {
            SPL_TOKEN => TokenStandard::Spl,
            TOKEN_2022 => TokenStandard::Token2022,
            _ => return Ok(None),
        };
        let Some(parsed) = parse_transfer_data(data, standard)? else {
            return Ok(None);
        };
        // instruction.accounts contains key indexes, not public keys:
        // Transfer: [source, destination, authority]; checked: [source, mint, destination, authority].
        let checked = parsed.transfer_type != TransferType::Transfer;
        let accounts = accounts
            .get(..if checked { 3 } else { 2 })
            .filter(|accounts| accounts.iter().all(|&i| usize::from(i) < self.keys.len()))
            .ok_or("invalid transfer accounts")?;
        let source_index = usize::from(accounts[0]);
        let destination_index = usize::from(accounts[if checked { 2 } else { 1 }]);
        let source_rows = &self.balances[source_index];
        let destination_rows = &self.balances[destination_index];
        let mint = if checked {
            self.keys[usize::from(accounts[1])].as_str()
        } else {
            let mut candidates = source_rows
                .iter()
                .chain(destination_rows)
                .flatten()
                .map(|balance| balance.mint.as_str())
                .filter(|mint| !mint.is_empty());
            let mint = candidates
                .next()
                .ok_or("unchecked transfer is missing mint metadata")?;
            if candidates.any(|candidate| candidate != mint) {
                return Err("ambiguous mint metadata".into());
            }
            mint
        };
        if mint != self.watched_mint.address {
            return Ok(None);
        }
        if standard != self.watched_mint.standard {
            return Err("token program does not match registered mint standard".into());
        }
        let source_owner = resolve_account_owner(source_rows, mint, program);
        let destination_owner = resolve_account_owner(destination_rows, mint, program);
        Ok(Some(Transfer {
            slot: self.slot,
            signature: self.signature.clone(),
            transaction_index: self.transaction_index,
            transfer_type: parsed.transfer_type,
            instruction_index,
            inner_instruction_index,
            mint: mint.to_owned(),
            source: self.keys[source_index].clone(),
            destination: self.keys[destination_index].clone(),
            source_owner,
            destination_owner,
            amount: parsed.amount,
            fee: parsed.fee,
        }))
    }
}

/// Instruction values only; fees are present only when explicit.
struct ParsedTransfer {
    transfer_type: TransferType,
    amount: u64,
    fee: Option<u64>,
}

/// Decode a supported transfer's type, amount, and explicit fee.
fn parse_transfer_data(data: &[u8], standard: TokenStandard) -> Result<Option<ParsedTransfer>> {
    let tag = *data
        .first()
        .ok_or("token instruction has no discriminator")?;
    // Whitelist before unpacking: unsupported instructions are ignored even if malformed.
    // Both programs share the public Transfer and TransferChecked layouts.
    let (transfer_type, amount, fee) = match tag {
        3 | 12 => match TokenInstruction::unpack(data)? {
            #[allow(deprecated)]
            TokenInstruction::Transfer { amount } => (TransferType::Transfer, amount, None),
            TokenInstruction::TransferChecked { amount, .. } => {
                (TransferType::TransferChecked, amount, None)
            }
            _ => unreachable!(),
        },
        26 if standard == TokenStandard::Token2022 => match data.get(1) {
            Some(1) => match TransferFeeInstruction::unpack(&data[1..])? {
                TransferFeeInstruction::TransferCheckedWithFee { amount, fee, .. } => {
                    (TransferType::TransferCheckedWithFee, amount, Some(fee))
                }
                _ => unreachable!(),
            },
            Some(_) => return Ok(None),
            None => {
                return Err("TransferFeeExtension is missing its sub-discriminator".into());
            }
        },
        _ => return Ok(None),
    };

    Ok(Some(ParsedTransfer {
        transfer_type,
        amount,
        fee,
    }))
}

/// Find a token account's owner from the transaction's token-balance snapshots.
fn resolve_account_owner(
    rows: &[Option<&TokenBalance>],
    mint: &str,
    program: &str,
) -> Option<String> {
    // Prefer an applicable pre-transaction owner, falling back to post-transaction metadata.
    rows.iter()
        .flatten()
        .find(|balance| {
            balance.mint == mint
                && (balance.program_id.is_empty() || balance.program_id == program)
                && !balance.owner.is_empty()
        })
        .map(|balance| balance.owner.clone())
}

#[cfg(test)]
mod tests;
