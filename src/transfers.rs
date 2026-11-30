//! Decodes public token-transfer instructions, not balance deltas, from finalized updates.
//! Unsupported and confidential instructions are ignored. Only explicit Token-2022
//! fees are reported; implicit fees cannot be recovered from instruction data.
//! Successful meta establishes CPI success, so logs (which may be truncated) are unused.
//! Historical JSON converges through `rpc` into this same gRPC decoder; filtering
//! happens before normalization, while transfer interpretation stays shared.

pub mod rpc;

use std::collections::HashMap;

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
    let meta = info
        .meta
        .as_ref()
        .ok_or("missing transaction meta; success cannot be established")?;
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
        .enumerate()
        .map(|(index, bytes)| {
            if bytes.len() != 32 {
                Err(format!("account key {index} must contain 32 bytes").into())
            } else {
                Ok(bs58::encode(bytes).into_string())
            }
        })
        .collect::<Result<Vec<_>>>()?;
    if meta.inner_instructions_none {
        return Err(
            "inner instruction recording is unavailable; cannot safely exclude CPI transfers"
                .into(),
        );
    }

    // account_index addresses the resolved keys, not the token-balance row position.
    // Keep both snapshots: created accounts may appear only post, closed accounts only pre.
    let mut balances = vec![[None; 2]; keys.len()];
    for (side, snapshot) in [&meta.pre_token_balances, &meta.post_token_balances]
        .into_iter()
        .enumerate()
    {
        let name = if side == 0 { "pre" } else { "post" };
        for balance in snapshot {
            let index = balance.account_index as usize;
            let rows = balances.get_mut(index).ok_or_else(|| {
                format!("{name} token balance account index {index} is out of bounds")
            })?;
            if rows[side].replace(balance).is_some() {
                return Err(
                    format!("duplicate {name} token balance for account index {index}").into(),
                );
            }
        }
    }
    // Each CPI group's index identifies its parent in message.instructions.
    let mut inner: HashMap<usize, &[InnerInstruction]> = HashMap::new();
    for group in &meta.inner_instructions {
        let index = group.index as usize;
        if index >= message.instructions.len() {
            return Err(format!("inner instruction parent index {index} is out of bounds").into());
        }
        if inner.insert(index, &group.instructions).is_some() {
            return Err(
                format!("duplicate inner instruction group for outer instruction {index}").into(),
            );
        }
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
        let outer_index_u32 = u32::try_from(outer_index)?;
        transfers.extend(
            decoder
                .instruction(
                    instruction.program_id_index,
                    &instruction.accounts,
                    &instruction.data,
                    outer_index_u32,
                    None,
                )
                .map_err(|error| format!("outer instruction {outer_index}: {error}"))?,
        );
        if let Some(instructions) = inner.get(&outer_index) {
            for (inner_index, instruction) in instructions.iter().enumerate() {
                transfers.extend(
                    decoder
                        .instruction(
                            instruction.program_id_index,
                            &instruction.accounts,
                            &instruction.data,
                            outer_index_u32,
                            Some(u32::try_from(inner_index)?),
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
    /// Decode supported token instructions while preserving outer/CPI positions for replay identity.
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
        for index in accounts {
            if usize::from(*index) >= self.keys.len() {
                return Err(format!("instruction account index {index} is out of bounds").into());
            }
        }
        let standard = match program.as_str() {
            SPL_TOKEN => TokenStandard::Spl,
            TOKEN_2022 => TokenStandard::Token2022,
            _ => return Ok(None),
        };
        let Some(parsed) = parse_transfer_data(data, standard, accounts.len())? else {
            return Ok(None);
        };
        // instruction.accounts contains key indexes, not public keys:
        // Transfer: [source, destination, authority]; checked: [source, mint, destination, authority].
        let checked = parsed.transfer_type != TransferType::Transfer;
        let source_index = usize::from(accounts[0]);
        let destination_index = usize::from(accounts[if checked { 2 } else { 1 }]);
        let source_rows = &self.balances[source_index];
        let destination_rows = &self.balances[destination_index];
        let checked_mint = checked.then(|| self.keys[usize::from(accounts[1])].as_str());
        let mut candidates = checked_mint
            .into_iter()
            .chain(
                source_rows
                    .iter()
                    .chain(destination_rows)
                    .flatten()
                    .map(|balance| balance.mint.as_str()),
            )
            .filter(|mint| !mint.is_empty());
        let Some(mint) = candidates.next() else {
            return Err(format!(
                "unchecked transfer has no mint metadata for source {} or destination {}; cannot determine watched-mint relevance",
                self.keys[source_index], self.keys[destination_index]
            ).into());
        };
        // Conflicting snapshots must not hide a watched-mint transfer.
        if candidates.any(|candidate| candidate != mint) {
            return Err("contradictory mint metadata".into());
        }
        if mint != self.watched_mint.address {
            return Ok(None);
        }
        if standard != self.watched_mint.standard {
            return Err(format!(
                "token program does not match registered mint standard: expected {:?}, received {standard:?}",
                self.watched_mint.standard
            ).into());
        }
        let source_owner = resolve_metadata(source_rows, mint, program)
            .map_err(|error| format!("source {}: {error}", self.keys[source_index]))?;
        let destination_owner = resolve_metadata(destination_rows, mint, program)
            .map_err(|error| format!("destination {}: {error}", self.keys[destination_index]))?;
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

/// Parse supported layouts without resolving accounts or consulting mint metadata.
fn parse_transfer_data(
    data: &[u8],
    standard: TokenStandard,
    account_count: usize,
) -> Result<Option<ParsedTransfer>> {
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
    let minimum_accounts = if transfer_type == TransferType::Transfer {
        3
    } else {
        4
    };
    // Token unpackers permit trailing bytes; multisig and hooks allow extra accounts.
    if account_count < minimum_accounts {
        return Err(format!(
            "token transfer tag {tag} requires at least {minimum_accounts} accounts, received {account_count}"
        )
        .into());
    }
    if fee.is_some_and(|fee| fee > amount) {
        return Err("explicit expected transfer fee exceeds gross amount".into());
    }
    Ok(Some(ParsedTransfer {
        transfer_type,
        amount,
        fee,
    }))
}

/// Check account mint/program metadata and prefer pre owners, falling back to post owners.
fn resolve_metadata(
    rows: &[Option<&TokenBalance>],
    mint: &str,
    program: &str,
) -> Result<Option<String>> {
    let mut owner: Option<&str> = None;
    for balance in rows.iter().flatten() {
        if balance.mint != mint {
            return Err(format!(
                "contradictory mint metadata: expected {mint}, received {}",
                balance.mint
            )
            .into());
        }
        if !balance.program_id.is_empty() && balance.program_id != program {
            return Err(format!(
                "contradictory token program metadata: expected {program}, received {}",
                balance.program_id
            )
            .into());
        }
        if owner.is_none() && !balance.owner.is_empty() {
            owner = Some(&balance.owner);
        }
    }
    Ok(owner.map(str::to_owned))
}

#[cfg(test)]
mod tests;
