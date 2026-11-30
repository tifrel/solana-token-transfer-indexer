//! Stores finalized transfers and checkpoints completed slots.

use std::time::Duration;

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

use crate::{
    Result,
    model::{Mint, TokenStandard, Transfer, TransferType},
};

/// SQLite connection for registry reads, transfer writes, and replay checkpoints.
pub struct Database {
    connection: Connection,
}

impl Database {
    /// Connect to the transfer database without creating its schema.
    pub fn connect(path: &str) -> Result<Self> {
        let connection = Connection::open(path)?;
        connection.busy_timeout(Duration::from_secs(5))?;
        connection.pragma_update(None, "foreign_keys", true)?;

        Ok(Self { connection })
    }

    /// Initialize transfer storage and seed the mint registry.
    pub fn initialize(&self) -> Result<()> {
        self.connection.pragma_update(None, "journal_mode", "WAL")?;
        self.connection.execute_batch(include_str!("schema.sql"))?;
        Ok(())
    }

    /// Load registered mints and their saved replay slots.
    pub fn read_mints(&self) -> Result<Vec<(Mint, Option<u64>)>> {
        let mut statement = self.connection.prepare_cached(
            "SELECT address, name, decimals, standard, last_indexed_slot
             FROM mints ORDER BY address",
        )?;
        let mints = statement.query_map([], mint_from_row)?;
        Ok(mints.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    /// Return a mint's saved replay slot, initializing it when missing.
    pub fn initialize_start_slot(&self, mint_address: &str, proposed_slot: u64) -> Result<u64> {
        let slot = i64::try_from(proposed_slot)?;
        let stored: u64 = self
            .connection
            .query_row(
                "UPDATE mints SET last_indexed_slot = COALESCE(last_indexed_slot, ?2)
                 WHERE address = ?1 RETURNING last_indexed_slot",
                params![mint_address, slot],
                |row| row.get(0),
            )
            .optional()?
            .ok_or_else(|| format!("unregistered mint {mint_address}"))?;
        Ok(stored)
    }

    /// Atomically commit a transfer batch.
    /// Replay preserves existing transfer rows.
    pub fn write_transfers(&mut self, transfers: &[Transfer]) -> Result<()> {
        if transfers.is_empty() {
            return Ok(());
        }
        let write = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        {
            // FIXME: on conflict do nothing? on conflict do update FFS.
            let mut insert = write.prepare_cached(
                "INSERT INTO transfers (
                    slot_id, mint, source, destination, source_owner, destination_owner,
                    amount, fee, signature, transaction_index, instruction_index, inner_instruction_index,
                    transfer_type
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)
                 ON CONFLICT(slot_id, signature, instruction_index, inner_instruction_index) DO NOTHING",
            )?;

            for transfer in transfers {
                insert.execute(params![
                    i64::try_from(transfer.slot)?,
                    transfer.mint,
                    transfer.source,
                    transfer.destination,
                    transfer.source_owner,
                    transfer.destination_owner,
                    transfer.amount.to_string(),
                    transfer.fee.map(|fee| fee.to_string()),
                    transfer.signature,
                    i64::try_from(transfer.transaction_index)?,
                    i64::from(transfer.instruction_index),
                    transfer.inner_instruction_index.map_or(-1, i64::from),
                    match transfer.transfer_type {
                        TransferType::Transfer => "transfer",
                        TransferType::TransferChecked => "transfer_checked",
                        TransferType::TransferCheckedWithFee => "transfer_checked_with_fee",
                    },
                ])?;
            }
        }

        write.commit()?;
        Ok(())
    }

    /// Save a mint's indexing progress without moving its last indexed slot backwards.
    pub fn update_slot(&self, mint_address: &str, slot: u64) -> Result<()> {
        let slot = i64::try_from(slot)?;
        let updated = self.connection.execute(
            "UPDATE mints SET
                first_indexed_slot = COALESCE(first_indexed_slot, ?2),
                first_indexed_at = COALESCE(first_indexed_at, CURRENT_TIMESTAMP),
                last_indexed_slot = MAX(COALESCE(last_indexed_slot, ?2), ?2),
                last_indexed_at = CURRENT_TIMESTAMP
             WHERE address = ?1",
            params![mint_address, slot],
        )?;
        if updated == 0 {
            return Err(format!("unregistered mint {mint_address}").into());
        }
        Ok(())
    }
}

/// Read a mint and its saved replay slot from a database row.
fn mint_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<(Mint, Option<u64>)> {
    Ok((
        Mint {
            address: row.get(0)?,
            name: row.get(1)?,
            decimals: row.get(2)?,
            standard: match row.get::<_, String>(3)?.as_str() {
                "spl" => TokenStandard::Spl,
                "token-2022" => TokenStandard::Token2022,
                value => {
                    return Err(rusqlite::Error::FromSqlConversionFailure(
                        3,
                        rusqlite::types::Type::Text,
                        format!("unknown token standard {value}").into(),
                    ));
                }
            },
        },
        row.get(4)?,
    ))
}

#[cfg(test)]
mod tests;
