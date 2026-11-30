//! Stores finalized transfers and checkpoints completed slots.

use std::time::Duration;

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

use crate::{
    Result,
    model::{Mint, TokenStandard, Transfer, TransferType},
};

/// A worker's SQLite connection; blocking operations run outside async executor threads.
pub struct Database {
    connection: Connection,
}

impl Database {
    /// Open a worker connection with foreign keys and contention handling, without running setup.
    // TODO: converge open and initialize functions
    pub fn open(path: &str) -> Result<Self> {
        let connection = Connection::open(path)?;
        connection.busy_timeout(Duration::from_secs(5))?;
        connection.pragma_update(None, "foreign_keys", true)?;

        Ok(Self { connection })
    }

    /// Apply database-wide WAL mode, schema, and seed data before starting workers.
    pub fn initialize(&self) -> Result<()> {
        self.connection.pragma_update(None, "journal_mode", "WAL")?;
        self.connection.execute_batch(include_str!("schema.sql"))?;
        Ok(())
    }

    /// Load registry metadata and each mint's persisted last indexed slot.
    // TODO: consistent names. read_mints, read_mint, update_start_slot, write_transfers (instead of persist_transaction), update_slot
    pub fn mints(&self) -> Result<Vec<(Mint, Option<u64>)>> {
        let mut statement = self.connection.prepare_cached(
            "SELECT address, name, decimals, standard, last_indexed_slot
             FROM mints ORDER BY address",
        )?;
        let mints = statement.query_map([], read_mint)?;
        Ok(mints.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    /// Set a missing replay boundary.
    pub fn initialize_start_slot(&self, mint_address: &str, proposed_slot: u64) -> Result<u64> {
        let slot = i64::try_from(proposed_slot)?;
        let stored: i64 = self
            .connection
            .query_row(
                "UPDATE mints SET last_indexed_slot = COALESCE(last_indexed_slot, ?2)
                 WHERE address = ?1 RETURNING last_indexed_slot",
                params![mint_address, slot],
                |row| row.get(0),
            )
            .optional()?
            .ok_or_else(|| format!("unregistered mint {mint_address}"))?;
        Ok(stored as u64)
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

    /// Advance progress only for finalized slot notifications or completed historical blocks/ranges.
    pub fn record_slot(&self, mint_address: &str, slot: u64) -> Result<()> {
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

/// Convert registry query results into the fixed metadata and replay slot used by a worker.
fn read_mint(row: &rusqlite::Row<'_>) -> rusqlite::Result<(Mint, Option<u64>)> {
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
        row.get::<_, Option<i64>>(4)?.map(|slot| slot as u64),
    ))
}

#[cfg(test)]
mod tests;
