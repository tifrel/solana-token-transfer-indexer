//! Checks schema setup, transfer upserts, atomic batches, and persisted per-mint progress.

use super::*;
use crate::{
    model::{TokenStandard, Transfer},
    test_support::DatabaseFile,
};
use std::{
    sync::{Arc, Barrier},
    thread,
};

impl Database {
    /// Inspect a mint's metadata and saved progress without changing either.
    pub(crate) fn read_mint(&self, address: &str) -> Result<Option<(Mint, Option<u64>)>> {
        let Some(mint) = self
            .read_mints()?
            .into_iter()
            .find(|mint| mint.address == address)
        else {
            return Ok(None);
        };
        let slot = self.connection.query_row(
            "SELECT last_indexed_slot FROM mints WHERE address = ?1",
            [address],
            |row| row.get(0),
        )?;
        Ok(Some((mint, slot)))
    }
}

/// Register a fixture token with fixed metadata and initially unset indexing progress.
fn add_mint(database: &Database, address: &str, name: &str) -> Result<()> {
    database.connection.execute(
        "INSERT INTO mints (address, name, decimals, standard)
         VALUES (?1, ?2, 6, 'token-2022')",
        params![address, name],
    )?;
    Ok(())
}

/// Create an initialized in-memory registry containing a token used by persistence tests.
fn database() -> Result<Database> {
    let database = Database::connect(":memory:")?;
    database.initialize()?;
    add_mint(&database, "mint", "Test token")?;
    Ok(database)
}

/// Supply a normalized transfer whose fields can be varied independently by each test.
fn transfer() -> Transfer {
    Transfer {
        slot: 10,
        signature: "signature-10".into(),
        transaction_index: 4,
        transfer_type: TransferType::Transfer,
        instruction_index: 2,
        inner_instruction_index: None,
        mint: "mint".into(),
        source: "source-token-account".into(),
        destination: "destination-token-account".into(),
        source_owner: Some("source-wallet".into()),
        destination_owner: None,
        amount: 123,
        fee: None,
    }
}

/// Give fixture transfers a shared slot and signature for replay tests.
fn batch(slot: u64, mut transfers: Vec<Transfer>) -> Vec<Transfer> {
    for transfer in &mut transfers {
        transfer.slot = slot;
        transfer.signature = format!("signature-{slot}");
    }
    transfers
}

/// Count persisted instruction rows so tests detect duplicates and partial commits.
fn transfer_count(database: &Database) -> Result<i64> {
    Ok(database
        .connection
        .query_row("SELECT count(*) FROM transfers", [], |row| row.get(0))?)
}

/// Opening worker connections must not create tables or apply database-wide startup settings.
#[test]
fn open_only_configures_connection_until_explicit_initialization() -> Result<()> {
    let file = DatabaseFile::new();
    let database = Database::connect(file.path())?;
    let tables: i64 =
        database
            .connection
            .query_row("SELECT count(*) FROM sqlite_schema", [], |row| row.get(0))?;
    assert_eq!(tables, 0);
    assert!(database.read_mints().is_err());
    let timeout: i64 = database
        .connection
        .pragma_query_value(None, "busy_timeout", |row| row.get(0))?;
    assert_eq!(timeout, 5_000);
    let foreign_keys: bool =
        database
            .connection
            .pragma_query_value(None, "foreign_keys", |row| row.get(0))?;
    assert!(foreign_keys);
    let journal: String = database
        .connection
        .pragma_query_value(None, "journal_mode", |row| row.get(0))?;
    assert_eq!(journal, "delete");

    database.initialize()?;
    let journal: String = database
        .connection
        .pragma_query_value(None, "journal_mode", |row| row.get(0))?;
    assert_eq!(journal, "wal");
    database.read_mints()?;
    Ok(())
}

/// Registration requires immutable mint properties; indexing markers start unset.
#[test]
fn known_metadata_is_required_and_progress_is_initially_unset() -> Result<()> {
    let database = database()?;
    database.connection.execute("DELETE FROM mints", [])?;

    for values in [
        "('invalid', 'Invalid', NULL, 'spl')",
        "('invalid', 'Invalid', 6, NULL)",
        "('invalid', 'Invalid', -1, 'spl')",
        "('invalid', 'Invalid', 256, 'spl')",
        "('invalid', 'Invalid', 6, 'unknown')",
        "('invalid', 'Invalid', 'fraction', 'spl')",
    ] {
        assert!(
            database
                .connection
                .execute(
                    &format!(
                        "INSERT INTO mints (address, name, decimals, standard) VALUES {values}"
                    ),
                    [],
                )
                .is_err()
        );
    }
    add_mint(&database, "mint", "Test token")?;
    assert_eq!(
        database.read_mint("mint")?,
        Some((
            Mint {
                address: "mint".into(),
                name: "Test token".into(),
                decimals: 6,
                standard: TokenStandard::Token2022,
            },
            None,
        ))
    );
    let progress: (Option<i64>, Option<String>, Option<i64>, Option<String>) = database.connection.query_row(
        "SELECT first_indexed_slot, first_indexed_at, last_indexed_slot, last_indexed_at FROM mints WHERE address = 'mint'",
        [], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
    )?;
    assert_eq!(progress, (None, None, None, None));
    Ok(())
}

/// A replay boundary is not completed indexing, and later proposals cannot replace it.
#[test]
fn initialize_start_slot_sets_only_missing_boundary() -> Result<()> {
    let database = database()?;
    for proposed in [100, 0, 50, 200] {
        assert_eq!(database.initialize_start_slot("mint", proposed)?, 100);
    }
    assert_eq!(database.read_mint("mint")?.unwrap().1, Some(100));
    let markers: (Option<i64>, Option<String>, Option<String>) = database.connection.query_row(
        "SELECT first_indexed_slot, first_indexed_at, last_indexed_at FROM mints WHERE address = 'mint'",
        [],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    assert_eq!(markers, (None, None, None));
    assert_eq!(transfer_count(&database)?, 0);
    Ok(())
}

/// Existing checkpoints, including zero, retain all completion markers.
#[test]
fn initialize_start_slot_preserves_completed_progress() -> Result<()> {
    for slot in [0, 300, i64::MAX as u64] {
        let database = database()?;
        database.update_slot("mint", slot)?;
        database.connection.execute(
            "UPDATE mints SET first_indexed_at = '2020-01-01', last_indexed_at = '2020-01-02'
             WHERE address = 'mint'",
            [],
        )?;
        for proposed in [100, 400] {
            assert_eq!(database.initialize_start_slot("mint", proposed)?, slot);
        }
        assert_eq!(database.read_mint("mint")?.unwrap().1, Some(slot));
        let markers: (i64, String, String) = database.connection.query_row(
            "SELECT first_indexed_slot, first_indexed_at, last_indexed_at FROM mints WHERE address = 'mint'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )?;
        assert_eq!(
            markers,
            (slot as i64, "2020-01-01".into(), "2020-01-02".into())
        );
    }
    Ok(())
}

/// Invalid startup input must not create registry entries or alter progress.
#[test]
fn initialize_start_slot_rejects_unknown_mint_and_overflow_without_mutation() -> Result<()> {
    let database = database()?;
    let before = database.read_mints()?;
    let error = database.initialize_start_slot("unknown", 100).unwrap_err();
    assert_eq!(error.to_string(), "unregistered mint unknown");
    let after = database.read_mints()?;
    assert_eq!(after.len(), before.len());
    assert!(before.iter().all(|mint| after.contains(mint)));

    let mut progress = database.connection.prepare(
        "SELECT first_indexed_slot, first_indexed_at, last_indexed_slot, last_indexed_at
         FROM mints WHERE address = 'mint'",
    )?;
    for boundary in [None, Some(0_i64), Some(100)] {
        database.connection.execute(
            "UPDATE mints SET last_indexed_slot = ?1 WHERE address = 'mint'",
            [boundary],
        )?;
        for proposed in [i64::MAX as u64 + 1, u64::MAX] {
            assert!(database.initialize_start_slot("mint", proposed).is_err());
            let stored: (Option<i64>, Option<String>, Option<i64>, Option<String>) = progress
                .query_row([], |row| {
                    Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
                })?;
            assert_eq!(stored, (None, None, boundary, None));
        }
    }
    Ok(())
}

/// Racing initializers must both return the first stored boundary, not their own proposals.
#[test]
fn initialize_start_slot_preserves_concurrently_initialized_boundary() -> Result<()> {
    let file = DatabaseFile::new();
    {
        let database = Database::connect(file.path())?;
        database.initialize()?;
        add_mint(&database, "mint", "Test token")?;
    }
    let barrier = Arc::new(Barrier::new(2));
    let workers: Vec<_> = [100, 200]
        .into_iter()
        .map(|proposed| {
            let path = file.path().to_owned();
            let barrier = Arc::clone(&barrier);
            thread::spawn(move || -> Result<u64> {
                let opened = Database::connect(&path);
                barrier.wait();
                opened?.initialize_start_slot("mint", proposed)
            })
        })
        .collect();
    let stored = Database::connect(file.path())?;
    let results: Vec<_> = workers
        .into_iter()
        .map(|worker| worker.join().expect("database worker panicked"))
        .collect::<Result<_>>()?;
    assert!([100, 200].contains(&results[0]));
    assert_eq!(results[0], results[1]);
    assert_eq!(stored.read_mint("mint")?.unwrap().1, Some(results[0]));
    Ok(())
}

/// Seeding preserves existing mint metadata and indexing progress.
#[test]
fn seeding_preserves_existing_metadata_and_progress() -> Result<()> {
    let database = Database::connect(":memory:")?;
    database.initialize()?;
    database.connection.execute(
        "UPDATE mints SET name = 'Custom name', decimals = 9, standard = 'token-2022',
            first_indexed_slot = 100, first_indexed_at = '2020-01-01 00:00:00',
            last_indexed_slot = 200, last_indexed_at = '2020-01-02 00:00:00'",
        [],
    )?;
    let before = database.read_mints()?;
    database.initialize()?;
    let after = database.read_mints()?;
    assert_eq!(after.len(), before.len());
    assert!(before.iter().all(|mint| after.contains(mint)));
    for mint in before {
        let markers: (i64, String, u64, String) = database.connection.query_row(
            "SELECT first_indexed_slot, first_indexed_at, last_indexed_slot, last_indexed_at FROM mints WHERE address = ?1",
            [mint.address],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )?;
        assert_eq!(
            markers,
            (
                100,
                "2020-01-01 00:00:00".into(),
                200,
                "2020-01-02 00:00:00".into()
            )
        );
    }
    Ok(())
}

/// Worker connection acquisition must not undo registry removals or repeat global setup.
#[test]
fn worker_reopen_does_not_reseed_deleted_mints_or_change_journal_mode() -> Result<()> {
    let file = DatabaseFile::new();
    {
        let database = Database::connect(file.path())?;
        database.initialize()?;
        database.connection.execute("DELETE FROM mints", [])?;
        database
            .connection
            .pragma_update(None, "journal_mode", "DELETE")?;
    }
    let database = Database::connect(file.path())?;
    assert!(database.read_mints()?.is_empty());
    let journal: String = database
        .connection
        .pragma_query_value(None, "journal_mode", |row| row.get(0))?;
    assert_eq!(journal, "delete");
    Ok(())
}

/// Slot notifications advance progress independently of each mint's transfer activity.
#[test]
fn slot_progress_stays_independent_per_mint() -> Result<()> {
    let mut database = database()?;
    database
        .connection
        .execute("DELETE FROM mints WHERE address != 'mint'", [])?;
    add_mint(&database, "another", "Another token")?;
    add_mint(&database, "quiet", "Quiet token")?;
    database.write_transfers(&batch(10, vec![transfer()]))?;
    database.update_slot("mint", 10)?;
    database.write_transfers(&batch(9, vec![transfer()]))?;
    database.update_slot("mint", 9)?;
    database.write_transfers(&batch(
        90,
        vec![Transfer {
            mint: "another".into(),
            ..transfer()
        }],
    ))?;
    database.update_slot("another", 90)?;
    database.write_transfers(&[])?;
    database.update_slot("mint", 200)?;
    database.write_transfers(&[])?;
    database.update_slot("quiet", 201)?;
    assert_eq!(database.read_mints()?.len(), 3);
    for (address, slot) in [("another", 90), ("mint", 200), ("quiet", 201)] {
        assert_eq!(database.read_mint(address)?.unwrap().1, Some(slot));
    }

    let first: i64 = database.connection.query_row(
        "SELECT first_indexed_slot FROM mints WHERE address = 'mint'",
        [],
        |row| row.get(0),
    )?;
    assert_eq!(first, 10);
    assert_eq!(transfer_count(&database)?, 3);
    Ok(())
}

/// Slot updates preserve fixed mint properties and first markers; replay cannot regress progress.
#[test]
fn record_slot_updates_only_indexing_progress() -> Result<()> {
    let mut database = database()?;
    let before = database.read_mint("mint")?.unwrap();
    database.connection.execute_batch(
        "CREATE TRIGGER reject_metadata_update BEFORE UPDATE OF name, decimals, standard ON mints
         BEGIN SELECT RAISE(ABORT, 'mint properties are immutable'); END;",
    )?;
    let tx = batch(10, vec![transfer()]);
    database.write_transfers(&tx)?;
    database.update_slot("mint", 10)?;
    let first_at: String = database.connection.query_row(
        "SELECT first_indexed_at FROM mints WHERE address = 'mint'",
        [],
        |row| row.get(0),
    )?;
    database.connection.execute(
        "UPDATE mints SET last_indexed_at = '1970-01-01' WHERE address = 'mint'",
        [],
    )?;
    database.write_transfers(&tx)?;
    database.write_transfers(&[])?;
    database.update_slot("mint", 11)?;
    database.write_transfers(&[])?;
    database.update_slot("mint", 9)?;
    assert_eq!(database.read_mint("mint")?, Some((before.0, Some(11))));
    let dates: (String, String) = database.connection.query_row(
        "SELECT first_indexed_at, last_indexed_at FROM mints WHERE address = 'mint'",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    assert_eq!(dates.0, first_at);
    assert_ne!(dates.1, "1970-01-01");
    assert_eq!(transfer_count(&database)?, 1);
    Ok(())
}

/// Empty batches need neither initialized storage nor a write transaction.
#[test]
fn empty_batches_skip_writes() -> Result<()> {
    let mut database = Database::connect(":memory:")?;
    database.write_transfers(&[])?;
    database.initialize()?;
    database
        .connection
        .pragma_update(None, "query_only", true)?;
    database.write_transfers(&[])?;
    assert_eq!(transfer_count(&database)?, 0);
    Ok(())
}

/// Each row keeps its own mint, transaction header, and instruction data.
#[test]
fn flat_batch_persists_mixed_mints_and_transaction_headers() -> Result<()> {
    let mut database = database()?;
    add_mint(&database, "another", "Another token")?;
    let before = database.read_mints()?;
    let transfers = [
        transfer(),
        Transfer {
            slot: 20,
            signature: "another-signature".into(),
            transaction_index: 7,
            mint: "another".into(),
            source: "another-source".into(),
            destination: "another-destination".into(),
            source_owner: None,
            destination_owner: Some("another-wallet".into()),
            amount: u64::MAX,
            fee: Some(42),
            instruction_index: 3,
            inner_instruction_index: Some(1),
            transfer_type: TransferType::TransferCheckedWithFee,
        },
    ];
    database.write_transfers(&transfers)?;
    database.write_transfers(&transfers)?;
    let mut statement = database.connection.prepare(
        "SELECT slot_id, mint, source, destination, source_owner, destination_owner,
                amount, fee, signature, transaction_index, instruction_index,
                inner_instruction_index, transfer_type
         FROM transfers ORDER BY slot_id",
    )?;
    let mut rows = statement.query([])?;
    for (expected, transfer_type) in transfers
        .iter()
        .zip(["transfer", "transfer_checked_with_fee"])
    {
        let row = rows.next()?.unwrap();
        assert_eq!(row.get::<_, i64>(0)?, i64::try_from(expected.slot)?);
        assert_eq!(row.get::<_, String>(1)?, expected.mint);
        assert_eq!(row.get::<_, String>(2)?, expected.source);
        assert_eq!(row.get::<_, String>(3)?, expected.destination);
        assert_eq!(row.get::<_, Option<String>>(4)?, expected.source_owner);
        assert_eq!(row.get::<_, Option<String>>(5)?, expected.destination_owner);
        assert_eq!(row.get::<_, String>(6)?, expected.amount.to_string());
        assert_eq!(
            row.get::<_, Option<String>>(7)?,
            expected.fee.map(|fee| fee.to_string())
        );
        assert_eq!(row.get::<_, String>(8)?, expected.signature);
        assert_eq!(
            row.get::<_, i64>(9)?,
            i64::try_from(expected.transaction_index)?
        );
        assert_eq!(row.get::<_, u32>(10)?, expected.instruction_index);
        assert_eq!(
            row.get::<_, i64>(11)?,
            expected.inner_instruction_index.map_or(-1, i64::from)
        );
        assert_eq!(row.get::<_, String>(12)?, transfer_type);
    }
    assert!(rows.next()?.is_none());
    let after = database.read_mints()?;
    assert_eq!(after.len(), before.len());
    assert!(before.iter().all(|mint| after.contains(mint)));
    Ok(())
}

/// An unregistered mint rolls back earlier items, even across transaction headers.
#[test]
fn unregistered_mint_rolls_back_mixed_batch() -> Result<()> {
    let mut database = database()?;
    add_mint(&database, "another", "Another token")?;
    let error = database
        .write_transfers(&batch(
            10,
            vec![Transfer {
                mint: "unknown".into(),
                ..transfer()
            }],
        ))
        .unwrap_err();
    assert_eq!(
        error
            .downcast_ref::<rusqlite::Error>()
            .unwrap()
            .sqlite_error()
            .unwrap()
            .extended_code,
        rusqlite::ffi::SQLITE_CONSTRAINT_FOREIGNKEY
    );
    let mixed = [
        transfer(),
        Transfer {
            mint: "another".into(),
            slot: 11,
            signature: "another-signature".into(),
            transaction_index: 8,
            ..transfer()
        },
        Transfer {
            mint: "unknown".into(),
            slot: 12,
            signature: "unknown-signature".into(),
            ..transfer()
        },
    ];
    assert!(database.write_transfers(&mixed).is_err());
    assert_eq!(transfer_count(&database)?, 0);
    assert_eq!(database.read_mint("mint")?.unwrap().1, None);
    assert_eq!(database.read_mint("another")?.unwrap().1, None);
    assert_eq!(database.read_mint("unknown")?, None);
    Ok(())
}

/// Transfer instruction variants survive storage and repeated writes.
#[test]
fn transfer_types_are_persisted_and_preserved_on_replay() -> Result<()> {
    let mut database = database()?;
    let tx = batch(
        10,
        [
            TransferType::Transfer,
            TransferType::TransferChecked,
            TransferType::TransferCheckedWithFee,
        ]
        .into_iter()
        .enumerate()
        .map(|(index, transfer_type)| Transfer {
            transfer_type,
            instruction_index: index as u32,
            ..transfer()
        })
        .collect(),
    );
    for _ in 0..2 {
        database.write_transfers(&tx)?;
        let mut statement = database
            .connection
            .prepare("SELECT transfer_type FROM transfers ORDER BY instruction_index")?;
        let stored = statement
            .query_map([], |row| row.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        assert_eq!(
            stored,
            ["transfer", "transfer_checked", "transfer_checked_with_fee"]
        );
    }
    Ok(())
}

/// Every stored transfer must identify one of the supported instruction variants.
#[test]
fn transfer_type_rejects_unsupported_values_and_null() -> Result<()> {
    let database = database()?;
    for (transfer_type, expected_code) in [
        (Some("unknown"), rusqlite::ffi::SQLITE_CONSTRAINT_CHECK),
        (None, rusqlite::ffi::SQLITE_CONSTRAINT_NOTNULL),
    ] {
        let error = database
            .connection
            .execute(
                "INSERT INTO transfers (slot_id, mint, source, destination, amount, signature,
             transaction_index, instruction_index, inner_instruction_index, transfer_type)
             VALUES (1, 'mint', 's', 'd', '1', 'signature', 0, 0, -1, ?1)",
                [transfer_type],
            )
            .unwrap_err();
        assert_eq!(error.sqlite_error().unwrap().extended_code, expected_code);
    }
    assert_eq!(transfer_count(&database)?, 0);
    Ok(())
}

/// Store raw unsigned token units exactly, including values above SQLite's signed range.
#[test]
fn amounts_and_fees_preserve_full_u64_range() -> Result<()> {
    let mut database = database()?;
    database.write_transfers(&batch(
        10,
        vec![
            Transfer {
                amount: u64::MAX,
                fee: Some(u64::MAX),
                ..transfer()
            },
            Transfer {
                instruction_index: 3,
                amount: 0,
                fee: Some(0),
                ..transfer()
            },
            Transfer {
                instruction_index: 4,
                ..transfer()
            },
        ],
    ))?;
    let mut statement = database.connection.prepare(
        "SELECT amount, fee, typeof(amount), typeof(fee), source_owner, destination_owner
         FROM transfers ORDER BY instruction_index",
    )?;
    let mut rows = statement.query([])?;
    let row = rows.next()?.unwrap();
    assert_eq!(row.get::<_, String>(0)?, u64::MAX.to_string());
    assert_eq!(row.get::<_, String>(1)?, u64::MAX.to_string());
    assert_eq!(row.get::<_, String>(2)?, "text");
    assert_eq!(row.get::<_, String>(3)?, "text");
    assert_eq!(
        row.get::<_, Option<String>>(4)?.as_deref(),
        Some("source-wallet")
    );
    assert_eq!(row.get::<_, Option<String>>(5)?, None);
    let row = rows.next()?.unwrap();
    assert_eq!(row.get::<_, String>(0)?, "0");
    assert_eq!(row.get::<_, String>(1)?, "0");
    assert_eq!(rows.next()?.unwrap().get::<_, Option<String>>(1)?, None);
    Ok(())
}

/// Replay refreshes matching transfers without merging distinct transaction or instruction keys.
#[test]
fn replay_upserts_only_matching_composite_primary_key() -> Result<()> {
    let mut database = database()?;
    add_mint(&database, "another", "Another token")?;
    let original = batch(
        10,
        vec![
            transfer(),
            Transfer {
                inner_instruction_index: Some(0),
                ..transfer()
            },
            Transfer {
                inner_instruction_index: Some(1),
                ..transfer()
            },
            Transfer {
                instruction_index: 3,
                inner_instruction_index: Some(0),
                ..transfer()
            },
        ],
    );
    database.write_transfers(&original)?;
    let mut replay = original.clone();
    for item in &mut replay {
        item.transaction_index = 99;
        item.transfer_type = TransferType::TransferCheckedWithFee;
        item.amount = 999;
        item.fee = Some(50);
        item.mint = "another".into();
        item.source = "different".into();
        item.destination = "different-destination".into();
        item.source_owner = None;
        item.destination_owner = Some("new-owner".into());
    }
    database.write_transfers(&replay)?;
    assert_eq!(transfer_count(&database)?, 4);
    let updated: i64 = database.connection.query_row(
        "SELECT count(*) FROM transfers WHERE slot_id = 10 AND transaction_index = 99
         AND mint = 'another' AND amount = '999' AND fee = '50' AND source = 'different'
         AND destination = 'different-destination' AND source_owner IS NULL
         AND destination_owner = 'new-owner' AND transfer_type = 'transfer_checked_with_fee'",
        [],
        |row| row.get(0),
    )?;
    assert_eq!(updated, 4);
    database.write_transfers(&original)?;
    let restored: i64 = database.connection.query_row(
        "SELECT count(*) FROM transfers WHERE slot_id = 10 AND fee IS NULL
         AND source_owner = 'source-wallet' AND destination_owner IS NULL",
        [],
        |row| row.get(0),
    )?;
    assert_eq!(restored, 4);
    let outer: i64 = database.connection.query_row(
        "SELECT inner_instruction_index FROM transfers WHERE instruction_index = 2 AND inner_instruction_index < 0",
        [], |row| row.get(0),
    )?;
    assert_eq!(outer, -1);
    for item in &mut replay {
        item.slot = 11;
    }
    database.write_transfers(&replay)?;
    assert_eq!(transfer_count(&database)?, 8);
    let mut distinct_signature = original;
    for item in &mut distinct_signature {
        item.signature = "other-signature".into();
    }
    database.write_transfers(&distinct_signature)?;
    assert_eq!(transfer_count(&database)?, 12);
    assert_eq!(database.read_mint("mint")?.unwrap().1, None);
    Ok(())
}

/// A failed batch rolls back both inserted transfers and updates to existing transfers.
#[test]
fn write_failure_rolls_back_inserted_and_updated_transfers() -> Result<()> {
    let mut database = database()?;
    add_mint(&database, "another", "Another token")?;
    database.write_transfers(&batch(9, vec![transfer()]))?;
    database.update_slot("mint", 9)?;
    database.connection.execute_batch(
        "CREATE TRIGGER reject_transfer BEFORE INSERT ON transfers
         WHEN NEW.instruction_index = 3 BEGIN SELECT RAISE(ABORT, 'test insert failure'); END;",
    )?;
    let tx = [
        Transfer {
            slot: 9,
            signature: "signature-9".into(),
            amount: 999,
            ..transfer()
        },
        transfer(),
        Transfer {
            mint: "another".into(),
            slot: 11,
            signature: "another-signature".into(),
            transaction_index: 7,
            instruction_index: 3,
            ..transfer()
        },
    ];
    assert!(database.write_transfers(&tx).is_err());
    assert_eq!(transfer_count(&database)?, 1);
    let amount: String = database.connection.query_row(
        "SELECT amount FROM transfers WHERE slot_id = 9",
        [],
        |row| row.get(0),
    )?;
    assert_eq!(amount, "123");
    assert_eq!(database.read_mint("mint")?.unwrap().1, Some(9));
    database
        .connection
        .execute_batch("DROP TRIGGER reject_transfer")?;
    database.write_transfers(&tx)?;
    assert_eq!(transfer_count(&database)?, 3);
    assert_eq!(database.read_mint("mint")?.unwrap().1, Some(9));
    assert_eq!(database.read_mint("another")?.unwrap().1, None);
    Ok(())
}

/// Transfer writes, replay, and empty batches never update mint metadata or progress markers.
#[test]
fn write_transfers_succeeds_when_mint_updates_are_blocked() -> Result<()> {
    for initialized in [false, true] {
        let mut database = database()?;
        if initialized {
            database.update_slot("mint", 9)?;
            database.connection.execute(
                "UPDATE mints SET first_indexed_at = '2020-01-01', last_indexed_at = '2020-01-02'
                 WHERE address = 'mint'",
                [],
            )?;
        }
        let before = database.read_mint("mint")?;
        let markers: (Option<i64>, Option<String>, Option<i64>, Option<String>) =
            database.connection.query_row(
                "SELECT first_indexed_slot, first_indexed_at, last_indexed_slot, last_indexed_at
                 FROM mints WHERE address = 'mint'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )?;
        database.connection.execute_batch(
            "CREATE TRIGGER reject_mint_update BEFORE UPDATE ON mints
             BEGIN SELECT RAISE(ABORT, 'test mint update failure'); END;",
        )?;
        assert!(database.update_slot("mint", 10).is_err());
        let tx = batch(10, vec![transfer()]);
        database.write_transfers(&tx)?;
        database.write_transfers(&tx)?;
        database.write_transfers(&[])?;
        assert_eq!(transfer_count(&database)?, 1);
        assert_eq!(database.read_mint("mint")?, before);
        let after: (Option<i64>, Option<String>, Option<i64>, Option<String>) =
            database.connection.query_row(
                "SELECT first_indexed_slot, first_indexed_at, last_indexed_slot, last_indexed_at
                 FROM mints WHERE address = 'mint'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )?;
        assert_eq!(after, markers);
    }
    Ok(())
}

/// Slot notifications preserve first markers and immutable metadata, and reject invalid checkpoints.
#[test]
fn slot_only_progress_preserves_first_markers_and_validates_input() -> Result<()> {
    let database = database()?;
    let before = database.read_mint("mint")?.unwrap();
    database.update_slot("mint", 0)?;
    database.connection.execute(
        "UPDATE mints SET first_indexed_at = '2020-01-01', last_indexed_at = '2020-01-01'
         WHERE address = 'mint'",
        [],
    )?;
    database.update_slot("mint", 200)?;
    database.update_slot("mint", 100)?;
    assert!(database.update_slot("unknown", 201).is_err());
    assert!(database.update_slot("mint", u64::MAX).is_err());
    assert_eq!(database.read_mint("mint")?, Some((before.0, Some(200))));
    let markers: (i64, String, String) = database.connection.query_row(
        "SELECT first_indexed_slot, first_indexed_at, last_indexed_at FROM mints WHERE address = 'mint'",
        [],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    assert_eq!(markers.0, 0);
    assert_eq!(markers.1, "2020-01-01");
    assert_ne!(markers.2, "2020-01-01");
    assert_eq!(transfer_count(&database)?, 0);
    Ok(())
}

/// Duplicate handling must not swallow unrelated database failures.
#[test]
fn unexpected_insert_error_is_not_ignored_on_replay() -> Result<()> {
    let mut database = database()?;
    let tx = batch(10, vec![transfer()]);
    database.write_transfers(&tx)?;
    database.connection.execute_batch(
        "CREATE TRIGGER reject_replay BEFORE INSERT ON transfers
         BEGIN SELECT RAISE(ABORT, 'test replay failure'); END;",
    )?;
    assert!(database.write_transfers(&tx).is_err());
    assert_eq!(transfer_count(&database)?, 1);
    assert_eq!(database.read_mint("mint")?.unwrap().1, None);
    Ok(())
}

/// Registered mint references must remain valid after insertion and attempted deletion.
#[test]
fn foreign_keys_reject_orphans_and_parent_deletion() -> Result<()> {
    let mut database = database()?;
    assert!(
        database
            .connection
            .execute(
                "INSERT INTO transfers (slot_id, mint, source, destination, amount, signature,
         transaction_index, instruction_index, inner_instruction_index, transfer_type)
         VALUES (1, 'unknown', 's', 'd', '1', 'signature', 0, 0, -1, 'transfer')",
                [],
            )
            .is_err()
    );
    database.write_transfers(&batch(10, vec![transfer()]))?;
    assert!(
        database
            .connection
            .execute("DELETE FROM mints WHERE address = 'mint'", [])
            .is_err()
    );
    Ok(())
}

/// Slot and transaction-index conversion must fail instead of wrapping large unsigned values.
#[test]
fn signed_integer_bounds_are_checked_without_truncation() -> Result<()> {
    let mut database = database()?;
    let mut maximum = batch(
        i64::MAX as u64,
        vec![Transfer {
            instruction_index: u32::MAX,
            inner_instruction_index: Some(u32::MAX),
            ..transfer()
        }],
    );
    maximum[0].transaction_index = i64::MAX as u64;
    database.write_transfers(&maximum)?;
    let stored: (i64, i64, i64, i64) = database.connection.query_row(
        "SELECT slot_id, transaction_index, instruction_index, inner_instruction_index FROM transfers",
        [], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
    )?;
    assert_eq!(
        stored,
        (i64::MAX, i64::MAX, i64::from(u32::MAX), i64::from(u32::MAX))
    );
    for too_large in [i64::MAX as u64 + 1, u64::MAX] {
        assert!(
            database
                .write_transfers(&[
                    transfer(),
                    Transfer {
                        slot: too_large,
                        ..transfer()
                    }
                ])
                .is_err()
        );
        let invalid_index = [
            transfer(),
            Transfer {
                transaction_index: too_large,
                ..transfer()
            },
        ];
        assert!(database.write_transfers(&invalid_index).is_err());
    }
    assert_eq!(database.read_mint("mint")?.unwrap().1, None);
    assert_eq!(transfer_count(&database)?, 1);
    Ok(())
}

/// Reopening must replay the last saved slot, retaining other transfers from that same slot.
#[test]
fn startup_reads_latest_persisted_slot_and_replays_it_inclusively() -> Result<()> {
    let file = DatabaseFile::new();
    let original = batch(10, vec![transfer()]);
    {
        let mut database = Database::connect(file.path())?;
        database.initialize()?;
        add_mint(&database, "mint", "Persistent token")?;
        add_mint(&database, "another", "Not yet indexed")?;
        database.write_transfers(&original)?;
        database.update_slot("mint", 11)?;
    }
    let mut database = Database::connect(file.path())?;
    assert_eq!(
        database.read_mint("mint")?,
        Some((
            Mint {
                address: "mint".into(),
                name: "Persistent token".into(),
                decimals: 6,
                standard: TokenStandard::Token2022,
            },
            Some(11),
        ))
    );
    assert_eq!(database.read_mint("another")?.unwrap().1, None);

    database.write_transfers(&original)?;
    assert_eq!(transfer_count(&database)?, 1);
    database.write_transfers(&batch(
        10,
        vec![Transfer {
            instruction_index: 3,
            ..transfer()
        }],
    ))?;
    assert_eq!(transfer_count(&database)?, 2);
    assert_eq!(database.read_mint("mint")?.unwrap().1, Some(11));
    Ok(())
}

/// Independent connections must persist distinct mint histories without replay duplicates.
#[test]
fn concurrent_workers_write_different_mints_in_same_wal_file() -> Result<()> {
    let file = DatabaseFile::new();
    {
        let database = Database::connect(file.path())?;
        database.initialize()?;
        add_mint(&database, "mint", "First")?;
        add_mint(&database, "another", "Second")?;
    }
    let barrier = Arc::new(Barrier::new(2));
    let workers: Vec<_> = ["mint", "another"]
        .into_iter()
        .map(|address| {
            let path = file.path().to_owned();
            let barrier = Arc::clone(&barrier);
            thread::spawn(move || -> Result<()> {
                let opened = Database::connect(&path);
                barrier.wait();
                let mut database = opened?;
                for slot in 1..=if address == "mint" { 40 } else { 60 } {
                    let mut tx = batch(
                        slot,
                        vec![Transfer {
                            mint: address.into(),
                            ..transfer()
                        }],
                    );
                    tx[0].signature = format!("{address}-{slot}");
                    database.write_transfers(&tx)?;
                    database.write_transfers(&tx)?;
                    database.update_slot(address, slot)?;
                    thread::yield_now();
                }
                database.update_slot(address, 100)?;
                Ok(())
            })
        })
        .collect();
    for worker in workers {
        worker.join().expect("database worker panicked")?;
    }
    let database = Database::connect(file.path())?;
    assert_eq!(transfer_count(&database)?, 100);
    assert_eq!(database.read_mint("mint")?.unwrap().1, Some(100));
    assert_eq!(database.read_mint("another")?.unwrap().1, Some(100));
    Ok(())
}
