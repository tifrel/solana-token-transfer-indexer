//! Checks mint-worker initialization and processing using isolated databases and synthetic updates.

use super::{MintIndexerWorker, subscription_request};
use crate::{
    database::Database,
    model::{Mint, TokenStandard},
    rpc::RpcClient,
    test_support::DatabaseFile,
};
use helius_laserstream::{
    grpc::{
        CommitmentLevel, SlotStatus, SubscribeUpdate, SubscribeUpdateSlot,
        SubscribeUpdateTransaction, SubscribeUpdateTransactionInfo, subscribe_update::UpdateOneof,
    },
    solana::storage::confirmed_block::{
        CompiledInstruction, Message, MessageHeader, TokenBalance, Transaction,
        TransactionStatusMeta, UiTokenAmount,
    },
};
use rusqlite::{Connection, params};

#[path = "backfill_tests.rs"]
mod backfill_tests;

/// Use dummy credentials and an isolated database without requiring local environment settings.
fn config(path: &str) -> crate::Config {
    crate::Config {
        api_key: "dummy-key".into(),
        laserstream_endpoint: "https://example.invalid".into(),
        rpc_endpoint: "https://example.invalid".into(),
        max_rps: 10.try_into().unwrap(),
        database_path: path.into(),
        backfill_threshold: 123,
        backfill_interval_default: 123,
        yaml: false,
    }
}

/// Prepare a worker from a registry snapshot and the fixture's RPC settings.
fn init_worker(
    cfg: &crate::Config,
    mint: Mint,
    head_slot: u64,
) -> crate::Result<MintIndexerWorker> {
    let rpc = RpcClient::new(&cfg.rpc_endpoint, &cfg.api_key, cfg.max_rps, cfg.yaml)?;
    MintIndexerWorker::init(cfg, mint, head_slot, &rpc)
}

/// Build a synthetic successful checked transfer with the metadata needed for owner resolution.
fn transaction() -> SubscribeUpdateTransaction {
    let mint = vec![3; 32];
    let signature = vec![9; 64];
    let mut data = vec![12];
    data.extend_from_slice(&123_456_u64.to_le_bytes());
    data.push(6);
    SubscribeUpdateTransaction {
        slot: 123,
        transaction: Some(SubscribeUpdateTransactionInfo {
            signature: signature.clone(),
            transaction: Some(Transaction {
                signatures: vec![signature],
                message: Some(Message {
                    header: Some(MessageHeader {
                        num_required_signatures: 1,
                        ..Default::default()
                    }),
                    account_keys: vec![
                        vec![1; 32],
                        vec![2; 32],
                        mint.clone(),
                        vec![4; 32],
                        bs58::decode("TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA")
                            .into_vec()
                            .unwrap(),
                    ],
                    recent_blockhash: vec![5; 32],
                    instructions: vec![CompiledInstruction {
                        program_id_index: 4,
                        accounts: vec![1, 2, 3, 0],
                        data,
                    }],
                    ..Default::default()
                }),
            }),
            meta: Some(TransactionStatusMeta {
                pre_token_balances: vec![TokenBalance {
                    account_index: 1,
                    mint: bs58::encode(mint).into_string(),
                    owner: bs58::encode([6; 32]).into_string(),
                    program_id: "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA".into(),
                    ui_token_amount: Some(UiTokenAmount {
                        decimals: 6,
                        ..Default::default()
                    }),
                }],
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// Add a second asset to verify that each worker persists only its own transfers.
fn two_mint_transaction() -> SubscribeUpdateTransaction {
    let mut update = transaction();
    let info = update.transaction.as_mut().unwrap();
    let message = info.transaction.as_mut().unwrap().message.as_mut().unwrap();
    message
        .account_keys
        .extend([vec![7; 32], vec![8; 32], vec![10; 32]]);
    message.instructions.push(CompiledInstruction {
        program_id_index: 4,
        accounts: vec![6, 5, 7, 0],
        data: message.instructions[0].data.clone(),
    });
    let meta = info.meta.as_mut().unwrap();
    let mut balance = meta.pre_token_balances[0].clone();
    balance.account_index = 6;
    balance.mint = bs58::encode([7; 32]).into_string();
    meta.pre_token_balances.push(balance);
    update
}

struct TemporaryDatabase {
    file: DatabaseFile,
}

impl TemporaryDatabase {
    /// Initialize an isolated database and replace the default seeds with the requested test registry.
    fn new(mints: &[String]) -> Self {
        let fixture = Self {
            file: DatabaseFile::new(),
        };
        Database::connect(fixture.path())
            .unwrap()
            .initialize()
            .unwrap();
        let connection = fixture.connection();
        connection.execute("DELETE FROM mints", []).unwrap();
        for address in mints {
            connection
                .execute(
                    "INSERT INTO mints (address, name, decimals, standard)
                     VALUES (?1, 'Test token', 6, 'spl')",
                    params![address],
                )
                .unwrap();
        }
        fixture
    }

    /// Expose the fixture file shared by independent worker connections.
    fn path(&self) -> &str {
        self.file.path()
    }

    /// Open a separate SQL connection for assertions and fault injection.
    fn connection(&self) -> Connection {
        Connection::open(self.path()).unwrap()
    }

    /// Load the registry snapshot supplied to worker initialization.
    fn mint(&self, address: &str) -> Mint {
        Database::connect(self.path())
            .unwrap()
            .read_mints()
            .unwrap()
            .into_iter()
            .find(|mint| mint.address == address)
            .unwrap()
    }

    /// Read the same persisted indexing checkpoint used when a worker is initialized.
    fn last_indexed_slot(&self, mint: &str) -> Option<u64> {
        self.connection()
            .query_row(
                "SELECT last_indexed_slot FROM mints WHERE address = ?1",
                [mint],
                |row| row.get(0),
            )
            .unwrap()
    }

    /// Count stored rows independently of the decoder's returned records.
    fn transfer_count(&self) -> i64 {
        self.connection()
            .query_row("SELECT count(*) FROM transfers", [], |row| row.get(0))
            .unwrap()
    }
}

/// Request one mint's finalized transactions and slot progress from the inclusive boundary.
#[test]
fn request_uses_one_mint_and_finalized_slots_with_inclusive_replay() {
    let mint = Mint {
        address: bs58::encode([3; 32]).into_string(),
        name: "Token".into(),
        decimals: 6,
        standard: TokenStandard::Spl,
    };
    let request = subscription_request(&mint, 123);
    assert_eq!(request.transactions.len(), 1);
    let filter = &request.transactions["transfers"];
    assert_eq!(filter.account_include, vec![mint.address]);
    assert!(filter.account_required.is_empty());
    assert!(filter.account_exclude.is_empty());
    assert!(filter.signature.is_none());
    assert!(filter.match_mints);
    assert_eq!(filter.vote, Some(false));
    assert_eq!(filter.failed, Some(false));
    assert_eq!(request.commitment, Some(CommitmentLevel::Finalized as i32));
    assert_eq!(request.from_slot, Some(123));
    assert!(request.blocks.is_empty());
    assert!(request.blocks_meta.is_empty());
    assert!(request.block_footer.is_empty());
    assert_eq!(request.slots.len(), 1);
    assert_eq!(request.slots["progress"].filter_by_commitment, Some(true));
    assert_ne!(request.slots["progress"].interslot_updates, Some(true));
    assert!(request.accounts.is_empty());
    assert!(request.transactions_status.is_empty());
    assert!(request.entry.is_empty());
}

/// A restarted worker resumes independently from each mint's stored checkpoint.
#[test]
fn workers_reopen_from_each_mints_last_indexed_slot() {
    let mint = bs58::encode([3; 32]).into_string();
    let other_mint = bs58::encode([7; 32]).into_string();
    let fixture = TemporaryDatabase::new(&[mint.clone(), other_mint.clone()]);
    let mut first = init_worker(&config(fixture.path()), fixture.mint(&mint), 123).unwrap();
    let mut second = init_worker(&config(fixture.path()), fixture.mint(&other_mint), 123).unwrap();

    let update = two_mint_transaction();
    first.process_transaction(&update).unwrap();
    assert_eq!(fixture.last_indexed_slot(&mint), Some(0));
    first.database.update_slot(&mint, 123).unwrap();
    assert_eq!(fixture.last_indexed_slot(&mint), Some(123));
    assert_eq!(fixture.last_indexed_slot(&other_mint), Some(0));
    second.process_transaction(&update).unwrap();
    assert_eq!(fixture.last_indexed_slot(&other_mint), Some(0));
    second.database.update_slot(&other_mint, 123).unwrap();
    assert_eq!(fixture.last_indexed_slot(&other_mint), Some(123));
    assert_eq!(fixture.last_indexed_slot(&mint), Some(123));

    let reopened = init_worker(&config(fixture.path()), fixture.mint(&mint), 123).unwrap();
    assert_eq!(reopened.last_indexed_slot, 123);
    assert_eq!(
        subscription_request(&reopened.mint, reopened.last_indexed_slot).from_slot,
        Some(123)
    );
    assert_eq!(fixture.last_indexed_slot(&other_mint), Some(123));
}

/// Separate mint workers may see the same transaction without duplicating or mixing stored transfers.
#[test]
fn filters_multi_mint_transactions_and_deduplicates_inclusive_replay() {
    let mint = bs58::encode([3; 32]).into_string();
    let other_mint = bs58::encode([7; 32]).into_string();
    let fixture = TemporaryDatabase::new(&[mint.clone(), other_mint.clone()]);
    let mut first = init_worker(&config(fixture.path()), fixture.mint(&mint), 123).unwrap();
    let mut second = init_worker(&config(fixture.path()), fixture.mint(&other_mint), 123).unwrap();
    let update = two_mint_transaction();
    assert_eq!(first.process_transaction(&update).unwrap(), 1);
    drop(first);
    let mut first = init_worker(&config(fixture.path()), fixture.mint(&mint), 123).unwrap();
    assert_eq!(
        subscription_request(&first.mint, first.last_indexed_slot).from_slot,
        Some(0)
    );
    assert_eq!(first.process_transaction(&update).unwrap(), 1);
    assert_eq!(fixture.transfer_count(), 1);
    let stored: (String, String, String, String) = fixture
        .connection()
        .query_row(
            "SELECT mint, amount, source, destination FROM transfers",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .unwrap();
    assert_eq!(
        stored,
        (
            mint.clone(),
            "123456".into(),
            bs58::encode([2; 32]).into_string(),
            bs58::encode([4; 32]).into_string(),
        )
    );
    assert_eq!(fixture.last_indexed_slot(&other_mint), Some(0));

    second.process_transaction(&update).unwrap();
    second.process_transaction(&update).unwrap();
    assert_eq!(fixture.transfer_count(), 2);
    for address in [&mint, &other_mint] {
        let count: i64 = fixture
            .connection()
            .query_row(
                "SELECT count(*) FROM transfers WHERE mint = ?1",
                [address],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(count, 1);
        assert_eq!(fixture.last_indexed_slot(address), Some(0));
    }
}

/// Counts describe decoded transfers, including replay, after their writes have committed.
#[test]
fn processing_returns_decoded_count_after_persisting_transfers() {
    let mint = bs58::encode([3; 32]).into_string();
    let fixture = TemporaryDatabase::new(&[mint.clone()]);
    let mut indexer = init_worker(&config(fixture.path()), fixture.mint(&mint), 123).unwrap();
    let mut update = transaction();
    let message = update
        .transaction
        .as_mut()
        .unwrap()
        .transaction
        .as_mut()
        .unwrap()
        .message
        .as_mut()
        .unwrap();
    message.instructions.push(message.instructions[0].clone());

    for _ in 0..2 {
        assert_eq!(indexer.process_transaction(&update).unwrap(), 2);
        assert_eq!(fixture.transfer_count(), 2);
    }
    assert_eq!(fixture.last_indexed_slot(&mint), Some(0));
}

/// Vote updates do not produce token-transfer records or alter persisted replay progress.
#[test]
fn ignored_vote_returns_zero_without_persisting_transfers() {
    let mint = bs58::encode([3; 32]).into_string();
    let fixture = TemporaryDatabase::new(&[mint.clone()]);
    let mut indexer = init_worker(&config(fixture.path()), fixture.mint(&mint), 123).unwrap();
    let mut update = transaction();
    update.transaction.as_mut().unwrap().is_vote = true;

    assert_eq!(indexer.process_transaction(&update).unwrap(), 0);
    assert_eq!(fixture.transfer_count(), 0);
    assert_eq!(fixture.last_indexed_slot(&mint), Some(0));
}

/// Transactions without matching transfers do not write rows or change slot progress.
#[test]
fn successful_transaction_without_this_mints_transfers_preserves_its_checkpoint() {
    let mint = bs58::encode([3; 32]).into_string();
    let other_mint = bs58::encode([7; 32]).into_string();
    let fixture = TemporaryDatabase::new(&[mint.clone(), other_mint.clone()]);
    let mut indexer = init_worker(&config(fixture.path()), fixture.mint(&other_mint), 123).unwrap();
    assert_eq!(indexer.process_transaction(&transaction()).unwrap(), 0);
    assert_eq!(fixture.transfer_count(), 0);
    assert_eq!(fixture.last_indexed_slot(&other_mint), Some(0));
    assert_eq!(fixture.last_indexed_slot(&mint), None);
}

/// Transfer processing leaves mint metadata and progress entirely untouched.
#[test]
fn processing_does_not_write_mint_metadata() {
    let mint = bs58::encode([3; 32]).into_string();
    let fixture = TemporaryDatabase::new(&[mint.clone()]);
    let mut indexer = init_worker(&config(fixture.path()), fixture.mint(&mint), 123).unwrap();
    fixture
        .connection()
        .execute_batch(
            "CREATE TRIGGER reject_registry_update BEFORE UPDATE ON mints
             BEGIN SELECT RAISE(ABORT, 'registry is read-only'); END;",
        )
        .unwrap();

    assert_eq!(indexer.process_transaction(&transaction()).unwrap(), 1);
    assert_eq!(fixture.transfer_count(), 1);
    assert_eq!(fixture.last_indexed_slot(&mint), Some(0));
    let stored: (i64, String, i64) = fixture
        .connection()
        .query_row(
            "SELECT decimals, standard, last_indexed_slot FROM mints WHERE address = ?1",
            [&mint],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(stored, (6, "spl".into(), 0));
}

/// Unusable updates must not leave rows that would move the next restart boundary forward.
#[test]
fn decoding_failure_does_not_persist_transfers_or_advance_replay_slot() {
    let mint = bs58::encode([3; 32]).into_string();
    let fixture = TemporaryDatabase::new(&[mint.clone()]);
    let mut indexer = init_worker(&config(fixture.path()), fixture.mint(&mint), 123).unwrap();
    let mut update = transaction();
    update.transaction.as_mut().unwrap().meta = None;
    assert!(indexer.process_transaction(&update).is_err());
    assert_eq!(fixture.last_indexed_slot(&mint), Some(0));
    assert_eq!(fixture.transfer_count(), 0);
}

/// A default boundary clamped to zero and an explicitly saved zero both request inclusive replay.
#[test]
fn missing_start_clamps_to_zero_and_saved_zero_is_replayed() {
    let mint = bs58::encode([3; 32]).into_string();
    let fixture = TemporaryDatabase::new(&[mint.clone()]);
    let mut indexer = init_worker(&config(fixture.path()), fixture.mint(&mint), 100).unwrap();
    assert_eq!(indexer.last_indexed_slot, 0);
    assert_eq!(fixture.last_indexed_slot(&mint), Some(0));
    assert_eq!(
        subscription_request(&indexer.mint, indexer.last_indexed_slot).from_slot,
        Some(0)
    );
    let mut update = transaction();
    update.slot = 0;
    indexer.process_transaction(&update).unwrap();
    let indexer = init_worker(&config(fixture.path()), fixture.mint(&mint), 1_000).unwrap();
    assert_eq!(indexer.last_indexed_slot, 0);
    assert_eq!(
        subscription_request(&indexer.mint, indexer.last_indexed_slot).from_slot,
        Some(0)
    );
}

/// A missing boundary uses the configured lookback once, regardless of later head or config changes.
#[test]
fn default_lookback_is_persisted_once_without_marking_slots_processed() {
    let mint = bs58::encode([3; 32]).into_string();
    let fixture = TemporaryDatabase::new(std::slice::from_ref(&mint));
    let mut cfg = config(fixture.path());
    cfg.backfill_interval_default = 100;
    let worker = init_worker(&cfg, fixture.mint(&mint), 500).unwrap();
    assert_eq!(worker.last_indexed_slot, 400);
    assert_eq!(fixture.last_indexed_slot(&mint), Some(400));
    assert_eq!(
        subscription_request(&worker.mint, worker.last_indexed_slot).from_slot,
        Some(400)
    );
    let markers: (Option<i64>, Option<String>, Option<String>) = fixture.connection().query_row(
        "SELECT first_indexed_slot, first_indexed_at, last_indexed_at FROM mints WHERE address = ?1",
        [&mint], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    ).unwrap();
    assert_eq!(markers, (None, None, None));

    cfg.backfill_interval_default = 10;
    let restarted = init_worker(&cfg, fixture.mint(&mint), 900).unwrap();
    assert_eq!(restarted.last_indexed_slot, 400);
    assert_eq!(fixture.last_indexed_slot(&mint), Some(400));
}

/// Threshold equality streams; older checkpoints backfill, and future checkpoints do not underflow.
#[test]
fn backfill_decision_uses_the_finalized_slot_gap() {
    let mint = bs58::encode([3; 32]).into_string();
    let fixture = TemporaryDatabase::new(std::slice::from_ref(&mint));
    for (head_slot, indexed_slot, threshold, expected) in [
        (1_000, 900, 100, false),
        (1_000, 899, 100, true),
        (1_000, 1_001, 100, false),
        (1_000, 1_000, 0, false),
        (1_000, 999, 0, true),
        (0, 0, 0, false),
        (1, 0, 0, true),
    ] {
        let mut cfg = config(fixture.path());
        cfg.backfill_threshold = threshold;
        fixture
            .connection()
            .execute(
                "UPDATE mints SET last_indexed_slot = ?1 WHERE address = ?2",
                params![indexed_slot, &mint],
            )
            .unwrap();
        let worker = init_worker(&cfg, fixture.mint(&mint), head_slot).unwrap();
        assert_eq!(worker.last_indexed_slot, indexed_slot);
        assert_eq!(worker.head_slot, head_slot);
        assert_eq!(worker.needs_backfill(), expected);
        assert_eq!(fixture.last_indexed_slot(&mint), Some(indexed_slot));
        assert_eq!(
            subscription_request(&worker.mint, worker.last_indexed_slot).from_slot,
            Some(indexed_slot)
        );
    }
}

/// An unavailable listed block stops catch-up before streaming or advancing beyond known data.
#[tokio::test(flavor = "multi_thread")]
async fn unavailable_historical_block_stops_without_polling_or_advancing_progress() {
    let mint = bs58::encode([3; 32]).into_string();
    let fixture = TemporaryDatabase::new(std::slice::from_ref(&mint));
    fixture
        .connection()
        .execute(
            "UPDATE mints SET last_indexed_slot = 10 WHERE address = ?1",
            [&mint],
        )
        .unwrap();
    let (endpoint, server) = crate::rpc::tests::serve(vec![
        serde_json::json!({ "result": [10] }),
        serde_json::json!({ "result": null }),
    ]);
    let mut cfg = config(fixture.path());
    cfg.rpc_endpoint = endpoint;
    let mut worker = init_worker(&cfg, fixture.mint(&mint), 1_000).unwrap();
    worker.stream = Box::pin(futures_util::stream::poll_fn(|_| {
        panic!("a mint requiring backfill must not poll its streaming subscription")
    }));
    let error = worker.run(false).await.unwrap_err();
    assert_eq!(
        error.to_string(),
        format!("mint {mint}: getBlock slot 10: null block result")
    );
    assert_eq!(fixture.last_indexed_slot(&mint), Some(10));
    assert_eq!(fixture.transfer_count(), 0);
    let requests = server.join().unwrap();
    assert_eq!(requests[0]["params"][0], 10);
    assert_eq!(
        requests[0]["params"][1],
        1_000.min(10 + super::BACKFILL_PAGE_SLOTS - 1)
    );
}

/// Worker initialization must not recreate deleted startup seed rows.
#[test]
fn worker_open_does_not_seed_the_registry() {
    let mint = bs58::encode([3; 32]).into_string();
    let fixture = TemporaryDatabase::new(&[mint.clone()]);
    fixture
        .connection()
        .execute_batch(
            "CREATE TRIGGER reject_registry_insert BEFORE INSERT ON mints
             BEGIN SELECT RAISE(ABORT, 'registry is read-only'); END;",
        )
        .unwrap();

    let indexer = init_worker(&config(fixture.path()), fixture.mint(&mint), 123).unwrap();
    assert_eq!(
        indexer.database.read_mints().unwrap(),
        vec![indexer.mint.clone()]
    );
}

/// Raw stream output and processing use prepared resources without initializing them again.
#[tokio::test(flavor = "multi_thread")]
async fn run_consumes_the_prepared_stream_without_initializing_resources() {
    let mint = bs58::encode([3; 32]).into_string();
    let fixture = TemporaryDatabase::new(&[mint.clone()]);
    let mut indexer = init_worker(&config(fixture.path()), fixture.mint(&mint), 123).unwrap();
    fixture
        .connection()
        .execute_batch(
            "CREATE TRIGGER reject_seeding BEFORE INSERT ON mints
         BEGIN SELECT RAISE(ABORT, 'resources must already be initialized'); END;",
        )
        .unwrap();
    let update = helius_laserstream::grpc::SubscribeUpdate {
        update_oneof: Some(
            helius_laserstream::grpc::subscribe_update::UpdateOneof::Transaction(transaction()),
        ),
        ..Default::default()
    };
    indexer.stream = Box::pin(futures_util::stream::iter([Ok(update)]));
    let error = indexer.run(true).await.unwrap_err();
    assert!(error.to_string().contains("subscription ended"));
    assert_eq!(fixture.transfer_count(), 1);
    assert_eq!(fixture.last_indexed_slot(&mint), Some(0));
}

/// Finalized slot notifications advance quiet mints without transfer rows or checkpoint regression.
#[tokio::test(flavor = "multi_thread")]
async fn finalized_slots_advance_quiet_mints_and_resume_inclusively() {
    let mint = bs58::encode([3; 32]).into_string();
    let other = bs58::encode([7; 32]).into_string();
    let fixture = TemporaryDatabase::new(&[mint.clone(), other.clone()]);
    let mut indexer = init_worker(&config(fixture.path()), fixture.mint(&mint), 123).unwrap();
    let updates = [200, 199].map(|slot| SubscribeUpdate {
        update_oneof: Some(UpdateOneof::Slot(SubscribeUpdateSlot {
            slot,
            status: SlotStatus::SlotFinalized as i32,
            ..Default::default()
        })),
        ..Default::default()
    });
    for update in &updates {
        indexer.handle_update(update.clone()).unwrap();
        assert_eq!(indexer.last_indexed_slot, 200);
        assert_eq!(fixture.last_indexed_slot(&mint), Some(200));
    }
    indexer.stream = Box::pin(futures_util::stream::iter(updates.map(Ok)));

    let error = indexer.run(false).await.unwrap_err();
    assert!(error.to_string().contains("subscription ended"));
    assert_eq!(fixture.transfer_count(), 0);
    assert_eq!(fixture.last_indexed_slot(&mint), Some(200));
    assert_eq!(fixture.last_indexed_slot(&other), None);
    let reopened = init_worker(&config(fixture.path()), fixture.mint(&mint), 123).unwrap();
    assert_eq!(
        subscription_request(&reopened.mint, reopened.last_indexed_slot).from_slot,
        Some(200)
    );
}

/// Failed checkpoint writes must leave the in-memory cursor at the last persisted boundary.
#[test]
fn finalized_slot_persistence_failure_does_not_advance_worker_cursor() {
    let mint = bs58::encode([3; 32]).into_string();
    let fixture = TemporaryDatabase::new(std::slice::from_ref(&mint));
    let mut worker = init_worker(&config(fixture.path()), fixture.mint(&mint), 123).unwrap();
    fixture
        .connection()
        .execute_batch(
            "CREATE TRIGGER reject_progress BEFORE UPDATE ON mints
             BEGIN SELECT RAISE(ABORT, 'checkpoint write failed'); END;",
        )
        .unwrap();
    let error = worker
        .handle_update(SubscribeUpdate {
            update_oneof: Some(UpdateOneof::Slot(SubscribeUpdateSlot {
                slot: 200,
                status: SlotStatus::SlotFinalized as i32,
                ..Default::default()
            })),
            ..Default::default()
        })
        .unwrap_err();

    assert!(error.to_string().contains("checkpoint write failed"));
    assert_eq!(worker.last_indexed_slot, 0);
    assert_eq!(fixture.last_indexed_slot(&mint), Some(0));
}

/// Restarting partway through a checkpointed slot keeps later transactions without duplicating earlier ones.
#[tokio::test(flavor = "multi_thread")]
async fn mid_slot_restart_replays_committed_and_unprocessed_transactions() {
    let mint = bs58::encode([3; 32]).into_string();
    let fixture = TemporaryDatabase::new(std::slice::from_ref(&mint));
    let slot = SubscribeUpdate {
        update_oneof: Some(UpdateOneof::Slot(SubscribeUpdateSlot {
            slot: 123,
            status: SlotStatus::SlotFinalized as i32,
            ..Default::default()
        })),
        ..Default::default()
    };
    let first = SubscribeUpdate {
        update_oneof: Some(UpdateOneof::Transaction(transaction())),
        ..Default::default()
    };
    let mut second = transaction();
    let info = second.transaction.as_mut().unwrap();
    info.signature = vec![8; 64];
    info.index = 1;
    info.transaction.as_mut().unwrap().signatures = vec![info.signature.clone()];
    let second = SubscribeUpdate {
        update_oneof: Some(UpdateOneof::Transaction(second)),
        ..Default::default()
    };

    let mut indexer = init_worker(&config(fixture.path()), fixture.mint(&mint), 123).unwrap();
    indexer.stream = Box::pin(futures_util::stream::iter([
        Ok(slot.clone()),
        Ok(first.clone()),
    ]));
    let error = indexer.run(false).await.unwrap_err();
    assert!(error.to_string().contains("subscription ended"));
    assert_eq!(fixture.transfer_count(), 1);
    assert_eq!(fixture.last_indexed_slot(&mint), Some(123));

    let mut restarted = init_worker(&config(fixture.path()), fixture.mint(&mint), 123).unwrap();
    assert_eq!(
        subscription_request(&restarted.mint, restarted.last_indexed_slot).from_slot,
        Some(123)
    );
    restarted.stream = Box::pin(futures_util::stream::iter([
        Ok(slot),
        Ok(first),
        Ok(second),
    ]));
    let error = restarted.run(false).await.unwrap_err();
    assert!(error.to_string().contains("subscription ended"));
    assert_eq!(fixture.transfer_count(), 2);
    let signatures = fixture
        .connection()
        .prepare("SELECT signature FROM transfers ORDER BY transaction_index")
        .unwrap()
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        signatures,
        [
            bs58::encode([9; 64]).into_string(),
            bs58::encode([8; 64]).into_string()
        ]
    );
    assert_eq!(fixture.last_indexed_slot(&mint), Some(123));
}

/// Earlier slot statuses must not move a finalized worker's persisted checkpoint.
#[tokio::test(flavor = "multi_thread")]
async fn non_finalized_slot_notifications_do_not_advance_progress() {
    let mint = bs58::encode([3; 32]).into_string();
    let fixture = TemporaryDatabase::new(std::slice::from_ref(&mint));
    let mut indexer = init_worker(&config(fixture.path()), fixture.mint(&mint), 123).unwrap();
    let updates = [
        SlotStatus::SlotProcessed,
        SlotStatus::SlotConfirmed,
        SlotStatus::SlotFirstShredReceived,
        SlotStatus::SlotCompleted,
        SlotStatus::SlotCreatedBank,
        SlotStatus::SlotDead,
    ]
    .map(|status| {
        Ok(SubscribeUpdate {
            update_oneof: Some(UpdateOneof::Slot(SubscribeUpdateSlot {
                slot: 200,
                status: status as i32,
                ..Default::default()
            })),
            ..Default::default()
        })
    });
    indexer.stream = Box::pin(futures_util::stream::iter(updates));

    let error = indexer.run(false).await.unwrap_err();
    assert!(error.to_string().contains("subscription ended"));
    assert_eq!(fixture.last_indexed_slot(&mint), Some(0));
    assert_eq!(fixture.transfer_count(), 0);
}

/// Both SDK stream errors and synchronous processing errors retain the worker's mint address.
#[tokio::test(flavor = "multi_thread")]
async fn worker_errors_include_mint_context_without_advancing_progress() {
    let mint = bs58::encode([3; 32]).into_string();
    let mut invalid = transaction();
    invalid.transaction.as_mut().unwrap().meta = None;
    let invalid = SubscribeUpdate {
        update_oneof: Some(UpdateOneof::Transaction(invalid)),
        ..Default::default()
    };
    for (update, expected) in [
        (Ok(invalid), "missing transaction metadata"),
        (
            Err(helius_laserstream::LaserstreamError::StreamEnded),
            "Stream unexpectedly ended",
        ),
    ] {
        let fixture = TemporaryDatabase::new(std::slice::from_ref(&mint));
        let mut worker = init_worker(&config(fixture.path()), fixture.mint(&mint), 123).unwrap();
        worker.stream = Box::pin(futures_util::stream::iter([update]));
        let error = worker.run(false).await.unwrap_err();
        assert_eq!(error.to_string(), format!("mint {mint}: {expected}"));
        assert_eq!(fixture.transfer_count(), 0);
        assert_eq!(fixture.last_indexed_slot(&mint), Some(0));
    }
}
