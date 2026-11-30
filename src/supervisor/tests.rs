//! Checks task reconciliation and cancellation with isolated registries and local tasks.

use std::future::pending;

use crate::{rpc::RpcClient, test_support::DatabaseFile};

use tokio::sync::oneshot;

use super::*;

struct TestDatabase {
    file: DatabaseFile,
}

impl TestDatabase {
    /// Create an initialized on-disk registry without the default seeds.
    fn new() -> Self {
        let file = DatabaseFile::new();
        Database::open(file.path()).unwrap().initialize().unwrap();
        rusqlite::Connection::open(file.path())
            .unwrap()
            .execute("DELETE FROM mints", [])
            .unwrap();
        Self { file }
    }

    /// Register fixed token metadata so reconciliation can discover a new mint.
    fn insert(&self, address: &str) {
        rusqlite::Connection::open(self.file.path())
            .unwrap()
            .execute(
                "INSERT INTO mints (address, name, decimals, standard)
             VALUES (?1, ?1, 6, 'spl')",
                rusqlite::params![address],
            )
            .unwrap();
    }

    /// Read fresh registry state through the same query used by the supervisor.
    fn mints(&self) -> Vec<(Mint, Option<u64>)> {
        Database::open(self.file.path()).unwrap().mints().unwrap()
    }

    fn rpc(&self) -> RpcClient {
        let cfg = self.config();
        RpcClient::new(&cfg.rpc_endpoint, &cfg.api_key, cfg.max_rps, cfg.yaml).unwrap()
    }

    /// Use a deliberately invalid endpoint so scheduled test workers cannot contact a live service.
    fn config(&self) -> Config {
        Config {
            api_key: "dummy-key".into(),
            endpoint: "invalid-endpoint".into(),
            rpc_endpoint: "https://example.invalid".into(),
            max_rps: 10.try_into().unwrap(),
            database_path: self.file.path().to_owned(),
            backfill_threshold: 123,
            backfill_interval_default: 123,
            yaml: false,
        }
    }
}

/// Wait for task completion with a deadline instead of introducing arbitrary sleeps.
async fn finished(task: &AbortHandle) {
    tokio::time::timeout(Duration::from_secs(2), async {
        while !task.is_finished() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

/// Discovery reads stored progress, including empty processed slots, without mutating registry rows.
#[test]
fn registry_reads_use_stored_indexing_progress_without_writing_to_mints() {
    let fixture = TestDatabase::new();
    fixture.insert("saved");
    fixture.insert("empty");
    let connection = rusqlite::Connection::open(fixture.file.path()).unwrap();
    connection
        .execute_batch(
            "INSERT INTO transfers (
            slot_id, signature, transaction_index, instruction_index,
            inner_instruction_index, mint, source, destination, amount, transfer_type
         ) VALUES
            (123, 'latest', 0, 0, -1, 'saved', 'source', 'destination', '1', 'transfer'),
            (120, 'earlier', 0, 0, -1, 'saved', 'source', 'destination', '2', 'transfer');
         UPDATE mints SET first_indexed_slot = 100, last_indexed_slot = 200 WHERE address = 'saved';
         UPDATE mints SET last_indexed_slot = 201 WHERE address = 'empty';
         CREATE TRIGGER reject_registry_update BEFORE UPDATE ON mints
         BEGIN SELECT RAISE(ABORT, 'registry is read-only'); END;
         CREATE TRIGGER reject_registry_insert BEFORE INSERT ON mints
         BEGIN SELECT RAISE(ABORT, 'registry is read-only'); END;",
        )
        .unwrap();
    let database = Database::open(fixture.file.path()).unwrap();
    for _ in 0..3 {
        let mints = database.mints().unwrap();
        assert_eq!(mints.len(), 2);
        assert_eq!(mints[0].0.address, "empty");
        assert_eq!(mints[0].1, Some(201));
        assert_eq!(mints[1].0.address, "saved");
        assert_eq!(mints[1].1, Some(200));
        assert_eq!(mints[1].0.decimals, 6);
        assert_eq!(mints[1].0.standard, crate::model::TokenStandard::Spl);
        assert_eq!(database.mint("saved").unwrap(), Some(mints[1].clone()));
    }
    connection
        .execute(
            "INSERT INTO transfers (
            slot_id, signature, transaction_index, instruction_index,
            inner_instruction_index, mint, source, destination, amount, transfer_type
         ) VALUES (124, 'new', 0, 0, -1, 'saved', 'source', 'destination', '3', 'transfer')",
            [],
        )
        .unwrap();
    assert_eq!(database.mints().unwrap()[1].1, Some(200));
}

/// Reconciliation uses the loaded registry without rerunning database setup or seeding.
#[tokio::test(flavor = "multi_thread")]
async fn reconcile_uses_the_initialized_registry_without_reopening_or_seeding_it() {
    let fixture = TestDatabase::new();
    let rpc = fixture.rpc();
    let connection = rusqlite::Connection::open(fixture.file.path()).unwrap();
    connection
        .execute_batch(
            "CREATE TRIGGER reject_registry_insert BEFORE INSERT ON mints
         BEGIN SELECT RAISE(ABORT, 'registry is read-only'); END;",
        )
        .unwrap();
    let database = Database::open(fixture.file.path()).unwrap();
    let mut cfg = fixture.config();
    let unavailable_worker_path = fixture.file.directory.join("missing/transfers.sqlite");
    cfg.database_path = unavailable_worker_path.to_str().unwrap().to_owned();
    let mut tasks = JoinSet::new();
    let mut active = HashMap::new();
    reconcile(
        database.mints().unwrap(),
        &cfg,
        123,
        &rpc,
        &mut tasks,
        &mut active,
    );
    assert!(tasks.is_empty());
    assert!(active.is_empty());
    let count: i64 = connection
        .query_row("SELECT count(*) FROM mints", [], |row| row.get(0))
        .unwrap();
    assert_eq!(count, 0);
    assert!(!unavailable_worker_path.exists());
}

/// Worker resource acquisition failures must not disturb already running mint workers.
#[tokio::test(flavor = "multi_thread")]
async fn initialization_failure_does_not_start_a_task_or_stop_existing_mints() {
    let database = TestDatabase::new();
    let rpc = database.rpc();
    database.insert("unavailable");
    database.insert("live");
    let mut cfg = database.config();
    cfg.database_path = database
        .file
        .directory
        .join("missing/transfers.sqlite")
        .to_str()
        .unwrap()
        .to_owned();
    let mut tasks = JoinSet::new();
    let live = tasks.spawn(pending());
    let mut active = HashMap::from([("live".into(), live.clone())]);
    for _ in 0..2 {
        reconcile(database.mints(), &cfg, 123, &rpc, &mut tasks, &mut active);
        assert!(!active.contains_key("unavailable"));
        assert_eq!(active["live"].id(), live.id());
        assert_eq!(tasks.len(), 1);
    }
}

/// Only the failed worker is replaced when the registry is reconciled again.
#[tokio::test(flavor = "multi_thread")]
async fn failed_worker_is_reinitialized_without_restarting_other_mints() {
    let database = TestDatabase::new();
    let rpc = database.rpc();
    let address = bs58::encode([3; 32]).into_string();
    database.insert(&address);
    database.insert("live");
    let mut tasks = JoinSet::new();
    let failed = tasks.spawn(async { Err("test processing failure".into()) });
    let live = tasks.spawn(pending());
    let mut active = HashMap::from([
        (address.clone(), failed.clone()),
        ("live".into(), live.clone()),
    ]);
    finished(&failed).await;
    reconcile(
        database.mints(),
        &database.config(),
        123,
        &rpc,
        &mut tasks,
        &mut active,
    );
    assert_ne!(active[&address].id(), failed.id());
    assert_eq!(active["live"].id(), live.id());
    assert!(!live.is_finished());
}

/// Discovery polls must preserve the identity of an already active task.
#[tokio::test(flavor = "multi_thread")]
async fn repeated_registry_reads_do_not_duplicate_or_restart_running_workers() {
    let database = TestDatabase::new();
    let rpc = database.rpc();
    database.insert("live");
    let mut tasks = JoinSet::new();
    let live = tasks.spawn(pending());
    let mut active = HashMap::from([("live".into(), live.clone())]);
    for _ in 0..3 {
        reconcile(
            database.mints(),
            &database.config(),
            123,
            &rpc,
            &mut tasks,
            &mut active,
        );
    }
    assert_eq!(active.len(), 1);
    assert_eq!(active["live"].id(), live.id());
    assert_eq!(tasks.len(), 1);
}

/// Adding a registry row prepares one new worker without replacing existing ones.
#[tokio::test(flavor = "multi_thread")]
async fn discovers_and_initializes_new_mints_without_restarting_existing_workers() {
    let database = TestDatabase::new();
    let rpc = database.rpc();
    database.insert("live");
    let mut tasks = JoinSet::new();
    let live = tasks.spawn(pending());
    let mut active = HashMap::from([("live".into(), live.clone())]);
    reconcile(
        database.mints(),
        &database.config(),
        123,
        &rpc,
        &mut tasks,
        &mut active,
    );
    let address = bs58::encode([3; 32]).into_string();
    database.insert(&address);
    reconcile(
        database.mints(),
        &database.config(),
        123,
        &rpc,
        &mut tasks,
        &mut active,
    );
    assert!(active.contains_key(&address));
    assert_eq!(active["live"].id(), live.id());
    assert_eq!(tasks.len(), 2);
}

/// Cancellation must be scoped to the token removed from the registry.
#[tokio::test(flavor = "multi_thread")]
async fn removed_mint_is_cancelled_without_stopping_other_mints() {
    let database = TestDatabase::new();
    let rpc = database.rpc();
    database.insert("live");
    let mut tasks = JoinSet::new();
    let (owned, dropped) = oneshot::channel::<()>();
    let removed = tasks.spawn(async move {
        let _owned = owned;
        pending().await
    });
    let live = tasks.spawn(pending());
    let mut active = HashMap::from([("removed".into(), removed), ("live".into(), live.clone())]);
    reconcile(
        database.mints(),
        &database.config(),
        123,
        &rpc,
        &mut tasks,
        &mut active,
    );
    assert!(
        tokio::time::timeout(Duration::from_secs(2), dropped)
            .await
            .unwrap()
            .is_err()
    );
    assert!(!active.contains_key("removed"));
    assert_eq!(active["live"].id(), live.id());
    assert!(!live.is_finished());
}

/// A task panic must not prevent that mint from being retried or disturb healthy workers.
#[tokio::test(flavor = "multi_thread")]
async fn panicked_worker_is_reinitialized_without_stopping_other_mints() {
    let database = TestDatabase::new();
    let rpc = database.rpc();
    let address = bs58::encode([3; 32]).into_string();
    database.insert(&address);
    database.insert("live");
    let mut tasks = JoinSet::new();
    let panicked = tasks.spawn(async { panic!("test worker panic") });
    let live = tasks.spawn(pending());
    let mut active = HashMap::from([
        (address.clone(), panicked.clone()),
        ("live".into(), live.clone()),
    ]);
    finished(&panicked).await;
    reconcile(
        database.mints(),
        &database.config(),
        123,
        &rpc,
        &mut tasks,
        &mut active,
    );
    assert_ne!(active[&address].id(), panicked.id());
    assert_eq!(active["live"].id(), live.id());
    assert!(!live.is_finished());
}

/// Supervisor ownership of JoinSet must prevent detached workers after shutdown.
#[tokio::test(flavor = "multi_thread")]
async fn dropping_the_task_set_cancels_all_workers_even_with_abort_handles_alive() {
    let mut tasks: JoinSet<Result<()>> = JoinSet::new();
    let mut active = HashMap::new();
    let mut dropped = Vec::new();
    for address in ["first", "second"] {
        let (owned, receiver) = oneshot::channel::<()>();
        active.insert(
            address,
            tasks.spawn(async move {
                let _owned = owned;
                pending().await
            }),
        );
        dropped.push(receiver);
    }
    drop(tasks);
    for receiver in dropped {
        assert!(
            tokio::time::timeout(Duration::from_secs(2), receiver)
                .await
                .unwrap()
                .is_err()
        );
    }
    assert!(active.values().all(AbortHandle::is_finished));
}
