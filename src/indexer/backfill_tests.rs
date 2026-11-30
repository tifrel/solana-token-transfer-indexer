//! Exercises historical pagination, restart safety, and a deliberately small opt-in live window.

use super::*;
use crate::{
    indexer::BACKFILL_PAGE_SLOTS,
    rpc::tests::{block, serve, serve_by_slot, serve_reordered_blocks},
};
use futures_util::StreamExt;
use serde_json::{Value, json};

/// Encode the existing live fixture as raw getBlock JSON so both paths share expected transfers.
fn rpc_transfer(signature: u8) -> Value {
    let update = transaction();
    let info = update.transaction.unwrap();
    let message = info.transaction.unwrap().message.unwrap();
    let meta = info.meta.unwrap();
    let header = message.header.as_ref().unwrap();
    json!({
        "version": "legacy",
        "transaction": {
            "signatures": [bs58::encode([signature; 64]).into_string()],
            "message": {
                "header": {
                    "numRequiredSignatures": header.num_required_signatures,
                    "numReadonlySignedAccounts": header.num_readonly_signed_accounts,
                    "numReadonlyUnsignedAccounts": header.num_readonly_unsigned_accounts
                },
                "recentBlockhash": bs58::encode(&message.recent_blockhash).into_string(),
                "accountKeys": message.account_keys.iter().map(|key| bs58::encode(key).into_string()).collect::<Vec<_>>(),
                "instructions": message.instructions.iter().map(|instruction| json!({
                    "programIdIndex": instruction.program_id_index,
                    "accounts": instruction.accounts,
                    "data": bs58::encode(&instruction.data).into_string()
                })).collect::<Vec<_>>()
            }
        },
        "meta": {
            "err": null,
            "status": {"Ok": null},
            "fee": meta.fee,
            "preBalances": meta.pre_balances,
            "postBalances": meta.post_balances,
            "innerInstructions": [],
            "preTokenBalances": meta.pre_token_balances.iter().map(|balance| json!({
                "accountIndex": balance.account_index, "mint": balance.mint,
                "owner": balance.owner, "programId": balance.program_id,
                "uiTokenAmount": balance.ui_token_amount.as_ref().map(|amount| json!({
                    "amount": amount.amount,
                    "decimals": amount.decimals,
                    "uiAmount": amount.ui_amount,
                    "uiAmountString": amount.ui_amount_string
                }))
            })).collect::<Vec<_>>(),
            "postTokenBalances": [],
            "loadedAddresses": {"writable": [], "readonly": []}
        }
    })
}

/// Pages overlap inclusively, account for skipped slots, and stop relative to the refreshed head.
#[tokio::test(flavor = "multi_thread")]
async fn pages_refresh_head_preserve_indexes_and_handoff_inclusively() {
    let mint = bs58::encode([3; 32]).into_string();
    let fixture = TemporaryDatabase::new(std::slice::from_ref(&mint));
    let first = rpc_transfer(9);
    let mut unrelated = first.clone();
    unrelated["transaction"]["message"]["accountKeys"][2] =
        json!(bs58::encode([7; 32]).into_string());
    unrelated["meta"]["preTokenBalances"] = json!([]);
    let mut failed = first.clone();
    failed["meta"]["err"] = json!({"InstructionError": [0, "InvalidArgument"]});
    failed["meta"]["status"] = json!({"Err": failed["meta"]["err"]});
    let first_block = block(vec![unrelated, first]);
    let first_end = 10 + BACKFILL_PAGE_SLOTS - 1;
    let second_end = first_end + BACKFILL_PAGE_SLOTS - 1;
    let third_end = second_end + BACKFILL_PAGE_SLOTS - 1;
    let initial_head = third_end + 3;
    let refreshed_head = initial_head + 10;
    let (endpoint, server) = serve_by_slot(
        vec![
            json!({"result": [first_end]}),
            json!({"result": refreshed_head}),
            json!({"result": [first_end, first_end + 1]}),
            json!({"result": refreshed_head}),
            json!({"result": []}),
            json!({"result": refreshed_head}),
        ],
        vec![
            (first_end, json!({"result": first_block.clone()})),
            (first_end, json!({"result": first_block})),
            (
                first_end + 1,
                json!({"result": block(vec![failed, rpc_transfer(8)])}),
            ),
        ],
    );
    let mut cfg = config(fixture.path());
    cfg.rpc_endpoint = endpoint;
    cfg.backfill_threshold = 100;
    let mut registered = fixture.mint(&mint);
    registered.1 = Some(10);
    fixture
        .connection()
        .execute("UPDATE mints SET last_indexed_slot = 10", [])
        .unwrap();
    let mut worker = init_worker(&cfg, registered, initial_head).unwrap();
    worker.catch_up().await.unwrap();

    assert!(!worker.needs_backfill());
    assert_eq!(worker.last_indexed_slot, third_end);
    assert_eq!(worker.head_slot, refreshed_head);
    assert_eq!(fixture.last_indexed_slot(&mint), Some(third_end));
    assert_eq!(
        subscription_request(&worker.mint, worker.last_indexed_slot).from_slot,
        Some(third_end)
    );
    assert_eq!(fixture.transfer_count(), 2);
    let positions = fixture
        .connection()
        .prepare("SELECT slot_id, transaction_index FROM transfers ORDER BY slot_id")
        .unwrap()
        .query_map([], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        positions,
        [(first_end as i64, 1), (first_end as i64 + 1, 1)]
    );
    let requests = server.join().unwrap();
    let ranges: Vec<_> = requests
        .iter()
        .filter(|request| request["method"] == "getBlocks")
        .map(|request| {
            (
                request["params"][0].as_u64().unwrap(),
                request["params"][1].as_u64().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        ranges,
        [
            (10, first_end),
            (first_end, second_end),
            (second_end, third_end)
        ]
    );
}

/// Advancing past the cutoff leaves enough replay margin to hand off when the head moves.
#[tokio::test(flavor = "multi_thread")]
async fn advancing_head_does_not_keep_backfill_chasing_the_cutoff() {
    let mint = bs58::encode([3; 32]).into_string();
    let fixture = TemporaryDatabase::new(std::slice::from_ref(&mint));
    fixture
        .connection()
        .execute("UPDATE mints SET last_indexed_slot = 200", [])
        .unwrap();
    let page_end = 200 + BACKFILL_PAGE_SLOTS - 1;
    let initial_head = page_end + 11;
    let refreshed_head = initial_head + 3;
    let (endpoint, server) = serve(vec![
        json!({"result": [210]}),
        json!({"result": block(vec![rpc_transfer(9)])}),
        json!({"result": refreshed_head}),
    ]);
    let mut cfg = config(fixture.path());
    cfg.rpc_endpoint = endpoint;
    cfg.backfill_threshold = 100;
    let mut worker = init_worker(&cfg, fixture.mint(&mint), initial_head).unwrap();
    worker.catch_up().await.unwrap();

    assert_eq!(worker.head_slot, refreshed_head);
    assert!(!worker.needs_backfill());
    assert_eq!(worker.last_indexed_slot, page_end);
    assert_eq!(fixture.last_indexed_slot(&mint), Some(page_end));
    assert_eq!(
        subscription_request(&worker.mint, worker.last_indexed_slot).from_slot,
        Some(page_end)
    );
    assert_eq!(fixture.transfer_count(), 1);
    let requests = server.join().unwrap();
    assert_eq!(
        requests.len(),
        3,
        "handoff must not fetch another tiny page"
    );
    assert_eq!(
        requests[0]["params"],
        json!([200, page_end, {"commitment": "finalized"}])
    );
}

/// A zero threshold still hands off at the sampled head instead of chasing newer slots forever.
#[tokio::test(flavor = "multi_thread")]
async fn reaching_sampled_head_hands_off_without_another_head_query() {
    let mint = bs58::encode([3; 32]).into_string();
    let fixture = TemporaryDatabase::new(std::slice::from_ref(&mint));
    fixture
        .connection()
        .execute("UPDATE mints SET last_indexed_slot = 200", [])
        .unwrap();
    let (endpoint, server) = serve(vec![
        json!({"result": [210]}),
        json!({"result": block(vec![rpc_transfer(9)])}),
    ]);
    let mut cfg = config(fixture.path());
    cfg.rpc_endpoint = endpoint;
    cfg.backfill_threshold = 0;
    let mut worker = init_worker(&cfg, fixture.mint(&mint), 210).unwrap();
    worker.catch_up().await.unwrap();

    assert_eq!(worker.last_indexed_slot, 210);
    assert_eq!(fixture.last_indexed_slot(&mint), Some(210));
    assert_eq!(
        subscription_request(&worker.mint, worker.last_indexed_slot).from_slot,
        Some(210)
    );
    assert_eq!(fixture.transfer_count(), 1);
    let requests = server.join().unwrap();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0]["method"], "getBlocks");
    assert_eq!(requests[1]["method"], "getBlock");
}

/// Overlapping fetches must persist chronologically after reverse replies.
#[tokio::test(flavor = "multi_thread")]
async fn overlapping_block_fetches_persist_in_slot_order() {
    let mint = bs58::encode([3; 32]).into_string();
    let fixture = TemporaryDatabase::new(std::slice::from_ref(&mint));
    fixture
        .connection()
        .execute_batch(
            "UPDATE mints SET last_indexed_slot = 8;
             CREATE TABLE persisted_slots (sequence INTEGER PRIMARY KEY, slot INTEGER NOT NULL);
             CREATE TRIGGER capture_transfer_order AFTER INSERT ON transfers
             BEGIN INSERT INTO persisted_slots (slot) VALUES (NEW.slot_id); END;",
        )
        .unwrap();
    let slots: Vec<u64> = (10..26).step_by(2).collect();
    let through_slot = slots.last().unwrap() + 2;
    let (endpoint, server) = serve_reordered_blocks(
        slots
            .iter()
            .map(|&slot| {
                (
                    slot,
                    json!({"result": block(vec![rpc_transfer(slot as u8)])}),
                )
            })
            .collect(),
    );
    let mut cfg = config(fixture.path());
    cfg.rpc_endpoint = endpoint;
    let mut worker = init_worker(&cfg, fixture.mint(&mint), 123).unwrap();
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        worker.backfill_batch(through_slot),
    )
    .await;
    let requests = server.join().unwrap();
    result.expect("parallel backfill timed out").unwrap();

    let persisted = fixture
        .connection()
        .prepare("SELECT slot FROM persisted_slots ORDER BY sequence")
        .unwrap()
        .query_map([], |row| row.get::<_, i64>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        persisted,
        slots.iter().map(|&slot| slot as i64).collect::<Vec<_>>()
    );
    assert_eq!(fixture.transfer_count(), slots.len() as i64);
    assert_eq!(fixture.last_indexed_slot(&mint), Some(through_slot));
    assert_eq!(worker.last_indexed_slot, through_slot);
    assert_eq!(requests.len(), slots.len() + 1);
    assert_eq!(
        requests[0]["params"],
        json!([8, through_slot, {"commitment": "finalized"}])
    );
}

/// A buffered later success must not move progress past an earlier null or RPC error.
#[tokio::test(flavor = "multi_thread")]
async fn later_block_success_cannot_skip_an_earlier_fetch_failure() {
    for failure in [
        json!({"result": null}),
        json!({"error": {"code": -32004, "message": "Block not available"}}),
    ] {
        let mint = bs58::encode([3; 32]).into_string();
        let fixture = TemporaryDatabase::new(std::slice::from_ref(&mint));
        fixture
            .connection()
            .execute("UPDATE mints SET last_indexed_slot = 8", [])
            .unwrap();
        let slots: Vec<u64> = (10..26).step_by(2).collect();
        let through_slot = slots.last().unwrap() + 2;
        let (endpoint, server) = serve_reordered_blocks(
            slots
                .iter()
                .map(|&slot| {
                    let response = if slot == 10 {
                        failure.clone()
                    } else {
                        json!({"result": block(vec![rpc_transfer(slot as u8)])})
                    };
                    (slot, response)
                })
                .collect(),
        );
        let mut cfg = config(fixture.path());
        cfg.rpc_endpoint = endpoint;
        let mut worker = init_worker(&cfg, fixture.mint(&mint), 123).unwrap();
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(20),
            worker.backfill_batch(through_slot),
        )
        .await;
        let requests = server.join().unwrap();
        let error = result
            .expect("parallel backfill timed out")
            .unwrap_err()
            .to_string();

        assert!(error.contains("getBlock slot 10"), "{error}");
        let expected = if failure.get("error").is_some() {
            "-32004"
        } else {
            "null"
        };
        assert!(error.contains(expected), "{error}");
        assert_eq!(fixture.transfer_count(), 0);
        assert_eq!(fixture.last_indexed_slot(&mint), Some(8));
        assert_eq!(worker.last_indexed_slot, 8);
        assert_eq!(
            requests.len(),
            slots.len() + 1,
            "all listed blocks are fetched once, without retry"
        );
    }
}

/// A partial block keeps the previous checkpoint; replay deduplicates its committed transactions.
#[tokio::test(flavor = "multi_thread")]
async fn partial_historical_block_is_replayed_after_failure() {
    let mint = bs58::encode([3; 32]).into_string();
    let fixture = TemporaryDatabase::new(std::slice::from_ref(&mint));
    fixture
        .connection()
        .execute("UPDATE mints SET last_indexed_slot = 8", [])
        .unwrap();
    let mut broken = rpc_transfer(8);
    broken["transaction"]["message"]["instructions"][0]["data"] = json!("");
    let (endpoint, server) = serve(vec![
        json!({"result": [10]}),
        json!({"result": block(vec![rpc_transfer(9), broken])}),
    ]);
    let mut cfg = config(fixture.path());
    cfg.rpc_endpoint = endpoint;
    let mut worker = init_worker(&cfg, fixture.mint(&mint), 123).unwrap();
    assert!(
        worker
            .backfill_batch(20)
            .await
            .unwrap_err()
            .to_string()
            .contains("no discriminator")
    );
    assert_eq!(fixture.last_indexed_slot(&mint), Some(8));
    assert_eq!(worker.last_indexed_slot, 8);
    assert_eq!(fixture.transfer_count(), 1);
    server.join().unwrap();
    drop(worker);

    let (endpoint, server) = serve(vec![
        json!({"result": [10]}),
        json!({"result": block(vec![rpc_transfer(9), rpc_transfer(8)])}),
    ]);
    cfg.rpc_endpoint = endpoint;
    let mut restarted = init_worker(&cfg, fixture.mint(&mint), 123).unwrap();
    restarted.backfill_batch(20).await.unwrap();
    assert_eq!(fixture.transfer_count(), 2);
    assert_eq!(restarted.last_indexed_slot, 20);
    assert_eq!(fixture.last_indexed_slot(&mint), Some(20));
    assert_eq!(server.join().unwrap()[0]["params"][0], 8);
}

/// Neither a completed block nor a skipped range advances memory before its checkpoint is committed.
#[tokio::test(flavor = "multi_thread")]
async fn checkpoint_persistence_failure_keeps_the_last_committed_worker_cursor() {
    for (rejected_slot, expected_cursor) in [(10, 8), (20, 10)] {
        let mint = bs58::encode([3; 32]).into_string();
        let fixture = TemporaryDatabase::new(std::slice::from_ref(&mint));
        fixture
            .connection()
            .execute_batch(&format!(
                "UPDATE mints SET last_indexed_slot = 8;
                 CREATE TRIGGER reject_progress BEFORE UPDATE ON mints
                 WHEN NEW.last_indexed_slot = {rejected_slot}
                 BEGIN SELECT RAISE(ABORT, 'checkpoint write failed'); END;"
            ))
            .unwrap();
        let (endpoint, server) = serve(vec![
            json!({"result": [10]}),
            json!({"result": block(vec![])}),
        ]);
        let mut cfg = config(fixture.path());
        cfg.rpc_endpoint = endpoint;
        let mut worker = init_worker(&cfg, fixture.mint(&mint), 123).unwrap();
        let error = worker.backfill_batch(20).await.unwrap_err();

        assert!(error.to_string().contains("checkpoint write failed"));
        assert_eq!(worker.last_indexed_slot, expected_cursor);
        assert_eq!(fixture.last_indexed_slot(&mint), Some(expected_cursor));
        assert_eq!(fixture.transfer_count(), 0);
        assert_eq!(server.join().unwrap().len(), 2);
    }
}

/// Optional SDK transaction lists must not turn incomplete blocks into completed checkpoints.
#[tokio::test(flavor = "multi_thread")]
async fn missing_transactions_do_not_advance_progress() {
    for omitted in [true, false] {
        let mint = bs58::encode([3; 32]).into_string();
        let fixture = TemporaryDatabase::new(std::slice::from_ref(&mint));
        fixture
            .connection()
            .execute("UPDATE mints SET last_indexed_slot = 8", [])
            .unwrap();
        let mut incomplete = block(vec![]);
        if omitted {
            incomplete.as_object_mut().unwrap().remove("transactions");
        } else {
            incomplete["transactions"] = Value::Null;
        }
        let (endpoint, server) =
            serve(vec![json!({"result": [10]}), json!({"result": incomplete})]);
        let mut cfg = config(fixture.path());
        cfg.rpc_endpoint = endpoint;
        let mut worker = init_worker(&cfg, fixture.mint(&mint), 123).unwrap();
        let error = worker.backfill_batch(20).await.unwrap_err().to_string();

        assert!(error.contains("transactions"), "{error}");
        assert_eq!(fixture.last_indexed_slot(&mint), Some(8));
        assert_eq!(worker.last_indexed_slot, 8);
        assert_eq!(fixture.transfer_count(), 0);
        assert_eq!(server.join().unwrap().len(), 2);
    }
}

/// Invalid enumeration cannot move a checkpoint or cause blocks outside the requested range to be fetched.
#[tokio::test(flavor = "multi_thread")]
async fn invalid_block_listing_does_not_advance_progress() {
    let mint = bs58::encode([3; 32]).into_string();
    let fixture = TemporaryDatabase::new(std::slice::from_ref(&mint));
    fixture
        .connection()
        .execute("UPDATE mints SET last_indexed_slot = 10", [])
        .unwrap();
    for slots in [vec![9], vec![21], vec![12, 11], vec![10, 10]] {
        let (endpoint, server) = serve(vec![json!({"result": slots})]);
        let mut cfg = config(fixture.path());
        cfg.rpc_endpoint = endpoint;
        let mut worker = init_worker(&cfg, fixture.mint(&mint), 123).unwrap();
        assert!(
            worker
                .backfill_batch(20)
                .await
                .unwrap_err()
                .to_string()
                .contains("invalid slot list")
        );
        assert_eq!(fixture.last_indexed_slot(&mint), Some(10));
        assert_eq!(worker.last_indexed_slot, 10);
        assert_eq!(fixture.transfer_count(), 0);
        server.join().unwrap();
    }
}

/// Read about 30 seconds on devnet and compare persisted HTTP results with finalized gRPC replay.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "uses local Helius credentials and roughly 75 getBlock calls; devnet only"]
async fn live_last_30_seconds_matches_laserstream() -> crate::Result<()> {
    let mut cfg = crate::get_config()?;
    if !cfg.rpc_endpoint.contains("devnet") || !cfg.endpoint.contains("devnet") {
        return Err("this small live check requires devnet HTTP and LaserStream endpoints".into());
    }
    let rpc = crate::rpc::RpcClient::new(&cfg.rpc_endpoint, &cfg.api_key, cfg.max_rps, cfg.yaml)?;
    let end = rpc.get_slot().await?;
    let start = end.saturating_sub(74);
    let mint = "4zMMC9srt5Ri5X14GAgXhaHii3GnPAEERYPJgZJDncDU".to_owned();
    let historical = TemporaryDatabase::new(std::slice::from_ref(&mint));
    let streamed = TemporaryDatabase::new(std::slice::from_ref(&mint));
    historical
        .connection()
        .execute("UPDATE mints SET last_indexed_slot = ?1", [start as i64])?;
    streamed
        .connection()
        .execute("UPDATE mints SET last_indexed_slot = ?1", [start as i64])?;
    cfg.database_path = historical.path().to_owned();
    let (metadata, last_indexed_slot) = historical.mint(&mint);
    let mut historical_worker =
        MintIndexerWorker::init(&cfg, metadata, last_indexed_slot, end, &rpc)?;
    tokio::time::timeout(
        std::time::Duration::from_secs(150),
        historical_worker.backfill_batch(end),
    )
    .await??;
    assert_eq!(historical.last_indexed_slot(&mint), Some(end));

    cfg.database_path = streamed.path().to_owned();
    let (metadata, last_indexed_slot) = streamed.mint(&mint);
    let mut stream_worker = MintIndexerWorker::init(&cfg, metadata, last_indexed_slot, end, &rpc)?;
    tokio::time::timeout(std::time::Duration::from_secs(60), async {
        while let Some(update) = stream_worker.stream.next().await {
            let update = update?;
            match &update.update_oneof {
                Some(UpdateOneof::Slot(slot))
                    if slot.status == SlotStatus::SlotFinalized as i32 && slot.slot > end =>
                {
                    return Ok::<_, crate::Error>(());
                }
                Some(UpdateOneof::Transaction(transaction))
                    if transaction.slot >= start && transaction.slot <= end =>
                {
                    tokio::task::block_in_place(|| stream_worker.process(transaction))?;
                }
                _ => {}
            }
        }
        Err("live replay ended before the comparison window was complete".into())
    })
    .await??;

    let connection = historical.connection();
    connection.execute("ATTACH DATABASE ?1 AS streamed", [streamed.path()])?;
    for (left, right) in [("main", "streamed"), ("streamed", "main")] {
        let differences: i64 = connection.query_row(&format!(
            "SELECT count(*) FROM (SELECT * FROM {left}.transfers EXCEPT SELECT * FROM {right}.transfers)"
        ), [], |row| row.get(0))?;
        assert_eq!(
            differences, 0,
            "historical and streamed transfer rows differ"
        );
    }
    println!(
        "devnet slots {start}..={end}: {} historical transfers, {} streamed transfers; rows match exactly",
        historical.transfer_count(),
        streamed.transfer_count()
    );
    Ok(())
}
