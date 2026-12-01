use super::*;
use crate::model::{TokenStandard, Transfer, TransferType};
use helius_laserstream::{
    grpc::{SubscribeUpdateSlot, SubscribeUpdateTransactionInfo},
    solana::storage::confirmed_block::{
        CompiledInstruction, InnerInstruction, InnerInstructions, Message, TokenBalance,
        Transaction, TransactionStatusMeta,
    },
};
use rusqlite::{Connection, params};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::oneshot,
    task::JoinHandle,
};

const SPL_TOKEN: &str = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA";
const TOKEN_2022: &str = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb";

fn address(byte: u8) -> String {
    bs58::encode([byte; 32]).into_string()
}

fn mints() -> [Mint; 2] {
    [
        Mint {
            address: address(3),
            name: "Token A".into(),
            decimals: 6,
            standard: TokenStandard::Spl,
        },
        Mint {
            address: address(7),
            name: "Token B".into(),
            decimals: 6,
            standard: TokenStandard::Token2022,
        },
    ]
}

// Shared memory lets restarted workers reopen the same database without temporary files.
fn setup(name: &str) -> (crate::Config, Connection) {
    let path = format!("file:{name}?mode=memory&cache=shared");
    let database = Database::connect(&path).unwrap();
    database.initialize().unwrap();
    let connection = Connection::open(&path).unwrap();
    connection.execute("DELETE FROM mints", []).unwrap();
    for mint in mints() {
        connection
            .execute(
                "INSERT INTO mints (address, name, decimals, standard, last_indexed_slot)
             VALUES (?1, ?2, 6, ?3, 99)",
                params![
                    mint.address,
                    mint.name,
                    if mint.standard == TokenStandard::Spl { "spl" } else { "token-2022" }
                ],
            )
            .unwrap();
    }
    let cfg = crate::Config {
        api_key: "test-key".into(),
        laserstream_endpoint: "https://example.invalid".into(),
        rpc_endpoint: "https://example.invalid".into(),
        max_rps: 10.try_into().unwrap(),
        database_path: path,
        backfill_threshold: 2,
        backfill_interval_default: 100,
    };
    (cfg, connection)
}

fn worker(cfg: &crate::Config, mint: &Mint, head: u64) -> MintIndexerWorker {
    let rpc = RpcClient::new(&cfg.rpc_endpoint, &cfg.api_key, cfg.max_rps).unwrap();
    MintIndexerWorker::init(cfg, mint.clone(), head, &rpc).unwrap()
}

fn stored_progress(connection: &Connection, mint: &Mint) -> (u64, u64) {
    connection
        .query_row(
            "SELECT last_indexed_slot, (SELECT count(*) FROM transfers WHERE mint = ?1)
         FROM mints WHERE address = ?1",
            [&mint.address],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap()
}

fn transfer_data(tag: u8, amount: u64) -> Vec<u8> {
    let mut data = if tag == 26 { vec![26, 1] } else { vec![tag] };
    data.extend_from_slice(&amount.to_le_bytes());
    if tag != 3 {
        data.push(6);
    }
    if tag == 26 {
        data.extend_from_slice(&1_u64.to_le_bytes());
    }
    data
}

/// A swap has an outer SPL transfer, a reverse SPL CPI, and a Token-2022 fee-bearing CPI.
fn laserstream_transaction(slot: u64, signature: u8) -> SubscribeUpdateTransaction {
    let balances: Vec<_> = [
        (1, 3, 21, SPL_TOKEN),
        (3, 3, 22, SPL_TOKEN),
        (6, 7, 23, TOKEN_2022),
        (8, 7, 24, TOKEN_2022),
    ]
    .into_iter()
    .map(|(account_index, mint, owner, program)| TokenBalance {
        account_index,
        mint: address(mint),
        owner: address(owner),
        program_id: program.into(),
        ..Default::default()
    })
    .collect();
    SubscribeUpdateTransaction {
        slot,
        transaction: Some(SubscribeUpdateTransactionInfo {
            signature: vec![signature; 64],
            transaction: Some(Transaction {
                message: Some(Message {
                    account_keys: vec![
                        vec![9; 32],
                        vec![1; 32],
                        vec![3; 32],
                        vec![2; 32],
                        bs58::decode(SPL_TOKEN).into_vec().unwrap(),
                        vec![5; 32],
                        vec![6; 32],
                        vec![7; 32],
                        vec![8; 32],
                        bs58::decode(TOKEN_2022).into_vec().unwrap(),
                    ],
                    instructions: vec![
                        CompiledInstruction {
                            program_id_index: 4,
                            accounts: vec![1, 2, 3, 0],
                            data: transfer_data(12, 10),
                        },
                        CompiledInstruction { program_id_index: 5, ..Default::default() },
                    ],
                    ..Default::default()
                }),
                ..Default::default()
            }),
            meta: Some(TransactionStatusMeta {
                pre_token_balances: balances,
                inner_instructions: vec![InnerInstructions {
                    index: 1,
                    instructions: vec![
                        InnerInstruction {
                            program_id_index: 4,
                            accounts: vec![3, 1, 0],
                            data: transfer_data(3, 10),
                            ..Default::default()
                        },
                        InnerInstruction {
                            program_id_index: 9,
                            accounts: vec![6, 7, 8, 0],
                            data: transfer_data(26, 20),
                            ..Default::default()
                        },
                    ],
                }],
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn rpc_transaction(update: &SubscribeUpdateTransaction) -> Value {
    let info = update.transaction.as_ref().unwrap();
    let message = info.transaction.as_ref().unwrap().message.as_ref().unwrap();
    let meta = info.meta.as_ref().unwrap();
    json!({
        "version": "legacy",
        "transaction": {
            "signatures": [bs58::encode(&info.signature).into_string()],
            "message": {
                "header": {"numRequiredSignatures": 1, "numReadonlySignedAccounts": 0, "numReadonlyUnsignedAccounts": 0},
                "recentBlockhash": address(30),
                "accountKeys": message.account_keys.iter().map(|key| bs58::encode(key).into_string()).collect::<Vec<_>>(),
                "instructions": message.instructions.iter().map(|i| json!({"programIdIndex": i.program_id_index, "accounts": i.accounts, "data": bs58::encode(&i.data).into_string()})).collect::<Vec<_>>()
            }
        },
        "meta": {
            "err": null, "status": {"Ok": null}, "fee": 0,
            "preBalances": vec![0; message.account_keys.len()], "postBalances": vec![0; message.account_keys.len()],
            "innerInstructions": meta.inner_instructions.iter().map(|group| json!({"index": group.index,
                "instructions": group.instructions.iter().map(|i| json!({"programIdIndex": i.program_id_index, "accounts": i.accounts, "data": bs58::encode(&i.data).into_string()})).collect::<Vec<_>>()
            })).collect::<Vec<_>>(),
            "preTokenBalances": meta.pre_token_balances.iter().map(|balance| json!({
                "accountIndex": balance.account_index, "mint": balance.mint, "owner": balance.owner, "programId": balance.program_id,
                "uiTokenAmount": {"amount": "0", "decimals": 6, "uiAmountString": "0"}
            })).collect::<Vec<_>>(),
            "postTokenBalances": [], "loadedAddresses": {"writable": [], "readonly": []}
        }
    })
}

fn block(slot: u64, signature: u8) -> Value {
    json!({
        "previousBlockhash": address(29), "blockhash": address(30), "parentSlot": 0,
        "transactions": [rpc_transaction(&laserstream_transaction(slot, signature))]
    })
}

fn finalized_slot(slot: u64) -> SubscribeUpdate {
    SubscribeUpdate {
        update_oneof: Some(UpdateOneof::Slot(SubscribeUpdateSlot {
            slot,
            status: SlotStatus::SlotFinalized as i32,
            ..Default::default()
        })),
        ..Default::default()
    }
}

// Reverse replies exercise ordered ingestion; the gate holds backfill while live work runs.
async fn serve_blocks(
    blocks: Vec<(u64, Value)>,
    gate: Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>,
) -> (String, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (mut stream, request) = receive(&listener).await;
        assert_eq!(request["method"], "getBlocks");
        respond(&mut stream, json!(blocks.iter().map(|(slot, _)| *slot).collect::<Vec<_>>())).await;
        let mut pending = Vec::new();
        for _ in &blocks {
            pending.push(receive(&listener).await);
        }
        pending.sort_by_key(|(_, request)| request["params"][0].as_u64().unwrap());
        if let Some((started, release)) = gate {
            started.send(()).unwrap();
            release.await.unwrap();
        }
        for (mut stream, request) in pending.into_iter().rev() {
            assert_eq!(request["method"], "getBlock");
            let slot = request["params"][0].as_u64().unwrap();
            let response = blocks.iter().find(|(expected, _)| *expected == slot).unwrap().1.clone();
            respond(&mut stream, response).await;
        }
    });
    (endpoint, server)
}

async fn receive(listener: &TcpListener) -> (TcpStream, Value) {
    tokio::time::timeout(Duration::from_secs(10), async {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut reader = BufReader::new(&mut stream);
        let mut length = 0;
        loop {
            let mut line = String::new();
            assert_ne!(reader.read_line(&mut line).await.unwrap(), 0, "incomplete RPC request");
            if line == "\r\n" {
                break;
            }
            if let Some((name, value)) = line.split_once(':')
                && name.eq_ignore_ascii_case("content-length")
            {
                length = value.trim().parse().unwrap();
            }
        }
        let mut body = vec![0; length];
        reader.read_exact(&mut body).await.unwrap();
        (stream, serde_json::from_slice(&body).unwrap())
    })
    .await
    .unwrap()
}

async fn respond(stream: &mut TcpStream, result: Value) {
    let body = json!({"jsonrpc": "2.0", "id": 1, "result": result}).to_string();
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(response.as_bytes()).await.unwrap();
}

#[test]
fn unified_ingestion() {
    let spl = Transfer {
        slot: 100,
        signature: bs58::encode([7; 64]).into_string(),
        transaction_index: 0,
        transfer_type: TransferType::TransferChecked,
        instruction_index: 0,
        inner_instruction_index: None,
        mint: address(3),
        source: address(1),
        destination: address(2),
        source_owner: Some(address(21)),
        destination_owner: Some(address(22)),
        amount: 10,
        fee: None,
    };
    let reverse = Transfer {
        transfer_type: TransferType::Transfer,
        instruction_index: 1,
        inner_instruction_index: Some(0),
        source: address(2),
        destination: address(1),
        source_owner: Some(address(22)),
        destination_owner: Some(address(21)),
        ..spl.clone()
    };
    let token2022 = Transfer {
        transfer_type: TransferType::TransferCheckedWithFee,
        instruction_index: 1,
        inner_instruction_index: Some(1),
        mint: address(7),
        source: address(6),
        destination: address(8),
        source_owner: Some(address(23)),
        destination_owner: Some(address(24)),
        amount: 20,
        fee: Some(1),
        ..spl.clone()
    };
    let live = laserstream_transaction(100, 7);
    let [first, second] = mints();
    for (mint, expected) in [(first, vec![spl, reverse]), (second, vec![token2022])] {
        let historical = transaction_update(
            100,
            0,
            serde_json::from_value(rpc_transaction(&live)).unwrap(),
            &mint.address,
        )
        .unwrap()
        .unwrap();
        assert_eq!(extract_transfers(&live, &mint).unwrap(), expected);
        assert_eq!(extract_transfers(&historical, &mint).unwrap(), expected);
    }
}

#[test]
fn mint_isolation() {
    let (cfg, connection) = setup("mint-isolation");
    let [first, second] = mints();
    let mut first_worker = worker(&cfg, &first, 105);
    let mut second_worker = worker(&cfg, &second, 105);
    assert_eq!(first_worker.process_transaction(&laserstream_transaction(100, 7)).unwrap(), 2);
    assert_eq!(second_worker.process_transaction(&laserstream_transaction(100, 7)).unwrap(), 1);
    assert_eq!(stored_progress(&connection, &first), (99, 2));
    assert_eq!(stored_progress(&connection, &second), (99, 1));
}

#[tokio::test(flavor = "multi_thread")]
async fn historical_backfill_ordering() {
    let (mut cfg, connection) = setup("backfill-ordering");
    connection
        .execute_batch(
            "CREATE TABLE checkpoints (slot INTEGER);
        CREATE TRIGGER record_progress AFTER UPDATE OF last_indexed_slot ON mints
        WHEN NEW.last_indexed_slot != OLD.last_indexed_slot
        BEGIN INSERT INTO checkpoints VALUES (NEW.last_indexed_slot); END;",
        )
        .unwrap();
    let (endpoint, server) =
        serve_blocks(vec![(100, block(100, 7)), (102, block(102, 8)), (104, block(104, 9))], None)
            .await;
    cfg.rpc_endpoint = endpoint;
    let mut worker = worker(&cfg, &mints()[0], 105);
    tokio::time::timeout(Duration::from_secs(10), worker.backfill()).await.unwrap().unwrap();
    server.await.unwrap();
    let checkpoints = connection
        .prepare("SELECT slot FROM checkpoints ORDER BY rowid")
        .unwrap()
        .query_map([], |row| row.get::<_, u64>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(checkpoints, [100, 102, 104, 105]);
}

#[tokio::test(flavor = "multi_thread")]
async fn historical_to_live_handover() {
    let (mut cfg, connection) = setup("historical-handover");
    let (endpoint, server) =
        serve_blocks(vec![(100, block(100, 7)), (105, block(105, 8))], None).await;
    cfg.rpc_endpoint = endpoint;
    let mint = &mints()[0];
    let mut worker = worker(&cfg, mint, 105);
    assert!(worker.needs_backfill());
    tokio::time::timeout(Duration::from_secs(10), worker.backfill()).await.unwrap().unwrap();
    server.await.unwrap();
    assert!(!worker.needs_backfill());
    let request = subscription_request(mint, worker.last_indexed_slot);
    assert_eq!(request.from_slot, Some(105));
    assert_eq!(request.commitment, Some(CommitmentLevel::Finalized as i32));
    for (slot, signature) in [(105, 8), (106, 9)] {
        worker
            .handle_update(SubscribeUpdate {
                update_oneof: Some(UpdateOneof::Transaction(laserstream_transaction(
                    slot, signature,
                ))),
                ..Default::default()
            })
            .unwrap();
    }
    worker.handle_update(finalized_slot(106)).unwrap();
    let rows = connection
        .prepare("SELECT slot_id, count(*) FROM transfers GROUP BY slot_id ORDER BY slot_id")
        .unwrap()
        .query_map([], |row| Ok((row.get::<_, u64>(0)?, row.get::<_, u64>(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(rows, [(100, 2), (105, 2), (106, 2)]);
    assert_eq!(stored_progress(&connection, mint), (106, 6));
}

#[test]
fn worker_restart_and_replay_idempotency() {
    let (cfg, connection) = setup("crash-recovery");

    let mint = &mints()[0];
    let first = laserstream_transaction(100, 7);
    let mut second = laserstream_transaction(100, 8);
    second.transaction.as_mut().unwrap().index = 1;

    let mut interrupted = worker(&cfg, mint, 105);
    interrupted.handle_update(finalized_slot(100)).unwrap();
    interrupted.process_transaction(&first).unwrap();
    assert_eq!(stored_progress(&connection, mint), (100, 2));
    drop(interrupted);
    let mut restarted = worker(&cfg, mint, 105);
    assert_eq!(subscription_request(mint, restarted.last_indexed_slot).from_slot, Some(100));
    for update in [&first, &second] {
        restarted.process_transaction(update).unwrap();
    }
    assert_eq!(stored_progress(&connection, mint), (100, 4));
    let identities: Vec<(u64, String, u32, i64)> = connection
        .prepare("SELECT slot_id, signature, instruction_index, inner_instruction_index
                  FROM transfers ORDER BY transaction_index, instruction_index, inner_instruction_index")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    let first_signature = bs58::encode([7; 64]).into_string();
    let second_signature = bs58::encode([8; 64]).into_string();
    assert_eq!(
        identities,
        [
            (100, first_signature.clone(), 0, -1),
            (100, first_signature, 1, 0),
            (100, second_signature.clone(), 0, -1),
            (100, second_signature, 1, 0),
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn checkpoint_safety() {
    let (mut cfg, connection) = setup("checkpoint-safety");
    connection
        .execute_batch(
            "CREATE TRIGGER reject_transfer BEFORE INSERT ON transfers WHEN NEW.slot_id = 102
        BEGIN SELECT RAISE(ABORT, 'write failed'); END;",
        )
        .unwrap();
    let mint = &mints()[0];
    let (endpoint, server) =
        serve_blocks(vec![(100, block(100, 7)), (102, block(102, 8))], None).await;
    cfg.rpc_endpoint = endpoint;
    let mut interrupted = worker(&cfg, mint, 105);
    let error = tokio::time::timeout(Duration::from_secs(10), interrupted.backfill())
        .await
        .unwrap()
        .unwrap_err();
    assert!(error.to_string().contains("write failed"));
    server.await.unwrap();
    assert_eq!(stored_progress(&connection, mint), (100, 2));
    drop(interrupted);
    connection.execute_batch("DROP TRIGGER reject_transfer").unwrap();
    let (endpoint, server) =
        serve_blocks(vec![(100, block(100, 7)), (102, block(102, 8))], None).await;
    cfg.rpc_endpoint = endpoint;
    let mut restarted = worker(&cfg, mint, 105);
    assert_eq!(restarted.last_indexed_slot, 100);
    tokio::time::timeout(Duration::from_secs(10), restarted.backfill()).await.unwrap().unwrap();
    server.await.unwrap();
    assert_eq!(stored_progress(&connection, mint), (105, 4));
}

#[tokio::test(flavor = "multi_thread")]
async fn progress_without_transfers() {
    let (mut cfg, connection) = setup("quiet-slots");
    let mut empty = block(100, 7);
    empty["transactions"] = json!([]);
    let (endpoint, server) = serve_blocks(vec![(100, empty.clone()), (102, empty)], None).await;
    cfg.rpc_endpoint = endpoint;
    let mut worker = worker(&cfg, &mints()[0], 105);
    tokio::time::timeout(Duration::from_secs(10), worker.backfill()).await.unwrap().unwrap();
    server.await.unwrap();
    assert_eq!(stored_progress(&connection, &worker.mint), (105, 0));
    worker.handle_update(finalized_slot(106)).unwrap();
    assert_eq!(stored_progress(&connection, &worker.mint), (106, 0));
}

#[tokio::test(flavor = "multi_thread")]
async fn independent_worker_progress() {
    let (mut cfg, connection) = setup("independent-workers");
    let [live_mint, historical_mint] = mints();
    connection
        .execute(
            "UPDATE mints SET last_indexed_slot = 105 WHERE address = ?1",
            [&live_mint.address],
        )
        .unwrap();
    let mut live = worker(&cfg, &live_mint, 105);
    assert!(!live.needs_backfill());
    let (ready, started) = oneshot::channel();
    let (release, wait) = oneshot::channel();
    let (endpoint, server) =
        serve_blocks(vec![(100, block(100, 7)), (102, block(102, 8))], Some((ready, wait))).await;
    cfg.rpc_endpoint = endpoint;
    let mut historical = worker(&cfg, &historical_mint, 105);
    assert!(historical.needs_backfill());
    tokio::time::timeout(Duration::from_secs(10), async {
        let (result, ()) = tokio::join!(historical.backfill(), async {
            started.await.unwrap();
            live.handle_update(SubscribeUpdate {
                update_oneof: Some(UpdateOneof::Transaction(laserstream_transaction(106, 9))),
                ..Default::default()
            })
            .unwrap();
            live.handle_update(finalized_slot(106)).unwrap();
            assert_eq!(stored_progress(&connection, &live_mint), (106, 2));
            assert_eq!(stored_progress(&connection, &historical_mint), (99, 0));
            release.send(()).unwrap();
        });
        result.unwrap();
    })
    .await
    .unwrap();
    server.await.unwrap();
    assert_eq!(stored_progress(&connection, &live_mint), (106, 2));
    assert_eq!(stored_progress(&connection, &historical_mint), (105, 2));
}
