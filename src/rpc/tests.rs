//! Exercises RPC requests without credentials or a live network service.

use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use serde_json::{Value, json};

use super::RpcClient;

/// Supply the block envelope required by the SDK while keeping each test's transactions explicit.
pub(crate) fn block(transactions: Vec<Value>) -> Value {
    json!({
        "previousBlockhash": "11111111111111111111111111111111",
        "blockhash": "11111111111111111111111111111111",
        "parentSlot": 0,
        "blockTime": null,
        "transactions": transactions
    })
}

/// Serve exactly these JSON responses, returning captured request bodies on join.
pub(crate) fn serve(responses: Vec<Value>) -> (String, JoinHandle<Vec<Value>>) {
    serve_http(
        responses
            .into_iter()
            .map(|body| (200, body.to_string()))
            .collect(),
    )
}

/// A finite native server keeps async tests independent of a mocking package.
fn serve_http(responses: Vec<(u16, String)>) -> (String, JoinHandle<Vec<Value>>) {
    let (endpoint, listener) = listen();
    let handle = thread::spawn(move || {
        let mut requests = Vec::new();
        for (status, body) in responses {
            let (mut stream, request) = receive(&listener);
            requests.push(request);
            respond(&mut stream, status, &body);
        }
        requests
    });
    (endpoint, handle)
}

/// Bind an isolated loopback endpoint without letting accept block past the fixture deadline.
fn listen() -> (String, TcpListener) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    listener.set_nonblocking(true).unwrap();
    (endpoint, listener)
}

/// Bound both connection and body reads so broken clients cannot hang a test server.
fn receive(listener: &TcpListener) -> (TcpStream, Value) {
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut stream = loop {
        match listener.accept() {
            Ok((stream, _)) => break stream,
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                assert!(Instant::now() < deadline, "mock RPC request timed out");
                thread::sleep(Duration::from_millis(5));
            }
            Err(error) => panic!("mock RPC accept failed: {error}"),
        }
    };
    // Accepted sockets can inherit the listener's nonblocking mode on macOS.
    stream.set_nonblocking(false).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let mut reader = BufReader::new(&mut stream);
    let mut line = String::new();
    reader.read_line(&mut line).unwrap();
    assert!(line.starts_with("POST "));
    let mut content_length = None;
    loop {
        line.clear();
        assert!(reader.read_line(&mut line).unwrap() > 0);
        if line == "\r\n" {
            break;
        }
        if let Some((name, value)) = line.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            content_length = Some(value.trim().parse::<usize>().unwrap());
        }
    }
    let mut request = vec![0; content_length.expect("JSON request needs Content-Length")];
    reader.read_exact(&mut request).unwrap();
    let request: Value = serde_json::from_slice(&request).unwrap();
    assert!(
        request.is_object(),
        "expected an individual JSON-RPC request"
    );
    (stream, request)
}

/// Explicit framing lets clients finish reading while another fixture response is held open.
fn respond(stream: &mut TcpStream, status: u16, body: &str) {
    write!(
        stream,
        "HTTP/1.1 {status} Mock\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .unwrap();
}

/// Non-block responses remain serial; getBlock responses are selected by slot.
pub(crate) fn serve_by_slot(
    mut responses: Vec<Value>,
    mut blocks: Vec<(u64, Value)>,
) -> (String, JoinHandle<Vec<Value>>) {
    let (endpoint, listener) = listen();
    let handle = thread::spawn(move || {
        let mut requests = Vec::new();
        while !responses.is_empty() || !blocks.is_empty() {
            let (mut stream, request) = receive(&listener);
            let response = if request["method"] == "getBlock" {
                let index = blocks
                    .iter()
                    .position(|(slot, _)| request["params"][0] == *slot)
                    .expect("unexpected getBlock slot");
                blocks.remove(index).1
            } else {
                responses.remove(0)
            };
            respond(&mut stream, 200, &response.to_string());
            requests.push(request);
        }
        requests
    });
    (endpoint, handle)
}

/// Hold the earliest response until all later blocks reply, exercising ordered consumption.
pub(crate) fn serve_reordered_blocks(
    blocks: Vec<(u64, Value)>,
) -> (String, JoinHandle<Vec<Value>>) {
    let (endpoint, listener) = listen();
    let handle = thread::spawn(move || {
        let (mut stream, listing) = receive(&listener);
        assert_eq!(listing["method"], "getBlocks");
        let slots: Vec<_> = blocks.iter().map(|(slot, _)| *slot).collect();
        respond(&mut stream, 200, &json!({"result": slots}).to_string());
        let mut requests = vec![listing];
        let mut pending: Vec<_> = blocks.iter().map(|_| receive(&listener)).collect();
        pending.sort_by_key(|(_, request)| request["params"][0].as_u64().unwrap());
        for ((_, request), (slot, _)) in pending.iter().zip(&blocks) {
            assert_eq!(request["method"], "getBlock");
            assert_eq!(request["params"][0], *slot);
            requests.push(request.clone());
        }
        for ((stream, _), (_, response)) in pending.iter_mut().zip(&blocks).skip(1).rev() {
            respond(stream, 200, &response.to_string());
        }
        respond(&mut pending[0].0, 200, &blocks[0].1.to_string());
        requests
    });
    (endpoint, handle)
}

#[tokio::test]
async fn finalized_requests_and_results() {
    let (endpoint, server) = serve(vec![
        json!({ "jsonrpc": "2.0", "id": 1, "result": 123 }),
        json!({ "jsonrpc": "2.0", "id": 1, "result": [100, 102] }),
        json!({ "jsonrpc": "2.0", "id": 1, "result": {
            "previousBlockhash": "11111111111111111111111111111111",
            "blockhash": "11111111111111111111111111111111",
            "parentSlot": 101,
            "blockTime": 1_700_000_000,
            "transactions": [{
                "transaction": { "signatures": [], "message": {
                    "accountKeys": [], "instructions": [],
                    "header": {"numRequiredSignatures": 0,
                        "numReadonlySignedAccounts": 0, "numReadonlyUnsignedAccounts": 0},
                    "recentBlockhash": "11111111111111111111111111111111"
                } },
                "meta": null,
                "version": 1
            }]
        } }),
    ]);
    let rpc = RpcClient::new(&endpoint, "test-secret", 10.try_into().unwrap(), false).unwrap();
    assert_eq!(rpc.get_slot().await.unwrap(), 123);
    assert_eq!(rpc.get_blocks(100, 199).await.unwrap(), vec![100, 102]);
    let block = rpc.clone().get_block(102).await.unwrap();

    assert_eq!(block.transactions.unwrap().len(), 1);
    assert_eq!(
        server.join().unwrap(),
        vec![
            json!({ "jsonrpc": "2.0", "id": 1, "method": "getSlot",
                "params": [{ "commitment": "finalized" }] }),
            json!({ "jsonrpc": "2.0", "id": 1, "method": "getBlocks",
                "params": [100, 199, { "commitment": "finalized" }] }),
            json!({ "jsonrpc": "2.0", "id": 1, "method": "getBlock",
                "params": [102, {
                    "commitment": "finalized", "encoding": "json",
                    "transactionDetails": "full", "maxSupportedTransactionVersion": 1,
                    "rewards": false
                }] }),
        ]
    );
}

/// Independently constructed clients must share pacing; contention can only increase elapsed time.
#[tokio::test]
async fn independent_clients_share_request_pacing() {
    let (endpoint, server) = serve(vec![json!({"result": 123}), json!({"result": 124})]);
    let first = RpcClient::new(&endpoint, "test-secret", 2.try_into().unwrap(), false).unwrap();
    let second = RpcClient::new(&endpoint, "test-secret", 2.try_into().unwrap(), false).unwrap();
    let started = Instant::now();
    tokio::time::timeout(Duration::from_secs(20), async {
        assert_eq!(first.get_slot().await.unwrap(), 123);
        assert_eq!(second.get_slot().await.unwrap(), 124);
    })
    .await
    .expect("paced requests timed out");
    assert!(
        started.elapsed() >= Duration::from_millis(500),
        "independent clients did not share the configured 500ms request interval"
    );
    assert_eq!(server.join().unwrap().len(), 2);
}

#[test]
fn yaml_prints_raw_http_responses_before_decoding() {
    let responses = vec![
        json!({"jsonrpc": "2.0", "id": 1, "providerExtension": {"unmodeled": true},
            "result": {"previousBlockhash": "original-previous-blockhash", "parentSlot": 122,
                "blockhash": "original-blockhash", "transactions": [{
                "version": 0,
                "transaction": {"signatures": ["original-signature"], "message": {
                    "accountKeys": [], "instructions": [], "recentBlockhash": "original-hash",
                    "header": {"numRequiredSignatures": 1,
                        "numReadonlySignedAccounts": 0, "numReadonlyUnsignedAccounts": 0}
                }},
                "meta": {
                    "err": null, "status": {"Ok": null}, "fee": 0,
                    "preBalances": [], "postBalances": [],
                    "logMessages": ["unmodeled original log"],
                    "preTokenBalances": [{"accountIndex": 1, "mint": "original-mint",
                        "uiTokenAmount": {"amount": "18446744073709551615", "decimals": 9,
                            "uiAmount": null, "uiAmountString": "18446744073.709551615"}}],
                    "postTokenBalances": [{"accountIndex": 1, "mint": "original-mint",
                        "uiTokenAmount": {"amount": "18446744073709428159", "decimals": 9,
                            "uiAmount": null, "uiAmountString": "18446744073.709428159"}}]
                }
            }]}
        }),
        json!({"jsonrpc": "2.0", "id": 1,
            "result": {"transactions": "invalid DTO", "unmodeled": "print before decoding"}}),
        json!({"jsonrpc": "2.0", "id": 1, "error": {
            "code": -32004, "message": "Block not available",
            "data": {"unmodeled": "original error data"}
        }}),
    ];
    if let Ok(yaml) = std::env::var("HELIUS_TEST_RAW_RPC_YAML") {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let (endpoint, server) = serve(responses);
                let rpc = RpcClient::new(
                    &endpoint,
                    "test-secret",
                    10.try_into().unwrap(),
                    yaml == "true",
                )
                .unwrap();
                for succeeds in [true, false, false] {
                    println!("RAW_RPC_BEGIN");
                    let result = rpc.get_block(123).await;
                    println!("RAW_RPC_END");
                    assert_eq!(result.is_ok(), succeeds);
                }
                assert_eq!(server.join().unwrap().len(), 3);
            });
        return;
    }

    // A child test with capture disabled exercises real stdout without global redirection.
    for yaml in ["true", "false"] {
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "rpc::tests::yaml_prints_raw_http_responses_before_decoding",
                "--nocapture",
            ])
            .env("HELIUS_TEST_RAW_RPC_YAML", yaml)
            .output()
            .unwrap();
        assert!(child.status.success(), "{child:?}");
        let stdout = String::from_utf8(child.stdout).unwrap();
        let outputs: Vec<_> = stdout
            .split("RAW_RPC_BEGIN\n")
            .skip(1)
            .map(|part| part.split_once("RAW_RPC_END").unwrap().0.trim())
            .collect();
        assert_eq!(outputs.len(), responses.len(), "{stdout}");
        for (output, original) in outputs.into_iter().zip(&responses) {
            if yaml == "true" {
                let printed: Value = serde_yaml_ng::from_str(output).unwrap();
                assert_eq!(&printed, original);
            } else {
                assert!(output.is_empty(), "YAML=false printed {output}");
            }
        }
    }
}

#[tokio::test]
async fn empty_results_and_nullable_block_time_are_valid() {
    let (endpoint, server) = serve(vec![
        json!({ "result": [] }),
        json!({ "result": block(vec![]) }),
    ]);
    let rpc = RpcClient::new(&endpoint, "test-secret", 10.try_into().unwrap(), false).unwrap();
    assert!(rpc.get_blocks(100, 199).await.unwrap().is_empty());
    let block = rpc.get_block(102).await.unwrap();

    assert!(block.transactions.unwrap().is_empty());
    assert_eq!(server.join().unwrap().len(), 2);
}

#[tokio::test]
async fn null_block_is_an_error_with_slot_context() {
    let (endpoint, server) = serve(vec![json!({ "result": null })]);
    let rpc = RpcClient::new(&endpoint, "test-secret", 10.try_into().unwrap(), false).unwrap();
    let error = rpc.get_block(102).await.err().unwrap().to_string();
    assert!(error.contains("getBlock slot 102"));
    assert!(error.contains("null"));
    server.join().unwrap();
}

#[tokio::test]
async fn malformed_or_missing_results_are_errors() {
    let (endpoint, server) = serve(vec![
        json!({ "result": "not a slot" }),
        json!({ "result": null }),
        json!({ "jsonrpc": "2.0", "id": 1 }),
    ]);
    let rpc = RpcClient::new(&endpoint, "test-secret", 10.try_into().unwrap(), false).unwrap();
    for _ in 0..3 {
        let error = rpc.get_slot().await.unwrap_err().to_string();
        assert!(error.contains("getSlot"));
        assert!(!error.contains("test-secret"));
    }
    assert_eq!(server.join().unwrap().len(), 3);
}

#[tokio::test]
async fn rpc_errors_keep_method_and_slot_but_not_error_data() {
    let (endpoint, server) = serve(vec![json!({ "error": {
        "code": -32004, "message": "Block not available",
        "data": "https://example.invalid/?api-key=test-secret"
    } })]);
    let rpc = RpcClient::new(&endpoint, "test-secret", 10.try_into().unwrap(), false).unwrap();
    let error = rpc.get_block(102).await.err().unwrap().to_string();
    assert!(error.contains("getBlock slot 102"));
    assert!(error.contains("-32004"));
    assert!(error.contains("Block not available"));
    assert!(!error.contains("test-secret"));
    assert!(!error.contains("api-key"));
    server.join().unwrap();
}

#[tokio::test]
async fn http_and_json_errors_never_include_authenticated_urls() {
    let (endpoint, server) = serve_http(vec![
        (503, "unavailable".into()),
        (200, "invalid json".into()),
    ]);
    let rpc = RpcClient::new(&endpoint, "test-secret", 10.try_into().unwrap(), false).unwrap();
    for expected in ["503", "decoding"] {
        let error = rpc.get_block(102).await.err().unwrap().to_string();
        assert!(error.contains("getBlock slot 102"));
        assert!(error.contains(expected), "{error}");
        assert!(!error.contains("test-secret"));
        assert!(!error.contains("api-key"));
        assert!(!error.contains(&endpoint));
    }
    assert_eq!(server.join().unwrap().len(), 2);
}

#[tokio::test]
async fn send_errors_never_include_authenticated_urls() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    drop(listener);
    let rpc = RpcClient::new(&endpoint, "test-secret", 10.try_into().unwrap(), false).unwrap();
    let error = rpc.get_slot().await.unwrap_err().to_string();
    assert!(error.contains("getSlot"));
    assert!(!error.contains("test-secret"));
    assert!(!error.contains("api-key"));
    assert!(!error.contains(&endpoint));
}

#[test]
fn configured_key_replaces_all_endpoint_keys_and_preserves_other_parameters() {
    let rpc = RpcClient::new(
        "https://example.invalid/rpc?api-key=old&network=explicit&api-key=older",
        "new +/&?key",
        10.try_into().unwrap(),
        false,
    )
    .unwrap();
    let query: Vec<_> = rpc.endpoint.query_pairs().collect();
    assert_eq!(
        query,
        vec![
            ("network".into(), "explicit".into()),
            ("api-key".into(), "new +/&?key".into())
        ]
    );
    assert_eq!(rpc.endpoint.path(), "/rpc");
}

#[test]
fn endpoint_must_be_an_explicit_http_url() {
    for endpoint in ["", "mainnet", "ftp://example.invalid"] {
        assert!(RpcClient::new(endpoint, "test-secret", 10.try_into().unwrap(), false).is_err());
    }
}
