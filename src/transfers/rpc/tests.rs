use super::*;
use crate::{
    model::{Mint, TokenStandard, Transfer, TransferType},
    transfers::{SPL_TOKEN, TOKEN_2022, extract_transfers},
};
use serde_json::{Value, json};
use solana_transaction_status_client_types::UiConfirmedBlock;

fn address(byte: u8) -> String {
    bs58::encode([byte; 32]).into_string()
}

fn mint(program: &str) -> Mint {
    Mint {
        address: address(12),
        name: "Test".into(),
        decimals: 6,
        standard: if program == SPL_TOKEN {
            TokenStandard::Spl
        } else {
            TokenStandard::Token2022
        },
    }
}

fn payload(tag: u8) -> Vec<u8> {
    let mut data = if tag == 26 { vec![26, 1] } else { vec![tag] };
    data.extend_from_slice(&123_u64.to_le_bytes());
    if tag != 3 {
        data.push(6);
    }
    if tag == 26 {
        data.extend_from_slice(&7_u64.to_le_bytes());
    }
    data
}

fn instruction(program: u32, accounts: &[u8], data: &[u8]) -> Value {
    json!({"programIdIndex": program, "accounts": accounts,
        "data": bs58::encode(data).into_string(), "stackHeight": null})
}

fn balance(index: u32, owner: u8, program: &str) -> Value {
    json!({"accountIndex": index, "mint": address(12), "owner": address(owner),
        "programId": program,
        "uiTokenAmount": {"amount": "0", "decimals": 6, "uiAmount": 0.0,
            "uiAmountString": "0"}})
}

fn fixture(program: &str, tag: u8) -> Value {
    let accounts = if tag == 3 {
        vec![1, 2, 0]
    } else {
        vec![1, 5, 2, 0]
    };
    let mut keys = vec![
        address(10),
        address(11),
        address(13),
        program.into(),
        address(15),
    ];
    if tag != 3 {
        keys.push(address(12));
    }
    let balances = vec![balance(1, 21, program), balance(2, 22, program)];
    json!({
        "version": "legacy",
        "transaction": {
            "signatures": [bs58::encode([7; 64]).into_string()],
            "message": {
                "accountKeys": keys,
                "header": {"numRequiredSignatures": 1, "numReadonlySignedAccounts": 0,
                    "numReadonlyUnsignedAccounts": 2},
                "recentBlockhash": address(30),
                "instructions": [instruction(3, &accounts, &payload(tag))]
            }
        },
        "meta": {"err": null, "status": {"Ok": null}, "fee": 5000,
            "preBalances": vec![0; keys.len()], "postBalances": vec![0; keys.len()],
            "innerInstructions": [],
            "preTokenBalances": balances, "postTokenBalances": balances,
            "loadedAddresses": {"writable": [], "readonly": []}}
    })
}

fn normalize(value: Value, watched: &str) -> Result<Option<SubscribeUpdateTransaction>> {
    transaction_update(123, 42, serde_json::from_value(value)?, watched)
}

fn expected_transfer(tag: u8) -> Transfer {
    Transfer {
        slot: 123,
        signature: bs58::encode([7; 64]).into_string(),
        transaction_index: 42,
        transfer_type: match tag {
            3 => TransferType::Transfer,
            12 => TransferType::TransferChecked,
            26 => TransferType::TransferCheckedWithFee,
            _ => unreachable!(),
        },
        instruction_index: 0,
        inner_instruction_index: None,
        mint: address(12),
        source: address(11),
        destination: address(13),
        source_owner: Some(address(21)),
        destination_owner: Some(address(22)),
        amount: 123,
        fee: (tag == 26).then_some(7),
    }
}

#[test]
fn json_and_native_grpc_converge_on_shared_decoder() {
    for (program, tag) in [
        (SPL_TOKEN, 3),
        (SPL_TOKEN, 12),
        (TOKEN_2022, 3),
        (TOKEN_2022, 12),
        (TOKEN_2022, 26),
    ] {
        let update = normalize(fixture(program, tag), &address(12))
            .unwrap()
            .unwrap();
        let mut keys = vec![
            vec![10; 32],
            vec![11; 32],
            vec![13; 32],
            bs58::decode(program).into_vec().unwrap(),
            vec![15; 32],
        ];
        if tag != 3 {
            keys.push(vec![12; 32]);
        }
        let balances: Vec<_> = [(1, 21), (2, 22)]
            .into_iter()
            .map(|(index, owner)| TokenBalance {
                account_index: index,
                mint: address(12),
                owner: address(owner),
                program_id: program.into(),
                ..Default::default()
            })
            .collect();
        let native = SubscribeUpdateTransaction {
            slot: 123,
            transaction: Some(SubscribeUpdateTransactionInfo {
                signature: vec![7; 64],
                index: 42,
                transaction: Some(Transaction {
                    message: Some(Message {
                        account_keys: keys,
                        instructions: vec![CompiledInstruction {
                            program_id_index: 3,
                            accounts: if tag == 3 {
                                vec![1, 2, 0]
                            } else {
                                vec![1, 5, 2, 0]
                            },
                            data: payload(tag),
                        }],
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                meta: Some(TransactionStatusMeta {
                    pre_token_balances: balances.clone(),
                    post_token_balances: balances,
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };

        let decoded = extract_transfers(&update, &mint(program)).unwrap();
        assert_eq!(decoded, extract_transfers(&native, &mint(program)).unwrap());
        assert_eq!(decoded, vec![expected_transfer(tag)]);
    }
}

#[test]
fn unchecked_mint_matches_pre_only_post_only_and_unchanged_balances() {
    for (pre, post) in [(true, false), (false, true), (true, true)] {
        let mut value = fixture(SPL_TOKEN, 3);
        assert!(
            !value["transaction"]["message"]["accountKeys"]
                .as_array()
                .unwrap()
                .contains(&json!(address(12)))
        );
        if !pre {
            value["meta"]["preTokenBalances"] = json!([]);
        }
        if !post {
            value["meta"]["postTokenBalances"] = json!([]);
        }
        let update = normalize(value, &address(12)).unwrap().unwrap();
        assert_eq!(
            extract_transfers(&update, &mint(SPL_TOKEN)).unwrap(),
            vec![expected_transfer(3)]
        );
    }
}

#[test]
fn matching_ignores_owner_and_amount_and_is_exact() {
    let mut value = fixture(SPL_TOKEN, 3);
    for side in ["preTokenBalances", "postTokenBalances"] {
        for row in value["meta"][side].as_array_mut().unwrap() {
            row.as_object_mut().unwrap().remove("owner");
            row["uiTokenAmount"]["amount"] = json!("not consulted");
        }
    }
    let update = normalize(value.clone(), &address(12)).unwrap().unwrap();
    let decoded = extract_transfers(&update, &mint(SPL_TOKEN)).unwrap();
    assert_eq!(decoded[0].source_owner, None);
    assert_eq!(decoded[0].destination_owner, None);
    assert_eq!(decoded[0].amount, 123);

    // An owner equal to the watched address does not make an unrelated mint match.
    for side in ["preTokenBalances", "postTokenBalances"] {
        for row in value["meta"][side].as_array_mut().unwrap() {
            row["mint"] = json!(address(99));
            row["owner"] = json!(address(12));
        }
    }
    assert!(normalize(value, &address(12)).unwrap().is_none());
    assert!(
        normalize(fixture(SPL_TOKEN, 3), &format!("{}x", address(12)))
            .unwrap()
            .is_none()
    );
}

/// Token-balance snapshots must be present even when the mint appears in static keys.
#[test]
fn missing_or_null_token_balances_are_rejected() {
    for field in ["preTokenBalances", "postTokenBalances"] {
        for missing in [false, true] {
            let mut value = fixture(SPL_TOKEN, 12);
            if missing {
                value["meta"].as_object_mut().unwrap().remove(field);
            } else {
                value["meta"][field] = Value::Null;
            }
            assert!(normalize(value, &address(12)).is_err());
        }
    }
}

/// Static-key matching does not require loaded addresses when no lookup tables are used.
#[test]
fn missing_or_null_loaded_addresses_preserve_static_key_matching() {
    for missing in [false, true] {
        let mut value = fixture(SPL_TOKEN, 12);
        if missing {
            value["meta"]
                .as_object_mut()
                .unwrap()
                .remove("loadedAddresses");
        } else {
            value["meta"]["loadedAddresses"] = Value::Null;
        }
        let update = normalize(value, &address(12)).unwrap().unwrap();
        assert_eq!(
            extract_transfers(&update, &mint(SPL_TOKEN)).unwrap(),
            vec![expected_transfer(12)]
        );
    }
}

#[test]
fn keys_only_match_in_static_writable_or_readonly_but_not_lookup_table_key() {
    for location in ["static", "writable", "readonly"] {
        let mut value = fixture(SPL_TOKEN, 3);
        value["transaction"]["message"]["instructions"] = json!([]);
        value["meta"]["preTokenBalances"] = json!([]);
        value["meta"]["postTokenBalances"] = json!([]);
        if location == "static" {
            value["transaction"]["message"]["accountKeys"]
                .as_array_mut()
                .unwrap()
                .push(json!(address(12)));
        } else {
            value["version"] = json!(1);
            value["meta"]["loadedAddresses"][location] = json!([address(12)]);
            value["transaction"]["message"]["addressTableLookups"] = json!([{
                "accountKey": address(90),
                "writableIndexes": if location == "writable" { vec![0] } else { vec![] },
                "readonlyIndexes": if location == "readonly" { vec![0] } else { vec![] }
            }]);
        }
        let update = normalize(value, &address(12)).unwrap().unwrap();
        assert!(
            extract_transfers(&update, &mint(SPL_TOKEN))
                .unwrap()
                .is_empty()
        );
    }
    let mut value = fixture(SPL_TOKEN, 3);
    value["version"] = json!(0);
    value["meta"]["preTokenBalances"] = json!([]);
    value["meta"]["postTokenBalances"] = json!([]);
    value["transaction"]["message"]["addressTableLookups"] = json!([{
        "accountKey": address(12), "writableIndexes": [0], "readonlyIndexes": []
    }]);
    value["meta"]["loadedAddresses"]["writable"] = json!([address(99)]);
    assert!(normalize(value, &address(12)).unwrap().is_none());
}

#[test]
fn loaded_order_and_cpi_coordinates_survive_normalization() {
    let mut value = fixture(SPL_TOKEN, 12);
    value["version"] = json!(1);
    value["transaction"]["message"]["accountKeys"] = json!([address(10), SPL_TOKEN, address(15)]);
    let router = instruction(2, &[], &[]);
    value["transaction"]["message"]["instructions"] = json!([router, router]);
    value["transaction"]["message"]["addressTableLookups"] = json!([{
        "accountKey": address(90), "writableIndexes": [7, 2], "readonlyIndexes": [5]
    }]);
    value["meta"]["loadedAddresses"] = json!({
        "writable": [address(11), address(13)], "readonly": [address(12)]
    });
    let mut transfer = instruction(1, &[3, 5, 4, 0], &payload(12));
    transfer["stackHeight"] = json!(3);
    value["meta"]["innerInstructions"] = json!([{
        "index": 1, "instructions": [router, transfer]
    }]);
    value["meta"]["preTokenBalances"] = json!([balance(3, 21, SPL_TOKEN)]);
    value["meta"]["postTokenBalances"] = json!([balance(4, 22, SPL_TOKEN)]);
    let update = normalize(value, &address(12)).unwrap().unwrap();
    let meta = update.transaction.as_ref().unwrap().meta.as_ref().unwrap();
    assert_eq!(
        meta.loaded_writable_addresses,
        vec![vec![11; 32], vec![13; 32]]
    );
    assert_eq!(meta.loaded_readonly_addresses, vec![vec![12; 32]]);

    let mut expected = expected_transfer(12);
    expected.instruction_index = 1;
    expected.inner_instruction_index = Some(1);
    assert_eq!(
        extract_transfers(&update, &mint(SPL_TOKEN)).unwrap(),
        vec![expected]
    );
}

#[test]
fn missing_or_incomplete_loaded_addresses_errors_even_before_mint_matching() {
    for loaded in [
        None,
        Some(Value::Null),
        Some(json!({"writable": [], "readonly": []})),
    ] {
        let mut value = fixture(SPL_TOKEN, 3);
        value["version"] = json!(0);
        value["transaction"]["message"]["addressTableLookups"] = json!([{
            "accountKey": address(12), "writableIndexes": [0], "readonlyIndexes": []
        }]);
        if let Some(loaded) = loaded {
            value["meta"]["loadedAddresses"] = loaded;
        } else {
            value["meta"]
                .as_object_mut()
                .unwrap()
                .remove("loadedAddresses");
        }
        let error = normalize(value, &address(99)).unwrap_err();
        assert!(error.to_string().contains("loadedAddresses"));
    }
}

#[test]
fn vote_filter_is_exactly_legacy_simple_vote_not_any_vote_program_presence() {
    let mut vote = fixture(SPL_TOKEN, 3);
    vote["transaction"]["message"]["accountKeys"]
        .as_array_mut()
        .unwrap()
        .push(json!(VOTE_PROGRAM));
    vote["transaction"]["message"]["instructions"] = json!([instruction(5, &[], &[])]);
    for count in [1, 2, 3] {
        let mut value = vote.clone();
        value["transaction"]["signatures"] =
            json!(vec![bs58::encode([7; 64]).into_string(); count]);
        assert_eq!(normalize(value, &address(12)).unwrap().is_none(), count < 3);
    }
    for version in [0, 1] {
        let mut value = vote.clone();
        value["version"] = json!(version);
        let update = normalize(value, &address(12)).unwrap().unwrap();
        assert!(!update.transaction.as_ref().unwrap().is_vote);
        assert!(
            extract_transfers(&update, &mint(SPL_TOKEN))
                .unwrap()
                .is_empty()
        );
    }
    // Vote + ComputeBudget is not simple, even though the vote is a top-level call.
    let mut combined = vote.clone();
    combined["transaction"]["message"]["accountKeys"]
        .as_array_mut()
        .unwrap()
        .push(json!("ComputeBudget111111111111111111111111111111"));
    combined["transaction"]["message"]["instructions"]
        .as_array_mut()
        .unwrap()
        .push(instruction(6, &[], &[]));
    assert!(normalize(combined, &address(12)).unwrap().is_some());
    let mut cpi = vote.clone();
    cpi["transaction"]["message"]["instructions"] = json!([instruction(4, &[], &[])]);
    cpi["meta"]["innerInstructions"] =
        json!([{"index": 0, "instructions": [instruction(5, &[], &[])]}]);
    assert!(normalize(cpi, &address(12)).unwrap().is_some());
    vote["transaction"]["message"]["instructions"] = json!([instruction(4, &[], &[])]);
    assert!(normalize(vote, &address(12)).unwrap().is_some());
}

#[test]
fn failed_transactions_skip_but_missing_meta_cannot_establish_success() {
    let mut failed = fixture(SPL_TOKEN, 3);
    failed["meta"]["err"] = json!({"InstructionError": [0, {"Custom": 1}]});
    failed["meta"]["status"] = json!({"Err": failed["meta"]["err"]});
    failed["transaction"]["message"]["instructions"][0]["data"] = json!("not base58!");
    assert!(normalize(failed, &address(12)).unwrap().is_none());
    for missing in [false, true] {
        let mut value = fixture(SPL_TOKEN, 3);
        if missing {
            value.as_object_mut().unwrap().remove("meta");
        } else {
            value["meta"] = Value::Null;
        }
        assert!(
            normalize(value, &address(99))
                .unwrap_err()
                .to_string()
                .contains("missing transaction metadata")
        );
    }
}

#[test]
fn unavailable_inner_recording_is_not_an_empty_recording() {
    for missing in [false, true] {
        let mut value = fixture(SPL_TOKEN, 3);
        if missing {
            value["meta"]
                .as_object_mut()
                .unwrap()
                .remove("innerInstructions");
        } else {
            value["meta"]["innerInstructions"] = Value::Null;
        }
        let update = normalize(value, &address(12)).unwrap().unwrap();
        let meta = update.transaction.as_ref().unwrap().meta.as_ref().unwrap();
        assert!(meta.inner_instructions_none);
        assert!(meta.inner_instructions.is_empty());
        assert!(
            extract_transfers(&update, &mint(SPL_TOKEN))
                .unwrap_err()
                .to_string()
                .contains("inner instruction recording unavailable")
        );
    }
    let update = normalize(fixture(SPL_TOKEN, 3), &address(12))
        .unwrap()
        .unwrap();
    assert!(
        !update
            .transaction
            .as_ref()
            .unwrap()
            .meta
            .as_ref()
            .unwrap()
            .inner_instructions_none
    );
}

#[test]
fn block_accepts_nullable_time_and_preserves_unfiltered_transaction_index() {
    for time in [Value::Null, json!(1_700_000_000)] {
        let mut unrelated = fixture(SPL_TOKEN, 3);
        unrelated["meta"]["preTokenBalances"] = json!([]);
        unrelated["meta"]["postTokenBalances"] = json!([]);
        let mut failed = fixture(SPL_TOKEN, 3);
        failed["meta"]["err"] = json!("AccountNotFound");
        failed["meta"]["status"] = json!({"Err": failed["meta"]["err"]});
        let block: UiConfirmedBlock = serde_json::from_value(json!({
            "previousBlockhash": address(29), "blockhash": address(30), "parentSlot": 122,
            "blockTime": time, "blockHeight": 999, "rewards": [],
            "transactions": [unrelated, failed, fixture(SPL_TOKEN, 3)]
        }))
        .unwrap();

        let matches: Vec<_> = block
            .transactions
            .unwrap()
            .into_iter()
            .enumerate()
            .filter_map(|(index, transaction)| {
                transaction_update(123, index, transaction, &address(12)).unwrap()
            })
            .collect();
        assert_eq!(matches.len(), 1);
        assert_eq!(
            extract_transfers(&matches[0], &mint(SPL_TOKEN)).unwrap()[0].transaction_index,
            2
        );
    }
}

/// The adapter requires raw JSON messages; parsed and binary encodings are rejected.
#[test]
fn unexpected_transaction_encodings_are_rejected() {
    let mut parsed = fixture(SPL_TOKEN, 3);
    parsed["transaction"]["message"] = json!({
        "accountKeys": [{"pubkey": address(12), "writable": true, "signer": true}],
        "recentBlockhash": address(30), "instructions": []
    });
    let parsed = serde_json::from_value(parsed).unwrap();
    assert!(transaction_update(123, 42, parsed, &address(12)).is_err());

    for encoding in [
        json!("base58"),
        json!(["base58", "base58"]),
        json!(["base64", "base64"]),
    ] {
        let mut value = fixture(SPL_TOKEN, 3);
        value["transaction"] = encoding;
        let transaction = serde_json::from_value(value).unwrap();
        assert!(transaction_update(123, 42, transaction, &address(12)).is_err());
    }
}

/// A parsed CPI cannot be skipped: it might contain the transfer being indexed.
#[test]
fn parsed_inner_instructions_are_rejected() {
    let mut value = fixture(SPL_TOKEN, 3);
    value["meta"]["innerInstructions"] = json!([{
        "index": 0, "instructions": [{
            "program": "spl-token", "programId": SPL_TOKEN,
            "parsed": {"type": "transfer", "info": {}}, "stackHeight": 2
        }]
    }]);
    let transaction = serde_json::from_value(value).unwrap();
    assert!(transaction_update(123, 42, transaction, &address(12)).is_err());
}

/// Transfer identity uses only the first signature; additional signatures are not decoded.
#[test]
fn first_signature_is_required_and_additional_signatures_are_unused() {
    let mut value = fixture(SPL_TOKEN, 3);
    value["transaction"]["signatures"]
        .as_array_mut()
        .unwrap()
        .push(json!("!"));
    let update = normalize(value.clone(), &address(12)).unwrap().unwrap();
    assert_eq!(
        extract_transfers(&update, &mint(SPL_TOKEN)).unwrap(),
        vec![expected_transfer(3)]
    );

    value["transaction"]["signatures"] = json!([]);
    let error = normalize(value, &address(12)).unwrap_err();
    assert!(error.to_string().contains("missing transaction signature"));
}

#[test]
fn matching_invalid_base58_is_an_error_not_a_dropped_transaction() {
    for target in ["signature", "account", "data"] {
        let mut value = fixture(SPL_TOKEN, 3);
        match target {
            "signature" => value["transaction"]["signatures"][0] = json!("!"),
            "account" => value["transaction"]["message"]["accountKeys"][0] = json!("!"),
            _ => value["transaction"]["message"]["instructions"][0]["data"] = json!("!"),
        }
        assert!(normalize(value, &address(12)).is_err());
    }
}
