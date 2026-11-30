//! Exercises token-instruction decoding with synthetic outer/CPI transactions and balance snapshots.

use super::*;
use helius_laserstream::{
    grpc::SubscribeUpdateTransactionInfo,
    solana::storage::confirmed_block::{
        CompiledInstruction, InnerInstructions, Message, MessageAddressTableLookup, MessageHeader,
        Transaction, TransactionError, TransactionStatusMeta, UiTokenAmount,
    },
};

/// Generate deterministic public-key bytes so fixture account indexes are easy to follow.
fn key(byte: u8) -> Vec<u8> {
    vec![byte; 32]
}

/// Encode fixture key bytes in the same base58 form as stored Solana addresses.
fn address(byte: u8) -> String {
    bs58::encode(key(byte)).into_string()
}

/// Provide fixed registry metadata matching the chosen token program.
fn mint(program: &str) -> Mint {
    Mint {
        address: address(12),
        name: "Test token".into(),
        decimals: 6,
        standard: match program {
            SPL_TOKEN => TokenStandard::Spl,
            TOKEN_2022 => TokenStandard::Token2022,
            _ => panic!("unsupported fixture token program"),
        },
        last_indexed_slot: None,
    }
}

/// Encode the supported transfer layouts, including checked decimals and explicit fees.
fn payload(tag: u8, amount: u64) -> Vec<u8> {
    let mut data = if tag == 26 { vec![26, 1] } else { vec![tag] };
    data.extend_from_slice(&amount.to_le_bytes());
    if tag != 3 {
        data.push(6);
    }
    if tag == 26 {
        data.extend_from_slice(&7_u64.to_le_bytes());
    }
    data
}

/// Construct a token-balance snapshot with optional owner information.
fn balance(index: u32, owner: Option<u8>, program: &str) -> TokenBalance {
    TokenBalance {
        account_index: index,
        mint: address(12),
        ui_token_amount: Some(UiTokenAmount {
            decimals: 6,
            amount: "1000".into(),
            ..Default::default()
        }),
        owner: owner.map(address).unwrap_or_default(),
        program_id: program.into(),
    }
}

/// Model a successful outer transfer with consistent account keys and pre/post snapshots.
fn fixture(program: &str, tag: u8, amount: u64) -> SubscribeUpdateTransaction {
    let instruction = CompiledInstruction {
        program_id_index: 4,
        accounts: if tag == 3 {
            vec![1, 3, 0]
        } else {
            vec![1, 2, 3, 0]
        },
        data: payload(tag, amount),
    };
    let balances = vec![balance(1, Some(21), program), balance(3, Some(22), program)];
    SubscribeUpdateTransaction {
        slot: 123,
        transaction: Some(SubscribeUpdateTransactionInfo {
            signature: vec![7; 64],
            index: 42,
            transaction: Some(Transaction {
                signatures: vec![vec![7; 64]],
                message: Some(Message {
                    header: Some(MessageHeader {
                        num_required_signatures: 1,
                        ..Default::default()
                    }),
                    account_keys: vec![
                        key(10),
                        key(11),
                        key(12),
                        key(13),
                        bs58::decode(program).into_vec().unwrap(),
                        key(15),
                    ],
                    recent_blockhash: key(30),
                    instructions: vec![instruction],
                    ..Default::default()
                }),
            }),
            meta: Some(TransactionStatusMeta {
                pre_balances: vec![100; 6],
                post_balances: vec![100; 6],
                pre_token_balances: balances.clone(),
                post_token_balances: balances,
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// Expose the fixture message for account-index and instruction mutation tests.
fn message(update: &mut SubscribeUpdateTransaction) -> &mut Message {
    update
        .transaction
        .as_mut()
        .unwrap()
        .transaction
        .as_mut()
        .unwrap()
        .message
        .as_mut()
        .unwrap()
}

/// Expose execution metadata for balance, failure, and CPI test variations.
fn meta(update: &mut SubscribeUpdateTransaction) -> &mut TransactionStatusMeta {
    update.transaction.as_mut().unwrap().meta.as_mut().unwrap()
}

/// Move the fixture transfer beneath a non-token outer call to exercise inner instructions.
fn cpi_fixture(program: &str, tag: u8, amount: u64) -> SubscribeUpdateTransaction {
    let mut update = fixture(program, tag, amount);
    let transfer = message(&mut update).instructions[0].clone();
    message(&mut update).instructions[0] = CompiledInstruction {
        program_id_index: 5,
        ..Default::default()
    };
    meta(&mut update).inner_instructions = vec![InnerInstructions {
        index: 0,
        instructions: vec![InnerInstruction {
            program_id_index: 4,
            accounts: transfer.accounts,
            data: transfer.data,
            stack_height: Some(2),
        }],
    }];

    update
}

/// Unwrap extraction for fixtures expected to produce a successful normalized transaction.
fn decode(update: &SubscribeUpdateTransaction, program: &str) -> TransactionTransfers {
    extract_transfers(update, &mint(program)).unwrap().unwrap()
}

/// Check that malformed fixtures fail with an actionable diagnostic fragment.
fn error(update: &SubscribeUpdateTransaction, program: &str, expected: &str) {
    let error = extract_transfers(update, &mint(program))
        .unwrap_err()
        .to_string();
    assert!(
        error.contains(expected),
        "expected {expected:?} in {error:?}"
    );
}

/// Legacy SPL and Token-2022 layouts must normalize to the same transfer representation.
#[test]
fn both_programs_and_all_supported_instruction_forms() {
    for (program, tag) in [
        (SPL_TOKEN, 3),
        (SPL_TOKEN, 12),
        (TOKEN_2022, 3),
        (TOKEN_2022, 12),
        (TOKEN_2022, 26),
    ] {
        let update = fixture(program, tag, 1_234_567);
        let result = decode(&update, program);
        assert_eq!(result.slot, 123);
        assert_eq!(result.transaction_index, 42);
        assert_eq!(result.signature, bs58::encode([7; 64]).into_string());
        assert_eq!(
            result.transfers,
            vec![Transfer {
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
                amount: 1_234_567,
                fee: (tag == 26).then_some(7),
            }]
        );
    }
}

/// Instruction amounts must remain exact across the entire unsigned 64-bit range.
#[test]
fn preserves_zero_and_max_u64_without_float_conversion() {
    for amount in [0, u64::MAX] {
        for program in [SPL_TOKEN, TOKEN_2022] {
            for tag in [3, 12, 26] {
                if tag == 26 && program == SPL_TOKEN {
                    continue;
                }
                let mut update = fixture(program, tag, amount);
                if tag == 26 {
                    message(&mut update).instructions[0].data[11..19]
                        .copy_from_slice(&amount.to_le_bytes());
                }
                let transfer = decode(&update, program).transfers.remove(0);
                assert_eq!(transfer.amount, amount);
                assert_eq!(transfer.fee, (tag == 26).then_some(amount));
            }
        }
    }
}

/// Different execution positions must survive extraction even when transfer contents match.
#[test]
fn outer_and_nested_cpi_positions_are_distinct_without_deduplicating_transfers() {
    let mut update = fixture(SPL_TOKEN, 12, 123);
    let instruction = message(&mut update).instructions[0].clone();
    message(&mut update).instructions.push(CompiledInstruction {
        program_id_index: 5,
        ..Default::default()
    });
    // Protobuf group order is not execution order; positions are still stable.
    meta(&mut update).inner_instructions = vec![
        InnerInstructions {
            index: 1,
            instructions: vec![InnerInstruction {
                program_id_index: 4,
                accounts: instruction.accounts.clone(),
                data: instruction.data.clone(),
                stack_height: Some(2),
            }],
        },
        InnerInstructions {
            index: 0,
            instructions: vec![
                InnerInstruction {
                    program_id_index: 5,
                    ..Default::default()
                },
                InnerInstruction {
                    program_id_index: 4,
                    accounts: instruction.accounts,
                    data: instruction.data,
                    stack_height: Some(2),
                },
            ],
        },
    ];

    let positions: Vec<_> = decode(&update, SPL_TOKEN)
        .transfers
        .iter()
        .map(|transfer| (transfer.instruction_index, transfer.inner_instruction_index))
        .collect();
    assert_eq!(positions, vec![(0, None), (0, Some(1)), (1, Some(0))]);
}

/// Versioned account indexes resolve against static keys followed by both loaded-address lists.
#[test]
fn loaded_addresses_are_static_then_writable_then_readonly_for_outer_and_cpi() {
    let mut update = fixture(TOKEN_2022, 26, 500);
    let original = message(&mut update).account_keys.clone();
    let msg = message(&mut update);
    msg.versioned = true;
    msg.account_keys = vec![original[0].clone(), original[5].clone()];
    msg.address_table_lookups = vec![MessageAddressTableLookup {
        account_key: key(40),
        writable_indexes: vec![8, 2],
        readonly_indexes: vec![3, 9],
    }];
    // source=2, destination=3, mint=4, token program=5.
    msg.instructions[0].program_id_index = 5;
    msg.instructions[0].accounts = vec![2, 4, 3, 0];
    let instruction = msg.instructions[0].clone();
    let metadata = meta(&mut update);
    metadata.loaded_writable_addresses = vec![original[1].clone(), original[3].clone()];
    metadata.loaded_readonly_addresses = vec![original[2].clone(), original[4].clone()];
    for row in metadata
        .pre_token_balances
        .iter_mut()
        .chain(&mut metadata.post_token_balances)
    {
        row.account_index = if row.account_index == 1 { 2 } else { 3 };
    }
    metadata.inner_instructions = vec![InnerInstructions {
        index: 0,
        instructions: vec![InnerInstruction {
            program_id_index: instruction.program_id_index,
            accounts: instruction.accounts,
            data: instruction.data,
            ..Default::default()
        }],
    }];

    let result = decode(&update, TOKEN_2022);
    assert_eq!(result.transfers.len(), 2);
    for transfer in result.transfers {
        assert_eq!(transfer.source, address(11));
        assert_eq!(transfer.destination, address(13));
        assert_eq!(transfer.mint, address(12));
    }
}

/// Missing owner metadata must not be replaced with the instruction authority.
#[test]
fn absent_owners_are_null_not_the_signer_or_delegate() {
    let mut update = fixture(SPL_TOKEN, 3, 5);
    for row in meta(&mut update).pre_token_balances.iter_mut() {
        row.owner.clear();
        row.program_id.clear(); // Older metadata may omit the program id.
    }
    meta(&mut update).post_token_balances.clear();
    let transfer = decode(&update, SPL_TOKEN).transfers.remove(0);
    assert_eq!(transfer.source_owner, None);
    assert_eq!(transfer.destination_owner, None);
    assert_ne!(transfer.source, address(10));
}

/// New and closed accounts may supply usable metadata on only one side of a transaction.
#[test]
fn created_destination_and_closed_source_use_both_snapshots() {
    let mut update = fixture(SPL_TOKEN, 3, 5);
    meta(&mut update)
        .pre_token_balances
        .retain(|row| row.account_index == 1);
    meta(&mut update)
        .post_token_balances
        .retain(|row| row.account_index == 3);
    let transfer = decode(&update, SPL_TOKEN).transfers.remove(0);
    assert_eq!(transfer.source_owner, Some(address(21)));
    assert_eq!(transfer.destination_owner, Some(address(22)));
}

/// Unchecked transfers need endpoint mint identity, not balance-derived decimal discovery.
#[test]
fn unchecked_mint_can_come_from_either_endpoint_without_ui_token_amount() {
    for program in [SPL_TOKEN, TOKEN_2022] {
        for available in [1, 3] {
            for post_only in [false, true] {
                let mut update = fixture(program, 3, 5);
                let metadata = meta(&mut update);
                let (keep, clear) = if post_only {
                    (
                        &mut metadata.post_token_balances,
                        &mut metadata.pre_token_balances,
                    )
                } else {
                    (
                        &mut metadata.pre_token_balances,
                        &mut metadata.post_token_balances,
                    )
                };
                keep.retain(|row| row.account_index == available);
                keep[0].ui_token_amount = None;
                clear.clear();
                let transfer = decode(&update, program).transfers.remove(0);
                assert_eq!(transfer.mint, address(12));
                assert_eq!(transfer.amount, 5);
                assert_eq!(transfer.source_owner, (available == 1).then(|| address(21)));
                assert_eq!(
                    transfer.destination_owner,
                    (available == 3).then(|| address(22))
                );
            }
        }
    }
}

/// Checked layouts carry mint identity; multisig and hook accounts must remain acceptable.
#[test]
fn checked_instructions_need_no_balance_metadata_and_allow_extra_accounts() {
    for (program, tag) in [(SPL_TOKEN, 12), (TOKEN_2022, 12), (TOKEN_2022, 26)] {
        let mut update = fixture(program, tag, 100);
        meta(&mut update).pre_token_balances.clear();
        meta(&mut update).post_token_balances.clear();
        message(&mut update).instructions[0].accounts.extend([0, 5]);
        let transfer = decode(&update, program).transfers.remove(0);
        assert_eq!(transfer.source_owner, None);
        assert_eq!(transfer.destination_owner, None);
    }
}

/// A missing owner in one snapshot may be supplied by the other.
#[test]
fn owner_available_in_only_one_snapshot_is_used() {
    let mut update = fixture(SPL_TOKEN, 12, 5);
    meta(&mut update).pre_token_balances[0].owner.clear();
    meta(&mut update).post_token_balances[1].owner.clear();
    let transfer = decode(&update, SPL_TOKEN).transfers.remove(0);
    assert_eq!(transfer.source_owner, Some(address(21)));
    assert_eq!(transfer.destination_owner, Some(address(22)));
}

/// A legitimate authority change must not reject transfers; pre owners remain preferred.
#[test]
fn valid_pre_post_owner_changes_preserve_transfers_and_pre_owners() {
    for program in [SPL_TOKEN, TOKEN_2022] {
        for tag in [3, 12] {
            let mut update = fixture(program, tag, 5);
            let msg = message(&mut update);
            msg.account_keys[0] = key(21);
            let mut data = vec![6, 2, 1]; // SetAuthority(AccountOwner, Some(new_owner)).
            data.extend_from_slice(&key(31));
            msg.instructions.push(CompiledInstruction {
                program_id_index: 4,
                accounts: vec![1, 0],
                data,
            });
            meta(&mut update).post_token_balances[0].owner = address(31);
            let transfers = decode(&update, program).transfers;
            assert_eq!(transfers.len(), 1);
            assert_eq!(transfers[0].source_owner, Some(address(21)));
            assert_eq!(transfers[0].destination_owner, Some(address(22)));
        }
    }
}

/// Execution status excludes irrelevant updates before inspecting their transaction bodies.
#[test]
fn votes_and_failures_skip_even_without_a_decodable_body() {
    let mut vote = fixture(SPL_TOKEN, 3, 5);
    let info = vote.transaction.as_mut().unwrap();
    info.is_vote = true;
    info.transaction = None;
    info.meta = None;
    info.signature.clear();
    assert_eq!(extract_transfers(&vote, &mint(SPL_TOKEN)).unwrap(), None);
    let mut failed = fixture(SPL_TOKEN, 3, 5);
    meta(&mut failed).err = Some(TransactionError { err: vec![1] });
    let info = failed.transaction.as_mut().unwrap();
    info.transaction = None;
    info.signature.clear();
    assert_eq!(extract_transfers(&failed, &mint(SPL_TOKEN)).unwrap(), None);
}

/// Nonmatching instructions produce no transfers rather than fabricated token movements.
#[test]
fn unrelated_mints_programs_and_unsupported_kinds_keep_an_empty_checkpoint() {
    let mut update = fixture(SPL_TOKEN, 3, 5);
    let mut unrelated = mint(TOKEN_2022);
    unrelated.address = address(99);
    unrelated.decimals = 9;
    assert!(
        extract_transfers(&update, &unrelated)
            .unwrap()
            .unwrap()
            .transfers
            .is_empty()
    );
    message(&mut update).instructions[0].program_id_index = 5;
    assert!(decode(&update, SPL_TOKEN).transfers.is_empty());
    for (program, data) in [
        (SPL_TOKEN, vec![26, 1]),
        (SPL_TOKEN, vec![7]), // MintTo is not a transfer.
        (TOKEN_2022, vec![26, 2]),
        (TOKEN_2022, vec![27, 1]), // Confidential transfer extension.
        (TOKEN_2022, vec![255]),
    ] {
        let mut update = fixture(program, 12, 5);
        message(&mut update).instructions[0].data = data;
        assert!(decode(&update, program).transfers.is_empty());
    }
    message(&mut update).instructions.clear();
    assert!(decode(&update, SPL_TOKEN).transfers.is_empty());
}

/// Successful transfer extraction still requires a transaction body, keys, and execution metadata.
#[test]
fn missing_success_envelopes_are_errors() {
    let base = fixture(SPL_TOKEN, 3, 5);
    let mut update = base.clone();
    update.transaction = None;
    error(&update, SPL_TOKEN, "missing transaction info");
    let mut update = base.clone();
    update.transaction.as_mut().unwrap().meta = None;
    error(&update, SPL_TOKEN, "missing transaction meta");
    let mut update = base.clone();
    update.transaction.as_mut().unwrap().transaction = None;
    error(&update, SPL_TOKEN, "missing transaction body");
    let mut update = base.clone();
    update
        .transaction
        .as_mut()
        .unwrap()
        .transaction
        .as_mut()
        .unwrap()
        .message = None;
    error(&update, SPL_TOKEN, "missing transaction message");

    let mut update = base.clone();
    message(&mut update).account_keys[1].pop();
    error(&update, SPL_TOKEN, "account key 1");
    let mut update = base;
    meta(&mut update).inner_instructions_none = true;
    error(&update, SPL_TOKEN, "recording is unavailable");
}

/// Truncated payloads and unusable account references must fail before indexing raw fields.
#[test]
fn payload_and_account_bounds_are_strict_for_every_form() {
    for (program, tag) in [
        (SPL_TOKEN, 3),
        (SPL_TOKEN, 12),
        (TOKEN_2022, 3),
        (TOKEN_2022, 12),
        (TOKEN_2022, 26),
    ] {
        let base = fixture(program, tag, 100);
        let expected_length = message(&mut base.clone()).instructions[0].data.len();
        for length in 0..expected_length {
            let mut update = base.clone();
            message(&mut update).instructions[0].data.truncate(length);
            assert!(
                extract_transfers(&update, &mint(program)).is_err(),
                "{program} tag {tag} length {length}"
            );
            let mut cpi = cpi_fixture(program, tag, 100);
            meta(&mut cpi).inner_instructions[0].instructions[0]
                .data
                .truncate(length);
            error(&cpi, program, "outer instruction 0, inner instruction 0");
        }

        let minimum = if tag == 3 { 3 } else { 4 };
        for count in 0..minimum {
            let mut update = base.clone();
            message(&mut update).instructions[0]
                .accounts
                .truncate(count);
            error(&update, program, "requires at least");
        }
        let mut update = base.clone();
        message(&mut update).instructions[0].accounts[0] = 250;
        error(&update, program, "account index 250 is out of bounds");
        let mut update = base;
        message(&mut update).instructions[0].program_id_index = u32::MAX;
        error(&update, program, "program id index");
    }
}

/// Layout errors precede account-count errors, which precede explicit-fee validation.
#[test]
fn parser_preserves_layout_account_and_fee_error_precedence() {
    let data = payload(26, 6); // The fixture's explicit fee is 7.
    for (bytes, account_count, expected) in [
        (
            &data[..18],
            0,
            "token transfer tag 26 requires at least 19 data bytes, received 18",
        ),
        (
            data.as_slice(),
            0,
            "token transfer tag 26 requires at least 4 accounts, received 0",
        ),
        (
            data.as_slice(),
            4,
            "explicit expected transfer fee exceeds gross amount",
        ),
    ] {
        let error = parse_transfer_data(bytes, TokenStandard::Token2022, account_count)
            .err()
            .expect("invalid layout must fail");
        assert_eq!(error.to_string(), expected);
    }
}

/// Inner-instruction failures must identify both execution coordinates for diagnosis.
#[test]
fn malformed_cpi_errors_include_both_instruction_positions() {
    let mut update = fixture(SPL_TOKEN, 3, 5);
    meta(&mut update).inner_instructions = vec![InnerInstructions {
        index: 0,
        instructions: vec![InnerInstruction {
            program_id_index: 4,
            accounts: vec![1, 3, 0],
            data: vec![3],
            ..Default::default()
        }],
    }];

    error(
        &update,
        SPL_TOKEN,
        "outer instruction 0, inner instruction 0",
    );
}

/// Duplicate or invalid metadata indexes must not silently overwrite the decoder's lookup tables.
#[test]
fn rejects_ambiguous_or_out_of_bounds_inner_groups_and_balance_rows() {
    let base = fixture(SPL_TOKEN, 3, 5);
    let mut update = base.clone();
    meta(&mut update).inner_instructions = vec![InnerInstructions {
        index: 1,
        instructions: vec![],
    }];
    error(&update, SPL_TOKEN, "parent index 1 is out of bounds");
    let mut update = base.clone();
    meta(&mut update).inner_instructions = vec![
        InnerInstructions {
            index: 0,
            instructions: vec![]
        };
        2
    ];
    error(&update, SPL_TOKEN, "duplicate inner instruction group");
    let mut update = base.clone();
    let row = meta(&mut update).pre_token_balances[0].clone();
    meta(&mut update).pre_token_balances.push(row);
    error(&update, SPL_TOKEN, "duplicate pre token balance");
    let mut update = base;
    meta(&mut update).post_token_balances[0].account_index = u32::MAX;
    error(&update, SPL_TOKEN, "post token balance account index");
}

/// A watched transfer cannot be safely attributed when its mint or program metadata contradicts itself.
#[test]
fn rejects_missing_and_contradictory_relevant_metadata() {
    let base = fixture(SPL_TOKEN, 3, 5);
    let mut update = base.clone();
    meta(&mut update).pre_token_balances.clear();
    meta(&mut update).post_token_balances.clear();
    error(
        &update,
        SPL_TOKEN,
        "cannot determine watched-mint relevance",
    );

    let mut update = base.clone();
    meta(&mut update).post_token_balances[0].mint = address(99);
    error(&update, SPL_TOKEN, "contradictory mint metadata");
    let mut update = base.clone();
    meta(&mut update).pre_token_balances[0].mint = address(99);
    error(&update, SPL_TOKEN, "contradictory mint metadata");

    let mut update = base.clone();
    meta(&mut update).pre_token_balances[0].program_id = TOKEN_2022.into();
    error(&update, SPL_TOKEN, "contradictory token program metadata");
}

/// The checked instruction's explicit mint must agree with any available endpoint snapshots.
#[test]
fn checked_mint_must_match_available_balances() {
    for (program, tag) in [(SPL_TOKEN, 12), (TOKEN_2022, 12), (TOKEN_2022, 26)] {
        let mut update = fixture(program, tag, 100);
        message(&mut update).instructions[0].accounts[1] = 5;
        error(&update, program, "contradictory mint metadata");
    }
}

/// Checked decimal validation uses the registered mint even when no balance amounts are supplied.
#[test]
fn checked_decimals_must_match_registry_without_balance_metadata() {
    for (program, tag) in [(SPL_TOKEN, 12), (TOKEN_2022, 12), (TOKEN_2022, 26)] {
        for inner in [false, true] {
            let mut update = if inner {
                cpi_fixture(program, tag, 100)
            } else {
                fixture(program, tag, 100)
            };
            meta(&mut update).pre_token_balances.clear();
            meta(&mut update).post_token_balances.clear();
            let mut registered = mint(program);
            registered.decimals = 9;
            let error = extract_transfers(&update, &registered)
                .unwrap_err()
                .to_string();
            assert!(
                error.contains("decimals do not match registered mint: expected 9, received 6")
            );
            let data = if inner {
                &mut meta(&mut update).inner_instructions[0].instructions[0].data
            } else {
                &mut message(&mut update).instructions[0].data
            };
            data[if tag == 26 { 10 } else { 9 }] = registered.decimals;
            let result = extract_transfers(&update, &registered).unwrap().unwrap();
            assert_eq!(result.transfers.len(), 1);
            assert_eq!(result.transfers[0].amount, 100);
            assert_eq!(registered.decimals, 9);
        }
    }
}

/// Matching asset addresses must not bypass the registered token-program requirement.
#[test]
fn relevant_transfer_program_must_match_registry_for_outer_and_cpi() {
    for (program, tag) in [
        (SPL_TOKEN, 3),
        (SPL_TOKEN, 12),
        (TOKEN_2022, 3),
        (TOKEN_2022, 12),
        (TOKEN_2022, 26),
    ] {
        for inner in [false, true] {
            let mut update = if inner {
                cpi_fixture(program, tag, 100)
            } else {
                fixture(program, tag, 100)
            };
            let metadata = meta(&mut update);
            if tag == 3 {
                for row in metadata.pre_token_balances.iter_mut() {
                    row.program_id.clear();
                    row.ui_token_amount = None;
                }
                metadata.post_token_balances.clear();
            } else {
                metadata.pre_token_balances.clear();
                metadata.post_token_balances.clear();
            }
            let wrong_program = if program == SPL_TOKEN {
                TOKEN_2022
            } else {
                SPL_TOKEN
            };
            let registered = mint(wrong_program);
            let error = extract_transfers(&update, &registered)
                .unwrap_err()
                .to_string();
            assert!(error.contains("token program does not match registered mint standard"));
            assert!(error.contains(if inner {
                "outer instruction 0, inner instruction 0"
            } else {
                "outer instruction 0"
            }));
        }
    }
}

/// Fixed mint decimals must not depend on incidental UI balance fields.
#[test]
fn balance_amount_metadata_is_not_needed_or_learned() {
    for (program, tag) in [
        (SPL_TOKEN, 3),
        (SPL_TOKEN, 12),
        (TOKEN_2022, 3),
        (TOKEN_2022, 12),
        (TOKEN_2022, 26),
    ] {
        let mut update = fixture(program, tag, 100);
        let expected = decode(&update, program);
        let metadata = meta(&mut update);
        for row in metadata
            .pre_token_balances
            .iter_mut()
            .chain(&mut metadata.post_token_balances)
        {
            row.ui_token_amount = None;
        }
        assert_eq!(decode(&update, program), expected);
        meta(&mut update).pre_token_balances[0].ui_token_amount = Some(UiTokenAmount {
            decimals: 9,
            ..Default::default()
        });
        assert_eq!(decode(&update, program), expected);
    }
}

/// Successful execution metadata, not potentially truncated logs, establishes CPI success.
#[test]
fn successful_cpis_do_not_require_logs_even_when_runtime_logging_is_truncated() {
    for (program, tag) in [
        (SPL_TOKEN, 3),
        (SPL_TOKEN, 12),
        (TOKEN_2022, 3),
        (TOKEN_2022, 12),
        (TOKEN_2022, 26),
    ] {
        let mut expected = decode(&fixture(program, tag, 100), program).transfers;
        expected[0].inner_instruction_index = Some(0);
        for (logs_none, logs) in [
            (true, vec![]),
            (false, vec![]),
            (
                false,
                vec![
                    format!("Program {} invoke [1]", address(15)),
                    format!("Program log: {}", "x".repeat(9_900)),
                    "Log truncated".into(),
                ],
            ),
            (false, vec![format!("Program {program} invoke [2]")]),
        ] {
            let mut update = cpi_fixture(program, tag, 100);
            meta(&mut update).log_messages_none = logs_none;
            meta(&mut update).log_messages = logs;
            assert_eq!(
                decode(&update, program).transfers,
                expected,
                "{program} tag {tag}"
            );
        }
    }
}

/// Nested transfer identity comes from recorded instruction positions rather than log parsing.
#[test]
fn successful_nested_cpis_preserve_positions_without_execution_logs() {
    let mut update = cpi_fixture(TOKEN_2022, 26, 100);
    let mut transfer = meta(&mut update).inner_instructions[0].instructions[0].clone();
    transfer.stack_height = Some(3);
    let mut second = transfer.clone();
    second.data = payload(26, 200);
    second.stack_height = None; // Older metadata can omit stack height.
    let mut sibling = transfer.clone();
    sibling.data = payload(26, 300);
    sibling.stack_height = Some(2);
    meta(&mut update).inner_instructions[0].instructions = vec![
        InnerInstruction {
            program_id_index: 0,
            stack_height: Some(2),
            ..Default::default()
        },
        transfer,
        second,
        sibling,
    ];
    meta(&mut update).log_messages_none = true;
    assert_eq!(
        decode(&update, TOKEN_2022)
            .transfers
            .iter()
            .map(|transfer| (transfer.inner_instruction_index, transfer.amount))
            .collect::<Vec<_>>(),
        vec![(Some(1), 100), (Some(2), 200), (Some(3), 300)]
    );
}

/// Recorded attempts inside a failed transaction must never become persisted transfers.
#[test]
fn failed_transaction_with_recorded_cpis_is_skipped_regardless_of_logs() {
    for program in [SPL_TOKEN, TOKEN_2022] {
        for logs in [vec![], vec!["Log truncated".into()]] {
            let mut update = cpi_fixture(program, 12, 100);
            // An error in a callee or a later instruction fails the entire
            // transaction, including all earlier successful token CPIs.
            meta(&mut update).err = Some(TransactionError { err: vec![1] });
            meta(&mut update).log_messages = logs;
            assert_eq!(extract_transfers(&update, &mint(program)).unwrap(), None);
        }
    }
}

/// The decoder must accept trailing bytes permitted by the token programs' unpackers.
#[test]
fn all_transfer_forms_accept_trailing_bytes_in_outer_and_inner_instructions() {
    for (program, tag) in [
        (SPL_TOKEN, 3),
        (SPL_TOKEN, 12),
        (TOKEN_2022, 3),
        (TOKEN_2022, 12),
        (TOKEN_2022, 26),
    ] {
        for suffix in [vec![0], vec![255, 12, 26, 1], vec![0; 32]] {
            let mut outer = fixture(program, tag, u64::MAX);
            let expected = decode(&outer, program);
            message(&mut outer).instructions[0]
                .data
                .extend_from_slice(&suffix);
            assert_eq!(decode(&outer, program), expected);

            let mut cpi = cpi_fixture(program, tag, u64::MAX);
            let expected = decode(&cpi, program);
            meta(&mut cpi).inner_instructions[0].instructions[0]
                .data
                .extend_from_slice(&suffix);
            assert_eq!(decode(&cpi, program), expected);
        }
    }
}

/// An explicit expected fee cannot represent more token units than the gross transfer.
#[test]
fn explicit_fee_cannot_exceed_gross_amount() {
    let update = fixture(TOKEN_2022, 26, 6);
    error(&update, TOKEN_2022, "fee exceeds gross amount");
}

/// Loaded accounts must be valid public keys and every referenced index must resolve.
#[test]
fn resolved_loaded_keys_still_require_valid_bytes_and_accessible_indexes() {
    let mut update = fixture(SPL_TOKEN, 3, 5);
    meta(&mut update).loaded_writable_addresses.push(key(50));
    message(&mut update).instructions[0].accounts[0] = 6;
    assert_eq!(decode(&update, SPL_TOKEN).transfers[0].source, address(50));
    meta(&mut update).loaded_writable_addresses[0].pop();
    error(&update, SPL_TOKEN, "account key 6 must contain 32 bytes");
    meta(&mut update).loaded_writable_addresses.clear();
    error(&update, SPL_TOKEN, "account index 6 is out of bounds");
}

/// Trust runtime sanitization instead of revalidating unrelated transaction-envelope fields.
#[test]
fn unused_envelope_fields_do_not_affect_transfer_decoding() {
    let mut update = fixture(SPL_TOKEN, 3, 5);
    let expected = decode(&update, SPL_TOKEN);
    let msg = message(&mut update);
    msg.header = None;
    msg.recent_blockhash.clear();
    msg.address_table_lookups
        .push(MessageAddressTableLookup::default());
    update
        .transaction
        .as_mut()
        .unwrap()
        .transaction
        .as_mut()
        .unwrap()
        .signatures
        .push(vec![]);
    assert_eq!(decode(&update, SPL_TOKEN), expected);
}
