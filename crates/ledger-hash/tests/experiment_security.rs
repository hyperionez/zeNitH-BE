use std::fmt::Display;
use std::str::FromStr;

use chrono::{DateTime, TimeZone, Utc};
use ledger_core::{Event, EventType};
use ledger_hash::{
    canonical_experiment_payload, canonical_forecast_payload, canonical_payload_for_version,
    chain_hash, leaf_hash, merkle_proof, merkle_root, verify_proof, ExperimentKind,
    ExperimentRecord, ForecastRecord, ForecastValue, Hash, HashError, MerkleProof,
    EXPERIMENT_HASH_VERSION_V1, EXPERIMENT_STREAM, FORECAST_HASH_VERSION_V1, GENESIS_HASH,
    HASH_VERSION_V1, HASH_VERSION_V2, MAX_EXPERIMENT_ID_CHARS, MAX_EXPERIMENT_NOTE_CHARS,
    MAX_GIT_COMMIT_CHARS,
};
use rust_decimal::Decimal;
use serde_json::Value;
use uuid::Uuid;

const STREAM2_VECTORS_JSON: &str = include_str!("../../../spec/test-vectors/stream2-v1.json");

const EXPECTED_STREAM2_KEYS: [&str; 11] = [
    "created_at",
    "experiment_id",
    "git_commit",
    "kind",
    "note",
    "protocol_hash",
    "record_id",
    "seq",
    "stream",
    "testset_hash",
    "v",
];

fn must<T, E: Display>(result: Result<T, E>) -> T {
    result.unwrap_or_else(|error| panic!("{error}"))
}

fn decimal(text: &str) -> Decimal {
    must(Decimal::from_str(text))
}

fn utc_micros(second: u32, micros: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 5, 1, 12, 0, second)
        .single()
        .unwrap_or_else(|| panic!("invalid timestamp"))
        + chrono::Duration::microseconds(i64::from(micros))
}

fn decode_hex_hash(text: &str) -> Hash {
    let trimmed = text.strip_prefix("0x").unwrap_or(text);
    assert_eq!(trimmed.len(), 64, "expected 64 hex chars, got {text}");
    let mut output = [0u8; 32];
    for (index, slot) in output.iter_mut().enumerate() {
        let pair = &trimmed[index * 2..index * 2 + 2];
        *slot = must(u8::from_str_radix(pair, 16));
    }
    output
}

fn sample_experiment(seq: u64) -> ExperimentRecord {
    ExperimentRecord {
        seq,
        record_id: Uuid::from_u128(0x0000_0000_0000_0000_0000_0000_0004_0000 + u128::from(seq)),
        created_at: utc_micros(10, 123_456),
        experiment_id: "r1-rlvr-security-001".to_string(),
        kind: ExperimentKind::Preregistration,
        protocol_hash: [0x11; 32],
        testset_hash: Some([0x22; 32]),
        git_commit: "0123456789abcdef0123456789abcdef01234567".to_string(),
        note: "synthetic pre-registration record".to_string(),
    }
}

#[test]
fn stream2_hashes_are_domain_separated_from_stream0_stream1_and_merkle_nodes() {
    let shared_id = Uuid::from_u128(0x9999);
    let shared_time = utc_micros(1, 0);
    let shared_salt = [0x42; 32];

    let stream0_event = Event {
        seq: 1,
        event_type: EventType::Deposit,
        asset: None,
        quantity: None,
        price_usd: None,
        amount_usd: decimal("100.00000000"),
        fee_usd: Decimal::ZERO,
        note: Some(r#"{"stream":2,"v":1}"#.to_string()),
        reverses_seq: None,
        event_id: Some(shared_id),
        occurred_at: Some(shared_time),
        recorded_at: Some(shared_time),
        source: Some("manual".to_string()),
        to_asset: None,
        to_quantity: None,
    };
    let stream1_forecast = ForecastRecord {
        seq: 1,
        forecast_id: shared_id,
        created_at: shared_time,
        model_run_id: shared_id,
        asset: "COINA".to_string(),
        target: "vol_1d".to_string(),
        value: ForecastValue::Decimal(decimal("0.050000000000")),
        valid_from: shared_time,
        valid_to: utc_micros(30, 0),
    };
    let mut stream2_record = sample_experiment(1);
    stream2_record.record_id = shared_id;
    stream2_record.created_at = shared_time;
    stream2_record.note = r#"{"stream":1,"amount_usd":"100.00000000"}"#.to_string();

    let payload_s0_v1 = must(canonical_payload_for_version(
        &stream0_event,
        HASH_VERSION_V1,
    ));
    let payload_s0_v2 = must(canonical_payload_for_version(
        &stream0_event,
        HASH_VERSION_V2,
    ));
    let payload_s1 = must(canonical_forecast_payload(
        &stream1_forecast,
        FORECAST_HASH_VERSION_V1,
    ));
    let payload_s2 = must(canonical_experiment_payload(
        &stream2_record,
        EXPERIMENT_HASH_VERSION_V1,
    ));

    let leaves = [
        leaf_hash(&shared_salt, &payload_s0_v1),
        leaf_hash(&shared_salt, &payload_s0_v2),
        leaf_hash(&shared_salt, &payload_s1),
        leaf_hash(&shared_salt, &payload_s2),
    ];
    for first_index in 0..leaves.len() {
        for second_index in (first_index + 1)..leaves.len() {
            assert_ne!(leaves[first_index], leaves[second_index]);
            assert_ne!(
                chain_hash(&GENESIS_HASH, &leaves[first_index]),
                chain_hash(&GENESIS_HASH, &leaves[second_index])
            );
        }
    }

    let parsed_s2: Value = must(serde_json::from_slice(&payload_s2));
    assert_eq!(parsed_s2["stream"], Value::from(EXPERIMENT_STREAM));
    assert_eq!(parsed_s2["v"], Value::from(EXPERIMENT_HASH_VERSION_V1));

    let two_leaf_root = must(merkle_root(&[leaves[2], leaves[3]]));
    let mut forged_internal_payload = Vec::with_capacity(65);
    forged_internal_payload.push(0x01);
    forged_internal_payload.extend_from_slice(&leaves[2]);
    forged_internal_payload.extend_from_slice(&leaves[3]);
    assert_ne!(
        leaf_hash(&shared_salt, &forged_internal_payload),
        two_leaf_root
    );
}

#[test]
fn stream2_canonical_json_enforces_sorted_keys_splicing_safety_and_none_vs_empty() {
    let mut record = sample_experiment(1);
    record.note = "lr 5e-6 → 2e-6 \"quoted\" \\ slash / \n\t漢字 🧪".to_string();
    let payload = must(canonical_experiment_payload(
        &record,
        EXPERIMENT_HASH_VERSION_V1,
    ));
    let text = must(std::str::from_utf8(&payload));
    let parsed: Value = must(serde_json::from_str(text));
    let object = parsed
        .as_object()
        .unwrap_or_else(|| panic!("canonical payload must be JSON object"));
    let actual_keys: Vec<&str> = object.keys().map(String::as_str).collect();
    assert_eq!(actual_keys, EXPECTED_STREAM2_KEYS);
    assert!(text.contains("→") && text.contains("漢字") && text.contains("🧪"));
    assert_eq!(text, must(serde_json::to_string(&parsed)));

    let mut left_splice = sample_experiment(1);
    left_splice.experiment_id = "ab".to_string();
    left_splice.git_commit = "cd".to_string();
    let mut right_splice = sample_experiment(1);
    right_splice.experiment_id = "abc".to_string();
    right_splice.git_commit = "d".to_string();
    assert_ne!(
        must(canonical_experiment_payload(
            &left_splice,
            EXPERIMENT_HASH_VERSION_V1
        )),
        must(canonical_experiment_payload(
            &right_splice,
            EXPERIMENT_HASH_VERSION_V1
        ))
    );

    let mut injected_note = sample_experiment(1);
    injected_note.note = r#"ok","kind":"result","seq":999,"ignored":""#.to_string();
    let injected_bytes = must(canonical_experiment_payload(
        &injected_note,
        EXPERIMENT_HASH_VERSION_V1,
    ));
    let injected_value: Value = must(serde_json::from_slice(&injected_bytes));
    assert_eq!(
        injected_value
            .as_object()
            .unwrap_or_else(|| panic!("must be object"))
            .len(),
        EXPECTED_STREAM2_KEYS.len()
    );
    assert_eq!(injected_value["kind"], Value::from("preregistration"));
    assert_eq!(injected_value["seq"], Value::from(1));

    let mut none_testset = sample_experiment(1);
    none_testset.testset_hash = None;
    let mut zero_testset = sample_experiment(1);
    zero_testset.testset_hash = Some([0u8; 32]);
    assert_ne!(
        must(canonical_experiment_payload(
            &none_testset,
            EXPERIMENT_HASH_VERSION_V1
        )),
        must(canonical_experiment_payload(
            &zero_testset,
            EXPERIMENT_HASH_VERSION_V1
        ))
    );

    let mut empty_note = sample_experiment(1);
    empty_note.note = String::new();
    let mut space_note = sample_experiment(1);
    space_note.note = " ".to_string();
    let mut literal_null_note = sample_experiment(1);
    literal_null_note.note = "null".to_string();
    let note_payloads = [
        must(canonical_experiment_payload(
            &empty_note,
            EXPERIMENT_HASH_VERSION_V1,
        )),
        must(canonical_experiment_payload(
            &space_note,
            EXPERIMENT_HASH_VERSION_V1,
        )),
        must(canonical_experiment_payload(
            &literal_null_note,
            EXPERIMENT_HASH_VERSION_V1,
        )),
    ];
    assert_ne!(note_payloads[0], note_payloads[1]);
    assert_ne!(note_payloads[0], note_payloads[2]);
    assert_ne!(note_payloads[1], note_payloads[2]);
}

#[test]
fn stream2_tampering_any_field_breaks_leaf_chain_and_merkle_proof() {
    let first = sample_experiment(1);
    let second = sample_experiment(2);
    let third = sample_experiment(3);
    let salts = [[0x01; 32], [0x02; 32], [0x03; 32]];
    let leaves: Vec<Hash> = [&first, &second, &third]
        .into_iter()
        .zip(salts)
        .map(|(record, salt)| {
            leaf_hash(
                &salt,
                &must(canonical_experiment_payload(
                    record,
                    EXPERIMENT_HASH_VERSION_V1,
                )),
            )
        })
        .collect();
    let original_chain = leaves
        .iter()
        .fold(GENESIS_HASH, |previous, leaf| chain_hash(&previous, leaf));
    let original_root = must(merkle_root(&leaves));
    let proof_second = must(merkle_proof(&leaves, 1));
    assert!(verify_proof(&leaves[1], &proof_second, &original_root));

    let mut mutated_records = Vec::new();
    let mut bad_seq = second.clone();
    bad_seq.seq = 4;
    mutated_records.push(("seq", bad_seq));

    let mut bad_record_id = second.clone();
    bad_record_id.record_id = Uuid::from_u128(0xdead);
    mutated_records.push(("record_id", bad_record_id));

    let mut bad_time = second.clone();
    bad_time.created_at = utc_micros(10, 123_457);
    mutated_records.push(("created_at", bad_time));

    let mut bad_experiment_id = second.clone();
    bad_experiment_id.experiment_id = "r1-rlvr-security-002".to_string();
    mutated_records.push(("experiment_id", bad_experiment_id));

    let mut bad_kind = second.clone();
    bad_kind.kind = ExperimentKind::Result;
    mutated_records.push(("kind", bad_kind));

    let mut bad_protocol = second.clone();
    bad_protocol.protocol_hash[31] ^= 0x01;
    mutated_records.push(("protocol_hash", bad_protocol));

    let mut bad_testset_bit = second.clone();
    bad_testset_bit.testset_hash = Some({
        let mut flipped = [0x22; 32];
        flipped[0] ^= 0x80;
        flipped
    });
    mutated_records.push(("testset_hash_bit", bad_testset_bit));

    let mut bad_testset_none = second.clone();
    bad_testset_none.testset_hash = None;
    mutated_records.push(("testset_hash_none", bad_testset_none));

    let mut bad_commit = second.clone();
    bad_commit.git_commit = "1123456789abcdef0123456789abcdef01234567".to_string();
    mutated_records.push(("git_commit", bad_commit));

    let mut bad_note = second.clone();
    bad_note.note.push(' ');
    mutated_records.push(("note", bad_note));

    for (label, tampered) in mutated_records {
        let tampered_leaf = leaf_hash(
            &salts[1],
            &must(canonical_experiment_payload(
                &tampered,
                EXPERIMENT_HASH_VERSION_V1,
            )),
        );
        assert_ne!(tampered_leaf, leaves[1], "mutation {label} kept same leaf");
        assert!(
            !verify_proof(&tampered_leaf, &proof_second, &original_root),
            "mutation {label} passed original merkle proof"
        );
        let tampered_chain = [leaves[0], tampered_leaf, leaves[2]]
            .iter()
            .fold(GENESIS_HASH, |previous, leaf| chain_hash(&previous, leaf));
        assert_ne!(
            tampered_chain, original_chain,
            "mutation {label} kept same chain"
        );
    }

    let mut bad_salt = salts[1];
    bad_salt[0] ^= 0x01;
    let bad_salt_leaf = leaf_hash(
        &bad_salt,
        &must(canonical_experiment_payload(
            &second,
            EXPERIMENT_HASH_VERSION_V1,
        )),
    );
    assert_ne!(bad_salt_leaf, leaves[1]);
    assert!(!verify_proof(&bad_salt_leaf, &proof_second, &original_root));

    let swapped_chain = [leaves[1], leaves[0], leaves[2]]
        .iter()
        .fold(GENESIS_HASH, |previous, leaf| chain_hash(&previous, leaf));
    assert_ne!(swapped_chain, original_chain);
}

#[test]
fn stream2_rejects_invalid_versions_seq_ids_commits_and_notes() {
    let base = sample_experiment(1);
    for bad_version in [0u32, 2, 3, u32::MAX] {
        assert_eq!(
            canonical_experiment_payload(&base, bad_version),
            Err(HashError::UnsupportedVersion {
                seq: 1,
                hash_version: bad_version,
            })
        );
    }

    let mut zero_seq = base.clone();
    zero_seq.seq = 0;
    assert_eq!(
        canonical_experiment_payload(&zero_seq, EXPERIMENT_HASH_VERSION_V1),
        Err(HashError::InvalidField {
            seq: 0,
            field: "seq",
        })
    );

    let too_long_id = "a".repeat(MAX_EXPERIMENT_ID_CHARS + 1);
    for bad_id in [
        "",
        "a",
        "Ab",
        "exp_UPPER",
        "-ab",
        ".ab",
        "_ab",
        "../escape",
        "ab/cd",
        "ab cd",
        "ab\ncd",
        "ab\0cd",
        "abé",
        too_long_id.as_str(),
    ] {
        let mut record = base.clone();
        record.experiment_id = bad_id.to_string();
        assert_eq!(
            canonical_experiment_payload(&record, EXPERIMENT_HASH_VERSION_V1),
            Err(HashError::InvalidField {
                seq: 1,
                field: "experiment_id",
            }),
            "expected rejection for experiment_id={bad_id:?}"
        );
    }

    let too_long_commit = "a".repeat(MAX_GIT_COMMIT_CHARS + 1);
    for bad_commit in [
        "",
        "abc def",
        "abc/def",
        "../head",
        "abc;id",
        "abc\n",
        "abc\0",
        "é",
        too_long_commit.as_str(),
    ] {
        let mut record = base.clone();
        record.git_commit = bad_commit.to_string();
        assert_eq!(
            canonical_experiment_payload(&record, EXPERIMENT_HASH_VERSION_V1),
            Err(HashError::InvalidField {
                seq: 1,
                field: "git_commit",
            }),
            "expected rejection for git_commit={bad_commit:?}"
        );
    }

    let too_long_ascii_note = "n".repeat(MAX_EXPERIMENT_NOTE_CHARS + 1);
    let too_long_unicode_note = "🧪".repeat(MAX_EXPERIMENT_NOTE_CHARS + 1);
    for bad_note in [
        too_long_ascii_note.as_str(),
        too_long_unicode_note.as_str(),
        "before\0after",
    ] {
        let mut record = base.clone();
        record.note = bad_note.to_string();
        assert_eq!(
            canonical_experiment_payload(&record, EXPERIMENT_HASH_VERSION_V1),
            Err(HashError::InvalidField {
                seq: 1,
                field: "note",
            })
        );
    }

    let mut max_unicode_note = base;
    max_unicode_note.note = "🧪".repeat(MAX_EXPERIMENT_NOTE_CHARS);
    assert!(canonical_experiment_payload(&max_unicode_note, EXPERIMENT_HASH_VERSION_V1).is_ok());
}

#[test]
fn stream2_shared_vectors_match_and_forged_merkle_proofs_fail() {
    let document: Value = must(serde_json::from_str(STREAM2_VECTORS_JSON));
    let records = document["records"]
        .as_array()
        .unwrap_or_else(|| panic!("records array missing"));
    assert_eq!(records.len(), 11);

    let mut leaves = Vec::with_capacity(records.len());
    let mut previous_chain = decode_hex_hash(
        document["genesis"]
            .as_str()
            .unwrap_or_else(|| panic!("genesis missing")),
    );

    for entry in records {
        let raw_record = &entry["record"];
        let kind_code = raw_record["kind"]
            .as_str()
            .unwrap_or_else(|| panic!("kind missing"));
        let record = ExperimentRecord {
            seq: raw_record["seq"]
                .as_u64()
                .unwrap_or_else(|| panic!("seq missing")),
            record_id: must(Uuid::from_str(
                raw_record["record_id"]
                    .as_str()
                    .unwrap_or_else(|| panic!("record_id missing")),
            )),
            created_at: must(DateTime::parse_from_rfc3339(
                raw_record["created_at"]
                    .as_str()
                    .unwrap_or_else(|| panic!("created_at missing")),
            ))
            .with_timezone(&Utc),
            experiment_id: raw_record["experiment_id"]
                .as_str()
                .unwrap_or_else(|| panic!("experiment_id missing"))
                .to_string(),
            kind: ExperimentKind::from_code(kind_code)
                .unwrap_or_else(|| panic!("unknown kind {kind_code}")),
            protocol_hash: decode_hex_hash(
                raw_record["protocol_hash"]
                    .as_str()
                    .unwrap_or_else(|| panic!("protocol_hash missing")),
            ),
            testset_hash: raw_record["testset_hash"].as_str().map(decode_hex_hash),
            git_commit: raw_record["git_commit"]
                .as_str()
                .unwrap_or_else(|| panic!("git_commit missing"))
                .to_string(),
            note: raw_record["note"]
                .as_str()
                .unwrap_or_else(|| panic!("note missing"))
                .to_string(),
        };
        let payload = must(canonical_experiment_payload(
            &record,
            EXPERIMENT_HASH_VERSION_V1,
        ));
        assert_eq!(
            must(std::str::from_utf8(&payload)),
            entry["payload"]
                .as_str()
                .unwrap_or_else(|| panic!("payload missing"))
        );
        let salt = decode_hex_hash(
            entry["salt"]
                .as_str()
                .unwrap_or_else(|| panic!("salt missing")),
        );
        let leaf = leaf_hash(&salt, &payload);
        let expected_leaf = decode_hex_hash(
            entry["leaf_hash"]
                .as_str()
                .unwrap_or_else(|| panic!("leaf_hash missing")),
        );
        assert_eq!(leaf, expected_leaf);

        let link = chain_hash(&previous_chain, &leaf);
        let expected_chain = decode_hex_hash(
            entry["chain_hash"]
                .as_str()
                .unwrap_or_else(|| panic!("chain_hash missing")),
        );
        assert_eq!(link, expected_chain);
        previous_chain = link;
        leaves.push(leaf);
    }

    let batches = document["batches"]
        .as_array()
        .unwrap_or_else(|| panic!("batches array missing"));
    for batch in batches {
        let from_seq = usize::try_from(
            batch["from_seq"]
                .as_u64()
                .unwrap_or_else(|| panic!("from_seq missing")),
        )
        .unwrap_or_else(|error| panic!("{error}"));
        let to_seq = usize::try_from(
            batch["to_seq"]
                .as_u64()
                .unwrap_or_else(|| panic!("to_seq missing")),
        )
        .unwrap_or_else(|error| panic!("{error}"));
        let slice = &leaves[from_seq - 1..to_seq];
        let expected_root = decode_hex_hash(
            batch["merkle_root"]
                .as_str()
                .unwrap_or_else(|| panic!("merkle_root missing")),
        );
        assert_eq!(must(merkle_root(slice)), expected_root);

        for proof_entry in batch["proofs"]
            .as_array()
            .unwrap_or_else(|| panic!("proofs missing"))
        {
            let index = usize::try_from(
                proof_entry["index"]
                    .as_u64()
                    .unwrap_or_else(|| panic!("index missing")),
            )
            .unwrap_or_else(|error| panic!("{error}"));
            let proof = must(merkle_proof(slice, index));
            assert!(verify_proof(&slice[index], &proof, &expected_root));
            if !proof.siblings.is_empty() {
                let mut flipped_direction = proof.clone();
                flipped_direction.sibling_on_left ^= 1;
                assert!(!verify_proof(
                    &slice[index],
                    &flipped_direction,
                    &expected_root
                ));
            }
        }
    }

    let oversized_proof = MerkleProof {
        siblings: vec![[0xAA; 32]; 65],
        sibling_on_left: 0,
    };
    assert!(!verify_proof(&leaves[0], &oversized_proof, &leaves[0]));
}
