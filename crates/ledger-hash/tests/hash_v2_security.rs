use std::fmt::Display;
use std::str::FromStr;

use chrono::{TimeZone, Utc};
use ledger_core::{Event, EventType};
use ledger_hash::{
    canonical_payload, canonical_payload_for_version, chain_hash, is_supported_hash_version,
    leaf_hash, merkle_proof, merkle_root, verify_proof, Hash, HashError, GENESIS_HASH,
    HASH_VERSION_V1, HASH_VERSION_V2,
};
use rust_decimal::Decimal;
use serde_json::Value;
use uuid::Uuid;

const EXPECTED_V2_KEYS: [&str; 16] = [
    "amount_usd",
    "asset",
    "event_id",
    "fee_usd",
    "note",
    "occurred_at",
    "price_usd",
    "quantity",
    "recorded_at",
    "reverses_seq",
    "seq",
    "source",
    "to_asset",
    "to_quantity",
    "type",
    "v",
];

fn must<T, E: Display>(result: Result<T, E>) -> T {
    result.unwrap_or_else(|error| panic!("{error}"))
}

fn decimal(text: &str) -> Decimal {
    must(Decimal::from_str(text))
}

fn moment(second: u32) -> chrono::DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 6, 1, 12, 0, second)
        .single()
        .unwrap_or_else(|| panic!("invalid timestamp"))
}

fn salt(seed: u8) -> Hash {
    [seed; 32]
}

fn swap_event(seq: u64) -> Event {
    Event {
        seq,
        event_type: EventType::Swap,
        asset: Some("ETH".to_string()),
        quantity: Some(decimal("1.5")),
        price_usd: None,
        amount_usd: decimal("1200"),
        fee_usd: decimal("2.4"),
        note: Some("swap \"uji\" \\ baris\n牛来 — é".to_string()),
        reverses_seq: None,
        event_id: Some(Uuid::from_u128(u128::from(seq))),
        occurred_at: Some(moment(1)),
        recorded_at: Some(moment(2)),
        source: Some("manual".to_string()),
        to_asset: Some("牛来".to_string()),
        to_quantity: Some(decimal("0.01996")),
    }
}

fn legacy_buy(seq: u64) -> Event {
    Event {
        seq,
        event_type: EventType::Buy,
        asset: Some("ETH".to_string()),
        quantity: Some(decimal("1")),
        price_usd: Some(decimal("1000")),
        amount_usd: decimal("1000"),
        fee_usd: decimal("1"),
        note: None,
        reverses_seq: None,
        event_id: Some(Uuid::from_u128(u128::from(seq))),
        occurred_at: Some(moment(1)),
        recorded_at: Some(moment(2)),
        source: Some("manual".to_string()),
        to_asset: None,
        to_quantity: None,
    }
}

#[test]
fn tampering_to_asset_or_to_quantity_breaks_leaf_chain_and_merkle_proof() {
    let first = legacy_buy(1);
    let second = swap_event(2);
    let third = swap_event(3);
    let events = [first, second, third.clone()];
    let leaves: Vec<Hash> = events
        .iter()
        .enumerate()
        .map(|(index, event)| {
            let payload = must(canonical_payload_for_version(event, HASH_VERSION_V2));
            let seed = u8::try_from(index + 1).unwrap_or(1);
            leaf_hash(&salt(seed), &payload)
        })
        .collect();
    let root = must(merkle_root(&leaves));
    let proof = must(merkle_proof(&leaves, 2));
    assert!(verify_proof(&leaves[2], &proof, &root));

    let expected_chain = leaves
        .iter()
        .fold(GENESIS_HASH, |previous, leaf| chain_hash(&previous, leaf));

    let mut unicode_tamper = third.clone();
    unicode_tamper.to_asset = Some("牛來".to_string());
    let mut ascii_tamper = third.clone();
    ascii_tamper.to_asset = Some("BTC".to_string());
    let mut quantity_tamper = third;
    quantity_tamper.to_quantity = Some(decimal("0.019960000000000001"));

    for tampered in [unicode_tamper, ascii_tamper, quantity_tamper] {
        let bad_payload = must(canonical_payload_for_version(&tampered, HASH_VERSION_V2));
        let bad_leaf = leaf_hash(&salt(3), &bad_payload);
        assert_ne!(bad_leaf, leaves[2]);
        assert!(!verify_proof(&bad_leaf, &proof, &root));
        let bad_chain = chain_hash(
            &chain_hash(&chain_hash(&GENESIS_HASH, &leaves[0]), &leaves[1]),
            &bad_leaf,
        );
        assert_ne!(bad_chain, expected_chain);
    }
}

#[test]
fn unsupported_and_forged_hash_versions_are_rejected() {
    let buy = legacy_buy(1);
    for bad_version in [0_u32, 3, 99, u32::MAX] {
        assert!(!is_supported_hash_version(bad_version));
        assert_eq!(
            canonical_payload_for_version(&buy, bad_version),
            Err(HashError::UnsupportedVersion {
                seq: 1,
                hash_version: bad_version,
            })
        );
    }
}

#[test]
fn downgrade_to_v1_is_rejected_for_swap_and_for_any_to_field() {
    let swap_valid = swap_event(3);
    let mut swap_without_to = swap_valid.clone();
    swap_without_to.to_asset = None;
    swap_without_to.to_quantity = None;

    let mut buy_with_to_asset = legacy_buy(4);
    buy_with_to_asset.to_asset = Some("BTC".to_string());

    let mut buy_with_to_quantity = legacy_buy(5);
    buy_with_to_quantity.to_quantity = Some(decimal("1"));

    for event in [
        swap_valid,
        swap_without_to,
        buy_with_to_asset,
        buy_with_to_quantity,
    ] {
        let seq = event.seq;
        assert_eq!(
            canonical_payload_for_version(&event, HASH_VERSION_V1),
            Err(HashError::UnsupportedEventForVersion {
                seq,
                hash_version: HASH_VERSION_V1,
            })
        );
        assert_eq!(
            canonical_payload(&event),
            Err(HashError::UnsupportedEventForVersion {
                seq,
                hash_version: HASH_VERSION_V1,
            })
        );
    }
}

#[test]
fn v2_canonical_json_has_strict_sorted_keys_compact_format_and_raw_utf8() {
    let payload = must(canonical_payload_for_version(
        &swap_event(7),
        HASH_VERSION_V2,
    ));
    let text = must(std::str::from_utf8(&payload));
    let parsed: Value = must(serde_json::from_str(text));
    let object = parsed
        .as_object()
        .unwrap_or_else(|| panic!("payload must be json object"));

    let keys: Vec<&str> = object.keys().map(String::as_str).collect();
    assert_eq!(keys, EXPECTED_V2_KEYS);
    assert_eq!(object["v"], 2);
    assert_eq!(object["to_asset"], "牛来");
    assert_eq!(object["to_quantity"], "0.019960000000000000");
    assert_eq!(object["amount_usd"], "1200.00000000");
    assert_eq!(object["fee_usd"], "2.40000000");
    assert!(object["price_usd"].is_null());
    assert!(text.contains("\"to_asset\":\"牛来\""));
    assert!(!text.contains("\\u"));
    assert_eq!(text, must(serde_json::to_string(&parsed)));
}

#[test]
fn domain_separation_between_v1_and_v2_for_identical_legacy_event() {
    let buy = legacy_buy(1);
    let payload_v1 = must(canonical_payload_for_version(&buy, HASH_VERSION_V1));
    let payload_v2 = must(canonical_payload_for_version(&buy, HASH_VERSION_V2));
    assert_ne!(payload_v1, payload_v2);

    let leaf_v1 = leaf_hash(&salt(9), &payload_v1);
    let leaf_v2 = leaf_hash(&salt(9), &payload_v2);
    assert_ne!(leaf_v1, leaf_v2);
    assert_ne!(
        chain_hash(&GENESIS_HASH, &leaf_v1),
        chain_hash(&GENESIS_HASH, &leaf_v2)
    );
}

#[test]
fn invalid_and_extreme_to_quantity_decimals_fail_cleanly_in_v2() {
    let bad_values = [
        decimal("-1"),
        decimal("-0.000000000000000001"),
        decimal("0.0000000000000000001"),
        Decimal::MAX,
    ];
    for bad in bad_values {
        let mut event = swap_event(9);
        event.to_quantity = Some(bad);
        let result = canonical_payload_for_version(&event, HASH_VERSION_V2);
        assert!(
            matches!(
                result,
                Err(HashError::InvalidDecimal {
                    seq: 9,
                    field: "to_quantity",
                    decimal_places: 18,
                    ..
                })
            ),
            "bad={bad:?} result={result:?}"
        );
    }

    let mut neg_zero_event = swap_event(10);
    let signed_zero = -Decimal::ZERO;
    assert!(signed_zero.is_sign_negative());
    neg_zero_event.to_quantity = Some(signed_zero);
    assert!(matches!(
        canonical_payload_for_version(&neg_zero_event, HASH_VERSION_V2),
        Err(HashError::InvalidDecimal {
            seq: 10,
            field: "to_quantity",
            decimal_places: 18,
            ..
        })
    ));

    let mut parsed_neg_zero_event = swap_event(11);
    parsed_neg_zero_event.to_quantity = Some(decimal("-0"));
    let parsed_neg_zero_bytes = must(canonical_payload_for_version(
        &parsed_neg_zero_event,
        HASH_VERSION_V2,
    ));
    let parsed_neg_zero_text = must(String::from_utf8(parsed_neg_zero_bytes));
    assert!(parsed_neg_zero_text.contains("\"to_quantity\":\"0.000000000000000000\""));
    assert!(!parsed_neg_zero_text.contains("\"-0"));
}

#[test]
fn mixed_v1_to_v2_chain_tamper_on_v1_breaks_v2_chain_and_cross_boundary_merkle() {
    let v1_first = legacy_buy(1);
    let v1_second = legacy_buy(2);
    let v2_third = swap_event(3);
    let v2_fourth = swap_event(4);

    let leaf_1 = leaf_hash(
        &salt(1),
        &must(canonical_payload_for_version(&v1_first, HASH_VERSION_V1)),
    );
    let leaf_2 = leaf_hash(
        &salt(2),
        &must(canonical_payload_for_version(&v1_second, HASH_VERSION_V1)),
    );
    let leaf_3 = leaf_hash(
        &salt(3),
        &must(canonical_payload_for_version(&v2_third, HASH_VERSION_V2)),
    );
    let leaf_4 = leaf_hash(
        &salt(4),
        &must(canonical_payload_for_version(&v2_fourth, HASH_VERSION_V2)),
    );
    let leaves = [leaf_1, leaf_2, leaf_3, leaf_4];
    let chain_ok = leaves
        .iter()
        .fold(GENESIS_HASH, |previous, leaf| chain_hash(&previous, leaf));
    let root = must(merkle_root(&leaves));
    let proof_v2 = must(merkle_proof(&leaves, 2));
    assert!(verify_proof(&leaf_3, &proof_v2, &root));

    let mut tampered_v1 = v1_second;
    tampered_v1.note = Some("x".to_string());
    let bad_leaf_2 = leaf_hash(
        &salt(2),
        &must(canonical_payload_for_version(&tampered_v1, HASH_VERSION_V1)),
    );
    let tampered_leaves = [leaf_1, bad_leaf_2, leaf_3, leaf_4];
    let bad_chain = tampered_leaves
        .iter()
        .fold(GENESIS_HASH, |previous, leaf| chain_hash(&previous, leaf));
    assert_ne!(bad_chain, chain_ok);

    let bad_root = must(merkle_root(&tampered_leaves));
    assert_ne!(bad_root, root);
    assert!(!verify_proof(&leaf_3, &proof_v2, &bad_root));
}
