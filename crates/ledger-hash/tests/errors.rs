use chrono::{TimeZone, Utc};
use ledger_core::{Event, EventType};
use ledger_hash::{canonical_payload, merkle_proof, merkle_root, HashError};
use rust_decimal::Decimal;
use uuid::Uuid;

fn hashable_deposit() -> Event {
    let at = Utc
        .with_ymd_and_hms(2025, 1, 1, 0, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("waktu dasar tidak sah"));
    Event {
        seq: 7,
        event_type: EventType::Deposit,
        asset: None,
        quantity: None,
        price_usd: None,
        amount_usd: Decimal::from(10),
        fee_usd: Decimal::ZERO,
        note: None,
        reverses_seq: None,
        event_id: Some(Uuid::from_u128(1)),
        occurred_at: Some(at),
        recorded_at: Some(at),
        source: Some("manual".to_string()),
        to_asset: None,
        to_quantity: None,
    }
}

#[test]
fn hashable_deposit_has_a_payload() {
    assert!(canonical_payload(&hashable_deposit()).is_ok());
}

#[test]
fn every_required_field_is_reported_when_missing() {
    let cases = [
        (
            Event {
                event_id: None,
                ..hashable_deposit()
            },
            "event_id",
        ),
        (
            Event {
                occurred_at: None,
                ..hashable_deposit()
            },
            "occurred_at",
        ),
        (
            Event {
                recorded_at: None,
                ..hashable_deposit()
            },
            "recorded_at",
        ),
        (
            Event {
                source: None,
                ..hashable_deposit()
            },
            "source",
        ),
        (
            Event {
                source: Some(String::new()),
                ..hashable_deposit()
            },
            "source",
        ),
    ];

    for (event, expected_field) in cases {
        assert_eq!(
            canonical_payload(&event),
            Err(HashError::MissingField {
                seq: 7,
                field: expected_field
            })
        );
    }
}

#[test]
fn decimals_outside_the_fixed_scale_are_invalid() {
    let negative_fee = Event {
        fee_usd: Decimal::from(-1),
        ..hashable_deposit()
    };
    let too_precise_quantity = Event {
        quantity: Some(Decimal::new(1, 19)),
        ..hashable_deposit()
    };
    let too_precise_price = Event {
        price_usd: Some(Decimal::new(1, 9)),
        ..hashable_deposit()
    };
    let amount_too_large_to_rescale = Event {
        amount_usd: Decimal::MAX,
        ..hashable_deposit()
    };

    for (event, expected_field, decimal_places) in [
        (negative_fee, "fee_usd", 8),
        (too_precise_quantity, "quantity", 18),
        (too_precise_price, "price_usd", 8),
        (amount_too_large_to_rescale, "amount_usd", 8),
    ] {
        let result = canonical_payload(&event);
        assert!(
            matches!(
                &result,
                Err(HashError::InvalidDecimal { seq: 7, field, decimal_places: places, .. })
                    if *field == expected_field && *places == decimal_places
            ),
            "{result:?}"
        );
    }
}

#[test]
fn empty_batch_has_no_root_and_no_proof() {
    assert_eq!(merkle_root(&[]), Err(HashError::EmptyBatch));
    assert_eq!(
        merkle_proof(&[], 0),
        Err(HashError::IndexOutOfRange {
            index: 0,
            batch_size: 0
        })
    );
}

#[test]
fn proof_index_past_the_batch_is_out_of_range() {
    let leaves = [[1u8; 32], [2u8; 32], [3u8; 32]];

    assert_eq!(
        merkle_proof(&leaves, 3),
        Err(HashError::IndexOutOfRange {
            index: 3,
            batch_size: 3
        })
    );
}
