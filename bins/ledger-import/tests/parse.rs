mod common;

use std::str::FromStr;

use chrono::{TimeZone, Utc};
use common::sample_events;
use ledger_core::EventType;
use ledger_import::{parse_events, ImportError};
use rust_decimal::Decimal;
use serde_json::{json, Value};

fn parse_value(events: &Value) -> Result<Vec<ledger_import::ImportRecord>, ImportError> {
    parse_events(&events.to_string())
}

fn assert_rejected_at(events: &Value, expected_index: usize, expected_text: &str) {
    match parse_value(events) {
        Err(ImportError::InvalidElement { index, reason }) => {
            assert_eq!(index, expected_index, "{reason}");
            assert!(reason.contains(expected_text), "{reason}");
        }
        other => panic!("expected InvalidElement at {expected_index}, got {other:?}"),
    }
}

#[test]
fn parses_every_event_type_exactly() {
    let records = parse_value(&sample_events()).unwrap();

    assert_eq!(records.len(), 12);
    for event_type in [
        EventType::Buy,
        EventType::Sell,
        EventType::Deposit,
        EventType::Withdraw,
        EventType::Loss,
        EventType::Profit,
        EventType::Reversal,
        EventType::FiatBuy,
        EventType::FiatSell,
        EventType::Airdrop,
        EventType::CoinLoss,
    ] {
        assert!(
            records.iter().any(|record| record.event_type == event_type),
            "{event_type:?}"
        );
    }

    let fiat_buy = &records[1];
    assert_eq!(fiat_buy.event_type, EventType::FiatBuy);
    assert_eq!(fiat_buy.asset.as_deref(), Some("BTC"));
    assert_eq!(fiat_buy.quantity.unwrap().to_string(), "0.01");
    assert_eq!(
        fiat_buy.price_usd,
        Some(Decimal::from_str("60000").unwrap())
    );
    assert_eq!(fiat_buy.amount_usd.to_string(), "600.00");
    assert_eq!(fiat_buy.fee_usd.to_string(), "0.60");
    assert_eq!(fiat_buy.note, None);
    assert_eq!(fiat_buy.reverses_index, None);
    assert_eq!(
        fiat_buy.occurred_at,
        Utc.with_ymd_and_hms(2025, 8, 2, 10, 0, 0).unwrap()
    );
    assert_eq!(fiat_buy.source, "legacy");

    let reversal = &records[11];
    assert_eq!(reversal.reverses_index, Some(10));
    assert_eq!(reversal.note.as_deref(), Some("salah input"));
    assert_eq!(
        reversal.occurred_at.timestamp_subsec_micros(),
        123_456,
        "subsecond precision kept"
    );
}

#[test]
fn empty_array_parses_to_no_records() {
    assert!(parse_events("[]").unwrap().is_empty());
}

#[test]
fn non_array_file_is_rejected() {
    assert!(matches!(
        parse_events("{\"event_type\": \"DEPOSIT\"}"),
        Err(ImportError::NotAnArray(_))
    ));
    assert!(matches!(
        parse_events("not json"),
        Err(ImportError::NotAnArray(_))
    ));
}

#[test]
fn unknown_field_is_rejected_with_index() {
    let mut events = sample_events();
    events[3]["exchange"] = json!("somewhere");
    assert_rejected_at(&events, 3, "exchange");
}

#[test]
fn unknown_event_type_is_rejected_with_index() {
    let mut events = sample_events();
    events[2]["event_type"] = json!("BURN");
    assert_rejected_at(&events, 2, "BURN");
}

#[test]
fn malformed_decimal_is_rejected_with_index() {
    let mut events = sample_events();
    events[4]["quantity"] = json!("1O.5");
    assert_rejected_at(&events, 4, "");

    let mut events = sample_events();
    events[2]["fee_usd"] = json!("0,40");
    assert_rejected_at(&events, 2, "0,40");
}

#[test]
fn numeric_decimal_is_rejected_with_index() {
    let mut events = sample_events();
    events[1]["amount_usd"] = json!(600.0);
    assert_rejected_at(&events, 1, "");
}

#[test]
fn malformed_timestamp_is_rejected_with_index() {
    let mut events = sample_events();
    events[6]["occurred_at"] = json!("2025-08-07 10:00");
    assert_rejected_at(&events, 6, "");
}

#[test]
fn missing_field_is_rejected_with_index() {
    let mut events = sample_events();
    events[5].as_object_mut().unwrap().remove("source");
    assert_rejected_at(&events, 5, "source");
}

#[test]
fn reverses_index_pointing_to_itself_is_rejected() {
    let mut events = sample_events();
    events[11]["reverses_index"] = json!(11);
    assert_rejected_at(&events, 11, "reverses_index");
}

#[test]
fn reverses_index_pointing_forward_is_rejected() {
    let mut events = sample_events();
    events[11]["reverses_index"] = json!(40);
    assert_rejected_at(&events, 11, "reverses_index");

    let mut events = sample_events();
    events[3]["reverses_index"] = json!(7);
    assert_rejected_at(&events, 3, "reverses_index");
}
