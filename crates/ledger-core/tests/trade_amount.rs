use std::str::FromStr;

use ledger_core::{replay, trade_amount, Event, EventType, LedgerError};
use rust_decimal::Decimal;

#[cfg(test)]
fn decimal(text: &str) -> Decimal {
    Decimal::from_str(text).unwrap()
}

fn deposit() -> Event {
    Event {
        seq: 1,
        event_type: EventType::Deposit,
        asset: None,
        quantity: None,
        price_usd: None,
        amount_usd: decimal("1000"),
        fee_usd: Decimal::ZERO,
        note: None,
        reverses_seq: None,
        event_id: None,
        occurred_at: None,
        recorded_at: None,
        source: None,
        to_asset: None,
        to_quantity: None,
    }
}

fn buy(quantity: &str, price: &str, amount: Decimal) -> Event {
    Event {
        seq: 2,
        event_type: EventType::Buy,
        asset: Some("ABC".to_string()),
        quantity: Some(decimal(quantity)),
        price_usd: Some(decimal(price)),
        amount_usd: amount,
        ..deposit()
    }
}

#[test]
fn rounds_the_product_half_to_even_at_eight_decimals() {
    for (quantity, price, amount) in [
        ("2.500000000000000001", "48.9", "122.25"),
        ("0.004321", "51234.7", "221.3851387"),
        ("0.00000003", "0.5", "0.00000002"),
        ("0.00000001", "0.5", "0"),
        ("0.000000003", "5", "0.00000002"),
    ] {
        assert_eq!(
            trade_amount(decimal(quantity), decimal(price)),
            Some(decimal(amount)),
            "{quantity} x {price}",
        );
    }
}

#[test]
fn reports_an_overflowing_product_as_none() {
    assert_eq!(trade_amount(Decimal::MAX, Decimal::MAX), None);
}

#[test]
fn a_trade_is_accepted_exactly_when_its_amount_is_the_trade_amount() {
    let amount = trade_amount(decimal("0.004321"), decimal("51234.7")).unwrap();
    assert!(replay(&[deposit(), buy("0.004321", "51234.7", amount)]).is_ok());

    let off_by_one_unit = amount + decimal("0.00000001");
    assert!(matches!(
        replay(&[deposit(), buy("0.004321", "51234.7", off_by_one_unit)]),
        Err(LedgerError::InvalidEvent { seq: 2, .. })
    ));
}
