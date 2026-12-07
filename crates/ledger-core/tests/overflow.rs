use ledger_core::{replay, Event, EventType, LedgerError};
use rust_decimal::Decimal;

fn deposit(seq: u64, amount_usd: Decimal) -> Event {
    Event {
        seq,
        event_type: EventType::Deposit,
        asset: None,
        quantity: None,
        price_usd: None,
        amount_usd,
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

fn buy(seq: u64, quantity: &str, price_usd: &str, amount_usd: &str, fee_usd: Decimal) -> Event {
    Event {
        event_type: EventType::Buy,
        asset: Some("ABC".to_string()),
        quantity: Some(decimal(quantity)),
        price_usd: Some(decimal(price_usd)),
        fee_usd,
        ..deposit(seq, decimal(amount_usd))
    }
}

fn decimal(text: &str) -> Decimal {
    text.parse()
        .unwrap_or_else(|error| panic!("desimal {text} tidak valid: {error}"))
}

#[test]
fn two_maximal_deposits_overflow_without_panicking() {
    let events = [deposit(1, Decimal::MAX), deposit(2, Decimal::MAX)];

    assert_eq!(replay(&events), Err(LedgerError::AmountOverflow { seq: 2 }));
}

#[test]
fn buy_amount_plus_fee_overflow_is_an_error() {
    let events = [
        deposit(1, Decimal::MAX),
        buy(2, "1", "1", "1", Decimal::MAX),
    ];

    assert_eq!(replay(&events), Err(LedgerError::AmountOverflow { seq: 2 }));
}

#[test]
fn position_quantity_overflow_is_an_error() {
    let huge_quantity = "50000000000000000000000000000";
    let events = [
        deposit(1, decimal("1000000000000000000000")),
        buy(
            2,
            huge_quantity,
            "0.00000001",
            "500000000000000000000",
            Decimal::ZERO,
        ),
        buy(
            3,
            huge_quantity,
            "0.00000001",
            "500000000000000000000",
            Decimal::ZERO,
        ),
    ];

    assert_eq!(replay(&events), Err(LedgerError::AmountOverflow { seq: 3 }));
}
