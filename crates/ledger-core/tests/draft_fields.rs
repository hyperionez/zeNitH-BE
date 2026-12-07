use ledger_core::{replay, validate_draft_fields, Event, EventType, LedgerError};
use rust_decimal::Decimal;

fn cash(event_type: EventType) -> Event {
    Event {
        seq: 1,
        event_type,
        asset: None,
        quantity: None,
        price_usd: None,
        amount_usd: Decimal::from(10),
        fee_usd: Decimal::ZERO,
        note: Some("catatan".to_string()),
        reverses_seq: None,
        event_id: None,
        occurred_at: None,
        recorded_at: None,
        source: None,
        to_asset: None,
        to_quantity: None,
    }
}

fn position(event_type: EventType) -> Event {
    Event {
        asset: Some("ABC".to_string()),
        quantity: Some(Decimal::from(2)),
        price_usd: Some(Decimal::from(5)),
        ..cash(event_type)
    }
}

fn reversal() -> Event {
    Event {
        amount_usd: Decimal::ZERO,
        reverses_seq: Some(1),
        ..cash(EventType::Reversal)
    }
}

fn with_fee(event: &Event) -> Event {
    Event {
        fee_usd: Decimal::ONE,
        ..event.clone()
    }
}

fn is_rejected(event: &Event) -> bool {
    matches!(
        validate_draft_fields(event),
        Err(LedgerError::InvalidEvent { seq: 1, .. })
    )
}

fn assert_only_amount_is_used(event: Event) {
    assert_eq!(validate_draft_fields(&event), Ok(()));
    let extras = [
        Event {
            asset: Some("ABC".to_string()),
            ..event.clone()
        },
        Event {
            quantity: Some(Decimal::ONE),
            ..event.clone()
        },
        Event {
            price_usd: Some(Decimal::ONE),
            ..event.clone()
        },
        with_fee(&event),
    ];
    for extra in &extras {
        assert!(is_rejected(extra), "{extra:?}");
    }
}

fn assert_position_fields_accepted(event: Event, fee_allowed: bool) {
    assert_eq!(validate_draft_fields(&event), Ok(()));
    assert_eq!(is_rejected(&with_fee(&event)), !fee_allowed);
}

#[test]
fn deposit_uses_only_amount() {
    assert_only_amount_is_used(cash(EventType::Deposit));
}

#[test]
fn withdraw_uses_only_amount() {
    assert_only_amount_is_used(cash(EventType::Withdraw));
}

#[test]
fn loss_uses_only_amount() {
    assert_only_amount_is_used(cash(EventType::Loss));
}

#[test]
fn profit_uses_only_amount() {
    assert_only_amount_is_used(cash(EventType::Profit));
}

#[test]
fn reversal_has_no_position_fields_and_no_fee() {
    assert_only_amount_is_used(reversal());
}

#[test]
fn reversal_draft_requires_zero_amount() {
    assert_eq!(validate_draft_fields(&reversal()), Ok(()));
    assert!(is_rejected(&Event {
        amount_usd: Decimal::from(10),
        ..reversal()
    }));
}

#[test]
fn buy_uses_position_fields_and_fee() {
    assert_position_fields_accepted(position(EventType::Buy), true);
}

#[test]
fn sell_uses_position_fields_and_fee() {
    assert_position_fields_accepted(position(EventType::Sell), true);
}

#[test]
fn fiat_buy_uses_position_fields_and_fee() {
    assert_position_fields_accepted(position(EventType::FiatBuy), true);
}

#[test]
fn fiat_sell_uses_position_fields_and_fee() {
    assert_position_fields_accepted(position(EventType::FiatSell), true);
}

#[test]
fn airdrop_uses_position_fields_without_fee() {
    assert_position_fields_accepted(position(EventType::Airdrop), false);
}

#[test]
fn coin_loss_uses_position_fields_without_fee() {
    assert_position_fields_accepted(position(EventType::CoinLoss), false);
}

#[test]
fn stored_history_with_unused_fields_still_replays() {
    let deposit = Event {
        asset: Some("USDT".to_string()),
        quantity: Some(Decimal::from(100)),
        price_usd: Some(Decimal::ONE),
        fee_usd: Decimal::ONE,
        ..cash(EventType::Deposit)
    };
    let reversal = Event {
        seq: 3,
        asset: Some("USDT".to_string()),
        fee_usd: Decimal::ONE,
        amount_usd: Decimal::from(7),
        reverses_seq: Some(2),
        ..reversal()
    };
    let profit = Event {
        seq: 2,
        event_type: EventType::Profit,
        ..deposit.clone()
    };
    let history = [deposit, profit, reversal];
    assert!(history.iter().all(is_rejected_ignoring_seq));

    let state = replay(&history).unwrap();

    assert_eq!(state.cash, Decimal::from(10));
    assert!(state.positions.is_empty());
}

fn is_rejected_ignoring_seq(event: &Event) -> bool {
    is_rejected(&Event {
        seq: 1,
        ..event.clone()
    })
}
