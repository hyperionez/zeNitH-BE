use ledger_core::{replay, Event, EventType, LedgerError};
use rust_decimal::Decimal;

fn cash(seq: u64, event_type: EventType, amount_usd: i64) -> Event {
    Event {
        seq,
        event_type,
        asset: None,
        quantity: None,
        price_usd: None,
        amount_usd: Decimal::from(amount_usd),
        fee_usd: Decimal::ZERO,
        note: None,
        reverses_seq: None,
        event_id: None,
        occurred_at: None,
        recorded_at: None,
        source: None,
    }
}

fn trade(seq: u64, event_type: EventType, quantity: i64, price_usd: i64) -> Event {
    Event {
        asset: Some("ABC".to_string()),
        quantity: Some(Decimal::from(quantity)),
        price_usd: Some(Decimal::from(price_usd)),
        ..cash(seq, event_type, quantity * price_usd)
    }
}

fn reversal(seq: u64, reverses_seq: u64) -> Event {
    Event {
        note: Some("salah input".to_string()),
        reverses_seq: Some(reverses_seq),
        ..cash(seq, EventType::Reversal, 0)
    }
}

#[test]
fn sequence_must_start_at_one_without_gaps() {
    let events = [
        cash(1, EventType::Deposit, 10),
        cash(3, EventType::Deposit, 10),
    ];

    assert_eq!(
        replay(&events),
        Err(LedgerError::SequenceGap {
            expected_seq: 2,
            seq: 3
        })
    );
}

#[test]
fn withdrawing_more_than_cash_is_negative_cash() {
    let events = [
        cash(1, EventType::Deposit, 10),
        cash(2, EventType::Withdraw, 11),
    ];

    assert_eq!(
        replay(&events),
        Err(LedgerError::NegativeCash {
            seq: 2,
            cash: Decimal::from(-1)
        })
    );
}

#[test]
fn selling_more_than_held_is_insufficient_quantity() {
    let events = [
        cash(1, EventType::Deposit, 100),
        trade(2, EventType::Buy, 2, 10),
        trade(3, EventType::Sell, 3, 10),
    ];

    assert_eq!(
        replay(&events),
        Err(LedgerError::InsufficientQuantity {
            seq: 3,
            event_type: EventType::Sell,
            asset: "ABC".to_string(),
            quantity: Decimal::from(3),
            held_quantity: Decimal::from(2),
        })
    );
}

#[test]
fn selling_an_asset_never_held_reports_zero_held() {
    let events = [trade(1, EventType::FiatSell, 1, 10)];

    assert!(matches!(
        replay(&events),
        Err(LedgerError::InsufficientQuantity { seq: 1, held_quantity, .. }) if held_quantity.is_zero()
    ));
}

#[test]
fn reversal_of_a_later_or_missing_seq_is_target_not_found() {
    let events = [cash(1, EventType::Deposit, 10), reversal(2, 2)];

    assert_eq!(
        replay(&events),
        Err(LedgerError::TargetNotFound {
            seq: 2,
            reverses_seq: 2
        })
    );
}

#[test]
fn reversal_of_a_reversal_is_rejected() {
    let events = [
        cash(1, EventType::Deposit, 10),
        reversal(2, 1),
        reversal(3, 2),
    ];

    assert_eq!(
        replay(&events),
        Err(LedgerError::CannotReverseReversal { seq: 3 })
    );
}

#[test]
fn second_reversal_of_the_same_seq_is_rejected() {
    let events = [
        cash(1, EventType::Deposit, 10),
        reversal(2, 1),
        reversal(3, 1),
    ];

    assert_eq!(
        replay(&events),
        Err(LedgerError::AlreadyReversed {
            seq: 3,
            reverses_seq: 1
        })
    );
}

#[test]
fn malformed_events_are_invalid() {
    let zero_deposit = cash(1, EventType::Deposit, 0);
    let profit_without_note = cash(1, EventType::Profit, 5);
    let deposit_with_reverses_seq = Event {
        reverses_seq: Some(1),
        ..cash(1, EventType::Deposit, 5)
    };
    let buy_without_asset = Event {
        asset: None,
        ..trade(1, EventType::Buy, 1, 1)
    };
    let buy_with_wrong_amount = Event {
        amount_usd: Decimal::from(3),
        ..trade(1, EventType::Buy, 1, 1)
    };
    let buy_with_negative_fee = Event {
        fee_usd: Decimal::from(-1),
        ..trade(1, EventType::Buy, 1, 1)
    };
    let airdrop_with_fee = Event {
        note: Some("hadiah".to_string()),
        fee_usd: Decimal::ONE,
        ..trade(1, EventType::Airdrop, 1, 1)
    };
    let too_precise_quantity = Event {
        quantity: Some(Decimal::new(1, 19)),
        ..trade(1, EventType::Buy, 1, 1)
    };
    let fiat_sell_fee_above_amount = Event {
        fee_usd: Decimal::from(2),
        ..trade(1, EventType::FiatSell, 1, 1)
    };

    for event in [
        zero_deposit,
        profit_without_note,
        deposit_with_reverses_seq,
        buy_without_asset,
        buy_with_wrong_amount,
        buy_with_negative_fee,
        airdrop_with_fee,
        too_precise_quantity,
        fiat_sell_fee_above_amount,
    ] {
        let result = replay(std::slice::from_ref(&event));
        assert!(
            matches!(result, Err(LedgerError::InvalidEvent { seq: 1, .. })),
            "{event:?} -> {result:?}"
        );
    }
}
