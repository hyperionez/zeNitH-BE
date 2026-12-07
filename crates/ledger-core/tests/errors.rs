use ledger_core::{replay, validate_swap_event, Event, EventType, LedgerError};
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
        to_asset: None,
        to_quantity: None,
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

fn decimal(text: &str) -> Decimal {
    text.parse()
        .unwrap_or_else(|error| panic!("desimal {text} tidak valid: {error}"))
}

fn swap_event(
    seq: u64,
    asset: &str,
    quantity: &str,
    to_asset: &str,
    to_quantity: &str,
    amount_usd: &str,
    fee_usd: &str,
) -> Event {
    Event {
        asset: Some(asset.to_string()),
        quantity: Some(decimal(quantity)),
        fee_usd: decimal(fee_usd),
        to_asset: Some(to_asset.to_string()),
        to_quantity: Some(decimal(to_quantity)),
        ..Event {
            amount_usd: decimal(amount_usd),
            ..cash(seq, EventType::Swap, 0)
        }
    }
}

#[test]
fn swap_option_one_accounting_and_reversals_match_spec() {
    let opening = [
        cash(1, EventType::Deposit, 1000),
        Event {
            asset: Some("ETH".to_string()),
            quantity: Some(Decimal::ONE),
            price_usd: Some(Decimal::from(1000)),
            ..cash(2, EventType::Buy, 1000)
        },
    ];

    let with_fee = replay(&[
        opening[0].clone(),
        opening[1].clone(),
        swap_event(3, "ETH", "1", "BTC", "0.01996", "1200", "2.4"),
    ])
    .unwrap();
    assert_eq!(with_fee.cash, Decimal::ZERO);
    assert_eq!(with_fee.capital, Decimal::from(1000));
    assert_eq!(with_fee.realized_pnl, decimal("197.6"));
    assert!(!with_fee.positions.contains_key("ETH"));
    assert_eq!(with_fee.positions["BTC"].quantity, decimal("0.01996"));
    assert_eq!(with_fee.positions["BTC"].cost, decimal("1197.6"));

    let zero_fee = replay(&[
        opening[0].clone(),
        opening[1].clone(),
        swap_event(3, "ETH", "1", "BTC", "0.01996", "1200", "0"),
    ])
    .unwrap();
    assert_eq!(zero_fee.realized_pnl, Decimal::from(200));
    assert_eq!(zero_fee.positions["BTC"].cost, Decimal::from(1200));

    let partial_and_merge = replay(&[
        cash(1, EventType::Deposit, 1000),
        Event {
            asset: Some("ETH".to_string()),
            quantity: Some(decimal("0.3")),
            price_usd: Some(Decimal::from(1000)),
            ..cash(2, EventType::Buy, 300)
        },
        Event {
            asset: Some("BTC".to_string()),
            quantity: Some(decimal("0.004")),
            price_usd: Some(Decimal::from(60000)),
            fee_usd: decimal("0.12"),
            ..cash(3, EventType::Buy, 240)
        },
        swap_event(4, "ETH", "0.1", "BTC", "0.0018", "108.33", "0.1"),
    ])
    .unwrap();
    assert_eq!(partial_and_merge.positions["ETH"].quantity, decimal("0.2"));
    assert_eq!(partial_and_merge.positions["ETH"].cost, Decimal::from(200));
    assert_eq!(
        partial_and_merge.positions["BTC"].quantity,
        decimal("0.0058")
    );
    assert_eq!(partial_and_merge.positions["BTC"].cost, decimal("348.23"));
    assert_eq!(partial_and_merge.realized_pnl, decimal("8.11"));

    let chained = replay(&[
        opening[0].clone(),
        opening[1].clone(),
        swap_event(3, "ETH", "1", "SOL", "10", "1100", "1"),
        swap_event(4, "SOL", "4", "BTC", "0.01", "500", "0.5"),
    ])
    .unwrap();
    let total_cost: Decimal = chained.positions.values().map(|pos| pos.cost).sum();
    assert_eq!(
        chained.cash + total_cost,
        chained.capital + chained.realized_pnl
    );

    let reversed = replay(&[
        opening[0].clone(),
        opening[1].clone(),
        swap_event(3, "ETH", "1", "BTC", "0.01996", "1200", "2.4"),
        reversal(4, 3),
    ])
    .unwrap();
    assert_eq!(reversed, replay(&opening).unwrap());

    let impossible_reversal = replay(&[
        opening[0].clone(),
        opening[1].clone(),
        swap_event(3, "ETH", "1", "BTC", "0.01996", "1200", "2.4"),
        Event {
            asset: Some("BTC".to_string()),
            quantity: Some(decimal("0.01996")),
            price_usd: Some(Decimal::from(65000)),
            ..Event {
                amount_usd: decimal("1297.4"),
                ..cash(4, EventType::Sell, 0)
            }
        },
        reversal(5, 3),
    ]);
    assert_eq!(
        impossible_reversal,
        Err(LedgerError::InsufficientQuantity {
            seq: 4,
            event_type: EventType::Sell,
            asset: "BTC".to_string(),
            quantity: decimal("0.01996"),
            held_quantity: Decimal::ZERO,
        })
    );
}

#[test]
fn swap_errors_report_typed_variants_and_insufficient_quantity() {
    let opening = [
        cash(1, EventType::Deposit, 1000),
        Event {
            asset: Some("ETH".to_string()),
            quantity: Some(Decimal::ONE),
            price_usd: Some(Decimal::from(1000)),
            ..cash(2, EventType::Buy, 1000)
        },
    ];

    assert_eq!(
        replay(&[
            opening[0].clone(),
            opening[1].clone(),
            swap_event(3, "ETH", "2", "BTC", "0.02", "2000", "0"),
        ]),
        Err(LedgerError::InsufficientQuantity {
            seq: 3,
            event_type: EventType::Swap,
            asset: "ETH".to_string(),
            quantity: Decimal::from(2),
            held_quantity: Decimal::ONE,
        })
    );
    assert_eq!(
        replay(&[
            opening[0].clone(),
            opening[1].clone(),
            swap_event(3, "USDT", "1", "BTC", "0.01", "100", "0"),
        ]),
        Err(LedgerError::SwapCashAsset { seq: 3 })
    );
    assert_eq!(
        replay(&[
            opening[0].clone(),
            opening[1].clone(),
            swap_event(3, "ETH", "1", "usdt", "1000", "1000", "0"),
        ]),
        Err(LedgerError::SwapCashAsset { seq: 3 })
    );
    assert_eq!(
        replay(&[
            opening[0].clone(),
            opening[1].clone(),
            swap_event(3, "ETH", "1", "eth", "1", "1000", "0"),
        ]),
        Err(LedgerError::SwapSameAsset { seq: 3 })
    );
    assert_eq!(
        replay(&[
            opening[0].clone(),
            opening[1].clone(),
            Event {
                price_usd: Some(Decimal::from(1200)),
                ..swap_event(3, "ETH", "1", "BTC", "0.01996", "1200", "0")
            },
        ]),
        Err(LedgerError::SwapPriceNotAllowed { seq: 3 })
    );
    assert_eq!(
        replay(&[
            opening[0].clone(),
            opening[1].clone(),
            swap_event(3, "ETH", "1", "BTC", "0.01996", "1200", "1200"),
        ]),
        Err(LedgerError::SwapFeeNotBelowAmount { seq: 3 })
    );
}

#[test]
fn validate_swap_event_enforces_rule_order_positive_amount_and_non_negative_zero_fee() {
    let cash_and_same = Event {
        price_usd: Some(Decimal::ONE),
        ..swap_event(4, "USDT", "1", "usdt", "1", "0", "0")
    };
    assert_eq!(
        validate_swap_event(&cash_and_same),
        Err(LedgerError::SwapCashAsset { seq: 4 })
    );

    let same_and_price = Event {
        price_usd: Some(Decimal::ONE),
        ..swap_event(4, "ETH", "1", "eth", "1", "0", "0")
    };
    assert_eq!(
        validate_swap_event(&same_and_price),
        Err(LedgerError::SwapSameAsset { seq: 4 })
    );

    let price_and_zero_amount = Event {
        price_usd: Some(Decimal::ONE),
        ..swap_event(4, "ETH", "1", "BTC", "0.02", "0", "0")
    };
    assert_eq!(
        validate_swap_event(&price_and_zero_amount),
        Err(LedgerError::SwapPriceNotAllowed { seq: 4 })
    );

    let zero_amount_and_zero_fee = swap_event(3, "ETH", "1", "BTC", "0.02", "0", "0");
    assert!(matches!(
        validate_swap_event(&zero_amount_and_zero_fee),
        Err(LedgerError::InvalidEvent { seq: 3, .. })
    ));

    let zero_amount_with_fee = swap_event(3, "ETH", "1", "BTC", "0.02", "0", "5");
    assert!(matches!(
        validate_swap_event(&zero_amount_with_fee),
        Err(LedgerError::InvalidEvent { seq: 3, .. })
    ));

    let negative_zero = -Decimal::ZERO;
    assert!(negative_zero.is_sign_negative());

    let negative_zero_amount = Event {
        amount_usd: negative_zero,
        ..swap_event(3, "ETH", "1", "BTC", "0.02", "100", "0")
    };
    assert!(matches!(
        validate_swap_event(&negative_zero_amount),
        Err(LedgerError::InvalidEvent { seq: 3, .. })
    ));

    let negative_zero_fee = Event {
        fee_usd: negative_zero,
        ..swap_event(3, "ETH", "1", "BTC", "0.02", "100", "0")
    };
    assert!(matches!(
        validate_swap_event(&negative_zero_fee),
        Err(LedgerError::InvalidEvent { seq: 3, .. })
    ));

    let negative_fee = swap_event(3, "ETH", "1", "BTC", "0.02", "100", "-1");
    assert!(matches!(
        validate_swap_event(&negative_fee),
        Err(LedgerError::InvalidEvent { seq: 3, .. })
    ));

    let too_precise_fee = swap_event(3, "ETH", "1", "BTC", "0.02", "100", "0.000000001");
    assert!(matches!(
        validate_swap_event(&too_precise_fee),
        Err(LedgerError::InvalidEvent { seq: 3, .. })
    ));

    let spaced_symbol = swap_event(3, "ETH ", "1", "BTC", "0.02", "100", "0");
    assert!(matches!(
        validate_swap_event(&spaced_symbol),
        Err(LedgerError::InvalidEvent { seq: 3, .. })
    ));

    let control_symbol = swap_event(3, "ETH", "1", "BTC\u{0007}", "0.02", "100", "0");
    assert!(matches!(
        validate_swap_event(&control_symbol),
        Err(LedgerError::InvalidEvent { seq: 3, .. })
    ));

    let fee_at_amount = swap_event(3, "ETH", "1", "BTC", "0.02", "100", "100");
    assert_eq!(
        validate_swap_event(&fee_at_amount),
        Err(LedgerError::SwapFeeNotBelowAmount { seq: 3 })
    );

    let opening = [
        cash(1, EventType::Deposit, 1000),
        Event {
            asset: Some("ETH".to_string()),
            quantity: Some(Decimal::ONE),
            price_usd: Some(Decimal::from(1000)),
            ..cash(2, EventType::Buy, 1000)
        },
    ];
    assert!(matches!(
        replay(&[
            opening[0].clone(),
            opening[1].clone(),
            zero_amount_and_zero_fee,
        ]),
        Err(LedgerError::InvalidEvent { seq: 3, .. })
    ));
    assert!(matches!(
        replay(&[opening[0].clone(), opening[1].clone(), negative_zero_fee]),
        Err(LedgerError::InvalidEvent { seq: 3, .. })
    ));
}
