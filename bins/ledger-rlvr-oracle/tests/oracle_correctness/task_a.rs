use ledger_core::{replay, EventType, USD_DECIMAL_PLACES};
use ledger_rlvr_oracle::{ORACLE_NAME, PROTOCOL_VERSION};
use rust_decimal::{Decimal, RoundingStrategy};
use serde_json::json;

use crate::support::{
    deposit_event, loss_event, oracle, profit_event, reversal_event, send, swap_event, trade_event,
};

fn format_usd_half_even(value: Decimal) -> String {
    let mut rounded =
        value.round_dp_with_strategy(USD_DECIMAL_PLACES, RoundingStrategy::MidpointNearestEven);
    rounded.rescale(USD_DECIMAL_PLACES);
    if rounded.is_zero() {
        rounded.set_sign_positive(true);
    }
    rounded.to_string()
}

#[test]
fn ping_returns_expected_protocol_and_rejects_extra_fields() {
    let instance = oracle();
    let ok = send(&instance, &json!({"id": "ping-1", "op": "ping"}));
    assert_eq!(ok["id"], "ping-1");
    assert_eq!(ok["ok"], true);
    assert_eq!(ok["protocol_version"], PROTOCOL_VERSION);
    assert_eq!(ok["oracle"], ORACLE_NAME);

    let extra = send(
        &instance,
        &json!({"id": "ping-2", "op": "ping", "unexpected": 1}),
    );
    assert_eq!(extra["id"], "ping-2");
    assert_eq!(extra["ok"], false);
    assert_eq!(extra["error_code"], "invalid_input");
}

#[test]
fn task_a_matches_ledger_core_replay_across_all_event_types() {
    let instance = oracle();
    let events = vec![
        deposit_event(1, "5000.00000000", 10),
        trade_event(
            2,
            EventType::Buy,
            "COIN_A",
            "10",
            "100.00000000",
            "2.50000000",
            20,
        ),
        trade_event(
            3,
            EventType::Buy,
            "COIN_A",
            "5",
            "130.00000000",
            "1.50000000",
            30,
        ),
        trade_event(
            4,
            EventType::Sell,
            "COIN_A",
            "3",
            "150.00000000",
            "1.00000000",
            40,
        ),
        swap_event(
            5,
            ("COIN_A", "2"),
            ("COIN_B", "8"),
            "260.00000000",
            "4.00000000",
            50,
        ),
        loss_event(6, "45.50000000", 60),
        profit_event(7, "120.25000000", 70),
        loss_event(8, "99.00000000", 80),
        reversal_event(9, 8, 90),
    ];

    let state = replay(&events).unwrap_or_else(|error| panic!("replay failed: {error}"));
    for asset in ["COIN_A", "COIN_B"] {
        let expected_avg = match state.positions.get(asset) {
            Some(position) if position.quantity > Decimal::ZERO => {
                format_usd_half_even(position.cost / position.quantity)
            }
            _ => "0.00000000".to_string(),
        };
        let expected_pnl = format_usd_half_even(state.realized_pnl);
        let expected_cash = format_usd_half_even(state.cash);

        let solved = send(
            &instance,
            &json!({
                "id": format!("solve-{asset}"),
                "op": "solve_task_a",
                "target_asset": asset,
                "events": &events,
            }),
        );
        assert_eq!(solved["ok"], true);
        assert_eq!(solved["answer"]["avg_entry"], expected_avg);
        assert_eq!(solved["answer"]["realized_pnl"], expected_pnl);
        assert_eq!(solved["answer"]["usdt_balance"], expected_cash);

        let verified = send(
            &instance,
            &json!({
                "id": format!("verify-{asset}"),
                "op": "verify_task_a",
                "target_asset": asset,
                "events": &events,
                "candidate": solved["answer"],
            }),
        );
        assert_eq!(verified["ok"], true);
        assert_eq!(verified["verified"], true);
        assert_eq!(verified["reward"], 1.0);
        assert_eq!(verified["reason"], "exact_match");
    }
}

#[test]
fn task_a_avg_entry_uses_midpoint_nearest_even_rounding() {
    let instance = oracle();
    let cases = [
        ("100.00000000", "100.00000001", "100.00000000"),
        ("100.00000001", "100.00000002", "100.00000002"),
        ("100.00000002", "100.00000003", "100.00000002"),
        ("100.00000003", "100.00000004", "100.00000004"),
    ];

    for (index, (price_one, price_two, expected_avg)) in cases.into_iter().enumerate() {
        let events = vec![
            deposit_event(1, "1000.00000000", 10),
            trade_event(2, EventType::Buy, "COIN_A", "1", price_one, "0", 20),
            trade_event(3, EventType::Buy, "COIN_A", "1", price_two, "0", 30),
        ];
        let response = send(
            &instance,
            &json!({
                "id": format!("round-{index}"),
                "op": "solve_task_a",
                "target_asset": "COIN_A",
                "events": events,
            }),
        );
        assert_eq!(response["ok"], true);
        assert_eq!(response["answer"]["avg_entry"], expected_avg);
    }
}

#[test]
fn task_a_handles_closed_position_negative_pnl_and_unsigned_zero() {
    let instance = oracle();
    let closed_negative = vec![
        deposit_event(1, "500.00000000", 10),
        trade_event(
            2,
            EventType::Buy,
            "COIN_A",
            "4",
            "100.00000000",
            "1.00000000",
            20,
        ),
        trade_event(
            3,
            EventType::Sell,
            "COIN_A",
            "4",
            "80.00000000",
            "1.00000000",
            30,
        ),
        loss_event(4, "5.25000000", 40),
    ];
    let solved = send(
        &instance,
        &json!({
            "id": "closed-1",
            "op": "solve_task_a",
            "target_asset": "COIN_A",
            "events": closed_negative,
        }),
    );
    assert_eq!(solved["ok"], true);
    assert_eq!(solved["answer"]["avg_entry"], "0.00000000");
    assert_eq!(solved["answer"]["realized_pnl"], "-87.25000000");
    assert_eq!(solved["answer"]["usdt_balance"], "412.75000000");

    let zero_out = vec![
        deposit_event(1, "100.00000000", 10),
        loss_event(2, "10.00000000", 20),
        profit_event(3, "10.00000000", 30),
        trade_event(4, EventType::Buy, "COIN_A", "1", "100.00000000", "0", 40),
    ];
    let zero_solved = send(
        &instance,
        &json!({
            "id": "zero-1",
            "op": "solve_task_a",
            "target_asset": "COIN_UNHELD",
            "events": &zero_out,
        }),
    );
    assert_eq!(zero_solved["ok"], true);
    assert_eq!(zero_solved["answer"]["avg_entry"], "0.00000000");
    assert_eq!(zero_solved["answer"]["realized_pnl"], "0.00000000");
    assert_eq!(zero_solved["answer"]["usdt_balance"], "0.00000000");
    for field in ["avg_entry", "realized_pnl", "usdt_balance"] {
        assert_ne!(zero_solved["answer"][field], "-0.00000000");
    }

    let neg_zero = send(
        &instance,
        &json!({
            "id": "neg-zero-1",
            "op": "verify_task_a",
            "target_asset": "COIN_UNHELD",
            "events": &zero_out,
            "candidate": {
                "avg_entry": "0.00000000",
                "realized_pnl": "-0.00000000",
                "usdt_balance": "0.00000000",
            },
        }),
    );
    assert_eq!(neg_zero["ok"], true);
    assert_eq!(neg_zero["verified"], false);
    assert_eq!(neg_zero["reward"], 0.0);
    assert_eq!(neg_zero["reason"], "schema_invalid");
}

#[test]
fn verify_task_a_rejects_value_mismatch_and_replay_error() {
    let instance = oracle();
    let events = vec![
        deposit_event(1, "1000.00000000", 10),
        trade_event(
            2,
            EventType::Buy,
            "COIN_A",
            "2",
            "100.00000000",
            "1.00000000",
            20,
        ),
    ];

    for (index, candidate) in [
        json!({"avg_entry": "100.00000001", "realized_pnl": "-1.00000000", "usdt_balance": "799.00000000"}),
        json!({"avg_entry": "100.00000000", "realized_pnl": "-1.00000001", "usdt_balance": "799.00000000"}),
        json!({"avg_entry": "100.00000000", "realized_pnl": "-1.00000000", "usdt_balance": "799.00000001"}),
    ]
    .into_iter()
    .enumerate()
    {
        let response = send(
            &instance,
            &json!({
                "id": format!("mismatch-{index}"),
                "op": "verify_task_a",
                "target_asset": "COIN_A",
                "events": &events,
                "candidate": candidate,
            }),
        );
        assert_eq!(response["ok"], true);
        assert_eq!(response["verified"], false);
        assert_eq!(response["reward"], 0.0);
        assert_eq!(response["reason"], "value_mismatch");
    }

    let invalid_events = vec![
        deposit_event(1, "50.00000000", 10),
        trade_event(2, EventType::Buy, "COIN_A", "2", "100.00000000", "0", 20),
    ];
    let failed = send(
        &instance,
        &json!({
            "id": "replay-err",
            "op": "solve_task_a",
            "target_asset": "COIN_A",
            "events": invalid_events,
        }),
    );
    assert_eq!(failed["ok"], false);
    assert_eq!(failed["error_code"], "replay_error");
}
