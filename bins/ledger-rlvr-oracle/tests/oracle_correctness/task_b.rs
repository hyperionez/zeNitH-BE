use ledger_app::TradeSide;
use ledger_core::EventType;
use serde_json::{json, Value};

use crate::support::{
    check_clean_request, clean_baseline, dec, deposit_event, deposit_fill, diagnosis_json,
    loss_event, oracle, renumber_events, reversal_event, send, trade_event, trade_fill,
    verify_b_request, wallet_from_events,
};

fn assert_verified(response: &Value) {
    assert_eq!(response["ok"], true, "unexpected response: {response}");
    assert_eq!(
        response["verified"], true,
        "unexpected response: {response}"
    );
    assert_eq!(response["reward"], 1.0, "unexpected response: {response}");
    assert_eq!(response["reason"], "verified_repair");
    assert_eq!(response["open_findings_after_repair"], 0);
}

fn assert_rejected(response: &Value, expected_reason: &str, expect_findings_null: bool) {
    assert_eq!(response["ok"], true, "unexpected response: {response}");
    assert_eq!(
        response["verified"], false,
        "unexpected response: {response}"
    );
    assert_eq!(response["reward"], 0.0, "unexpected response: {response}");
    assert_eq!(
        response["reason"], expected_reason,
        "unexpected response: {response}"
    );
    if expect_findings_null {
        assert!(
            response["open_findings_after_repair"].is_null(),
            "expected null open_findings_after_repair: {response}"
        );
    }
}

#[test]
fn verify_task_b_covers_all_six_fault_classes_and_exact_rejection_reasons() {
    let instance = oracle();

    let (base_events, base_fills, base_wallet) = clean_baseline();

    let mut missing_leg_events = base_events.clone();
    missing_leg_events[1].event_type = EventType::FiatBuy;
    let missing_leg_expected =
        diagnosis_json("MISSING_USDT_LEG", Some(2), Some("F-101"), "-502.50000000");
    assert_verified(&send(
        &instance,
        &verify_b_request(
            "ml-ok",
            &missing_leg_events,
            &base_fills,
            &base_wallet,
            missing_leg_expected.clone(),
            missing_leg_expected.clone(),
        ),
    ));
    assert_rejected(
        &send(
            &instance,
            &verify_b_request(
                "ml-class",
                &missing_leg_events,
                &base_fills,
                &base_wallet,
                missing_leg_expected.clone(),
                diagnosis_json("MISSING_FEE", Some(2), Some("F-101"), "-502.50000000"),
            ),
        ),
        "fault_type_mismatch",
        true,
    );
    assert_rejected(
        &send(
            &instance,
            &verify_b_request(
                "ml-seq",
                &missing_leg_events,
                &base_fills,
                &base_wallet,
                missing_leg_expected.clone(),
                diagnosis_json("MISSING_USDT_LEG", Some(5), Some("F-101"), "-502.50000000"),
            ),
        ),
        "target_mismatch",
        true,
    );
    assert_rejected(
        &send(
            &instance,
            &verify_b_request(
                "ml-fill",
                &missing_leg_events,
                &base_fills,
                &base_wallet,
                missing_leg_expected.clone(),
                diagnosis_json("MISSING_USDT_LEG", Some(2), Some("F-103"), "-502.50000000"),
            ),
        ),
        "target_mismatch",
        true,
    );
    assert_rejected(
        &send(
            &instance,
            &verify_b_request(
                "ml-delta",
                &missing_leg_events,
                &base_fills,
                &base_wallet,
                missing_leg_expected.clone(),
                diagnosis_json("MISSING_USDT_LEG", Some(2), Some("F-101"), "-502.51000000"),
            ),
        ),
        "delta_mismatch",
        true,
    );

    let mut unrecorded_sell_events = base_events.clone();
    unrecorded_sell_events.remove(2);
    renumber_events(&mut unrecorded_sell_events);
    let unrecorded_sell_expected = diagnosis_json(
        "UNRECORDED_SELL_PROCEEDS",
        None,
        Some("F-102"),
        "238.80000000",
    );
    assert_verified(&send(
        &instance,
        &verify_b_request(
            "us-ok",
            &unrecorded_sell_events,
            &base_fills,
            &base_wallet,
            unrecorded_sell_expected.clone(),
            unrecorded_sell_expected.clone(),
        ),
    ));
    assert_rejected(
        &send(
            &instance,
            &verify_b_request(
                "us-fill",
                &unrecorded_sell_events,
                &base_fills,
                &base_wallet,
                unrecorded_sell_expected.clone(),
                diagnosis_json(
                    "UNRECORDED_SELL_PROCEEDS",
                    None,
                    Some("F-101"),
                    "238.80000000",
                ),
            ),
        ),
        "target_mismatch",
        true,
    );
    assert_rejected(
        &send(
            &instance,
            &verify_b_request(
                "us-delta",
                &unrecorded_sell_events,
                &base_fills,
                &base_wallet,
                unrecorded_sell_expected.clone(),
                diagnosis_json(
                    "UNRECORDED_SELL_PROCEEDS",
                    None,
                    Some("F-102"),
                    "238.81000000",
                ),
            ),
        ),
        "delta_mismatch",
        true,
    );
    assert_rejected(
        &send(
            &instance,
            &verify_b_request(
                "us-schema",
                &unrecorded_sell_events,
                &base_fills,
                &base_wallet,
                unrecorded_sell_expected,
                diagnosis_json(
                    "UNRECORDED_SELL_PROCEEDS",
                    Some(3),
                    Some("F-102"),
                    "238.80000000",
                ),
            ),
        ),
        "schema_invalid",
        true,
    );

    let mut wrong_loss_high = base_events.clone();
    wrong_loss_high[3].amount_usd = dec("65.00000000");
    let wrong_loss_high_expected =
        diagnosis_json("WRONG_LOSS_AMOUNT", Some(4), None, "25.00000000");
    assert_verified(&send(
        &instance,
        &verify_b_request(
            "wl-high-ok",
            &wrong_loss_high,
            &base_fills,
            &base_wallet,
            wrong_loss_high_expected.clone(),
            wrong_loss_high_expected.clone(),
        ),
    ));
    assert_rejected(
        &send(
            &instance,
            &verify_b_request(
                "wl-seq",
                &wrong_loss_high,
                &base_fills,
                &base_wallet,
                wrong_loss_high_expected.clone(),
                diagnosis_json("WRONG_LOSS_AMOUNT", Some(2), None, "25.00000000"),
            ),
        ),
        "target_mismatch",
        true,
    );
    assert_rejected(
        &send(
            &instance,
            &verify_b_request(
                "wl-delta",
                &wrong_loss_high,
                &base_fills,
                &base_wallet,
                wrong_loss_high_expected,
                diagnosis_json("WRONG_LOSS_AMOUNT", Some(4), None, "25.01000000"),
            ),
        ),
        "delta_mismatch",
        true,
    );

    let mut wrong_loss_low = base_events.clone();
    wrong_loss_low[3].amount_usd = dec("15.00000000");
    let wrong_loss_low_expected =
        diagnosis_json("WRONG_LOSS_AMOUNT", Some(4), None, "-25.00000000");
    assert_verified(&send(
        &instance,
        &verify_b_request(
            "wl-low-ok",
            &wrong_loss_low,
            &base_fills,
            &base_wallet,
            wrong_loss_low_expected.clone(),
            wrong_loss_low_expected,
        ),
    ));

    let mut dup_buy_events = base_events.clone();
    let buy_copy = dup_buy_events[1].clone();
    dup_buy_events.insert(2, buy_copy);
    renumber_events(&mut dup_buy_events);
    let dup_buy_expected =
        diagnosis_json("DUPLICATE_EVENT", Some(3), Some("F-101"), "502.50000000");
    assert_verified(&send(
        &instance,
        &verify_b_request(
            "dup-buy-copy",
            &dup_buy_events,
            &base_fills,
            &base_wallet,
            dup_buy_expected.clone(),
            dup_buy_expected.clone(),
        ),
    ));
    assert_verified(&send(
        &instance,
        &verify_b_request(
            "dup-buy-orig",
            &dup_buy_events,
            &base_fills,
            &base_wallet,
            dup_buy_expected.clone(),
            diagnosis_json("DUPLICATE_EVENT", Some(2), Some("F-101"), "502.50000000"),
        ),
    ));
    assert_rejected(
        &send(
            &instance,
            &verify_b_request(
                "dup-buy-wrong-seq",
                &dup_buy_events,
                &base_fills,
                &base_wallet,
                dup_buy_expected.clone(),
                diagnosis_json("DUPLICATE_EVENT", Some(6), Some("F-101"), "502.50000000"),
            ),
        ),
        "target_mismatch",
        true,
    );
    assert_rejected(
        &send(
            &instance,
            &verify_b_request(
                "dup-buy-delta",
                &dup_buy_events,
                &base_fills,
                &base_wallet,
                dup_buy_expected,
                diagnosis_json("DUPLICATE_EVENT", Some(3), Some("F-101"), "502.49000000"),
            ),
        ),
        "delta_mismatch",
        true,
    );

    let mut dup_sell_events = base_events.clone();
    let sell_copy = dup_sell_events[2].clone();
    dup_sell_events.insert(3, sell_copy);
    renumber_events(&mut dup_sell_events);
    let dup_sell_expected =
        diagnosis_json("DUPLICATE_EVENT", Some(4), Some("F-102"), "-238.80000000");
    assert_verified(&send(
        &instance,
        &verify_b_request(
            "dup-sell-copy",
            &dup_sell_events,
            &base_fills,
            &base_wallet,
            dup_sell_expected.clone(),
            dup_sell_expected.clone(),
        ),
    ));
    assert_verified(&send(
        &instance,
        &verify_b_request(
            "dup-sell-orig",
            &dup_sell_events,
            &base_fills,
            &base_wallet,
            dup_sell_expected,
            diagnosis_json("DUPLICATE_EVENT", Some(3), Some("F-102"), "-238.80000000"),
        ),
    ));

    let mut missing_fee_events = base_events.clone();
    missing_fee_events[1].fee_usd = dec("0");
    let missing_fee_expected = diagnosis_json("MISSING_FEE", Some(2), Some("F-101"), "-2.50000000");
    assert_verified(&send(
        &instance,
        &verify_b_request(
            "mf-ok",
            &missing_fee_events,
            &base_fills,
            &base_wallet,
            missing_fee_expected.clone(),
            missing_fee_expected.clone(),
        ),
    ));
    assert_rejected(
        &send(
            &instance,
            &verify_b_request(
                "mf-delta",
                &missing_fee_events,
                &base_fills,
                &base_wallet,
                missing_fee_expected,
                diagnosis_json("MISSING_FEE", Some(2), Some("F-101"), "-2.49000000"),
            ),
        ),
        "delta_mismatch",
        true,
    );

    let mut missing_sell_fee_events = base_events.clone();
    missing_sell_fee_events[2].fee_usd = dec("0");
    let missing_sell_fee_expected =
        diagnosis_json("MISSING_FEE", Some(3), Some("F-102"), "-1.20000000");
    assert_verified(&send(
        &instance,
        &verify_b_request(
            "mf-sell-ok",
            &missing_sell_fee_events,
            &base_fills,
            &base_wallet,
            missing_sell_fee_expected.clone(),
            missing_sell_fee_expected,
        ),
    ));

    let no_fault_expected = diagnosis_json("NO_FAULT", None, None, "0.00000000");
    assert_verified(&send(
        &instance,
        &verify_b_request(
            "nf-ok",
            &base_events,
            &base_fills,
            &base_wallet,
            no_fault_expected.clone(),
            no_fault_expected.clone(),
        ),
    ));
    assert_rejected(
        &send(
            &instance,
            &verify_b_request(
                "nf-delta",
                &base_events,
                &base_fills,
                &base_wallet,
                no_fault_expected.clone(),
                diagnosis_json("NO_FAULT", None, None, "0.01000000"),
            ),
        ),
        "delta_mismatch",
        true,
    );
    assert_rejected(
        &send(
            &instance,
            &verify_b_request(
                "nf-class",
                &base_events,
                &base_fills,
                &base_wallet,
                no_fault_expected.clone(),
                diagnosis_json("WRONG_LOSS_AMOUNT", Some(4), None, "0.00000000"),
            ),
        ),
        "fault_type_mismatch",
        true,
    );
    assert_rejected(
        &send(
            &instance,
            &verify_b_request(
                "nf-schema",
                &base_events,
                &base_fills,
                &base_wallet,
                no_fault_expected,
                json!({"fault_type": "NO_FAULT", "event_seq": null, "exchange_fill_id": null, "delta_usdt": "-0.00000000"}),
            ),
        ),
        "schema_invalid",
        true,
    );
}

#[test]
fn verify_task_b_repairs_fiat_sell_to_sell_for_missing_usdt_leg() {
    let instance = oracle();
    let (mut events, fills, wallet) = clean_baseline();
    events[2].event_type = EventType::FiatSell;
    let expected = diagnosis_json("MISSING_USDT_LEG", Some(3), Some("F-102"), "238.80000000");
    assert_verified(&send(
        &instance,
        &verify_b_request(
            "fiat-sell-ok",
            &events,
            &fills,
            &wallet,
            expected.clone(),
            expected,
        ),
    ));
}

#[test]
fn verify_task_b_rejects_repair_replay_failed_and_repair_not_clean() {
    let instance = oracle();
    let (base_events, base_fills, base_wallet) = clean_baseline();

    let non_fiat_diag = diagnosis_json("MISSING_USDT_LEG", Some(1), Some("DEP-1"), "-10.00000000");
    assert_rejected(
        &send(
            &instance,
            &verify_b_request(
                "rrf-non-fiat",
                &base_events,
                &base_fills,
                &base_wallet,
                non_fiat_diag.clone(),
                non_fiat_diag,
            ),
        ),
        "repair_replay_failed",
        true,
    );

    let bad_fee_diag = diagnosis_json("MISSING_FEE", Some(2), Some("F-101"), "2.50000000");
    assert_rejected(
        &send(
            &instance,
            &verify_b_request(
                "rrf-neg-fee",
                &base_events,
                &base_fills,
                &base_wallet,
                bad_fee_diag.clone(),
                bad_fee_diag,
            ),
        ),
        "repair_replay_failed",
        true,
    );

    let mut dirty_events = base_events.clone();
    dirty_events[1].fee_usd = dec("0");
    let false_clean = diagnosis_json("NO_FAULT", None, None, "0.00000000");
    let not_clean = send(
        &instance,
        &verify_b_request(
            "rnc-no-fault",
            &dirty_events,
            &base_fills,
            &base_wallet,
            false_clean.clone(),
            false_clean,
        ),
    );
    assert_rejected(&not_clean, "repair_not_clean", false);
    assert!(
        not_clean["open_findings_after_repair"]
            .as_u64()
            .unwrap_or(0)
            > 0
    );
}

#[test]
fn verify_task_b_renumbers_reversal_targets_and_rejects_deleting_reversed_event() {
    let instance = oracle();
    let clean_events = vec![
        deposit_event(1, "2000.00000000", 10),
        trade_event(
            2,
            EventType::Buy,
            "COIN_A",
            "5",
            "100.00000000",
            "1.00000000",
            20,
        ),
        trade_event(
            3,
            EventType::Sell,
            "COIN_A",
            "2",
            "120.00000000",
            "1.00000000",
            30,
        ),
        loss_event(4, "50.00000000", 40),
        reversal_event(5, 4, 50),
    ];
    let fills = vec![
        deposit_fill("DEP-1", "2000.00000000", 10),
        trade_fill(
            "F-101",
            TradeSide::Buy,
            "COIN_A",
            "5",
            "100.00000000",
            "1.00000000",
            20,
        ),
        trade_fill(
            "F-102",
            TradeSide::Sell,
            "COIN_A",
            "2",
            "120.00000000",
            "1.00000000",
            30,
        ),
    ];
    let wallet = wallet_from_events(&clean_events);

    let mut dup_events = clean_events.clone();
    let dup = dup_events[1].clone();
    dup_events.insert(2, dup);
    renumber_events(&mut dup_events);
    dup_events[5].reverses_seq = Some(5);
    let dup_expected = diagnosis_json("DUPLICATE_EVENT", Some(3), Some("F-101"), "501.00000000");
    assert_verified(&send(
        &instance,
        &verify_b_request(
            "rev-dup-ok",
            &dup_events,
            &fills,
            &wallet,
            dup_expected.clone(),
            dup_expected,
        ),
    ));

    let mut missing_sell_events = clean_events.clone();
    missing_sell_events.remove(2);
    renumber_events(&mut missing_sell_events);
    missing_sell_events[3].reverses_seq = Some(3);
    let sell_expected = diagnosis_json(
        "UNRECORDED_SELL_PROCEEDS",
        None,
        Some("F-102"),
        "239.00000000",
    );
    assert_verified(&send(
        &instance,
        &verify_b_request(
            "rev-sell-ok",
            &missing_sell_events,
            &fills,
            &wallet,
            sell_expected.clone(),
            sell_expected,
        ),
    ));

    let delete_reversed_target = vec![
        deposit_event(1, "2000.00000000", 10),
        trade_event(
            2,
            EventType::Buy,
            "COIN_A",
            "5",
            "100.00000000",
            "1.00000000",
            20,
        ),
        trade_event(
            3,
            EventType::Buy,
            "COIN_A",
            "5",
            "100.00000000",
            "1.00000000",
            20,
        ),
        reversal_event(4, 2, 40),
    ];
    let delete_diag = diagnosis_json("DUPLICATE_EVENT", Some(2), Some("F-101"), "501.00000000");
    assert_rejected(
        &send(
            &instance,
            &verify_b_request(
                "rev-del-target",
                &delete_reversed_target,
                &fills,
                &wallet,
                delete_diag.clone(),
                delete_diag,
            ),
        ),
        "repair_replay_failed",
        true,
    );
}

#[test]
fn verify_task_b_inserts_unrecorded_sell_at_start_middle_and_end_of_timeline() {
    let instance = oracle();
    let clean_events = vec![
        deposit_event(1, "3000.00000000", 10),
        trade_event(
            2,
            EventType::Buy,
            "COIN_A",
            "10",
            "100.00000000",
            "1.00000000",
            20,
        ),
        trade_event(
            3,
            EventType::Sell,
            "COIN_A",
            "2",
            "110.00000000",
            "0.50000000",
            30,
        ),
        trade_event(
            4,
            EventType::Buy,
            "COIN_B",
            "5",
            "50.00000000",
            "0.50000000",
            40,
        ),
        trade_event(
            5,
            EventType::Sell,
            "COIN_A",
            "3",
            "115.00000000",
            "0.50000000",
            50,
        ),
        loss_event(6, "20.00000000", 60),
        trade_event(
            7,
            EventType::Sell,
            "COIN_A",
            "2",
            "120.00000000",
            "0.50000000",
            70,
        ),
    ];
    let fills = vec![
        deposit_fill("DEP-1", "3000.00000000", 10),
        trade_fill(
            "F-BUY-A",
            TradeSide::Buy,
            "COIN_A",
            "10",
            "100.00000000",
            "1.00000000",
            20,
        ),
        trade_fill(
            "F-SELL-START",
            TradeSide::Sell,
            "COIN_A",
            "2",
            "110.00000000",
            "0.50000000",
            30,
        ),
        trade_fill(
            "F-BUY-B",
            TradeSide::Buy,
            "COIN_B",
            "5",
            "50.00000000",
            "0.50000000",
            40,
        ),
        trade_fill(
            "F-SELL-MID",
            TradeSide::Sell,
            "COIN_A",
            "3",
            "115.00000000",
            "0.50000000",
            50,
        ),
        trade_fill(
            "F-SELL-END",
            TradeSide::Sell,
            "COIN_A",
            "2",
            "120.00000000",
            "0.50000000",
            70,
        ),
    ];
    let wallet = wallet_from_events(&clean_events);

    for (label, remove_index, fill_id, delta) in [
        ("start", 2usize, "F-SELL-START", "219.50000000"),
        ("middle", 4usize, "F-SELL-MID", "344.50000000"),
        ("end", 6usize, "F-SELL-END", "239.50000000"),
    ] {
        let mut corrupted = clean_events.clone();
        corrupted.remove(remove_index);
        renumber_events(&mut corrupted);
        let expected = diagnosis_json("UNRECORDED_SELL_PROCEEDS", None, Some(fill_id), delta);
        assert_verified(&send(
            &instance,
            &verify_b_request(
                &format!("sell-{label}"),
                &corrupted,
                &fills,
                &wallet,
                expected.clone(),
                expected,
            ),
        ));
    }

    let mut fills_with_too_early = fills.clone();
    fills_with_too_early.push(trade_fill(
        "F-SELL-ZERO",
        TradeSide::Sell,
        "COIN_A",
        "1",
        "100.00000000",
        "0.50000000",
        5,
    ));
    let early_diag = diagnosis_json(
        "UNRECORDED_SELL_PROCEEDS",
        None,
        Some("F-SELL-ZERO"),
        "99.50000000",
    );
    assert_rejected(
        &send(
            &instance,
            &verify_b_request(
                "sell-before-buy",
                &clean_events,
                &fills_with_too_early,
                &wallet,
                early_diag.clone(),
                early_diag,
            ),
        ),
        "repair_replay_failed",
        true,
    );
}

#[test]
fn check_clean_b_reports_clean_faulty_and_replay_failure_states() {
    let instance = oracle();
    let (base_events, base_fills, base_wallet) = clean_baseline();

    let clean = send(
        &instance,
        &check_clean_request("clean-ok", &base_events, &base_fills, &base_wallet),
    );
    assert_eq!(clean["ok"], true);
    assert_eq!(clean["replay_ok"], true);
    assert_eq!(clean["finding_count"], 0);
    assert_eq!(clean["wallet_delta_count"], 0);
    assert_eq!(clean["usdt_balance"], "1495.30000000");

    let mut missing_leg = base_events.clone();
    missing_leg[1].event_type = EventType::FiatBuy;

    let mut unrecorded_sell = base_events.clone();
    unrecorded_sell.remove(2);
    renumber_events(&mut unrecorded_sell);

    let mut wrong_loss = base_events.clone();
    wrong_loss[3].amount_usd = dec("65.00000000");

    let mut dup = base_events.clone();
    let dup_copy = dup[1].clone();
    dup.insert(2, dup_copy);
    renumber_events(&mut dup);

    let mut missing_fee = base_events.clone();
    missing_fee[1].fee_usd = dec("0");

    for (label, events) in [
        ("missing_leg", missing_leg),
        ("unrecorded_sell", unrecorded_sell),
        ("wrong_loss", wrong_loss),
        ("duplicate", dup),
        ("missing_fee", missing_fee),
    ] {
        let checked = send(
            &instance,
            &check_clean_request(label, &events, &base_fills, &base_wallet),
        );
        assert_eq!(checked["ok"], true, "{label}: {checked}");
        assert_eq!(checked["replay_ok"], true, "{label}: {checked}");
        let findings = checked["finding_count"].as_u64().unwrap_or(0);
        let deltas = checked["wallet_delta_count"].as_u64().unwrap_or(0);
        assert!(
            findings > 0 || deltas > 0,
            "expected fault detection for {label}: {checked}"
        );
    }

    let mut bad_replay = base_events.clone();
    bad_replay[0].amount_usd = dec("1.00000000");
    let failed = send(
        &instance,
        &check_clean_request("bad-replay", &bad_replay, &base_fills, &base_wallet),
    );
    assert_eq!(failed["ok"], true);
    assert_eq!(failed["replay_ok"], false);
    assert!(failed["finding_count"].is_null());
    assert!(failed["wallet_delta_count"].is_null());
    assert!(failed["usdt_balance"].is_null());
}
