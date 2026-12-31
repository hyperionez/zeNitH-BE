use std::io::{Cursor, Write};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use ledger_app::TradeSide;
use ledger_core::EventType;
use ledger_rlvr_oracle::{MAX_EVENTS, MAX_FILLS};
use serde_json::{json, Value};

use crate::support::{
    check_clean_request, clean_baseline, dec, deposit_event, deposit_fill, diagnosis_json, oracle,
    renumber_events, send, trade_event, trade_fill, verify_b_request, wallet_from_events,
};

fn build_fifty_mixed_requests() -> String {
    let (base_events, base_fills, base_wallet) = clean_baseline();

    let mut missing_leg = base_events.clone();
    missing_leg[1].event_type = EventType::FiatBuy;
    let ml_expected = diagnosis_json("MISSING_USDT_LEG", Some(2), Some("F-101"), "-502.50000000");

    let mut unrecorded_sell = base_events.clone();
    unrecorded_sell.remove(2);
    renumber_events(&mut unrecorded_sell);
    let us_expected = diagnosis_json(
        "UNRECORDED_SELL_PROCEEDS",
        None,
        Some("F-102"),
        "238.80000000",
    );

    let mut wrong_loss = base_events.clone();
    wrong_loss[3].amount_usd = dec("65.00000000");
    let wl_expected = diagnosis_json("WRONG_LOSS_AMOUNT", Some(4), None, "25.00000000");

    let mut dup = base_events.clone();
    let dup_copy = dup[1].clone();
    dup.insert(2, dup_copy);
    renumber_events(&mut dup);
    let dup_expected = diagnosis_json("DUPLICATE_EVENT", Some(3), Some("F-101"), "502.50000000");

    let mut missing_fee = base_events.clone();
    missing_fee[1].fee_usd = dec("0");
    let mf_expected = diagnosis_json("MISSING_FEE", Some(2), Some("F-101"), "-2.50000000");

    let nf_expected = diagnosis_json("NO_FAULT", None, None, "0.00000000");

    let mut lines = Vec::with_capacity(50);
    for index in 0..50usize {
        let id = format!("det-{index:02}");
        let request = match index % 10 {
            0 => json!({"id": id, "op": "ping"}),
            1 => json!({
                "id": id,
                "op": "solve_task_a",
                "target_asset": "COIN_A",
                "events": &base_events,
            }),
            2 => json!({
                "id": id,
                "op": "verify_task_a",
                "target_asset": "COIN_A",
                "events": &base_events,
                "candidate": {
                    "avg_entry": "100.00000000",
                    "realized_pnl": "-4.70000000",
                    "usdt_balance": "1495.30000000",
                },
            }),
            3 => check_clean_request(&id, &base_events, &base_fills, &base_wallet),
            4 => verify_b_request(
                &id,
                &missing_leg,
                &base_fills,
                &base_wallet,
                ml_expected.clone(),
                ml_expected.clone(),
            ),
            5 => verify_b_request(
                &id,
                &unrecorded_sell,
                &base_fills,
                &base_wallet,
                us_expected.clone(),
                us_expected.clone(),
            ),
            6 => verify_b_request(
                &id,
                &wrong_loss,
                &base_fills,
                &base_wallet,
                wl_expected.clone(),
                wl_expected.clone(),
            ),
            7 => verify_b_request(
                &id,
                &dup,
                &base_fills,
                &base_wallet,
                dup_expected.clone(),
                diagnosis_json("DUPLICATE_EVENT", Some(2), Some("F-101"), "502.50000000"),
            ),
            8 => verify_b_request(
                &id,
                &missing_fee,
                &base_fills,
                &base_wallet,
                mf_expected.clone(),
                diagnosis_json("MISSING_FEE", Some(2), Some("F-101"), "-2.49000000"),
            ),
            _ => verify_b_request(
                &id,
                &base_events,
                &base_fills,
                &base_wallet,
                nf_expected.clone(),
                nf_expected.clone(),
            ),
        };
        let encoded = serde_json::to_string(&request)
            .unwrap_or_else(|error| panic!("encode request {index} failed: {error}"));
        lines.push(encoded);
    }
    let mut payload = lines.join("\n");
    payload.push('\n');
    payload
}

#[test]
fn serve_is_byte_identical_across_fifty_mixed_requests() {
    let input = build_fifty_mixed_requests();
    let first_oracle = oracle();
    let second_oracle = oracle();
    let mut first_output = Vec::new();
    let mut second_output = Vec::new();

    first_oracle
        .serve(Cursor::new(input.as_bytes()), &mut first_output)
        .unwrap_or_else(|error| panic!("first serve failed: {error}"));
    second_oracle
        .serve(Cursor::new(input.as_bytes()), &mut second_output)
        .unwrap_or_else(|error| panic!("second serve failed: {error}"));

    assert_eq!(first_output, second_output);
    let text =
        String::from_utf8(first_output).unwrap_or_else(|error| panic!("output not utf8: {error}"));
    assert_eq!(text.lines().count(), 50);
}

#[test]
fn serve_survives_malformed_json_mid_session_and_handles_following_requests() {
    let instance = oracle();
    let input = concat!(
        "{\"id\":\"s-1\",\"op\":\"ping\"}\n",
        "{not valid json\n",
        "{\"id\":\"s-2\",\"op\":\"ping\"}\n",
    );
    let mut output = Vec::new();
    instance
        .serve(Cursor::new(input.as_bytes()), &mut output)
        .unwrap_or_else(|error| panic!("serve failed: {error}"));

    let text = String::from_utf8(output).unwrap_or_else(|error| panic!("output not utf8: {error}"));
    let responses: Vec<Value> = text
        .lines()
        .map(|line| {
            serde_json::from_str(line)
                .unwrap_or_else(|error| panic!("bad response line ({error}): {line}"))
        })
        .collect();
    assert_eq!(responses.len(), 3);
    assert_eq!(responses[0]["id"], "s-1");
    assert_eq!(responses[0]["ok"], true);
    assert!(responses[1]["id"].is_null());
    assert_eq!(responses[1]["ok"], false);
    assert_eq!(responses[1]["error_code"], "invalid_json");
    assert_eq!(responses[2]["id"], "s-2");
    assert_eq!(responses[2]["ok"], true);
}

#[test]
fn oracle_binary_persistent_session_handles_malformed_line_and_exits_zero() {
    let binary = env!("CARGO_BIN_EXE_ledger-rlvr-oracle");
    let mut child = Command::new(binary)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap_or_else(|error| panic!("failed to spawn oracle binary: {error}"));

    let script = concat!(
        "{\"id\":\"bin-1\",\"op\":\"ping\"}\n",
        "{\"broken\":\n",
        "{\"id\":\"bin-2\",\"op\":\"ping\"}\n",
    );
    if let Some(mut stdin) = child.stdin.take() {
        stdin
            .write_all(script.as_bytes())
            .unwrap_or_else(|error| panic!("write stdin failed: {error}"));
    }

    let output = child
        .wait_with_output()
        .unwrap_or_else(|error| panic!("wait_with_output failed: {error}"));
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout =
        String::from_utf8(output.stdout).unwrap_or_else(|error| panic!("stdout not utf8: {error}"));
    let lines: Vec<Value> = stdout
        .lines()
        .map(|line| {
            serde_json::from_str(line)
                .unwrap_or_else(|error| panic!("invalid stdout json ({error}): {line}"))
        })
        .collect();
    assert_eq!(lines.len(), 3);
    assert_eq!(lines[0]["ok"], true);
    assert_eq!(lines[1]["ok"], false);
    assert_eq!(lines[1]["error_code"], "invalid_json");
    assert_eq!(lines[2]["id"], "bin-2");
    assert_eq!(lines[2]["ok"], true);
}

#[test]
fn max_limit_128_events_and_128_fills_completes_cleanly_and_fast() {
    let instance = oracle();
    let mut events = Vec::with_capacity(MAX_EVENTS);
    let mut fills = Vec::with_capacity(MAX_FILLS);

    events.push(deposit_event(1, "100000.00000000", 1));
    fills.push(deposit_fill("DEP-MAX", "100000.00000000", 1));

    for step in 2..=MAX_EVENTS {
        let seq = u64::try_from(step).unwrap_or(u64::MAX);
        let minutes = i64::try_from(step * 5).unwrap_or(i64::MAX);
        let is_buy = step % 2 == 0;
        let asset = format!("COIN_{}", (step % 4) + 1);
        let fill_id = format!("F-MAX-{step:03}");
        if is_buy {
            events.push(trade_event(
                seq,
                EventType::Buy,
                &asset,
                "2",
                "50.00000000",
                "0.50000000",
                minutes,
            ));
            fills.push(trade_fill(
                &fill_id,
                TradeSide::Buy,
                &asset,
                "2",
                "50.00000000",
                "0.50000000",
                minutes,
            ));
        } else {
            let prev_asset = format!("COIN_{}", ((step - 1) % 4) + 1);
            events.push(trade_event(
                seq,
                EventType::Sell,
                &prev_asset,
                "1",
                "55.00000000",
                "0.50000000",
                minutes,
            ));
            fills.push(trade_fill(
                &fill_id,
                TradeSide::Sell,
                &prev_asset,
                "1",
                "55.00000000",
                "0.50000000",
                minutes,
            ));
        }
    }

    assert_eq!(events.len(), MAX_EVENTS);
    assert_eq!(fills.len(), MAX_FILLS);
    let wallet = wallet_from_events(&events);

    let clean_start = Instant::now();
    let clean = send(
        &instance,
        &check_clean_request("max-clean", &events, &fills, &wallet),
    );
    let clean_elapsed = clean_start.elapsed();
    assert_eq!(clean["ok"], true, "{clean}");
    assert_eq!(clean["replay_ok"], true, "{clean}");
    assert_eq!(clean["finding_count"], 0, "{clean}");
    assert_eq!(clean["wallet_delta_count"], 0, "{clean}");
    assert!(
        clean_elapsed < Duration::from_secs(5),
        "check_clean_b at 128/128 took {clean_elapsed:?}"
    );

    let mut faulty = events;
    faulty[63].fee_usd = dec("0");
    let expected = diagnosis_json("MISSING_FEE", Some(64), Some("F-MAX-064"), "-0.50000000");

    let verify_start = Instant::now();
    let verified = send(
        &instance,
        &verify_b_request(
            "max-verify",
            &faulty,
            &fills,
            &wallet,
            expected.clone(),
            expected,
        ),
    );
    let verify_elapsed = verify_start.elapsed();
    assert_eq!(verified["ok"], true, "{verified}");
    assert_eq!(verified["verified"], true, "{verified}");
    assert_eq!(verified["reward"], 1.0, "{verified}");
    assert_eq!(verified["open_findings_after_repair"], 0, "{verified}");
    assert!(
        verify_elapsed < Duration::from_secs(5),
        "verify_task_b at 128/128 took {verify_elapsed:?}"
    );
}

#[test]
fn verify_task_b_rejects_contradicted_expected_delta_and_fill() {
    let instance = oracle();
    let (base_events, base_fills, base_wallet) = clean_baseline();

    let non_zero_no_fault = diagnosis_json("NO_FAULT", None, None, "1.00000000");
    let no_fault_resp = send(
        &instance,
        &verify_b_request(
            "orl9-nf-nonzero",
            &base_events,
            &base_fills,
            &base_wallet,
            non_zero_no_fault.clone(),
            non_zero_no_fault,
        ),
    );
    assert_eq!(no_fault_resp["ok"], false, "{no_fault_resp}");
    assert_eq!(no_fault_resp["error_code"], "invalid_input");

    let mut missing_leg = base_events.clone();
    missing_leg[1].event_type = EventType::FiatBuy;
    for (id, diag) in [
        (
            "orl9-ml-zero",
            diagnosis_json("MISSING_USDT_LEG", Some(2), Some("F-101"), "0.00000000"),
        ),
        (
            "orl9-ml-delta",
            diagnosis_json("MISSING_USDT_LEG", Some(2), Some("F-101"), "-1.00000000"),
        ),
        (
            "orl9-ml-fill",
            diagnosis_json("MISSING_USDT_LEG", Some(2), Some("F-103"), "-502.50000000"),
        ),
    ] {
        let resp = send(
            &instance,
            &verify_b_request(
                id,
                &missing_leg,
                &base_fills,
                &base_wallet,
                diag.clone(),
                diag,
            ),
        );
        assert_eq!(resp["ok"], false, "{id}: {resp}");
        assert_eq!(resp["error_code"], "invalid_input", "{id}: {resp}");
    }

    let mut unrecorded_sell = base_events.clone();
    unrecorded_sell.remove(2);
    renumber_events(&mut unrecorded_sell);
    let bad_sell_delta = diagnosis_json(
        "UNRECORDED_SELL_PROCEEDS",
        None,
        Some("F-102"),
        "1.00000000",
    );
    let sell_resp = send(
        &instance,
        &verify_b_request(
            "orl9-us-delta",
            &unrecorded_sell,
            &base_fills,
            &base_wallet,
            bad_sell_delta.clone(),
            bad_sell_delta,
        ),
    );
    assert_eq!(sell_resp["ok"], false, "{sell_resp}");
    assert_eq!(sell_resp["error_code"], "invalid_input");

    let mut dup_events = base_events.clone();
    let buy_copy = dup_events[1].clone();
    dup_events.insert(2, buy_copy);
    renumber_events(&mut dup_events);
    let bad_dup_delta = diagnosis_json("DUPLICATE_EVENT", Some(3), Some("F-101"), "1.00000000");
    let dup_resp = send(
        &instance,
        &verify_b_request(
            "orl9-dup-delta",
            &dup_events,
            &base_fills,
            &base_wallet,
            bad_dup_delta.clone(),
            bad_dup_delta,
        ),
    );
    assert_eq!(dup_resp["ok"], false, "{dup_resp}");
    assert_eq!(dup_resp["error_code"], "invalid_input");
}
