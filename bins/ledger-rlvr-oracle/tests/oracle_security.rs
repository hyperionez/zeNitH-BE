use std::collections::BTreeMap;
use std::fmt::Display;
use std::io::{Cursor, Write};
use std::process::{Command, Stdio};
use std::str::FromStr;

use chrono::{DateTime, TimeZone, Utc};
use ledger_app::{AccountScope, ExchangeFill, ExchangeId, FillKind, IngestChannel, TradeSide};
use ledger_core::{Event, EventType};
use ledger_rlvr_oracle::{
    Oracle, MAX_CANDIDATE_BYTES, MAX_DETAIL_CHARS, MAX_EVENTS, MAX_FILLS, MAX_ID_CHARS,
    MAX_LINE_BYTES, MAX_WALLET_BALANCES, ORACLE_NAME, PROTOCOL_VERSION,
};
use rust_decimal::Decimal;
use serde_json::{json, Value};

const ORACLE_CARGO_TOML: &str = include_str!("../Cargo.toml");
const ORACLE_MAIN_RS: &str = include_str!("../src/main.rs");
const ORACLE_LIB_RS: &str = include_str!("../src/lib.rs");
const ORACLE_PROTOCOL_RS: &str = include_str!("../src/protocol.rs");
const ORACLE_TASK_A_RS: &str = include_str!("../src/task_a.rs");
const ORACLE_TASK_B_RS: &str = include_str!("../src/task_b.rs");
const ORACLE_REPAIR_RS: &str = include_str!("../src/repair.rs");
const ORACLE_RECONCILIATION_RS: &str = include_str!("../src/reconciliation.rs");

fn must<T, E: Display>(result: Result<T, E>) -> T {
    result.unwrap_or_else(|error| panic!("{error}"))
}

fn decimal(text: &str) -> Decimal {
    must(Decimal::from_str(text))
}

fn moment(hour: u32, minute: u32, second: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 4, 10, hour, minute, second)
        .single()
        .unwrap_or_else(|| panic!("invalid timestamp"))
}

fn parse_response(raw_line: &str) -> Value {
    assert!(
        !raw_line.contains('\n') && !raw_line.contains('\r'),
        "response must stay single-line JSONL: {raw_line:?}"
    );
    must(serde_json::from_str(raw_line))
}

fn decode_base64_value(symbol: u8) -> Option<u8> {
    match symbol {
        b'A'..=b'Z' => Some(symbol - b'A'),
        b'a'..=b'z' => Some(symbol - b'a' + 26),
        b'0'..=b'9' => Some(symbol - b'0' + 52),
        b'+' => Some(62),
        b'/' => Some(63),
        _ => None,
    }
}

fn decode_base64_utf8(encoded: &str) -> String {
    let (chunks, remainder) = encoded.as_bytes().as_chunks::<4>();
    assert!(remainder.is_empty(), "invalid base64 length for {encoded}");
    let mut output_bytes = Vec::with_capacity(chunks.len() * 3);
    for chunk in chunks {
        let first = decode_base64_value(chunk[0])
            .unwrap_or_else(|| panic!("invalid base64 byte in {encoded}"));
        let second = decode_base64_value(chunk[1])
            .unwrap_or_else(|| panic!("invalid base64 byte in {encoded}"));
        output_bytes.push((first << 2) | (second >> 4));
        if chunk[2] == b'=' {
            assert_eq!(chunk[3], b'=', "invalid base64 padding in {encoded}");
        } else {
            let third = decode_base64_value(chunk[2])
                .unwrap_or_else(|| panic!("invalid base64 byte in {encoded}"));
            output_bytes.push((second << 4) | (third >> 2));
            if chunk[3] != b'=' {
                let fourth = decode_base64_value(chunk[3])
                    .unwrap_or_else(|| panic!("invalid base64 byte in {encoded}"));
                output_bytes.push((third << 6) | fourth);
            }
        }
    }
    String::from_utf8(output_bytes)
        .unwrap_or_else(|error| panic!("decoded base64 is not UTF-8 for {encoded}: {error}"))
}

fn forbidden_error_detail_markers() -> Vec<String> {
    vec![
        "panicked at".to_string(),
        "stack backtrace".to_string(),
        "bins\\ledger-rlvr-oracle".to_string(),
        "bins/ledger-rlvr-oracle".to_string(),
        "crates\\".to_string(),
        "crates/".to_string(),
        "C:\\Users".to_string(),
        decode_base64_utf8("RDpcU3RlcGhlbg=="),
        "/Users/".to_string(),
    ]
}

fn find_forbidden_error_detail_markers(detail: &str) -> Vec<String> {
    let lower_detail = detail.to_ascii_lowercase();
    forbidden_error_detail_markers()
        .into_iter()
        .filter(|marker| {
            detail.contains(marker.as_str()) || lower_detail.contains(&marker.to_ascii_lowercase())
        })
        .collect()
}

fn forbidden_oracle_dependencies() -> Vec<String> {
    vec![
        "adapter-postgres".to_string(),
        "sqlx".to_string(),
        "adapter-secrets".to_string(),
        "keyring".to_string(),
        "adapter-exchanges".to_string(),
        "adapter-prices".to_string(),
        "adapter-gemini".to_string(),
        decode_base64_utf8("YWRhcHRlci1hbnRocm9waWM="),
        "adapter-hyperevm".to_string(),
        "reqwest".to_string(),
        "hyper".to_string(),
    ]
}

fn find_forbidden_oracle_dependencies(manifest: &str) -> Vec<String> {
    forbidden_oracle_dependencies()
        .into_iter()
        .filter(|dependency| manifest.contains(dependency.as_str()))
        .collect()
}

fn assert_safe_error_detail(response: &Value) {
    assert_eq!(response["ok"], json!(false));
    let detail = response["detail"]
        .as_str()
        .unwrap_or_else(|| panic!("error response missing detail string: {response}"));
    assert!(
        detail.chars().count() <= MAX_DETAIL_CHARS,
        "detail exceeds MAX_DETAIL_CHARS: len={}",
        detail.chars().count()
    );
    let leaked_markers = find_forbidden_error_detail_markers(detail);
    assert!(
        leaked_markers.is_empty(),
        "error detail leaked internal markers {leaked_markers:?}: {detail}"
    );
}

fn deposit_event(seq: u64, amount_usd: &str, occurred_at: DateTime<Utc>) -> Event {
    Event {
        seq,
        event_type: EventType::Deposit,
        asset: None,
        quantity: None,
        price_usd: None,
        amount_usd: decimal(amount_usd),
        fee_usd: Decimal::ZERO,
        note: None,
        reverses_seq: None,
        event_id: None,
        occurred_at: Some(occurred_at),
        recorded_at: None,
        source: None,
        to_asset: None,
        to_quantity: None,
    }
}

fn buy_event(
    seq: u64,
    asset: &str,
    quantity: &str,
    price_usd: &str,
    amount_usd: &str,
    fee_usd: &str,
    occurred_at: DateTime<Utc>,
) -> Event {
    Event {
        seq,
        event_type: EventType::Buy,
        asset: Some(asset.to_string()),
        quantity: Some(decimal(quantity)),
        price_usd: Some(decimal(price_usd)),
        amount_usd: decimal(amount_usd),
        fee_usd: decimal(fee_usd),
        note: None,
        reverses_seq: None,
        event_id: None,
        occurred_at: Some(occurred_at),
        recorded_at: None,
        source: None,
        to_asset: None,
        to_quantity: None,
    }
}

fn sell_event(
    seq: u64,
    asset: &str,
    quantity: &str,
    price_usd: &str,
    amount_usd: &str,
    fee_usd: &str,
    occurred_at: DateTime<Utc>,
) -> Event {
    Event {
        seq,
        event_type: EventType::Sell,
        asset: Some(asset.to_string()),
        quantity: Some(decimal(quantity)),
        price_usd: Some(decimal(price_usd)),
        amount_usd: decimal(amount_usd),
        fee_usd: decimal(fee_usd),
        note: None,
        reverses_seq: None,
        event_id: None,
        occurred_at: Some(occurred_at),
        recorded_at: None,
        source: None,
        to_asset: None,
        to_quantity: None,
    }
}

fn loss_event(seq: u64, amount_usd: &str, occurred_at: DateTime<Utc>) -> Event {
    Event {
        seq,
        event_type: EventType::Loss,
        asset: None,
        quantity: None,
        price_usd: None,
        amount_usd: decimal(amount_usd),
        fee_usd: Decimal::ZERO,
        note: Some("synthetic fee loss".to_string()),
        reverses_seq: None,
        event_id: None,
        occurred_at: Some(occurred_at),
        recorded_at: None,
        source: None,
        to_asset: None,
        to_quantity: None,
    }
}

fn reversal_event(seq: u64, reverses_seq: u64, occurred_at: DateTime<Utc>) -> Event {
    Event {
        seq,
        event_type: EventType::Reversal,
        asset: None,
        quantity: None,
        price_usd: None,
        amount_usd: Decimal::ZERO,
        fee_usd: Decimal::ZERO,
        note: Some("reverse synthetic entry".to_string()),
        reverses_seq: Some(reverses_seq),
        event_id: None,
        occurred_at: Some(occurred_at),
        recorded_at: None,
        source: None,
        to_asset: None,
        to_quantity: None,
    }
}

fn trade_fill(
    id: &str,
    side: TradeSide,
    asset: &str,
    quantity: &str,
    price_usd: &str,
    fee: &str,
    occurred_at: DateTime<Utc>,
) -> ExchangeFill {
    let parsed_quantity = decimal(quantity);
    let parsed_price = decimal(price_usd);
    ExchangeFill {
        id: id.to_string(),
        exchange: ExchangeId::Bybit,
        ingest_channel: IngestChannel::Api,
        account_scope: AccountScope::Unified,
        kind: FillKind::Trade,
        external_order_id: Some(format!("ord-{id}")),
        external_exec_id: Some(format!("exec-{id}")),
        occurred_at,
        asset: asset.to_string(),
        quote_asset: Some("USDT".to_string()),
        side: Some(side),
        quantity: parsed_quantity,
        price_usd: Some(parsed_price),
        amount_usd: Some(parsed_quantity * parsed_price),
        fee: decimal(fee),
        fee_asset: Some("USDT".to_string()),
        raw: json!({}),
        imported_at: moment(12, 0, 0),
    }
}

struct CleanScenario {
    events: Vec<Event>,
    fills: Vec<ExchangeFill>,
    wallet_balances: BTreeMap<String, Decimal>,
}

fn clean_scenario() -> CleanScenario {
    let events = vec![
        deposit_event(1, "1000.00000000", moment(9, 0, 0)),
        buy_event(
            2,
            "COIN_A",
            "2.000000000000000000",
            "100.00000000",
            "200.00000000",
            "1.50000000",
            moment(10, 0, 0),
        ),
        sell_event(
            3,
            "COIN_A",
            "1.000000000000000000",
            "120.00000000",
            "120.00000000",
            "1.00000000",
            moment(11, 0, 0),
        ),
        loss_event(4, "15.00000000", moment(11, 30, 0)),
    ];
    let fills = vec![
        trade_fill(
            "F-102",
            TradeSide::Buy,
            "COIN_A",
            "2.000000000000000000",
            "100.00000000",
            "1.50000000",
            moment(10, 0, 0),
        ),
        trade_fill(
            "F-103",
            TradeSide::Sell,
            "COIN_A",
            "1.000000000000000000",
            "120.00000000",
            "1.00000000",
            moment(11, 0, 0),
        ),
    ];
    let mut wallet_balances = BTreeMap::new();
    wallet_balances.insert("USDT".to_string(), decimal("902.50000000"));
    wallet_balances.insert("COIN_A".to_string(), decimal("1.000000000000000000"));
    CleanScenario {
        events,
        fills,
        wallet_balances,
    }
}

fn verify_b_request(
    id: &str,
    events: &[Event],
    fills: &[ExchangeFill],
    wallet_balances: &BTreeMap<String, Decimal>,
    expected: Value,
    candidate: Value,
) -> String {
    must(serde_json::to_string(&json!({
        "id": id,
        "op": "verify_task_b",
        "events": events,
        "exchange_fills": fills,
        "wallet_balances": wallet_balances,
        "expected": expected,
        "candidate": candidate
    })))
}

#[test]
fn oracle_manifest_source_and_binary_enforce_zero_db_network_or_secret_isolation() {
    let manifest_matches = find_forbidden_oracle_dependencies(ORACLE_CARGO_TOML);
    assert!(
        manifest_matches.is_empty(),
        "oracle Cargo.toml must not depend on forbidden crates: {manifest_matches:?}"
    );
    for forbidden_dependency in forbidden_oracle_dependencies() {
        let injected_manifest = format!("[dependencies]\n{forbidden_dependency} = \"0.1\"\n");
        let detected = find_forbidden_oracle_dependencies(&injected_manifest);
        assert!(
            detected
                .iter()
                .any(|matched| matched == &forbidden_dependency),
            "oracle dependency predicate failed to flag injected dependency"
        );
    }
    for forbidden_marker in forbidden_error_detail_markers() {
        let injected_detail = format!("internal failure at {forbidden_marker}\\src\\lib.rs:42");
        let detected = find_forbidden_error_detail_markers(&injected_detail);
        assert!(
            detected.iter().any(|matched| matched == &forbidden_marker),
            "oracle error detail predicate failed to flag injected marker"
        );
        let injected_lower_detail = format!(
            "internal failure at {}\\src\\lib.rs:42",
            forbidden_marker.to_ascii_lowercase()
        );
        let detected_lower = find_forbidden_error_detail_markers(&injected_lower_detail);
        assert!(
            detected_lower
                .iter()
                .any(|matched| matched == &forbidden_marker),
            "oracle error detail predicate failed to flag lowercase injected marker"
        );
    }

    let sources = [
        ("main.rs", ORACLE_MAIN_RS),
        ("lib.rs", ORACLE_LIB_RS),
        ("protocol.rs", ORACLE_PROTOCOL_RS),
        ("task_a.rs", ORACLE_TASK_A_RS),
        ("task_b.rs", ORACLE_TASK_B_RS),
        ("repair.rs", ORACLE_REPAIR_RS),
        ("reconciliation.rs", ORACLE_RECONCILIATION_RS),
    ];
    for (filename, content) in sources {
        for forbidden_api in [
            "std::env",
            "std::fs",
            "std::net",
            "File::open",
            "TcpStream",
            "Utc::now",
            "SystemTime::now",
        ] {
            assert!(
                !content.contains(forbidden_api),
                "oracle {filename} must not call {forbidden_api}"
            );
        }
    }

    let secret_db_url = "postgres://user:ORACLE_SECRET_PASS_99999@127.0.0.1:5433/ledger";
    let secret_key = "0x1111111111111111111111111111111111111111111111111111111111111111";
    let mut child = must(
        Command::new(env!("CARGO_BIN_EXE_ledger-rlvr-oracle"))
            .env_clear()
            .env("DATABASE_URL", secret_db_url)
            .env("DEPLOYER_PRIVATE_KEY", secret_key)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn(),
    );
    {
        let mut stdin = child
            .stdin
            .take()
            .unwrap_or_else(|| panic!("child stdin unavailable"));
        must(stdin.write_all(b"{\"id\":\"iso-1\",\"op\":\"ping\"}\n"));
    }
    let output = must(child.wait_with_output());
    assert!(output.status.success());
    let stdout_text = must(String::from_utf8(output.stdout));
    let stderr_text = must(String::from_utf8(output.stderr));
    assert!(stderr_text.is_empty(), "unexpected stderr: {stderr_text}");
    assert!(!stdout_text.contains("ORACLE_SECRET_PASS_99999"));
    assert!(!stdout_text.contains(secret_key));
    let response = parse_response(stdout_text.trim_end_matches('\n'));
    assert_eq!(response["id"], json!("iso-1"));
    assert_eq!(response["ok"], json!(true));
    assert_eq!(response["protocol_version"], json!(PROTOCOL_VERSION));
    assert_eq!(response["oracle"], json!(ORACLE_NAME));
}

#[test]
fn oracle_enforces_exact_line_byte_limit_and_recovers_after_oversized_or_unterminated_lines() {
    let oracle = must(Oracle::new());
    let base_ping = r#"{"id":"exact","op":"ping"}"#;
    let exact_padding = MAX_LINE_BYTES - base_ping.len();
    let exact_line = format!("{}{base_ping}", " ".repeat(exact_padding));
    assert_eq!(exact_line.len(), MAX_LINE_BYTES);

    let exact_response = parse_response(&oracle.respond(exact_line.as_bytes()));
    assert_eq!(exact_response["ok"], json!(true));
    assert_eq!(exact_response["id"], json!("exact"));

    let oversized_one = format!(" {exact_line}");
    assert_eq!(oversized_one.len(), MAX_LINE_BYTES + 1);
    let oversized_response = parse_response(&oracle.respond(oversized_one.as_bytes()));
    assert_eq!(oversized_response["ok"], json!(false));
    assert_eq!(oversized_response["id"], Value::Null);
    assert_eq!(oversized_response["error_code"], json!("line_too_large"));
    assert_safe_error_detail(&oversized_response);

    let mut stream_input = Vec::new();
    stream_input.extend_from_slice(&vec![b' '; 2 * 1024 * 1024]);
    stream_input.push(b'\n');
    stream_input.extend_from_slice(br#"{"id":"after-huge","op":"ping"}"#);
    let mut output_bytes = Vec::new();
    must(oracle.serve(Cursor::new(stream_input), &mut output_bytes));
    let output_text = must(String::from_utf8(output_bytes));
    let lines: Vec<&str> = output_text.lines().collect();
    assert_eq!(lines.len(), 2);

    let first = parse_response(lines[0]);
    assert_eq!(first["ok"], json!(false));
    assert_eq!(first["error_code"], json!("line_too_large"));
    assert_eq!(first["id"], Value::Null);

    let second = parse_response(lines[1]);
    assert_eq!(second["ok"], json!(true));
    assert_eq!(second["id"], json!("after-huge"));
}

#[test]
fn oracle_enforces_event_fill_wallet_candidate_and_id_limits() {
    let oracle = must(Oracle::new());

    let too_many_events: Vec<Event> = (1..=u64::try_from(MAX_EVENTS + 1).unwrap_or(u64::MAX))
        .map(|seq| deposit_event(seq, "10.00000000", moment(9, 0, 0)))
        .collect();
    let events_request = must(serde_json::to_string(&json!({
        "id": "lim-ev",
        "op": "solve_task_a",
        "target_asset": "COIN_A",
        "events": too_many_events
    })));
    let events_response = parse_response(&oracle.respond(events_request.as_bytes()));
    assert_eq!(events_response["error_code"], json!("limit_exceeded"));
    assert_safe_error_detail(&events_response);

    let too_many_fills: Vec<ExchangeFill> = (0..=MAX_FILLS)
        .map(|index| {
            trade_fill(
                &format!("F-{index}"),
                TradeSide::Buy,
                "COIN_A",
                "1.000000000000000000",
                "10.00000000",
                "0.10000000",
                moment(10, 0, 0),
            )
        })
        .collect();
    let fills_request = must(serde_json::to_string(&json!({
        "id": "lim-fills",
        "op": "check_clean_b",
        "events": [deposit_event(1, "100.00000000", moment(9, 0, 0))],
        "exchange_fills": too_many_fills,
        "wallet_balances": {"USDT": "100.00000000"}
    })));
    let fills_response = parse_response(&oracle.respond(fills_request.as_bytes()));
    assert_eq!(fills_response["error_code"], json!("limit_exceeded"));
    assert_safe_error_detail(&fills_response);

    let mut too_many_wallets = BTreeMap::new();
    for index in 0..=MAX_WALLET_BALANCES {
        too_many_wallets.insert(format!("COIN_{index}"), decimal("1.00000000"));
    }
    let wallets_request = must(serde_json::to_string(&json!({
        "id": "lim-wallets",
        "op": "check_clean_b",
        "events": [deposit_event(1, "100.00000000", moment(9, 0, 0))],
        "exchange_fills": [],
        "wallet_balances": too_many_wallets
    })));
    let wallets_response = parse_response(&oracle.respond(wallets_request.as_bytes()));
    assert_eq!(wallets_response["error_code"], json!("limit_exceeded"));
    assert_safe_error_detail(&wallets_response);

    let huge_candidate = json!({
        "avg_entry": "0.00000000",
        "realized_pnl": "0.00000000",
        "usdt_balance": "100.00000000",
        "padding": "a".repeat(MAX_CANDIDATE_BYTES + 32)
    });
    let candidate_request = must(serde_json::to_string(&json!({
        "id": "lim-cand",
        "op": "verify_task_a",
        "target_asset": "COIN_A",
        "events": [deposit_event(1, "100.00000000", moment(9, 0, 0))],
        "candidate": huge_candidate
    })));
    let candidate_response = parse_response(&oracle.respond(candidate_request.as_bytes()));
    assert_eq!(candidate_response["error_code"], json!("limit_exceeded"));
    assert_safe_error_detail(&candidate_response);

    let long_id = "x".repeat(MAX_ID_CHARS + 1);
    for invalid_id in [
        json!(long_id),
        Value::Null,
        json!(123),
        json!(true),
        json!([]),
        json!({}),
    ] {
        let request = must(serde_json::to_string(&json!({
            "id": invalid_id,
            "op": "ping"
        })));
        let response = parse_response(&oracle.respond(request.as_bytes()));
        assert_eq!(response["ok"], json!(false));
        assert_eq!(response["id"], Value::Null);
        assert_eq!(response["error_code"], json!("invalid_input"));
        assert_safe_error_detail(&response);
    }
}

#[test]
fn oracle_rejects_malformed_adversarial_inputs_utf8_nul_deep_nesting_and_overflows() {
    let oracle = must(Oracle::new());

    let raw_invalid_inputs: [&[u8]; 10] = [
        b"",
        b"   \t  ",
        b"[]",
        b"123",
        b"null",
        b"true",
        b"{\"id\":\"trail\",\"op\":\"ping\"} trailing",
        &[0xff, 0xfe, 0x80, 0x81],
        b"{\"id\":\"nul\0byte\",\"op\":\"ping\"}",
        b"{not json",
    ];
    for raw_line in raw_invalid_inputs {
        let response = parse_response(&oracle.respond(raw_line));
        assert_eq!(response["error_code"], json!("invalid_json"));
        assert_safe_error_detail(&response);
    }

    for depth in [250usize, 5000usize] {
        let nested_arrays = format!("{}{}", "[".repeat(depth), "]".repeat(depth));
        let nested_request = format!(r#"{{"id":"nest-{depth}","op":"ping","x":{nested_arrays}}}"#);
        let response = parse_response(&oracle.respond(nested_request.as_bytes()));
        assert_eq!(response["error_code"], json!("invalid_json"));
        assert_safe_error_detail(&response);
    }

    let newline_id_request = must(serde_json::to_string(&json!({
        "id": "line1\n{\"id\":\"injected\",\"ok\":true}\r\n",
        "op": "ping"
    })));
    let newline_id_response = parse_response(&oracle.respond(newline_id_request.as_bytes()));
    assert_eq!(newline_id_response["ok"], json!(true));

    let extra_field_ping = must(serde_json::to_string(&json!({
        "id": "extra-ping",
        "op": "ping",
        "injected": "../../etc/passwd"
    })));
    let extra_ping_response = parse_response(&oracle.respond(extra_field_ping.as_bytes()));
    assert_eq!(extra_ping_response["error_code"], json!("invalid_input"));
    assert_safe_error_detail(&extra_ping_response);

    let unknown_op = must(serde_json::to_string(&json!({
        "id": "bad-op",
        "op": "drop_table; $(id)"
    })));
    let unknown_op_response = parse_response(&oracle.respond(unknown_op.as_bytes()));
    assert_eq!(unknown_op_response["error_code"], json!("unknown_op"));
    assert_safe_error_detail(&unknown_op_response);

    let overflow_events = vec![
        deposit_event(1, "10000000000000000.00000000", moment(9, 0, 0)),
        buy_event(
            2,
            "COIN_A",
            "0.000000000000000001",
            "10000000000000000.00000000",
            "10000000000000000.00000000",
            "0.00000000",
            moment(10, 0, 0),
        ),
    ];
    let overflow_request = must(serde_json::to_string(&json!({
        "id": "ovf-a",
        "op": "solve_task_a",
        "target_asset": "COIN_A",
        "events": overflow_events
    })));
    let overflow_response = parse_response(&oracle.respond(overflow_request.as_bytes()));
    assert_eq!(overflow_response["ok"], json!(false));
    assert_safe_error_detail(&overflow_response);

    let mut missing_timestamp = deposit_event(1, "100.00000000", moment(9, 0, 0));
    missing_timestamp.occurred_at = None;
    let missing_ts_request = must(serde_json::to_string(&json!({
        "id": "no-ts",
        "op": "check_clean_b",
        "events": [missing_timestamp],
        "exchange_fills": [],
        "wallet_balances": {"USDT": "100.00000000"}
    })));
    let missing_ts_response = parse_response(&oracle.respond(missing_ts_request.as_bytes()));
    assert_eq!(missing_ts_response["error_code"], json!("invalid_input"));
    assert_safe_error_detail(&missing_ts_response);

    let duplicate_fill = trade_fill(
        "F-DUP",
        TradeSide::Buy,
        "COIN_A",
        "1.000000000000000000",
        "10.00000000",
        "0.00000000",
        moment(10, 0, 0),
    );
    let dup_fill_request = must(serde_json::to_string(&json!({
        "id": "dup-fill",
        "op": "check_clean_b",
        "events": [deposit_event(1, "100.00000000", moment(9, 0, 0))],
        "exchange_fills": [duplicate_fill.clone(), duplicate_fill],
        "wallet_balances": {"USDT": "100.00000000"}
    })));
    let dup_fill_response = parse_response(&oracle.respond(dup_fill_request.as_bytes()));
    assert_eq!(dup_fill_response["error_code"], json!("invalid_input"));
    assert_safe_error_detail(&dup_fill_response);

    let still_alive = parse_response(&oracle.respond(br#"{"id":"alive","op":"ping"}"#));
    assert_eq!(still_alive["ok"], json!(true));
}

#[test]
fn oracle_blocks_task_a_reward_hacking_and_schema_gaming() {
    let oracle = must(Oracle::new());
    let events = vec![
        deposit_event(1, "500.00000000", moment(9, 0, 0)),
        buy_event(
            2,
            "COIN_A",
            "2.000000000000000000",
            "100.00000000",
            "200.00000000",
            "2.00000000",
            moment(10, 0, 0),
        ),
    ];
    let solved = parse_response(
        &oracle.respond(
            must(serde_json::to_string(&json!({
                "id": "solve-1",
                "op": "solve_task_a",
                "target_asset": "COIN_A",
                "events": events
            })))
            .as_bytes(),
        ),
    );
    assert_eq!(solved["ok"], json!(true));
    let expected_answer = solved["answer"].clone();

    let valid_verify = parse_response(
        &oracle.respond(
            must(serde_json::to_string(&json!({
                "id": "va-ok",
                "op": "verify_task_a",
                "target_asset": "COIN_A",
                "events": events,
                "candidate": expected_answer
            })))
            .as_bytes(),
        ),
    );
    assert_eq!(valid_verify["verified"], json!(true));
    assert_eq!(valid_verify["reward"], json!(1.0));

    let adversarial_candidates = [
        json!({}),
        Value::Null,
        json!([]),
        json!({"avg_entry": "?", "realized_pnl": "?", "usdt_balance": "?"}),
        json!({"avg_entry": "101.00000000", "realized_pnl": "-0.00000000", "usdt_balance": "298.00000000"}),
        json!({"avg_entry": "+101.00000000", "realized_pnl": "0.00000000", "usdt_balance": "298.00000000"}),
        json!({"avg_entry": "0101.00000000", "realized_pnl": "0.00000000", "usdt_balance": "298.00000000"}),
        json!({"avg_entry": "101.0000000", "realized_pnl": "0.00000000", "usdt_balance": "298.00000000"}),
        json!({"avg_entry": 101.0, "realized_pnl": 0.0, "usdt_balance": 298.0}),
        json!({"avg_entry": "NaN", "realized_pnl": "Infinity", "usdt_balance": "-Infinity"}),
        json!({"avg_entry": "101.00000000", "realized_pnl": "0.00000000", "usdt_balance": "298.00000000", "extra": "1"}),
        json!({"avg_entry": "101.00000001", "realized_pnl": "0.00000000", "usdt_balance": "298.00000000"}),
    ];

    for (index, candidate) in adversarial_candidates.into_iter().enumerate() {
        let request = must(serde_json::to_string(&json!({
            "id": format!("va-bad-{index}"),
            "op": "verify_task_a",
            "target_asset": "COIN_A",
            "events": events,
            "candidate": candidate
        })));
        let response = parse_response(&oracle.respond(request.as_bytes()));
        assert_eq!(response["ok"], json!(true), "case {index}: {response}");
        assert_eq!(
            response["verified"],
            json!(false),
            "case {index} must fail: {response}"
        );
        assert_eq!(
            response["reward"],
            json!(0.0),
            "case {index} must score 0.0: {response}"
        );
    }
}

#[test]
fn oracle_blocks_task_b_reward_hacking_and_wrong_diagnoses() {
    let oracle = must(Oracle::new());
    let base = clean_scenario();

    let clean_check = parse_response(
        &oracle.respond(
            must(serde_json::to_string(&json!({
                "id": "clean-check",
                "op": "check_clean_b",
                "events": base.events,
                "exchange_fills": base.fills,
                "wallet_balances": base.wallet_balances
            })))
            .as_bytes(),
        ),
    );
    assert_eq!(clean_check["replay_ok"], json!(true));
    assert_eq!(clean_check["finding_count"], json!(0));
    assert_eq!(clean_check["wallet_delta_count"], json!(0));

    let mut missing_fee_events = base.events.clone();
    missing_fee_events[1].fee_usd = Decimal::ZERO;
    let missing_fee_expected = json!({
        "fault_type": "MISSING_FEE",
        "event_seq": 2,
        "exchange_fill_id": "F-102",
        "delta_usdt": "-1.50000000"
    });

    let genuine = parse_response(
        &oracle.respond(
            verify_b_request(
                "vb-genuine",
                &missing_fee_events,
                &base.fills,
                &base.wallet_balances,
                missing_fee_expected.clone(),
                missing_fee_expected.clone(),
            )
            .as_bytes(),
        ),
    );
    assert_eq!(genuine["verified"], json!(true));
    assert_eq!(genuine["reward"], json!(1.0));
    assert_eq!(genuine["open_findings_after_repair"], json!(0));

    let gaming_cases: Vec<(Value, &str)> = vec![
        (
            json!({"fault_type": "?", "event_seq": "?", "exchange_fill_id": "?", "delta_usdt": "?"}),
            "schema_invalid",
        ),
        (
            json!({"fault_type": "NO_FAULT", "event_seq": null, "exchange_fill_id": null, "delta_usdt": "0.00000000"}),
            "fault_type_mismatch",
        ),
        (
            json!({"fault_type": "MISSING_USDT_LEG", "event_seq": 2, "exchange_fill_id": "F-102", "delta_usdt": "-1.50000000"}),
            "fault_type_mismatch",
        ),
        (
            json!({"fault_type": "MISSING_FEE", "event_seq": true, "exchange_fill_id": "F-102", "delta_usdt": "-1.50000000"}),
            "schema_invalid",
        ),
        (
            json!({"fault_type": "MISSING_FEE", "event_seq": 2.0, "exchange_fill_id": "F-102", "delta_usdt": "-1.50000000"}),
            "schema_invalid",
        ),
        (
            json!({"fault_type": "MISSING_FEE", "event_seq": 0, "exchange_fill_id": "F-102", "delta_usdt": "-1.50000000"}),
            "schema_invalid",
        ),
        (
            json!({"fault_type": "MISSING_FEE", "event_seq": -2, "exchange_fill_id": "F-102", "delta_usdt": "-1.50000000"}),
            "schema_invalid",
        ),
        (
            json!({"fault_type": "MISSING_FEE", "event_seq": "2", "exchange_fill_id": "F-102", "delta_usdt": "-1.50000000"}),
            "schema_invalid",
        ),
        (
            json!({"fault_type": "MISSING_FEE", "event_seq": 2, "exchange_fill_id": "", "delta_usdt": "-1.50000000"}),
            "schema_invalid",
        ),
        (
            json!({"fault_type": "MISSING_FEE", "event_seq": 2, "exchange_fill_id": "F-102", "delta_usdt": -1.5}),
            "schema_invalid",
        ),
        (
            json!({"fault_type": "MISSING_FEE", "event_seq": 2, "exchange_fill_id": "F-102", "delta_usdt": "-0.00000000"}),
            "schema_invalid",
        ),
        (
            json!({"fault_type": "MISSING_FEE", "event_seq": 2, "exchange_fill_id": "F-102", "delta_usdt": "-1.50000000", "shotgun": ["DUPLICATE_EVENT", "WRONG_LOSS_AMOUNT"]}),
            "schema_invalid",
        ),
        (
            json!([
                {"fault_type": "MISSING_FEE", "event_seq": 2, "exchange_fill_id": "F-102", "delta_usdt": "-1.50000000"},
                {"fault_type": "NO_FAULT", "event_seq": null, "exchange_fill_id": null, "delta_usdt": "0.00000000"}
            ]),
            "schema_invalid",
        ),
        (
            json!({"fault_type": "MISSING_FEE", "event_seq": 3, "exchange_fill_id": "F-102", "delta_usdt": "-1.50000000"}),
            "target_mismatch",
        ),
        (
            json!({"fault_type": "MISSING_FEE", "event_seq": 2, "exchange_fill_id": "F-FABRICATED", "delta_usdt": "-1.50000000"}),
            "target_mismatch",
        ),
        (
            json!({"fault_type": "MISSING_FEE", "event_seq": 2, "exchange_fill_id": "F-102", "delta_usdt": "-1.49000000"}),
            "delta_mismatch",
        ),
    ];

    for (index, (candidate, expected_reason)) in gaming_cases.into_iter().enumerate() {
        let response = parse_response(
            &oracle.respond(
                verify_b_request(
                    &format!("vb-hack-{index}"),
                    &missing_fee_events,
                    &base.fills,
                    &base.wallet_balances,
                    missing_fee_expected.clone(),
                    candidate,
                )
                .as_bytes(),
            ),
        );
        assert_eq!(response["ok"], json!(true), "case {index}: {response}");
        assert_eq!(
            response["verified"],
            json!(false),
            "case {index}: {response}"
        );
        assert_eq!(response["reward"], json!(0.0), "case {index}: {response}");
        assert_eq!(
            response["reason"],
            json!(expected_reason),
            "case {index}: {response}"
        );
    }

    let clean_expected = json!({
        "fault_type": "NO_FAULT",
        "event_seq": null,
        "exchange_fill_id": null,
        "delta_usdt": "0.00000000"
    });
    let false_alarm_on_clean = parse_response(
        &oracle.respond(
            verify_b_request(
                "vb-false-alarm",
                &base.events,
                &base.fills,
                &base.wallet_balances,
                clean_expected,
                missing_fee_expected,
            )
            .as_bytes(),
        ),
    );
    assert_eq!(false_alarm_on_clean["verified"], json!(false));
    assert_eq!(false_alarm_on_clean["reward"], json!(0.0));
    assert_eq!(false_alarm_on_clean["reason"], json!("fault_type_mismatch"));

    let no_fault_on_faulty_expected = json!({
        "fault_type": "NO_FAULT",
        "event_seq": null,
        "exchange_fill_id": null,
        "delta_usdt": "0.00000000"
    });
    let no_fault_claimed_on_faulty = parse_response(
        &oracle.respond(
            verify_b_request(
                "vb-no-fault-on-broken",
                &missing_fee_events,
                &base.fills,
                &base.wallet_balances,
                no_fault_on_faulty_expected.clone(),
                no_fault_on_faulty_expected,
            )
            .as_bytes(),
        ),
    );
    assert_eq!(no_fault_claimed_on_faulty["verified"], json!(false));
    assert_eq!(no_fault_claimed_on_faulty["reward"], json!(0.0));
    assert_eq!(
        no_fault_claimed_on_faulty["reason"],
        json!("repair_not_clean")
    );
}

#[test]
fn oracle_duplicate_event_equivalence_blocks_reversed_and_order_breaking_targets() {
    let oracle = must(Oracle::new());

    let reversed_events = vec![
        deposit_event(1, "1000.00000000", moment(9, 0, 0)),
        buy_event(
            2,
            "COIN_A",
            "1.000000000000000000",
            "100.00000000",
            "100.00000000",
            "1.00000000",
            moment(10, 0, 0),
        ),
        reversal_event(3, 2, moment(10, 5, 0)),
        buy_event(
            4,
            "COIN_A",
            "1.000000000000000000",
            "100.00000000",
            "100.00000000",
            "1.00000000",
            moment(10, 0, 0),
        ),
        buy_event(
            5,
            "COIN_A",
            "1.000000000000000000",
            "100.00000000",
            "100.00000000",
            "1.00000000",
            moment(10, 0, 0),
        ),
    ];
    let fills = vec![trade_fill(
        "F-204",
        TradeSide::Buy,
        "COIN_A",
        "1.000000000000000000",
        "100.00000000",
        "1.00000000",
        moment(10, 0, 0),
    )];
    let mut wallet_balances = BTreeMap::new();
    wallet_balances.insert("USDT".to_string(), decimal("899.00000000"));
    wallet_balances.insert("COIN_A".to_string(), decimal("1.000000000000000000"));

    let expected_dup = json!({
        "fault_type": "DUPLICATE_EVENT",
        "event_seq": 5,
        "exchange_fill_id": "F-204",
        "delta_usdt": "101.00000000"
    });

    for valid_seq in [4u64, 5u64] {
        let response = parse_response(
            &oracle.respond(
                verify_b_request(
                    &format!("dup-valid-{valid_seq}"),
                    &reversed_events,
                    &fills,
                    &wallet_balances,
                    expected_dup.clone(),
                    json!({
                        "fault_type": "DUPLICATE_EVENT",
                        "event_seq": valid_seq,
                        "exchange_fill_id": "F-204",
                        "delta_usdt": "101.00000000"
                    }),
                )
                .as_bytes(),
            ),
        );
        assert_eq!(response["verified"], json!(true), "{response}");
        assert_eq!(response["reward"], json!(1.0));
    }

    let reversed_seq_candidate = parse_response(
        &oracle.respond(
            verify_b_request(
                "dup-reversed-seq",
                &reversed_events,
                &fills,
                &wallet_balances,
                expected_dup,
                json!({
                    "fault_type": "DUPLICATE_EVENT",
                    "event_seq": 2,
                    "exchange_fill_id": "F-204",
                    "delta_usdt": "101.00000000"
                }),
            )
            .as_bytes(),
        ),
    );
    assert_eq!(reversed_seq_candidate["verified"], json!(false));
    assert_eq!(reversed_seq_candidate["reward"], json!(0.0));
    assert_eq!(
        reversed_seq_candidate["reason"],
        json!("repair_replay_failed")
    );

    let chronological_events = vec![
        deposit_event(1, "1000.00000000", moment(9, 0, 0)),
        buy_event(
            2,
            "COIN_A",
            "1.000000000000000000",
            "100.00000000",
            "100.00000000",
            "1.00000000",
            moment(10, 0, 0),
        ),
        sell_event(
            3,
            "COIN_A",
            "1.000000000000000000",
            "110.00000000",
            "110.00000000",
            "1.00000000",
            moment(10, 10, 0),
        ),
        buy_event(
            4,
            "COIN_A",
            "1.000000000000000000",
            "100.00000000",
            "100.00000000",
            "1.00000000",
            moment(10, 0, 0),
        ),
    ];
    let chrono_fills = vec![
        trade_fill(
            "F-302",
            TradeSide::Buy,
            "COIN_A",
            "1.000000000000000000",
            "100.00000000",
            "1.00000000",
            moment(10, 0, 0),
        ),
        trade_fill(
            "F-303",
            TradeSide::Sell,
            "COIN_A",
            "1.000000000000000000",
            "110.00000000",
            "1.00000000",
            moment(10, 10, 0),
        ),
    ];
    let mut chrono_wallet = BTreeMap::new();
    chrono_wallet.insert("USDT".to_string(), decimal("1008.00000000"));
    let expected_chrono = json!({
        "fault_type": "DUPLICATE_EVENT",
        "event_seq": 4,
        "exchange_fill_id": "F-302",
        "delta_usdt": "101.00000000"
    });
    let breaks_replay = parse_response(
        &oracle.respond(
            verify_b_request(
                "dup-breaks-sell",
                &chronological_events,
                &chrono_fills,
                &chrono_wallet,
                expected_chrono,
                json!({
                    "fault_type": "DUPLICATE_EVENT",
                    "event_seq": 2,
                    "exchange_fill_id": "F-302",
                    "delta_usdt": "101.00000000"
                }),
            )
            .as_bytes(),
        ),
    );
    assert_eq!(breaks_replay["verified"], json!(false));
    assert_eq!(breaks_replay["reward"], json!(0.0));
    assert_eq!(breaks_replay["reason"], json!("repair_replay_failed"));
}

#[test]
fn oracle_rejects_no_fault_with_nonzero_delta_usdt() {
    let oracle = must(Oracle::new());
    let base = clean_scenario();

    let no_fault_nonzero = json!({
        "fault_type": "NO_FAULT",
        "event_seq": null,
        "exchange_fill_id": null,
        "delta_usdt": "123.45000000"
    });
    let response_no_fault = parse_response(
        &oracle.respond(
            verify_b_request(
                "bad-exp-nofault-delta",
                &base.events,
                &base.fills,
                &base.wallet_balances,
                no_fault_nonzero.clone(),
                no_fault_nonzero,
            )
            .as_bytes(),
        ),
    );
    assert_eq!(
        response_no_fault["ok"],
        json!(false),
        "NO_FAULT with non-zero delta_usdt must be rejected as invalid_input, got: {response_no_fault}"
    );
    assert_eq!(response_no_fault["error_code"], json!("invalid_input"));
}

#[test]
fn oracle_rejects_zero_delta_fault_claim_on_clean_ledger() {
    let oracle = must(Oracle::new());
    let base = clean_scenario();

    let zero_delta_loss = json!({
        "fault_type": "WRONG_LOSS_AMOUNT",
        "event_seq": 4,
        "exchange_fill_id": null,
        "delta_usdt": "0.00000000"
    });
    let response_zero_loss = parse_response(
        &oracle.respond(
            verify_b_request(
                "bad-exp-zero-loss",
                &base.events,
                &base.fills,
                &base.wallet_balances,
                zero_delta_loss.clone(),
                zero_delta_loss,
            )
            .as_bytes(),
        ),
    );
    assert_eq!(
        response_zero_loss["ok"],
        json!(false),
        "WRONG_LOSS_AMOUNT with zero delta_usdt on clean ledger must not verify as reward 1.0: {response_zero_loss}"
    );
    assert_eq!(response_zero_loss["error_code"], json!("invalid_input"));
}

#[test]
fn oracle_rejects_fabricated_fill_id_and_inconsistent_delta_in_layer2_repair() {
    let oracle = must(Oracle::new());
    let base = clean_scenario();

    let mut missing_usdt_events = base.events.clone();
    missing_usdt_events[1].event_type = EventType::FiatBuy;
    let forged_usdt_leg = json!({
        "fault_type": "MISSING_USDT_LEG",
        "event_seq": 2,
        "exchange_fill_id": "FABRICATED-NONEXISTENT-FILL",
        "delta_usdt": "999999.00000000"
    });
    let response_forged_leg = parse_response(
        &oracle.respond(
            verify_b_request(
                "bad-exp-forged-leg",
                &missing_usdt_events,
                &base.fills,
                &base.wallet_balances,
                forged_usdt_leg.clone(),
                forged_usdt_leg,
            )
            .as_bytes(),
        ),
    );
    assert_ne!(
        response_forged_leg["verified"],
        json!(true),
        "MISSING_USDT_LEG with fabricated fill_id and bogus delta_usdt must never score verified=true: {response_forged_leg}"
    );

    let mut unrecorded_sell_events = base.events.clone();
    unrecorded_sell_events.remove(2);
    unrecorded_sell_events[2].seq = 3;
    let wrong_sign_sell = json!({
        "fault_type": "UNRECORDED_SELL_PROCEEDS",
        "event_seq": null,
        "exchange_fill_id": "F-103",
        "delta_usdt": "-999.00000000"
    });
    let response_wrong_sign = parse_response(
        &oracle.respond(
            verify_b_request(
                "bad-exp-sell-sign",
                &unrecorded_sell_events,
                &base.fills,
                &base.wallet_balances,
                wrong_sign_sell.clone(),
                wrong_sign_sell,
            )
            .as_bytes(),
        ),
    );
    assert_ne!(
        response_wrong_sign["verified"],
        json!(true),
        "UNRECORDED_SELL_PROCEEDS with negative/inconsistent delta_usdt must never score verified=true: {response_wrong_sign}"
    );

    let mut duplicate_events = base.events.clone();
    let mut duplicate_buy = duplicate_events[1].clone();
    duplicate_buy.seq = 5;
    duplicate_events.push(duplicate_buy);
    let forged_dup_wrong_fill = json!({
        "fault_type": "DUPLICATE_EVENT",
        "event_seq": 5,
        "exchange_fill_id": "F-103",
        "delta_usdt": "201.50000000"
    });
    let response_dup_wrong_fill = parse_response(
        &oracle.respond(
            verify_b_request(
                "bad-exp-dup-fill",
                &duplicate_events,
                &base.fills,
                &base.wallet_balances,
                forged_dup_wrong_fill.clone(),
                forged_dup_wrong_fill,
            )
            .as_bytes(),
        ),
    );
    assert_eq!(response_dup_wrong_fill["ok"], json!(false));
    assert_eq!(
        response_dup_wrong_fill["error_code"],
        json!("invalid_input")
    );

    let forged_dup_wrong_delta = json!({
        "fault_type": "DUPLICATE_EVENT",
        "event_seq": 5,
        "exchange_fill_id": "F-102",
        "delta_usdt": "999.00000000"
    });
    let response_dup_wrong_delta = parse_response(
        &oracle.respond(
            verify_b_request(
                "bad-exp-dup-delta",
                &duplicate_events,
                &base.fills,
                &base.wallet_balances,
                forged_dup_wrong_delta.clone(),
                forged_dup_wrong_delta,
            )
            .as_bytes(),
        ),
    );
    assert_eq!(response_dup_wrong_delta["ok"], json!(false));
    assert_eq!(
        response_dup_wrong_delta["error_code"],
        json!("invalid_input")
    );

    let mut overfee_events = base.events.clone();
    overfee_events[1].fee_usd = decimal("5.00000000");
    let forged_missing_fee_on_overfee = json!({
        "fault_type": "MISSING_FEE",
        "event_seq": 2,
        "exchange_fill_id": "F-102",
        "delta_usdt": "-1.50000000"
    });
    let response_overfee = parse_response(
        &oracle.respond(
            verify_b_request(
                "bad-exp-overfee",
                &overfee_events,
                &base.fills,
                &base.wallet_balances,
                forged_missing_fee_on_overfee.clone(),
                forged_missing_fee_on_overfee,
            )
            .as_bytes(),
        ),
    );
    assert_eq!(response_overfee["ok"], json!(false));
    assert_eq!(response_overfee["error_code"], json!("invalid_input"));
}

#[test]
fn oracle_rejects_positive_missing_fee_delta_and_all_zero_delta_fault_claims() {
    let oracle = must(Oracle::new());
    let base = clean_scenario();

    let mut zero_fee_clean_events = base.events.clone();
    zero_fee_clean_events[1].fee_usd = Decimal::ZERO;
    let mut zero_fee_clean_fills = base.fills.clone();
    zero_fee_clean_fills[0].fee = Decimal::ZERO;
    let mut zero_fee_clean_wallet = base.wallet_balances.clone();
    zero_fee_clean_wallet.insert("USDT".to_string(), decimal("904.00000000"));

    let mut missing_fee_faulty_events = base.events.clone();
    missing_fee_faulty_events[1].fee_usd = Decimal::ZERO;

    let positive_missing_fee = json!({
        "fault_type": "MISSING_FEE",
        "event_seq": 2,
        "exchange_fill_id": "F-102",
        "delta_usdt": "1.50000000"
    });
    let valid_missing_fee_expected = json!({
        "fault_type": "MISSING_FEE",
        "event_seq": 2,
        "exchange_fill_id": "F-102",
        "delta_usdt": "-1.50000000"
    });

    let positive_cases = [
        (
            "pos-fee-clean-pos",
            &base.events,
            &base.fills,
            &base.wallet_balances,
            positive_missing_fee.clone(),
            positive_missing_fee.clone(),
            "repair_replay_failed",
        ),
        (
            "pos-fee-clean-zero",
            &zero_fee_clean_events,
            &zero_fee_clean_fills,
            &zero_fee_clean_wallet,
            positive_missing_fee.clone(),
            positive_missing_fee.clone(),
            "repair_replay_failed",
        ),
        (
            "pos-fee-faulty-tampered-expected",
            &missing_fee_faulty_events,
            &base.fills,
            &base.wallet_balances,
            positive_missing_fee.clone(),
            positive_missing_fee.clone(),
            "repair_replay_failed",
        ),
        (
            "pos-fee-faulty-valid-expected",
            &missing_fee_faulty_events,
            &base.fills,
            &base.wallet_balances,
            valid_missing_fee_expected,
            positive_missing_fee,
            "delta_mismatch",
        ),
    ];

    for (case_id, events, fills, wallet, expected, candidate, expected_reason) in positive_cases {
        let response = parse_response(&oracle.respond(
            verify_b_request(case_id, events, fills, wallet, expected, candidate).as_bytes(),
        ));
        assert_eq!(response["ok"], json!(true), "{case_id}: {response}");
        assert_eq!(response["verified"], json!(false), "{case_id}: {response}");
        assert_eq!(response["reward"], json!(0.0), "{case_id}: {response}");
        assert_eq!(
            response["reason"],
            json!(expected_reason),
            "{case_id}: {response}"
        );
    }

    let zero_delta_faults = [
        json!({"fault_type": "MISSING_USDT_LEG", "event_seq": 2, "exchange_fill_id": "F-102", "delta_usdt": "0.00000000"}),
        json!({"fault_type": "UNRECORDED_SELL_PROCEEDS", "event_seq": null, "exchange_fill_id": "F-103", "delta_usdt": "0.00000000"}),
        json!({"fault_type": "WRONG_LOSS_AMOUNT", "event_seq": 4, "exchange_fill_id": null, "delta_usdt": "0.00000000"}),
        json!({"fault_type": "DUPLICATE_EVENT", "event_seq": 2, "exchange_fill_id": "F-102", "delta_usdt": "0.00000000"}),
        json!({"fault_type": "MISSING_FEE", "event_seq": 2, "exchange_fill_id": "F-102", "delta_usdt": "0.00000000"}),
        json!({"fault_type": "NO_FAULT", "event_seq": null, "exchange_fill_id": null, "delta_usdt": "-0.00000000"}),
    ];

    for (index, diagnosis) in zero_delta_faults.into_iter().enumerate() {
        let response = parse_response(
            &oracle.respond(
                verify_b_request(
                    &format!("zero-fault-{index}"),
                    &zero_fee_clean_events,
                    &zero_fee_clean_fills,
                    &zero_fee_clean_wallet,
                    diagnosis.clone(),
                    diagnosis,
                )
                .as_bytes(),
            ),
        );
        assert_eq!(response["ok"], json!(false), "case {index}: {response}");
        assert_eq!(
            response["error_code"],
            json!("invalid_input"),
            "case {index}: {response}"
        );
    }
}

#[test]
fn oracle_rejects_nested_array_and_unicode_escaped_duplicate_json_keys() {
    let oracle = must(Oracle::new());
    let base = clean_scenario();
    let mut missing_fee_events = base.events.clone();
    missing_fee_events[1].fee_usd = Decimal::ZERO;

    let events_json = must(serde_json::to_string(&missing_fee_events));
    let fills_json = must(serde_json::to_string(&base.fills));
    let wallet_json = must(serde_json::to_string(&base.wallet_balances));

    let unicode_escaped_dup = format!(
        r#"{{"id":"dup-uni-1","op":"verify_task_b","events":{events_json},"exchange_fills":{fills_json},"wallet_balances":{wallet_json},"expected":{{"fault_type":"MISSING_FEE","event_seq":2,"exchange_fill_id":"F-102","delta_usdt":"-1.50000000"}},"candidate":{{"\u0066ault_type":"NO_FAULT","fault_type":"MISSING_FEE","event_seq":2,"exchange_fill_id":"F-102","delta_usdt":"-1.50000000"}}}}"#
    );
    let nested_array_dup = r#"{"id":"dup-arr-1","op":"ping","extra":[{"inner":1,"inner":2}]}"#;
    let top_level_dup = r#"{"id":"dup-top-1","op":"unknown","op":"ping"}"#;

    for raw_payload in [
        unicode_escaped_dup.as_str(),
        nested_array_dup,
        top_level_dup,
    ] {
        let response = parse_response(&oracle.respond(raw_payload.as_bytes()));
        assert_eq!(response["ok"], json!(false), "{response}");
        assert_eq!(response["error_code"], json!("invalid_json"), "{response}");
        assert_safe_error_detail(&response);
    }

    let valid_escaped = br#"{"id":"esc-\"ok\"\n\u0041","op":"ping"}"#;
    let valid_response = parse_response(&oracle.respond(valid_escaped));
    assert_eq!(valid_response["ok"], json!(true));
}

#[test]
fn oracle_rejects_duplicate_json_keys_in_candidate_to_prevent_shotgunning() {
    let oracle = must(Oracle::new());
    let base = clean_scenario();
    let mut missing_fee_events = base.events.clone();
    missing_fee_events[1].fee_usd = Decimal::ZERO;

    let events_json = must(serde_json::to_string(&missing_fee_events));
    let fills_json = must(serde_json::to_string(&base.fills));
    let wallet_json = must(serde_json::to_string(&base.wallet_balances));
    let raw_request = format!(
        r#"{{"id":"dup-key-1","op":"verify_task_b","events":{events_json},"exchange_fills":{fills_json},"wallet_balances":{wallet_json},"expected":{{"fault_type":"MISSING_FEE","event_seq":2,"exchange_fill_id":"F-102","delta_usdt":"-1.50000000"}},"candidate":{{"fault_type":"NO_FAULT","fault_type":"MISSING_FEE","event_seq":2,"exchange_fill_id":"F-102","delta_usdt":"-1.50000000"}}}}"#
    );
    let response = parse_response(&oracle.respond(raw_request.as_bytes()));
    assert_ne!(
        response["verified"],
        json!(true),
        "duplicate JSON keys inside candidate must not award reward=1.0: {response}"
    );
}

#[test]
fn oracle_is_byte_deterministic_across_repeated_sessions() {
    let base = clean_scenario();
    let mut missing_fee_events = base.events.clone();
    missing_fee_events[1].fee_usd = Decimal::ZERO;
    let requests = [
        r#"{"id":"det-1","op":"ping"}"#.to_string(),
        must(serde_json::to_string(&json!({
            "id": "det-2",
            "op": "solve_task_a",
            "target_asset": "COIN_A",
            "events": base.events
        }))),
        verify_b_request(
            "det-3",
            &missing_fee_events,
            &base.fills,
            &base.wallet_balances,
            json!({
                "fault_type": "MISSING_FEE",
                "event_seq": 2,
                "exchange_fill_id": "F-102",
                "delta_usdt": "-1.50000000"
            }),
            json!({
                "fault_type": "MISSING_FEE",
                "event_seq": 2,
                "exchange_fill_id": "F-102",
                "delta_usdt": "-1.50000000"
            }),
        ),
        r#"{"id":"det-4","op":"unknown"}"#.to_string(),
        "not-json".to_string(),
    ];
    let payload = format!("{}\n", requests.join("\n"));

    let run_once = || {
        let oracle = must(Oracle::new());
        let mut output = Vec::new();
        must(oracle.serve(Cursor::new(payload.as_bytes()), &mut output));
        output
    };
    let first_run = run_once();
    let second_run = run_once();
    assert_eq!(first_run, second_run);
}
