use std::collections::BTreeMap;
use std::str::FromStr;

use chrono::{DateTime, Duration, TimeZone, Utc};
use ledger_app::{AccountScope, ExchangeFill, ExchangeId, FillKind, IngestChannel, TradeSide};
use ledger_core::{replay, trade_amount, Event, EventType};
use ledger_rlvr_oracle::Oracle;
use rust_decimal::Decimal;
use serde_json::{json, Value};

pub fn dec(text: &str) -> Decimal {
    Decimal::from_str(text).unwrap_or_else(|error| panic!("invalid decimal {text}: {error}"))
}

pub fn ts(minutes: i64) -> DateTime<Utc> {
    let base = Utc
        .with_ymd_and_hms(2026, 3, 1, 0, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("invalid base timestamp"));
    base + Duration::minutes(minutes)
}

pub fn oracle() -> Oracle {
    Oracle::new().unwrap_or_else(|error| panic!("oracle init failed: {error}"))
}

pub fn send(instance: &Oracle, request: &Value) -> Value {
    let line = serde_json::to_string(request)
        .unwrap_or_else(|error| panic!("request serialization failed: {error}"));
    let raw = instance.respond(line.as_bytes());
    serde_json::from_str(&raw)
        .unwrap_or_else(|error| panic!("invalid response json ({error}): {raw}"))
}

pub fn base_event(seq: u64, event_type: EventType, minutes: i64) -> Event {
    Event {
        seq,
        event_type,
        asset: None,
        quantity: None,
        price_usd: None,
        amount_usd: Decimal::ZERO,
        fee_usd: Decimal::ZERO,
        note: None,
        reverses_seq: None,
        event_id: None,
        occurred_at: Some(ts(minutes)),
        recorded_at: None,
        source: Some("synthetic".to_string()),
        to_asset: None,
        to_quantity: None,
    }
}

pub fn deposit_event(seq: u64, amount: &str, minutes: i64) -> Event {
    let mut event = base_event(seq, EventType::Deposit, minutes);
    event.amount_usd = dec(amount);
    event
}

pub fn trade_event(
    seq: u64,
    event_type: EventType,
    asset: &str,
    quantity: &str,
    price: &str,
    fee: &str,
    minutes: i64,
) -> Event {
    let quantity_dec = dec(quantity);
    let price_dec = dec(price);
    let amount = trade_amount(quantity_dec, price_dec)
        .unwrap_or_else(|| panic!("trade amount overflow for {quantity} * {price}"));
    let mut event = base_event(seq, event_type, minutes);
    event.asset = Some(asset.to_string());
    event.quantity = Some(quantity_dec);
    event.price_usd = Some(price_dec);
    event.amount_usd = amount;
    event.fee_usd = dec(fee);
    event
}

pub fn swap_event(
    seq: u64,
    from: (&str, &str),
    to: (&str, &str),
    amount: &str,
    fee: &str,
    minutes: i64,
) -> Event {
    let mut event = base_event(seq, EventType::Swap, minutes);
    event.asset = Some(from.0.to_string());
    event.quantity = Some(dec(from.1));
    event.to_asset = Some(to.0.to_string());
    event.to_quantity = Some(dec(to.1));
    event.amount_usd = dec(amount);
    event.fee_usd = dec(fee);
    event
}

pub fn loss_event(seq: u64, amount: &str, minutes: i64) -> Event {
    let mut event = base_event(seq, EventType::Loss, minutes);
    event.amount_usd = dec(amount);
    event.note = Some("synthetic loss".to_string());
    event
}

pub fn profit_event(seq: u64, amount: &str, minutes: i64) -> Event {
    let mut event = base_event(seq, EventType::Profit, minutes);
    event.amount_usd = dec(amount);
    event.note = Some("synthetic profit".to_string());
    event
}

pub fn reversal_event(seq: u64, reverses_seq: u64, minutes: i64) -> Event {
    let mut event = base_event(seq, EventType::Reversal, minutes);
    event.reverses_seq = Some(reverses_seq);
    event.note = Some("synthetic reversal".to_string());
    event
}

pub fn deposit_fill(id: &str, amount: &str, minutes: i64) -> ExchangeFill {
    let occurred_at = ts(minutes);
    ExchangeFill {
        id: id.to_string(),
        exchange: ExchangeId::Bybit,
        ingest_channel: IngestChannel::Api,
        account_scope: AccountScope::Unified,
        kind: FillKind::Deposit,
        external_order_id: None,
        external_exec_id: Some(format!("exec-{id}")),
        occurred_at,
        asset: "USDT".to_string(),
        quote_asset: None,
        side: None,
        quantity: dec(amount),
        price_usd: Some(Decimal::ONE),
        amount_usd: Some(dec(amount)),
        fee: Decimal::ZERO,
        fee_asset: None,
        raw: json!({}),
        imported_at: occurred_at,
    }
}

pub fn trade_fill(
    id: &str,
    side: TradeSide,
    asset: &str,
    quantity: &str,
    price: &str,
    fee: &str,
    minutes: i64,
) -> ExchangeFill {
    let quantity_dec = dec(quantity);
    let price_dec = dec(price);
    let amount = trade_amount(quantity_dec, price_dec)
        .unwrap_or_else(|| panic!("trade fill amount overflow for {quantity} * {price}"));
    let fee_dec = dec(fee);
    let occurred_at = ts(minutes);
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
        quantity: quantity_dec,
        price_usd: Some(price_dec),
        amount_usd: Some(amount),
        fee: fee_dec,
        fee_asset: if fee_dec.is_zero() {
            None
        } else {
            Some("USDT".to_string())
        },
        raw: json!({}),
        imported_at: occurred_at,
    }
}

pub fn wallet_from_events(events: &[Event]) -> BTreeMap<String, Decimal> {
    let state = replay(events).unwrap_or_else(|error| panic!("clean replay failed: {error}"));
    let mut balances = BTreeMap::new();
    balances.insert("USDT".to_string(), state.cash);
    for (asset, position) in state.positions {
        if !position.quantity.is_zero() {
            balances.insert(asset, position.quantity);
        }
    }
    balances
}

pub fn renumber_events(events: &mut [Event]) {
    for (index, event) in events.iter_mut().enumerate() {
        event.seq = u64::try_from(index + 1).unwrap_or(u64::MAX);
    }
}

pub fn clean_baseline() -> (Vec<Event>, Vec<ExchangeFill>, BTreeMap<String, Decimal>) {
    let events = vec![
        deposit_event(1, "2000.00000000", 10),
        trade_event(
            2,
            EventType::Buy,
            "COIN_A",
            "5",
            "100.00000000",
            "2.50000000",
            20,
        ),
        trade_event(
            3,
            EventType::Sell,
            "COIN_A",
            "2",
            "120.00000000",
            "1.20000000",
            30,
        ),
        loss_event(4, "40.00000000", 40),
        trade_event(
            5,
            EventType::Buy,
            "COIN_B",
            "4",
            "50.00000000",
            "1.00000000",
            50,
        ),
    ];
    let fills = vec![
        deposit_fill("DEP-1", "2000.00000000", 10),
        trade_fill(
            "F-101",
            TradeSide::Buy,
            "COIN_A",
            "5",
            "100.00000000",
            "2.50000000",
            20,
        ),
        trade_fill(
            "F-102",
            TradeSide::Sell,
            "COIN_A",
            "2",
            "120.00000000",
            "1.20000000",
            30,
        ),
        trade_fill(
            "F-103",
            TradeSide::Buy,
            "COIN_B",
            "4",
            "50.00000000",
            "1.00000000",
            50,
        ),
    ];
    let wallet = wallet_from_events(&events);
    (events, fills, wallet)
}

pub fn diagnosis_json(
    fault_type: &str,
    event_seq: Option<u64>,
    exchange_fill_id: Option<&str>,
    delta_usdt: &str,
) -> Value {
    json!({
        "fault_type": fault_type,
        "event_seq": event_seq,
        "exchange_fill_id": exchange_fill_id,
        "delta_usdt": delta_usdt,
    })
}

pub fn verify_b_request(
    id: &str,
    events: &[Event],
    fills: &[ExchangeFill],
    wallet: &BTreeMap<String, Decimal>,
    expected: Value,
    candidate: Value,
) -> Value {
    json!({
        "id": id,
        "op": "verify_task_b",
        "events": events,
        "exchange_fills": fills,
        "wallet_balances": wallet,
        "expected": expected,
        "candidate": candidate,
    })
}

pub fn check_clean_request(
    id: &str,
    events: &[Event],
    fills: &[ExchangeFill],
    wallet: &BTreeMap<String, Decimal>,
) -> Value {
    json!({
        "id": id,
        "op": "check_clean_b",
        "events": events,
        "exchange_fills": fills,
        "wallet_balances": wallet,
    })
}
