#![allow(dead_code)]

use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::atomic::{AtomicU8, Ordering};

use chrono::{DateTime, NaiveDate, TimeZone, Utc};
use ledger_app::{
    daily_close_hour, record_event, update_settings, AppError, Clock, EventDraft, HourlyClose,
    InMemoryLedgerStore, InMemoryPriceStore, InMemorySettingsStore, PriceStore, SaltSource,
    Settings,
};
use ledger_core::EventType;
use ledger_hash::Hash;
use rust_decimal::Decimal;

pub struct FixedClock(pub DateTime<Utc>);

impl Clock for FixedClock {
    fn now(&self) -> DateTime<Utc> {
        self.0
    }
}

#[derive(Default)]
pub struct CounterSalt(AtomicU8);

impl SaltSource for CounterSalt {
    fn next_salt(&self) -> Result<Hash, AppError> {
        Ok([self.0.fetch_add(1, Ordering::SeqCst).wrapping_add(1); 32])
    }
}

pub fn decimal(text: &str) -> Decimal {
    Decimal::from_str(text).unwrap_or_else(|error| panic!("{error:?}"))
}

pub fn date(month: u32, day_of_month: u32) -> NaiveDate {
    NaiveDate::from_ymd_opt(2026, month, day_of_month).unwrap_or_else(|| panic!("nilai kosong"))
}

pub fn june(day_of_month: u32) -> NaiveDate {
    date(6, day_of_month)
}

pub fn at_hour(day: NaiveDate, hour: u32) -> DateTime<Utc> {
    Utc.from_utc_datetime(
        &day.and_hms_opt(hour, 0, 0)
            .unwrap_or_else(|| panic!("nilai kosong")),
    )
}

pub fn now() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 6, 28, 12, 30, 0)
        .single()
        .unwrap_or_else(|| panic!("nilai kosong"))
}

pub fn clock() -> FixedClock {
    FixedClock(now())
}

pub fn draft(
    event_type: EventType,
    asset: Option<&str>,
    quantity: Option<&str>,
    price: Option<&str>,
    amount: &str,
    fee: &str,
    day: NaiveDate,
) -> EventDraft {
    EventDraft {
        event_type,
        asset: asset.map(str::to_string),
        quantity: quantity.map(decimal),
        price_usd: price.map(decimal),
        amount_usd: decimal(amount),
        fee_usd: decimal(fee),
        note: matches!(
            event_type,
            EventType::Profit | EventType::Loss | EventType::Airdrop | EventType::CoinLoss
        )
        .then(|| "catatan uji".to_string()),
        reverses_seq: None,
        occurred_at: at_hour(day, 12),
        source: "manual".to_string(),
        to_asset: None,
        to_quantity: None,
    }
}

pub fn deposit(amount: &str, day: NaiveDate) -> EventDraft {
    draft(EventType::Deposit, None, None, None, amount, "0", day)
}

pub fn withdraw(amount: &str, day: NaiveDate) -> EventDraft {
    draft(EventType::Withdraw, None, None, None, amount, "0", day)
}

pub fn trade(
    event_type: EventType,
    asset: &str,
    quantity: &str,
    price: &str,
    fee: &str,
    day: NaiveDate,
) -> EventDraft {
    let amount = (decimal(quantity) * decimal(price)).to_string();
    draft(
        event_type,
        Some(asset),
        Some(quantity),
        Some(price),
        &amount,
        fee,
        day,
    )
}

pub fn buy(asset: &str, quantity: &str, price: &str, day: NaiveDate) -> EventDraft {
    trade(EventType::Buy, asset, quantity, price, "0", day)
}

pub fn sell(asset: &str, quantity: &str, price: &str, day: NaiveDate) -> EventDraft {
    trade(EventType::Sell, asset, quantity, price, "0", day)
}

pub async fn ledger_with(drafts: Vec<EventDraft>) -> InMemoryLedgerStore {
    let store = InMemoryLedgerStore::default();
    let salt = CounterSalt::default();
    for draft in drafts {
        record_event(&store, &clock(), &salt, draft)
            .await
            .unwrap_or_else(|error| panic!("{error:?}"));
    }
    store
}

pub async fn seed_hourly(
    prices: &InMemoryPriceStore,
    asset: &str,
    closes: &[(DateTime<Utc>, &str)],
) {
    let closes: Vec<HourlyClose> = closes
        .iter()
        .map(|(hour_start, close)| HourlyClose {
            hour_start: *hour_start,
            close: decimal(close),
        })
        .collect();
    prices
        .insert_closes(asset, "binance", &closes)
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
}

pub async fn seed_daily(prices: &InMemoryPriceStore, asset: &str, closes: &[(NaiveDate, String)]) {
    let closes: Vec<HourlyClose> = closes
        .iter()
        .map(|(day, close)| HourlyClose {
            hour_start: daily_close_hour(*day),
            close: decimal(close),
        })
        .collect();
    prices
        .insert_closes(asset, "binance", &closes)
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
}

pub async fn seed_daily_range(
    prices: &InMemoryPriceStore,
    asset: &str,
    first: NaiveDate,
    last: NaiveDate,
    close_on: impl Fn(NaiveDate) -> Option<String>,
) {
    let closes: Vec<(NaiveDate, String)> = first
        .iter_days()
        .take_while(|day| *day <= last)
        .filter_map(|day| close_on(day).map(|close| (day, close)))
        .collect();
    seed_daily(prices, asset, &closes).await;
}

pub async fn settings_with(
    benchmark: &str,
    targets: &[(&str, &str)],
    coin_ids: &[(&str, &str)],
) -> InMemorySettingsStore {
    let store = InMemorySettingsStore::default();
    let settings = Settings {
        benchmark_asset: benchmark.to_string(),
        target_allocation: targets
            .iter()
            .map(|(asset, weight)| ((*asset).to_string(), decimal(weight)))
            .collect::<BTreeMap<_, _>>(),
        coin_ids: coin_ids
            .iter()
            .map(|(asset, id)| ((*asset).to_string(), (*id).to_string()))
            .collect(),
        ..Settings::default()
    };
    update_settings(&store, &settings)
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    store
}

pub fn assert_near(actual: f64, expected: f64) {
    assert!(
        (actual - expected).abs() <= 1e-9 * expected.abs().max(1.0),
        "actual {actual} differs from expected {expected}"
    );
}

pub fn assert_decimal_near(actual: Decimal, expected: Decimal) {
    assert!(
        (actual - expected).abs() <= decimal("0.000000001"),
        "actual {actual} differs from expected {expected}"
    );
}
