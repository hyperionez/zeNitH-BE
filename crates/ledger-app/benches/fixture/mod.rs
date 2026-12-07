#![allow(dead_code)]

use std::collections::BTreeMap;
use std::error::Error;
use std::time::{Duration as Elapsed, Instant};

use chrono::{DateTime, Duration, NaiveDate, Utc};
use ledger_app::{
    daily_close_hour, AppError, CacheStats, Clock, DailyCloses, HourlyClose, InMemoryLedgerStore,
    LedgerStore, StoredEvent,
};
use ledger_core::{replay, validate_draft_fields, Event, EventType};
use ledger_hash::{canonical_payload, chain_hash, leaf_hash, GENESIS_HASH};
use rust_decimal::{Decimal, RoundingStrategy};
use tokio::runtime::Runtime;
use uuid::Uuid;

pub type BenchResult<T> = Result<T, Box<dyn Error>>;

pub const ASSETS: [(&str, i64); 5] = [
    ("BTC", 30_000),
    ("ETH", 2_000),
    ("SOL", 100),
    ("LINK", 15),
    ("AVAX", 30),
];
pub const HISTORY_DAYS: i64 = 180;
const SEED: u64 = 0x05EE_D36B;
const REVERSAL_ONE_IN: u64 = 20;
const OPENING_DEPOSIT_USD: i64 = 100_000_000;

pub struct FixedClock(pub DateTime<Utc>);

impl Clock for FixedClock {
    fn now(&self) -> DateTime<Utc> {
        self.0
    }
}

pub struct Fixture {
    pub clock: FixedClock,
    pub stored_events: Vec<StoredEvent>,
    pub events: Vec<Event>,
    pub closes: Vec<(String, Vec<HourlyClose>)>,
    pub daily_closes: DailyCloses,
    pub through_day: NaiveDate,
}

struct Generator(u64);

impl Generator {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        self.0 >> 33
    }
}

fn price_on(base: i64, asset_index: usize, day_index: i64) -> Decimal {
    let index = i64::try_from(asset_index).unwrap_or(0);
    let swing = (day_index * 7 + index * 13).rem_euclid(21) - 10;
    Decimal::from(base * (100 + swing)) / Decimal::ONE_HUNDRED
}

fn event_at(seq: u64, event_type: EventType, occurred_at: DateTime<Utc>) -> Event {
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
        event_id: Some(Uuid::from_u128(u128::from(seq))),
        occurred_at: Some(occurred_at),
        recorded_at: Some(occurred_at),
        source: Some("manual".to_string()),
        to_asset: None,
        to_quantity: None,
    }
}

fn synthetic_events(event_count: u64, first_day: NaiveDate) -> BenchResult<Vec<Event>> {
    let mut generator = Generator(SEED);
    let mut held: BTreeMap<&str, Decimal> = BTreeMap::new();
    let first_moment = daily_close_hour(first_day);
    let span_minutes = HISTORY_DAYS * 24 * 60;
    let mut events = Vec::new();
    let mut last_buy: Option<(u64, &str, Decimal)> = None;
    for seq in 1..=event_count {
        let offset = i64::try_from(seq)? * span_minutes / i64::try_from(event_count)?;
        let occurred_at = first_moment + Duration::minutes(offset);
        let day_index = (occurred_at.date_naive() - first_day).num_days();
        if seq == 1 {
            events.push(Event {
                amount_usd: Decimal::from(OPENING_DEPOSIT_USD),
                ..event_at(seq, EventType::Deposit, occurred_at)
            });
            continue;
        }
        if let Some((target, asset, quantity)) = last_buy.take() {
            if generator.next().is_multiple_of(REVERSAL_ONE_IN) {
                held.insert(
                    asset,
                    held.get(asset).copied().unwrap_or_default() - quantity,
                );
                events.push(Event {
                    reverses_seq: Some(target),
                    note: Some("koreksi input".to_string()),
                    ..event_at(seq, EventType::Reversal, occurred_at)
                });
                continue;
            }
        }
        let asset_index = usize::try_from(generator.next() % 5)?;
        let (asset, base) = ASSETS[asset_index];
        let price = price_on(base, asset_index, day_index);
        let holding = held.get(asset).copied().unwrap_or_default();
        let sell_quantity =
            (holding / Decimal::TWO).round_dp_with_strategy(2, RoundingStrategy::ToZero);
        let (event_type, quantity) =
            if generator.next().is_multiple_of(2) && !sell_quantity.is_zero() {
                (EventType::Sell, sell_quantity)
            } else {
                let units = i64::try_from(generator.next() % 500 + 1)?;
                (EventType::Buy, Decimal::new(units, 2))
            };
        let signed = if event_type == EventType::Sell {
            -quantity
        } else {
            last_buy = Some((seq, asset, quantity));
            quantity
        };
        held.insert(asset, holding + signed);
        events.push(Event {
            asset: Some(asset.to_string()),
            quantity: Some(quantity),
            price_usd: Some(price),
            amount_usd: quantity * price,
            fee_usd: Decimal::ONE,
            ..event_at(seq, event_type, occurred_at)
        });
    }
    for event in &events {
        validate_draft_fields(event)?;
    }
    replay(&events)?;
    Ok(events)
}

fn sealed(events: &[Event]) -> BenchResult<Vec<StoredEvent>> {
    let mut previous = GENESIS_HASH;
    let mut stored_events = Vec::with_capacity(events.len());
    for event in events {
        let mut salt = [0xA5_u8; 32];
        salt[..8].copy_from_slice(&event.seq.to_be_bytes());
        let leaf = leaf_hash(&salt, &canonical_payload(event)?);
        previous = chain_hash(&previous, &leaf);
        stored_events.push(StoredEvent {
            event: event.clone(),
            salt,
            leaf_hash: leaf,
            chain_hash: previous,
            hash_version: 1,
        });
    }
    Ok(stored_events)
}

pub fn build(event_count: u64) -> BenchResult<Fixture> {
    let through_day = NaiveDate::from_ymd_opt(2026, 5, 31).ok_or("tanggal")?;
    let first_day = through_day - Duration::days(HISTORY_DAYS);
    let events = synthetic_events(event_count, first_day)?;
    let stored_events = sealed(&events)?;
    let mut closes = Vec::new();
    let mut daily_closes = DailyCloses::new();
    for (asset_index, (asset, base)) in ASSETS.iter().enumerate() {
        let series: BTreeMap<NaiveDate, Decimal> = (first_day - Duration::days(3))
            .iter_days()
            .take_while(|day| *day <= through_day)
            .map(|day| {
                (
                    day,
                    price_on(*base, asset_index, (day - first_day).num_days()),
                )
            })
            .collect();
        closes.push((
            (*asset).to_string(),
            series
                .iter()
                .map(|(day, close)| HourlyClose {
                    hour_start: daily_close_hour(*day),
                    close: *close,
                })
                .collect(),
        ));
        daily_closes.insert((*asset).to_string(), series);
    }
    Ok(Fixture {
        clock: FixedClock(daily_close_hour(through_day) + Duration::hours(6)),
        stored_events,
        events,
        closes,
        daily_closes,
        through_day,
    })
}

pub async fn filled_memory_store(fixture: &Fixture) -> Result<InMemoryLedgerStore, AppError> {
    let store = InMemoryLedgerStore::default();
    for stored_event in &fixture.stored_events {
        let next = stored_event.clone();
        store.append_with(move |_| Ok(next)).await?;
    }
    Ok(store)
}

pub struct Summary {
    pub median: Elapsed,
    pub p95: Elapsed,
}

pub fn sample<T, Run, Pending>(
    runtime: &Runtime,
    iterations: usize,
    mut run: Run,
) -> Result<Summary, AppError>
where
    Run: FnMut() -> Pending,
    Pending: std::future::Future<Output = Result<T, AppError>>,
{
    for _ in 0..5 {
        std::hint::black_box(runtime.block_on(run())?);
    }
    let mut samples = Vec::with_capacity(iterations);
    for _ in 0..iterations {
        let started = Instant::now();
        let output = runtime.block_on(run())?;
        samples.push(started.elapsed());
        std::hint::black_box(output);
    }
    samples.sort();
    let last = samples.len().saturating_sub(1);
    Ok(Summary {
        median: samples.get(samples.len() / 2).copied().unwrap_or_default(),
        p95: samples
            .get(
                (samples.len() * 95)
                    .div_ceil(100)
                    .saturating_sub(1)
                    .min(last),
            )
            .copied()
            .unwrap_or_default(),
    })
}

fn milliseconds(elapsed: Elapsed) -> String {
    format!("{:.3} ms", elapsed.as_secs_f64() * 1000.0)
}

pub fn print_header() {
    println!(
        "{:<34} | {:>6} | {:>15} | {:>15} | {:>15} | {:>8} | {:>11}",
        "scenario",
        "events",
        "uncached_median",
        "cached_median",
        "cached_p95",
        "speedup",
        "hits/misses"
    );
}

pub fn print_row(
    scenario: &str,
    events: u64,
    uncached: &Summary,
    cached: Option<(&Summary, CacheStats)>,
) {
    let (cached_median, cached_p95, speedup, stats) = match cached {
        Some((summary, stats)) => (
            milliseconds(summary.median),
            milliseconds(summary.p95),
            format!(
                "{:.1}x",
                uncached.median.as_secs_f64() / summary.median.as_secs_f64().max(f64::EPSILON)
            ),
            format!("{}/{}", stats.hits, stats.misses),
        ),
        None => ("-".into(), "-".into(), "-".into(), "-".into()),
    };
    println!(
        "{:<34} | {:>6} | {:>15} | {:>15} | {:>15} | {:>8} | {:>11}",
        scenario,
        events,
        milliseconds(uncached.median),
        cached_median,
        cached_p95,
        speedup,
        stats
    );
}
