use std::str::FromStr;
use std::sync::atomic::{AtomicU8, Ordering};

use chrono::{DateTime, TimeZone, Utc};
use ledger_app::{
    cost_basis_history, record_event, reverse_event, AppError, Clock, CostBasisPoint, EventDraft,
    InMemoryLedgerStore, SaltSource,
};
use ledger_core::EventType;
use ledger_hash::Hash;
use rust_decimal::Decimal;

struct FixedClock(DateTime<Utc>);

impl Clock for FixedClock {
    fn now(&self) -> DateTime<Utc> {
        self.0
    }
}

#[derive(Default)]
struct CounterSalt(AtomicU8);

impl SaltSource for CounterSalt {
    fn next_salt(&self) -> Result<Hash, AppError> {
        Ok([self.0.fetch_add(1, Ordering::SeqCst).wrapping_add(1); 32])
    }
}

fn decimal(text: &str) -> Decimal {
    Decimal::from_str(text).unwrap_or_else(|error| panic!("{error:?}"))
}

fn noon(day_of_month: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 6, day_of_month, 12, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("nilai kosong"))
}

fn deposit(amount: &str, day_of_month: u32) -> EventDraft {
    EventDraft {
        event_type: EventType::Deposit,
        asset: None,
        quantity: None,
        price_usd: None,
        amount_usd: decimal(amount),
        fee_usd: Decimal::ZERO,
        note: None,
        reverses_seq: None,
        occurred_at: noon(day_of_month),
        source: "manual".to_string(),
    }
}

fn trade(
    event_type: EventType,
    asset: &str,
    quantity: &str,
    price: &str,
    day_of_month: u32,
) -> EventDraft {
    let quantity = decimal(quantity);
    let price = decimal(price);
    EventDraft {
        event_type,
        asset: Some(asset.to_string()),
        quantity: Some(quantity),
        price_usd: Some(price),
        amount_usd: quantity * price,
        fee_usd: Decimal::ZERO,
        note: None,
        reverses_seq: None,
        occurred_at: noon(day_of_month),
        source: "manual".to_string(),
    }
}

async fn ledger_with(drafts: Vec<EventDraft>) -> InMemoryLedgerStore {
    let store = InMemoryLedgerStore::default();
    let salt = CounterSalt::default();
    for draft in drafts {
        record_event(&store, &FixedClock(noon(28)), &salt, draft)
            .await
            .unwrap_or_else(|error| panic!("{error:?}"));
    }
    store
}

fn point(
    seq: u64,
    day_of_month: u32,
    event_type: EventType,
    quantity: &str,
    price: &str,
    held: &str,
    average_cost: Option<&str>,
) -> CostBasisPoint {
    CostBasisPoint {
        seq,
        occurred_at: noon(day_of_month),
        event_type,
        quantity: decimal(quantity),
        price_usd: Some(decimal(price)),
        held_quantity: decimal(held),
        average_cost: average_cost.map(decimal),
    }
}

#[tokio::test]
async fn average_cost_steps_after_each_trade_of_the_asset_only() {
    let store = ledger_with(vec![
        deposit("10000", 1),
        trade(EventType::Buy, "SOL", "10", "100", 2),
        trade(EventType::Buy, "ETH", "1", "2000", 3),
        trade(EventType::Buy, "SOL", "10", "200", 4),
        trade(EventType::Sell, "SOL", "5", "300", 5),
        trade(EventType::Sell, "SOL", "15", "250", 6),
    ])
    .await;

    let history = cost_basis_history(&store, "SOL")
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));

    assert_eq!(
        history,
        vec![
            point(2, 2, EventType::Buy, "10", "100", "10", Some("100")),
            point(4, 4, EventType::Buy, "10", "200", "20", Some("150")),
            point(5, 5, EventType::Sell, "5", "300", "15", Some("150")),
            point(6, 6, EventType::Sell, "15", "250", "0", None),
        ]
    );
}

#[tokio::test]
async fn a_reversed_buy_leaves_neither_a_marker_nor_its_cost() {
    let store = ledger_with(vec![
        deposit("10000", 1),
        trade(EventType::Buy, "SOL", "10", "100", 2),
        trade(EventType::Buy, "SOL", "10", "300", 3),
    ])
    .await;
    reverse_event(
        &store,
        &FixedClock(noon(28)),
        &CounterSalt(AtomicU8::new(50)),
        3,
        "salah input".to_string(),
        noon(4),
        "manual".to_string(),
    )
    .await
    .unwrap_or_else(|error| panic!("{error:?}"));

    let history = cost_basis_history(&store, "SOL")
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));

    assert_eq!(
        history,
        vec![point(2, 2, EventType::Buy, "10", "100", "10", Some("100"))]
    );
}

#[tokio::test]
async fn an_invalid_symbol_is_rejected_before_loading() {
    let store = ledger_with(vec![]).await;

    let result = cost_basis_history(&store, "sol usdt").await;

    assert!(
        matches!(result, Err(AppError::InvalidQuery(_))),
        "{result:?}"
    );
}
