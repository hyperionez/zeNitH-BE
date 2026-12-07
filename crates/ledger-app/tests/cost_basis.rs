use std::str::FromStr;
use std::sync::atomic::{AtomicU8, Ordering};

use chrono::{DateTime, TimeZone, Utc};
use ledger_app::{
    cost_basis_history, record_event, reverse_event, AppError, Clock, CostBasisPoint, EventDraft,
    InMemoryLedgerStore, SaltSource, SwapRole,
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
        to_asset: None,
        to_quantity: None,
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
        to_asset: None,
        to_quantity: None,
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
        swap_role: None,
        counter_asset: None,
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

#[tokio::test]
async fn swap_records_both_legs_with_half_even_prices_and_reversal_omits_both() {
    let first_swap = EventDraft {
        event_type: EventType::Swap,
        asset: Some("ETH".to_string()),
        quantity: Some(decimal("2")),
        price_usd: None,
        amount_usd: decimal("100.00000001"),
        fee_usd: Decimal::ZERO,
        note: None,
        reverses_seq: None,
        occurred_at: noon(3),
        source: "manual".to_string(),
        to_asset: Some("BTC".to_string()),
        to_quantity: Some(decimal("2")),
    };
    let second_swap = EventDraft {
        event_type: EventType::Swap,
        asset: Some("ETH".to_string()),
        quantity: Some(decimal("2")),
        price_usd: None,
        amount_usd: decimal("100.00000003"),
        fee_usd: decimal("1"),
        note: None,
        reverses_seq: None,
        occurred_at: noon(4),
        source: "manual".to_string(),
        to_asset: Some("BTC".to_string()),
        to_quantity: Some(decimal("0.07")),
    };
    let store = ledger_with(vec![
        deposit("10000", 1),
        trade(EventType::Buy, "ETH", "4", "40", 2),
        first_swap,
        second_swap,
    ])
    .await;

    let eth_history = cost_basis_history(&store, "ETH").await.unwrap();
    assert_eq!(eth_history.len(), 3);
    assert_eq!(
        eth_history[1],
        CostBasisPoint {
            seq: 3,
            occurred_at: noon(3),
            event_type: EventType::Swap,
            quantity: decimal("2"),
            price_usd: Some(decimal("50.00000000")),
            held_quantity: decimal("2"),
            average_cost: Some(decimal("40")),
            swap_role: Some(SwapRole::Outgoing),
            counter_asset: Some("BTC".to_string()),
        }
    );
    assert_eq!(
        eth_history[2],
        CostBasisPoint {
            seq: 4,
            occurred_at: noon(4),
            event_type: EventType::Swap,
            quantity: decimal("2"),
            price_usd: Some(decimal("50.00000002")),
            held_quantity: Decimal::ZERO,
            average_cost: None,
            swap_role: Some(SwapRole::Outgoing),
            counter_asset: Some("BTC".to_string()),
        }
    );

    let btc_history = cost_basis_history(&store, "BTC").await.unwrap();
    assert_eq!(btc_history.len(), 2);
    assert_eq!(
        btc_history[0],
        CostBasisPoint {
            seq: 3,
            occurred_at: noon(3),
            event_type: EventType::Swap,
            quantity: decimal("2"),
            price_usd: Some(decimal("50.00000000")),
            held_quantity: decimal("2"),
            average_cost: Some(decimal("100.00000001") / decimal("2")),
            swap_role: Some(SwapRole::Incoming),
            counter_asset: Some("ETH".to_string()),
        }
    );
    assert_eq!(btc_history[1].seq, 4);
    assert_eq!(btc_history[1].event_type, EventType::Swap);
    assert_eq!(btc_history[1].quantity, decimal("0.07"));
    assert_eq!(btc_history[1].price_usd, Some(decimal("1414.28571471")));
    assert_eq!(btc_history[1].held_quantity, decimal("2.07"));
    assert_eq!(btc_history[1].swap_role, Some(SwapRole::Incoming));
    assert_eq!(btc_history[1].counter_asset.as_deref(), Some("ETH"));

    reverse_event(
        &store,
        &FixedClock(noon(28)),
        &CounterSalt(AtomicU8::new(50)),
        4,
        "swap dibatalkan".to_string(),
        noon(5),
        "manual".to_string(),
    )
    .await
    .unwrap();

    assert_eq!(cost_basis_history(&store, "ETH").await.unwrap().len(), 2);
    assert_eq!(cost_basis_history(&store, "BTC").await.unwrap().len(), 1);
}
