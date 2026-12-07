use std::sync::Arc;

use chrono::{TimeZone, Utc};
use ledger_app::{
    current_state, health, record_event, AppError, EventDraft, InMemoryLedgerStore, LedgerStore,
    SaltSource, SystemClock,
};
use ledger_core::EventType;
use ledger_hash::Hash;
use rust_decimal::Decimal;

struct ExhaustedSaltSource;

impl SaltSource for ExhaustedSaltSource {
    fn next_salt(&self) -> Result<Hash, AppError> {
        Err(AppError::Randomness("sumber acak habis".to_string()))
    }
}

fn deposit() -> EventDraft {
    EventDraft {
        event_type: EventType::Deposit,
        asset: None,
        quantity: None,
        price_usd: None,
        amount_usd: Decimal::from(10),
        fee_usd: Decimal::ZERO,
        note: None,
        reverses_seq: None,
        occurred_at: Utc
            .with_ymd_and_hms(2026, 1, 1, 0, 0, 0)
            .single()
            .unwrap_or_else(|| panic!("tanggal dasar tidak sah")),
        source: "manual".to_string(),
        to_asset: None,
        to_quantity: None,
    }
}

#[tokio::test]
async fn failing_salt_source_is_a_randomness_error_and_stores_nothing() {
    let store = InMemoryLedgerStore::default();

    let result = record_event(&store, &SystemClock, &ExhaustedSaltSource, deposit()).await;

    assert!(
        matches!(&result, Err(AppError::Randomness(reason)) if reason == "sumber acak habis"),
        "{result:?}"
    );
    assert!(store.load_all().await.unwrap().is_empty());
}

#[tokio::test]
async fn poisoned_in_memory_store_reports_a_store_error() {
    let store = Arc::new(InMemoryLedgerStore::default());
    let panicking_store = Arc::clone(&store);
    let crashed = tokio::spawn(async move {
        panicking_store
            .append_with(|_| panic!("penulis berhenti di tengah"))
            .await
    })
    .await;
    assert!(crashed.is_err());

    assert!(matches!(store.load_all().await, Err(AppError::Store(_))));
    assert!(matches!(health(&*store).await, Err(AppError::Store(_))));
    assert!(matches!(
        current_state(&*store).await,
        Err(AppError::Store(_))
    ));
}
