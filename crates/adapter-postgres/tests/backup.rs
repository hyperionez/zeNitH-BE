use std::collections::BTreeMap;
use std::str::FromStr;

use adapter_postgres::RESTORE_TARGET_NOT_EMPTY;
use chrono::{Duration, TimeZone, Utc};
use ledger_app::{
    record_event, reverse_event, AppError, EventDraft, LedgerExport, LedgerStore, OsSaltSource,
    Settings, SettingsStore, SystemClock, MANUAL_SOURCE,
};
use ledger_core::EventType;
use ledger_hash::HASH_VERSION;
use rust_decimal::Decimal;

mod common;

use common::TestDatabase;

fn decimal(text: &str) -> Decimal {
    Decimal::from_str(text).unwrap_or_else(|error| panic!("{error}"))
}

fn deposit(day: i64) -> EventDraft {
    EventDraft {
        event_type: EventType::Deposit,
        asset: None,
        quantity: None,
        price_usd: None,
        amount_usd: decimal("100.5"),
        fee_usd: Decimal::ZERO,
        note: None,
        reverses_seq: None,
        occurred_at: Utc
            .with_ymd_and_hms(2025, 5, 1, 0, 0, 0)
            .single()
            .unwrap_or_else(|| panic!("waktu tidak sah"))
            + Duration::days(day),
        source: MANUAL_SOURCE.to_string(),
    }
}

fn settings() -> Settings {
    Settings {
        risk_free_rate: decimal("0.03"),
        benchmark_asset: "ETH".to_string(),
        target_allocation: BTreeMap::from([("BTC".to_string(), decimal("0.6"))]),
        backup_target: Some("E:/sinkron".to_string()),
        backup_interval_hours: Some(24),
        coin_ids: BTreeMap::from([
            ("AAA".to_string(), "alpha-token".to_string()),
            ("BTC".to_string(), "bitcoin".to_string()),
        ]),
    }
}

async fn seed(database: &TestDatabase) {
    for day in 0..3 {
        record_event(&database.store, &SystemClock, &OsSaltSource, deposit(day))
            .await
            .unwrap_or_else(|error| panic!("{error}"));
    }
    reverse_event(
        &database.store,
        &SystemClock,
        &OsSaltSource,
        2,
        "salah input".to_string(),
        Utc.with_ymd_and_hms(2025, 6, 1, 0, 0, 0)
            .single()
            .unwrap_or_else(|| panic!("waktu tidak sah")),
        MANUAL_SOURCE.to_string(),
    )
    .await
    .unwrap_or_else(|error| panic!("{error}"));
    database
        .store
        .save_settings(&settings())
        .await
        .unwrap_or_else(|error| panic!("{error}"));
}

#[tokio::test]
async fn export_carries_every_stored_column() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    assert!(database.store.export_events().await.unwrap().is_empty());
    seed(&database).await;
    let exported = database.store.export_events().await.unwrap();
    let loaded = database.store.load_all().await.unwrap();
    assert_eq!(exported.len(), 4);
    for (exported_event, stored_event) in exported.iter().zip(&loaded) {
        assert_eq!(&exported_event.stored_event, stored_event);
        assert_eq!(exported_event.hash_version, HASH_VERSION);
    }
    database.drop_database().await;
}

#[tokio::test]
async fn restore_ledger_copies_events_and_settings() {
    let Some(source) = TestDatabase::create().await else {
        return;
    };
    let Some(target) = TestDatabase::create().await else {
        source.drop_database().await;
        return;
    };
    seed(&source).await;
    let exported = source.store.export_events().await.unwrap();
    target
        .store
        .restore_ledger(&exported, &settings())
        .await
        .unwrap();
    assert_eq!(target.store.export_events().await.unwrap(), exported);
    assert_eq!(target.store.load_settings().await.unwrap(), settings());

    let error = target
        .store
        .restore_ledger(&exported, &settings())
        .await
        .unwrap_err();
    assert!(
        matches!(&error, AppError::Store(message) if message == RESTORE_TARGET_NOT_EMPTY),
        "{error}"
    );
    assert_eq!(target.store.export_events().await.unwrap().len(), 4);

    source.drop_database().await;
    target.drop_database().await;
}

#[tokio::test]
async fn failed_restore_leaves_the_target_untouched() {
    let Some(source) = TestDatabase::create().await else {
        return;
    };
    let Some(target) = TestDatabase::create().await else {
        source.drop_database().await;
        return;
    };
    seed(&source).await;
    let mut exported = source.store.export_events().await.unwrap();
    exported.remove(1);
    assert!(target
        .store
        .restore_ledger(&exported, &settings())
        .await
        .is_err());
    assert!(target.store.export_events().await.unwrap().is_empty());
    assert_eq!(
        target.store.load_settings().await.unwrap(),
        Settings::default()
    );

    let mut invalid_settings = settings();
    invalid_settings.benchmark_asset = "USDT".to_string();
    let exported = source.store.export_events().await.unwrap();
    assert!(target
        .store
        .restore_ledger(&exported, &invalid_settings)
        .await
        .is_err());
    assert!(target.store.export_events().await.unwrap().is_empty());

    source.drop_database().await;
    target.drop_database().await;
}

#[tokio::test]
async fn database_failure_on_the_last_event_rolls_everything_back() {
    let Some(source) = TestDatabase::create().await else {
        return;
    };
    let Some(target) = TestDatabase::create().await else {
        source.drop_database().await;
        return;
    };
    seed(&source).await;
    let mut exported = source.store.export_events().await.unwrap();
    let first_event_id = exported[0].stored_event.event.event_id;
    let last = exported.len() - 1;
    exported[last].stored_event.event.event_id = first_event_id;
    let error = target
        .store
        .restore_ledger(&exported, &settings())
        .await
        .unwrap_err();
    let restored_count = target.store.export_events().await.unwrap().len();
    let restored_settings = target.store.load_settings().await.unwrap();
    source.drop_database().await;
    target.drop_database().await;

    assert_eq!(adapter_postgres::sqlstate(&error), Some("23505"), "{error}");
    assert_eq!(restored_count, 0);
    assert_eq!(restored_settings, Settings::default());
}

#[tokio::test]
async fn empty_ledger_restore_still_writes_settings() {
    let Some(target) = TestDatabase::create().await else {
        return;
    };
    target.store.restore_ledger(&[], &settings()).await.unwrap();
    let restored_count = target.store.export_events().await.unwrap().len();
    let restored_settings = target.store.load_settings().await.unwrap();
    target.drop_database().await;

    assert_eq!(restored_count, 0);
    assert_eq!(restored_settings, settings());
}
