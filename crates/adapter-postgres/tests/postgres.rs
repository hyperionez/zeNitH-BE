use std::str::FromStr;

use adapter_postgres::PostgresLedgerStore;
use chrono::{DateTime, Duration, TimeZone, Utc};
use ledger_app::{AppError, LedgerStore, StoredEvent};
use ledger_core::{Event, EventType};
use ledger_hash::{canonical_payload, chain_hash, leaf_hash, Hash, GENESIS_HASH};
use rust_decimal::Decimal;
use sqlx::postgres::{PgConnectOptions, PgPool};
use sqlx::AssertSqlSafe;
use uuid::Uuid;

struct TestDatabase {
    admin_pool: PgPool,
    pool: PgPool,
    name: String,
    store: PostgresLedgerStore,
}

impl TestDatabase {
    async fn create() -> Option<Self> {
        let Ok(database_url) = std::env::var("DATABASE_URL") else {
            println!("DATABASE_URL tidak diset, test database dilewati");
            return None;
        };
        let admin_pool = PgPool::connect(&database_url)
            .await
            .unwrap_or_else(|error| panic!("koneksi admin gagal: {error}"));
        let name = format!("ledger_test_{}", Uuid::new_v4().simple());
        sqlx::query(AssertSqlSafe(format!("CREATE DATABASE \"{name}\"")))
            .execute(&admin_pool)
            .await
            .unwrap_or_else(|error| panic!("CREATE DATABASE gagal: {error}"));
        let options = PgConnectOptions::from_str(&database_url)
            .unwrap_or_else(|error| panic!("DATABASE_URL tidak valid: {error}"))
            .database(&name);
        let pool = PgPool::connect_with(options)
            .await
            .unwrap_or_else(|error| panic!("koneksi database test gagal: {error}"));
        let store = PostgresLedgerStore::from_pool(pool.clone());
        store
            .migrate()
            .await
            .unwrap_or_else(|error| panic!("migrasi gagal: {error}"));
        Some(Self {
            admin_pool,
            pool,
            name,
            store,
        })
    }

    async fn drop_database(self) {
        self.pool.close().await;
        let name = self.name;
        sqlx::query(AssertSqlSafe(format!(
            "DROP DATABASE \"{name}\" WITH (FORCE)"
        )))
        .execute(&self.admin_pool)
        .await
        .unwrap_or_else(|error| panic!("DROP DATABASE gagal: {error}"));
    }
}

fn timestamp(offset_microseconds: i64) -> DateTime<Utc> {
    let base = Utc
        .with_ymd_and_hms(2025, 3, 14, 9, 26, 53)
        .single()
        .unwrap_or_else(|| panic!("tanggal dasar tidak valid"));
    base + Duration::microseconds(offset_microseconds)
}

fn decimal(text: &str) -> Decimal {
    Decimal::from_str(text).unwrap_or_else(|error| panic!("desimal {text} tidak valid: {error}"))
}

fn base_event(seq: u64, event_type: EventType, amount_usd: &str) -> Event {
    Event {
        seq,
        event_type,
        asset: None,
        quantity: None,
        price_usd: None,
        amount_usd: decimal(amount_usd),
        fee_usd: Decimal::ZERO,
        note: None,
        reverses_seq: None,
        event_id: Some(Uuid::new_v4()),
        occurred_at: Some(timestamp(123_457)),
        recorded_at: Some(timestamp(987_654_321)),
        source: Some("manual".to_string()),
    }
}

fn seal(event: Event, previous_chain_hash: &Hash) -> StoredEvent {
    let salt = [u8::try_from(event.seq % 251).unwrap_or(0) + 1; 32];
    let payload =
        canonical_payload(&event).unwrap_or_else(|error| panic!("payload gagal: {error}"));
    let leaf = leaf_hash(&salt, &payload);
    StoredEvent {
        event,
        salt,
        leaf_hash: leaf,
        chain_hash: chain_hash(previous_chain_hash, &leaf),
    }
}

fn next_deposit(stored_events: &[StoredEvent]) -> Result<StoredEvent, AppError> {
    let seq =
        u64::try_from(stored_events.len()).map_err(|error| AppError::Store(error.to_string()))? + 1;
    let previous_chain_hash = stored_events
        .last()
        .map_or(GENESIS_HASH, |stored_event| stored_event.chain_hash);
    Ok(seal(
        base_event(seq, EventType::Deposit, "100"),
        &previous_chain_hash,
    ))
}

#[tokio::test]
async fn append_then_load_all_round_trips_stored_events() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };

    let mut deposit = base_event(1, EventType::Deposit, "2500.5");
    deposit.note = Some("setoran awal".to_string());
    let deposit = seal(deposit, &GENESIS_HASH);

    let mut buy = base_event(2, EventType::Buy, "1524.15677648");
    buy.asset = Some("BTC".to_string());
    buy.quantity = Some(decimal("0.123456789012345678"));
    buy.price_usd = Some(decimal("12345.67890123"));
    buy.fee_usd = decimal("1.52415678");
    buy.source = Some("import:contoh.csv".to_string());
    let buy = seal(buy, &deposit.chain_hash);

    let mut reversal = base_event(3, EventType::Reversal, "0");
    reversal.note = Some("salah input".to_string());
    reversal.reverses_seq = Some(2);
    let reversal = seal(reversal, &buy.chain_hash);

    let expected = vec![deposit, buy, reversal];
    for stored_event in &expected {
        let next = stored_event.clone();
        let appended = database.store.append_with(move |_| Ok(next)).await.unwrap();
        assert_eq!(&appended, stored_event);
    }

    let loaded = database.store.load_all().await.unwrap();
    assert_eq!(loaded, expected);

    database.drop_database().await;
}

#[tokio::test]
async fn update_delete_and_truncate_are_rejected() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    database.store.append_with(next_deposit).await.unwrap();

    for statement in [
        "UPDATE events SET note = 'diubah' WHERE seq = 1",
        "DELETE FROM events WHERE seq = 1",
        "TRUNCATE events",
    ] {
        let error = sqlx::query(statement)
            .execute(&database.pool)
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("append-only"),
            "{statement}: {error}"
        );
    }
    assert_eq!(database.store.load_all().await.unwrap().len(), 1);

    database.drop_database().await;
}

#[tokio::test]
async fn concurrent_appends_produce_gapless_sequence() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let task_count = 8;

    let handles: Vec<_> = (0..task_count)
        .map(|_| {
            let store = database.store.clone();
            tokio::spawn(async move { store.append_with(next_deposit).await })
        })
        .collect();
    for handle in handles {
        handle.await.unwrap().unwrap();
    }

    let loaded = database.store.load_all().await.unwrap();
    let seqs: Vec<u64> = loaded.iter().map(|stored| stored.event.seq).collect();
    assert_eq!(seqs, (1..=task_count).collect::<Vec<u64>>());
    let mut previous_chain_hash = GENESIS_HASH;
    for stored in &loaded {
        assert_eq!(
            stored.chain_hash,
            chain_hash(&previous_chain_hash, &stored.leaf_hash)
        );
        previous_chain_hash = stored.chain_hash;
    }

    database.drop_database().await;
}

#[tokio::test]
async fn failed_build_next_inserts_nothing() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };

    let result = database
        .store
        .append_with(|_| Err(AppError::Randomness("sumber habis".to_string())))
        .await;

    assert!(matches!(result, Err(AppError::Randomness(reason)) if reason == "sumber habis"));
    assert!(database.store.load_all().await.unwrap().is_empty());

    database.drop_database().await;
}

#[tokio::test]
async fn tampered_note_breaks_leaf_hash() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let mut loss = base_event(1, EventType::Loss, "10");
    loss.note = Some("biaya bridge".to_string());
    let loss = seal(loss, &GENESIS_HASH);
    let original = loss.clone();
    database.store.append_with(move |_| Ok(loss)).await.unwrap();

    for statement in [
        "ALTER TABLE events DISABLE TRIGGER USER",
        "UPDATE events SET note = overlay(note placing 'X' from 1 for 1) WHERE seq = 1",
        "ALTER TABLE events ENABLE TRIGGER USER",
    ] {
        sqlx::query(statement)
            .execute(&database.pool)
            .await
            .unwrap();
    }

    let loaded = database.store.load_all().await.unwrap();
    let tampered = &loaded[0];
    assert_eq!(tampered.event.note.as_deref(), Some("Xiaya bridge"));
    assert_eq!(tampered.leaf_hash, original.leaf_hash);
    let recomputed = leaf_hash(&tampered.salt, &canonical_payload(&tampered.event).unwrap());
    assert_ne!(recomputed, tampered.leaf_hash);

    database.drop_database().await;
}
