use std::str::FromStr;

use adapter_postgres::PostgresLedgerStore;
use chrono::{DateTime, Duration, TimeZone, Utc};
use ledger_app::{
    ledger_summary, record_event, AppError, EventDraft, EventFilter, InMemoryLedgerStore,
    LedgerReader, LedgerStore, OsSaltSource, PageRequest, PageSize, StoredEvent, SystemClock,
};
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

fn seed_day(offset_days: i64) -> DateTime<Utc> {
    timestamp(0) + Duration::days(offset_days)
}

fn seed_draft(seq: i64) -> EventDraft {
    let cash = |event_type: EventType, amount_usd: i64, note: &str| EventDraft {
        event_type,
        asset: None,
        quantity: None,
        price_usd: None,
        amount_usd: Decimal::from(amount_usd),
        fee_usd: Decimal::ZERO,
        note: Some(note.to_string()),
        reverses_seq: None,
        occurred_at: seed_day(seq),
        source: "manual".to_string(),
    };
    let buy = |asset: &str| EventDraft {
        asset: Some(asset.to_string()),
        quantity: Some(Decimal::ONE),
        price_usd: Some(Decimal::TEN),
        note: None,
        ..cash(EventType::Buy, 10, "")
    };
    match (seq, seq % 4) {
        (1, _) => cash(EventType::Deposit, 1_000_000, "setoran awal"),
        (242, _) => EventDraft {
            reverses_seq: Some(4),
            ..cash(EventType::Reversal, 0, "salah input")
        },
        (_, 0) => buy("BTC"),
        (_, 1) => buy("ETH"),
        (_, 2) => cash(EventType::Profit, 5, "Bunga Staking"),
        _ => cash(EventType::Loss, 1, "biaya gas"),
    }
}

fn filter_cases() -> Vec<(EventFilter, u64)> {
    vec![
        (EventFilter::default(), 242),
        (
            EventFilter {
                event_types: vec![EventType::Profit, EventType::Loss],
                ..EventFilter::default()
            },
            120,
        ),
        (
            EventFilter {
                event_types: vec![EventType::Deposit],
                ..EventFilter::default()
            },
            1,
        ),
        (
            EventFilter {
                asset: Some("btc".to_string()),
                ..EventFilter::default()
            },
            60,
        ),
        (
            EventFilter {
                asset: Some("BT".to_string()),
                ..EventFilter::default()
            },
            0,
        ),
        (
            EventFilter {
                occurred_from: Some(seed_day(10)),
                occurred_to: Some(seed_day(19)),
                ..EventFilter::default()
            },
            10,
        ),
        (
            EventFilter {
                note_contains: Some("STAKING".to_string()),
                ..EventFilter::default()
            },
            60,
        ),
        (
            EventFilter {
                note_contains: Some("Gas".to_string()),
                ..EventFilter::default()
            },
            60,
        ),
        (
            EventFilter {
                event_types: vec![EventType::Buy],
                asset: Some("eth".to_string()),
                occurred_from: Some(seed_day(100)),
                ..EventFilter::default()
            },
            36,
        ),
        (
            EventFilter {
                note_contains: Some("staking".to_string()),
                occurred_to: Some(seed_day(50)),
                ..EventFilter::default()
            },
            13,
        ),
        (
            EventFilter {
                event_types: vec![EventType::Sell],
                asset: Some("btc".to_string()),
                ..EventFilter::default()
            },
            0,
        ),
    ]
}

#[tokio::test]
async fn reader_agrees_with_in_memory_store() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    for seq in 1..=242 {
        record_event(
            &database.store,
            &SystemClock,
            &OsSaltSource,
            seed_draft(seq),
        )
        .await
        .unwrap();
    }
    let memory = InMemoryLedgerStore::default();
    for stored_event in database.store.load_all().await.unwrap() {
        memory.append_with(move |_| Ok(stored_event)).await.unwrap();
    }

    database.store.ping().await.unwrap();
    assert_eq!(
        ledger_summary(&database.store).await.unwrap(),
        ledger_summary(&memory).await.unwrap()
    );

    for seq in [0, 1, 4, 5, 242, 243, u64::MAX] {
        assert_eq!(
            database.store.find_event(seq).await.unwrap(),
            memory.find_event(seq).await.unwrap(),
            "seq {seq}"
        );
    }
    let reversed = database.store.find_event(4).await.unwrap().unwrap();
    assert_eq!(reversed.reversed_by, Some(242));

    for (filter, expected_total) in filter_cases() {
        for rows in [10_u32, 25, 50, 100] {
            let page_count = expected_total.div_ceil(u64::from(rows));
            for page in 1..=page_count + 1 {
                let request = PageRequest {
                    page: u32::try_from(page).unwrap(),
                    size: PageSize::try_from(rows).unwrap(),
                };
                let from_postgres = database.store.query_events(&filter, request).await.unwrap();
                assert_eq!(
                    from_postgres,
                    memory.query_events(&filter, request).await.unwrap(),
                    "{filter:?} rows {rows} page {page}"
                );
                assert_eq!(from_postgres.total, expected_total, "{filter:?}");
                assert_eq!(from_postgres.items.is_empty(), page > page_count);
            }
        }
    }

    let page_zero = PageRequest {
        page: 0,
        size: PageSize::Ten,
    };
    assert!(matches!(
        database
            .store
            .query_events(&EventFilter::default(), page_zero)
            .await,
        Err(AppError::InvalidQuery(_))
    ));

    database.drop_database().await;
}
