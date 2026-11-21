use std::str::FromStr;

use adapter_postgres::PostgresLedgerStore;
use chrono::{DateTime, Duration, TimeZone, Utc};
use ledger_app::{
    event_detail, ledger_summary, list_events, preview_event, preview_reversal, record_event,
    reverse_event, verify_history, AppError, DraftRejection, EventDraft, EventFilter,
    InMemoryLedgerStore, LedgerReader, LedgerStore, LedgerSummary, OsSaltSource, PageRequest,
    PageSize, StoredEvent, SystemClock, MANUAL_SOURCE,
};
use ledger_core::{Event, EventType, LedgerError};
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
        let database = Self::create_unmigrated().await?;
        database
            .store
            .migrate()
            .await
            .unwrap_or_else(|error| panic!("migrasi gagal: {error}"));
        Some(database)
    }

    async fn create_unmigrated() -> Option<Self> {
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

fn store_error_text(result: Result<StoredEvent, AppError>) -> String {
    match result {
        Err(AppError::Store(message)) => message,
        other => panic!("expected a store error, got {other:?}"),
    }
}

#[tokio::test]
async fn insert_with_gapped_seq_is_rejected() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let first = database.store.append_with(next_deposit).await.unwrap();

    for wrong_seq in [0, 1, 3, 100] {
        let gapped = seal(
            base_event(wrong_seq, EventType::Deposit, "100"),
            &first.chain_hash,
        );
        let message = store_error_text(database.store.append_with(move |_| Ok(gapped)).await);
        assert!(
            message.contains("events.seq must be 2"),
            "seq {wrong_seq}: {message}"
        );
    }

    let raw_insert = sqlx::query(
        "INSERT INTO events (seq, event_id, type, occurred_at, recorded_at, amount_usd,          source, salt, leaf_hash, chain_hash)          VALUES (5, gen_random_uuid(), 'DEPOSIT', now(), now(), 1, 'manual',          decode(repeat('01', 32), 'hex'), decode(repeat('02', 32), 'hex'),          decode(repeat('03', 32), 'hex'))",
    )
    .execute(&database.pool)
    .await;
    let raw_error = raw_insert.map(|_| ()).unwrap_err().to_string();
    assert!(raw_error.contains("events.seq must be 2"), "{raw_error}");
    assert_eq!(database.store.load_all().await.unwrap(), vec![first]);

    database.drop_database().await;
}

#[tokio::test]
async fn reversal_must_point_to_an_earlier_seq() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let first = database.store.append_with(next_deposit).await.unwrap();
    let mut self_reversal = base_event(2, EventType::Reversal, "0");
    self_reversal.note = Some("salah input".to_string());
    self_reversal.reverses_seq = Some(2);
    let self_reversal = seal(self_reversal, &first.chain_hash);

    let message = store_error_text(database.store.append_with(move |_| Ok(self_reversal)).await);

    assert!(message.contains("events_reverses_earlier"), "{message}");
    assert_eq!(database.store.load_all().await.unwrap().len(), 1);

    database.drop_database().await;
}

#[tokio::test]
async fn ordering_migration_accepts_an_existing_valid_chain() {
    let Some(database) = TestDatabase::create_unmigrated().await else {
        return;
    };
    sqlx::migrate!()
        .run_to(2, &database.pool)
        .await
        .unwrap_or_else(|error| panic!("migrasi awal gagal: {error}"));
    let mut drafts: Vec<EventDraft> = (1..=12).map(seed_draft).collect();
    drafts.push(seed_draft(242));
    for draft in drafts {
        record_event(&database.store, &SystemClock, &OsSaltSource, draft)
            .await
            .unwrap();
    }
    let head_before = verify_history(&database.store).await.unwrap();

    database.store.migrate().await.unwrap();

    assert_eq!(verify_history(&database.store).await.unwrap(), head_before);
    assert!(matches!(head_before, Some((13, _))));
    let appended = record_event(&database.store, &SystemClock, &OsSaltSource, seed_draft(14))
        .await
        .unwrap();
    assert_eq!(appended.event.seq, 14);
    assert!(matches!(
        verify_history(&database.store).await.unwrap(),
        Some((14, _))
    ));

    database.drop_database().await;
}

#[tokio::test]
async fn oversized_text_filters_are_rejected() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let oversized = "x".repeat(10 * 1024);
    let first_page = PageRequest {
        page: 1,
        size: PageSize::Ten,
    };

    for text_filter in [
        EventFilter {
            asset: Some(oversized.clone()),
            ..EventFilter::default()
        },
        EventFilter {
            note_contains: Some(oversized.clone()),
            ..EventFilter::default()
        },
    ] {
        let result = database.store.query_events(&text_filter, first_page).await;
        assert!(
            matches!(result, Err(AppError::InvalidQuery(_))),
            "{result:?}"
        );
    }

    database.drop_database().await;
}

async fn event_row_count(database: &TestDatabase) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM events")
        .fetch_one(&database.pool)
        .await
        .unwrap_or_else(|error| panic!("hitung baris gagal: {error}"))
}

#[tokio::test]
async fn preview_matches_record_and_rejections_insert_nothing() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    record_event(&database.store, &SystemClock, &OsSaltSource, seed_draft(1))
        .await
        .unwrap();
    let buy = EventDraft {
        event_type: EventType::Buy,
        asset: Some("ETH".to_string()),
        quantity: Some(decimal("0.05")),
        price_usd: Some(decimal("300")),
        amount_usd: decimal("15"),
        fee_usd: decimal("0.15"),
        note: None,
        reverses_seq: None,
        occurred_at: seed_day(2),
        source: MANUAL_SOURCE.to_string(),
    };

    let preview = preview_event(&database.store, &SystemClock, buy.clone())
        .await
        .unwrap();
    assert_eq!(event_row_count(&database).await, 1);
    record_event(&database.store, &SystemClock, &OsSaltSource, buy)
        .await
        .unwrap();
    let summary = ledger_summary(&database.store).await.unwrap();
    assert_eq!(
        preview.after,
        LedgerSummary {
            head: None,
            ..summary
        }
    );

    let rows_before = event_row_count(&database).await;
    let overspend = EventDraft {
        event_type: EventType::Withdraw,
        asset: None,
        quantity: None,
        price_usd: None,
        amount_usd: decimal("9999999"),
        fee_usd: Decimal::ZERO,
        ..seed_draft(1)
    };
    let previewed = preview_event(&database.store, &SystemClock, overspend.clone()).await;
    let recorded = record_event(&database.store, &SystemClock, &OsSaltSource, overspend).await;
    for result in [previewed.map(|_| ()), recorded.map(|_| ())] {
        assert!(
            matches!(
                result,
                Err(AppError::Rejected(DraftRejection::Rule(
                    LedgerError::NegativeCash { seq: 3, .. }
                )))
            ),
            "{result:?}"
        );
    }

    let missing_target = LedgerError::TargetNotFound {
        seq: 3,
        reverses_seq: 99,
    };
    let previewed = preview_reversal(&database.store, &SystemClock, 99, "salah input".to_string())
        .await
        .map(|_| ());
    let reversed = reverse_event(
        &database.store,
        &SystemClock,
        &OsSaltSource,
        99,
        "salah input".to_string(),
        seed_day(3),
        MANUAL_SOURCE.to_string(),
    )
    .await
    .map(|_| ());
    for result in [previewed, reversed] {
        assert!(
            matches!(&result, Err(AppError::Rejected(DraftRejection::Rule(error))) if *error == missing_target),
            "{result:?}"
        );
    }
    assert_eq!(event_row_count(&database).await, rows_before);

    database.drop_database().await;
}

const ROLES_SQL: &str = include_str!("../../../infra/roles.sql");

fn roles_script(role: &str, password: &str, database: &str) -> String {
    ROLES_SQL
        .lines()
        .filter(|line| !line.starts_with('\\'))
        .collect::<Vec<_>>()
        .join("\n")
        .replace(":\"runtime_role\"", &format!("\"{role}\""))
        .replace(":'runtime_password'", &format!("'{password}'"))
        .replace(":\"DBNAME\"", &format!("\"{database}\""))
}

async fn connect_as_runtime_role(database: &TestDatabase, role: &str) -> PgPool {
    let password = Uuid::new_v4().simple().to_string();
    sqlx::raw_sql(AssertSqlSafe(roles_script(role, &password, &database.name)))
        .execute(&database.pool)
        .await
        .unwrap_or_else(|error| panic!("roles.sql gagal: {error}"));
    let database_url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|error| panic!("DATABASE_URL hilang: {error}"));
    let options = PgConnectOptions::from_str(&database_url)
        .unwrap_or_else(|error| panic!("DATABASE_URL tidak valid: {error}"))
        .database(&database.name)
        .username(role)
        .password(&password);
    PgPool::connect_with(options)
        .await
        .unwrap_or_else(|error| panic!("koneksi runtime gagal: {error}"))
}

async fn exercise_runtime_role(runtime_pool: PgPool) {
    let store = PostgresLedgerStore::from_pool(runtime_pool.clone());
    store
        .ensure_schema_current()
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    for seq in 1..=5 {
        record_event(&store, &SystemClock, &OsSaltSource, seed_draft(seq))
            .await
            .unwrap_or_else(|error| panic!("{error}"));
    }
    reverse_event(
        &store,
        &SystemClock,
        &OsSaltSource,
        4,
        "salah input".to_string(),
        seed_day(6),
        MANUAL_SOURCE.to_string(),
    )
    .await
    .unwrap_or_else(|error| panic!("{error}"));
    let page = list_events(
        &store,
        &EventFilter::default(),
        PageRequest {
            page: 1,
            size: PageSize::Ten,
        },
    )
    .await
    .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(page.total, 6);
    assert_eq!(
        event_detail(&store, 4)
            .await
            .unwrap_or_else(|error| panic!("{error}"))
            .reversed_by,
        Some(6)
    );
    assert_eq!(
        verify_history(&store)
            .await
            .unwrap_or_else(|error| panic!("{error}"))
            .map(|(seq, _)| seq),
        Some(6)
    );

    let forbidden = [
        "UPDATE events SET note = 'diubah' WHERE seq = 1",
        "DELETE FROM events WHERE seq = 1",
        "TRUNCATE events",
        "ALTER TABLE events DISABLE TRIGGER events_no_update_delete",
        "DROP TABLE events",
    ];
    for statement in forbidden {
        let error = sqlx::query(statement)
            .execute(&runtime_pool)
            .await
            .err()
            .unwrap_or_else(|| panic!("{statement} seharusnya ditolak"));
        let code = error
            .as_database_error()
            .and_then(|database_error| database_error.code())
            .map(|code| code.to_string());
        assert_eq!(code.as_deref(), Some("42501"), "{statement}: {error}");
    }
    runtime_pool.close().await;
}

#[tokio::test]
async fn runtime_role_can_append_and_read_but_not_mutate_or_drop() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let role = format!("ledger_runtime_test_{}", Uuid::new_v4().simple());
    let runtime_pool = connect_as_runtime_role(&database, &role).await;

    let outcome = tokio::spawn(exercise_runtime_role(runtime_pool)).await;

    let admin_pool = database.admin_pool.clone();
    let rows = event_row_count(&database).await;
    database.drop_database().await;
    sqlx::query(AssertSqlSafe(format!("DROP ROLE \"{role}\"")))
        .execute(&admin_pool)
        .await
        .unwrap_or_else(|error| panic!("DROP ROLE gagal: {error}"));
    if let Err(error) = outcome {
        std::panic::resume_unwind(error.into_panic());
    }
    assert_eq!(rows, 6);
}

#[tokio::test]
async fn schema_check_reports_a_database_behind_the_application() {
    let Some(database) = TestDatabase::create_unmigrated().await else {
        return;
    };
    let latest = sqlx::migrate!()
        .iter()
        .map(|migration| migration.version)
        .max()
        .unwrap();

    let unmigrated = database.store.ensure_schema_current().await;
    assert!(
        matches!(unmigrated, Err(AppError::SchemaOutdated { applied: 0, required }) if required == latest),
        "{unmigrated:?}"
    );

    sqlx::migrate!()
        .run_to(latest - 1, &database.pool)
        .await
        .unwrap();
    let behind = database.store.ensure_schema_current().await;
    assert!(
        matches!(behind, Err(AppError::SchemaOutdated { applied, required }) if applied == latest - 1 && required == latest),
        "{behind:?}"
    );
    assert_eq!(
        database.store.applied_versions().await.unwrap(),
        (1..latest).collect::<Vec<_>>()
    );

    database.store.migrate().await.unwrap();
    database.store.ensure_schema_current().await.unwrap();
    assert_eq!(
        database.store.applied_versions().await.unwrap(),
        (1..=latest).collect::<Vec<_>>()
    );

    database.drop_database().await;
}
