use std::str::FromStr;
use std::sync::Arc;

use adapter_postgres::PostgresLedgerStore;
use chrono::{DateTime, Duration, TimeZone, Utc};
use ledger_app::{
    current_state, event_detail, ledger_summary, list_events, preview_event, preview_reversal,
    record_event, reverse_event, verify_history, AppError, CacheStats, CachedLedgerStore,
    DraftRejection, EventDraft, EventFilter, InMemoryLedgerStore, LedgerHead, LedgerReader,
    LedgerStore, LedgerSummary, OsSaltSource, PageRequest, PageSize, StoredEvent, SystemClock,
    MANUAL_SOURCE,
};
use ledger_core::{Event, EventType, LedgerError};
use ledger_hash::{
    canonical_payload, chain_hash, leaf_hash, Hash, CURRENT_HASH_VERSION, GENESIS_HASH,
    HASH_VERSION_V1,
};
use rust_decimal::Decimal;
use sqlx::postgres::PgPool;
use sqlx::AssertSqlSafe;

mod common;

use common::{connect_as_runtime_role, TestDatabase};
use uuid::Uuid;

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
        to_asset: None,
        to_quantity: None,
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
        hash_version: 1,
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
        "TRUNCATE events CASCADE",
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
    let plain_truncate = sqlx::query("TRUNCATE events")
        .execute(&database.pool)
        .await
        .unwrap_err();
    assert_eq!(
        plain_truncate
            .as_database_error()
            .and_then(|database_error| database_error.code())
            .as_deref(),
        Some("0A000"),
        "{plain_truncate}"
    );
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
        to_asset: None,
        to_quantity: None,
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

async fn insert_legacy_v1_row(pool: &PgPool, stored: &StoredEvent) {
    let event = &stored.event;
    let event_type = match event.event_type {
        EventType::Deposit => "DEPOSIT",
        EventType::Buy => "BUY",
        EventType::Sell => "SELL",
        _ => panic!("tipe legacy tidak didukung di helper tes"),
    };
    sqlx::query(
        "INSERT INTO events (seq, event_id, type, occurred_at, recorded_at, \
         asset, quantity, price_usd, amount_usd, fee_usd, source, note, reverses_seq, \
         hash_version, salt, leaf_hash, chain_hash) \
         VALUES ($1, $2, $3::text::event_type, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)",
    )
    .bind(i64::try_from(event.seq).unwrap_or_else(|error| panic!("{error}")))
    .bind(
        event
            .event_id
            .unwrap_or_else(|| panic!("event_id wajib ada")),
    )
    .bind(event_type)
    .bind(
        event
            .occurred_at
            .unwrap_or_else(|| panic!("occurred_at wajib ada")),
    )
    .bind(
        event
            .recorded_at
            .unwrap_or_else(|| panic!("recorded_at wajib ada")),
    )
    .bind(event.asset.as_deref())
    .bind(event.quantity)
    .bind(event.price_usd)
    .bind(event.amount_usd)
    .bind(event.fee_usd)
    .bind(
        event
            .source
            .as_deref()
            .unwrap_or_else(|| panic!("source wajib ada")),
    )
    .bind(event.note.as_deref())
    .bind(
        event
            .reverses_seq
            .map(|seq| i64::try_from(seq).unwrap_or_else(|error| panic!("{error}"))),
    )
    .bind(i16::try_from(stored.hash_version).unwrap_or_else(|error| panic!("{error}")))
    .bind(stored.salt.as_slice())
    .bind(stored.leaf_hash.as_slice())
    .bind(stored.chain_hash.as_slice())
    .execute(pool)
    .await
    .unwrap_or_else(|error| panic!("insert_legacy_v1_row gagal: {error}"));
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
    let mut previous = GENESIS_HASH;
    for seq in 1..=13_u64 {
        let mut event = base_event(seq, EventType::Deposit, "100");
        let day_offset = if seq == 13 {
            242
        } else {
            i64::try_from(seq).unwrap()
        };
        event.occurred_at = Some(timestamp(day_offset * 86_400_000_000));
        event.recorded_at = Some(timestamp(day_offset * 86_400_000_000 + 1_000_000));
        let stored = seal(event, &previous);
        assert_eq!(stored.hash_version, HASH_VERSION_V1);
        insert_legacy_v1_row(&database.pool, &stored).await;
        previous = stored.chain_hash;
    }
    let head_before = Some((13, previous));

    database.store.migrate().await.unwrap();

    assert_eq!(verify_history(&database.store).await.unwrap(), head_before);
    let appended = record_event(&database.store, &SystemClock, &OsSaltSource, seed_draft(14))
        .await
        .unwrap();
    assert_eq!(appended.event.seq, 14);
    assert_eq!(appended.hash_version, CURRENT_HASH_VERSION);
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
        to_asset: None,
        to_quantity: None,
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
    let migrator = sqlx::migrate!();
    let expected_versions: Vec<i64> = migrator.iter().map(|migration| migration.version).collect();
    let Some((&latest, earlier_versions)) = expected_versions.split_last() else {
        panic!("expected at least two migrations in migrator");
    };
    let Some(&previous) = earlier_versions.last() else {
        panic!("expected at least two migrations in migrator");
    };
    assert!(
        expected_versions.windows(2).all(|pair| pair[0] < pair[1]),
        "migration versions must be strictly ascending: {expected_versions:?}"
    );

    let unmigrated = database.store.ensure_schema_current().await;
    assert!(
        matches!(unmigrated, Err(AppError::SchemaOutdated { applied: 0, required }) if required == latest),
        "{unmigrated:?}"
    );

    migrator.run_to(previous, &database.pool).await.unwrap();
    let behind = database.store.ensure_schema_current().await;
    assert!(
        matches!(behind, Err(AppError::SchemaOutdated { applied, required }) if applied == previous && required == latest),
        "{behind:?}"
    );
    assert_eq!(
        database.store.applied_versions().await.unwrap(),
        earlier_versions
    );

    database.store.migrate().await.unwrap();
    database.store.ensure_schema_current().await.unwrap();
    assert_eq!(
        database.store.applied_versions().await.unwrap(),
        expected_versions
    );

    database.drop_database().await;
}

#[tokio::test]
async fn head_tracks_the_last_stored_event() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    assert_eq!(database.store.head().await.unwrap(), None);

    for seq in 1..=3 {
        record_event(
            &database.store,
            &SystemClock,
            &OsSaltSource,
            seed_draft(seq),
        )
        .await
        .unwrap();
    }
    let last = database.store.load_all().await.unwrap().pop().unwrap();
    assert_eq!(
        database.store.head().await.unwrap(),
        Some(LedgerHead {
            seq: 3,
            chain_hash: last.chain_hash,
        })
    );

    database.drop_database().await;
}

#[tokio::test]
async fn cached_store_follows_other_writers_and_never_hides_tampering() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let cached = CachedLedgerStore::new(database.store.clone());
    for seq in 1..=3 {
        record_event(&cached, &SystemClock, &OsSaltSource, seed_draft(seq))
            .await
            .unwrap();
    }

    let first = cached.projection().await.unwrap();
    let second = cached.projection().await.unwrap();
    assert!(Arc::ptr_eq(&first, &second));
    assert_eq!(cached.stats(), CacheStats { hits: 1, misses: 1 });

    record_event(&database.store, &SystemClock, &OsSaltSource, seed_draft(4))
        .await
        .unwrap();
    let after = cached.projection().await.unwrap();
    assert_eq!(after.event_count, 4);
    assert_eq!(after.state, current_state(&database.store).await.unwrap());
    assert_eq!(cached.stats(), CacheStats { hits: 1, misses: 2 });

    for statement in [
        "ALTER TABLE events DISABLE TRIGGER USER",
        "UPDATE events SET note = 'diubah diam-diam' WHERE seq = 2",
        "ALTER TABLE events ENABLE TRIGGER USER",
    ] {
        sqlx::query(statement)
            .execute(&database.pool)
            .await
            .unwrap();
    }
    assert!(Arc::ptr_eq(&after, &cached.projection().await.unwrap()));
    assert!(matches!(
        verify_history(&cached).await,
        Err(AppError::Tampered { seq: 2, .. })
    ));

    cached.clear().await;
    assert!(matches!(
        cached.projection().await,
        Err(AppError::Tampered { seq: 2, .. })
    ));
    assert!(matches!(
        current_state(&database.store).await,
        Err(AppError::Tampered { seq: 2, .. })
    ));

    database.drop_database().await;
}

#[tokio::test]
async fn migration_nine_and_ten_preserve_v1_rows_and_support_mixed_v2_swap_chain() {
    let Some(database) = TestDatabase::create_unmigrated().await else {
        return;
    };
    sqlx::migrate!()
        .run_to(8, &database.pool)
        .await
        .unwrap_or_else(|error| panic!("migrasi awal gagal: {error}"));

    let deposit = seal(base_event(1, EventType::Deposit, "2000"), &GENESIS_HASH);
    let mut buy_event = base_event(2, EventType::Buy, "1800");
    buy_event.asset = Some("ETH".to_string());
    buy_event.quantity = Some(decimal("2"));
    buy_event.price_usd = Some(decimal("900"));
    buy_event.occurred_at = Some(timestamp(86_400_000_000));
    buy_event.recorded_at = Some(timestamp(86_401_000_000));
    let buy = seal(buy_event, &deposit.chain_hash);
    assert_eq!(deposit.hash_version, HASH_VERSION_V1);
    assert_eq!(buy.hash_version, HASH_VERSION_V1);

    insert_legacy_v1_row(&database.pool, &deposit).await;
    insert_legacy_v1_row(&database.pool, &buy).await;

    database.store.migrate().await.unwrap();
    database.store.ensure_schema_current().await.unwrap();
    assert_eq!(
        verify_history(&database.store).await.unwrap(),
        Some((2, buy.chain_hash))
    );

    let swap_draft = EventDraft {
        event_type: EventType::Swap,
        asset: Some("ETH".to_string()),
        quantity: Some(decimal("1")),
        price_usd: None,
        amount_usd: decimal("1000"),
        fee_usd: decimal("2"),
        note: Some("tukar ke sol".to_string()),
        reverses_seq: None,
        occurred_at: timestamp(172_800_000_000),
        source: MANUAL_SOURCE.to_string(),
        to_asset: Some("SOL".to_string()),
        to_quantity: Some(decimal("15")),
    };
    let stored_swap = record_event(&database.store, &SystemClock, &OsSaltSource, swap_draft)
        .await
        .unwrap();
    assert_eq!(stored_swap.event.seq, 3);
    assert_eq!(stored_swap.hash_version, CURRENT_HASH_VERSION);
    assert_eq!(stored_swap.event.to_asset.as_deref(), Some("SOL"));
    assert_eq!(stored_swap.event.to_quantity, Some(decimal("15")));

    assert_eq!(
        verify_history(&database.store).await.unwrap(),
        Some((3, stored_swap.chain_hash))
    );
    let loaded = database.store.load_all().await.unwrap();
    assert_eq!(loaded.len(), 3);
    assert_eq!(loaded[0].hash_version, HASH_VERSION_V1);
    assert_eq!(loaded[1].hash_version, HASH_VERSION_V1);
    assert_eq!(loaded[2].hash_version, CURRENT_HASH_VERSION);
    assert_eq!(loaded[0].event.to_asset, None);
    assert_eq!(loaded[0].event.to_quantity, None);
    assert_eq!(loaded[2].event.to_asset.as_deref(), Some("SOL"));
    assert_eq!(loaded[2].event.to_quantity, Some(decimal("15")));

    let detail = event_detail(&database.store, 3).await.unwrap();
    assert_eq!(detail.stored_event, stored_swap);

    let by_to_asset = list_events(
        &database.store,
        &EventFilter {
            asset: Some("sol".to_string()),
            ..EventFilter::default()
        },
        PageRequest {
            page: 1,
            size: PageSize::Ten,
        },
    )
    .await
    .unwrap();
    assert_eq!(by_to_asset.total, 1);
    assert_eq!(by_to_asset.items[0].stored_event, stored_swap);

    let by_from_asset = list_events(
        &database.store,
        &EventFilter {
            asset: Some("eth".to_string()),
            ..EventFilter::default()
        },
        PageRequest {
            page: 1,
            size: PageSize::Ten,
        },
    )
    .await
    .unwrap();
    assert_eq!(by_from_asset.total, 2);
    let eth_seqs: Vec<u64> = by_from_asset
        .items
        .iter()
        .map(|item| item.stored_event.event.seq)
        .collect();
    assert_eq!(eth_seqs, vec![3, 2]);

    database.drop_database().await;
}
