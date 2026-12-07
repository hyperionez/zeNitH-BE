use std::fmt::Display;
use std::str::FromStr;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Arc;

use adapter_postgres::{sqlstate, PostgresLedgerStore};
use chrono::{DateTime, Duration, TimeZone, Utc};
use ledger_app::{
    approve_proposal_batch, count_pending_batches, create_proposals, list_proposal_batches,
    preview_proposal_batch, record_event, reject_proposal_batch, update_proposal_draft,
    verify_history, AppError, AssetCategory, CachedAnswer, CategoryOrigin, CategoryStore, Clock,
    DraftInput, EventDraft, InMemoryLedgerStore, LedgerStore, LlmCacheStore, LlmCall,
    LlmCallStatus, LlmCallStore, LlmOperation, ProposalSource, ProposalStatus, ProposalStore,
    ProposalWarning, SaltSource, StoredEvent,
};
use ledger_core::{Event, EventType};
use ledger_hash::{canonical_payload, chain_hash, leaf_hash, Hash, GENESIS_HASH};
use rust_decimal::Decimal;
use serde_json::json;
use sqlx::{AssertSqlSafe, PgPool};
use uuid::Uuid;

mod common;

use common::{connect_as_runtime_role, TestDatabase};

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

fn must<T, E: Display>(result: Result<T, E>) -> T {
    result.unwrap_or_else(|error| panic!("{error}"))
}

fn start() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 7, 1, 9, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("nilai kosong"))
}

fn decimal(text: &str) -> Decimal {
    must(Decimal::from_str(text))
}

fn clock_at(minutes: i64) -> FixedClock {
    FixedClock(start() + Duration::minutes(minutes))
}

fn manual(
    event_type: EventType,
    asset: Option<&str>,
    quantity: &str,
    price: &str,
    amount: &str,
) -> EventDraft {
    let position = asset.is_some();
    EventDraft {
        event_type,
        asset: asset.map(str::to_string),
        quantity: position.then(|| decimal(quantity)),
        price_usd: position.then(|| decimal(price)),
        amount_usd: decimal(amount),
        fee_usd: Decimal::ZERO,
        note: None,
        reverses_seq: None,
        occurred_at: start() - Duration::days(3),
        source: "manual".to_string(),
        to_asset: None,
        to_quantity: None,
    }
}

fn buy_input(asset: &str, quantity: &str, price: &str, amount: Option<&str>) -> DraftInput {
    DraftInput {
        event_type: EventType::Buy,
        asset: Some(asset.to_string()),
        quantity: Some(decimal(quantity)),
        price_usd: Some(decimal(price)),
        amount_usd: amount.map(decimal),
        fee_usd: None,
        note: Some("made-up".to_string()),
        reverses_seq: None,
        occurred_at: start() - Duration::hours(1),
        warnings: vec![ProposalWarning::fee_in_asset("BNB")],
        to_asset: None,
        to_quantity: None,
    }
}

fn reversal_input(target_seq: u64) -> DraftInput {
    DraftInput {
        event_type: EventType::Reversal,
        asset: None,
        quantity: None,
        price_usd: None,
        amount_usd: Some(Decimal::ZERO),
        fee_usd: None,
        note: Some("wrong price".to_string()),
        reverses_seq: Some(target_seq),
        occurred_at: start() - Duration::hours(1),
        warnings: Vec::new(),
        to_asset: None,
        to_quantity: None,
    }
}

async fn fund(store: &impl LedgerStore, salts: &CounterSalt) {
    let clock = clock_at(0);
    must(
        record_event(
            store,
            &clock,
            salts,
            manual(EventType::Deposit, None, "", "", "1000"),
        )
        .await,
    );
    must(
        record_event(
            store,
            &clock,
            salts,
            manual(EventType::Buy, Some("ABC"), "4", "200", "800"),
        )
        .await,
    );
}

#[tokio::test]
async fn proposals_round_trip_with_structured_warnings_and_edits() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let store = &database.store;

    let created = must(
        create_proposals(
            store,
            &clock_at(0),
            ProposalSource::ImportCsv,
            "import",
            vec![
                buy_input("ABC", "0.5", "123.45", Some("70")),
                buy_input("XYZ", "2", "10", None),
            ],
        )
        .await,
    );

    let loaded = must(store.load_batch(created.batch_id).await);
    assert_eq!(loaded, created.proposals);
    assert_eq!(loaded[0].warnings.len(), 2);
    assert_eq!(loaded[0].draft.amount_usd, decimal("61.725"));
    assert_eq!(must(count_pending_batches(store).await), 1);

    let edited = must(
        update_proposal_draft(
            store,
            &clock_at(5),
            created.proposals[1].id,
            buy_input("XYZ", "3", "2.5", Some("9")),
        )
        .await,
    );
    assert_eq!(edited.draft.amount_usd, decimal("7.5"));
    assert_eq!(edited.updated_at, start() + Duration::minutes(5));
    assert_eq!(
        must(store.load_proposal(edited.id).await),
        Some(edited.clone())
    );

    let page = must(list_proposal_batches(store, Some(ProposalStatus::Pending), 10, None).await);
    assert_eq!(page.batches.len(), 1);
    assert_eq!(page.batches[0].item_count, 2);
    assert_eq!(page.batches[0].warning_count, 4);
    assert_eq!(page.batches[0].updated_at, start() + Duration::minutes(5));

    let rejected = must(reject_proposal_batch(store, &clock_at(9), created.batch_id).await);
    assert!(rejected
        .iter()
        .all(|proposal| proposal.status == ProposalStatus::Rejected
            && proposal.decided_at == Some(start() + Duration::minutes(9))));
    let again = reject_proposal_batch(store, &clock_at(10), created.batch_id).await;
    assert!(
        matches!(again, Err(AppError::ProposalConflict { .. })),
        "{again:?}"
    );
    let locked = update_proposal_draft(
        store,
        &clock_at(11),
        edited.id,
        buy_input("XYZ", "1", "1", None),
    )
    .await;
    assert!(
        matches!(locked, Err(AppError::ProposalConflict { .. })),
        "{locked:?}"
    );
    let unknown = update_proposal_draft(
        store,
        &clock_at(11),
        Uuid::new_v4(),
        buy_input("XYZ", "1", "1", None),
    )
    .await;
    assert!(
        matches!(unknown, Err(AppError::ProposalNotFound { .. })),
        "{unknown:?}"
    );
    assert_eq!(must(count_pending_batches(store).await), 0);

    database.drop_database().await;
}

#[tokio::test]
async fn approving_appends_the_whole_batch_in_one_transaction() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let store = &database.store;
    let salts = CounterSalt::default();
    fund(store, &salts).await;
    let created = must(
        create_proposals(
            store,
            &clock_at(1),
            ProposalSource::Assistant,
            "fix the price of #2",
            vec![reversal_input(2), buy_input("ABC", "4", "240", None)],
        )
        .await,
    );
    let preview = must(preview_proposal_batch(store, store, &clock_at(2), created.batch_id).await);
    assert!(preview.valid);
    assert_eq!(preview.delta.map(|delta| delta.cash), Some(decimal("-160")));

    let approved =
        must(approve_proposal_batch(store, &clock_at(3), &salts, created.batch_id).await);

    let seqs: Vec<u64> = approved
        .events
        .iter()
        .map(|stored| stored.event.seq)
        .collect();
    assert_eq!(seqs, vec![3, 4]);
    assert_eq!(must(store.load_all().await)[2..], approved.events[..]);
    assert_eq!(
        must(verify_history(store).await),
        Some((4, approved.events[1].chain_hash))
    );
    for (proposal, stored) in approved.proposals.iter().zip(&approved.events) {
        assert_eq!(proposal.status, ProposalStatus::Approved);
        assert_eq!(proposal.resulting_seq, Some(stored.event.seq));
        assert_eq!(proposal.decided_at, Some(start() + Duration::minutes(3)));
    }
    assert_eq!(
        approved.events[1].event.source.as_deref(),
        Some("proposal:assistant")
    );
    let again = approve_proposal_batch(store, &clock_at(4), &salts, created.batch_id).await;
    assert!(
        matches!(again, Err(AppError::ProposalConflict { .. })),
        "{again:?}"
    );

    database.drop_database().await;
}

#[tokio::test]
async fn a_failing_item_leaves_no_events_and_keeps_the_batch_pending() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let store = &database.store;
    let salts = CounterSalt::default();
    fund(store, &salts).await;
    let created = must(
        create_proposals(
            store,
            &clock_at(1),
            ProposalSource::Assistant,
            "too expensive",
            vec![
                buy_input("XYZ", "1", "100", None),
                buy_input("XYZ", "1", "5000", None),
            ],
        )
        .await,
    );

    let failed = approve_proposal_batch(store, &clock_at(2), &salts, created.batch_id).await;

    assert!(
        matches!(failed, Err(AppError::ProposalRejected { batch_ord: 1, .. })),
        "{failed:?}"
    );
    assert_eq!(must(store.load_all().await).len(), 2);
    assert!(must(store.load_batch(created.batch_id).await)
        .iter()
        .all(|proposal| proposal.status == ProposalStatus::Pending
            && proposal.resulting_seq.is_none()));

    database.drop_database().await;
}

#[tokio::test]
async fn concurrent_approvals_and_appends_keep_one_continuous_chain() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let store = Arc::new(database.store.clone());
    let salts = Arc::new(CounterSalt::default());
    fund(store.as_ref(), &salts).await;
    let created = must(
        create_proposals(
            store.as_ref(),
            &clock_at(1),
            ProposalSource::Mcp,
            "small buys",
            vec![
                buy_input("XYZ", "1", "10", None),
                buy_input("XYZ", "1", "11", None),
            ],
        )
        .await,
    );

    let mut tasks = Vec::new();
    for _ in 0..3 {
        let store = Arc::clone(&store);
        let salts = Arc::clone(&salts);
        tasks.push(tokio::spawn(async move {
            approve_proposal_batch(
                store.as_ref(),
                &clock_at(2),
                salts.as_ref(),
                created.batch_id,
            )
            .await
            .map(|approved| approved.events.len())
        }));
    }
    let appender = {
        let store = Arc::clone(&store);
        let salts = Arc::clone(&salts);
        tokio::spawn(async move {
            record_event(
                store.as_ref(),
                &clock_at(2),
                salts.as_ref(),
                manual(EventType::Deposit, None, "", "", "5"),
            )
            .await
            .map(|_| ())
        })
    };
    let mut approvals = 0;
    let mut conflicts = 0;
    for task in tasks {
        match must(task.await) {
            Ok(count) => {
                assert_eq!(count, 2);
                approvals += 1;
            }
            Err(AppError::ProposalConflict { .. }) => conflicts += 1,
            Err(other) => panic!("{other}"),
        }
    }
    must(must(appender.await));

    assert_eq!((approvals, conflicts), (1, 2));
    assert_eq!(must(store.load_all().await).len(), 5);
    assert_eq!(
        must(verify_history(store.as_ref()).await).map(|(seq, _)| seq),
        Some(5)
    );

    database.drop_database().await;
}

#[tokio::test]
async fn the_schema_rejects_unknown_sources_and_broken_state_machines() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let insert = "INSERT INTO proposals (id, batch_id, batch_ord, source, draft, rationale, status, \
                  decided_at, resulting_seq) VALUES ($1, $2, 0, $3, '{}'::jsonb, 'why', $4, $5, NULL)";
    for (source, status, decided_at) in [
        ("proposal:x", "PENDING", None),
        ("import:csv", "APPROVED", Some(start())),
        ("import:csv", "REJECTED", None),
        ("import:csv", "UNKNOWN", None),
    ] {
        let error = sqlx::query(insert)
            .bind(Uuid::new_v4())
            .bind(Uuid::new_v4())
            .bind(source)
            .bind(status)
            .bind(decided_at)
            .execute(&database.pool)
            .await
            .err()
            .unwrap_or_else(|| panic!("{source} {status} seharusnya ditolak"));
        let code = error
            .as_database_error()
            .and_then(|database_error| database_error.code())
            .map(|code| code.to_string());
        assert_eq!(code.as_deref(), Some("23514"), "{source} {status}: {error}");
    }

    database.drop_database().await;
}

#[tokio::test]
async fn batch_pages_match_the_in_memory_store() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let reference = InMemoryLedgerStore::default();
    fund(&reference, &CounterSalt::default()).await;
    fund(&database.store, &CounterSalt::default()).await;
    let mut batch_ids = Vec::new();
    for minute in [0, 1, 1, 2, 3] {
        let created = must(
            create_proposals(
                &reference,
                &clock_at(minute),
                ProposalSource::ImportCsv,
                "import",
                vec![buy_input("ABC", "1", "2", None)],
            )
            .await,
        );
        must(database.store.insert_proposals(&created.proposals).await);
        batch_ids.push(created.batch_id);
    }
    for (minute, batch_id) in [(10, batch_ids[0]), (12, batch_ids[4]), (12, batch_ids[2])] {
        must(reject_proposal_batch(&reference, &clock_at(minute), batch_id).await);
        must(reject_proposal_batch(&database.store, &clock_at(minute), batch_id).await);
    }
    let (reference_salts, database_salts) = (CounterSalt::default(), CounterSalt::default());
    must(approve_proposal_batch(&reference, &clock_at(13), &reference_salts, batch_ids[1]).await);
    must(
        approve_proposal_batch(
            &database.store,
            &clock_at(13),
            &database_salts,
            batch_ids[1],
        )
        .await,
    );

    for status in [
        None,
        Some(ProposalStatus::Pending),
        Some(ProposalStatus::Approved),
        Some(ProposalStatus::Rejected),
    ] {
        let mut expected_cursor = None;
        let mut actual_cursor = None;
        loop {
            let expected = must(
                reference
                    .list_proposal_batches(status, 2, expected_cursor)
                    .await,
            );
            let actual = must(
                database
                    .store
                    .list_proposal_batches(status, 2, actual_cursor)
                    .await,
            );
            assert_eq!(actual, expected, "{status:?}");
            if expected.next_cursor.is_none() {
                break;
            }
            expected_cursor = expected.next_cursor;
            actual_cursor = actual.next_cursor;
        }
    }
    assert_eq!(must(database.store.count_pending_batches().await), 1);

    database.drop_database().await;
}

#[tokio::test]
async fn llm_cache_calls_and_category_origins_round_trip() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let store = &database.store;
    let answer = CachedAnswer {
        key: [7; 32],
        intent: "risk_90d".to_string(),
        params: json!({ "window": "90d" }),
        data_version: [9; 32],
        model: "made-up-model".to_string(),
        answer: json!({ "answer_markdown": "ok", "tool_sources": [] }),
        created_at: start(),
    };
    must(store.put_cached(&answer).await);
    must(store.put_cached(&answer).await);
    assert_eq!(must(store.get_cached(&[7; 32]).await), Some(answer));
    assert_eq!(must(store.get_cached(&[8; 32]).await), None);
    assert_eq!(must(store.clear_cache().await), 1);

    for (minute, cache_hit, status, latency) in [
        (0, false, LlmCallStatus::Ok, Some(100)),
        (1, true, LlmCallStatus::Ok, Some(5)),
        (2, false, LlmCallStatus::RateLimited, None),
        (3, false, LlmCallStatus::Error, Some(20)),
    ] {
        must(
            store
                .insert_call(&LlmCall {
                    id: Uuid::new_v4(),
                    created_at: start() + Duration::minutes(minute),
                    provider: "fake".to_string(),
                    model: "made-up-model".to_string(),
                    operation: LlmOperation::Chat,
                    effort: Some("low".to_string()),
                    cache_hit,
                    input_tokens: Some(10),
                    output_tokens: Some(3),
                    cache_read_tokens: None,
                    cache_write_tokens: None,
                    latency_ms: latency,
                    status,
                })
                .await,
        );
    }
    let telemetry = must(store.telemetry(start() + Duration::minutes(1)).await);
    assert_eq!(telemetry.total_calls, 3);
    assert_eq!(telemetry.cache_hits, 1);
    assert_eq!(telemetry.rate_limited_calls, 1);
    assert_eq!(telemetry.error_calls, 1);
    assert_eq!(telemetry.total_input_tokens, 30);
    assert_eq!(telemetry.avg_latency_ms, Some(12));

    must(
        store
            .save_category("ABC", AssetCategory::Meme, CategoryOrigin::Llm, start())
            .await,
    );
    must(
        store
            .upsert_category("XYZ", AssetCategory::Defi, start())
            .await,
    );
    let categories = must(store.load_categories().await);
    let origin = |asset: &str| categories[asset].fetched.map(|fetched| fetched.origin);
    assert_eq!(origin("ABC"), Some(CategoryOrigin::Llm));
    assert_eq!(origin("XYZ"), Some(CategoryOrigin::Coingecko));

    database.drop_database().await;
}

async fn exercise_runtime_role(runtime_pool: PgPool) {
    let store = PostgresLedgerStore::from_pool(runtime_pool.clone());
    let salts = CounterSalt::default();
    fund(&store, &salts).await;
    let approved = must(
        create_proposals(
            &store,
            &clock_at(1),
            ProposalSource::Mcp,
            "buy",
            vec![buy_input("XYZ", "1", "10", None)],
        )
        .await,
    );
    let rejected = must(
        create_proposals(
            &store,
            &clock_at(1),
            ProposalSource::Assistant,
            "skip",
            vec![buy_input("XYZ", "1", "10", None)],
        )
        .await,
    );
    must(
        update_proposal_draft(
            &store,
            &clock_at(2),
            approved.proposals[0].id,
            buy_input("XYZ", "2", "10", None),
        )
        .await,
    );
    must(approve_proposal_batch(&store, &clock_at(3), &salts, approved.batch_id).await);
    must(reject_proposal_batch(&store, &clock_at(3), rejected.batch_id).await);
    must(list_proposal_batches(&store, None, 50, None).await);
    let answer = CachedAnswer {
        key: [1; 32],
        intent: "portfolio_summary".to_string(),
        params: json!({}),
        data_version: [2; 32],
        model: "made-up-model".to_string(),
        answer: json!({ "answer_markdown": "ok" }),
        created_at: start(),
    };
    must(store.put_cached(&answer).await);
    must(store.put_cached(&answer).await);
    must(store.get_cached(&[1; 32]).await);
    must(store.clear_cache().await);
    must(
        store
            .insert_call(&LlmCall {
                id: Uuid::new_v4(),
                created_at: start(),
                provider: "fake".to_string(),
                model: "made-up-model".to_string(),
                operation: LlmOperation::Categorize,
                effort: None,
                cache_hit: false,
                input_tokens: None,
                output_tokens: None,
                cache_read_tokens: None,
                cache_write_tokens: None,
                latency_ms: None,
                status: LlmCallStatus::Error,
            })
            .await,
    );
    must(store.telemetry(start()).await);
    must(
        store
            .save_category("XYZ", AssetCategory::Defi, CategoryOrigin::Llm, start())
            .await,
    );

    let forbidden = [
        "DELETE FROM proposals",
        "TRUNCATE proposals",
        "UPDATE proposals SET source = 'import:csv'",
        "UPDATE proposals SET batch_id = gen_random_uuid()",
        "UPDATE proposals SET rationale = 'diubah'",
        "UPDATE proposals SET created_at = now()",
        "DELETE FROM llm_calls",
        "UPDATE llm_calls SET status = 'ok'",
        "TRUNCATE llm_cache",
        "DROP TABLE proposals",
        "ALTER TABLE proposals DROP CONSTRAINT proposals_source_check",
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
async fn the_runtime_role_can_run_proposals_and_llm_bookkeeping_only() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let role = format!("ledger_runtime_test_{}", Uuid::new_v4().simple());
    let runtime_pool = connect_as_runtime_role(&database, &role).await;
    let regrant = sqlx::raw_sql(AssertSqlSafe(common::grants_script(&role, &database.name)))
        .execute(&database.pool)
        .await;

    let outcome = tokio::spawn(exercise_runtime_role(runtime_pool)).await;

    let admin_pool = database.admin_pool.clone();
    database.drop_database().await;
    must(
        sqlx::query(AssertSqlSafe(format!("DROP ROLE \"{role}\"")))
            .execute(&admin_pool)
            .await,
    );
    if let Err(error) = outcome {
        std::panic::resume_unwind(error.into_panic());
    }
    must(regrant);
}

#[tokio::test]
async fn store_errors_keep_their_sqlstate() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let created = must(
        create_proposals(
            &InMemoryLedgerStore::default(),
            &clock_at(0),
            ProposalSource::ImportCsv,
            "import",
            vec![buy_input("ABC", "1", "2", None)],
        )
        .await,
    );
    must(database.store.insert_proposals(&created.proposals).await);

    let duplicate = database.store.insert_proposals(&created.proposals).await;

    let error = duplicate
        .err()
        .unwrap_or_else(|| panic!("duplikat seharusnya ditolak"));
    assert_eq!(sqlstate(&error), Some("23505"));

    database.drop_database().await;
}

fn stored_after(previous: &[StoredEvent], event: Event, salt_byte: u8) -> StoredEvent {
    let salt = [salt_byte; 32];
    let payload = must(canonical_payload(&event).map_err(|error| format!("{error:?}")));
    let leaf = leaf_hash(&salt, &payload);
    let previous_chain = previous.last().map_or(GENESIS_HASH, |last| last.chain_hash);
    StoredEvent {
        event,
        salt,
        leaf_hash: leaf,
        chain_hash: chain_hash(&previous_chain, &leaf),
        hash_version: 1,
    }
}

fn raw_deposit(seq: u64, amount: &str) -> Event {
    Event {
        seq,
        event_type: EventType::Deposit,
        asset: None,
        quantity: None,
        price_usd: None,
        amount_usd: decimal(amount),
        fee_usd: Decimal::ZERO,
        note: None,
        reverses_seq: None,
        event_id: Some(Uuid::new_v4()),
        occurred_at: Some(start()),
        recorded_at: Some(start()),
        source: Some("manual".to_string()),
        to_asset: None,
        to_quantity: None,
    }
}

#[tokio::test]
async fn batch_appends_are_all_or_nothing_in_one_transaction() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let store = &database.store;

    let appended = must(
        store
            .append_batch_with(|stored| {
                let first = stored_after(stored, raw_deposit(1, "10"), 1);
                let second = stored_after(std::slice::from_ref(&first), raw_deposit(2, "5"), 2);
                Ok(vec![first, second])
            })
            .await,
    );
    assert_eq!(appended.len(), 2);
    assert_eq!(must(store.load_all().await), appended);

    let refused = store
        .append_batch_with(|_| Err(AppError::Store("made-up".to_string())))
        .await;
    assert!(matches!(refused, Err(AppError::Store(_))), "{refused:?}");

    let half_valid = store
        .append_batch_with(|stored| {
            let third = stored_after(stored, raw_deposit(3, "7"), 3);
            let clash = stored_after(std::slice::from_ref(&third), raw_deposit(3, "8"), 4);
            Ok(vec![third, clash])
        })
        .await;
    assert!(half_valid.is_err(), "{half_valid:?}");
    assert_eq!(must(store.load_all().await), appended);
    must(verify_history(store).await);

    database.drop_database().await;
}
