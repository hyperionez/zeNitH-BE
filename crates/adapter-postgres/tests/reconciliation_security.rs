use std::collections::BTreeMap;
use std::fmt::Display;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use adapter_postgres::PostgresLedgerStore;
use chrono::{DateTime, TimeZone, Utc};
use ledger_app::{
    draft_proposals_from_findings, reconciliation_diff, reject_proposal_batch,
    resolve_reconciliation_finding, sync_exchange, unresolve_reconciliation_finding, AccountScope,
    AppError, Clock, ExchangeApiKeyInfo, ExchangeClientError, ExchangeErrorKind, ExchangeFill,
    ExchangeFillStore, ExchangeId, ExchangeSource, ExchangeSyncBatch, ExchangeSyncCursor, FillKind,
    IngestChannel, NoSyncProgress, ProposalStore, ReconciliationQuery, ResolutionStatus, Sleeper,
    SyncProgressSink, SyncStream, TradeSide, WalletBalanceSnapshot,
};
use rust_decimal::Decimal;
use serde_json::json;
use sqlx::{AssertSqlSafe, Row};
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
struct NoopSleeper;

impl Sleeper for NoopSleeper {
    async fn sleep(&self, _duration: Duration) {}
}

struct PartialFailExchange {
    first_slice_end: DateTime<Utc>,
    first_slice_fill: ExchangeFill,
}

impl ExchangeSource for PartialFailExchange {
    fn exchange(&self) -> ExchangeId {
        ExchangeId::Bybit
    }

    async fn verify_read_only_key(
        &self,
        _now: DateTime<Utc>,
    ) -> Result<ExchangeApiKeyInfo, AppError> {
        Ok(ExchangeApiKeyInfo {
            exchange: ExchangeId::Bybit,
            read_only: true,
            is_unified_account: true,
            expires_at: None,
            expires_soon: false,
            has_ip_restriction: true,
        })
    }

    async fn fetch_fills(
        &self,
        from: DateTime<Utc>,
        _to: DateTime<Utc>,
        _sleeper: &impl Sleeper,
        _progress: &impl SyncProgressSink,
    ) -> Result<ExchangeSyncBatch, AppError> {
        Ok(ExchangeSyncBatch {
            fills: vec![self.first_slice_fill.clone()],
            coverage: vec![ExchangeSyncCursor {
                exchange: ExchangeId::Bybit,
                stream: SyncStream::SpotExecutions,
                synced_from: from,
                synced_to: self.first_slice_end,
                last_cursor: None,
            }],
            failure: Some(ExchangeClientError::new(
                ExchangeErrorKind::Network,
                "koneksi terputus di slice kedua",
            )),
        })
    }

    async fn fetch_wallet_balances(
        &self,
        _now: DateTime<Utc>,
        _sleeper: &impl Sleeper,
        _progress: &impl SyncProgressSink,
    ) -> Result<Vec<WalletBalanceSnapshot>, AppError> {
        Ok(Vec::new())
    }
}

fn must<T, E: Display>(result: Result<T, E>) -> T {
    result.unwrap_or_else(|error| panic!("{error}"))
}

fn decimal(text: &str) -> Decimal {
    must(Decimal::from_str(text))
}

fn fixed_time(day: u32, hour: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 8, day, hour, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("invalid timestamp"))
}

fn sample_fill(id: &str, occurred_at: DateTime<Utc>) -> ExchangeFill {
    ExchangeFill {
        id: id.to_string(),
        exchange: ExchangeId::Bybit,
        ingest_channel: IngestChannel::Api,
        account_scope: AccountScope::Unified,
        kind: FillKind::Trade,
        external_order_id: Some(format!("ord-{id}")),
        external_exec_id: Some(id.to_string()),
        occurred_at,
        asset: "SOL".to_string(),
        quote_asset: Some("USDT".to_string()),
        side: Some(TradeSide::Buy),
        quantity: decimal("2"),
        price_usd: Some(decimal("150")),
        amount_usd: Some(decimal("300")),
        fee: decimal("0.3"),
        fee_asset: Some("USDT".to_string()),
        raw: json!({ "orderId": id }),
        imported_at: fixed_time(10, 0),
    }
}

fn sample_snapshot(captured_at: DateTime<Utc>) -> WalletBalanceSnapshot {
    let mut balances = BTreeMap::new();
    balances.insert("USDT".to_string(), decimal("1000"));
    balances.insert("SOL".to_string(), decimal("2"));
    WalletBalanceSnapshot {
        id: Uuid::new_v4(),
        exchange: ExchangeId::Bybit,
        account_scope: AccountScope::Unified,
        captured_at,
        balances,
    }
}

#[tokio::test]
async fn append_only_triggers_forbid_mutation_on_fills_and_balance_snapshots() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let fill = sample_fill("bybit:exec:immutable-1", fixed_time(1, 10));
    let snapshot = sample_snapshot(fixed_time(1, 12));
    must(
        database
            .store
            .insert_fills(std::slice::from_ref(&fill))
            .await,
    );
    must(database.store.save_balance_snapshot(&snapshot).await);

    let mut failures = Vec::new();
    for (label, statement) in [
        (
            "UPDATE exchange_fills",
            "UPDATE exchange_fills SET quantity = 999 WHERE id = $1",
        ),
        (
            "DELETE exchange_fills",
            "DELETE FROM exchange_fills WHERE id = $1",
        ),
    ] {
        if sqlx::query(statement)
            .bind(&fill.id)
            .execute(&database.pool)
            .await
            .is_ok()
        {
            failures.push(label);
        }
    }
    if sqlx::query("TRUNCATE TABLE exchange_fills")
        .execute(&database.pool)
        .await
        .is_ok()
    {
        failures.push("TRUNCATE exchange_fills");
    }

    for (label, statement) in [
        (
            "UPDATE exchange_balance_snapshots",
            "UPDATE exchange_balance_snapshots SET balances = '{}'::jsonb WHERE id = $1",
        ),
        (
            "DELETE exchange_balance_snapshots",
            "DELETE FROM exchange_balance_snapshots WHERE id = $1",
        ),
    ] {
        if sqlx::query(statement)
            .bind(snapshot.id)
            .execute(&database.pool)
            .await
            .is_ok()
        {
            failures.push(label);
        }
    }
    if sqlx::query("TRUNCATE TABLE exchange_balance_snapshots")
        .execute(&database.pool)
        .await
        .is_ok()
    {
        failures.push("TRUNCATE exchange_balance_snapshots");
    }

    let remaining_fills = must(database.store.load_fills(None, None, None).await).len();
    let remaining_snapshots = must(database.store.latest_balance_snapshots(None).await).len();
    database.drop_database().await;

    assert!(
        failures.is_empty(),
        "append-only trigger bypassed: {failures:?}"
    );
    assert_eq!(remaining_fills, 1);
    assert_eq!(remaining_snapshots, 1);
}

#[tokio::test]
async fn runtime_role_grants_enforce_least_privilege_on_reconciliation_and_proposal_fingerprint() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let runtime_role = format!("ledger_runtime_recon_{}", Uuid::new_v4().simple());
    let runtime_pool = connect_as_runtime_role(&database, &runtime_role).await;
    let runtime_store = PostgresLedgerStore::from_pool(runtime_pool.clone());
    let clock = FixedClock(fixed_time(10, 0));

    let mut failures = Vec::new();

    let fill = sample_fill("bybit:exec:runtime-1", fixed_time(2, 10));
    if runtime_store
        .insert_fills(std::slice::from_ref(&fill))
        .await
        .is_err()
    {
        failures.push("runtime INSERT exchange_fills failed");
    }
    if runtime_store.load_fills(None, None, None).await.is_err() {
        failures.push("runtime SELECT exchange_fills failed");
    }
    let cursor = ExchangeSyncCursor {
        exchange: ExchangeId::Bybit,
        stream: SyncStream::SpotExecutions,
        synced_from: fixed_time(1, 0),
        synced_to: fixed_time(2, 0),
        last_cursor: None,
    };
    if runtime_store.upsert_sync_cursor(&cursor).await.is_err() {
        failures.push("runtime UPSERT exchange_sync_cursors failed");
    }
    let snapshot = sample_snapshot(fixed_time(2, 12));
    if runtime_store
        .save_balance_snapshot(&snapshot)
        .await
        .is_err()
    {
        failures.push("runtime INSERT exchange_balance_snapshots failed");
    }

    let diff = must(
        reconciliation_diff(
            &runtime_store,
            &runtime_store,
            &runtime_store,
            &runtime_store,
            &runtime_store,
            &ReconciliationQuery::default(),
        )
        .await,
    );
    let finding = diff
        .findings
        .iter()
        .find(|item| item.proposable)
        .unwrap_or_else(|| panic!("expected proposable finding"));
    let created = must(
        draft_proposals_from_findings(
            &runtime_store,
            &runtime_store,
            &runtime_store,
            &runtime_store,
            &runtime_store,
            &clock,
            std::slice::from_ref(&finding.fingerprint),
            Some("uji least privilege"),
        )
        .await,
    );
    let proposal_id = created.proposals[0].id;

    if resolve_reconciliation_finding(
        &runtime_store,
        &clock,
        &finding.fingerprint,
        ResolutionStatus::Ignored,
        "catatan uji",
        None,
    )
    .await
    .is_err()
    {
        failures.push("runtime UPSERT reconciliation_resolutions failed");
    }
    if unresolve_reconciliation_finding(&runtime_store, &finding.fingerprint)
        .await
        .is_err()
    {
        failures.push("runtime DELETE reconciliation_resolutions failed");
    }

    let forbidden_statements = [
        (
            "runtime UPDATE exchange_fills",
            "UPDATE exchange_fills SET quantity = 1",
        ),
        (
            "runtime DELETE exchange_fills",
            "DELETE FROM exchange_fills",
        ),
        (
            "runtime TRUNCATE exchange_fills",
            "TRUNCATE TABLE exchange_fills",
        ),
        (
            "runtime UPDATE exchange_balance_snapshots",
            "UPDATE exchange_balance_snapshots SET balances = '{}'::jsonb",
        ),
        (
            "runtime DELETE exchange_balance_snapshots",
            "DELETE FROM exchange_balance_snapshots",
        ),
        (
            "runtime TRUNCATE exchange_balance_snapshots",
            "TRUNCATE TABLE exchange_balance_snapshots",
        ),
        (
            "runtime DELETE exchange_sync_cursors",
            "DELETE FROM exchange_sync_cursors",
        ),
        (
            "runtime TRUNCATE exchange_sync_cursors",
            "TRUNCATE TABLE exchange_sync_cursors",
        ),
    ];
    for (label, statement) in forbidden_statements {
        if sqlx::query(statement).execute(&runtime_pool).await.is_ok() {
            failures.push(label);
        }
    }

    let mutate_fp =
        sqlx::query("UPDATE proposals SET reconciliation_fingerprint = $1 WHERE id = $2")
            .bind("b".repeat(64))
            .bind(proposal_id)
            .execute(&runtime_pool)
            .await;
    if mutate_fp.is_ok() {
        failures.push("runtime UPDATE proposals.reconciliation_fingerprint must be denied");
    }

    runtime_pool.close().await;
    let admin_pool = database.admin_pool.clone();
    database.drop_database().await;
    let drop_role = format!("DROP ROLE IF EXISTS \"{runtime_role}\"");
    let _ = sqlx::query(AssertSqlSafe(drop_role))
        .execute(&admin_pool)
        .await;

    assert!(
        failures.is_empty(),
        "least-privilege grant failures: {failures:?}"
    );
}

#[tokio::test]
async fn proposals_source_check_fingerprint_check_and_partial_index_work() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let mut failures = Vec::new();
    let draft_json = r#"{"event_type":"DEPOSIT","asset":null,"quantity":null,"price_usd":null,"amount_usd":"100","fee_usd":"0","note":null,"reverses_seq":null,"occurred_at":"2026-08-01T00:00:00Z","source":"proposal:reconciliation"}"#;

    for bad_source in ["proposal:evil", "manual", "exchange:bybit", ""] {
        let inserted = sqlx::query(
            "INSERT INTO proposals (id, batch_id, batch_ord, created_at, updated_at, source, draft, rationale, warnings, status, reconciliation_fingerprint) \
             VALUES ($1, $2, 0, now(), now(), $3, $4::jsonb, 'uji', '[]'::jsonb, 'PENDING', NULL)",
        )
        .bind(Uuid::new_v4())
        .bind(Uuid::new_v4())
        .bind(bad_source)
        .bind(draft_json)
        .execute(&database.pool)
        .await;
        if inserted.is_ok() {
            failures.push(format!("invalid source accepted: {bad_source}"));
        }
    }

    for bad_fp in ["short", &"a".repeat(63), &"a".repeat(65)] {
        let inserted = sqlx::query(
            "INSERT INTO proposals (id, batch_id, batch_ord, created_at, updated_at, source, draft, rationale, warnings, status, reconciliation_fingerprint) \
             VALUES ($1, $2, 0, now(), now(), 'proposal:reconciliation', $3::jsonb, 'uji', '[]'::jsonb, 'PENDING', $4)",
        )
        .bind(Uuid::new_v4())
        .bind(Uuid::new_v4())
        .bind(draft_json)
        .bind(bad_fp)
        .execute(&database.pool)
        .await;
        if inserted.is_ok() {
            failures.push(format!(
                "invalid reconciliation_fingerprint length accepted: {bad_fp}"
            ));
        }
    }

    let index_row = sqlx::query(
        "SELECT indexdef FROM pg_indexes WHERE tablename = 'proposals' AND indexname = 'proposals_pending_recon_fp_idx'",
    )
    .fetch_optional(&database.pool)
    .await;
    match index_row {
        Ok(Some(row)) => {
            let def: String = row.try_get("indexdef").unwrap_or_default();
            if !def.contains("PENDING") || !def.contains("reconciliation_fingerprint") {
                failures.push(format!("unexpected partial index definition: {def}"));
            }
        }
        other => failures.push(format!("missing partial index: {other:?}")),
    }

    let fill = sample_fill("bybit:exec:idx-check", fixed_time(3, 10));
    must(
        database
            .store
            .insert_fills(std::slice::from_ref(&fill))
            .await,
    );
    let diff = must(
        reconciliation_diff(
            &database.store,
            &database.store,
            &database.store,
            &database.store,
            &database.store,
            &ReconciliationQuery::default(),
        )
        .await,
    );
    let fp = diff.findings[0].fingerprint.clone();
    let clock = FixedClock(fixed_time(10, 0));
    let batch = must(
        draft_proposals_from_findings(
            &database.store,
            &database.store,
            &database.store,
            &database.store,
            &database.store,
            &clock,
            std::slice::from_ref(&fp),
            Some("uji partial index"),
        )
        .await,
    );
    let pending_before = must(
        database
            .store
            .pending_reconciliation_batches(std::slice::from_ref(&fp))
            .await,
    );
    if pending_before.get(&fp) != Some(&batch.batch_id) {
        failures.push("pending_reconciliation_batches missed PENDING batch".to_string());
    }
    must(reject_proposal_batch(&database.store, &clock, batch.batch_id).await);
    let pending_after = must(
        database
            .store
            .pending_reconciliation_batches(std::slice::from_ref(&fp))
            .await,
    );
    if !pending_after.is_empty() {
        failures.push("rejected batch still returned as pending".to_string());
    }

    database.drop_database().await;
    assert!(
        failures.is_empty(),
        "constraint/index failures: {failures:?}"
    );
}

#[tokio::test]
async fn partial_sync_failure_persists_completed_slice_without_advancing_cursor_past_it() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let from = fixed_time(1, 0);
    let mid = fixed_time(8, 0);
    let to = fixed_time(15, 0);
    let source = PartialFailExchange {
        first_slice_end: mid,
        first_slice_fill: sample_fill("bybit:exec:partial-slice-1", fixed_time(3, 10)),
    };
    let clock = FixedClock(fixed_time(16, 0));
    let result = sync_exchange(
        &source,
        &database.store,
        &clock,
        &NoopSleeper,
        &NoSyncProgress,
        from,
        to,
    )
    .await;

    let fills = must(
        database
            .store
            .load_fills(Some(ExchangeId::Bybit), None, None)
            .await,
    );
    let cursors = must(
        database
            .store
            .load_sync_cursors(Some(ExchangeId::Bybit))
            .await,
    );
    let snapshots = must(
        database
            .store
            .latest_balance_snapshots(Some(ExchangeId::Bybit))
            .await,
    );
    database.drop_database().await;

    assert!(matches!(result, Err(AppError::Exchange(_))));
    assert_eq!(fills.len(), 1);
    assert_eq!(cursors.len(), 1);
    assert_eq!(cursors[0].stream, SyncStream::SpotExecutions);
    assert_eq!(cursors[0].synced_from, from);
    assert_eq!(cursors[0].synced_to, mid);
    assert!(snapshots.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_draft_proposals_for_same_finding_never_create_duplicate_pending_batches() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let fill = sample_fill("bybit:exec:race-target", fixed_time(4, 10));
    must(
        database
            .store
            .insert_fills(std::slice::from_ref(&fill))
            .await,
    );
    let diff = must(
        reconciliation_diff(
            &database.store,
            &database.store,
            &database.store,
            &database.store,
            &database.store,
            &ReconciliationQuery::default(),
        )
        .await,
    );
    let fp = diff
        .findings
        .iter()
        .find(|item| item.proposable)
        .unwrap_or_else(|| panic!("expected proposable finding"))
        .fingerprint
        .clone();

    let barrier = Arc::new(tokio::sync::Barrier::new(8));
    let mut handles = Vec::new();
    for _ in 0..8 {
        let pool = database.pool.clone();
        let store = PostgresLedgerStore::from_pool(pool.clone());
        let fingerprint = fp.clone();
        let sync_barrier = Arc::clone(&barrier);
        handles.push(tokio::spawn(async move {
            let _ = sqlx::query("SELECT pg_sleep(0.05)").execute(&pool).await;
            let clock = FixedClock(fixed_time(10, 0));
            sync_barrier.wait().await;
            draft_proposals_from_findings(
                &store,
                &store,
                &store,
                &store,
                &store,
                &clock,
                std::slice::from_ref(&fingerprint),
                Some("uji balapan double submit"),
            )
            .await
        }));
    }

    let mut created_count = 0usize;
    let mut conflict_count = 0usize;
    let mut unexpected_errors = Vec::new();
    for handle in handles {
        match handle.await.unwrap_or_else(|error| panic!("{error}")) {
            Ok(_) => created_count += 1,
            Err(AppError::ProposalConflict { .. }) => conflict_count += 1,
            Err(other) => unexpected_errors.push(other.to_string()),
        }
    }

    let distinct_pending_batches: i64 = sqlx::query_scalar(
        "SELECT COUNT(DISTINCT batch_id) FROM proposals WHERE status = 'PENDING' AND reconciliation_fingerprint = $1",
    )
    .bind(&fp)
    .fetch_one(&database.pool)
    .await
    .unwrap_or_else(|error| panic!("{error}"));

    database.drop_database().await;

    assert!(
        unexpected_errors.is_empty(),
        "unexpected errors during race test: {unexpected_errors:?}"
    );
    assert_eq!(
        distinct_pending_batches, 1,
        "TOCTOU race created {distinct_pending_batches} distinct PENDING batches for same finding (created={created_count}, conflicts={conflict_count})"
    );
    assert_eq!(created_count, 1);
    assert_eq!(conflict_count, 7);
}
