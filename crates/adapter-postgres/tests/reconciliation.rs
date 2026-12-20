mod common;

use std::collections::BTreeMap;
use std::str::FromStr;

use adapter_postgres::PostgresLedgerStore;
use chrono::{DateTime, Duration, TimeZone, Utc};
use common::{connect_as_runtime_role, TestDatabase};
use ledger_app::{
    draft_proposals_from_findings, reject_proposal_batch, resolve_reconciliation_finding,
    unresolve_reconciliation_finding, update_proposal_draft, AccountScope, Clock, DraftInput,
    ExchangeFill, ExchangeFillStore, ExchangeId, ExchangeSyncCursor, FillKind, IngestChannel,
    Proposal, ProposalDraft, ProposalSource, ProposalStatus, ProposalStore,
    ReconciliationResolutionStore, ResolutionStatus, SyncStream, TradeSide, WalletBalanceSnapshot,
};
use ledger_core::EventType;
use rust_decimal::Decimal;
use serde_json::json;
use sqlx::{AssertSqlSafe, PgPool, Row};
use uuid::Uuid;

struct FixedClock(DateTime<Utc>);

impl Clock for FixedClock {
    fn now(&self) -> DateTime<Utc> {
        self.0
    }
}

fn decimal(text: &str) -> Decimal {
    Decimal::from_str(text).unwrap_or_else(|error| panic!("{error}"))
}

fn utc(year: i32, month: u32, day: u32, hour: u32, minute: u32, second: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(year, month, day, hour, minute, second)
        .single()
        .unwrap_or_else(|| panic!("tanggal tidak sah"))
}

fn sample_fill(id: &str, exchange: ExchangeId, occurred_at: DateTime<Utc>) -> ExchangeFill {
    ExchangeFill {
        id: id.to_string(),
        exchange,
        ingest_channel: IngestChannel::Api,
        account_scope: AccountScope::Unified,
        kind: FillKind::Trade,
        external_order_id: Some("ord-pg-1".to_string()),
        external_exec_id: Some(id.to_string()),
        occurred_at,
        asset: "BTC".to_string(),
        quote_asset: Some("USDT".to_string()),
        side: Some(TradeSide::Buy),
        quantity: decimal("0.123456789012345678"),
        price_usd: Some(decimal("50000.12345678")),
        amount_usd: Some(decimal("6172.85469503")),
        fee: decimal("0.000123456789012345"),
        fee_asset: Some("BTC".to_string()),
        raw: json!({ "execId": id, "symbol": "BTCUSDT" }),
        imported_at: occurred_at + Duration::minutes(1),
    }
}

#[tokio::test]
async fn migration_0011_round_trips_fills_dedup_cursors_snapshots_and_revision() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let store = database.store.clone();
    let pool = database.pool.clone();

    let outcome = tokio::spawn(async move {
        let expected_versions: Vec<i64> = sqlx::migrate!()
            .iter()
            .map(|migration| migration.version)
            .collect();
        assert!(!expected_versions.is_empty());
        assert!(
            expected_versions
                .windows(2)
                .all(|pair| pair[0] < pair[1]),
            "migration versions must be strictly ascending: {expected_versions:?}"
        );
        assert!(expected_versions.contains(&11));
        let versions = store.applied_versions().await.unwrap();
        assert_eq!(versions, expected_versions);

        let index_exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM pg_indexes WHERE indexname = 'proposals_pending_recon_fp_idx')",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(index_exists);

        let t1 = utc(2026, 8, 1, 10, 0, 0);
        let t2 = utc(2026, 8, 5, 10, 0, 0);
        let fill_bybit = sample_fill("bybit:exec:pg-1", ExchangeId::Bybit, t1);
        let fill_binance = sample_fill("csv:binance:pg-2", ExchangeId::Binance, t2);

        let inserted = store
            .insert_fills(&[fill_bybit.clone(), fill_binance.clone()])
            .await
            .unwrap();
        assert_eq!(inserted, 2);

        let duplicate = store
            .insert_fills(std::slice::from_ref(&fill_bybit))
            .await
            .unwrap();
        assert_eq!(duplicate, 0);

        let bybit_only = store
            .load_fills(Some(ExchangeId::Bybit), None, None)
            .await
            .unwrap();
        assert_eq!(bybit_only, vec![fill_bybit.clone()]);

        let ranged = store
            .load_fills(None, Some(t2 - Duration::hours(1)), Some(t2 + Duration::hours(1)))
            .await
            .unwrap();
        assert_eq!(ranged, vec![fill_binance.clone()]);

        store
            .upsert_sync_cursor(&ExchangeSyncCursor {
                exchange: ExchangeId::Bybit,
                stream: SyncStream::SpotExecutions,
                synced_from: t1 + Duration::days(1),
                synced_to: t2 - Duration::days(1),
                last_cursor: Some("cur-1".to_string()),
            })
            .await
            .unwrap();
        store
            .upsert_sync_cursor(&ExchangeSyncCursor {
                exchange: ExchangeId::Bybit,
                stream: SyncStream::SpotExecutions,
                synced_from: t1,
                synced_to: t2,
                last_cursor: None,
            })
            .await
            .unwrap();
        let cursors = store
            .load_sync_cursors(Some(ExchangeId::Bybit))
            .await
            .unwrap();
        assert_eq!(cursors.len(), 1);
        assert_eq!(cursors[0].synced_from, t1);
        assert_eq!(cursors[0].synced_to, t2);
        assert_eq!(cursors[0].last_cursor.as_deref(), Some("cur-1"));

        let mut old_balances = BTreeMap::new();
        old_balances.insert("USDT".to_string(), decimal("100"));
        let mut new_balances = BTreeMap::new();
        new_balances.insert("USDT".to_string(), decimal("250.5"));
        let mut fund_balances = BTreeMap::new();
        fund_balances.insert("SOL".to_string(), decimal("4.25"));

        store
            .save_balance_snapshot(&WalletBalanceSnapshot {
                id: Uuid::new_v4(),
                exchange: ExchangeId::Bybit,
                account_scope: AccountScope::Unified,
                captured_at: t1,
                balances: old_balances,
            })
            .await
            .unwrap();
        store
            .save_balance_snapshot(&WalletBalanceSnapshot {
                id: Uuid::new_v4(),
                exchange: ExchangeId::Bybit,
                account_scope: AccountScope::Unified,
                captured_at: t2,
                balances: new_balances.clone(),
            })
            .await
            .unwrap();
        store
            .save_balance_snapshot(&WalletBalanceSnapshot {
                id: Uuid::new_v4(),
                exchange: ExchangeId::Bybit,
                account_scope: AccountScope::Fund,
                captured_at: t1,
                balances: fund_balances.clone(),
            })
            .await
            .unwrap();

        let latest = store
            .latest_balance_snapshots(Some(ExchangeId::Bybit))
            .await
            .unwrap();
        assert_eq!(latest.len(), 2);
        let unified = latest
            .iter()
            .find(|snap| snap.account_scope == AccountScope::Unified)
            .unwrap();
        let fund = latest
            .iter()
            .find(|snap| snap.account_scope == AccountScope::Fund)
            .unwrap();
        assert_eq!(unified.captured_at, t2);
        assert_eq!(unified.balances, new_balances);
        assert_eq!(fund.balances, fund_balances);

        let rev = store.reconciliation_revision().await.unwrap();
        assert_eq!(rev.fill_count, 2);
        assert_eq!(rev.latest_fill_imported_at, Some(fill_binance.imported_at));
        assert_eq!(rev.latest_snapshot_at, Some(t2));
        assert_eq!(rev.resolution_count, 0);
        assert_eq!(rev.latest_resolution_updated_at, None);
    })
    .await;

    database.drop_database().await;
    if let Err(error) = outcome {
        std::panic::resume_unwind(error.into_panic());
    }
}

#[tokio::test]
async fn resolutions_crud_and_pending_reconciliation_batches_work_in_postgres() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let store = database.store.clone();

    let outcome = tokio::spawn(async move {
        let t1 = utc(2026, 8, 2, 10, 0, 0);
        let t2 = utc(2026, 8, 3, 10, 0, 0);
        let fp = "b".repeat(64);

        let created = resolve_reconciliation_finding(
            &store,
            &FixedClock(t1),
            &fp,
            ResolutionStatus::Ignored,
            "abaikan dulu",
            None,
        )
        .await
        .unwrap();
        assert_eq!(created.created_at, t1);
        assert_eq!(created.updated_at, t1);

        let batch_ref = Uuid::new_v4();
        let updated = resolve_reconciliation_finding(
            &store,
            &FixedClock(t2),
            &fp,
            ResolutionStatus::Resolved,
            "selesai ditinjau",
            Some(batch_ref),
        )
        .await
        .unwrap();
        assert_eq!(updated.created_at, t1);
        assert_eq!(updated.updated_at, t2);
        assert_eq!(updated.status, ResolutionStatus::Resolved);
        assert_eq!(updated.proposal_batch_id, Some(batch_ref));

        let loaded = store.load_resolutions().await.unwrap();
        assert_eq!(loaded.get(&fp), Some(&updated));

        let rev = store.reconciliation_revision().await.unwrap();
        assert_eq!(rev.resolution_count, 1);
        assert_eq!(rev.latest_resolution_updated_at, Some(t2));

        assert!(unresolve_reconciliation_finding(&store, &fp).await.unwrap());
        assert!(!unresolve_reconciliation_finding(&store, &fp).await.unwrap());
        assert!(store.load_resolutions().await.unwrap().is_empty());

        store
            .insert_fills(&[sample_fill("bybit:exec:prop-1", ExchangeId::Bybit, t1)])
            .await
            .unwrap();
        let diff = ledger_app::reconciliation_diff(
            &store,
            &store,
            &store,
            &store,
            &store,
            &ledger_app::ReconciliationQuery::default(),
        )
        .await
        .unwrap();
        let finding_fp = diff.findings[0].fingerprint.clone();

        let batch = draft_proposals_from_findings(
            &store,
            &store,
            &store,
            &store,
            &store,
            &FixedClock(t2),
            std::slice::from_ref(&finding_fp),
            Some("usulan dari postgres"),
        )
        .await
        .unwrap();
        assert_eq!(batch.proposals[0].source, ProposalSource::Reconciliation);
        assert_eq!(
            batch.proposals[0].reconciliation_fingerprint.as_deref(),
            Some(finding_fp.as_str())
        );

        let pending = store
            .pending_reconciliation_batches(std::slice::from_ref(&finding_fp))
            .await
            .unwrap();
        assert_eq!(pending.get(&finding_fp), Some(&batch.batch_id));

        let edited = update_proposal_draft(
            &store,
            &FixedClock(t2 + Duration::minutes(1)),
            batch.proposals[0].id,
            DraftInput {
                event_type: EventType::Buy,
                asset: Some("BTC".to_string()),
                quantity: Some(decimal("0.1")),
                price_usd: Some(decimal("50000")),
                amount_usd: Some(decimal("5000")),
                fee_usd: Some(decimal("5")),
                note: Some("diubah".to_string()),
                reverses_seq: None,
                occurred_at: t1,
                warnings: Vec::new(),
                to_asset: None,
                to_quantity: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(
            edited.reconciliation_fingerprint.as_deref(),
            Some(finding_fp.as_str())
        );

        reject_proposal_batch(
            &store,
            &FixedClock(t2 + Duration::minutes(2)),
            batch.batch_id,
        )
        .await
        .unwrap();
        let after_reject = store
            .pending_reconciliation_batches(&[finding_fp])
            .await
            .unwrap();
        assert!(after_reject.is_empty());
    })
    .await;

    database.drop_database().await;
    if let Err(error) = outcome {
        std::panic::resume_unwind(error.into_panic());
    }
}

async fn exercise_runtime_reconciliation_grants(runtime_pool: PgPool) {
    let store = PostgresLedgerStore::from_pool(runtime_pool.clone());
    let t1 = utc(2026, 8, 1, 10, 0, 0);

    let inserted = store
        .insert_fills(&[sample_fill("bybit:exec:rt-1", ExchangeId::Bybit, t1)])
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    assert_eq!(inserted, 1);

    store
        .upsert_sync_cursor(&ExchangeSyncCursor {
            exchange: ExchangeId::Bybit,
            stream: SyncStream::SpotExecutions,
            synced_from: t1,
            synced_to: t1 + Duration::hours(1),
            last_cursor: None,
        })
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));

    let mut balances = BTreeMap::new();
    balances.insert("USDT".to_string(), decimal("1000"));
    store
        .save_balance_snapshot(&WalletBalanceSnapshot {
            id: Uuid::new_v4(),
            exchange: ExchangeId::Bybit,
            account_scope: AccountScope::Unified,
            captured_at: t1,
            balances,
        })
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));

    let fp = "c".repeat(64);
    resolve_reconciliation_finding(
        &store,
        &FixedClock(t1),
        &fp,
        ResolutionStatus::Ignored,
        "izin runtime ok",
        None,
    )
    .await
    .unwrap_or_else(|error| panic!("{error:?}"));
    assert!(unresolve_reconciliation_finding(&store, &fp)
        .await
        .unwrap_or_else(|error| panic!("{error:?}")));

    let proposal_id = Uuid::new_v4();
    let batch_id = Uuid::new_v4();
    store
        .insert_proposals(&[Proposal {
            id: proposal_id,
            batch_id,
            batch_ord: 0,
            created_at: t1,
            updated_at: t1,
            decided_at: None,
            source: ProposalSource::Reconciliation,
            draft: ProposalDraft {
                event_type: EventType::Deposit,
                asset: None,
                quantity: None,
                price_usd: None,
                amount_usd: decimal("100"),
                fee_usd: Decimal::ZERO,
                note: None,
                reverses_seq: None,
                occurred_at: t1,
                source: ProposalSource::Reconciliation,
                to_asset: None,
                to_quantity: None,
            },
            rationale: "uji grant".to_string(),
            warnings: Vec::new(),
            status: ProposalStatus::Pending,
            resulting_seq: None,
            reconciliation_fingerprint: Some(fp.clone()),
        }])
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));

    for forbidden in [
        "UPDATE exchange_fills SET asset = 'ETH'",
        "DELETE FROM exchange_fills",
        "UPDATE exchange_balance_snapshots SET account_scope = 'fund'",
        "DELETE FROM exchange_balance_snapshots",
        &format!(
            "UPDATE proposals SET reconciliation_fingerprint = '{}' WHERE id = '{}'",
            "d".repeat(64),
            proposal_id
        ),
    ] {
        let error = match sqlx::query(AssertSqlSafe(forbidden.to_string()))
            .execute(&runtime_pool)
            .await
        {
            Ok(_) => panic!("seharusnya ditolak: {forbidden}"),
            Err(error) => error,
        };
        let code = error
            .as_database_error()
            .and_then(|db_error| db_error.code())
            .map(|code| code.to_string());
        assert_eq!(code.as_deref(), Some("42501"), "{forbidden}: {error}");
    }
    runtime_pool.close().await;
}

#[tokio::test]
async fn triggers_block_mutation_and_runtime_role_grants_are_least_privilege() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let owner_pool = database.pool.clone();
    let owner_store = database.store.clone();
    let role = format!("ledger_recon_rt_{}", Uuid::new_v4().simple());
    let runtime_pool = connect_as_runtime_role(&database, &role).await;

    let outcome = tokio::spawn(async move {
        let t1 = utc(2026, 8, 1, 10, 0, 0);
        owner_store
            .insert_fills(&[sample_fill("bybit:exec:owner-1", ExchangeId::Bybit, t1)])
            .await
            .unwrap();
        let mut balances = BTreeMap::new();
        balances.insert("USDT".to_string(), decimal("500"));
        owner_store
            .save_balance_snapshot(&WalletBalanceSnapshot {
                id: Uuid::new_v4(),
                exchange: ExchangeId::Bybit,
                account_scope: AccountScope::Fund,
                captured_at: t1,
                balances,
            })
            .await
            .unwrap();

        for statement in [
            "UPDATE exchange_fills SET asset = 'ETH'",
            "DELETE FROM exchange_fills",
            "TRUNCATE exchange_fills",
            "UPDATE exchange_balance_snapshots SET account_scope = 'unified'",
            "DELETE FROM exchange_balance_snapshots",
            "TRUNCATE exchange_balance_snapshots",
        ] {
            let error = sqlx::query(statement)
                .execute(&owner_pool)
                .await
                .unwrap_err();
            let message = error.to_string().to_lowercase();
            assert!(
                message.contains("append-only") || message.contains("forbid"),
                "{statement}: {error}"
            );
        }

        let fill_count: i64 = sqlx::query("SELECT COUNT(*) AS c FROM exchange_fills")
            .fetch_one(&owner_pool)
            .await
            .unwrap()
            .get("c");
        assert_eq!(fill_count, 1);

        exercise_runtime_reconciliation_grants(runtime_pool).await;
    })
    .await;

    let admin_pool = database.admin_pool.clone();
    database.drop_database().await;
    sqlx::query(AssertSqlSafe(format!("DROP ROLE \"{role}\"")))
        .execute(&admin_pool)
        .await
        .unwrap_or_else(|error| panic!("DROP ROLE gagal: {error}"));
    if let Err(error) = outcome {
        std::panic::resume_unwind(error.into_panic());
    }
}
