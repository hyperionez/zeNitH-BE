use std::fmt::Display;
use std::str::FromStr;
use std::sync::atomic::{AtomicU8, Ordering};

use adapter_postgres::PostgresLedgerStore;
use chrono::{DateTime, Duration, TimeZone, Utc};
use ledger_app::{
    approve_proposal_batch, create_proposals, record_event, reject_proposal_batch,
    update_proposal_draft, AppError, Clock, DraftInput, EventDraft, ExportedEvent, LedgerExport,
    LedgerStore, ProposalSource, SaltSource, Settings, MANUAL_SOURCE,
};
use ledger_core::EventType;
use ledger_hash::Hash;
use rust_decimal::Decimal;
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

fn decimal(text: &str) -> Decimal {
    must(Decimal::from_str(text))
}

fn start() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 7, 1, 9, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("invalid timestamp"))
}

fn clock(hours: i64) -> FixedClock {
    FixedClock(start() + Duration::hours(hours))
}

struct RawEventRow<'a> {
    seq: i64,
    event_type: &'a str,
    asset: Option<&'a str>,
    quantity: Option<Decimal>,
    price_usd: Option<Decimal>,
    amount_usd: Decimal,
    fee_usd: Decimal,
    to_asset: Option<&'a str>,
    to_quantity: Option<Decimal>,
    hash_version: i16,
}

async fn try_insert_raw(pool: &PgPool, row: &RawEventRow<'_>) -> Result<(), sqlx::Error> {
    let salt = [7_u8; 32];
    let leaf = [8_u8; 32];
    let chain = [9_u8; 32];
    let mut tx = pool.begin().await?;
    let result = sqlx::query(
        "INSERT INTO events (seq, event_id, type, occurred_at, recorded_at, \
         asset, quantity, price_usd, amount_usd, fee_usd, source, note, reverses_seq, \
         hash_version, salt, leaf_hash, chain_hash, to_asset, to_quantity) \
         VALUES ($1, $2, $3::text::event_type, $4, $4, $5, $6, $7, $8, $9, 'manual', NULL, NULL, \
         $10, $11, $12, $13, $14, $15)",
    )
    .bind(row.seq)
    .bind(Uuid::new_v4())
    .bind(row.event_type)
    .bind(start())
    .bind(row.asset)
    .bind(row.quantity)
    .bind(row.price_usd)
    .bind(row.amount_usd)
    .bind(row.fee_usd)
    .bind(row.hash_version)
    .bind(salt.as_slice())
    .bind(leaf.as_slice())
    .bind(chain.as_slice())
    .bind(row.to_asset)
    .bind(row.to_quantity)
    .execute(&mut *tx)
    .await
    .map(|_| ());
    let _ = tx.rollback().await;
    result
}

async fn try_insert_raw_default_hash_version(
    pool: &PgPool,
    row: &RawEventRow<'_>,
) -> Result<(), sqlx::Error> {
    let salt = [7_u8; 32];
    let leaf = [8_u8; 32];
    let chain = [9_u8; 32];
    let mut tx = pool.begin().await?;
    let result = sqlx::query(
        "INSERT INTO events (seq, event_id, type, occurred_at, recorded_at, \
         asset, quantity, price_usd, amount_usd, fee_usd, source, note, reverses_seq, \
         salt, leaf_hash, chain_hash, to_asset, to_quantity) \
         VALUES ($1, $2, $3::text::event_type, $4, $4, $5, $6, $7, $8, $9, 'manual', NULL, NULL, \
         $10, $11, $12, $13, $14)",
    )
    .bind(row.seq)
    .bind(Uuid::new_v4())
    .bind(row.event_type)
    .bind(start())
    .bind(row.asset)
    .bind(row.quantity)
    .bind(row.price_usd)
    .bind(row.amount_usd)
    .bind(row.fee_usd)
    .bind(salt.as_slice())
    .bind(leaf.as_slice())
    .bind(chain.as_slice())
    .bind(row.to_asset)
    .bind(row.to_quantity)
    .execute(&mut *tx)
    .await
    .map(|_| ());
    let _ = tx.rollback().await;
    result
}

fn is_check_violation(result: &Result<(), sqlx::Error>) -> bool {
    matches!(
        result,
        Err(sqlx::Error::Database(database_error))
            if database_error.code().as_deref() == Some("23514")
    )
}

fn base_swap_row(seq: i64) -> RawEventRow<'static> {
    RawEventRow {
        seq,
        event_type: "SWAP",
        asset: Some("ETH"),
        quantity: Some(decimal("1")),
        price_usd: None,
        amount_usd: decimal("1200"),
        fee_usd: decimal("2"),
        to_asset: Some("BTC"),
        to_quantity: Some(decimal("0.02")),
        hash_version: 2,
    }
}

#[tokio::test]
async fn database_check_constraints_reject_invalid_swap_and_hash_version_rows() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let mut failures = Vec::new();
    let baseline = try_insert_raw(&database.pool, &base_swap_row(1)).await;
    if let Err(error) = baseline {
        failures.push(format!("baseline valid swap row failed: {error}"));
    }
    let legacy_v1_buy = RawEventRow {
        seq: 1,
        event_type: "BUY",
        asset: Some("eth"),
        quantity: Some(decimal("1")),
        price_usd: Some(decimal("1000")),
        amount_usd: decimal("1000"),
        fee_usd: Decimal::ZERO,
        to_asset: None,
        to_quantity: None,
        hash_version: 1,
    };
    if let Err(error) = try_insert_raw(&database.pool, &legacy_v1_buy).await {
        failures.push(format!("legacy v1 buy row unexpectedly rejected: {error}"));
    }
    let default_version_swap =
        try_insert_raw_default_hash_version(&database.pool, &base_swap_row(1)).await;
    if !is_check_violation(&default_version_swap) {
        failures.push(format!(
            "swap relying on default hash_version 1: {default_version_swap:?}"
        ));
    }
    let cases: Vec<(&str, RawEventRow<'_>)> = vec![
        (
            "swap asset USDT",
            RawEventRow {
                asset: Some("USDT"),
                ..base_swap_row(1)
            },
        ),
        (
            "swap asset usdt",
            RawEventRow {
                asset: Some("usdt"),
                ..base_swap_row(1)
            },
        ),
        (
            "swap asset Usdt",
            RawEventRow {
                asset: Some("Usdt"),
                ..base_swap_row(1)
            },
        ),
        (
            "swap asset padded USDT",
            RawEventRow {
                asset: Some(" USDT "),
                ..base_swap_row(1)
            },
        ),
        (
            "swap to_asset USDT",
            RawEventRow {
                to_asset: Some("USDT"),
                ..base_swap_row(1)
            },
        ),
        (
            "swap to_asset usdt",
            RawEventRow {
                to_asset: Some("usdt"),
                ..base_swap_row(1)
            },
        ),
        (
            "swap to_asset Usdt",
            RawEventRow {
                to_asset: Some("Usdt"),
                ..base_swap_row(1)
            },
        ),
        (
            "self swap same case",
            RawEventRow {
                asset: Some("ETH"),
                to_asset: Some("ETH"),
                ..base_swap_row(1)
            },
        ),
        (
            "self swap mixed case to_asset",
            RawEventRow {
                asset: Some("ETH"),
                to_asset: Some("eth"),
                ..base_swap_row(1)
            },
        ),
        (
            "self swap mixed case asset",
            RawEventRow {
                asset: Some("eth"),
                to_asset: Some("ETH"),
                ..base_swap_row(1)
            },
        ),
        (
            "self swap padded asset",
            RawEventRow {
                asset: Some(" BTC "),
                to_asset: Some("BTC"),
                ..base_swap_row(1)
            },
        ),
        (
            "swap asset blank spaces",
            RawEventRow {
                asset: Some("   "),
                to_asset: Some("BTC"),
                ..base_swap_row(1)
            },
        ),
        (
            "swap asset lowercase",
            RawEventRow {
                asset: Some("eth"),
                to_asset: Some("BTC"),
                ..base_swap_row(1)
            },
        ),
        (
            "swap asset control char",
            RawEventRow {
                asset: Some("ETH\n"),
                to_asset: Some("BTC"),
                ..base_swap_row(1)
            },
        ),
        (
            "swap asset hangul filler u3164",
            RawEventRow {
                asset: Some("\u{3164}"),
                to_asset: Some("BTC"),
                ..base_swap_row(1)
            },
        ),
        (
            "swap asset hangul filler u115f",
            RawEventRow {
                asset: Some("\u{115F}"),
                to_asset: Some("BTC"),
                ..base_swap_row(1)
            },
        ),
        (
            "swap asset hangul filler u1160",
            RawEventRow {
                asset: Some("\u{1160}"),
                to_asset: Some("BTC"),
                ..base_swap_row(1)
            },
        ),
        (
            "swap asset hangul filler uffa0",
            RawEventRow {
                asset: Some("\u{FFA0}"),
                to_asset: Some("BTC"),
                ..base_swap_row(1)
            },
        ),
        (
            "swap asset mixed latin and non-ascii",
            RawEventRow {
                asset: Some("ETH牛"),
                to_asset: Some("BTC"),
                ..base_swap_row(1)
            },
        ),
        (
            "swap asset over 20 bytes",
            RawEventRow {
                asset: Some("AAAAAAAAAAAAAAAAAAAAA"),
                to_asset: Some("BTC"),
                ..base_swap_row(1)
            },
        ),
        (
            "swap asset punctuation",
            RawEventRow {
                asset: Some("ETH-USD"),
                to_asset: Some("BTC"),
                ..base_swap_row(1)
            },
        ),
        (
            "swap to_asset mixed latin and non-ascii",
            RawEventRow {
                to_asset: Some("BTC牛"),
                ..base_swap_row(1)
            },
        ),
        (
            "swap to_asset over 20 bytes",
            RawEventRow {
                to_asset: Some("BBBBBBBBBBBBBBBBBBBBB"),
                ..base_swap_row(1)
            },
        ),
        (
            "swap fee equal amount",
            RawEventRow {
                fee_usd: decimal("1200"),
                ..base_swap_row(1)
            },
        ),
        (
            "swap fee above amount",
            RawEventRow {
                fee_usd: decimal("1201"),
                ..base_swap_row(1)
            },
        ),
        (
            "swap negative fee",
            RawEventRow {
                fee_usd: decimal("-1"),
                ..base_swap_row(1)
            },
        ),
        (
            "swap with price_usd",
            RawEventRow {
                price_usd: Some(decimal("1200")),
                ..base_swap_row(1)
            },
        ),
        (
            "swap missing to_asset",
            RawEventRow {
                to_asset: None,
                ..base_swap_row(1)
            },
        ),
        (
            "swap missing to_quantity",
            RawEventRow {
                to_quantity: None,
                ..base_swap_row(1)
            },
        ),
        (
            "swap zero to_quantity",
            RawEventRow {
                to_quantity: Some(Decimal::ZERO),
                ..base_swap_row(1)
            },
        ),
        (
            "swap negative to_quantity",
            RawEventRow {
                to_quantity: Some(decimal("-0.01")),
                ..base_swap_row(1)
            },
        ),
        (
            "swap zero quantity",
            RawEventRow {
                quantity: Some(Decimal::ZERO),
                ..base_swap_row(1)
            },
        ),
        (
            "swap zero amount_usd",
            RawEventRow {
                amount_usd: Decimal::ZERO,
                fee_usd: Decimal::ZERO,
                ..base_swap_row(1)
            },
        ),
        (
            "swap to_asset lowercase",
            RawEventRow {
                to_asset: Some("btc"),
                ..base_swap_row(1)
            },
        ),
        (
            "swap to_asset spaces",
            RawEventRow {
                to_asset: Some(" BTC "),
                ..base_swap_row(1)
            },
        ),
        (
            "swap to_asset control char",
            RawEventRow {
                to_asset: Some("BTC\n"),
                ..base_swap_row(1)
            },
        ),
        (
            "swap to_asset hangul filler",
            RawEventRow {
                to_asset: Some("ㅤ"),
                ..base_swap_row(1)
            },
        ),
        (
            "swap with hash_version 1",
            RawEventRow {
                hash_version: 1,
                ..base_swap_row(1)
            },
        ),
        (
            "buy with both to fields",
            RawEventRow {
                seq: 1,
                event_type: "BUY",
                asset: Some("ETH"),
                quantity: Some(decimal("1")),
                price_usd: Some(decimal("1000")),
                amount_usd: decimal("1000"),
                fee_usd: Decimal::ZERO,
                to_asset: Some("BTC"),
                to_quantity: Some(decimal("0.02")),
                hash_version: 2,
            },
        ),
        (
            "buy with only to_asset",
            RawEventRow {
                seq: 1,
                event_type: "BUY",
                asset: Some("ETH"),
                quantity: Some(decimal("1")),
                price_usd: Some(decimal("1000")),
                amount_usd: decimal("1000"),
                fee_usd: Decimal::ZERO,
                to_asset: Some("BTC"),
                to_quantity: None,
                hash_version: 2,
            },
        ),
        (
            "buy with only to_quantity",
            RawEventRow {
                seq: 1,
                event_type: "BUY",
                asset: Some("ETH"),
                quantity: Some(decimal("1")),
                price_usd: Some(decimal("1000")),
                amount_usd: decimal("1000"),
                fee_usd: Decimal::ZERO,
                to_asset: None,
                to_quantity: Some(decimal("0.02")),
                hash_version: 2,
            },
        ),
        (
            "hash_version zero",
            RawEventRow {
                hash_version: 0,
                ..base_swap_row(1)
            },
        ),
        (
            "hash_version three",
            RawEventRow {
                hash_version: 3,
                ..base_swap_row(1)
            },
        ),
        (
            "hash_version ninety nine",
            RawEventRow {
                hash_version: 99,
                ..base_swap_row(1)
            },
        ),
    ];

    for (label, row) in cases {
        let outcome = try_insert_raw(&database.pool, &row).await;
        if !is_check_violation(&outcome) {
            failures.push(format!("{label}: {outcome:?}"));
        }
    }

    database.drop_database().await;
    assert!(
        failures.is_empty(),
        "rows unexpectedly accepted by DB checks: {failures:?}"
    );
}

#[tokio::test]
async fn proposals_trigger_blocks_updates_after_approval_or_rejection_including_runtime_role() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let runtime_role = format!("runtime_{}", Uuid::new_v4().simple());
    let runtime_pool = connect_as_runtime_role(&database, &runtime_role).await;
    let runtime_store = PostgresLedgerStore::from_pool(runtime_pool.clone());
    let salt = CounterSalt::default();
    let mut failures = Vec::new();

    must(
        record_event(
            &runtime_store,
            &clock(0),
            &salt,
            EventDraft {
                event_type: EventType::Deposit,
                asset: None,
                quantity: None,
                price_usd: None,
                amount_usd: decimal("5000"),
                fee_usd: Decimal::ZERO,
                note: None,
                reverses_seq: None,
                occurred_at: start(),
                source: MANUAL_SOURCE.to_string(),
                to_asset: None,
                to_quantity: None,
            },
        )
        .await,
    );
    must(
        record_event(
            &runtime_store,
            &clock(1),
            &salt,
            EventDraft {
                event_type: EventType::Buy,
                asset: Some("ETH".to_string()),
                quantity: Some(decimal("2")),
                price_usd: Some(decimal("1000")),
                amount_usd: decimal("2000"),
                fee_usd: Decimal::ZERO,
                note: None,
                reverses_seq: None,
                occurred_at: start() + Duration::hours(1),
                source: MANUAL_SOURCE.to_string(),
                to_asset: None,
                to_quantity: None,
            },
        )
        .await,
    );

    let swap_input = DraftInput {
        event_type: EventType::Swap,
        asset: Some("ETH".to_string()),
        quantity: Some(decimal("1")),
        price_usd: None,
        amount_usd: Some(decimal("1200")),
        fee_usd: Some(decimal("2")),
        note: Some("swap batch uji".to_string()),
        reverses_seq: None,
        occurred_at: start() + Duration::hours(2),
        warnings: Vec::new(),
        to_asset: Some("BTC".to_string()),
        to_quantity: Some(decimal("0.02")),
    };
    let batch_approve = must(
        create_proposals(
            &runtime_store,
            &clock(2),
            ProposalSource::Mcp,
            "uji persetujuan",
            vec![swap_input.clone()],
        )
        .await,
    );
    let pending_id = batch_approve.proposals[0].id;
    let edited = DraftInput {
        fee_usd: Some(decimal("1")),
        ..swap_input.clone()
    };
    if update_proposal_draft(&runtime_store, &clock(3), pending_id, edited)
        .await
        .is_err()
    {
        failures.push("editing PENDING proposal should succeed");
    }

    must(approve_proposal_batch(&runtime_store, &clock(4), &salt, batch_approve.batch_id).await);

    let batch_reject = must(
        create_proposals(
            &runtime_store,
            &clock(5),
            ProposalSource::Mcp,
            "uji penolakan",
            vec![swap_input],
        )
        .await,
    );
    let rejected_id = batch_reject.proposals[0].id;
    must(reject_proposal_batch(&runtime_store, &clock(6), batch_reject.batch_id).await);

    for (label, pool, proposal_id) in [
        ("admin update APPROVED status", &database.pool, pending_id),
        ("runtime update APPROVED status", &runtime_pool, pending_id),
        ("admin update REJECTED status", &database.pool, rejected_id),
        ("runtime update REJECTED status", &runtime_pool, rejected_id),
    ] {
        let updated = sqlx::query(
            "UPDATE proposals SET status = 'PENDING', resulting_seq = NULL, decided_at = NULL WHERE id = $1",
        )
        .bind(proposal_id)
        .execute(pool)
        .await;
        if updated.is_ok() {
            failures.push(label);
        }
    }

    for (label, pool, proposal_id) in [
        ("runtime update APPROVED draft", &runtime_pool, pending_id),
        ("runtime update REJECTED draft", &runtime_pool, rejected_id),
    ] {
        let updated = sqlx::query("UPDATE proposals SET warnings = '[]'::jsonb WHERE id = $1")
            .bind(proposal_id)
            .execute(pool)
            .await;
        if updated.is_ok() {
            failures.push(label);
        }
    }

    let deleted_by_runtime = sqlx::query("DELETE FROM proposals WHERE id = $1")
        .bind(pending_id)
        .execute(&runtime_pool)
        .await;
    if deleted_by_runtime.is_ok() {
        failures.push("runtime DELETE on proposals must be denied");
    }

    runtime_pool.close().await;
    let drop_role = format!("DROP ROLE IF EXISTS \"{runtime_role}\"");
    let _ = sqlx::query(AssertSqlSafe(drop_role))
        .execute(&database.admin_pool)
        .await;
    database.drop_database().await;
    assert!(
        failures.is_empty(),
        "proposal immutability failures: {failures:?}"
    );
}

#[tokio::test]
async fn restore_ledger_rejects_mismatched_export_and_event_hash_version() {
    let Some(source_db) = TestDatabase::create().await else {
        return;
    };
    let Some(target_db) = TestDatabase::create().await else {
        source_db.drop_database().await;
        return;
    };
    let salt = CounterSalt::default();
    must(
        record_event(
            &source_db.store,
            &clock(0),
            &salt,
            EventDraft {
                event_type: EventType::Deposit,
                asset: None,
                quantity: None,
                price_usd: None,
                amount_usd: decimal("500"),
                fee_usd: Decimal::ZERO,
                note: None,
                reverses_seq: None,
                occurred_at: start(),
                source: MANUAL_SOURCE.to_string(),
                to_asset: None,
                to_quantity: None,
            },
        )
        .await,
    );
    let mut exported: Vec<ExportedEvent> = must(source_db.store.export_events().await);
    exported[0].hash_version = 1;

    let restored = target_db
        .store
        .restore_ledger(&exported, &Settings::default())
        .await;
    let remaining = must(target_db.store.load_all().await).len();

    source_db.drop_database().await;
    target_db.drop_database().await;
    assert!(restored.is_err());
    assert_eq!(remaining, 0);
}
