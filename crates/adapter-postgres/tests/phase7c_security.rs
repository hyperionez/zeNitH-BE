use std::str::FromStr;

use adapter_postgres::PostgresLedgerStore;
use chrono::{DateTime, NaiveDate, TimeZone, Utc};
use ledger_app::{
    confirm_transaction_anomaly, record_event, reverse_event, unconfirm_transaction_anomaly, Clock,
    EventDraft, LedgerStore, RiskSnapshotStore, SaltSource, TransactionAnomalyCode,
    TransactionAnomalyConfirmationStore, TransactionAnomalyStatus, MANUAL_SOURCE,
};
use ledger_core::EventType;
use ledger_hash::Hash;
use rust_decimal::Decimal;
use sqlx::postgres::{PgConnectOptions, PgPool};
use sqlx::AssertSqlSafe;
use uuid::Uuid;

mod common;

use common::{connect_as_runtime_role, TestDatabase};

const GRANTS_SQL: &str = include_str!("../../../infra/grants.sql");
const ML_ROLES_SQL: &str = include_str!("../../../infra/ml-roles.sql");
const ML_GRANTS_SQL: &str = include_str!("../../../infra/ml-grants.sql");

struct FixedClock(DateTime<Utc>);

impl Clock for FixedClock {
    fn now(&self) -> DateTime<Utc> {
        self.0
    }
}

struct FixedSalt(u8);

impl SaltSource for FixedSalt {
    fn next_salt(&self) -> Result<Hash, ledger_app::AppError> {
        Ok([self.0; 32])
    }
}

fn utc_time(year: i32, month: u32, day: u32, hour: u32, minute: u32, second: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(year, month, day, hour, minute, second)
        .single()
        .unwrap_or_else(|| panic!("invalid utc timestamp"))
}

fn naive_day(year: i32, month: u32, day: u32) -> NaiveDate {
    NaiveDate::from_ymd_opt(year, month, day).unwrap_or_else(|| panic!("invalid naive date"))
}

fn decimal(text: &str) -> Decimal {
    Decimal::from_str(text).unwrap_or_else(|error| panic!("invalid decimal {text}: {error}"))
}

fn render_ml_psql(script: &str, role: &str, password: &str, database: &str) -> String {
    script
        .lines()
        .filter(|line| !line.starts_with('\\'))
        .collect::<Vec<_>>()
        .join("\n")
        .replace(":\"ml_role\"", &format!("\"{role}\""))
        .replace(":'ml_password'", &format!("'{password}'"))
        .replace(":\"DBNAME\"", &format!("\"{database}\""))
}

async fn connect_as_ml_role(database: &TestDatabase, role: &str) -> PgPool {
    let password = Uuid::new_v4().simple().to_string();
    let script = render_ml_psql(
        &[ML_ROLES_SQL, "\n", ML_GRANTS_SQL].concat(),
        role,
        &password,
        &database.name,
    );
    sqlx::raw_sql(AssertSqlSafe(script))
        .execute(&database.pool)
        .await
        .unwrap_or_else(|error| panic!("ml role/grants script failed: {error}"));
    let database_url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|error| panic!("DATABASE_URL missing: {error}"));
    let options = PgConnectOptions::from_str(&database_url)
        .unwrap_or_else(|error| panic!("DATABASE_URL invalid: {error}"))
        .database(&database.name)
        .username(role)
        .password(&password);
    PgPool::connect_with(options)
        .await
        .unwrap_or_else(|error| panic!("ml role connect failed: {error}"))
}

async fn assert_sqlstate(pool: &PgPool, statement: &str, expected: &[&str]) {
    let error = sqlx::query(AssertSqlSafe(statement.to_string()))
        .execute(pool)
        .await
        .err()
        .unwrap_or_else(|| panic!("expected SQL error for: {statement}"));
    let code = error
        .as_database_error()
        .and_then(|database_error| database_error.code())
        .map(|code| code.to_string());
    assert!(
        code.as_deref()
            .is_some_and(|actual| expected.contains(&actual)),
        "expected SQLSTATE in {expected:?}, got {code:?} for {statement}: {error}"
    );
}

async fn insert_model_run(pool: &PgPool, run_id: Uuid, task: &str, model: &str, asset: &str) {
    sqlx::query(
        "INSERT INTO model_runs (
            run_id, task, model, asset, horizon_days, params, data_snapshot, git_commit, metrics, champion
         ) VALUES (
            $1, $2, $3, $4, 1, '{}'::jsonb, decode(repeat('11', 32), 'hex'),
            'abc1234', '{}'::jsonb, TRUE
         )",
    )
    .bind(run_id)
    .bind(task)
    .bind(model)
    .bind(asset)
    .execute(pool)
    .await
    .unwrap_or_else(|error| panic!("insert model_runs failed: {error}"));
}

#[test]
fn phase7c_grants_sql_enforces_strict_least_privilege_for_ml_and_runtime_roles() {
    for public_table in [
        "correlation_snapshots",
        "regime_snapshots",
        "market_anomalies",
    ] {
        let ml_lines: Vec<&str> = ML_GRANTS_SQL
            .lines()
            .filter(|line| line.contains(&format!("TABLE {public_table}")))
            .collect();
        assert_eq!(ml_lines.len(), 1, "missing ml grant for {public_table}");
        assert!(
            ml_lines[0].contains(&format!("GRANT SELECT, INSERT ON TABLE {public_table}")),
            "unexpected ml grant: {}",
            ml_lines[0]
        );
        for forbidden in ["UPDATE", "DELETE", "TRUNCATE"] {
            assert!(
                !ml_lines[0].contains(forbidden),
                "ml grant for {public_table} must not include {forbidden}"
            );
        }

        let runtime_lines: Vec<&str> = GRANTS_SQL
            .lines()
            .filter(|line| line.contains(&format!("TABLE {public_table}")))
            .collect();
        assert_eq!(
            runtime_lines.len(),
            1,
            "missing runtime grant for {public_table}"
        );
        assert!(
            runtime_lines[0].contains(&format!("GRANT SELECT ON TABLE {public_table}")),
            "unexpected runtime grant: {}",
            runtime_lines[0]
        );
        for forbidden in ["INSERT", "UPDATE", "DELETE", "TRUNCATE"] {
            assert!(
                !runtime_lines[0].contains(forbidden),
                "runtime grant for {public_table} must not include {forbidden}"
            );
        }
    }

    assert!(
        !ML_GRANTS_SQL.contains("transaction_anomaly_confirmations"),
        "ledger_ml must have zero grants on transaction_anomaly_confirmations"
    );
    for private_table in [
        "events",
        "settings",
        "prices_1h",
        "proposals",
        "exchange_fills",
        "anchors",
        "reconciliation_resolutions",
        "transaction_anomaly_confirmations",
    ] {
        assert!(
            !ML_GRANTS_SQL.contains(&format!("TABLE {private_table}")),
            "ledger_ml must never be granted access to {private_table}"
        );
    }

    let confirm_lines: Vec<&str> = GRANTS_SQL
        .lines()
        .filter(|line| line.contains("TABLE transaction_anomaly_confirmations"))
        .collect();
    assert_eq!(confirm_lines.len(), 1);
    assert!(confirm_lines[0].contains(
        "GRANT SELECT, INSERT, UPDATE (status, note, updated_at), DELETE ON TABLE transaction_anomaly_confirmations"
    ));
    assert!(!confirm_lines[0].contains("TRUNCATE"));
}

#[tokio::test]
async fn migrations_0017_to_0019_enforce_grants_triggers_and_checks() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let ml_role = format!("ledger_ml_7c_{}", Uuid::new_v4().simple());
    let runtime_role = format!("ledger_rt_7c_{}", Uuid::new_v4().simple());
    let ml_pool = connect_as_ml_role(&database, &ml_role).await;
    let runtime_pool = connect_as_runtime_role(&database, &runtime_role).await;
    let runtime_store = PostgresLedgerStore::from_pool(runtime_pool.clone());

    let cov_run = Uuid::new_v4();
    let reg_run = Uuid::new_v4();
    let ano_run = Uuid::new_v4();
    insert_model_run(&ml_pool, cov_run, "covariance", "lw_cc", "MARKET").await;
    insert_model_run(&ml_pool, reg_run, "regime", "jump_model_k2", "BTC").await;
    insert_model_run(&ml_pool, ano_run, "market_anomaly", "spot_dspot", "BTC").await;

    let valid_cov_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO correlation_snapshots (
            snapshot_id, as_of_date, model_run_id, method, assets, asset_tiers, matrix_upper, metadata
         ) VALUES (
            $1, '2026-12-19', $2, 'lw_cc', ARRAY['AAA','BBB'], ARRAY['core','core'],
            ARRAY[0.5::float8], '{\"fhs_mode\":\"direct\"}'::jsonb
         )",
    )
    .bind(valid_cov_id)
    .bind(cov_run)
    .execute(&ml_pool)
    .await
    .unwrap_or_else(|error| panic!("valid correlation_snapshots insert failed: {error}"));

    let loaded_cov = runtime_store
        .latest_correlation_snapshot(naive_day(2026, 12, 19))
        .await
        .unwrap_or_else(|error| panic!("runtime latest_correlation_snapshot failed: {error}"))
        .unwrap_or_else(|| panic!("expected correlation snapshot"));
    assert_eq!(
        loaded_cov.assets,
        vec!["AAA".to_string(), "BBB".to_string()]
    );

    let big_meta = format!("{{\"pad\":\"{}\"}}", "x".repeat(9000));
    for bad_cov in [
        format!(
            "INSERT INTO correlation_snapshots (snapshot_id, as_of_date, model_run_id, method, assets, asset_tiers, matrix_upper) \
             VALUES ('{}', '2026-12-10', '{cov_run}', 'lw_cc', ARRAY['AAA','bad;drop'], ARRAY['core','core'], ARRAY[0.2::float8])",
            Uuid::new_v4()
        ),
        format!(
            "INSERT INTO correlation_snapshots (snapshot_id, as_of_date, model_run_id, method, assets, asset_tiers, matrix_upper) \
             VALUES ('{}', '2026-12-11', '{cov_run}', 'lw_cc', ARRAY['BBB','AAA'], ARRAY['core','core'], ARRAY[0.2::float8])",
            Uuid::new_v4()
        ),
        format!(
            "INSERT INTO correlation_snapshots (snapshot_id, as_of_date, model_run_id, method, assets, asset_tiers, matrix_upper) \
             VALUES ('{}', '2026-12-12', '{cov_run}', 'lw_cc', ARRAY['AAA','AAA'], ARRAY['core','core'], ARRAY[0.2::float8])",
            Uuid::new_v4()
        ),
        format!(
            "INSERT INTO correlation_snapshots (snapshot_id, as_of_date, model_run_id, method, assets, asset_tiers, matrix_upper) \
             VALUES ('{}', '2026-12-13', '{cov_run}', 'lw_cc', ARRAY['AAA','BBB'], ARRAY['core','unknown_tier'], ARRAY[0.2::float8])",
            Uuid::new_v4()
        ),
        format!(
            "INSERT INTO correlation_snapshots (snapshot_id, as_of_date, model_run_id, method, assets, asset_tiers, matrix_upper) \
             VALUES ('{}', '2026-12-14', '{cov_run}', 'lw_cc', ARRAY['AAA','BBB'], ARRAY['core','core'], ARRAY['NaN'::float8])",
            Uuid::new_v4()
        ),
        format!(
            "INSERT INTO correlation_snapshots (snapshot_id, as_of_date, model_run_id, method, assets, asset_tiers, matrix_upper) \
             VALUES ('{}', '2026-12-15', '{cov_run}', 'lw_cc', ARRAY['AAA','BBB'], ARRAY['core','core'], ARRAY['Infinity'::float8])",
            Uuid::new_v4()
        ),
        format!(
            "INSERT INTO correlation_snapshots (snapshot_id, as_of_date, model_run_id, method, assets, asset_tiers, matrix_upper) \
             VALUES ('{}', '2026-12-16', '{cov_run}', 'lw_cc', ARRAY['AAA','BBB'], ARRAY['core','core'], ARRAY[1.0001::float8])",
            Uuid::new_v4()
        ),
        format!(
            "INSERT INTO correlation_snapshots (snapshot_id, as_of_date, model_run_id, method, assets, asset_tiers, matrix_upper) \
             VALUES ('{}', '2026-12-17', '{cov_run}', 'lw_cc', ARRAY['AAA','BBB'], ARRAY['core','core'], ARRAY[0.1::float8, 0.2::float8])",
            Uuid::new_v4()
        ),
        format!(
            "INSERT INTO correlation_snapshots (snapshot_id, as_of_date, model_run_id, method, assets, asset_tiers, matrix_upper, metadata) \
             VALUES ('{}', '2026-12-18', '{cov_run}', 'lw_cc', ARRAY['AAA','BBB'], ARRAY['core','core'], ARRAY[0.2::float8], '{big_meta}'::jsonb)",
            Uuid::new_v4()
        ),
    ] {
        assert_sqlstate(&ml_pool, &bad_cov, &["P0001", "23514"]).await;
    }

    sqlx::query(
        "INSERT INTO regime_snapshots (
            snapshot_id, as_of_date, asset, model_run_id, method, state_count, state_label, stress_prob, state_probs, jump_penalty
         ) VALUES (
            $1, '2026-12-19', 'BTC', $2, 'jump_model_k2', 2, 'stress', 0.85, '{\"calm\":0.15,\"stress\":0.85}'::jsonb, 10.0
         )",
    )
    .bind(Uuid::new_v4())
    .bind(reg_run)
    .execute(&ml_pool)
    .await
    .unwrap_or_else(|error| panic!("valid regime_snapshots insert failed: {error}"));

    let loaded_reg = runtime_store
        .regime_history("BTC", naive_day(2026, 12, 1), naive_day(2026, 12, 19))
        .await
        .unwrap_or_else(|error| panic!("runtime regime_history failed: {error}"));
    assert_eq!(loaded_reg.len(), 1);

    let big_probs = format!("{{\"pad\":\"{}\"}}", "p".repeat(1200));
    for bad_reg in [
        format!(
            "INSERT INTO regime_snapshots (snapshot_id, as_of_date, asset, model_run_id, method, state_count, state_label, stress_prob, state_probs) \
             VALUES ('{}', '2026-12-10', 'BTC', '{reg_run}', 'jump_model_k2', 2, 'stress', 1.01, '{{}}'::jsonb)",
            Uuid::new_v4()
        ),
        format!(
            "INSERT INTO regime_snapshots (snapshot_id, as_of_date, asset, model_run_id, method, state_count, state_label, stress_prob, state_probs) \
             VALUES ('{}', '2026-12-11', 'BTC', '{reg_run}', 'jump_model_k2', 2, 'stress', -0.01, '{{}}'::jsonb)",
            Uuid::new_v4()
        ),
        format!(
            "INSERT INTO regime_snapshots (snapshot_id, as_of_date, asset, model_run_id, method, state_count, state_label, stress_prob, state_probs) \
             VALUES ('{}', '2026-12-12', 'BTC', '{reg_run}', 'jump_model_k2', 2, 'stress', 'NaN'::float8, '{{}}'::jsonb)",
            Uuid::new_v4()
        ),
        format!(
            "INSERT INTO regime_snapshots (snapshot_id, as_of_date, asset, model_run_id, method, state_count, state_label, stress_prob, state_probs) \
             VALUES ('{}', '2026-12-13', 'BTC', '{reg_run}', 'jump_model_k2', 2, 'panic', 0.5, '{{}}'::jsonb)",
            Uuid::new_v4()
        ),
        format!(
            "INSERT INTO regime_snapshots (snapshot_id, as_of_date, asset, model_run_id, method, state_count, state_label, stress_prob, state_probs) \
             VALUES ('{}', '2026-12-14', 'BTC', '{reg_run}', 'jump_model_k2', 2, 'calm', 0.2, '{big_probs}'::jsonb)",
            Uuid::new_v4()
        ),
    ] {
        assert_sqlstate(&ml_pool, &bad_reg, &["23514"]).await;
    }

    sqlx::query(
        "INSERT INTO market_anomalies (
            anomaly_id, asset, day, signal, method, observed_value, threshold_zq, target_q, excess_ratio, direction, model_run_id
         ) VALUES (
            $1, 'BTC', '2026-12-18', 'abs_return', 'dspot', 0.12, 0.08, 0.01, 1.5, 'down', $2
         )",
    )
    .bind(Uuid::new_v4())
    .bind(ano_run)
    .execute(&ml_pool)
    .await
    .unwrap_or_else(|error| panic!("valid market_anomalies insert failed: {error}"));

    let loaded_ano = runtime_store
        .market_anomalies(naive_day(2026, 12, 1), naive_day(2026, 12, 19))
        .await
        .unwrap_or_else(|error| panic!("runtime market_anomalies failed: {error}"));
    assert_eq!(loaded_ano.len(), 1);

    for bad_ano in [
        format!(
            "INSERT INTO market_anomalies (anomaly_id, asset, day, signal, method, observed_value, threshold_zq, target_q, excess_ratio, direction, model_run_id) \
             VALUES ('{}', 'BTC', '2026-12-10', 'abs_return', 'spot', 0.07, 0.08, 0.01, 0.9, 'down', '{ano_run}')",
            Uuid::new_v4()
        ),
        format!(
            "INSERT INTO market_anomalies (anomaly_id, asset, day, signal, method, observed_value, threshold_zq, target_q, excess_ratio, direction, model_run_id) \
             VALUES ('{}', 'BTC', '2026-12-11', 'abs_return', 'spot', 0.09, 0.0, 0.01, 1.5, 'up', '{ano_run}')",
            Uuid::new_v4()
        ),
        format!(
            "INSERT INTO market_anomalies (anomaly_id, asset, day, signal, method, observed_value, threshold_zq, target_q, excess_ratio, direction, model_run_id) \
             VALUES ('{}', 'BTC', '2026-12-12', 'abs_return', 'spot', 0.09, 0.05, 0.01, 1.8, NULL, '{ano_run}')",
            Uuid::new_v4()
        ),
        format!(
            "INSERT INTO market_anomalies (anomaly_id, asset, day, signal, method, observed_value, threshold_zq, target_q, excess_ratio, direction, model_run_id) \
             VALUES ('{}', 'BTC', '2026-12-13', 'variance_surprise', 'dspot', 4.0, 2.5, 0.01, 1.6, 'up', '{ano_run}')",
            Uuid::new_v4()
        ),
    ] {
        assert_sqlstate(&ml_pool, &bad_ano, &["23514"]).await;
    }

    for forbidden_ml in [
        "UPDATE correlation_snapshots SET method = 'sample_90d'",
        "DELETE FROM correlation_snapshots",
        "TRUNCATE correlation_snapshots",
        "UPDATE regime_snapshots SET state_label = 'calm'",
        "DELETE FROM regime_snapshots",
        "TRUNCATE regime_snapshots",
        "UPDATE market_anomalies SET excess_ratio = 2.0",
        "DELETE FROM market_anomalies",
        "TRUNCATE market_anomalies",
        "SELECT count(*) FROM events",
        "SELECT count(*) FROM settings",
        "SELECT count(*) FROM prices_1h",
    ] {
        assert_sqlstate(&ml_pool, forbidden_ml, &["42501"]).await;
    }

    for forbidden_runtime in [
        &format!(
            "INSERT INTO correlation_snapshots (snapshot_id, as_of_date, model_run_id, method, assets, asset_tiers, matrix_upper) \
             VALUES ('{}', '2026-12-01', '{cov_run}', 'lw_cc', ARRAY['AAA','BBB'], ARRAY['core','core'], ARRAY[0.2::float8])",
            Uuid::new_v4()
        ),
        "UPDATE correlation_snapshots SET method = 'sample_90d'",
        "DELETE FROM correlation_snapshots",
        "TRUNCATE correlation_snapshots",
        &format!(
            "INSERT INTO regime_snapshots (snapshot_id, as_of_date, asset, model_run_id, method, state_count, state_label, stress_prob, state_probs) \
             VALUES ('{}', '2026-12-01', 'BTC', '{reg_run}', 'jump_model_k2', 2, 'calm', 0.1, '{{}}'::jsonb)",
            Uuid::new_v4()
        ),
        "UPDATE regime_snapshots SET state_label = 'calm'",
        "DELETE FROM regime_snapshots",
        "TRUNCATE regime_snapshots",
        &format!(
            "INSERT INTO market_anomalies (anomaly_id, asset, day, signal, method, observed_value, threshold_zq, target_q, excess_ratio, direction, model_run_id) \
             VALUES ('{}', 'BTC', '2026-12-01', 'abs_return', 'spot', 0.1, 0.05, 0.01, 2.0, 'up', '{ano_run}')",
            Uuid::new_v4()
        ),
        "UPDATE market_anomalies SET excess_ratio = 2.0",
        "DELETE FROM market_anomalies",
        "TRUNCATE market_anomalies",
    ] {
        assert_sqlstate(&runtime_pool, forbidden_runtime, &["42501"]).await;
    }

    ml_pool.close().await;
    runtime_pool.close().await;
    database.drop_database().await;
}

#[tokio::test]
async fn migration_0020_confirmations_enforces_ml_zero_access_column_grants_and_triggers() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let ml_role = format!("ledger_ml_cf_{}", Uuid::new_v4().simple());
    let runtime_role = format!("ledger_rt_cf_{}", Uuid::new_v4().simple());
    let ml_pool = connect_as_ml_role(&database, &ml_role).await;
    let runtime_pool = connect_as_runtime_role(&database, &runtime_role).await;
    let runtime_store = PostgresLedgerStore::from_pool(runtime_pool.clone());

    let clock = FixedClock(utc_time(2026, 12, 19, 10, 0, 0));
    let deposit = record_event(
        &runtime_store,
        &clock,
        &FixedSalt(1),
        EventDraft {
            event_type: EventType::Deposit,
            occurred_at: utc_time(2026, 12, 18, 10, 0, 0),
            asset: None,
            quantity: None,
            price_usd: None,
            amount_usd: decimal("5000"),
            fee_usd: Decimal::ZERO,
            source: MANUAL_SOURCE.to_string(),
            note: None,
            reverses_seq: None,
            to_asset: None,
            to_quantity: None,
        },
    )
    .await
    .unwrap_or_else(|error| panic!("deposit failed: {error}"));
    let active_buy = record_event(
        &runtime_store,
        &clock,
        &FixedSalt(2),
        EventDraft {
            event_type: EventType::Buy,
            occurred_at: utc_time(2026, 12, 18, 11, 0, 0),
            asset: Some("AAA".to_string()),
            quantity: Some(decimal("10")),
            price_usd: Some(decimal("100")),
            amount_usd: decimal("1000"),
            fee_usd: decimal("50"),
            source: MANUAL_SOURCE.to_string(),
            note: None,
            reverses_seq: None,
            to_asset: None,
            to_quantity: None,
        },
    )
    .await
    .unwrap_or_else(|error| panic!("active buy failed: {error}"));
    let to_reverse = record_event(
        &runtime_store,
        &clock,
        &FixedSalt(3),
        EventDraft {
            event_type: EventType::Buy,
            occurred_at: utc_time(2026, 12, 18, 12, 0, 0),
            asset: Some("AAA".to_string()),
            quantity: Some(decimal("5")),
            price_usd: Some(decimal("100")),
            amount_usd: decimal("500"),
            fee_usd: decimal("1"),
            source: MANUAL_SOURCE.to_string(),
            note: None,
            reverses_seq: None,
            to_asset: None,
            to_quantity: None,
        },
    )
    .await
    .unwrap_or_else(|error| panic!("second buy failed: {error}"));
    let reversal = reverse_event(
        &runtime_store,
        &clock,
        &FixedSalt(4),
        to_reverse.event.seq,
        "fix".to_string(),
        utc_time(2026, 12, 18, 13, 0, 0),
        MANUAL_SOURCE.to_string(),
    )
    .await
    .unwrap_or_else(|error| panic!("reverse_event failed: {error}"));
    let deposit_seq = deposit.event.seq;
    let active_buy_seq = active_buy.event.seq;
    let reversed_seq = to_reverse.event.seq;
    let reversal_seq = reversal.event.seq;
    assert_eq!(deposit_seq, 1);

    let events_before = runtime_store
        .events()
        .await
        .unwrap_or_else(|error| panic!("events before failed: {error}"));

    let saved = confirm_transaction_anomaly(
        &runtime_store,
        &runtime_store,
        &clock,
        active_buy_seq,
        TransactionAnomalyCode::ExcessiveFee,
        TransactionAnomalyStatus::ConfirmedValid,
        Some("verified fee"),
    )
    .await
    .unwrap_or_else(|error| panic!("confirm_transaction_anomaly failed: {error}"));
    assert_eq!(saved.seq, active_buy_seq);
    assert_eq!(saved.note.as_deref(), Some("verified fee"));

    for forbidden_ml in [
        "SELECT count(*) FROM transaction_anomaly_confirmations",
        &format!(
            "INSERT INTO transaction_anomaly_confirmations (event_seq, anomaly_code, status) VALUES ({active_buy_seq}, 'price_deviation', 'confirmed_valid')"
        ),
        "UPDATE transaction_anomaly_confirmations SET status = 'needs_reversal'",
        "DELETE FROM transaction_anomaly_confirmations",
        "TRUNCATE transaction_anomaly_confirmations",
    ] {
        assert_sqlstate(&ml_pool, forbidden_ml, &["42501"]).await;
    }

    for forbidden_runtime in [
        &format!(
            "UPDATE transaction_anomaly_confirmations SET event_seq = {deposit_seq} WHERE event_seq = {active_buy_seq}"
        ),
        &format!(
            "UPDATE transaction_anomaly_confirmations SET anomaly_code = 'price_deviation' WHERE event_seq = {active_buy_seq}"
        ),
        &format!(
            "UPDATE transaction_anomaly_confirmations SET created_at = '2020-01-01T00:00:00Z' WHERE event_seq = {active_buy_seq}"
        ),
        "TRUNCATE transaction_anomaly_confirmations",
    ] {
        assert_sqlstate(&runtime_pool, forbidden_runtime, &["42501"]).await;
    }

    assert_sqlstate(
        &database.pool,
        &format!(
            "UPDATE transaction_anomaly_confirmations SET created_at = '2020-01-01T00:00:00Z' WHERE event_seq = {active_buy_seq}"
        ),
        &["P0001"],
    )
    .await;

    let too_long_note = "a".repeat(501);
    let padded_huge_note = format!("{}a", " ".repeat(100_000));
    for bad_insert in [
        "INSERT INTO transaction_anomaly_confirmations (event_seq, anomaly_code, status) VALUES (0, 'price_deviation', 'confirmed_valid')".to_string(),
        "INSERT INTO transaction_anomaly_confirmations (event_seq, anomaly_code, status) VALUES (999999, 'price_deviation', 'confirmed_valid')".to_string(),
        format!(
            "INSERT INTO transaction_anomaly_confirmations (event_seq, anomaly_code, status) VALUES ({reversal_seq}, 'price_deviation', 'confirmed_valid')"
        ),
        format!(
            "INSERT INTO transaction_anomaly_confirmations (event_seq, anomaly_code, status) VALUES ({reversed_seq}, 'price_deviation', 'confirmed_valid')"
        ),
        format!(
            "INSERT INTO transaction_anomaly_confirmations (event_seq, anomaly_code, status) VALUES ({active_buy_seq}, 'unknown_code', 'confirmed_valid')"
        ),
        format!(
            "INSERT INTO transaction_anomaly_confirmations (event_seq, anomaly_code, status) VALUES ({active_buy_seq}, 'price_deviation', 'unknown_status')"
        ),
        format!(
            "INSERT INTO transaction_anomaly_confirmations (event_seq, anomaly_code, status, note) VALUES ({active_buy_seq}, 'price_deviation', 'confirmed_valid', '')"
        ),
        format!(
            "INSERT INTO transaction_anomaly_confirmations (event_seq, anomaly_code, status, note) VALUES ({active_buy_seq}, 'price_deviation', 'confirmed_valid', '   ')"
        ),
        format!(
            "INSERT INTO transaction_anomaly_confirmations (event_seq, anomaly_code, status, note) VALUES ({active_buy_seq}, 'price_deviation', 'confirmed_valid', E'\\t\\n\\r')"
        ),
        format!(
            "INSERT INTO transaction_anomaly_confirmations (event_seq, anomaly_code, status, note) VALUES ({active_buy_seq}, 'price_deviation', 'confirmed_valid', '{too_long_note}')"
        ),
        format!(
            "INSERT INTO transaction_anomaly_confirmations (event_seq, anomaly_code, status, note) VALUES ({active_buy_seq}, 'price_deviation', 'confirmed_valid', '{padded_huge_note}')"
        ),
        format!(
            "INSERT INTO transaction_anomaly_confirmations (event_seq, anomaly_code, status, created_at, updated_at) VALUES ({active_buy_seq}, 'price_deviation', 'confirmed_valid', '2026-12-19T12:00:00Z', '2026-12-19T11:00:00Z')"
        ),
    ] {
        assert_sqlstate(&runtime_pool, &bad_insert, &["23514", "23503", "P0001"]).await;
    }

    let removed = unconfirm_transaction_anomaly(
        &runtime_store,
        active_buy_seq,
        TransactionAnomalyCode::ExcessiveFee,
    )
    .await
    .unwrap_or_else(|error| panic!("unconfirm_transaction_anomaly failed: {error}"));
    assert!(removed);
    let remaining = runtime_store
        .load_confirmations()
        .await
        .unwrap_or_else(|error| panic!("load_confirmations failed: {error}"));
    assert!(remaining.is_empty());

    let events_after = runtime_store
        .events()
        .await
        .unwrap_or_else(|error| panic!("events after failed: {error}"));
    assert_eq!(events_before, events_after);

    ml_pool.close().await;
    runtime_pool.close().await;
    database.drop_database().await;
}
