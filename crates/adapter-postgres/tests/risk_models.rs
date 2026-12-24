use std::str::FromStr;

use chrono::{TimeZone, Utc};
use rust_decimal::Decimal;
use sqlx::postgres::{PgConnectOptions, PgPool};
use sqlx::{AssertSqlSafe, Row};
use uuid::Uuid;

mod common;

use common::TestDatabase;

const ML_ROLES_SQL: &str = include_str!("../../../infra/ml-roles.sql");
const ML_GRANTS_SQL: &str = include_str!("../../../infra/ml-grants.sql");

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
        .unwrap_or_else(|error| panic!("ml role connection failed: {error}"))
}

fn decimal(text: &str) -> Decimal {
    Decimal::from_str(text).unwrap_or_else(|error| panic!("invalid decimal {text}: {error}"))
}

#[tokio::test]
async fn price_history_1h_enforces_constraints_and_idempotent_inserts() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };

    let hour = Utc
        .with_ymd_and_hms(2026, 6, 1, 14, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("invalid hour"));

    let inserted = sqlx::query(
        "INSERT INTO price_history_1h (asset, hour_start, open, high, low, close, volume, source) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT (asset, hour_start) DO NOTHING",
    )
    .bind("BTC")
    .bind(hour)
    .bind(decimal("50000.123456789012345678"))
    .bind(decimal("50500.0"))
    .bind(decimal("49900.0"))
    .bind(decimal("50250.5"))
    .bind(decimal("0"))
    .bind("binance")
    .execute(&database.pool)
    .await
    .unwrap_or_else(|error| panic!("valid insert failed: {error}"));
    assert_eq!(inserted.rows_affected(), 1);

    let duplicate = sqlx::query(
        "INSERT INTO price_history_1h (asset, hour_start, open, high, low, close, volume, source) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT (asset, hour_start) DO NOTHING",
    )
    .bind("BTC")
    .bind(hour)
    .bind(decimal("50000.0"))
    .bind(decimal("50500.0"))
    .bind(decimal("49900.0"))
    .bind(decimal("50250.5"))
    .bind(decimal("10"))
    .bind("binance")
    .execute(&database.pool)
    .await
    .unwrap_or_else(|error| panic!("idempotent duplicate insert failed: {error}"));
    assert_eq!(duplicate.rows_affected(), 0);

    let invalid_cases = [
        (
            "non-round minute",
            "BTC",
            hour + chrono::Duration::minutes(30),
            "100",
            "110",
            "90",
            "105",
            "1",
            "binance",
        ),
        (
            "non-round millisecond",
            "BTC",
            hour + chrono::Duration::milliseconds(500),
            "100",
            "110",
            "90",
            "105",
            "1",
            "binance",
        ),
        (
            "lowercase asset",
            "btc",
            hour + chrono::Duration::hours(1),
            "100",
            "110",
            "90",
            "105",
            "1",
            "binance",
        ),
        (
            "zero price",
            "ETH",
            hour,
            "0",
            "110",
            "0",
            "105",
            "1",
            "binance",
        ),
        (
            "negative volume",
            "ETH",
            hour,
            "100",
            "110",
            "90",
            "105",
            "-0.01",
            "binance",
        ),
        (
            "low above open",
            "ETH",
            hour,
            "100",
            "110",
            "101",
            "105",
            "1",
            "binance",
        ),
        (
            "high below close",
            "ETH",
            hour,
            "100",
            "104",
            "90",
            "105",
            "1",
            "binance",
        ),
        (
            "invalid source",
            "ETH",
            hour,
            "100",
            "110",
            "90",
            "105",
            "1",
            "Binance",
        ),
    ];

    for (label, asset, ts, open, high, low, close, volume, source) in invalid_cases {
        let result = sqlx::query(
            "INSERT INTO price_history_1h (asset, hour_start, open, high, low, close, volume, source) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
        )
        .bind(asset)
        .bind(ts)
        .bind(decimal(open))
        .bind(decimal(high))
        .bind(decimal(low))
        .bind(decimal(close))
        .bind(decimal(volume))
        .bind(source)
        .execute(&database.pool)
        .await;
        assert!(result.is_err(), "invalid case `{label}` should be rejected");
    }

    let nan_result = sqlx::query(
        "INSERT INTO price_history_1h (asset, hour_start, open, high, low, close, volume, source) \
         VALUES ('ETH', $1, 'NaN'::numeric, 110, 90, 105, 1, 'binance')",
    )
    .bind(hour)
    .execute(&database.pool)
    .await;
    assert!(nan_result.is_err(), "NaN open price should be rejected");

    database.drop_database().await;
}

#[tokio::test]
async fn model_runs_enforces_constraints_and_indexes_champions() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };

    let snapshot = vec![0x42_u8; 32];
    let first_id = Uuid::new_v4();
    let second_id = Uuid::new_v4();

    sqlx::query(
        "INSERT INTO model_runs \
         (run_id, task, model, asset, horizon_days, params, data_snapshot, git_commit, metrics, champion) \
         VALUES ($1, 'vol', 'ewma', 'BTC', 1, '{\"lambda\":0.94}'::jsonb, $2, 'abc1234', '{\"qlike\":0.45}'::jsonb, TRUE)",
    )
    .bind(first_id)
    .bind(&snapshot)
    .execute(&database.pool)
    .await
    .unwrap_or_else(|error| panic!("first valid model_run insert failed: {error}"));

    sqlx::query(
        "INSERT INTO model_runs \
         (run_id, task, model, asset, horizon_days, params, data_snapshot, git_commit, metrics, champion) \
         VALUES ($1, 'vol', 'har_rv', 'BTC', 30, '{\"week_days\":7}'::jsonb, $2, 'local', '{\"qlike\":0.31}'::jsonb, FALSE)",
    )
    .bind(second_id)
    .bind(&snapshot)
    .execute(&database.pool)
    .await
    .unwrap_or_else(|error| panic!("second valid model_run insert failed: {error}"));

    let index_exists: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM pg_indexes WHERE tablename = 'model_runs' AND indexname = 'model_runs_champion_idx')",
    )
    .fetch_one(&database.pool)
    .await
    .unwrap_or_else(|error| panic!("pg_indexes query failed: {error}"));
    assert!(index_exists);

    let champion_model: String = sqlx::query_scalar(
        "SELECT model FROM model_runs \
         WHERE task = 'vol' AND asset = 'BTC' AND horizon_days = 1 AND champion \
         ORDER BY created_at DESC LIMIT 1",
    )
    .fetch_one(&database.pool)
    .await
    .unwrap_or_else(|error| panic!("champion query failed: {error}"));
    assert_eq!(champion_model, "ewma");

    let bad_horizon_zero = sqlx::query(
        "INSERT INTO model_runs \
         (run_id, task, model, asset, horizon_days, params, data_snapshot, git_commit, metrics, champion) \
         VALUES ($1, 'vol', 'ewma', 'BTC', 0, '{}'::jsonb, $2, 'local', '{}'::jsonb, FALSE)",
    )
    .bind(Uuid::new_v4())
    .bind(&snapshot)
    .execute(&database.pool)
    .await;
    assert!(bad_horizon_zero.is_err());

    let bad_horizon_high = sqlx::query(
        "INSERT INTO model_runs \
         (run_id, task, model, asset, horizon_days, params, data_snapshot, git_commit, metrics, champion) \
         VALUES ($1, 'vol', 'ewma', 'BTC', 31, '{}'::jsonb, $2, 'local', '{}'::jsonb, FALSE)",
    )
    .bind(Uuid::new_v4())
    .bind(&snapshot)
    .execute(&database.pool)
    .await;
    assert!(bad_horizon_high.is_err());

    let bad_snapshot = sqlx::query(
        "INSERT INTO model_runs \
         (run_id, task, model, asset, horizon_days, params, data_snapshot, git_commit, metrics, champion) \
         VALUES ($1, 'vol', 'ewma', 'BTC', 1, '{}'::jsonb, $2, 'local', '{}'::jsonb, FALSE)",
    )
    .bind(Uuid::new_v4())
    .bind(vec![0x11_u8; 31])
    .execute(&database.pool)
    .await;
    assert!(bad_snapshot.is_err());

    let bad_params_array = sqlx::query(
        "INSERT INTO model_runs \
         (run_id, task, model, asset, horizon_days, params, data_snapshot, git_commit, metrics, champion) \
         VALUES ($1, 'vol', 'ewma', 'BTC', 1, '[]'::jsonb, $2, 'local', '{}'::jsonb, FALSE)",
    )
    .bind(Uuid::new_v4())
    .bind(&snapshot)
    .execute(&database.pool)
    .await;
    assert!(bad_params_array.is_err());

    let bad_metrics_array = sqlx::query(
        "INSERT INTO model_runs \
         (run_id, task, model, asset, horizon_days, params, data_snapshot, git_commit, metrics, champion) \
         VALUES ($1, 'vol', 'ewma', 'BTC', 1, '{}'::jsonb, $2, 'local', '[]'::jsonb, FALSE)",
    )
    .bind(Uuid::new_v4())
    .bind(&snapshot)
    .execute(&database.pool)
    .await;
    assert!(bad_metrics_array.is_err());

    let bad_commit = sqlx::query(
        "INSERT INTO model_runs \
         (run_id, task, model, asset, horizon_days, params, data_snapshot, git_commit, metrics, champion) \
         VALUES ($1, 'vol', 'ewma', 'BTC', 1, '{}'::jsonb, $2, 'bad commit!', '{}'::jsonb, FALSE)",
    )
    .bind(Uuid::new_v4())
    .bind(&snapshot)
    .execute(&database.pool)
    .await;
    assert!(bad_commit.is_err());

    database.drop_database().await;
}

#[tokio::test]
async fn ml_role_can_select_and_insert_risk_tables_without_update_delete_or_events_access() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };

    let role = format!("ledger_ml_risk_{}", Uuid::new_v4().simple());
    let ml_pool = connect_as_ml_role(&database, &role).await;

    let hour = Utc
        .with_ymd_and_hms(2026, 6, 2, 0, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("invalid hour"));
    sqlx::query(
        "INSERT INTO price_history_1h (asset, hour_start, open, high, low, close, volume, source) \
         VALUES ('BTC', $1, 100, 105, 95, 102, 12.5, 'binance') ON CONFLICT (asset, hour_start) DO NOTHING",
    )
    .bind(hour)
    .execute(&ml_pool)
    .await
    .unwrap_or_else(|error| panic!("ml_role insert into price_history_1h failed: {error}"));

    let close_row = sqlx::query("SELECT close::text FROM price_history_1h WHERE asset = 'BTC'")
        .fetch_one(&ml_pool)
        .await
        .unwrap_or_else(|error| panic!("ml_role select from price_history_1h failed: {error}"));
    let close_text: String = close_row.get(0);
    assert!(close_text.starts_with("102"));

    let run_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO model_runs \
         (run_id, task, model, asset, horizon_days, params, data_snapshot, git_commit, metrics, champion) \
         VALUES ($1, 'vol', 'ewma', 'BTC', 7, '{\"lambda\":0.94}'::jsonb, $2, 'local', '{\"qlike\":0.3}'::jsonb, TRUE)",
    )
    .bind(run_id)
    .bind(vec![0xab_u8; 32])
    .execute(&ml_pool)
    .await
    .unwrap_or_else(|error| panic!("ml_role insert into model_runs failed: {error}"));

    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM model_runs WHERE run_id = $1")
        .bind(run_id)
        .fetch_one(&ml_pool)
        .await
        .unwrap_or_else(|error| panic!("ml_role select from model_runs failed: {error}"));
    assert_eq!(count, 1);

    let update_history = sqlx::query("UPDATE price_history_1h SET close = 103 WHERE asset = 'BTC'")
        .execute(&ml_pool)
        .await;
    assert!(update_history.is_err());

    let delete_history = sqlx::query("DELETE FROM price_history_1h WHERE asset = 'BTC'")
        .execute(&ml_pool)
        .await;
    assert!(delete_history.is_err());

    let update_runs = sqlx::query("UPDATE model_runs SET champion = FALSE WHERE run_id = $1")
        .bind(run_id)
        .execute(&ml_pool)
        .await;
    assert!(update_runs.is_err());

    let delete_runs = sqlx::query("DELETE FROM model_runs WHERE run_id = $1")
        .bind(run_id)
        .execute(&ml_pool)
        .await;
    assert!(delete_runs.is_err());

    let read_events = sqlx::query("SELECT count(*) FROM events")
        .execute(&ml_pool)
        .await;
    assert!(read_events.is_err());

    let read_anchors = sqlx::query("SELECT count(*) FROM anchors")
        .execute(&ml_pool)
        .await;
    assert!(read_anchors.is_err());

    ml_pool.close().await;
    let admin_pool = database.admin_pool.clone();
    database.drop_database().await;
    sqlx::query(AssertSqlSafe(format!("DROP ROLE \"{role}\"")))
        .execute(&admin_pool)
        .await
        .unwrap_or_else(|error| panic!("DROP ROLE failed: {error}"));
}
