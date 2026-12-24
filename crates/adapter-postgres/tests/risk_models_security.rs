use std::str::FromStr;

use sqlx::postgres::{PgConnectOptions, PgPool};
use sqlx::AssertSqlSafe;
use uuid::Uuid;

mod common;

use common::{connect_as_runtime_role, TestDatabase};

const MIGRATION_0015_SQL: &str = include_str!("../migrations/0015_risk_models.sql");
const ML_ROLES_SQL: &str = include_str!("../../../infra/ml-roles.sql");
const ML_GRANTS_SQL: &str = include_str!("../../../infra/ml-grants.sql");
const GRANTS_SQL: &str = include_str!("../../../infra/grants.sql");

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

#[test]
fn ml_grants_sql_allows_only_select_insert_on_risk_tables_and_never_exposes_private_tables() {
    let price_history_lines: Vec<&str> = ML_GRANTS_SQL
        .lines()
        .filter(|line| line.contains("price_history_1h"))
        .collect();
    assert_eq!(price_history_lines.len(), 1);
    assert!(price_history_lines[0].contains("GRANT SELECT, INSERT ON TABLE price_history_1h"));
    assert!(!price_history_lines[0].contains("UPDATE"));
    assert!(!price_history_lines[0].contains("DELETE"));
    assert!(!price_history_lines[0].contains("TRUNCATE"));

    let model_runs_lines: Vec<&str> = ML_GRANTS_SQL
        .lines()
        .filter(|line| line.contains("model_runs"))
        .collect();
    assert_eq!(model_runs_lines.len(), 1);
    assert!(model_runs_lines[0].contains("GRANT SELECT, INSERT ON TABLE model_runs"));
    assert!(!model_runs_lines[0].contains("UPDATE"));
    assert!(!model_runs_lines[0].contains("DELETE"));
    assert!(!model_runs_lines[0].contains("TRUNCATE"));

    for forbidden_table in [
        "TABLE events",
        "TABLE anchors",
        "TABLE anchor_settings",
        "TABLE anchor_prices",
        "TABLE prices_1h",
        "TABLE settings",
        "TABLE proposals",
        "TABLE llm_calls",
        "TABLE llm_cache",
        "TABLE exchange_fills",
        "TABLE exchange_sync_cursors",
        "TABLE exchange_balance_snapshots",
        "TABLE reconciliation_resolutions",
        "TABLE asset_categories",
    ] {
        assert!(
            !ML_GRANTS_SQL.contains(forbidden_table),
            "ml-grants.sql must never grant access to {forbidden_table}"
        );
    }

    assert!(!GRANTS_SQL.contains("DELETE ON TABLE price_history_1h"));
    assert!(!GRANTS_SQL.contains("DELETE ON TABLE model_runs"));
    assert!(MIGRATION_0015_SQL.contains("pg_column_size(params) < 16384"));
    assert!(MIGRATION_0015_SQL.contains("pg_column_size(metrics) < 65536"));
    assert!(MIGRATION_0015_SQL.contains("octet_length(data_snapshot) = 32"));
}

#[tokio::test]
async fn migration_0015_and_ml_grants_enforce_least_privilege_and_constraints() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let ml_role = format!("ledger_ml_risk_{}", Uuid::new_v4().simple());
    let runtime_role = format!("ledger_rt_risk_{}", Uuid::new_v4().simple());

    let ml_pool = connect_as_ml_role(&database, &ml_role).await;
    let runtime_pool = connect_as_runtime_role(&database, &runtime_role).await;

    sqlx::query(
        "INSERT INTO price_history_1h (asset, hour_start, open, high, low, close, volume, source)
         VALUES ('AAA', '2026-01-01T00:00:00Z', 100.0, 105.0, 95.0, 102.0, 50.0, 'binance')",
    )
    .execute(&ml_pool)
    .await
    .unwrap_or_else(|error| panic!("ledger_ml must insert valid price_history_1h row: {error}"));

    let count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM price_history_1h WHERE asset = 'AAA'")
            .fetch_one(&ml_pool)
            .await
            .unwrap_or_else(|error| panic!("ledger_ml must read price_history_1h: {error}"));
    assert_eq!(count, 1);

    let run_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO model_runs (
            run_id, task, model, asset, horizon_days, params, data_snapshot, git_commit, metrics, champion
         ) VALUES (
            $1, 'vol', 'ewma', 'AAA', 1, '{\"lambda\":0.94}'::jsonb, decode(repeat('11', 32), 'hex'),
            'abc1234', '{\"qlike\":0.4}'::jsonb, TRUE
         )",
    )
    .bind(run_id)
    .execute(&ml_pool)
    .await
    .unwrap_or_else(|error| panic!("ledger_ml must insert valid model_runs row: {error}"));

    let run_count: i64 = sqlx::query_scalar("SELECT count(*) FROM model_runs WHERE asset = 'AAA'")
        .fetch_one(&ml_pool)
        .await
        .unwrap_or_else(|error| panic!("ledger_ml must read model_runs: {error}"));
    assert_eq!(run_count, 1);

    for denied_ml_stmt in [
        "UPDATE price_history_1h SET close = 999.0 WHERE asset = 'AAA'",
        "DELETE FROM price_history_1h WHERE asset = 'AAA'",
        "TRUNCATE TABLE price_history_1h",
        "UPDATE model_runs SET champion = FALSE WHERE asset = 'AAA'",
        "DELETE FROM model_runs WHERE asset = 'AAA'",
        "TRUNCATE TABLE model_runs",
        "SELECT count(*) FROM events",
        "SELECT count(*) FROM anchors",
        "SELECT count(*) FROM anchor_settings",
        "SELECT count(*) FROM anchor_prices",
        "SELECT count(*) FROM prices_1h",
        "SELECT count(*) FROM settings",
        "SELECT count(*) FROM proposals",
        "SELECT count(*) FROM llm_calls",
        "SELECT count(*) FROM exchange_fills",
        "SELECT count(*) FROM reconciliation_resolutions",
    ] {
        assert_sqlstate(&ml_pool, denied_ml_stmt, &["42501"]).await;
    }

    for denied_runtime_stmt in [
        "INSERT INTO price_history_1h (asset, hour_start, open, high, low, close, volume, source)
         VALUES ('BBB', '2026-01-01T00:00:00Z', 10.0, 11.0, 9.0, 10.5, 1.0, 'binance')",
        "DELETE FROM price_history_1h",
        "DELETE FROM model_runs",
    ] {
        assert_sqlstate(&runtime_pool, denied_runtime_stmt, &["42501"]).await;
    }

    for bad_bar_sql in [
        "INSERT INTO price_history_1h (asset, hour_start, open, high, low, close, volume, source)
         VALUES ('btc', '2026-01-01T01:00:00Z', 100, 105, 95, 102, 10, 'binance')",
        "INSERT INTO price_history_1h (asset, hour_start, open, high, low, close, volume, source)
         VALUES ('AAA', '2026-01-01T01:00:01Z', 100, 105, 95, 102, 10, 'binance')",
        "INSERT INTO price_history_1h (asset, hour_start, open, high, low, close, volume, source)
         VALUES ('AAA', '2026-01-01T02:00:00Z', 0, 105, 0, 102, 10, 'binance')",
        "INSERT INTO price_history_1h (asset, hour_start, open, high, low, close, volume, source)
         VALUES ('AAA', '2026-01-01T03:00:00Z', 'NaN', 105, 95, 102, 10, 'binance')",
        "INSERT INTO price_history_1h (asset, hour_start, open, high, low, close, volume, source)
         VALUES ('AAA', '2026-01-01T04:00:00Z', 'Infinity', 'Infinity', 95, 102, 10, 'binance')",
        "INSERT INTO price_history_1h (asset, hour_start, open, high, low, close, volume, source)
         VALUES ('AAA', '2026-01-01T05:00:00Z', 100, 105, 95, 102, -1, 'binance')",
        "INSERT INTO price_history_1h (asset, hour_start, open, high, low, close, volume, source)
         VALUES ('AAA', '2026-01-01T06:00:00Z', 100, 99, 95, 98, 10, 'binance')",
        "INSERT INTO price_history_1h (asset, hour_start, open, high, low, close, volume, source)
         VALUES ('AAA', '2026-01-01T07:00:00Z', 100, 105, 101, 102, 10, 'binance')",
        "INSERT INTO price_history_1h (asset, hour_start, open, high, low, close, volume, source)
         VALUES ('AAA', '2026-01-01T08:00:00Z', 100, 105, 95, 102, 10, 'BAD SOURCE!')",
    ] {
        assert_sqlstate(&ml_pool, bad_bar_sql, &["23514", "22003", "22P02"]).await;
    }

    let huge_params = format!(r#"{{"blob":"{}"}}"#, "x".repeat(20_000));
    let huge_metrics = format!(r#"{{"blob":"{}"}}"#, "x".repeat(70_000));
    let huge_params_sql = format!(
        "INSERT INTO model_runs (run_id, task, model, asset, horizon_days, params, data_snapshot, git_commit, metrics, champion)
         VALUES ('{}', 'vol', 'ewma', 'AAA', 1, '{}'::jsonb, decode(repeat('11', 32), 'hex'), 'abc1234', '{{}}'::jsonb, FALSE)",
        Uuid::new_v4(),
        huge_params
    );
    let huge_metrics_sql = format!(
        "INSERT INTO model_runs (run_id, task, model, asset, horizon_days, params, data_snapshot, git_commit, metrics, champion)
         VALUES ('{}', 'vol', 'ewma', 'AAA', 1, '{{}}'::jsonb, decode(repeat('11', 32), 'hex'), 'abc1234', '{}'::jsonb, FALSE)",
        Uuid::new_v4(),
        huge_metrics
    );

    let bad_run_sqls = [
        format!(
            "INSERT INTO model_runs (run_id, task, model, asset, horizon_days, params, data_snapshot, git_commit, metrics, champion)
             VALUES ('{}', 'vol', 'ewma', 'AAA', 0, '{{}}'::jsonb, decode(repeat('11', 32), 'hex'), 'abc1234', '{{}}'::jsonb, FALSE)",
            Uuid::new_v4()
        ),
        format!(
            "INSERT INTO model_runs (run_id, task, model, asset, horizon_days, params, data_snapshot, git_commit, metrics, champion)
             VALUES ('{}', 'vol', 'ewma', 'AAA', 31, '{{}}'::jsonb, decode(repeat('11', 32), 'hex'), 'abc1234', '{{}}'::jsonb, FALSE)",
            Uuid::new_v4()
        ),
        format!(
            "INSERT INTO model_runs (run_id, task, model, asset, horizon_days, params, data_snapshot, git_commit, metrics, champion)
             VALUES ('{}', 'vol', 'ewma', 'AAA', 1, '[]'::jsonb, decode(repeat('11', 32), 'hex'), 'abc1234', '{{}}'::jsonb, FALSE)",
            Uuid::new_v4()
        ),
        format!(
            "INSERT INTO model_runs (run_id, task, model, asset, horizon_days, params, data_snapshot, git_commit, metrics, champion)
             VALUES ('{}', 'vol', 'ewma', 'AAA', 1, '{{}}'::jsonb, decode(repeat('11', 31), 'hex'), 'abc1234', '{{}}'::jsonb, FALSE)",
            Uuid::new_v4()
        ),
        format!(
            "INSERT INTO model_runs (run_id, task, model, asset, horizon_days, params, data_snapshot, git_commit, metrics, champion)
             VALUES ('{}', 'vol', 'ewma', 'AAA', 1, '{{}}'::jsonb, decode(repeat('11', 32), 'hex'), 'bad;commit', '{{}}'::jsonb, FALSE)",
            Uuid::new_v4()
        ),
        huge_params_sql,
        huge_metrics_sql,
    ];
    for sql in &bad_run_sqls {
        assert_sqlstate(&ml_pool, sql, &["23514"]).await;
    }

    ml_pool.close().await;
    runtime_pool.close().await;
    for role in [&ml_role, &runtime_role] {
        let _ = sqlx::raw_sql(AssertSqlSafe(format!(
            "REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA public FROM \"{role}\";
             REVOKE ALL PRIVILEGES ON SCHEMA public FROM \"{role}\";
             REVOKE ALL PRIVILEGES ON DATABASE \"{}\" FROM \"{role}\";
             DROP ROLE IF EXISTS \"{role}\";",
            database.name
        )))
        .execute(&database.pool)
        .await;
    }
    database.drop_database().await;
}
