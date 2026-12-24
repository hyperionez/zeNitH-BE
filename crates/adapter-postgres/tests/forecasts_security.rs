use std::str::FromStr;

use adapter_postgres::PostgresLedgerStore;
use chrono::{DateTime, TimeZone, Utc};
use ledger_app::{
    sync_forecast_assets, AppError, ForecastStore, InMemoryLedgerStore, MAX_FORECAST_ASSETS,
    MAX_FORECAST_MODEL_CHARS,
};
use ledger_hash::{
    canonical_forecast_payload, chain_hash, leaf_hash, ForecastRecord, ForecastValue,
    FORECAST_HASH_VERSION_V1, GENESIS_HASH,
};
use rust_decimal::Decimal;
use sqlx::postgres::{PgConnectOptions, PgPool};
use sqlx::AssertSqlSafe;
use uuid::Uuid;

mod common;

use common::{connect_as_runtime_role, TestDatabase};

const MIGRATION_0016_SQL: &str = include_str!("../migrations/0016_forecasts.sql");
const ML_ROLES_SQL: &str = include_str!("../../../infra/ml-roles.sql");
const ML_GRANTS_SQL: &str = include_str!("../../../infra/ml-grants.sql");
const GRANTS_SQL: &str = include_str!("../../../infra/grants.sql");

struct ForecastInput<'a> {
    seq: u64,
    run_id: Uuid,
    asset: &'a str,
    target: &'a str,
    value: ForecastValue,
    valid_from: DateTime<Utc>,
    valid_to: DateTime<Utc>,
    previous_hash: [u8; 32],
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

async fn insert_model_run(pool: &PgPool, run_id: Uuid, model: &str) {
    sqlx::query(
        "INSERT INTO model_runs (
            run_id, task, model, asset, horizon_days, params, data_snapshot, git_commit, metrics, champion
         ) VALUES (
            $1, 'vol', $2, 'AAA', 1, '{\"lambda\":0.94}'::jsonb, decode(repeat('11', 32), 'hex'),
            'abc1234', '{\"qlike\":0.4}'::jsonb, TRUE
         )",
    )
    .bind(run_id)
    .bind(model)
    .execute(pool)
    .await
    .unwrap_or_else(|error| panic!("insert model_runs failed: {error}"));
}

async fn insert_hashed_forecast(pool: &PgPool, input: ForecastInput<'_>) -> [u8; 32] {
    let created_at = input.valid_from + chrono::Duration::minutes(10);
    let forecast_id = Uuid::new_v4();
    let record = ForecastRecord {
        seq: input.seq,
        forecast_id,
        created_at,
        model_run_id: input.run_id,
        asset: input.asset.to_string(),
        target: input.target.to_string(),
        value: input.value.clone(),
        valid_from: input.valid_from,
        valid_to: input.valid_to,
    };
    let payload = canonical_forecast_payload(&record, FORECAST_HASH_VERSION_V1)
        .unwrap_or_else(|error| panic!("canonical payload failed: {error}"));
    let salt = [u8::try_from(input.seq).unwrap_or(1); 32];
    let leaf = leaf_hash(&salt, &payload);
    let link = chain_hash(&input.previous_hash, &leaf);
    let value_text = match input.value {
        ForecastValue::Decimal(number) => {
            let mut scaled = number;
            scaled.rescale(12);
            scaled.to_string()
        }
        ForecastValue::Label(label) => label,
    };
    let seq_i64 =
        i64::try_from(input.seq).unwrap_or_else(|error| panic!("seq conversion failed: {error}"));
    sqlx::query(
        "INSERT INTO forecasts (
            seq, forecast_id, created_at, model_run_id, asset, target, value,
            valid_from, valid_to, hash_version, salt, leaf_hash, chain_hash
         ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 1, $10, $11, $12)",
    )
    .bind(seq_i64)
    .bind(forecast_id)
    .bind(created_at)
    .bind(input.run_id)
    .bind(input.asset)
    .bind(input.target)
    .bind(value_text)
    .bind(input.valid_from)
    .bind(input.valid_to)
    .bind(salt.as_slice())
    .bind(leaf.as_slice())
    .bind(link.as_slice())
    .execute(pool)
    .await
    .unwrap_or_else(|error| panic!("insert forecast failed: {error}"));
    link
}

fn utc_time(year: i32, month: u32, day: u32, hour: u32, minute: u32, second: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(year, month, day, hour, minute, second)
        .single()
        .unwrap_or_else(|| panic!("invalid utc timestamp"))
}

fn decimal(text: &str) -> Decimal {
    Decimal::from_str(text).unwrap_or_else(|error| panic!("invalid decimal {text}: {error}"))
}

#[test]
fn forecast_grants_sql_enforces_least_privilege_for_ml_and_runtime_roles() {
    let ml_forecast_lines: Vec<&str> = ML_GRANTS_SQL
        .lines()
        .filter(|line| line.contains("TABLE forecasts"))
        .collect();
    assert_eq!(ml_forecast_lines.len(), 1);
    assert!(ml_forecast_lines[0].contains("GRANT SELECT, INSERT ON TABLE forecasts"));
    assert!(!ml_forecast_lines[0].contains("UPDATE"));
    assert!(!ml_forecast_lines[0].contains("DELETE"));
    assert!(!ml_forecast_lines[0].contains("TRUNCATE"));

    let ml_assets_lines: Vec<&str> = ML_GRANTS_SQL
        .lines()
        .filter(|line| line.contains("TABLE forecast_assets"))
        .collect();
    assert_eq!(ml_assets_lines.len(), 1);
    assert!(ml_assets_lines[0].contains("GRANT SELECT ON TABLE forecast_assets"));
    assert!(!ml_assets_lines[0].contains("INSERT"));
    assert!(!ml_assets_lines[0].contains("UPDATE"));
    assert!(!ml_assets_lines[0].contains("DELETE"));

    let runtime_forecast_lines: Vec<&str> = GRANTS_SQL
        .lines()
        .filter(|line| line.contains("TABLE forecasts"))
        .collect();
    assert_eq!(runtime_forecast_lines.len(), 1);
    assert!(runtime_forecast_lines[0].contains("GRANT SELECT ON TABLE forecasts"));
    assert!(!runtime_forecast_lines[0].contains("INSERT"));
    assert!(!runtime_forecast_lines[0].contains("UPDATE"));
    assert!(!runtime_forecast_lines[0].contains("DELETE"));

    let runtime_model_lines: Vec<&str> = GRANTS_SQL
        .lines()
        .filter(|line| line.contains("TABLE model_runs"))
        .collect();
    assert_eq!(runtime_model_lines.len(), 1);
    assert!(runtime_model_lines[0].contains("GRANT SELECT ON TABLE model_runs"));
    assert!(!runtime_model_lines[0].contains("INSERT"));
    assert!(!runtime_model_lines[0].contains("UPDATE"));
    assert!(!runtime_model_lines[0].contains("DELETE"));

    assert!(MIGRATION_0016_SQL.contains("forecasts_next_seq"));
    assert!(MIGRATION_0016_SQL.contains("forecasts_no_update_delete"));
    assert!(MIGRATION_0016_SQL.contains("forecasts_no_truncate"));
}

#[tokio::test]
async fn migration_0016_grants_and_triggers_enforce_append_only_and_role_isolation() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let ml_role = format!("ledger_ml_fc_{}", Uuid::new_v4().simple());
    let runtime_role = format!("ledger_rt_fc_{}", Uuid::new_v4().simple());

    let ml_pool = connect_as_ml_role(&database, &ml_role).await;
    let runtime_pool = connect_as_runtime_role(&database, &runtime_role).await;
    let runtime_store = PostgresLedgerStore::from_pool(runtime_pool.clone());

    let run_id = Uuid::new_v4();
    let long_model = "a".repeat(MAX_FORECAST_MODEL_CHARS);
    insert_model_run(&ml_pool, run_id, &long_model).await;

    let valid_from = utc_time(2026, 12, 16, 0, 0, 0);
    let valid_to = utc_time(2026, 12, 17, 0, 0, 0);

    let first_hash = insert_hashed_forecast(
        &ml_pool,
        ForecastInput {
            seq: 1,
            run_id,
            asset: "AAA",
            target: "vol_1d",
            value: ForecastValue::Decimal(decimal("0.025000000000")),
            valid_from,
            valid_to,
            previous_hash: GENESIS_HASH,
        },
    )
    .await;

    let second_hash = insert_hashed_forecast(
        &ml_pool,
        ForecastInput {
            seq: 2,
            run_id,
            asset: "AAA",
            target: "regime_1d",
            value: ForecastValue::Label("high_vol".to_string()),
            valid_from,
            valid_to,
            previous_hash: first_hash,
        },
    )
    .await;
    assert_ne!(second_hash, GENESIS_HASH);

    assert_sqlstate(
        &ml_pool,
        &format!(
            "INSERT INTO forecasts (
                seq, forecast_id, created_at, model_run_id, asset, target, value,
                valid_from, valid_to, hash_version, salt, leaf_hash, chain_hash
             ) VALUES (
                4, '{}', '2026-12-16T00:10:00Z', '{run_id}', 'AAA', 'vol_7d', '0.050000000000',
                '2026-12-16T00:00:00Z', '2026-12-23T00:00:00Z', 1,
                decode(repeat('04', 32), 'hex'), decode(repeat('05', 32), 'hex'), decode(repeat('06', 32), 'hex')
             )",
            Uuid::new_v4()
        ),
        &["P0001"],
    )
    .await;

    for forbidden_ml in [
        "UPDATE forecasts SET value = '0.990000000000' WHERE seq = 1",
        "DELETE FROM forecasts WHERE seq = 1",
        "TRUNCATE forecasts",
        "INSERT INTO forecast_assets (asset) VALUES ('BBB')",
        "DELETE FROM forecast_assets",
        "SELECT count(*) FROM events",
        "SELECT count(*) FROM anchors",
        "SELECT count(*) FROM settings",
        "SELECT count(*) FROM prices_1h",
        "SELECT count(*) FROM proposals",
        "SELECT count(*) FROM exchange_fills",
    ] {
        assert_sqlstate(&ml_pool, forbidden_ml, &["42501"]).await;
    }

    for forbidden_runtime in [
        &format!(
            "INSERT INTO forecasts (
                seq, forecast_id, created_at, model_run_id, asset, target, value,
                valid_from, valid_to, hash_version, salt, leaf_hash, chain_hash
             ) VALUES (
                3, '{}', '2026-12-16T00:10:00Z', '{run_id}', 'BBB', 'vol_1d', '0.030000000000',
                '2026-12-16T00:00:00Z', '2026-12-17T00:00:00Z', 1,
                decode(repeat('03', 32), 'hex'), decode(repeat('03', 32), 'hex'), decode(repeat('03', 32), 'hex')
             )",
            Uuid::new_v4()
        ),
        "UPDATE forecasts SET value = '0.990000000000' WHERE seq = 1",
        "DELETE FROM forecasts WHERE seq = 1",
        "TRUNCATE forecasts",
        "DELETE FROM model_runs",
    ] {
        assert_sqlstate(&runtime_pool, forbidden_runtime, &["42501"]).await;
    }

    for forbidden_admin in [
        "UPDATE forecasts SET value = '0.990000000000' WHERE seq = 1",
        "DELETE FROM forecasts WHERE seq = 1",
        "TRUNCATE forecasts",
    ] {
        assert_sqlstate(&database.pool, forbidden_admin, &["P0001"]).await;
    }

    let loaded = runtime_store
        .load_forecasts()
        .await
        .unwrap_or_else(|error| panic!("runtime load_forecasts failed: {error}"));
    assert_eq!(loaded.len(), 2);
    assert_eq!(loaded[0].model.len(), MAX_FORECAST_MODEL_CHARS);
    assert_eq!(
        loaded[1].record.value,
        ForecastValue::Label("high_vol".to_string())
    );

    runtime_store
        .replace_forecast_assets(&["AAA".to_string(), "BBB".to_string()])
        .await
        .unwrap_or_else(|error| panic!("runtime replace_forecast_assets failed: {error}"));
    let ml_visible_assets: Vec<String> =
        sqlx::query_scalar("SELECT asset FROM forecast_assets ORDER BY asset")
            .fetch_all(&ml_pool)
            .await
            .unwrap_or_else(|error| panic!("ml read forecast_assets failed: {error}"));
    assert_eq!(
        ml_visible_assets,
        vec!["AAA".to_string(), "BBB".to_string()]
    );

    let forecast_assets_columns: Vec<String> = sqlx::query_scalar(
        "SELECT column_name FROM information_schema.columns
         WHERE table_schema = 'public' AND table_name = 'forecast_assets'
         ORDER BY ordinal_position",
    )
    .fetch_all(&ml_pool)
    .await
    .unwrap_or_else(|error| panic!("schema check failed: {error}"));
    assert_eq!(
        forecast_assets_columns,
        vec!["asset".to_string(), "updated_at".to_string()]
    );

    let ledger = InMemoryLedgerStore::default();
    let synced = sync_forecast_assets(&ledger, &runtime_store)
        .await
        .unwrap_or_else(|error| panic!("sync_forecast_assets failed: {error}"));
    assert!(synced.is_empty());

    ml_pool.close().await;
    runtime_pool.close().await;
    database.drop_database().await;
}

#[tokio::test]
async fn replace_forecast_assets_rejects_malicious_stablecoin_oversized_and_duplicate_inputs() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let runtime_role = format!("ledger_rt_assets_{}", Uuid::new_v4().simple());
    let runtime_pool = connect_as_runtime_role(&database, &runtime_role).await;
    let runtime_store = PostgresLedgerStore::from_pool(runtime_pool.clone());

    runtime_store
        .replace_forecast_assets(&["AAA".to_string()])
        .await
        .unwrap_or_else(|error| panic!("initial replace failed: {error}"));

    for bad_asset in [
        "",
        "aaa",
        "AAA'; DROP TABLE forecast_assets; --",
        "../AAA",
        "AAA\nBBB",
        "AAA\0",
        "A".repeat(21).as_str(),
        "USDT",
        "USDC",
        "FDUSD",
        "DAI",
        "TUSD",
        "BUSD",
        "牛来",
    ] {
        let error = runtime_store
            .replace_forecast_assets(&[bad_asset.to_string()])
            .await
            .err()
            .unwrap_or_else(|| panic!("expected rejection for {bad_asset:?}"));
        assert!(matches!(error, AppError::InvalidQuery(_)), "{error:?}");
    }

    let too_many: Vec<String> = (0..=MAX_FORECAST_ASSETS)
        .map(|index| format!("COIN{index}"))
        .collect();
    let error = runtime_store
        .replace_forecast_assets(&too_many)
        .await
        .err()
        .unwrap_or_else(|| panic!("expected rejection when exceeding MAX_FORECAST_ASSETS"));
    assert!(matches!(error, AppError::InvalidQuery(_)));

    let duplicate_error = runtime_store
        .replace_forecast_assets(&["AAA".to_string(), "AAA".to_string()])
        .await
        .err()
        .unwrap_or_else(|| panic!("expected duplicate asset rejection"));
    assert!(matches!(duplicate_error, AppError::Store(_)));

    let preserved = runtime_store
        .forecast_assets()
        .await
        .unwrap_or_else(|error| panic!("forecast_assets read failed: {error}"));
    assert_eq!(preserved, vec!["AAA".to_string()]);

    runtime_pool.close().await;
    database.drop_database().await;
}

#[tokio::test]
async fn migration_0016_rejects_decimal_values_that_overflow_rust_decimal_and_dos_load_forecasts() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let ml_role = format!("ledger_ml_ovf_{}", Uuid::new_v4().simple());
    let runtime_role = format!("ledger_rt_ovf_{}", Uuid::new_v4().simple());

    let ml_pool = connect_as_ml_role(&database, &ml_role).await;
    let runtime_pool = connect_as_runtime_role(&database, &runtime_role).await;

    let run_id = Uuid::new_v4();
    insert_model_run(&ml_pool, run_id, "ewma").await;

    let overflowing_decimal = "100000000000000000.000000000001";
    let mut parsed = decimal(overflowing_decimal);
    parsed.rescale(12);
    assert_ne!(parsed.scale(), 12);

    let insert_result = sqlx::query(AssertSqlSafe(format!(
        "INSERT INTO forecasts (
            seq, forecast_id, created_at, model_run_id, asset, target, value,
            valid_from, valid_to, hash_version, salt, leaf_hash, chain_hash
         ) VALUES (
            1, '{}', '2026-12-16T00:10:00Z', '{run_id}', 'AAA', 'vol_1d', '{overflowing_decimal}',
            '2026-12-16T00:00:00Z', '2026-12-17T00:00:00Z', 1,
            decode(repeat('01', 32), 'hex'), decode(repeat('02', 32), 'hex'), decode(repeat('03', 32), 'hex')
         )",
        Uuid::new_v4()
    )))
    .execute(&ml_pool)
    .await;

    ml_pool.close().await;
    runtime_pool.close().await;
    database.drop_database().await;

    let error = insert_result.err().unwrap_or_else(|| {
        panic!(
            "migration 0016 CHECK must reject decimals exceeding rust_decimal scale-12 precision"
        )
    });
    let code = error
        .as_database_error()
        .and_then(|database_error| database_error.code())
        .map(|code| code.to_string());
    assert_eq!(code.as_deref(), Some("23514"));
}
