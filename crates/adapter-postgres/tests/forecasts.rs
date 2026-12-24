use std::str::FromStr;

use adapter_postgres::PostgresLedgerStore;
use chrono::{DateTime, Duration, TimeZone, Utc};
use ledger_app::{
    verify_forecast_links, AppError, ForecastStore, MAX_FORECAST_ASSETS, MAX_FORECAST_MODEL_CHARS,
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
        .unwrap_or_else(|error| panic!("ml role/grants failed: {error}"));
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

async fn insert_model_run(pool: &PgPool, model: &str, asset: &str) -> Uuid {
    let run_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO model_runs \
         (run_id, task, model, asset, horizon_days, params, data_snapshot, git_commit, metrics, champion) \
         VALUES ($1, 'vol', $2, $3, 1, '{}'::jsonb, $4, 'testcommit', '{}'::jsonb, TRUE)",
    )
    .bind(run_id)
    .bind(model)
    .bind(asset)
    .bind(vec![7_u8; 32])
    .execute(pool)
    .await
    .unwrap_or_else(|error| panic!("insert model_run failed: {error}"));
    run_id
}

async fn insert_forecast_row(
    pool: &PgPool,
    record: &ForecastRecord,
    salt: &[u8; 32],
    leaf: &[u8; 32],
    link: &[u8; 32],
    value_text: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO forecasts \
         (seq, forecast_id, created_at, model_run_id, asset, target, value, \
          valid_from, valid_to, hash_version, salt, leaf_hash, chain_hash) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)",
    )
    .bind(i64::try_from(record.seq).unwrap_or(i64::MAX))
    .bind(record.forecast_id)
    .bind(record.created_at)
    .bind(record.model_run_id)
    .bind(&record.asset)
    .bind(&record.target)
    .bind(value_text)
    .bind(record.valid_from)
    .bind(record.valid_to)
    .bind(i16::try_from(FORECAST_HASH_VERSION_V1).unwrap_or(1))
    .bind(salt.as_slice())
    .bind(leaf.as_slice())
    .bind(link.as_slice())
    .execute(pool)
    .await
    .map(|_| ())
}

fn decimal(text: &str) -> Decimal {
    Decimal::from_str(text).unwrap_or_else(|error| panic!("invalid decimal {text}: {error}"))
}

fn utc_micros(year: i32, month: u32, day: u32, hour: u32, micros: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(year, month, day, hour, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("invalid datetime"))
        + Duration::microseconds(i64::from(micros))
}

#[tokio::test]
async fn forecasts_table_enforces_constraints_and_immutability_and_round_trips_through_store() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };

    let max_model = "a".repeat(MAX_FORECAST_MODEL_CHARS);
    let run_id_1 = insert_model_run(&database.pool, "har_rv", "BTC").await;
    let run_id_2 = insert_model_run(&database.pool, &max_model, "BTC").await;

    let valid_from = utc_micros(2026, 12, 16, 0, 0);
    let valid_to = valid_from + Duration::days(1);

    let record_1 = ForecastRecord {
        seq: 1,
        forecast_id: Uuid::new_v4(),
        created_at: utc_micros(2026, 12, 16, 0, 654_321),
        model_run_id: run_id_1,
        asset: "BTC".to_string(),
        target: "vol_1d".to_string(),
        value: ForecastValue::Decimal(decimal("0.032100000000")),
        valid_from,
        valid_to,
    };
    let payload_1 = canonical_forecast_payload(&record_1, FORECAST_HASH_VERSION_V1)
        .unwrap_or_else(|error| panic!("payload 1 failed: {error}"));
    let salt_1 = [1_u8; 32];
    let leaf_1 = leaf_hash(&salt_1, &payload_1);
    let link_1 = chain_hash(&GENESIS_HASH, &leaf_1);

    insert_forecast_row(
        &database.pool,
        &record_1,
        &salt_1,
        &leaf_1,
        &link_1,
        "0.032100000000",
    )
    .await
    .unwrap_or_else(|error| panic!("insert forecast 1 failed: {error}"));

    let skipped_seq = ForecastRecord {
        seq: 3,
        forecast_id: Uuid::new_v4(),
        target: "vol_7d".to_string(),
        ..record_1.clone()
    };
    assert!(insert_forecast_row(
        &database.pool,
        &skipped_seq,
        &salt_1,
        &leaf_1,
        &link_1,
        "0.080000000000",
    )
    .await
    .is_err());

    let duplicate_target = ForecastRecord {
        seq: 2,
        forecast_id: Uuid::new_v4(),
        ..record_1.clone()
    };
    assert!(insert_forecast_row(
        &database.pool,
        &duplicate_target,
        &salt_1,
        &leaf_1,
        &link_1,
        "0.032100000000",
    )
    .await
    .is_err());

    let inverted_window = ForecastRecord {
        seq: 2,
        forecast_id: Uuid::new_v4(),
        target: "vol_7d".to_string(),
        valid_to: valid_from,
        ..record_1.clone()
    };
    assert!(insert_forecast_row(
        &database.pool,
        &inverted_window,
        &salt_1,
        &leaf_1,
        &link_1,
        "0.080000000000",
    )
    .await
    .is_err());

    let bad_value = ForecastRecord {
        seq: 2,
        forecast_id: Uuid::new_v4(),
        target: "vol_7d".to_string(),
        ..record_1.clone()
    };
    assert!(insert_forecast_row(
        &database.pool,
        &bad_value,
        &salt_1,
        &leaf_1,
        &link_1,
        "0.08",
    )
    .await
    .is_err());

    let record_2 = ForecastRecord {
        seq: 2,
        forecast_id: Uuid::new_v4(),
        created_at: utc_micros(2026, 12, 16, 0, 999_001),
        model_run_id: run_id_2,
        asset: "BTC".to_string(),
        target: "regime".to_string(),
        value: ForecastValue::Label("high_vol".to_string()),
        valid_from,
        valid_to,
    };
    let payload_2 = canonical_forecast_payload(&record_2, FORECAST_HASH_VERSION_V1)
        .unwrap_or_else(|error| panic!("payload 2 failed: {error}"));
    let salt_2 = [2_u8; 32];
    let leaf_2 = leaf_hash(&salt_2, &payload_2);
    let link_2 = chain_hash(&link_1, &leaf_2);

    insert_forecast_row(
        &database.pool,
        &record_2,
        &salt_2,
        &leaf_2,
        &link_2,
        "high_vol",
    )
    .await
    .unwrap_or_else(|error| panic!("insert forecast 2 failed: {error}"));

    assert!(
        sqlx::query("UPDATE forecasts SET value = '0.010000000000' WHERE seq = 1")
            .execute(&database.pool)
            .await
            .is_err()
    );
    assert!(sqlx::query("DELETE FROM forecasts WHERE seq = 1")
        .execute(&database.pool)
        .await
        .is_err());
    assert!(sqlx::query("TRUNCATE forecasts")
        .execute(&database.pool)
        .await
        .is_err());

    let loaded = database
        .store
        .load_forecasts()
        .await
        .unwrap_or_else(|error| panic!("load_forecasts failed: {error}"));
    assert_eq!(loaded.len(), 2);
    assert_eq!(loaded[0].record, record_1);
    assert_eq!(loaded[0].model, "har_rv");
    assert_eq!(loaded[1].record, record_2);
    assert_eq!(loaded[1].model.len(), MAX_FORECAST_MODEL_CHARS);
    assert!(verify_forecast_links(&loaded).is_ok());

    database.drop_database().await;
}

#[tokio::test]
async fn forecast_assets_replaces_atomically_and_rejects_invalid_lists() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };

    assert!(database
        .store
        .forecast_assets()
        .await
        .unwrap_or_else(|error| panic!("initial assets failed: {error}"))
        .is_empty());

    database
        .store
        .replace_forecast_assets(&["SOL".to_string(), "BTC".to_string()])
        .await
        .unwrap_or_else(|error| panic!("first replace failed: {error}"));
    assert_eq!(
        database
            .store
            .forecast_assets()
            .await
            .unwrap_or_else(|error| panic!("read assets failed: {error}")),
        vec!["BTC".to_string(), "SOL".to_string()]
    );

    let rejected_stable = database
        .store
        .replace_forecast_assets(&["USDT".to_string()])
        .await;
    assert!(matches!(rejected_stable, Err(AppError::InvalidQuery(_))));

    let too_many: Vec<String> = (0..=MAX_FORECAST_ASSETS)
        .map(|index| format!("C{index:03}"))
        .collect();
    let rejected_count = database.store.replace_forecast_assets(&too_many).await;
    assert!(matches!(rejected_count, Err(AppError::InvalidQuery(_))));

    assert_eq!(
        database
            .store
            .forecast_assets()
            .await
            .unwrap_or_else(|error| panic!("assets after failed replace: {error}")),
        vec!["BTC".to_string(), "SOL".to_string()]
    );

    database
        .store
        .replace_forecast_assets(&[])
        .await
        .unwrap_or_else(|error| panic!("clear replace failed: {error}"));
    assert!(database
        .store
        .forecast_assets()
        .await
        .unwrap_or_else(|error| panic!("empty assets failed: {error}"))
        .is_empty());

    database.drop_database().await;
}

#[tokio::test]
async fn migration_0016_grants_allow_runtime_and_ml_roles_their_exact_operations() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };

    let runtime_role = format!("rt_fc_{}", &Uuid::new_v4().simple().to_string()[..12]);
    let ml_role = format!("ml_fc_{}", &Uuid::new_v4().simple().to_string()[..12]);

    let runtime_pool = connect_as_runtime_role(&database, &runtime_role).await;
    let ml_pool = connect_as_ml_role(&database, &ml_role).await;
    let runtime_store = PostgresLedgerStore::from_pool(runtime_pool.clone());

    runtime_store
        .replace_forecast_assets(&["BTC".to_string(), "ETH".to_string()])
        .await
        .unwrap_or_else(|error| panic!("runtime replace_forecast_assets failed: {error}"));

    let ml_assets: Vec<String> =
        sqlx::query_scalar("SELECT asset FROM forecast_assets ORDER BY asset")
            .fetch_all(&ml_pool)
            .await
            .unwrap_or_else(|error| panic!("ml select forecast_assets failed: {error}"));
    assert_eq!(ml_assets, vec!["BTC".to_string(), "ETH".to_string()]);

    let run_id = insert_model_run(&ml_pool, "ewma", "BTC").await;
    let valid_from = utc_micros(2026, 12, 16, 0, 0);
    let valid_to = valid_from + Duration::days(1);
    let record = ForecastRecord {
        seq: 1,
        forecast_id: Uuid::new_v4(),
        created_at: utc_micros(2026, 12, 16, 0, 123_456),
        model_run_id: run_id,
        asset: "BTC".to_string(),
        target: "vol_1d".to_string(),
        value: ForecastValue::Decimal(decimal("0.041000000000")),
        valid_from,
        valid_to,
    };
    let payload = canonical_forecast_payload(&record, FORECAST_HASH_VERSION_V1)
        .unwrap_or_else(|error| panic!("payload failed: {error}"));
    let salt = [9_u8; 32];
    let leaf = leaf_hash(&salt, &payload);
    let link = chain_hash(&GENESIS_HASH, &leaf);

    insert_forecast_row(&ml_pool, &record, &salt, &leaf, &link, "0.041000000000")
        .await
        .unwrap_or_else(|error| panic!("ml insert forecast failed: {error}"));

    let loaded = runtime_store
        .load_forecasts()
        .await
        .unwrap_or_else(|error| panic!("runtime load_forecasts failed: {error}"));
    assert_eq!(loaded.len(), 1);
    assert_eq!(loaded[0].model, "ewma");
    assert!(verify_forecast_links(&loaded).is_ok());

    ml_pool.close().await;
    runtime_pool.close().await;
    let admin_pool = database.admin_pool.clone();
    database.drop_database().await;
    for role in [ml_role, runtime_role] {
        sqlx::query(AssertSqlSafe(format!("DROP ROLE \"{role}\"")))
            .execute(&admin_pool)
            .await
            .unwrap_or_else(|error| panic!("DROP ROLE {role} failed: {error}"));
    }
}
