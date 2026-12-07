use std::fmt::Debug;
use std::str::FromStr;

use adapter_postgres::PostgresLedgerStore;
use chrono::Utc;
use ledger_app::{
    record_event, verify_history, AppError, EventDraft, LedgerStore, OsSaltSource, SystemClock,
};
use ledger_core::EventType;
use ledger_import::{
    dry_run, import_events, parse_events, reset_demo, seed_demo, ImportError, DEMO_DATABASE,
    DEMO_EVENTS,
};
use rust_decimal::Decimal;
use sqlx::postgres::{PgConnectOptions, PgPool};
use sqlx::AssertSqlSafe;
use uuid::Uuid;

const DEMO_SQL: &str = include_str!("../../../infra/demo.sql");

fn admin_options() -> Option<PgConnectOptions> {
    let Ok(database_url) = std::env::var("DATABASE_URL") else {
        let required = std::env::var_os("CI").is_some()
            || std::env::var("REQUIRE_DB").is_ok_and(|value| value == "1");
        assert!(
            !required,
            "DATABASE_URL wajib diset saat CI atau REQUIRE_DB=1; test database tidak boleh dilewati"
        );
        eprintln!("PERINGATAN: DATABASE_URL tidak diset, test database DILEWATI");
        return None;
    };
    Some(
        PgConnectOptions::from_str(&database_url)
            .unwrap_or_else(|error| panic!("DATABASE_URL tidak valid: {error}")),
    )
}

async fn connect(options: PgConnectOptions) -> PgPool {
    PgPool::connect_with(options)
        .await
        .unwrap_or_else(|error| panic!("koneksi gagal: {error}"))
}

async fn execute(pool: &PgPool, statement: String) {
    sqlx::query(AssertSqlSafe(statement.clone()))
        .execute(pool)
        .await
        .unwrap_or_else(|error| panic!("{statement:?} gagal: {error}"));
}

async fn run_statements(pool: &PgPool, script: &str) {
    for line in script.lines().map(str::trim) {
        if line.is_empty() || line.starts_with('\\') || line.starts_with(':') {
            continue;
        }
        execute(pool, line.to_string()).await;
    }
}

struct DemoDatabase {
    admin_pool: PgPool,
    admin_options: PgConnectOptions,
    owner_pool: PgPool,
    role: String,
    name: String,
}

impl DemoDatabase {
    async fn create() -> Option<Self> {
        let admin_options = admin_options()?;
        let admin_pool = connect(admin_options.clone()).await;
        let suffix = Uuid::new_v4().simple().to_string();
        let role = format!("ledger_demo_owner_{suffix}");
        let name = format!("ledger_demo_test_{suffix}");
        let password = Uuid::new_v4().simple().to_string();
        let rendered = DEMO_SQL
            .replace(":\"demo_role\"", &format!("\"{role}\""))
            .replace(":\"demo_database\"", &format!("\"{name}\""));
        let (server_part, database_part) = rendered
            .split_once("\\connect")
            .unwrap_or_else(|| panic!("demo.sql tanpa \\connect"));
        run_statements(&admin_pool, server_part).await;
        execute(
            &admin_pool,
            format!("ALTER ROLE \"{role}\" PASSWORD '{password}'"),
        )
        .await;
        let (_, after_connect_line) = database_part
            .split_once('\n')
            .unwrap_or_else(|| panic!("demo.sql berhenti di baris \\connect"));
        let admin_in_database = connect(admin_options.clone().database(&name)).await;
        run_statements(&admin_in_database, after_connect_line).await;
        admin_in_database.close().await;
        let owner_pool = connect(
            admin_options
                .clone()
                .database(&name)
                .username(&role)
                .password(&password),
        )
        .await;
        Some(Self {
            admin_pool,
            admin_options,
            owner_pool,
            role,
            name,
        })
    }

    fn owner_store(&self) -> PostgresLedgerStore {
        PostgresLedgerStore::from_pool(self.owner_pool.clone())
    }

    async fn superuser_store(&self) -> PostgresLedgerStore {
        PostgresLedgerStore::from_pool(
            connect(self.admin_options.clone().database(&self.name)).await,
        )
    }

    async fn drop(self) {
        self.owner_pool.close().await;
        execute(
            &self.admin_pool,
            format!("DROP DATABASE \"{}\" WITH (FORCE)", self.name),
        )
        .await;
        execute(&self.admin_pool, format!("DROP ROLE \"{}\"", self.role)).await;
    }
}

struct SuperuserOwnedDatabase {
    admin_pool: PgPool,
    pool: PgPool,
    name: String,
}

impl SuperuserOwnedDatabase {
    async fn create() -> Option<Self> {
        let admin_options = admin_options()?;
        let admin_pool = connect(admin_options.clone()).await;
        let name = format!("ledger_demo_superuser_{}", Uuid::new_v4().simple());
        execute(&admin_pool, format!("CREATE DATABASE \"{name}\"")).await;
        let pool = connect(admin_options.database(&name)).await;
        Some(Self {
            admin_pool,
            pool,
            name,
        })
    }

    fn store(&self) -> PostgresLedgerStore {
        PostgresLedgerStore::from_pool(self.pool.clone())
    }

    async fn public_table_count(&self) -> i64 {
        sqlx::query_scalar("SELECT count(*) FROM pg_catalog.pg_tables WHERE schemaname = 'public'")
            .fetch_one(&self.pool)
            .await
            .unwrap_or_else(|error| panic!("hitung tabel gagal: {error}"))
    }

    async fn drop(self) {
        self.pool.close().await;
        execute(
            &self.admin_pool,
            format!("DROP DATABASE \"{}\" WITH (FORCE)", self.name),
        )
        .await;
    }
}

fn fixture_len() -> usize {
    parse_events(DEMO_EVENTS)
        .unwrap_or_else(|error| panic!("fixture demo tidak sah: {error}"))
        .len()
}

async fn event_count(store: &PostgresLedgerStore) -> usize {
    store
        .load_all()
        .await
        .unwrap_or_else(|error| panic!("load_all gagal: {error}"))
        .len()
}

fn assert_refused_as_demo_target<T: Debug>(result: Result<T, ImportError>) {
    assert!(
        matches!(result, Err(ImportError::Store(AppError::InvalidQuery(_)))),
        "harus ditolak oleh guard target demo, bukan {result:?}"
    );
}

#[tokio::test]
async fn the_demo_fixture_passes_the_import_dry_run() {
    let records = parse_events(DEMO_EVENTS).unwrap_or_else(|error| panic!("{error}"));
    dry_run(&records)
        .await
        .unwrap_or_else(|error| panic!("dry run gagal: {error}"));
    assert!(records.len() >= 40);
}

#[tokio::test]
async fn seeding_fills_an_empty_demo_database_only_once() {
    let Some(database) = DemoDatabase::create().await else {
        return;
    };
    let store = database.owner_store();
    let first = seed_demo(&store, &database.name, &SystemClock, &OsSaltSource)
        .await
        .unwrap_or_else(|error| panic!("seed gagal: {error}"));
    let second = seed_demo(&store, &database.name, &SystemClock, &OsSaltSource)
        .await
        .unwrap_or_else(|error| panic!("seed kedua gagal: {error}"));
    assert_eq!(
        first.map(|summary| summary.values().sum::<usize>()),
        Some(fixture_len())
    );
    assert_eq!(second, None);
    assert_eq!(event_count(&store).await, fixture_len());
    verify_history(&store)
        .await
        .unwrap_or_else(|error| panic!("verifikasi gagal: {error}"));
    database.drop().await;
}

#[tokio::test]
async fn reset_brings_back_the_fixture_after_demo_writes() {
    let Some(database) = DemoDatabase::create().await else {
        return;
    };
    let store = database.owner_store();
    seed_demo(&store, &database.name, &SystemClock, &OsSaltSource)
        .await
        .unwrap_or_else(|error| panic!("seed gagal: {error}"));
    let draft = EventDraft {
        event_type: EventType::Deposit,
        asset: None,
        quantity: None,
        price_usd: None,
        amount_usd: Decimal::from(123),
        fee_usd: Decimal::ZERO,
        note: None,
        reverses_seq: None,
        occurred_at: Utc::now(),
        source: "manual".to_string(),
        to_asset: None,
        to_quantity: None,
    };
    record_event(&store, &SystemClock, &OsSaltSource, draft)
        .await
        .unwrap_or_else(|error| panic!("catat gagal: {error}"));
    assert_eq!(event_count(&store).await, fixture_len() + 1);
    reset_demo(&store, &database.name, &SystemClock, &OsSaltSource)
        .await
        .unwrap_or_else(|error| panic!("reset gagal: {error}"));
    assert_eq!(event_count(&store).await, fixture_len());
    verify_history(&store)
        .await
        .unwrap_or_else(|error| panic!("verifikasi gagal: {error}"));
    database.drop().await;
}

#[tokio::test]
async fn seed_and_reset_refuse_a_database_with_another_name() {
    let Some(database) = DemoDatabase::create().await else {
        return;
    };
    let store = database.owner_store();
    assert_ne!(database.name, DEMO_DATABASE);
    assert_refused_as_demo_target(
        seed_demo(&store, DEMO_DATABASE, &SystemClock, &OsSaltSource).await,
    );
    seed_demo(&store, &database.name, &SystemClock, &OsSaltSource)
        .await
        .unwrap_or_else(|error| panic!("seed gagal: {error}"));
    assert_refused_as_demo_target(
        reset_demo(&store, DEMO_DATABASE, &SystemClock, &OsSaltSource).await,
    );
    assert_eq!(event_count(&store).await, fixture_len());
    database.drop().await;
}

#[tokio::test]
async fn reset_refuses_a_role_that_does_not_own_the_database() {
    let Some(database) = DemoDatabase::create().await else {
        return;
    };
    seed_demo(
        &database.owner_store(),
        &database.name,
        &SystemClock,
        &OsSaltSource,
    )
    .await
    .unwrap_or_else(|error| panic!("seed gagal: {error}"));
    let other_role = database.superuser_store().await;
    assert_refused_as_demo_target(
        reset_demo(&other_role, &database.name, &SystemClock, &OsSaltSource).await,
    );
    assert_eq!(event_count(&other_role).await, fixture_len());
    database.drop().await;
}

#[tokio::test]
async fn seed_refuses_a_database_owned_by_a_superuser() {
    let Some(database) = SuperuserOwnedDatabase::create().await else {
        return;
    };
    assert_refused_as_demo_target(
        seed_demo(
            &database.store(),
            &database.name,
            &SystemClock,
            &OsSaltSource,
        )
        .await,
    );
    assert_eq!(database.public_table_count().await, 0);
    database.drop().await;
}

#[tokio::test]
async fn reset_refuses_a_superuser_that_owns_the_database() {
    let Some(database) = SuperuserOwnedDatabase::create().await else {
        return;
    };
    let store = database.store();
    store
        .migrate()
        .await
        .unwrap_or_else(|error| panic!("migrasi gagal: {error}"));
    let records = parse_events(DEMO_EVENTS).unwrap_or_else(|error| panic!("{error}"));
    import_events(&store, &SystemClock, &OsSaltSource, &records)
        .await
        .unwrap_or_else(|error| panic!("impor gagal: {error}"));
    assert_refused_as_demo_target(
        reset_demo(&store, &database.name, &SystemClock, &OsSaltSource).await,
    );
    assert_eq!(event_count(&store).await, fixture_len());
    database.drop().await;
}
