#![allow(dead_code)]

use std::str::FromStr;

use adapter_postgres::PostgresLedgerStore;
use sqlx::postgres::{PgConnectOptions, PgPool};
use sqlx::AssertSqlSafe;
use uuid::Uuid;

pub struct TestDatabase {
    pub admin_pool: PgPool,
    pub pool: PgPool,
    pub name: String,
    pub store: PostgresLedgerStore,
}

pub fn database_required() -> bool {
    std::env::var_os("CI").is_some() || std::env::var("REQUIRE_DB").is_ok_and(|value| value == "1")
}

pub fn required_database_url() -> Option<String> {
    match std::env::var("DATABASE_URL") {
        Ok(database_url) => Some(database_url),
        Err(_) if database_required() => {
            panic!("DATABASE_URL wajib diset saat CI atau REQUIRE_DB=1; test database tidak boleh dilewati")
        }
        Err(_) => {
            eprintln!("PERINGATAN: DATABASE_URL tidak diset, test database DILEWATI");
            None
        }
    }
}

impl TestDatabase {
    pub async fn create() -> Option<Self> {
        let database = Self::create_unmigrated().await?;
        database
            .store
            .migrate()
            .await
            .unwrap_or_else(|error| panic!("migrasi gagal: {error}"));
        Some(database)
    }

    pub async fn create_unmigrated() -> Option<Self> {
        let database_url = required_database_url()?;
        let admin_pool = PgPool::connect(&database_url)
            .await
            .unwrap_or_else(|error| panic!("koneksi admin gagal: {error}"));
        let name = format!("ledger_test_{}", Uuid::new_v4().simple());
        sqlx::query(AssertSqlSafe(format!("CREATE DATABASE \"{name}\"")))
            .execute(&admin_pool)
            .await
            .unwrap_or_else(|error| panic!("CREATE DATABASE gagal: {error}"));
        let options = PgConnectOptions::from_str(&database_url)
            .unwrap_or_else(|error| panic!("DATABASE_URL tidak valid: {error}"))
            .database(&name);
        let pool = PgPool::connect_with(options)
            .await
            .unwrap_or_else(|error| panic!("koneksi database test gagal: {error}"));
        let store = PostgresLedgerStore::from_pool(pool.clone());
        Some(Self {
            admin_pool,
            pool,
            name,
            store,
        })
    }

    pub async fn drop_database(self) {
        self.pool.close().await;
        let name = self.name;
        sqlx::query(AssertSqlSafe(format!(
            "DROP DATABASE \"{name}\" WITH (FORCE)"
        )))
        .execute(&self.admin_pool)
        .await
        .unwrap_or_else(|error| panic!("DROP DATABASE gagal: {error}"));
    }
}

const ROLES_SQL: &str = include_str!("../../../../infra/roles.sql");
const GRANTS_SQL: &str = include_str!("../../../../infra/grants.sql");

fn render_psql(script: &str, role: &str, password: &str, database: &str) -> String {
    script
        .lines()
        .filter(|line| !line.starts_with('\\'))
        .collect::<Vec<_>>()
        .join("\n")
        .replace(":\"runtime_role\"", &format!("\"{role}\""))
        .replace(":'runtime_password'", &format!("'{password}'"))
        .replace(":\"DBNAME\"", &format!("\"{database}\""))
}

fn roles_script(role: &str, password: &str, database: &str) -> String {
    render_psql(&[ROLES_SQL, GRANTS_SQL].concat(), role, password, database)
}

pub fn grants_script(role: &str, database: &str) -> String {
    render_psql(GRANTS_SQL, role, "", database)
}

pub async fn connect_as_runtime_role(database: &TestDatabase, role: &str) -> PgPool {
    let password = Uuid::new_v4().simple().to_string();
    sqlx::raw_sql(AssertSqlSafe(roles_script(role, &password, &database.name)))
        .execute(&database.pool)
        .await
        .unwrap_or_else(|error| panic!("roles.sql gagal: {error}"));
    let database_url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|error| panic!("DATABASE_URL hilang: {error}"));
    let options = PgConnectOptions::from_str(&database_url)
        .unwrap_or_else(|error| panic!("DATABASE_URL tidak valid: {error}"))
        .database(&database.name)
        .username(role)
        .password(&password);
    PgPool::connect_with(options)
        .await
        .unwrap_or_else(|error| panic!("koneksi runtime gagal: {error}"))
}
