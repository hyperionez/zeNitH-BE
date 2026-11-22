mod common;

use std::process::{Command, Output};
use std::str::FromStr;

use adapter_postgres::PostgresLedgerStore;
use common::sample_events;
use ledger_app::{verify_history, LedgerStore, OsSaltSource, SystemClock};
use ledger_core::EventType;
use ledger_import::{import_events, parse_events, ImportError, ImportRecord};
use rust_decimal::Decimal;
use sqlx::postgres::{PgConnectOptions, PgPool};
use sqlx::AssertSqlSafe;
use uuid::Uuid;

struct TestDatabase {
    admin_pool: PgPool,
    pool: PgPool,
    name: String,
    url: String,
}

impl TestDatabase {
    async fn create() -> Option<Self> {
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
        let admin_pool = PgPool::connect(&database_url)
            .await
            .unwrap_or_else(|error| panic!("koneksi admin gagal: {error}"));
        let name = format!("ledger_import_test_{}", Uuid::new_v4().simple());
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
        let url = replace_database_name(&database_url, &name);
        Some(Self {
            admin_pool,
            pool,
            name,
            url,
        })
    }

    async fn migrated_store(&self) -> PostgresLedgerStore {
        let store = PostgresLedgerStore::from_pool(self.pool.clone());
        store
            .migrate()
            .await
            .unwrap_or_else(|error| panic!("migrasi gagal: {error}"));
        store
    }

    async fn drop_database(self) {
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

fn replace_database_name(database_url: &str, name: &str) -> String {
    let (without_query, query) = database_url
        .split_once('?')
        .map_or((database_url, None), |(base, query)| (base, Some(query)));
    let (server, _) = without_query
        .rsplit_once('/')
        .unwrap_or_else(|| panic!("DATABASE_URL tanpa nama database"));
    match query {
        Some(query) => format!("{server}/{name}?{query}"),
        None => format!("{server}/{name}"),
    }
}

fn sample_records() -> Vec<ImportRecord> {
    parse_events(&sample_events().to_string())
        .unwrap_or_else(|error| panic!("fixture tidak valid: {error}"))
}

fn run_importer(database_url: &str, events_path: &std::path::Path) -> Output {
    Command::new(env!("CARGO_BIN_EXE_ledger-import"))
        .arg(events_path)
        .env("DATABASE_URL", database_url)
        .output()
        .unwrap_or_else(|error| panic!("ledger-import gagal dijalankan: {error}"))
}

#[tokio::test]
async fn import_into_empty_ledger_stores_events_in_order() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let store = database.migrated_store().await;
    let records = sample_records();

    let summary = import_events(&store, &SystemClock, &OsSaltSource, &records)
        .await
        .unwrap();

    assert_eq!(summary.values().sum::<usize>(), 12);
    assert_eq!(summary.get("Deposit"), Some(&2));
    assert_eq!(summary.get("Reversal"), Some(&1));

    let stored = store.load_all().await.unwrap();
    assert_eq!(stored.len(), records.len());
    for (index, (stored_event, record)) in stored.iter().zip(&records).enumerate() {
        assert_eq!(stored_event.event.seq, index as u64 + 1);
        assert_eq!(stored_event.event.event_type, record.event_type);
        assert_eq!(stored_event.event.amount_usd, record.amount_usd);
        assert_eq!(stored_event.event.quantity, record.quantity);
        assert_eq!(stored_event.event.occurred_at, Some(record.occurred_at));
        assert_eq!(stored_event.event.source.as_deref(), Some("legacy"));
    }
    assert_eq!(
        stored[1].event.quantity,
        Some(Decimal::from_str("0.01").unwrap())
    );
    assert_eq!(stored[11].event.event_type, EventType::Reversal);
    assert_eq!(stored[11].event.reverses_seq, Some(stored[10].event.seq));
    assert!(matches!(
        verify_history(&store).await.unwrap(),
        Some((12, _))
    ));

    database.drop_database().await;
}

#[tokio::test]
async fn second_import_into_non_empty_ledger_is_refused() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let store = database.migrated_store().await;
    let records = sample_records();
    import_events(&store, &SystemClock, &OsSaltSource, &records)
        .await
        .unwrap();

    let result = import_events(&store, &SystemClock, &OsSaltSource, &records).await;

    assert!(
        matches!(
            result,
            Err(ImportError::LedgerNotEmpty { existing_count: 12 })
        ),
        "{result:?}"
    );
    assert_eq!(store.load_all().await.unwrap().len(), 12);

    database.drop_database().await;
}

#[tokio::test]
async fn binary_imports_once_and_refuses_the_second_run() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let events_path =
        std::env::temp_dir().join(format!("ledger_import_{}.json", Uuid::new_v4().simple()));
    std::fs::write(&events_path, sample_events().to_string()).unwrap();

    let first = run_importer(&database.url, &events_path);
    let first_stdout = String::from_utf8_lossy(&first.stdout).to_string();
    assert!(
        first.status.success(),
        "{first_stdout}{}",
        String::from_utf8_lossy(&first.stderr)
    );
    assert!(first_stdout.contains("12"), "{first_stdout}");
    for private_text in ["600", "0.01", "60000", "bunga staking", "salah input"] {
        assert!(!first_stdout.contains(private_text), "{first_stdout}");
    }

    let second = run_importer(&database.url, &events_path);
    assert!(!second.status.success());
    let store = PostgresLedgerStore::from_pool(database.pool.clone());
    assert_eq!(store.load_all().await.unwrap().len(), 12);

    std::fs::remove_file(&events_path).unwrap();
    database.drop_database().await;
}
