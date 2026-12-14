use std::fmt::Display;
use std::str::FromStr;

use adapter_postgres::PostgresLedgerStore;
use ledger_app::KnowledgeIndexStore;
use sqlx::postgres::{PgConnectOptions, PgPool};
use sqlx::AssertSqlSafe;
use uuid::Uuid;

mod common;

use common::{connect_as_runtime_role, TestDatabase};

const ML_ROLES_SQL: &str = include_str!("../../../infra/ml-roles.sql");
const ML_GRANTS_SQL: &str = include_str!("../../../infra/ml-grants.sql");

fn must<T, E: Display>(result: Result<T, E>) -> T {
    result.unwrap_or_else(|error| panic!("{error}"))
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
    must(
        sqlx::raw_sql(AssertSqlSafe(script))
            .execute(&database.pool)
            .await,
    );
    let database_url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|error| panic!("DATABASE_URL hilang: {error}"));
    let options = must(PgConnectOptions::from_str(&database_url))
        .database(&database.name)
        .username(role)
        .password(&password);
    must(PgPool::connect_with(options).await)
}

async fn check_permission_denied(
    pool: &PgPool,
    statement: &str,
    label: &'static str,
    failures: &mut Vec<&'static str>,
) {
    match sqlx::query(AssertSqlSafe(statement.to_string()))
        .execute(pool)
        .await
    {
        Ok(_) => failures.push(label),
        Err(error) => {
            let code = error
                .as_database_error()
                .and_then(|database_error| database_error.code())
                .map(|code| code.to_string());
            if code.as_deref() != Some("42501") {
                failures.push(label);
            }
        }
    }
}

#[tokio::test]
async fn rag_query_and_runtime_grants_enforce_least_privilege() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let ml_role = format!("ledger_ml_qsec_{}", Uuid::new_v4().simple());
    let runtime_role = format!("ledger_runtime_qsec_{}", Uuid::new_v4().simple());
    let ml_pool = connect_as_ml_role(&database, &ml_role).await;
    let runtime_pool = connect_as_runtime_role(&database, &runtime_role).await;
    let runtime_store = PostgresLedgerStore::from_pool(runtime_pool.clone());

    let mut failures = Vec::new();

    if sqlx::query("SELECT version FROM rag_index_state WHERE singleton")
        .fetch_one(&ml_pool)
        .await
        .is_err()
    {
        failures.push("ledger_ml SELECT rag_index_state failed");
    }
    if sqlx::query("UPDATE rag_index_state SET version = version + 1 WHERE singleton")
        .execute(&ml_pool)
        .await
        .is_err()
    {
        failures.push("ledger_ml UPDATE rag_index_state failed");
    }

    let cache_key = vec![0x22u8; 32];
    if sqlx::query(
        "INSERT INTO rag_query_cache (cache_key, index_version, result) VALUES ($1, 1, '{}'::jsonb)",
    )
    .bind(&cache_key)
    .execute(&ml_pool)
    .await
    .is_err()
    {
        failures.push("ledger_ml INSERT rag_query_cache failed");
    }
    if sqlx::query("UPDATE rag_query_cache SET hit_count = hit_count + 1 WHERE cache_key = $1")
        .bind(&cache_key)
        .execute(&ml_pool)
        .await
        .is_err()
    {
        failures.push("ledger_ml UPDATE rag_query_cache failed");
    }
    if sqlx::query("DELETE FROM rag_query_cache WHERE cache_key = $1")
        .bind(&cache_key)
        .execute(&ml_pool)
        .await
        .is_err()
    {
        failures.push("ledger_ml DELETE rag_query_cache failed");
    }

    let trace_id = Uuid::new_v4();
    if sqlx::query(
        "INSERT INTO rag_traces (trace_id, cache_key, index_version, status, cached, attempts, rewrite_mode, chunk_count, top_score, total_ms, stages) \
         VALUES ($1, $2, 1, 'ok', false, 1, 'none', 1, 0.8, 15, '[]'::jsonb)",
    )
    .bind(trace_id)
    .bind(&cache_key)
    .execute(&ml_pool)
    .await
    .is_err()
    {
        failures.push("ledger_ml INSERT rag_traces failed");
    }

    let ml_forbidden = [
        (
            "ledger_ml UPDATE rag_traces must be denied",
            "UPDATE rag_traces SET status = 'error'",
        ),
        (
            "ledger_ml DELETE rag_index_state must be denied",
            "DELETE FROM rag_index_state",
        ),
        (
            "ledger_ml TRUNCATE rag_traces must be denied",
            "TRUNCATE TABLE rag_traces",
        ),
        (
            "ledger_ml SELECT events must be denied",
            "SELECT count(*) FROM events",
        ),
        (
            "ledger_ml SELECT prices_1h must be denied",
            "SELECT count(*) FROM prices_1h",
        ),
        (
            "ledger_ml SELECT settings must be denied",
            "SELECT count(*) FROM settings",
        ),
        (
            "ledger_ml SELECT asset_categories must be denied",
            "SELECT count(*) FROM asset_categories",
        ),
        (
            "ledger_ml SELECT proposals must be denied",
            "SELECT count(*) FROM proposals",
        ),
        (
            "ledger_ml SELECT llm_cache must be denied",
            "SELECT count(*) FROM llm_cache",
        ),
        (
            "ledger_ml SELECT llm_calls must be denied",
            "SELECT count(*) FROM llm_calls",
        ),
        (
            "ledger_ml SELECT exchange_fills must be denied",
            "SELECT count(*) FROM exchange_fills",
        ),
        (
            "ledger_ml SELECT exchange_sync_cursors must be denied",
            "SELECT count(*) FROM exchange_sync_cursors",
        ),
        (
            "ledger_ml SELECT exchange_balance_snapshots must be denied",
            "SELECT count(*) FROM exchange_balance_snapshots",
        ),
        (
            "ledger_ml SELECT reconciliation_resolutions must be denied",
            "SELECT count(*) FROM reconciliation_resolutions",
        ),
        (
            "ledger_ml SELECT _sqlx_migrations must be denied",
            "SELECT count(*) FROM _sqlx_migrations",
        ),
    ];
    for (label, statement) in ml_forbidden {
        check_permission_denied(&ml_pool, statement, label, &mut failures).await;
    }

    if sqlx::query("DELETE FROM rag_traces WHERE trace_id = $1")
        .bind(trace_id)
        .execute(&ml_pool)
        .await
        .is_err()
    {
        failures.push("ledger_ml DELETE rag_traces failed");
    }

    match runtime_store.knowledge_index_version().await {
        Ok(1) => {}
        Ok(_) => failures.push("runtime knowledge_index_version returned unexpected value"),
        Err(_) => failures.push("runtime SELECT rag_index_state failed"),
    }

    let runtime_forbidden = [
        (
            "runtime UPDATE rag_index_state must be denied",
            "UPDATE rag_index_state SET version = 99 WHERE singleton",
        ),
        (
            "runtime DELETE rag_index_state must be denied",
            "DELETE FROM rag_index_state",
        ),
        (
            "runtime SELECT rag_documents must be denied",
            "SELECT count(*) FROM rag_documents",
        ),
        (
            "runtime SELECT rag_chunks must be denied",
            "SELECT count(*) FROM rag_chunks",
        ),
        (
            "runtime SELECT rag_query_cache must be denied",
            "SELECT count(*) FROM rag_query_cache",
        ),
        (
            "runtime DELETE rag_query_cache must be denied",
            "DELETE FROM rag_query_cache",
        ),
        (
            "runtime SELECT rag_traces must be denied",
            "SELECT count(*) FROM rag_traces",
        ),
        (
            "runtime DELETE rag_traces must be denied",
            "DELETE FROM rag_traces",
        ),
    ];
    for (label, statement) in runtime_forbidden {
        check_permission_denied(&runtime_pool, statement, label, &mut failures).await;
    }

    ml_pool.close().await;
    runtime_pool.close().await;
    let admin_pool = database.admin_pool.clone();
    database.drop_database().await;
    for role in [ml_role, runtime_role] {
        let drop_role = format!("DROP ROLE IF EXISTS \"{role}\"");
        let _ = sqlx::query(AssertSqlSafe(drop_role))
            .execute(&admin_pool)
            .await;
    }

    assert!(
        failures.is_empty(),
        "RAG query and runtime least-privilege grant failures: {failures:?}"
    );
}
