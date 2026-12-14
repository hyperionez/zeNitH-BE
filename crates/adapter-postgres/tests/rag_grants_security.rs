use std::str::FromStr;

use sqlx::postgres::{PgConnectOptions, PgPool};
use sqlx::{AssertSqlSafe, Row};
use uuid::Uuid;

mod common;

use common::{connect_as_runtime_role, TestDatabase};

const ML_ROLES_SQL: &str = include_str!("../../../infra/ml-roles.sql");
const ML_GRANTS_SQL: &str = include_str!("../../../infra/ml-grants.sql");
const CI_WORKFLOW_YML: &str = include_str!("../../../.github/workflows/ci.yml");
const COMPOSE_YAML: &str = include_str!("../../../infra/compose.yaml");
const ENV_EXAMPLE: &str = include_str!("../../../infra/.env.example");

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

async fn assert_permission_denied(pool: &PgPool, statement: &str) {
    let error = sqlx::query(AssertSqlSafe(statement.to_string()))
        .execute(pool)
        .await
        .err()
        .unwrap_or_else(|| panic!("expected permission denied for: {statement}"));
    let code = error
        .as_database_error()
        .and_then(|database_error| database_error.code())
        .map(|code| code.to_string());
    assert_eq!(code.as_deref(), Some("42501"), "{statement}: {error}");
}

async fn assert_constraint_rejected(pool: &PgPool, statement: &str) {
    let error = sqlx::query(AssertSqlSafe(statement.to_string()))
        .execute(pool)
        .await
        .err()
        .unwrap_or_else(|| panic!("expected constraint error for: {statement}"));
    let code = error
        .as_database_error()
        .and_then(|database_error| database_error.code())
        .map(|code| code.to_string());
    assert!(
        matches!(
            code.as_deref(),
            Some("23502" | "23505" | "23514" | "22000" | "22023")
        ),
        "unexpected error code {code:?} for {statement}: {error}"
    );
}

fn zero_vector_literal(dimension: usize) -> String {
    let parts = vec!["0"; dimension];
    format!("[{}]", parts.join(","))
}

async fn exercise_ml_role_isolation(ml_pool: PgPool) {
    let version: i64 = sqlx::query_scalar("SELECT version FROM rag_index_state WHERE singleton")
        .fetch_one(&ml_pool)
        .await
        .unwrap_or_else(|error| panic!("ml role should read rag_index_state: {error}"));
    assert_eq!(version, 0);

    let bumped: i64 = sqlx::query_scalar(
        "UPDATE rag_index_state SET version = version + 1 WHERE singleton RETURNING version",
    )
    .fetch_one(&ml_pool)
    .await
    .unwrap_or_else(|error| panic!("ml role should update rag_index_state: {error}"));
    assert_eq!(bumped, 1);

    let doc_id = Uuid::new_v4();
    let hash = vec![7u8; 32];
    sqlx::query(
        "INSERT INTO rag_documents \
         (doc_id, source_path, title, doc_type, asset, written_at, content_hash, pipeline_signature, chunk_count, index_version) \
         VALUES ($1, 'btc/thesis.md', 'BTC Thesis', 'thesis', 'BTC', now(), $2, $2, 1, 1)",
    )
    .bind(doc_id)
    .bind(&hash)
    .execute(&ml_pool)
    .await
    .unwrap_or_else(|error| panic!("ml role should insert rag_documents: {error}"));

    let vector = zero_vector_literal(1024);
    sqlx::query(
        "INSERT INTO rag_chunks (chunk_id, doc_id, ord, section, content, context_prefix, embedding) \
         VALUES ($1, $2, 0, 'Thesis', 'Synthetic body text.', 'Synthetic prefix.', $3::vector)",
    )
    .bind(Uuid::new_v4())
    .bind(doc_id)
    .bind(&vector)
    .execute(&ml_pool)
    .await
    .unwrap_or_else(|error| panic!("ml role should insert rag_chunks: {error}"));

    sqlx::query("DELETE FROM rag_documents WHERE doc_id = $1")
        .bind(doc_id)
        .execute(&ml_pool)
        .await
        .unwrap_or_else(|error| panic!("ml role should delete rag_documents: {error}"));

    let remaining_chunks: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM rag_chunks WHERE doc_id = $1")
            .bind(doc_id)
            .fetch_one(&ml_pool)
            .await
            .unwrap_or_else(|error| panic!("ml role should read rag_chunks: {error}"));
    assert_eq!(remaining_chunks, 0);

    let forbidden_ledger_reads = [
        "SELECT 1 FROM events LIMIT 1",
        "SELECT 1 FROM prices_1h LIMIT 1",
        "SELECT 1 FROM settings LIMIT 1",
        "SELECT 1 FROM asset_categories LIMIT 1",
        "SELECT 1 FROM proposals LIMIT 1",
        "SELECT 1 FROM llm_cache LIMIT 1",
        "SELECT 1 FROM llm_calls LIMIT 1",
        "SELECT 1 FROM exchange_fills LIMIT 1",
        "SELECT 1 FROM exchange_sync_cursors LIMIT 1",
        "SELECT 1 FROM exchange_balance_snapshots LIMIT 1",
        "SELECT 1 FROM reconciliation_resolutions LIMIT 1",
        "SELECT 1 FROM _sqlx_migrations LIMIT 1",
    ];
    for statement in forbidden_ledger_reads {
        assert_permission_denied(&ml_pool, statement).await;
    }

    let forbidden_mutations_and_ddl = [
        "INSERT INTO settings (singleton) VALUES (false)",
        "UPDATE settings SET benchmark_asset = 'ETH'",
        "DELETE FROM settings",
        "DELETE FROM events",
        "TRUNCATE events",
        "INSERT INTO llm_cache (key, intent, params, data_version, model, answer) VALUES (decode(repeat('00', 32), 'hex'), 'x', '{}'::jsonb, decode(repeat('00', 32), 'hex'), 'm', '{}'::jsonb)",
        "DELETE FROM llm_cache",
        "INSERT INTO rag_index_state (singleton, version) VALUES (false, 1)",
        "DELETE FROM rag_index_state",
        "TRUNCATE rag_index_state",
        "TRUNCATE rag_documents CASCADE",
        "TRUNCATE rag_chunks",
        "CREATE TABLE public.ml_escape (id int)",
        "DROP TABLE rag_chunks",
        "DROP TABLE rag_documents",
        "DROP TABLE events",
        "ALTER TABLE rag_documents ADD COLUMN evil text",
        "CREATE FUNCTION public.ml_evil() RETURNS void LANGUAGE sql AS ''",
    ];
    for statement in forbidden_mutations_and_ddl {
        assert_permission_denied(&ml_pool, statement).await;
    }

    ml_pool.close().await;
}

#[tokio::test]
async fn ml_role_has_least_privilege_attributes_and_strict_table_isolation() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let role = format!("ledger_ml_sec_{}", Uuid::new_v4().simple());
    let ml_pool = connect_as_ml_role(&database, &role).await;

    let row = sqlx::query(
        "SELECT rolsuper, rolcreatedb, rolcreaterole, rolinherit, rolcanlogin, rolbypassrls \
         FROM pg_roles WHERE rolname = $1",
    )
    .bind(&role)
    .fetch_one(&database.pool)
    .await
    .unwrap_or_else(|error| panic!("pg_roles query failed: {error}"));
    assert!(!row.get::<bool, _>("rolsuper"));
    assert!(!row.get::<bool, _>("rolcreatedb"));
    assert!(!row.get::<bool, _>("rolcreaterole"));
    assert!(!row.get::<bool, _>("rolinherit"));
    assert!(row.get::<bool, _>("rolcanlogin"));
    assert!(!row.get::<bool, _>("rolbypassrls"));

    let outcome = tokio::spawn(exercise_ml_role_isolation(ml_pool)).await;

    let admin_pool = database.admin_pool.clone();
    database.drop_database().await;
    sqlx::query(AssertSqlSafe(format!("DROP ROLE \"{role}\"")))
        .execute(&admin_pool)
        .await
        .unwrap_or_else(|error| panic!("DROP ROLE failed: {error}"));
    if let Err(error) = outcome {
        std::panic::resume_unwind(error.into_panic());
    }
}

async fn exercise_runtime_role_rag_boundaries(runtime_pool: PgPool) {
    let version: i64 = sqlx::query_scalar("SELECT version FROM rag_index_state WHERE singleton")
        .fetch_one(&runtime_pool)
        .await
        .unwrap_or_else(|error| panic!("runtime role should read rag_index_state: {error}"));
    assert_eq!(version, 0);

    let forbidden_for_runtime = [
        "UPDATE rag_index_state SET version = 99 WHERE singleton",
        "INSERT INTO rag_index_state (singleton, version) VALUES (false, 1)",
        "DELETE FROM rag_index_state",
        "SELECT 1 FROM rag_documents LIMIT 1",
        "DELETE FROM rag_documents",
        "SELECT 1 FROM rag_chunks LIMIT 1",
        "DELETE FROM rag_chunks",
        "SELECT 1 FROM rag_query_cache LIMIT 1",
        "SELECT 1 FROM rag_traces LIMIT 1",
    ];
    for statement in forbidden_for_runtime {
        assert_permission_denied(&runtime_pool, statement).await;
    }

    runtime_pool.close().await;
}

#[tokio::test]
async fn runtime_role_cannot_mutate_rag_state_or_access_rag_content_tables() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let role = format!("ledger_rt_rag_sec_{}", Uuid::new_v4().simple());
    let runtime_pool = connect_as_runtime_role(&database, &role).await;

    let outcome = tokio::spawn(exercise_runtime_role_rag_boundaries(runtime_pool)).await;

    let admin_pool = database.admin_pool.clone();
    database.drop_database().await;
    sqlx::query(AssertSqlSafe(format!("DROP ROLE \"{role}\"")))
        .execute(&admin_pool)
        .await
        .unwrap_or_else(|error| panic!("DROP ROLE failed: {error}"));
    if let Err(error) = outcome {
        std::panic::resume_unwind(error.into_panic());
    }
}

#[tokio::test]
async fn migration_0012_constraints_reject_invalid_rag_rows() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let pool = &database.pool;
    let doc_id = Uuid::new_v4();
    let vector = zero_vector_literal(1024);

    assert_constraint_rejected(
        pool,
        "INSERT INTO rag_index_state (singleton, version) VALUES (false, 1)",
    )
    .await;
    assert_constraint_rejected(
        pool,
        "UPDATE rag_index_state SET version = -1 WHERE singleton",
    )
    .await;
    assert_constraint_rejected(
        pool,
        &format!(
            "INSERT INTO rag_documents \
             (doc_id, source_path, title, doc_type, asset, written_at, content_hash, pipeline_signature, chunk_count, index_version) \
             VALUES ('{doc_id}', 'a.md', 'Title', 'invalid_type', NULL, now(), decode(repeat('00', 32), 'hex'), decode(repeat('00', 32), 'hex'), 1, 1)"
        ),
    )
    .await;
    assert_constraint_rejected(
        pool,
        &format!(
            "INSERT INTO rag_documents \
             (doc_id, source_path, title, doc_type, asset, written_at, content_hash, pipeline_signature, chunk_count, index_version) \
             VALUES ('{doc_id}', 'a.md', 'Title', 'thesis', NULL, now(), decode('00', 'hex'), decode(repeat('00', 32), 'hex'), 1, 1)"
        ),
    )
    .await;
    assert_constraint_rejected(
        pool,
        &format!(
            "INSERT INTO rag_documents \
             (doc_id, source_path, title, doc_type, asset, written_at, content_hash, pipeline_signature, chunk_count, index_version) \
             VALUES ('{doc_id}', '   ', 'Title', 'thesis', NULL, now(), decode(repeat('00', 32), 'hex'), decode(repeat('00', 32), 'hex'), 1, 1)"
        ),
    )
    .await;
    assert_constraint_rejected(
        pool,
        &format!(
            "INSERT INTO rag_documents \
             (doc_id, source_path, title, doc_type, asset, written_at, content_hash, pipeline_signature, chunk_count, index_version) \
             VALUES ('{doc_id}', 'a.md', 'Title', 'thesis', NULL, now(), decode(repeat('00', 32), 'hex'), decode(repeat('00', 32), 'hex'), 1, 0)"
        ),
    )
    .await;

    sqlx::query(
        "INSERT INTO rag_documents \
         (doc_id, source_path, title, doc_type, asset, written_at, content_hash, pipeline_signature, chunk_count, index_version) \
         VALUES ($1, 'valid.md', 'Valid', 'thesis', NULL, now(), $2, $2, 1, 1)",
    )
    .bind(doc_id)
    .bind(vec![1u8; 32])
    .execute(pool)
    .await
    .unwrap_or_else(|error| panic!("valid rag_documents insert failed: {error}"));

    assert_constraint_rejected(
        pool,
        &format!(
            "INSERT INTO rag_chunks (chunk_id, doc_id, ord, section, content, context_prefix, embedding) \
             VALUES ('{}', '{doc_id}', 0, '', 'Body', NULL, NULL)",
            Uuid::new_v4()
        ),
    )
    .await;
    assert_constraint_rejected(
        pool,
        &format!(
            "INSERT INTO rag_chunks (chunk_id, doc_id, ord, section, content, context_prefix, embedding) \
             VALUES ('{}', '{doc_id}', 0, '', 'Body', NULL, '[1,2,3]'::vector)",
            Uuid::new_v4()
        ),
    )
    .await;
    assert_constraint_rejected(
        pool,
        &format!(
            "INSERT INTO rag_chunks (chunk_id, doc_id, ord, section, content, context_prefix, embedding) \
             VALUES ('{}', '{doc_id}', 0, '', '   ', NULL, '{vector}'::vector)",
            Uuid::new_v4()
        ),
    )
    .await;
    assert_constraint_rejected(
        pool,
        &format!(
            "INSERT INTO rag_chunks (chunk_id, doc_id, ord, section, content, context_prefix, embedding) \
             VALUES ('{}', '{doc_id}', 0, '', 'Body', repeat('x', 1001), '{vector}'::vector)",
            Uuid::new_v4()
        ),
    )
    .await;

    database.drop_database().await;
}

#[test]
fn ci_workflow_has_no_expression_interpolation_in_run_scripts_and_pins_actions() {
    let mut in_run_block = false;
    let mut run_indent = 0usize;
    for (index, line) in CI_WORKFLOW_YML.lines().enumerate() {
        let trimmed = line.trim();
        let indent = line.len() - line.trim_start().len();
        if in_run_block && !trimmed.is_empty() && indent <= run_indent {
            in_run_block = false;
        }
        if trimmed.starts_with("run:") || trimmed.starts_with("- run:") {
            assert!(
                !trimmed.contains("${{"),
                "line {} interpolates expression in run step: {trimmed}",
                index + 1
            );
            if trimmed.ends_with('|') || trimmed.ends_with('>') {
                in_run_block = true;
                run_indent = indent;
            }
            continue;
        }
        if in_run_block {
            assert!(
                !trimmed.contains("${{"),
                "line {} interpolates expression inside multiline run script: {trimmed}",
                index + 1
            );
        }
        if let Some(rest) = trimmed
            .strip_prefix("uses:")
            .or_else(|| trimmed.strip_prefix("- uses:"))
        {
            let reference = rest.trim();
            let sha = reference
                .split_once('@')
                .map(|(_, revision)| revision)
                .unwrap_or("");
            assert!(
                sha.len() == 40 && sha.chars().all(|character| character.is_ascii_hexdigit()),
                "line {} action is not pinned to a 40-char commit SHA: {reference}",
                index + 1
            );
        }
    }
}

#[test]
fn compose_and_env_example_enforce_safe_ml_worker_defaults() {
    assert!(COMPOSE_YAML.contains("127.0.0.1:${ML_WORKER_PORT:-8765}:8765"));
    assert!(COMPOSE_YAML.contains(":/knowledge:ro"));
    assert!(COMPOSE_YAML.contains("RAG_LLM_BILLING_TIER: ${RAG_LLM_BILLING_TIER:-free}"));
    assert!(COMPOSE_YAML.contains("RAG_DATABASE_CLASS: ${RAG_DATABASE_CLASS:-real}"));
    assert!(
        COMPOSE_YAML.contains("RAG_ALLOW_FREE_TIER_ON_REAL: ${RAG_ALLOW_FREE_TIER_ON_REAL:-false}")
    );
    assert!(ENV_EXAMPLE.contains("RAG_LLM_BILLING_TIER=free"));
    assert!(ENV_EXAMPLE.contains("RAG_DATABASE_CLASS=real"));
    assert!(
        ENV_EXAMPLE.contains("RAG_ALLOW_FREE_TIER_ON_REAL=false\n")
            || ENV_EXAMPLE.contains("RAG_ALLOW_FREE_TIER_ON_REAL=false\r\n")
            || ENV_EXAMPLE.ends_with("RAG_ALLOW_FREE_TIER_ON_REAL=false")
    );
    assert!(
        ENV_EXAMPLE.contains("ML_POSTGRES_PASSWORD=\n")
            || ENV_EXAMPLE.contains("ML_POSTGRES_PASSWORD=\r\n")
    );
    assert!(
        ENV_EXAMPLE.contains("ML_GEMINI_API_KEY=\n")
            || ENV_EXAMPLE.contains("ML_GEMINI_API_KEY=\r\n")
    );
}
