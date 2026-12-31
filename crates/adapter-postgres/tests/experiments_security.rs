use std::fmt::Display;
use std::str::FromStr;
use std::sync::atomic::{AtomicU8, Ordering};

use adapter_postgres::PostgresLedgerStore;
use chrono::{DateTime, TimeZone, Utc};
use ledger_app::{
    record_experiment, verify_experiment_links, AppError, Clock, ExperimentDraft, ExperimentStore,
    SaltSource,
};
use ledger_hash::{ExperimentKind, Hash};
use sqlx::postgres::{PgConnectOptions, PgPool};
use sqlx::{AssertSqlSafe, Row};
use uuid::Uuid;

mod common;

use common::{connect_as_runtime_role, TestDatabase};

const MIGRATION_0022_SQL: &str = include_str!("../migrations/0022_experiment_records.sql");
const GRANTS_SQL: &str = include_str!("../../../infra/grants.sql");
const ML_ROLES_SQL: &str = include_str!("../../../infra/ml-roles.sql");
const ML_GRANTS_SQL: &str = include_str!("../../../infra/ml-grants.sql");
const METRICS_ROLES_SQL: &str = include_str!("../../../infra/metrics-roles.sql");
const METRICS_GRANTS_SQL: &str = include_str!("../../../infra/metrics-grants.sql");

fn must<T, E: Display>(result: Result<T, E>) -> T {
    result.unwrap_or_else(|error| panic!("{error}"))
}

struct FixedClock(DateTime<Utc>);

impl Clock for FixedClock {
    fn now(&self) -> DateTime<Utc> {
        self.0
    }
}

#[derive(Default)]
struct CounterSalt(AtomicU8);

impl SaltSource for CounterSalt {
    fn next_salt(&self) -> Result<Hash, AppError> {
        Ok([self.0.fetch_add(1, Ordering::SeqCst).wrapping_add(1); 32])
    }
}

fn render_role_script(
    script: &str,
    role_placeholder: &str,
    password_placeholder: &str,
    role: &str,
    password: &str,
    database: &str,
) -> String {
    script
        .lines()
        .filter(|line| !line.starts_with('\\'))
        .collect::<Vec<_>>()
        .join("\n")
        .replace(role_placeholder, &format!("\"{role}\""))
        .replace(password_placeholder, &format!("'{password}'"))
        .replace(":\"DBNAME\"", &format!("\"{database}\""))
}

async fn connect_as_custom_role(
    database: &TestDatabase,
    roles_sql: &str,
    grants_sql: &str,
    role_placeholder: &str,
    password_placeholder: &str,
    role: &str,
) -> PgPool {
    let password = Uuid::new_v4().simple().to_string();
    let script = render_role_script(
        &[roles_sql, "\n", grants_sql].concat(),
        role_placeholder,
        password_placeholder,
        role,
        &password,
        &database.name,
    );
    must(
        sqlx::raw_sql(AssertSqlSafe(script))
            .execute(&database.pool)
            .await,
    );
    let database_url = must(std::env::var("DATABASE_URL"));
    let options = must(PgConnectOptions::from_str(&database_url))
        .database(&database.name)
        .username(role)
        .password(&password);
    must(PgPool::connect_with(options).await)
}

async fn assert_sqlstate(pool: &PgPool, statement: &str, expected_codes: &[&str]) {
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
            .is_some_and(|actual| expected_codes.contains(&actual)),
        "expected SQLSTATE in {expected_codes:?}, got {code:?} for {statement}: {error}"
    );
}

#[test]
fn migration_0022_and_grant_sql_statically_enforce_append_only_and_least_privilege() {
    assert!(MIGRATION_0022_SQL.contains("experiment_records_next_seq"));
    assert!(MIGRATION_0022_SQL.contains("experiment_records_no_update_delete"));
    assert!(MIGRATION_0022_SQL.contains("experiment_records_no_truncate"));

    let runtime_lines: Vec<&str> = GRANTS_SQL
        .lines()
        .filter(|line| line.contains("experiment_records"))
        .collect();
    assert_eq!(runtime_lines.len(), 1);
    assert!(runtime_lines[0].contains("GRANT SELECT, INSERT ON TABLE experiment_records"));
    assert!(!runtime_lines[0].contains("UPDATE"));
    assert!(!runtime_lines[0].contains("DELETE"));
    assert!(!runtime_lines[0].contains("TRUNCATE"));

    assert!(!ML_GRANTS_SQL.contains("experiment_records"));
    assert!(!METRICS_GRANTS_SQL.contains("experiment_records"));
}

async fn run_check_constraint_suite(pool: PgPool) {
    let valid_hash = "decode(repeat('11', 32), 'hex')";
    let short_hash = "decode(repeat('11', 31), 'hex')";
    let long_hash = "decode(repeat('11', 33), 'hex')";
    let empty_hash = "decode('', 'hex')";

    let bad_id_too_long = "a".repeat(65);
    let bad_commit_too_long = "a".repeat(65);
    let bad_note_ascii = "n".repeat(2001);
    let bad_note_unicode = "🧪".repeat(2001);

    let invalid_rows = vec![
        format!(
            "INSERT INTO experiment_records (seq, record_id, created_at, experiment_id, kind, protocol_hash, testset_hash, git_commit, note, hash_version, salt, leaf_hash, chain_hash) \
             VALUES (0, '{}', '2026-06-01T00:00:00Z', 'exp-01', 'preregistration', {valid_hash}, NULL, 'abc123', 'note', 1, {valid_hash}, {valid_hash}, {valid_hash})",
            Uuid::new_v4()
        ),
        format!(
            "INSERT INTO experiment_records (seq, record_id, created_at, experiment_id, kind, protocol_hash, testset_hash, git_commit, note, hash_version, salt, leaf_hash, chain_hash) \
             VALUES (-1, '{}', '2026-06-01T00:00:00Z', 'exp-01', 'preregistration', {valid_hash}, NULL, 'abc123', 'note', 1, {valid_hash}, {valid_hash}, {valid_hash})",
            Uuid::new_v4()
        ),
        format!(
            "INSERT INTO experiment_records (seq, record_id, created_at, experiment_id, kind, protocol_hash, testset_hash, git_commit, note, hash_version, salt, leaf_hash, chain_hash) \
             VALUES (2, '{}', '2026-06-01T00:00:00Z', 'exp-01', 'preregistration', {valid_hash}, NULL, 'abc123', 'note', 1, {valid_hash}, {valid_hash}, {valid_hash})",
            Uuid::new_v4()
        ),
        format!(
            "INSERT INTO experiment_records (seq, record_id, created_at, experiment_id, kind, protocol_hash, testset_hash, git_commit, note, hash_version, salt, leaf_hash, chain_hash) \
             VALUES (1, '{}', '2026-06-01T00:00:00Z', 'a', 'preregistration', {valid_hash}, NULL, 'abc123', 'note', 1, {valid_hash}, {valid_hash}, {valid_hash})",
            Uuid::new_v4()
        ),
        format!(
            "INSERT INTO experiment_records (seq, record_id, created_at, experiment_id, kind, protocol_hash, testset_hash, git_commit, note, hash_version, salt, leaf_hash, chain_hash) \
             VALUES (1, '{}', '2026-06-01T00:00:00Z', 'UPPER-ID', 'preregistration', {valid_hash}, NULL, 'abc123', 'note', 1, {valid_hash}, {valid_hash}, {valid_hash})",
            Uuid::new_v4()
        ),
        format!(
            "INSERT INTO experiment_records (seq, record_id, created_at, experiment_id, kind, protocol_hash, testset_hash, git_commit, note, hash_version, salt, leaf_hash, chain_hash) \
             VALUES (1, '{}', '2026-06-01T00:00:00Z', '-leading', 'preregistration', {valid_hash}, NULL, 'abc123', 'note', 1, {valid_hash}, {valid_hash}, {valid_hash})",
            Uuid::new_v4()
        ),
        format!(
            "INSERT INTO experiment_records (seq, record_id, created_at, experiment_id, kind, protocol_hash, testset_hash, git_commit, note, hash_version, salt, leaf_hash, chain_hash) \
             VALUES (1, '{}', '2026-06-01T00:00:00Z', E'ab\\n', 'preregistration', {valid_hash}, NULL, 'abc123', 'note', 1, {valid_hash}, {valid_hash}, {valid_hash})",
            Uuid::new_v4()
        ),
        format!(
            "INSERT INTO experiment_records (seq, record_id, created_at, experiment_id, kind, protocol_hash, testset_hash, git_commit, note, hash_version, salt, leaf_hash, chain_hash) \
             VALUES (1, '{}', '2026-06-01T00:00:00Z', '{bad_id_too_long}', 'preregistration', {valid_hash}, NULL, 'abc123', 'note', 1, {valid_hash}, {valid_hash}, {valid_hash})",
            Uuid::new_v4()
        ),
        format!(
            "INSERT INTO experiment_records (seq, record_id, created_at, experiment_id, kind, protocol_hash, testset_hash, git_commit, note, hash_version, salt, leaf_hash, chain_hash) \
             VALUES (1, '{}', '2026-06-01T00:00:00Z', 'exp-01', 'forged_kind', {valid_hash}, NULL, 'abc123', 'note', 1, {valid_hash}, {valid_hash}, {valid_hash})",
            Uuid::new_v4()
        ),
        format!(
            "INSERT INTO experiment_records (seq, record_id, created_at, experiment_id, kind, protocol_hash, testset_hash, git_commit, note, hash_version, salt, leaf_hash, chain_hash) \
             VALUES (1, '{}', '2026-06-01T00:00:00Z', 'exp-01', 'preregistration', {short_hash}, NULL, 'abc123', 'note', 1, {valid_hash}, {valid_hash}, {valid_hash})",
            Uuid::new_v4()
        ),
        format!(
            "INSERT INTO experiment_records (seq, record_id, created_at, experiment_id, kind, protocol_hash, testset_hash, git_commit, note, hash_version, salt, leaf_hash, chain_hash) \
             VALUES (1, '{}', '2026-06-01T00:00:00Z', 'exp-01', 'preregistration', {long_hash}, NULL, 'abc123', 'note', 1, {valid_hash}, {valid_hash}, {valid_hash})",
            Uuid::new_v4()
        ),
        format!(
            "INSERT INTO experiment_records (seq, record_id, created_at, experiment_id, kind, protocol_hash, testset_hash, git_commit, note, hash_version, salt, leaf_hash, chain_hash) \
             VALUES (1, '{}', '2026-06-01T00:00:00Z', 'exp-01', 'preregistration', {valid_hash}, {empty_hash}, 'abc123', 'note', 1, {valid_hash}, {valid_hash}, {valid_hash})",
            Uuid::new_v4()
        ),
        format!(
            "INSERT INTO experiment_records (seq, record_id, created_at, experiment_id, kind, protocol_hash, testset_hash, git_commit, note, hash_version, salt, leaf_hash, chain_hash) \
             VALUES (1, '{}', '2026-06-01T00:00:00Z', 'exp-01', 'preregistration', {valid_hash}, {short_hash}, 'abc123', 'note', 1, {valid_hash}, {valid_hash}, {valid_hash})",
            Uuid::new_v4()
        ),
        format!(
            "INSERT INTO experiment_records (seq, record_id, created_at, experiment_id, kind, protocol_hash, testset_hash, git_commit, note, hash_version, salt, leaf_hash, chain_hash) \
             VALUES (1, '{}', '2026-06-01T00:00:00Z', 'exp-01', 'preregistration', {valid_hash}, NULL, '', 'note', 1, {valid_hash}, {valid_hash}, {valid_hash})",
            Uuid::new_v4()
        ),
        format!(
            "INSERT INTO experiment_records (seq, record_id, created_at, experiment_id, kind, protocol_hash, testset_hash, git_commit, note, hash_version, salt, leaf_hash, chain_hash) \
             VALUES (1, '{}', '2026-06-01T00:00:00Z', 'exp-01', 'preregistration', {valid_hash}, NULL, 'bad/commit', 'note', 1, {valid_hash}, {valid_hash}, {valid_hash})",
            Uuid::new_v4()
        ),
        format!(
            "INSERT INTO experiment_records (seq, record_id, created_at, experiment_id, kind, protocol_hash, testset_hash, git_commit, note, hash_version, salt, leaf_hash, chain_hash) \
             VALUES (1, '{}', '2026-06-01T00:00:00Z', 'exp-01', 'preregistration', {valid_hash}, NULL, E'abc\\n', 'note', 1, {valid_hash}, {valid_hash}, {valid_hash})",
            Uuid::new_v4()
        ),
        format!(
            "INSERT INTO experiment_records (seq, record_id, created_at, experiment_id, kind, protocol_hash, testset_hash, git_commit, note, hash_version, salt, leaf_hash, chain_hash) \
             VALUES (1, '{}', '2026-06-01T00:00:00Z', 'exp-01', 'preregistration', {valid_hash}, NULL, '{bad_commit_too_long}', 'note', 1, {valid_hash}, {valid_hash}, {valid_hash})",
            Uuid::new_v4()
        ),
        format!(
            "INSERT INTO experiment_records (seq, record_id, created_at, experiment_id, kind, protocol_hash, testset_hash, git_commit, note, hash_version, salt, leaf_hash, chain_hash) \
             VALUES (1, '{}', '2026-06-01T00:00:00Z', 'exp-01', 'preregistration', {valid_hash}, NULL, 'abc123', '{bad_note_ascii}', 1, {valid_hash}, {valid_hash}, {valid_hash})",
            Uuid::new_v4()
        ),
        format!(
            "INSERT INTO experiment_records (seq, record_id, created_at, experiment_id, kind, protocol_hash, testset_hash, git_commit, note, hash_version, salt, leaf_hash, chain_hash) \
             VALUES (1, '{}', '2026-06-01T00:00:00Z', 'exp-01', 'preregistration', {valid_hash}, NULL, 'abc123', '{bad_note_unicode}', 1, {valid_hash}, {valid_hash}, {valid_hash})",
            Uuid::new_v4()
        ),
        format!(
            "INSERT INTO experiment_records (seq, record_id, created_at, experiment_id, kind, protocol_hash, testset_hash, git_commit, note, hash_version, salt, leaf_hash, chain_hash) \
             VALUES (1, '{}', '2026-06-01T00:00:00Z', 'exp-01', 'preregistration', {valid_hash}, NULL, 'abc123', 'note', 2, {valid_hash}, {valid_hash}, {valid_hash})",
            Uuid::new_v4()
        ),
        format!(
            "INSERT INTO experiment_records (seq, record_id, created_at, experiment_id, kind, protocol_hash, testset_hash, git_commit, note, hash_version, salt, leaf_hash, chain_hash) \
             VALUES (1, '{}', '2026-06-01T00:00:00Z', 'exp-01', 'preregistration', {valid_hash}, NULL, 'abc123', 'note', 1, {short_hash}, {valid_hash}, {valid_hash})",
            Uuid::new_v4()
        ),
        format!(
            "INSERT INTO experiment_records (seq, record_id, created_at, experiment_id, kind, protocol_hash, testset_hash, git_commit, note, hash_version, salt, leaf_hash, chain_hash) \
             VALUES (1, '{}', '2026-06-01T00:00:00Z', 'exp-01', 'preregistration', {valid_hash}, NULL, 'abc123', 'note', 1, {valid_hash}, {short_hash}, {valid_hash})",
            Uuid::new_v4()
        ),
        format!(
            "INSERT INTO experiment_records (seq, record_id, created_at, experiment_id, kind, protocol_hash, testset_hash, git_commit, note, hash_version, salt, leaf_hash, chain_hash) \
             VALUES (1, '{}', '2026-06-01T00:00:00Z', 'exp-01', 'preregistration', {valid_hash}, NULL, 'abc123', 'note', 1, {valid_hash}, {valid_hash}, {short_hash})",
            Uuid::new_v4()
        ),
    ];

    for statement in invalid_rows {
        assert_sqlstate(&pool, &statement, &["23514", "P0001"]).await;
    }

    let duplicate_uuid = Uuid::new_v4();
    must(
        sqlx::query(AssertSqlSafe(format!(
            "INSERT INTO experiment_records (seq, record_id, created_at, experiment_id, kind, protocol_hash, testset_hash, git_commit, note, hash_version, salt, leaf_hash, chain_hash) \
             VALUES (1, '{duplicate_uuid}', '2026-06-01T00:00:00Z', 'exp-01', 'preregistration', {valid_hash}, NULL, 'abc123', 'note', 1, {valid_hash}, {valid_hash}, {valid_hash})"
        )))
        .execute(&pool)
        .await,
    );

    assert_sqlstate(
        &pool,
        &format!(
            "INSERT INTO experiment_records (seq, record_id, created_at, experiment_id, kind, protocol_hash, testset_hash, git_commit, note, hash_version, salt, leaf_hash, chain_hash) \
             VALUES (2, '{duplicate_uuid}', '2026-06-01T00:01:00Z', 'exp-01', 'result', {valid_hash}, NULL, 'abc123', 'note', 1, {valid_hash}, {valid_hash}, {valid_hash})"
        ),
        &["23505"],
    )
    .await;

    assert_sqlstate(
        &pool,
        &format!(
            "INSERT INTO experiment_records (seq, record_id, created_at, experiment_id, kind, protocol_hash, testset_hash, git_commit, note, hash_version, salt, leaf_hash, chain_hash) \
             VALUES (3, '{}', '2026-06-01T00:02:00Z', 'exp-01', 'result', {valid_hash}, NULL, 'abc123', 'note', 1, {valid_hash}, {valid_hash}, {valid_hash})",
            Uuid::new_v4()
        ),
        &["P0001"],
    )
    .await;
}

#[tokio::test]
async fn migration_0022_check_constraints_reject_malformed_experiment_records() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let outcome = tokio::spawn(run_check_constraint_suite(database.pool.clone())).await;
    database.drop_database().await;
    if let Err(error) = outcome {
        std::panic::resume_unwind(error.into_panic());
    }
}

async fn run_role_isolation_and_immutability_suite(
    admin_pool: PgPool,
    runtime_pool: PgPool,
    ml_pool: PgPool,
    metrics_pool: PgPool,
) {
    let runtime_store = PostgresLedgerStore::from_pool(runtime_pool.clone());
    let clock = FixedClock(
        Utc.with_ymd_and_hms(2026, 6, 2, 8, 30, 0)
            .single()
            .unwrap_or_else(|| panic!("invalid timestamp")),
    );
    let salts = CounterSalt::default();

    must(
        record_experiment(
            &runtime_store,
            &clock,
            &salts,
            ExperimentDraft {
                record_id: Uuid::new_v4(),
                experiment_id: "r1-rlvr-runtime-001".to_string(),
                kind: ExperimentKind::Preregistration,
                protocol_hash: [0x12; 32],
                testset_hash: Some([0x34; 32]),
                git_commit: "0123456789abcdef0123456789abcdef01234567".to_string(),
                note: "synthetic pre-registration from runtime role".to_string(),
            },
        )
        .await,
    );
    must(
        record_experiment(
            &runtime_store,
            &clock,
            &salts,
            ExperimentDraft {
                record_id: Uuid::new_v4(),
                experiment_id: "r1-rlvr-runtime-001".to_string(),
                kind: ExperimentKind::Amendment,
                protocol_hash: [0x56; 32],
                testset_hash: None,
                git_commit: "v0.13.0-rlvr".to_string(),
                note: "non-ascii note → 漢字 🧪".to_string(),
            },
        )
        .await,
    );

    let loaded = must(runtime_store.load_experiments().await);
    assert_eq!(loaded.len(), 2);
    must(verify_experiment_links(&loaded));

    for forbidden_runtime in [
        "UPDATE experiment_records SET note = 'forged' WHERE seq = 1",
        "DELETE FROM experiment_records WHERE seq = 1",
        "TRUNCATE experiment_records",
    ] {
        assert_sqlstate(&runtime_pool, forbidden_runtime, &["42501"]).await;
    }

    for forbidden_admin in [
        "UPDATE experiment_records SET note = 'forged' WHERE seq = 1",
        "DELETE FROM experiment_records WHERE seq = 1",
        "TRUNCATE experiment_records",
    ] {
        assert_sqlstate(&admin_pool, forbidden_admin, &["P0001"]).await;
    }

    let sample_insert = format!(
        "INSERT INTO experiment_records (seq, record_id, created_at, experiment_id, kind, protocol_hash, testset_hash, git_commit, note, hash_version, salt, leaf_hash, chain_hash) \
         VALUES (3, '{}', '2026-06-02T09:00:00Z', 'ml-forged-01', 'result', decode(repeat('11', 32), 'hex'), NULL, 'abc123', 'forged', 1, decode(repeat('22', 32), 'hex'), decode(repeat('33', 32), 'hex'), decode(repeat('44', 32), 'hex'))",
        Uuid::new_v4()
    );

    for forbidden_ml in [
        "SELECT count(*) FROM experiment_records",
        sample_insert.as_str(),
        "UPDATE experiment_records SET note = 'ml' WHERE seq = 1",
        "DELETE FROM experiment_records WHERE seq = 1",
        "TRUNCATE experiment_records",
    ] {
        assert_sqlstate(&ml_pool, forbidden_ml, &["42501"]).await;
    }

    for forbidden_metrics in [
        "SELECT count(*) FROM experiment_records",
        sample_insert.as_str(),
        "UPDATE experiment_records SET note = 'metrics' WHERE seq = 1",
        "DELETE FROM experiment_records WHERE seq = 1",
        "TRUNCATE experiment_records",
    ] {
        assert_sqlstate(&metrics_pool, forbidden_metrics, &["42501"]).await;
    }

    let metrics_row = must(
        sqlx::query(
            "SELECT stream, head_seq, unanchored_count, row_to_json(metrics_stream_heads)::text AS serialized \
             FROM metrics_stream_heads WHERE stream = 2",
        )
        .fetch_one(&metrics_pool)
        .await,
    );
    assert_eq!(metrics_row.get::<i16, _>("stream"), 2);
    assert_eq!(metrics_row.get::<i64, _>("head_seq"), 2);
    assert_eq!(metrics_row.get::<i64, _>("unanchored_count"), 2);
    let serialized: String = metrics_row.get("serialized");
    assert!(!serialized.contains("r1-rlvr-runtime-001"));
    assert!(!serialized.contains("synthetic pre-registration"));

    must(
        sqlx::query(AssertSqlSafe(sample_insert))
            .execute(&runtime_pool)
            .await,
    );
    let tampered_loaded = must(runtime_store.load_experiments().await);
    assert!(matches!(
        verify_experiment_links(&tampered_loaded),
        Err(AppError::Tampered { seq: 3, .. })
    ));
    let blocked_append = record_experiment(
        &runtime_store,
        &clock,
        &salts,
        ExperimentDraft {
            record_id: Uuid::new_v4(),
            experiment_id: "r1-rlvr-runtime-001".to_string(),
            kind: ExperimentKind::Result,
            protocol_hash: [0x78; 32],
            testset_hash: None,
            git_commit: "v0.13.0-rlvr".to_string(),
            note: "must fail because seq 3 is forged".to_string(),
        },
    )
    .await
    .err()
    .unwrap_or_else(|| panic!("appending after forged row must fail"));
    assert!(matches!(blocked_append, AppError::Tampered { seq: 3, .. }));

    runtime_pool.close().await;
    ml_pool.close().await;
    metrics_pool.close().await;
}

#[tokio::test]
async fn migration_0022_triggers_and_grants_enforce_immutability_and_role_isolation() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let runtime_role = format!("ledger_rt_exp_sec_{}", Uuid::new_v4().simple());
    let ml_role = format!("ledger_ml_exp_sec_{}", Uuid::new_v4().simple());
    let metrics_role = format!("ledger_met_exp_sec_{}", Uuid::new_v4().simple());

    let runtime_pool = connect_as_runtime_role(&database, &runtime_role).await;
    let ml_pool = connect_as_custom_role(
        &database,
        ML_ROLES_SQL,
        ML_GRANTS_SQL,
        ":\"ml_role\"",
        ":'ml_password'",
        &ml_role,
    )
    .await;
    let metrics_pool = connect_as_custom_role(
        &database,
        METRICS_ROLES_SQL,
        METRICS_GRANTS_SQL,
        ":\"metrics_role\"",
        ":'metrics_password'",
        &metrics_role,
    )
    .await;

    let outcome = tokio::spawn(run_role_isolation_and_immutability_suite(
        database.pool.clone(),
        runtime_pool,
        ml_pool,
        metrics_pool,
    ))
    .await;

    let admin_pool = database.admin_pool.clone();
    database.drop_database().await;
    for role in [metrics_role, ml_role, runtime_role] {
        must(
            sqlx::query(AssertSqlSafe(format!("DROP ROLE IF EXISTS \"{role}\"")))
                .execute(&admin_pool)
                .await,
        );
    }
    if let Err(error) = outcome {
        std::panic::resume_unwind(error.into_panic());
    }
}
