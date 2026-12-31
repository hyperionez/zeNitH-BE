use std::collections::BTreeSet;
use std::str::FromStr;

use chrono::{TimeZone, Utc};
use serde_json::Value;
use sqlx::postgres::{PgConnectOptions, PgPool};
use sqlx::{AssertSqlSafe, Row};
use uuid::Uuid;

mod common;

use common::{connect_as_runtime_role, TestDatabase};

const METRICS_ROLES_SQL: &str = include_str!("../../../infra/metrics-roles.sql");
const METRICS_GRANTS_SQL: &str = include_str!("../../../infra/metrics-grants.sql");
const ML_ROLES_SQL: &str = include_str!("../../../infra/ml-roles.sql");
const ML_GRANTS_SQL: &str = include_str!("../../../infra/ml-grants.sql");
const METRICS_VIEW_SQL: &str = include_str!("../migrations/0023_metrics_views.sql");
const COMPOSE_YAML: &str = include_str!("../../../infra/compose.yaml");
const ENV_EXAMPLE: &str = include_str!("../../../infra/.env.example");
const PROMETHEUS_YML: &str = include_str!("../../../infra/observability/prometheus/prometheus.yml");
const GRAFANA_DATASOURCE_YML: &str =
    include_str!("../../../infra/observability/grafana/provisioning/datasources/prometheus.yml");
const GRAFANA_DASHBOARDS_YML: &str =
    include_str!("../../../infra/observability/grafana/provisioning/dashboards/dashboards.yml");
const GRAFANA_CONTACT_POINTS_YML: &str =
    include_str!("../../../infra/observability/grafana/provisioning/alerting/contact-points.yml");
const GRAFANA_POLICIES_YML: &str =
    include_str!("../../../infra/observability/grafana/provisioning/alerting/policies.yml");
const GRAFANA_RULES_YML: &str =
    include_str!("../../../infra/observability/grafana/provisioning/alerting/rules.yml");
const GRAFANA_OVERVIEW_JSON: &str =
    include_str!("../../../infra/observability/grafana/dashboards/zenith-overview.json");
const RELEASE_WORKFLOW_YML: &str = include_str!("../../../.github/workflows/release.yml");
const CI_WORKFLOW_YML: &str = include_str!("../../../.github/workflows/ci.yml");
const GITIGNORE_CONTENT: &str = include_str!("../../../.gitignore");
const README_CONTENT: &str = include_str!("../../../README.md");

fn render_metrics_psql(script: &str, role: &str, password: &str, database: &str) -> String {
    script
        .lines()
        .filter(|line| !line.starts_with('\\'))
        .collect::<Vec<_>>()
        .join("\n")
        .replace(":\"metrics_role\"", &format!("\"{role}\""))
        .replace(":'metrics_password'", &format!("'{password}'"))
        .replace(":\"DBNAME\"", &format!("\"{database}\""))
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

async fn connect_as_metrics_role(database: &TestDatabase, role: &str) -> PgPool {
    let password = Uuid::new_v4().simple().to_string();
    let script = render_metrics_psql(
        &[METRICS_ROLES_SQL, "\n", METRICS_GRANTS_SQL].concat(),
        role,
        &password,
        &database.name,
    );
    sqlx::raw_sql(AssertSqlSafe(script))
        .execute(&database.pool)
        .await
        .unwrap_or_else(|error| panic!("metrics role/grants script failed: {error}"));
    let database_url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|error| panic!("DATABASE_URL missing: {error}"));
    let options = PgConnectOptions::from_str(&database_url)
        .unwrap_or_else(|error| panic!("DATABASE_URL invalid: {error}"))
        .database(&database.name)
        .username(role)
        .password(&password);
    PgPool::connect_with(options)
        .await
        .unwrap_or_else(|error| panic!("metrics role connect failed: {error}"))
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

async fn assert_rejected_write_or_privilege(pool: &PgPool, statement: &str) {
    let error = sqlx::query(AssertSqlSafe(statement.to_string()))
        .execute(pool)
        .await
        .err()
        .unwrap_or_else(|| panic!("expected rejection for: {statement}"));
    let code = error
        .as_database_error()
        .and_then(|database_error| database_error.code())
        .map(|code| code.to_string());
    assert!(
        matches!(code.as_deref(), Some("42501" | "55000" | "0A000")),
        "unexpected error code {code:?} for {statement}: {error}"
    );
}

fn extract_service_block(compose: &str, service_name: &str) -> String {
    let header = format!("  {service_name}:");
    let mut collecting = false;
    let mut lines = Vec::new();
    for line in compose.lines() {
        if !collecting {
            if line.trim_end() == header {
                collecting = true;
                lines.push(line);
            }
            continue;
        }
        let is_top_level_key = !line.is_empty() && !line.starts_with(' ');
        let is_next_service =
            line.starts_with("  ") && !line.starts_with("   ") && line.trim_end().ends_with(':');
        if is_top_level_key || is_next_service {
            break;
        }
        lines.push(line);
    }
    assert!(
        !lines.is_empty(),
        "service {service_name} not found in infra/compose.yaml"
    );
    lines.join("\n")
}

fn extract_yaml_job_block(workflow: &str, job_name: &str) -> String {
    let header = format!("  {job_name}:");
    let mut collecting = false;
    let mut lines = Vec::new();
    for line in workflow.lines() {
        if !collecting {
            if line.trim_end() == header {
                collecting = true;
                lines.push(line);
            }
            continue;
        }
        let is_top_level_key = !line.is_empty() && !line.starts_with(' ');
        let is_next_job =
            line.starts_with("  ") && !line.starts_with("   ") && line.trim_end().ends_with(':');
        if is_top_level_key || is_next_job {
            break;
        }
        lines.push(line);
    }
    assert!(!lines.is_empty(), "job {job_name} not found in workflow");
    lines.join("\n")
}

fn assert_workflow_supply_chain_rules(workflow_name: &str, content: &str) {
    let mut in_run_block = false;
    let mut run_indent = 0usize;
    let mut checkout_seen = 0usize;
    let mut persist_false_seen = 0usize;
    let mut in_checkout_step = false;
    let mut checkout_indent = 0usize;

    for (line_index, line) in content.lines().enumerate() {
        let line_number = line_index + 1;
        let trimmed = line.trim();
        let indent = line.len() - line.trim_start().len();

        if in_run_block && !trimmed.is_empty() && indent <= run_indent {
            in_run_block = false;
        }
        if in_checkout_step && !trimmed.is_empty() && indent <= checkout_indent {
            in_checkout_step = false;
        }

        if trimmed.starts_with("run:") || trimmed.starts_with("- run:") {
            assert!(
                !trimmed.contains("${{"),
                "{workflow_name}:{line_number} interpolates GitHub expression in run step: {trimmed}"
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
                "{workflow_name}:{line_number} interpolates GitHub expression inside multiline run script: {trimmed}"
            );
            continue;
        }

        if let Some(reference) = trimmed
            .strip_prefix("uses:")
            .or_else(|| trimmed.strip_prefix("- uses:"))
        {
            let cleaned = reference.trim().trim_matches('"').trim_matches('\'');
            let digest_part = cleaned
                .split_once('@')
                .map(|(_, revision)| revision)
                .unwrap_or("");
            assert!(
                digest_part.len() == 40
                    && digest_part
                        .chars()
                        .all(|character| character.is_ascii_hexdigit()),
                "{workflow_name}:{line_number} action is not pinned to a 40-char commit SHA: {cleaned}"
            );
            if cleaned.starts_with("actions/checkout@") {
                checkout_seen += 1;
                in_checkout_step = true;
                checkout_indent = indent;
            }
        }

        if in_checkout_step && trimmed == "persist-credentials: false" {
            persist_false_seen += 1;
        }
    }

    assert_eq!(
        checkout_seen, persist_false_seen,
        "{workflow_name}: every actions/checkout step must set persist-credentials: false"
    );
    assert!(
        !content.contains("write-all"),
        "{workflow_name} must never grant write-all permissions"
    );
    assert!(
        !content.contains("BE_DEPLOY_KEY")
            && !content.contains("BE_READ_TOKEN")
            && !content.contains("ssh-agent"),
        "{workflow_name} must not reference retired private-repo secrets or ssh-agent"
    );
}

fn contains_word_case_insensitive(haystack_lower: &str, needle_lower: &str) -> bool {
    let bytes = haystack_lower.as_bytes();
    let needle_len = needle_lower.len();
    let mut offset = 0usize;
    while let Some(found) = haystack_lower[offset..].find(needle_lower) {
        let start = offset + found;
        let end = start + needle_len;
        let left_boundary = start == 0 || !bytes[start - 1].is_ascii_alphanumeric();
        let right_boundary = end == bytes.len() || !bytes[end].is_ascii_alphanumeric();
        if left_boundary && right_boundary {
            return true;
        }
        offset = start + 1;
    }
    false
}

fn decode_base64_value(symbol: u8) -> Option<u8> {
    match symbol {
        b'A'..=b'Z' => Some(symbol - b'A'),
        b'a'..=b'z' => Some(symbol - b'a' + 26),
        b'0'..=b'9' => Some(symbol - b'0' + 52),
        b'+' => Some(62),
        b'/' => Some(63),
        _ => None,
    }
}

fn decode_base64_utf8(encoded: &str) -> String {
    let (chunks, remainder) = encoded.as_bytes().as_chunks::<4>();
    assert!(remainder.is_empty(), "invalid base64 length for {encoded}");
    let mut output_bytes = Vec::with_capacity(chunks.len() * 3);
    for chunk in chunks {
        let first = decode_base64_value(chunk[0])
            .unwrap_or_else(|| panic!("invalid base64 byte in {encoded}"));
        let second = decode_base64_value(chunk[1])
            .unwrap_or_else(|| panic!("invalid base64 byte in {encoded}"));
        output_bytes.push((first << 2) | (second >> 4));
        if chunk[2] == b'=' {
            assert_eq!(chunk[3], b'=', "invalid base64 padding in {encoded}");
        } else {
            let third = decode_base64_value(chunk[2])
                .unwrap_or_else(|| panic!("invalid base64 byte in {encoded}"));
            output_bytes.push((second << 4) | (third >> 2));
            if chunk[3] != b'=' {
                let fourth = decode_base64_value(chunk[3])
                    .unwrap_or_else(|| panic!("invalid base64 byte in {encoded}"));
                output_bytes.push((third << 6) | fourth);
            }
        }
    }
    String::from_utf8(output_bytes)
        .unwrap_or_else(|error| panic!("decoded base64 is not UTF-8 for {encoded}: {error}"))
}

fn decode_base64_list(encoded_terms: &[&str]) -> Vec<String> {
    encoded_terms
        .iter()
        .map(|encoded| decode_base64_utf8(encoded))
        .collect()
}

fn find_matching_substrings(content: &str, forbidden_terms: &[String]) -> Vec<String> {
    let lower_content = content.to_ascii_lowercase();
    forbidden_terms
        .iter()
        .filter(|term| lower_content.contains(term.as_str()))
        .cloned()
        .collect()
}

fn find_matching_words(content: &str, forbidden_words: &[String]) -> Vec<String> {
    let lower_content = content.to_ascii_lowercase();
    forbidden_words
        .iter()
        .filter(|word| contains_word_case_insensitive(&lower_content, word))
        .cloned()
        .collect()
}

fn observability_forbidden_terms() -> Vec<String> {
    let mut terms = decode_base64_list(&[
        "Y2xhdWRl",
        "Y29kZXg=",
        "Y29waWxvdA==",
        "Y3Vyc29y",
        "YW50aWdyYXZpdHk=",
        "c3RlcGhlbg==",
        "bmljaG8=",
    ]);
    terms.extend(["c:\\", "d:\\", "/users/"].into_iter().map(String::from));
    terms
}

fn gitignore_forbidden_agent_terms() -> Vec<String> {
    decode_base64_list(&[
        "Y2xhdWRl",
        "YWdlbnRzLm1k",
        "Z2VtaW5p",
        "LmNsYXVkZQ==",
        "LmdlbWluaQ==",
        "LmFnZW50cw==",
        "LmFnZW50",
        "LmNvZGV4",
        "Y29kZXg=",
    ])
}

fn readme_forbidden_tool_terms() -> Vec<String> {
    decode_base64_list(&[
        "Y2xhdWRl",
        "Y29kZXg=",
        "Y29waWxvdA==",
        "Y3Vyc29y",
        "b3JjYQ==",
        "YW50aWdyYXZpdHk=",
        "YW50aHJvcGlj",
        "b3BlbmFp",
        "Y2hhdGdwdA==",
        "d2luZHN1cmY=",
        "YWlkZXI=",
        "Y2xpbmU=",
    ])
}

fn readme_forbidden_local_markers() -> Vec<String> {
    let mut markers = vec![
        "c:\\".to_string(),
        "d:\\".to_string(),
        "/users/".to_string(),
        "/home/".to_string(),
        "appdata".to_string(),
        "discord.com/api/webhooks/".to_string(),
        "discordapp.com/api/webhooks/".to_string(),
    ];
    markers.extend(decode_base64_list(&[
        "c3RlcGhlbg==",
        "cHVueWEgbmljaG8=",
        "bmljaG8=",
        "a29udGVrc19zZXNp",
    ]));
    markers
}

fn find_unapproved_provider_lines(content: &str) -> Vec<usize> {
    let provider_term = decode_base64_utf8("Z2VtaW5p");
    let mut violations = Vec::new();
    for (line_index, line) in content.lines().enumerate() {
        let lower_line = line.to_ascii_lowercase();
        if lower_line.contains(&provider_term) {
            let allowed_product_context = lower_line.contains("adapter-gemini")
                || lower_line.contains("ml_gemini_api_key")
                || lower_line.contains("gemini free tier");
            if !allowed_product_context {
                violations.push(line_index + 1);
            }
        }
    }
    violations
}

async fn exercise_metrics_role_isolation(
    metrics_pool: PgPool,
    ml_pool: PgPool,
    public_relations: Vec<String>,
    runtime_role: String,
    ml_role: String,
) {
    let anchor_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM anchors")
        .fetch_one(&metrics_pool)
        .await
        .unwrap_or_else(|error| panic!("metrics role should read anchors: {error}"));
    assert_eq!(anchor_count, 0);

    let view_rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM metrics_stream_heads")
        .fetch_one(&metrics_pool)
        .await
        .unwrap_or_else(|error| panic!("metrics role should read metrics_stream_heads: {error}"));
    assert_eq!(view_rows, 3);

    let required_private_tables = [
        "events",
        "forecasts",
        "experiment_records",
        "settings",
        "proposals",
        "llm_calls",
        "llm_cache",
        "exchange_fills",
        "exchange_sync_cursors",
        "exchange_balance_snapshots",
        "reconciliation_resolutions",
        "anchor_settings",
        "anchor_prices",
        "prices_1h",
        "price_history_1h",
        "model_runs",
        "forecast_assets",
        "asset_categories",
        "rag_index_state",
        "rag_documents",
        "rag_chunks",
        "rag_query_cache",
        "rag_traces",
        "correlation_snapshots",
        "regime_snapshots",
        "market_anomalies",
        "transaction_anomaly_confirmations",
        "_sqlx_migrations",
    ];
    for expected_table in required_private_tables {
        assert!(
            public_relations
                .iter()
                .any(|relation| relation == expected_table),
            "expected table {expected_table} missing from migrated schema"
        );
    }

    for relation in &public_relations {
        if relation == "anchors" || relation == "metrics_stream_heads" {
            continue;
        }
        let statement = format!("SELECT 1 FROM \"{relation}\" LIMIT 1");
        assert_permission_denied(&metrics_pool, &statement).await;
    }

    let forbidden_writes_and_escalations = [
        "INSERT INTO anchors (stream, batch_id, from_seq, to_seq, merkle_root, head_hash, chain_id, contract, status) \
         VALUES (0, 1, 1, 1, decode(repeat('11', 32), 'hex'), decode(repeat('22', 32), 'hex'), 998, '0x1111111111111111111111111111111111111111', 'PENDING')",
        "UPDATE anchors SET status = 'CONFIRMED'",
        "DELETE FROM anchors",
        "TRUNCATE anchors",
        "DELETE FROM metrics_stream_heads",
        "UPDATE metrics_stream_heads SET head_seq = 999",
        "DELETE FROM events",
        "TRUNCATE events",
        "UPDATE settings SET benchmark_asset = 'ZZZ'",
        "CREATE TABLE public.metrics_escape_table (identifier integer)",
        "CREATE TEMP TABLE metrics_temp_escape (identifier integer)",
        "DROP VIEW metrics_stream_heads",
        "DROP TABLE anchors",
        "ALTER VIEW metrics_stream_heads RENAME TO hijacked_metrics_view",
        "CREATE FUNCTION public.metrics_evil() RETURNS void LANGUAGE sql AS ''",
        "COPY anchors TO '/tmp/metrics_leak.csv'",
        "COPY anchors TO PROGRAM 'id'",
        "SELECT pg_read_file('/etc/passwd')",
        "SELECT pg_ls_dir('.')",
        &format!("SET ROLE \"{runtime_role}\""),
        &format!("SET ROLE \"{ml_role}\""),
    ];
    for statement in forbidden_writes_and_escalations {
        assert_rejected_write_or_privilege(&metrics_pool, statement).await;
    }

    assert_permission_denied(&ml_pool, "SELECT * FROM metrics_stream_heads").await;
    assert_permission_denied(&ml_pool, "SELECT * FROM anchors").await;

    metrics_pool.close().await;
    ml_pool.close().await;
}

#[tokio::test]
async fn metrics_role_has_least_privilege_attributes_and_strict_read_only_isolation() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let runtime_role = format!("ledger_rt_met_sec_{}", Uuid::new_v4().simple());
    let ml_role = format!("ledger_ml_met_sec_{}", Uuid::new_v4().simple());
    let metrics_role = format!("ledger_met_sec_{}", Uuid::new_v4().simple());

    let runtime_pool = connect_as_runtime_role(&database, &runtime_role).await;
    let ml_pool = connect_as_ml_role(&database, &ml_role).await;
    let metrics_pool = connect_as_metrics_role(&database, &metrics_role).await;

    let role_row = sqlx::query(
        "SELECT rolsuper, rolcreatedb, rolcreaterole, rolinherit, rolcanlogin, rolbypassrls, rolreplication \
         FROM pg_roles WHERE rolname = $1",
    )
    .bind(&metrics_role)
    .fetch_one(&database.pool)
    .await
    .unwrap_or_else(|error| panic!("pg_roles query failed: {error}"));
    assert!(!role_row.get::<bool, _>("rolsuper"));
    assert!(!role_row.get::<bool, _>("rolcreatedb"));
    assert!(!role_row.get::<bool, _>("rolcreaterole"));
    assert!(!role_row.get::<bool, _>("rolinherit"));
    assert!(role_row.get::<bool, _>("rolcanlogin"));
    assert!(!role_row.get::<bool, _>("rolbypassrls"));
    assert!(!role_row.get::<bool, _>("rolreplication"));

    let public_relations: Vec<String> = sqlx::query_scalar(
        "SELECT table_name FROM information_schema.tables \
         WHERE table_schema = 'public' ORDER BY table_name",
    )
    .fetch_all(&database.pool)
    .await
    .unwrap_or_else(|error| panic!("information_schema.tables query failed: {error}"));

    runtime_pool.close().await;
    let outcome = tokio::spawn(exercise_metrics_role_isolation(
        metrics_pool,
        ml_pool,
        public_relations,
        runtime_role.clone(),
        ml_role.clone(),
    ))
    .await;

    let admin_pool = database.admin_pool.clone();
    database.drop_database().await;
    for role in [metrics_role, ml_role, runtime_role] {
        sqlx::query(AssertSqlSafe(format!("DROP ROLE \"{role}\"")))
            .execute(&admin_pool)
            .await
            .unwrap_or_else(|error| panic!("DROP ROLE {role} failed: {error}"));
    }
    if let Err(error) = outcome {
        std::panic::resume_unwind(error.into_panic());
    }
}

async fn exercise_metrics_view_privacy(metrics_pool: PgPool) {
    let rows = sqlx::query(
        "SELECT stream, head_seq, unanchored_count, oldest_unanchored_at, \
         row_to_json(metrics_stream_heads)::text AS serialized \
         FROM metrics_stream_heads ORDER BY stream",
    )
    .fetch_all(&metrics_pool)
    .await
    .unwrap_or_else(|error| panic!("metrics_stream_heads query failed: {error}"));

    assert_eq!(rows.len(), 3);
    let mut combined_output = String::new();
    for (expected_stream, row) in [0i16, 1i16, 2i16].into_iter().zip(rows.iter()) {
        assert_eq!(row.get::<i16, _>("stream"), expected_stream);
        assert_eq!(row.get::<i64, _>("head_seq"), 1);
        assert_eq!(row.get::<i64, _>("unanchored_count"), 1);
        assert!(row
            .get::<Option<chrono::DateTime<Utc>>, _>("oldest_unanchored_at")
            .is_some());
        let serialized: String = row.get("serialized");
        combined_output.push_str(&serialized);
        combined_output.push('\n');
    }

    let forbidden_private_markers = [
        "987654",
        "987654.32",
        "ZZZPRIV",
        "0xdeadbeef",
        "1111222233334444",
        "sk_test_fake_secret",
        "FakeOwner",
        "secret.md",
        "C:\\Users",
        "private-exp-alpha",
    ];
    for marker in forbidden_private_markers {
        assert!(
            !combined_output.contains(marker),
            "metrics_stream_heads output leaked private marker {marker}: {combined_output}"
        );
    }

    metrics_pool.close().await;
}

async fn populate_and_verify_metrics_view_privacy(admin_db_pool: PgPool, metrics_pool: PgPool) {
    let columns = sqlx::query(
        "SELECT column_name, data_type FROM information_schema.columns \
         WHERE table_schema = 'public' AND table_name = 'metrics_stream_heads' \
         ORDER BY ordinal_position",
    )
    .fetch_all(&admin_db_pool)
    .await
    .unwrap_or_else(|error| panic!("information_schema.columns query failed: {error}"));
    let actual_columns: Vec<(String, String)> = columns
        .iter()
        .map(|row| {
            (
                row.get::<String, _>("column_name"),
                row.get::<String, _>("data_type"),
            )
        })
        .collect();
    assert_eq!(
        actual_columns,
        vec![
            ("stream".to_string(), "smallint".to_string()),
            ("head_seq".to_string(), "bigint".to_string()),
            ("unanchored_count".to_string(), "bigint".to_string()),
            (
                "oldest_unanchored_at".to_string(),
                "timestamp with time zone".to_string()
            ),
        ]
    );

    let reloptions: Option<Vec<String>> = sqlx::query_scalar(
        "SELECT reloptions FROM pg_class \
         WHERE relname = 'metrics_stream_heads' AND relnamespace = 'public'::regnamespace",
    )
    .fetch_one(&admin_db_pool)
    .await
    .unwrap_or_else(|error| panic!("pg_class query failed: {error}"));
    let has_security_invoker = reloptions.unwrap_or_default().iter().any(|option| {
        let lower = option.to_ascii_lowercase();
        lower.contains("security_invoker=true") || lower.contains("security_invoker=on")
    });
    assert!(
        !has_security_invoker,
        "metrics_stream_heads must not enable security_invoker"
    );

    let occurred_at = Utc
        .with_ymd_and_hms(2026, 12, 20, 10, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("invalid timestamp"));
    let valid_to = Utc
        .with_ymd_and_hms(2026, 12, 21, 10, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("invalid valid_to timestamp"));
    let private_note = "wallet 0xdeadbeef1234567890abcdef1234567890abcdef \
                        tx 0x111122223333444455556666777788889999aaaabbbbccccddddeeeeffff0000 \
                        key sk_test_fake_secret_99999 path C:\\Users\\FakeOwner\\secret.md";
    sqlx::query(
        "INSERT INTO events ( \
            seq, event_id, type, occurred_at, recorded_at, asset, quantity, price_usd, \
            amount_usd, fee_usd, source, note, hash_version, salt, leaf_hash, chain_hash \
         ) VALUES ( \
            1, $1, 'FIAT_BUY', $2, $2, 'ZZZPRIV', 100.00000000, 9876.54320000, \
            987654.32000000, 0.00000000, 'manual', $3, 2, \
            decode(repeat('aa', 32), 'hex'), decode(repeat('bb', 32), 'hex'), decode(repeat('cc', 32), 'hex') \
         )",
    )
    .bind(Uuid::new_v4())
    .bind(occurred_at)
    .bind(private_note)
    .execute(&admin_db_pool)
    .await
    .unwrap_or_else(|error| panic!("insert synthetic event failed: {error}"));

    let model_run_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO model_runs ( \
            run_id, task, model, asset, horizon_days, params, data_snapshot, git_commit, metrics, champion \
         ) VALUES ( \
            $1, 'volatility', 'ewma', 'ZZZPRIV', 1, '{}'::jsonb, decode(repeat('11', 32), 'hex'), \
            'abc1234', '{}'::jsonb, TRUE \
         )",
    )
    .bind(model_run_id)
    .execute(&admin_db_pool)
    .await
    .unwrap_or_else(|error| panic!("insert synthetic model_run failed: {error}"));

    sqlx::query(
        "INSERT INTO forecasts ( \
            seq, forecast_id, created_at, model_run_id, asset, target, value, \
            valid_from, valid_to, hash_version, salt, leaf_hash, chain_hash \
         ) VALUES ( \
            1, $1, $2, $3, 'ZZZPRIV', 'variance', '0.040000000000', \
            $2, $4, 1, \
            decode(repeat('dd', 32), 'hex'), decode(repeat('ee', 32), 'hex'), decode(repeat('ff', 32), 'hex') \
         )",
    )
    .bind(Uuid::new_v4())
    .bind(occurred_at)
    .bind(model_run_id)
    .bind(valid_to)
    .execute(&admin_db_pool)
    .await
    .unwrap_or_else(|error| panic!("insert synthetic forecast failed: {error}"));

    sqlx::query(
        "INSERT INTO experiment_records ( \
            seq, record_id, created_at, experiment_id, kind, protocol_hash, testset_hash, \
            git_commit, note, hash_version, salt, leaf_hash, chain_hash \
         ) VALUES ( \
            1, $1, $2, 'private-exp-alpha', 'preregistration', \
            decode(repeat('12', 32), 'hex'), decode(repeat('34', 32), 'hex'), \
            'abc1234', $3, 1, \
            decode(repeat('56', 32), 'hex'), decode(repeat('78', 32), 'hex'), decode(repeat('9a', 32), 'hex') \
         )",
    )
    .bind(Uuid::new_v4())
    .bind(occurred_at)
    .bind(private_note)
    .execute(&admin_db_pool)
    .await
    .unwrap_or_else(|error| panic!("insert synthetic experiment_record failed: {error}"));

    for (stream_number, status_text) in [(0i16, "FAILED"), (1i16, "PENDING"), (2i16, "FAILED")] {
        sqlx::query(
            "INSERT INTO anchors ( \
                stream, batch_id, from_seq, to_seq, merkle_root, head_hash, chain_id, contract, status, error \
             ) VALUES ( \
                $1, 1, 1, 1, decode(repeat('11', 32), 'hex'), decode(repeat('22', 32), 'hex'), \
                998, '0x1111111111111111111111111111111111111111', $2::anchor_status, 'synthetic error' \
             )",
        )
        .bind(stream_number)
        .bind(status_text)
        .execute(&admin_db_pool)
        .await
        .unwrap_or_else(|error| panic!("insert non-confirmed anchor failed: {error}"));
    }

    exercise_metrics_view_privacy(metrics_pool).await;
}

#[tokio::test]
async fn metrics_stream_heads_view_exposes_only_safe_columns_and_zero_private_data() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let metrics_role = format!("ledger_met_priv_{}", Uuid::new_v4().simple());
    let metrics_pool = connect_as_metrics_role(&database, &metrics_role).await;
    let outcome = tokio::spawn(populate_and_verify_metrics_view_privacy(
        database.pool.clone(),
        metrics_pool,
    ))
    .await;

    let admin_pool = database.admin_pool.clone();
    database.drop_database().await;
    sqlx::query(AssertSqlSafe(format!("DROP ROLE \"{metrics_role}\"")))
        .execute(&admin_pool)
        .await
        .unwrap_or_else(|error| panic!("DROP ROLE failed: {error}"));
    if let Err(error) = outcome {
        std::panic::resume_unwind(error.into_panic());
    }
}

#[test]
fn metrics_roles_grants_and_view_sql_enforce_least_privilege_statically() {
    assert!(METRICS_ROLES_SQL.contains("\\set ON_ERROR_STOP on"));
    for required_attribute in [
        "LOGIN",
        "NOSUPERUSER",
        "NOCREATEDB",
        "NOCREATEROLE",
        "NOINHERIT",
        "PASSWORD :'metrics_password'",
    ] {
        assert!(
            METRICS_ROLES_SQL.contains(required_attribute),
            "infra/metrics-roles.sql missing {required_attribute}"
        );
    }

    assert!(METRICS_GRANTS_SQL.contains("\\set ON_ERROR_STOP on"));
    assert!(METRICS_GRANTS_SQL.contains("GRANT SELECT ON TABLE anchors TO :\"metrics_role\";"));
    assert!(METRICS_GRANTS_SQL
        .contains("GRANT SELECT ON TABLE metrics_stream_heads TO :\"metrics_role\";"));

    let grant_lines: Vec<&str> = METRICS_GRANTS_SQL
        .lines()
        .map(str::trim)
        .filter(|line| line.to_ascii_uppercase().starts_with("GRANT "))
        .collect();
    assert_eq!(
        grant_lines.len(),
        4,
        "infra/metrics-grants.sql must contain exactly 4 GRANT statements"
    );

    let upper_grants = METRICS_GRANTS_SQL.to_ascii_uppercase();
    for forbidden_privilege in [
        "INSERT",
        "UPDATE",
        "DELETE",
        "TRUNCATE",
        "REFERENCES",
        "TRIGGER",
        "CREATE",
        "SUPERUSER",
        "ALL PRIVILEGES",
    ] {
        assert!(
            !upper_grants.contains(forbidden_privilege),
            "infra/metrics-grants.sql must not grant {forbidden_privilege}"
        );
    }

    for private_table in [
        "events",
        "forecasts",
        "experiment_records",
        "settings",
        "proposals",
        "llm_calls",
        "exchange_fills",
        "exchange_balance_snapshots",
        "anchor_settings",
        "prices_1h",
        "rag_documents",
        "rag_chunks",
    ] {
        assert!(
            !METRICS_GRANTS_SQL.contains(private_table),
            "infra/metrics-grants.sql must not reference {private_table}"
        );
    }

    let lower_view = METRICS_VIEW_SQL.to_ascii_lowercase();
    assert!(
        !lower_view.contains("security_invoker"),
        "0023_metrics_views.sql must not enable security_invoker"
    );
    for private_column in [
        "amount_usd",
        "price_usd",
        "quantity",
        "fee_usd",
        "asset",
        "to_asset",
        "note",
        "salt",
        "leaf_hash",
        "chain_hash",
        "protocol_hash",
    ] {
        assert!(
            !contains_word_case_insensitive(&lower_view, private_column),
            "0023_metrics_views.sql must not reference private column {private_column}"
        );
    }
}

#[test]
fn compose_and_observability_infra_enforce_loopback_digests_hardening_and_zero_secrets() {
    let mut in_ports = false;
    let mut ports_indent = 0usize;
    let mut port_mappings = Vec::new();
    for (line_index, line) in COMPOSE_YAML.lines().enumerate() {
        let trimmed = line.trim();
        let indent = line.len() - line.trim_start().len();
        if in_ports && !trimmed.is_empty() && indent <= ports_indent {
            in_ports = false;
        }
        if trimmed == "ports:" {
            in_ports = true;
            ports_indent = indent;
            continue;
        }
        if in_ports && trimmed.starts_with('-') {
            let mapping = trimmed
                .trim_start_matches('-')
                .trim()
                .trim_matches('"')
                .trim_matches('\'');
            assert!(
                mapping.starts_with("127.0.0.1:"),
                "infra/compose.yaml:{} exposes non-loopback port mapping: {mapping}",
                line_index + 1
            );
            assert!(
                !mapping.contains("9101") && !mapping.contains("9102"),
                "infra/compose.yaml:{} must not publish internal metrics port: {mapping}",
                line_index + 1
            );
            port_mappings.push(mapping.to_string());
        }
    }
    assert!(
        port_mappings
            .iter()
            .any(|mapping| mapping.contains("PROMETHEUS_PORT:-9090")),
        "prometheus loopback port mapping missing"
    );
    assert!(
        port_mappings
            .iter()
            .any(|mapping| mapping.contains("GRAFANA_PORT:-3000")),
        "grafana loopback port mapping missing"
    );

    let metrics_anchor_block = extract_service_block(COMPOSE_YAML, "metrics-anchor");
    let prometheus_block = extract_service_block(COMPOSE_YAML, "prometheus");
    let grafana_block = extract_service_block(COMPOSE_YAML, "grafana");
    let forecast_block = extract_service_block(COMPOSE_YAML, "ml-forecast");

    assert!(
        !metrics_anchor_block.contains("ports:"),
        "metrics-anchor must not publish ports"
    );
    assert!(
        !metrics_anchor_block.contains("volumes:"),
        "metrics-anchor must not mount volumes"
    );
    assert!(
        !forecast_block.contains("ports:"),
        "ml-forecast must not publish ports"
    );

    for (service_name, block) in [
        ("metrics-anchor", &metrics_anchor_block),
        ("prometheus", &prometheus_block),
        ("grafana", &grafana_block),
        ("ml-forecast", &forecast_block),
    ] {
        assert!(
            block.contains("cap_drop: [ALL]"),
            "{service_name} must drop all Linux capabilities"
        );
        assert!(
            block.contains("no-new-privileges:true"),
            "{service_name} must set no-new-privileges:true"
        );
        assert!(
            block.contains("mem_limit:"),
            "{service_name} must declare mem_limit"
        );
        assert!(
            !block.contains("privileged:"),
            "{service_name} must never enable privileged mode"
        );
        assert!(
            !block.contains("network_mode: host")
                && !block.contains("pid: host")
                && !block.contains("/var/run/docker.sock")
                && !block.contains(":/knowledge"),
            "{service_name} must not expose host namespaces, docker socket, or /knowledge"
        );
        assert!(
            !block.contains(":latest"),
            "{service_name} must not use mutable :latest image tag"
        );
    }

    for (service_name, block) in [
        ("prometheus", &prometheus_block),
        ("grafana", &grafana_block),
    ] {
        let image_line = block
            .lines()
            .map(str::trim)
            .find(|line| line.starts_with("image:"))
            .unwrap_or_else(|| panic!("{service_name} missing image line"));
        let digest = image_line
            .split_once("@sha256:")
            .map(|(_, hash)| hash.trim())
            .unwrap_or("");
        assert!(
            digest.len() == 64
                && digest
                    .chars()
                    .all(|character| character.is_ascii_hexdigit()),
            "{service_name} image must be pinned to a 64-hex sha256 digest: {image_line}"
        );
    }

    assert!(
        prometheus_block.contains("/etc/prometheus/prometheus.yml:ro"),
        "prometheus config must be mounted read-only"
    );
    assert!(
        !prometheus_block.contains("enable-admin-api")
            && !prometheus_block.contains("enable-lifecycle"),
        "prometheus must not enable admin API or lifecycle endpoints"
    );

    assert!(
        grafana_block.contains("/etc/grafana/provisioning:ro")
            && grafana_block.contains("/etc/grafana/dashboards:ro"),
        "grafana provisioning and dashboards must be mounted read-only"
    );
    assert!(
        grafana_block.contains("GF_USERS_ALLOW_SIGN_UP: \"false\"")
            && grafana_block.contains("GF_ANALYTICS_REPORTING_ENABLED: \"false\"")
            && grafana_block.contains("GF_ANALYTICS_CHECK_FOR_UPDATES: \"false\"")
            && grafana_block.contains("GF_ANALYTICS_CHECK_FOR_PLUGIN_UPDATES: \"false\"")
            && grafana_block.contains("GF_NEWS_NEWS_FEED_ENABLED: \"false\"")
            && grafana_block.contains("GF_PLUGINS_PREINSTALL_DISABLED: \"true\""),
        "grafana hardening flags missing"
    );
    assert!(
        !grafana_block.contains("GF_AUTH_ANONYMOUS_ENABLED: \"true\""),
        "grafana must never enable anonymous access"
    );

    for (service_name, block) in [
        ("metrics-anchor", &metrics_anchor_block),
        ("grafana", &grafana_block),
    ] {
        assert!(
            !block.contains("set -x") && !block.contains("set -o xtrace"),
            "{service_name} entrypoint must never enable shell xtrace"
        );
        for line in block.lines().map(str::trim) {
            if line.starts_with("echo ") || line.starts_with("printf ") {
                assert!(
                    !line.contains("$PGPASSWORD")
                        && !line.contains("$GF_SECURITY_ADMIN_PASSWORD")
                        && !line.contains("$DISCORD_WEBHOOK_URL"),
                    "{service_name} entrypoint must never print secret values: {line}"
                );
            }
        }
    }

    for empty_secret_var in [
        "METRICS_POSTGRES_PASSWORD=",
        "GRAFANA_ADMIN_PASSWORD=",
        "DISCORD_WEBHOOK_URL=",
        "ML_POSTGRES_PASSWORD=",
        "ML_GEMINI_API_KEY=",
        "POSTGRES_RUNTIME_PASSWORD=",
    ] {
        assert!(
            ENV_EXAMPLE
                .lines()
                .any(|line| line.trim() == empty_secret_var),
            "infra/.env.example must keep {empty_secret_var} empty"
        );
    }

    assert!(
        GRAFANA_CONTACT_POINTS_YML.contains("url: ${DISCORD_WEBHOOK_URL}"),
        "contact-points.yml must read webhook from DISCORD_WEBHOOK_URL env var"
    );
    assert!(
        GRAFANA_DATASOURCE_YML.contains("editable: false")
            && GRAFANA_DATASOURCE_YML.contains("url: http://prometheus:9090"),
        "grafana prometheus datasource must be non-editable and internal-only"
    );
    assert!(
        GRAFANA_DASHBOARDS_YML.contains("disableDeletion: true")
            && GRAFANA_DASHBOARDS_YML.contains("allowUiUpdates: false"),
        "grafana dashboard provider must lock dashboards"
    );
    assert!(
        PROMETHEUS_YML.contains("ml-worker:8765")
            && PROMETHEUS_YML.contains("ml-forecast:9101")
            && PROMETHEUS_YML.contains("metrics-anchor:9102")
            && !PROMETHEUS_YML.contains("host.docker.internal")
            && !PROMETHEUS_YML.contains("basic_auth")
            && !PROMETHEUS_YML.contains("bearer_token"),
        "prometheus.yml must only scrape internal Docker targets without embedded secrets"
    );

    let infra_files = [
        ("infra/compose.yaml", COMPOSE_YAML),
        ("infra/.env.example", ENV_EXAMPLE),
        ("infra/metrics-roles.sql", METRICS_ROLES_SQL),
        ("infra/metrics-grants.sql", METRICS_GRANTS_SQL),
        ("prometheus.yml", PROMETHEUS_YML),
        ("datasources/prometheus.yml", GRAFANA_DATASOURCE_YML),
        ("dashboards/dashboards.yml", GRAFANA_DASHBOARDS_YML),
        ("alerting/contact-points.yml", GRAFANA_CONTACT_POINTS_YML),
        ("alerting/policies.yml", GRAFANA_POLICIES_YML),
        ("alerting/rules.yml", GRAFANA_RULES_YML),
        ("dashboards/zenith-overview.json", GRAFANA_OVERVIEW_JSON),
    ];
    let forbidden_secret_patterns = [
        "discord.com/api/webhooks/",
        "discordapp.com/api/webhooks/",
        "ghp_",
        "github_pat_",
        "AIzaSy",
        "BEGIN PRIVATE KEY",
        "BEGIN RSA PRIVATE KEY",
    ];
    for (file_label, content) in infra_files {
        for pattern in forbidden_secret_patterns {
            assert!(
                !content.contains(pattern),
                "{file_label} contains forbidden secret pattern: {pattern}"
            );
        }
    }
}

#[test]
fn observability_dashboards_and_alerts_enforce_privacy_and_low_cardinality_labels() {
    let dashboard: Value = serde_json::from_str(GRAFANA_OVERVIEW_JSON)
        .unwrap_or_else(|error| panic!("zenith-overview.json is not valid JSON: {error}"));
    assert_eq!(dashboard.get("editable"), Some(&Value::Bool(false)));

    let mut expressions = Vec::new();
    let mut legend_templates = Vec::new();
    let panels = dashboard
        .get("panels")
        .and_then(Value::as_array)
        .unwrap_or_else(|| panic!("zenith-overview.json missing panels array"));
    for panel in panels {
        if let Some(targets) = panel.get("targets").and_then(Value::as_array) {
            for target in targets {
                if let Some(expr) = target.get("expr").and_then(Value::as_str) {
                    expressions.push(expr.to_string());
                }
                if let Some(legend) = target.get("legendFormat").and_then(Value::as_str) {
                    legend_templates.push(legend.to_string());
                }
            }
        }
    }
    for line in GRAFANA_RULES_YML.lines().map(str::trim) {
        if let Some(raw_expr) = line.strip_prefix("expr:") {
            expressions.push(raw_expr.trim().trim_matches('"').to_string());
        }
    }
    assert!(!expressions.is_empty());

    let allowed_legend_labels: BTreeSet<&str> = [
        "outcome", "horizon", "phase", "status", "reason", "handler", "cached", "role", "stream",
    ]
    .into_iter()
    .collect();
    for legend in &legend_templates {
        let mut remainder = legend.as_str();
        while let Some(open_index) = remainder.find("{{") {
            let after_open = &remainder[open_index + 2..];
            let close_index = after_open
                .find("}}")
                .unwrap_or_else(|| panic!("unclosed template in legendFormat: {legend}"));
            let label_name = after_open[..close_index].trim();
            assert!(
                allowed_legend_labels.contains(label_name),
                "unexpected or high-cardinality label in legendFormat: {label_name}"
            );
            remainder = &after_open[close_index + 2..];
        }
    }

    let forbidden_private_labels = [
        "asset",
        "symbol",
        "coin",
        "ticker",
        "query",
        "prompt",
        "wallet",
        "address",
        "tx_hash",
        "amount",
        "balance",
        "user",
        "error_message",
    ];
    for expression in &expressions {
        let lower_expr = expression.to_ascii_lowercase();
        for forbidden_label in forbidden_private_labels {
            assert!(
                !contains_word_case_insensitive(&lower_expr, forbidden_label),
                "PromQL expression references private or high-cardinality identifier {forbidden_label}: {expression}"
            );
        }
    }

    let combined_observability = [
        PROMETHEUS_YML,
        GRAFANA_DATASOURCE_YML,
        GRAFANA_DASHBOARDS_YML,
        GRAFANA_CONTACT_POINTS_YML,
        GRAFANA_POLICIES_YML,
        GRAFANA_RULES_YML,
        GRAFANA_OVERVIEW_JSON,
    ]
    .join("\n");
    let forbidden_observability_terms = observability_forbidden_terms();
    let observability_matches =
        find_matching_substrings(&combined_observability, &forbidden_observability_terms);
    assert!(
        observability_matches.is_empty(),
        "observability config contains forbidden terms: {observability_matches:?}"
    );
    for forbidden_term in &forbidden_observability_terms {
        let injected_sample = format!("dashboard label {forbidden_term} footer");
        let detected = find_matching_substrings(&injected_sample, &forbidden_observability_terms);
        assert!(
            detected.iter().any(|matched| matched == forbidden_term),
            "observability predicate failed to flag injected forbidden term"
        );
    }
}

#[test]
fn release_and_ci_workflows_pin_actions_enforce_minimal_permissions_and_block_expression_injection()
{
    assert_workflow_supply_chain_rules(".github/workflows/release.yml", RELEASE_WORKFLOW_YML);
    assert_workflow_supply_chain_rules(".github/workflows/ci.yml", CI_WORKFLOW_YML);

    let top_level_release = RELEASE_WORKFLOW_YML
        .split("\njobs:")
        .next()
        .unwrap_or(RELEASE_WORKFLOW_YML);
    assert!(
        top_level_release.contains("permissions:\n  contents: read")
            || top_level_release.contains("permissions:\r\n  contents: read"),
        "release.yml top-level permissions must be explicit contents: read"
    );
    assert!(
        !top_level_release.contains("contents: write")
            && !top_level_release.contains("id-token: write")
            && !top_level_release.contains("attestations: write"),
        "release.yml top-level permissions must remain read-only"
    );

    let build_job = extract_yaml_job_block(RELEASE_WORKFLOW_YML, "build");
    assert!(
        build_job.contains("contents: read"),
        "release.yml build job must declare contents: read"
    );
    assert!(
        !build_job.contains("contents: write")
            && !build_job.contains("id-token: write")
            && !build_job.contains("attestations: write"),
        "release.yml build job must never hold write or OIDC permissions"
    );

    let publish_job = extract_yaml_job_block(RELEASE_WORKFLOW_YML, "publish");
    assert!(
        publish_job.contains("contents: write")
            && publish_job.contains("id-token: write")
            && publish_job.contains("attestations: write"),
        "release.yml publish job missing required minimal release permissions"
    );
    assert!(
        !publish_job.contains("actions/checkout") && !publish_job.contains("cargo "),
        "release.yml publish job must not checkout or execute repository build code"
    );
    assert!(
        publish_job.contains("sha256sum --check --strict SHA256SUMS.txt"),
        "release.yml publish job must verify SHA256SUMS.txt strictly"
    );
    assert!(
        publish_job.contains("--draft") && publish_job.contains("--verify-tag"),
        "release.yml publish job must create draft releases with --verify-tag"
    );
}

#[test]
fn release_workflow_validates_tag_name_against_semver_allowlist_before_packaging() {
    let build_job = extract_yaml_job_block(RELEASE_WORKFLOW_YML, "build");
    let tag_guard_line = build_job.lines().position(|line| {
        let trimmed = line.trim();
        trimmed.contains("TAG")
            && trimmed.contains("=~")
            && trimmed.contains("^v[0-9]")
            && trimmed.contains("?$ ]]")
    });
    let package_line = build_job
        .lines()
        .position(|line| line.contains("Package the spec"));
    assert!(
        tag_guard_line.is_some(),
        "release.yml build job must validate TAG with an anchored (^...$) semver allowlist regex"
    );
    assert!(
        tag_guard_line < package_line,
        "release.yml build job must validate TAG before packaging the spec archive"
    );

    let publish_job = extract_yaml_job_block(RELEASE_WORKFLOW_YML, "publish");
    let publish_has_anchored_tag_guard = publish_job.lines().any(|line| {
        let trimmed = line.trim();
        trimmed.contains("TAG")
            && trimmed.contains("=~")
            && trimmed.contains("^v[0-9]")
            && trimmed.contains("?$ ]]")
    });
    assert!(
        publish_has_anchored_tag_guard,
        "release.yml publish job must also validate TAG with an anchored (^...$) semver regex"
    );
    assert!(
        !publish_job.contains("*.tar.gz"),
        "release.yml publish job must not glob *.tar.gz when attesting or creating the release"
    );
    assert!(
        publish_job.contains("needs.build.outputs.archive"),
        "release.yml publish job must pass the exact archive name from build outputs"
    );
}

#[test]
fn gitignore_blocks_sensitive_files_and_never_names_agent_files() {
    let entries: Vec<&str> = GITIGNORE_CONTENT
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect();

    for required_entry in [
        "target/",
        ".env",
        ".env.*",
        "!.env.example",
        "*.zbk",
        "*.md",
        "!README.md",
    ] {
        assert!(
            entries.contains(&required_entry),
            ".gitignore missing required entry: {required_entry}"
        );
    }

    let env_wildcard_index = entries
        .iter()
        .position(|entry| *entry == ".env.*")
        .unwrap_or_else(|| panic!(".env.* missing"));
    let env_example_index = entries
        .iter()
        .position(|entry| *entry == "!.env.example")
        .unwrap_or_else(|| panic!("!.env.example missing"));
    assert!(
        env_example_index > env_wildcard_index,
        "!.env.example must come after .env.*"
    );

    let md_wildcard_index = entries
        .iter()
        .position(|entry| *entry == "*.md")
        .unwrap_or_else(|| panic!("*.md missing"));
    let readme_index = entries
        .iter()
        .position(|entry| *entry == "!README.md")
        .unwrap_or_else(|| panic!("!README.md missing"));
    assert!(
        readme_index > md_wildcard_index,
        "!README.md must come after *.md"
    );

    let forbidden_agent_terms = gitignore_forbidden_agent_terms();
    let gitignore_matches = find_matching_substrings(GITIGNORE_CONTENT, &forbidden_agent_terms);
    assert!(
        gitignore_matches.is_empty(),
        ".gitignore must not name agent file or directory: {gitignore_matches:?}"
    );
    for forbidden_agent_term in &forbidden_agent_terms {
        let injected_gitignore = format!("target/\n{forbidden_agent_term}\n.env\n");
        let detected = find_matching_substrings(&injected_gitignore, &forbidden_agent_terms);
        assert!(
            detected
                .iter()
                .any(|matched| matched == forbidden_agent_term),
            ".gitignore predicate failed to flag injected agent term"
        );
    }
}

#[test]
fn readme_contains_zero_ai_tool_traces_local_paths_private_amounts_or_owned_coins() {
    let lower_readme = README_CONTENT.to_ascii_lowercase();

    let forbidden_tool_terms = readme_forbidden_tool_terms();
    let tool_matches = find_matching_words(README_CONTENT, &forbidden_tool_terms);
    assert!(
        tool_matches.is_empty(),
        "README.md mentions forbidden AI tool or ADE: {tool_matches:?}"
    );
    for forbidden_tool_term in &forbidden_tool_terms {
        let injected_readme = format!(
            "Built with {} during local verification.\n",
            forbidden_tool_term.to_ascii_uppercase()
        );
        let detected = find_matching_words(&injected_readme, &forbidden_tool_terms);
        assert!(
            detected
                .iter()
                .any(|matched| matched == forbidden_tool_term),
            "README tool predicate failed to flag injected forbidden tool term"
        );
    }

    let unapproved_provider_lines = find_unapproved_provider_lines(README_CONTENT);
    assert!(
        unapproved_provider_lines.is_empty(),
        "README.md mentions restricted LLM provider outside product API context on lines: {unapproved_provider_lines:?}"
    );
    let provider_term = decode_base64_utf8("Z2VtaW5p");
    let injected_provider_readme = format!(
        "Uses adapter-gemini for inference.\nAuthored with {provider_term} coding assistant.\n"
    );
    assert_eq!(
        find_unapproved_provider_lines(&injected_provider_readme),
        vec![2],
        "README provider predicate failed to flag non-product mention"
    );

    let forbidden_local_markers = readme_forbidden_local_markers();
    let local_marker_matches = find_matching_substrings(README_CONTENT, &forbidden_local_markers);
    assert!(
        local_marker_matches.is_empty(),
        "README.md leaks local path, identity, or secret marker: {local_marker_matches:?}"
    );
    for forbidden_local_marker in &forbidden_local_markers {
        let injected_readme = format!("local reference {forbidden_local_marker} end\n");
        let detected = find_matching_substrings(&injected_readme, &forbidden_local_markers);
        assert!(
            detected
                .iter()
                .any(|matched| matched == forbidden_local_marker),
            "README local marker predicate failed to flag injected marker"
        );
    }

    let bytes = README_CONTENT.as_bytes();
    for index in 0..bytes.len().saturating_sub(1) {
        if bytes[index] == b'$' && bytes[index + 1].is_ascii_digit() {
            panic!("README.md contains a dollar amount near byte offset {index}");
        }
    }

    for coin_ticker in [
        "btc", "eth", "sol", "sui", "uni", "tao", "wld", "xvs", "bnb", "xrp", "ada", "doge",
        "avax", "arb", "link",
    ] {
        assert!(
            !contains_word_case_insensitive(&lower_readme, coin_ticker),
            "README.md mentions coin ticker {coin_ticker}"
        );
    }
}
