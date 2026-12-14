mod common;

use std::process::{Command, Stdio};
use std::str::FromStr;

use adapter_postgres::PostgresLedgerStore;
use chrono::{TimeZone, Utc};
use common::{connect_as_runtime_role, TestDatabase};
use ledger_app::{
    record_event, AccountScope, CachedLedgerStore, EventDraft, ExchangeFill, ExchangeFillStore,
    ExchangeId, FillKind, InMemoryCategoryStore, InMemoryLedgerStore, InMemoryPriceStore,
    InMemoryReconciliationStore, InMemorySettingsStore, IngestChannel, KnowledgeChunk,
    KnowledgeDocType, KnowledgeError, KnowledgeQuery, KnowledgeResult, KnowledgeSearch,
    KnowledgeStatus, NoKnowledgeSearch, OsSaltSource, ProposalSource, SystemClock,
    ToolCapabilities, ToolDispatcher, TradeSide,
};
use ledger_core::EventType;
use ledger_mcp::{
    serve, ConnectionSettings, Options, FORBIDDEN_TOOLS, INVALID_PARAMS, INVALID_REQUEST,
    MAX_LINE_BYTES, METHOD_NOT_FOUND, PARSE_ERROR, SERVER_NAME,
};
use rust_decimal::Decimal;
use serde_json::{json, Value};

const INITIALIZE: &str = r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"test","version":"1"}}}"#;
const INITIALIZED: &str = r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#;
const LIST: &str = r#"{"jsonrpc":"2.0","id":2,"method":"tools/list"}"#;

struct Memory {
    ledger: InMemoryLedgerStore,
    prices: InMemoryPriceStore,
    settings: InMemorySettingsStore,
    categories: InMemoryCategoryStore,
    reconciliation: InMemoryReconciliationStore,
}

impl Memory {
    fn new() -> Self {
        Self {
            ledger: InMemoryLedgerStore::default(),
            prices: InMemoryPriceStore::default(),
            settings: InMemorySettingsStore::default(),
            categories: InMemoryCategoryStore::default(),
            reconciliation: InMemoryReconciliationStore::default(),
        }
    }

    async fn run(&self, capabilities: ToolCapabilities, input: &str) -> Vec<Value> {
        self.run_with_knowledge(&NoKnowledgeSearch, capabilities, input)
            .await
    }

    async fn run_with_knowledge<K: KnowledgeSearch>(
        &self,
        knowledge: &K,
        capabilities: ToolCapabilities,
        input: &str,
    ) -> Vec<Value> {
        let dispatcher = ToolDispatcher {
            ledger: &self.ledger,
            prices: &self.prices,
            settings: &self.settings,
            categories: &self.categories,
            proposals: &self.ledger,
            clock: &SystemClock,
            reconciliation: &self.reconciliation,
            knowledge,
            capabilities,
            proposal_source: ProposalSource::Mcp,
        };
        run_raw(&dispatcher, input.as_bytes()).await
    }
}

async fn run_raw<L, P, S, G, R, C, X, K>(
    dispatcher: &ToolDispatcher<'_, L, P, S, G, R, C, X, K>,
    input: &[u8],
) -> Vec<Value>
where
    L: ledger_app::LedgerStore + ledger_app::LedgerReader,
    P: ledger_app::PriceStore,
    S: ledger_app::SettingsStore,
    G: ledger_app::CategoryStore,
    R: ledger_app::ProposalStore,
    C: ledger_app::Clock,
    X: ledger_app::ExchangeFillStore + ledger_app::ReconciliationResolutionStore,
    K: KnowledgeSearch,
{
    let mut output = Vec::new();
    serve(input, &mut output, dispatcher)
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    let text = String::from_utf8(output).unwrap_or_else(|error| panic!("{error:?}"));
    assert!(text.is_empty() || text.ends_with('\n'));
    text.lines()
        .map(|line| {
            let frame: Value = serde_json::from_str(line)
                .unwrap_or_else(|error| panic!("stdout bukan JSON: {line:?} {error}"));
            assert_eq!(frame["jsonrpc"], "2.0", "{frame}");
            assert!(frame.get("id").is_some(), "{frame}");
            assert!(
                frame.get("result").is_some() != frame.get("error").is_some(),
                "{frame}"
            );
            frame
        })
        .collect()
}

fn lines(parts: &[&str]) -> String {
    parts.iter().map(|part| format!("{part}\n")).collect()
}

fn call(id: u64, name: &str, arguments: Value) -> String {
    json!({ "jsonrpc": "2.0", "id": id, "method": "tools/call",
        "params": { "name": name, "arguments": arguments } })
    .to_string()
}

fn tool_names(frame: &Value) -> Vec<String> {
    frame["result"]["tools"]
        .as_array()
        .unwrap_or_else(|| panic!("tools bukan array: {frame}"))
        .iter()
        .map(|tool| tool["name"].as_str().unwrap_or_default().to_string())
        .collect()
}

fn error_code(frame: &Value) -> i64 {
    frame["error"]["code"]
        .as_i64()
        .unwrap_or_else(|| panic!("bukan error: {frame}"))
}

fn tool_payload(frame: &Value) -> Value {
    let text = frame["result"]["content"][0]["text"]
        .as_str()
        .unwrap_or_else(|| panic!("konten bukan teks: {frame}"));
    serde_json::from_str(text).unwrap_or_else(|error| panic!("{error:?}"))
}

fn draft(
    event_type: EventType,
    asset: Option<&str>,
    quantity: Option<&str>,
    price: Option<&str>,
    amount: &str,
    day: u32,
) -> EventDraft {
    let decimal = |text: &str| Decimal::from_str(text).unwrap_or_else(|error| panic!("{error}"));
    EventDraft {
        event_type,
        asset: asset.map(str::to_string),
        quantity: quantity.map(decimal),
        price_usd: price.map(decimal),
        amount_usd: decimal(amount),
        fee_usd: Decimal::ZERO,
        note: None,
        reverses_seq: None,
        occurred_at: Utc
            .with_ymd_and_hms(2026, 7, day, 9, 0, 0)
            .single()
            .unwrap_or_else(|| panic!("tanggal tidak sah")),
        source: "manual".to_string(),
        to_asset: None,
        to_quantity: None,
    }
}

#[tokio::test]
async fn the_handshake_lists_exactly_the_eight_tools_with_annotations() {
    let memory = Memory::new();
    let frames = memory
        .run(
            ToolCapabilities::full(),
            &lines(&[INITIALIZE, INITIALIZED, LIST]),
        )
        .await;

    assert_eq!(frames.len(), 2);
    let initialized = &frames[0]["result"];
    assert_eq!(frames[0]["id"], 1);
    assert_eq!(initialized["protocolVersion"], "2025-06-18");
    assert_eq!(initialized["serverInfo"]["name"], SERVER_NAME);
    assert_eq!(
        initialized["serverInfo"]["version"],
        env!("CARGO_PKG_VERSION")
    );
    assert!(initialized["capabilities"]["tools"].is_object());

    assert_eq!(frames[1]["id"], 2);
    assert_eq!(
        tool_names(&frames[1]),
        vec![
            "get_positions",
            "get_summary",
            "get_risk_report",
            "get_events",
            "simulate_rebalance",
            "propose_events",
            "get_reconciliation_diff",
            "search_knowledge"
        ]
    );
    for tool in frames[1]["result"]["tools"]
        .as_array()
        .unwrap_or_else(|| panic!("nilai kosong"))
    {
        let writes = tool["name"] == "propose_events";
        assert_eq!(tool["inputSchema"]["type"], "object");
        assert!(tool["description"]
            .as_str()
            .is_some_and(|text| !text.is_empty()));
        let annotations = &tool["annotations"];
        assert_eq!(annotations["readOnlyHint"], !writes, "{tool}");
        assert_eq!(annotations["destructiveHint"], false, "{tool}");
        assert_eq!(annotations["idempotentHint"], !writes, "{tool}");
        assert_eq!(annotations["openWorldHint"], false, "{tool}");
    }
}

#[tokio::test]
async fn an_unknown_protocol_version_gets_the_server_version() {
    let memory = Memory::new();
    let request = r#"{"jsonrpc":"2.0","id":"a","method":"initialize","params":{"protocolVersion":"1999-01-01","capabilities":{}}}"#;
    let frames = memory
        .run(ToolCapabilities::full(), &lines(&[request]))
        .await;

    assert_eq!(frames[0]["id"], "a");
    assert!(frames[0]["result"]["protocolVersion"]
        .as_str()
        .is_some_and(|version| version != "1999-01-01"));
}

#[tokio::test]
async fn read_only_mode_hides_and_refuses_propose_events() {
    let memory = Memory::new();
    let propose = call(
        3,
        "propose_events",
        json!({ "rationale": "x", "drafts": [{ "event_type": "DEPOSIT", "amount_usd": "10",
            "occurred_at": "2026-07-01T00:00:00Z" }] }),
    );
    let frames = memory
        .run(
            ToolCapabilities::read_only(),
            &lines(&[INITIALIZE, LIST, &propose]),
        )
        .await;

    let names = tool_names(&frames[1]);
    assert_eq!(names.len(), 7);
    assert!(names.iter().any(|name| name == "get_reconciliation_diff"));
    assert!(names.iter().any(|name| name == "search_knowledge"));
    assert!(!names.iter().any(|name| name == "propose_events"));
    assert_eq!(frames[2]["id"], 3);
    assert_eq!(error_code(&frames[2]), INVALID_PARAMS);
    let pending = ledger_app::ProposalStore::count_pending_batches(&memory.ledger)
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    assert_eq!(pending, 0);
}

#[tokio::test]
async fn forbidden_tools_are_never_listed_and_always_refused() {
    let memory = Memory::new();
    let mut input = vec![LIST.to_string()];
    for (index, name) in FORBIDDEN_TOOLS.iter().enumerate() {
        input.push(call(10 + index as u64, name, json!({})));
    }
    let frames = memory
        .run(
            ToolCapabilities::full(),
            &lines(&input.iter().map(String::as_str).collect::<Vec<_>>()),
        )
        .await;

    assert_eq!(
        FORBIDDEN_TOOLS,
        [
            "approve_proposal_batch",
            "record_event",
            "reverse_event",
            "update_settings",
            "reset_demo_data",
            "restore_ledger",
            "sync_exchange",
            "save_exchange_credentials",
            "delete_exchange_credentials",
            "import_exchange_statement_csv",
            "resolve_reconciliation_finding",
            "unresolve_reconciliation_finding"
        ]
    );
    let names = tool_names(&frames[0]);
    for name in FORBIDDEN_TOOLS {
        assert!(!names.iter().any(|listed| listed == name));
    }
    assert_eq!(frames.len(), 1 + FORBIDDEN_TOOLS.len());
    for frame in &frames[1..] {
        assert_eq!(error_code(frame), INVALID_PARAMS, "{frame}");
    }
}

#[tokio::test]
async fn malformed_and_invalid_frames_get_json_rpc_errors_and_the_server_keeps_going() {
    let memory = Memory::new();
    let frames = memory
        .run(
            ToolCapabilities::full(),
            &lines(&[
                "{not json",
                r#"[{"jsonrpc":"2.0","id":1,"method":"ping"}]"#,
                r#"{"id":2,"method":"ping"}"#,
                r#"{"jsonrpc":"2.0","id":3}"#,
                r#"{"jsonrpc":"2.0","id":{"x":1},"method":"ping"}"#,
                r#"{"jsonrpc":"2.0","id":4,"method":"resources/list"}"#,
                r#"{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"arguments":{}}}"#,
                r#"{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"get_summary","arguments":[1]}}"#,
                r#"{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":1}}"#,
                "",
                "   ",
                r#"{"jsonrpc":"2.0","id":7,"method":"ping"}"#,
            ]),
        )
        .await;

    let codes: Vec<(Value, i64)> = frames[..8]
        .iter()
        .map(|frame| (frame["id"].clone(), error_code(frame)))
        .collect();
    assert_eq!(
        codes,
        vec![
            (Value::Null, PARSE_ERROR),
            (Value::Null, INVALID_REQUEST),
            (json!(2), INVALID_REQUEST),
            (json!(3), INVALID_REQUEST),
            (Value::Null, INVALID_REQUEST),
            (json!(4), METHOD_NOT_FOUND),
            (json!(5), INVALID_PARAMS),
            (json!(6), INVALID_PARAMS),
        ]
    );
    assert_eq!(frames.len(), 9);
    assert_eq!(
        frames[8],
        json!({ "jsonrpc": "2.0", "id": 7, "result": {} })
    );
}

#[tokio::test]
async fn an_oversized_line_is_refused_without_stopping_the_server() {
    let memory = Memory::new();
    let oversized = format!(
        r#"{{"jsonrpc":"2.0","id":1,"method":"ping","params":{{"pad":"{}"}}}}"#,
        "x".repeat(MAX_LINE_BYTES)
    );
    let frames = memory
        .run(
            ToolCapabilities::full(),
            &lines(&[&oversized, r#"{"jsonrpc":"2.0","id":2,"method":"ping"}"#]),
        )
        .await;

    assert_eq!(frames.len(), 2);
    assert_eq!(frames[0]["id"], Value::Null);
    assert_eq!(error_code(&frames[0]), INVALID_REQUEST);
    assert_eq!(frames[1]["id"], 2);
}

#[tokio::test]
async fn end_of_input_stops_cleanly_even_without_a_final_newline() {
    let memory = Memory::new();
    let frames = memory
        .run(
            ToolCapabilities::full(),
            r#"{"jsonrpc":"2.0","id":9,"method":"ping"}"#,
        )
        .await;
    assert_eq!(frames.len(), 1);

    let empty = memory.run(ToolCapabilities::full(), "").await;
    assert!(empty.is_empty());
}

#[tokio::test]
async fn business_errors_come_back_as_tool_errors() {
    let memory = Memory::new();
    let frames = memory
        .run(
            ToolCapabilities::full(),
            &lines(&[&call(1, "get_risk_report", json!({ "window": "5y" }))]),
        )
        .await;

    let result = &frames[0]["result"];
    assert_eq!(result["isError"], true);
    assert_eq!(result["content"][0]["type"], "text");
    assert!(result["content"][0]["text"]
        .as_str()
        .is_some_and(|text| !text.is_empty()));
}

#[tokio::test]
async fn tools_run_against_postgres_and_propose_only_writes_proposals() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let seed = PostgresLedgerStore::from_pool(database.pool.clone());
    for event in [
        draft(EventType::Deposit, None, None, None, "1000", 1),
        draft(
            EventType::Buy,
            Some("ABC"),
            Some("2"),
            Some("100"),
            "200",
            2,
        ),
    ] {
        record_event(&seed, &SystemClock, &OsSaltSource, event)
            .await
            .unwrap_or_else(|error| panic!("{error:?}"));
    }
    let role = format!("ledger_mcp_runtime_{}", uuid::Uuid::new_v4().simple());
    let runtime_pool = connect_as_runtime_role(&database, &role).await;
    let store = CachedLedgerStore::new(PostgresLedgerStore::from_pool(runtime_pool));
    let dispatcher = ToolDispatcher {
        ledger: &store,
        prices: &store,
        settings: &store,
        categories: &store,
        proposals: &store,
        clock: &SystemClock,
        reconciliation: &store,
        knowledge: &NoKnowledgeSearch,
        capabilities: ToolCapabilities::full(),
        proposal_source: ProposalSource::Mcp,
    };
    let input = lines(&[
        INITIALIZE,
        INITIALIZED,
        &call(2, "get_summary", json!({})),
        &call(3, "get_positions", json!({})),
        &call(
            4,
            "simulate_rebalance",
            json!({ "mode": "target_override", "target_weights": { "ABC": "0.5" } }),
        ),
        &call(
            5,
            "propose_events",
            json!({ "rationale": "tambah ABC", "drafts": [{
                "event_type": "BUY", "asset": "ABC", "quantity": "1", "price_usd": "100",
                "occurred_at": "2026-07-03T09:00:00Z" }] }),
        ),
    ]);

    let frames = run_raw(&dispatcher, input.as_bytes()).await;

    assert_eq!(frames.len(), 5);
    for frame in &frames[1..] {
        assert_eq!(frame["result"]["isError"], false, "{frame}");
    }
    let summary = tool_payload(&frames[1]);
    assert_eq!(summary["cash_usd"], "800");
    assert_eq!(summary["event_count"], 2);
    let positions = tool_payload(&frames[2]);
    assert_eq!(positions["positions"][0]["asset"], "ABC");
    assert_eq!(positions["positions"][0]["quantity"], "2");
    assert!(tool_payload(&frames[3]).is_object());
    assert_eq!(
        frames[1]["result"]["structuredContent"],
        tool_payload(&frames[1])
    );
    let proposed = tool_payload(&frames[4]);
    assert!(proposed["batch_id"].is_string());

    let (events,): (i64,) = sqlx::query_as("SELECT count(*) FROM events")
        .fetch_one(&database.pool)
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    assert_eq!(events, 2);
    let rows: Vec<(String, String)> = sqlx::query_as("SELECT status, source FROM proposals")
        .fetch_all(&database.pool)
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    assert_eq!(
        rows,
        vec![("PENDING".to_string(), "proposal:mcp".to_string())]
    );

    let admin_pool = database.admin_pool.clone();
    database.drop_database().await;
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP ROLE \"{role}\"")))
        .execute(&admin_pool)
        .await
        .unwrap_or_else(|error| panic!("DROP ROLE gagal: {error}"));
    let (leftover,): (i64,) = sqlx::query_as("SELECT count(*) FROM pg_roles WHERE rolname = $1")
        .bind(&role)
        .fetch_one(&admin_pool)
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    assert_eq!(leftover, 0);
}

#[tokio::test]
async fn store_failures_never_leak_connection_details() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let store = PostgresLedgerStore::from_pool(database.pool.clone());
    database.pool.close().await;
    let dispatcher = ToolDispatcher {
        ledger: &store,
        prices: &store,
        settings: &store,
        categories: &store,
        proposals: &store,
        clock: &SystemClock,
        reconciliation: &store,
        knowledge: &NoKnowledgeSearch,
        capabilities: ToolCapabilities::full(),
        proposal_source: ProposalSource::Mcp,
    };

    let frames = run_raw(
        &dispatcher,
        lines(&[&call(1, "get_summary", json!({}))]).as_bytes(),
    )
    .await;

    let result = &frames[0]["result"];
    assert_eq!(result["isError"], true);
    let text = result["content"][0]["text"]
        .as_str()
        .unwrap_or_default()
        .to_lowercase();
    let database_url = std::env::var("DATABASE_URL").unwrap_or_default();
    for secret in [
        database.name.to_lowercase(),
        "password".to_string(),
        "postgres://".to_string(),
        "sqlx".to_string(),
    ] {
        assert!(!text.contains(&secret), "{text}");
    }
    assert!(database_url.is_empty() || !text.contains(&database_url.to_lowercase()));

    let name = database.name.clone();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP DATABASE \"{name}\" WITH (FORCE)"
    )))
    .execute(&database.admin_pool)
    .await
    .unwrap_or_else(|error| panic!("{error:?}"));
}

#[test]
fn options_accept_only_the_documented_flags() {
    let parse = |args: &[&str]| Options::parse(args.iter().map(|arg| arg.to_string()));

    let defaults = parse(&[]).unwrap_or_else(|error| panic!("{error}"));
    assert!(!defaults.demo && !defaults.read_only && defaults.config_dir.is_none());

    let all = parse(&["--demo", "--read-only", "--config-dir", "C:/tmp/zenith"])
        .unwrap_or_else(|error| panic!("{error}"));
    assert!(all.demo && all.read_only);
    assert_eq!(
        all.config_dir.as_deref(),
        Some(std::path::Path::new("C:/tmp/zenith"))
    );

    for invalid in [
        vec!["--config-dir"],
        vec!["--write"],
        vec!["--demo", "--demo"],
        vec!["extra"],
    ] {
        assert!(parse(&invalid).is_err(), "{invalid:?}");
    }
}

#[test]
fn connection_settings_follow_the_desktop_config_rules() {
    let directory = tempfile::tempdir().unwrap_or_else(|error| panic!("{error:?}"));
    let defaults =
        ConnectionSettings::load(directory.path()).unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(defaults.host, "127.0.0.1");
    assert_eq!(defaults.port, 5432);
    assert_eq!(defaults.database, "ledger");
    assert_eq!(defaults.user, "ledger_runtime");
    assert!(!defaults.allow_remote);

    let demo = defaults.for_demo();
    assert_eq!(demo.database, "ledger_demo");
    assert_eq!(demo.user, "ledger_demo_owner");

    let config = directory.path().join("config.json");
    for (body, valid) in [
        (
            r#"{"host":"localhost","port":5433,"database":"ledger","user":"ledger_runtime"}"#,
            true,
        ),
        (
            r#"{"host":"db.example.com","port":5432,"database":"ledger","user":"u"}"#,
            false,
        ),
        (
            r#"{"host":"db.example.com","port":5432,"database":"ledger","user":"u","allow_remote":true}"#,
            true,
        ),
        (
            r#"{"host":"127.0.0.1","port":0,"database":"ledger","user":"u"}"#,
            false,
        ),
        (
            r#"{"host":"127.0.0.1","port":5432,"database":"led ger","user":"u"}"#,
            false,
        ),
        (r#"{"host":"127.0.0.1"#, false),
    ] {
        std::fs::write(&config, body).unwrap_or_else(|error| panic!("{error:?}"));
        let checked = ConnectionSettings::load(directory.path())
            .and_then(|settings| settings.validated_port().map(|_| ()));
        assert_eq!(checked.is_ok(), valid, "{body}");
    }
}

#[test]
fn the_binary_fails_on_stderr_and_keeps_stdout_clean() {
    let directory = tempfile::tempdir().unwrap_or_else(|error| panic!("{error:?}"));
    std::fs::write(
        directory.path().join("config.json"),
        r#"{"host":"db.example.com","port":5432,"database":"ledger","user":"u"}"#,
    )
    .unwrap_or_else(|error| panic!("{error:?}"));
    let config_dir = directory.path().to_string_lossy().to_string();

    for args in [vec!["--config-dir", config_dir.as_str()], vec!["--unknown"]] {
        let output = Command::new(env!("CARGO_BIN_EXE_ledger-mcp"))
            .args(&args)
            .stdin(Stdio::null())
            .output()
            .unwrap_or_else(|error| panic!("{error:?}"));

        assert!(!output.status.success(), "{args:?}");
        assert!(output.stdout.is_empty(), "{args:?}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.starts_with("ledger-mcp: "), "{stderr}");
    }
}

#[tokio::test]
async fn get_reconciliation_diff_works_in_read_only_mcp_without_leaking_raw_jsonb() {
    let memory = Memory::new();
    let occurred_at = Utc
        .with_ymd_and_hms(2026, 7, 5, 10, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("tanggal tidak sah"));
    memory
        .reconciliation
        .insert_fills(&[ExchangeFill {
            id: "bybit:exec:mcp-1".to_string(),
            exchange: ExchangeId::Bybit,
            ingest_channel: IngestChannel::Api,
            account_scope: AccountScope::Unified,
            kind: FillKind::Trade,
            external_order_id: Some("ord-mcp".to_string()),
            external_exec_id: Some("mcp-1".to_string()),
            occurred_at,
            asset: "ETH".to_string(),
            quote_asset: Some("USDT".to_string()),
            side: Some(TradeSide::Buy),
            quantity: Decimal::from_str("1.5").unwrap_or_else(|error| panic!("{error}")),
            price_usd: Some(Decimal::from(2000)),
            amount_usd: Some(Decimal::from(3000)),
            fee: Decimal::from(3),
            fee_asset: Some("USDT".to_string()),
            raw: json!({ "raw_only_field": "secret_raw_payload_4b1" }),
            imported_at: occurred_at,
        }])
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));

    let call_frame = call(
        9,
        "get_reconciliation_diff",
        json!({ "exchange": "bybit", "limit": 10 }),
    );
    let frames = memory
        .run(
            ToolCapabilities::read_only(),
            &lines(&[INITIALIZE, INITIALIZED, &call_frame]),
        )
        .await;

    assert_eq!(frames.len(), 2);
    assert_eq!(frames[1]["id"], 9);
    assert_eq!(frames[1]["result"]["isError"], false);
    let structured = &frames[1]["result"]["structuredContent"];
    assert_eq!(structured, &tool_payload(&frames[1]));
    assert!(!frames[1].to_string().contains("secret_raw_payload_4b1"));
    assert_eq!(structured["coverage"]["fill_count"], 1);
    assert_eq!(structured["filtered_count"], 1);
    let finding = &structured["findings"][0];
    assert_eq!(finding["kind"], "unmatched_exchange_fill");
    assert_eq!(finding["exchange"], "bybit");
    assert_eq!(finding["asset"], "ETH");
    assert_eq!(finding["proposable"], true);
}

struct StubKnowledgeSearch {
    result: KnowledgeResult,
}

impl KnowledgeSearch for StubKnowledgeSearch {
    async fn search(&self, _query: &KnowledgeQuery) -> Result<KnowledgeResult, KnowledgeError> {
        Ok(self.result.clone())
    }
}

#[tokio::test]
async fn search_knowledge_works_in_read_only_mcp_and_returns_passages() {
    let memory = Memory::new();
    let written_at = Utc
        .with_ymd_and_hms(2026, 6, 10, 8, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("tanggal tidak sah"));
    let stub = StubKnowledgeSearch {
        result: KnowledgeResult {
            status: KnowledgeStatus::Ok,
            cached: false,
            index_version: 2,
            attempts: 1,
            chunks: vec![KnowledgeChunk {
                chunk_id: uuid::Uuid::new_v4(),
                doc_id: uuid::Uuid::new_v4(),
                title: "Bitcoin Thesis".to_string(),
                source_path: "thesis/btc.md".to_string(),
                doc_type: KnowledgeDocType::Thesis,
                asset: Some("BTC".to_string()),
                written_at,
                section: "Supply".to_string(),
                content: "Halving lowers issuance.".to_string(),
                score: 0.8754,
            }],
            best_score: Some(0.8754),
            suggestion: None,
        },
    };

    let call_frame = call(
        11,
        "search_knowledge",
        json!({ "query": "halving supply", "doc_types": ["thesis"], "asset": "btc" }),
    );
    let frames = memory
        .run_with_knowledge(
            &stub,
            ToolCapabilities::read_only(),
            &lines(&[INITIALIZE, INITIALIZED, &call_frame]),
        )
        .await;

    assert_eq!(frames.len(), 2);
    assert_eq!(frames[1]["id"], 11);
    assert_eq!(frames[1]["result"]["isError"], false);
    let structured = &frames[1]["result"]["structuredContent"];
    assert_eq!(structured, &tool_payload(&frames[1]));
    assert_eq!(structured["status"], "ok");
    assert_eq!(structured["index_version"], 2);
    assert_eq!(structured["passages"][0]["title"], "Bitcoin Thesis");
    assert_eq!(structured["passages"][0]["relevance"], "0.875");
}
