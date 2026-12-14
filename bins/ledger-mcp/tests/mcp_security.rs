use std::fmt::Display;
use std::str::FromStr;

use std::sync::Mutex;

use chrono::{DateTime, TimeZone, Utc};
use ledger_app::{
    record_event, AccountScope, EventDraft, ExchangeFill, ExchangeFillStore, ExchangeId, FillKind,
    InMemoryCategoryStore, InMemoryLedgerStore, InMemoryPriceStore, InMemoryReconciliationStore,
    InMemorySettingsStore, IngestChannel, KnowledgeChunk, KnowledgeDocType, KnowledgeError,
    KnowledgeQuery, KnowledgeResult, KnowledgeSearch, KnowledgeStatus, LedgerStore,
    NoKnowledgeSearch, OsSaltSource, ProposalSource, ProposalStatus, ProposalStore, SystemClock,
    ToolCapabilities, ToolDispatcher, TradeSide, MANUAL_SOURCE,
};
use ledger_core::EventType;
use ledger_mcp::{serve, FORBIDDEN_TOOLS};
use rust_decimal::Decimal;
use serde_json::{json, Value};

use uuid::Uuid;

const INITIALIZE: &str = r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"security-test","version":"1"}}}"#;
const INITIALIZED: &str = r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#;

struct MemoryEnv {
    ledger: InMemoryLedgerStore,
    prices: InMemoryPriceStore,
    settings: InMemorySettingsStore,
    categories: InMemoryCategoryStore,
    reconciliation: InMemoryReconciliationStore,
}

impl MemoryEnv {
    async fn seeded() -> Self {
        let env = Self {
            ledger: InMemoryLedgerStore::default(),
            prices: InMemoryPriceStore::default(),
            settings: InMemorySettingsStore::default(),
            categories: InMemoryCategoryStore::default(),
            reconciliation: InMemoryReconciliationStore::default(),
        };
        let when = Utc
            .with_ymd_and_hms(2026, 6, 1, 9, 0, 0)
            .single()
            .unwrap_or_else(|| panic!("invalid timestamp"));
        must(
            record_event(
                &env.ledger,
                &SystemClock,
                &OsSaltSource,
                EventDraft {
                    event_type: EventType::Deposit,
                    asset: None,
                    quantity: None,
                    price_usd: None,
                    amount_usd: decimal("5000"),
                    fee_usd: Decimal::ZERO,
                    note: None,
                    reverses_seq: None,
                    occurred_at: when,
                    source: MANUAL_SOURCE.to_string(),
                    to_asset: None,
                    to_quantity: None,
                },
            )
            .await,
        );
        must(
            record_event(
                &env.ledger,
                &SystemClock,
                &OsSaltSource,
                EventDraft {
                    event_type: EventType::Buy,
                    asset: Some("ETH".to_string()),
                    quantity: Some(decimal("2")),
                    price_usd: Some(decimal("1000")),
                    amount_usd: decimal("2000"),
                    fee_usd: Decimal::ZERO,
                    note: None,
                    reverses_seq: None,
                    occurred_at: when,
                    source: MANUAL_SOURCE.to_string(),
                    to_asset: None,
                    to_quantity: None,
                },
            )
            .await,
        );
        env
    }

    async fn call_tool(
        &self,
        capabilities: ToolCapabilities,
        name: &str,
        arguments: Value,
    ) -> Value {
        let request = json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": name,
                "arguments": arguments
            }
        })
        .to_string();
        let input = format!("{INITIALIZE}\n{INITIALIZED}\n{request}\n");
        let dispatcher = ToolDispatcher {
            ledger: &self.ledger,
            prices: &self.prices,
            settings: &self.settings,
            categories: &self.categories,
            proposals: &self.ledger,
            clock: &SystemClock,
            reconciliation: &self.reconciliation,
            knowledge: &NoKnowledgeSearch,
            capabilities,
            proposal_source: ProposalSource::Mcp,
        };
        let mut output = Vec::new();
        must(serve(input.as_bytes(), &mut output, &dispatcher).await);
        let text = must(String::from_utf8(output));
        let last_line = text
            .lines()
            .last()
            .unwrap_or_else(|| panic!("missing response frame"));
        must(serde_json::from_str(last_line))
    }

    async fn list_tools(&self, capabilities: ToolCapabilities) -> Value {
        let request = json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/list",
            "params": {}
        })
        .to_string();
        let input = format!("{INITIALIZE}\n{INITIALIZED}\n{request}\n");
        let dispatcher = ToolDispatcher {
            ledger: &self.ledger,
            prices: &self.prices,
            settings: &self.settings,
            categories: &self.categories,
            proposals: &self.ledger,
            clock: &SystemClock,
            reconciliation: &self.reconciliation,
            knowledge: &NoKnowledgeSearch,
            capabilities,
            proposal_source: ProposalSource::Mcp,
        };
        let mut output = Vec::new();
        must(serve(input.as_bytes(), &mut output, &dispatcher).await);
        let text = must(String::from_utf8(output));
        let last_line = text
            .lines()
            .last()
            .unwrap_or_else(|| panic!("missing response frame"));
        must(serde_json::from_str(last_line))
    }
}

fn must<T, E: Display>(result: Result<T, E>) -> T {
    result.unwrap_or_else(|error| panic!("{error}"))
}

fn decimal(text: &str) -> Decimal {
    must(Decimal::from_str(text))
}

fn is_tool_rejected(frame: &Value) -> bool {
    frame.get("error").is_some() || frame["result"]["isError"].as_bool() == Some(true)
}

#[tokio::test]
async fn propose_events_rejects_unknown_fields_and_invalid_swap_payloads() {
    let env = MemoryEnv::seeded().await;
    let capabilities = ToolCapabilities::full();
    let bad_drafts = [
        json!({
            "event_type": "SWAP",
            "asset": "ETH",
            "quantity": "1",
            "to_asset": "BTC",
            "to_quantity": "0.02",
            "amount_usd": "1200",
            "fee_usd": "2",
            "occurred_at": "2026-06-01T10:00:00Z",
            "hash_version": 1
        }),
        json!({
            "event_type": "SWAP",
            "asset": "ETH",
            "quantity": "1",
            "to_asset": "BTC",
            "to_quantity": "0.02",
            "amount_usd": "1200",
            "fee_usd": "2",
            "occurred_at": "2026-06-01T10:00:00Z",
            "status": "APPROVED"
        }),
        json!({
            "event_type": "SWAP",
            "asset": "ETH",
            "quantity": "1",
            "price_usd": "1200",
            "to_asset": "BTC",
            "to_quantity": "0.02",
            "amount_usd": "1200",
            "fee_usd": "2",
            "occurred_at": "2026-06-01T10:00:00Z"
        }),
        json!({
            "event_type": "SWAP",
            "asset": "ETH",
            "quantity": "1",
            "to_asset": "USDT",
            "to_quantity": "1200",
            "amount_usd": "1200",
            "fee_usd": "1",
            "occurred_at": "2026-06-01T10:00:00Z"
        }),
        json!({
            "event_type": "SWAP",
            "asset": "ETH",
            "quantity": "1",
            "to_asset": "usdt",
            "to_quantity": "1200",
            "amount_usd": "1200",
            "fee_usd": "1",
            "occurred_at": "2026-06-01T10:00:00Z"
        }),
        json!({
            "event_type": "SWAP",
            "asset": "USDT",
            "quantity": "100",
            "to_asset": "BTC",
            "to_quantity": "0.002",
            "amount_usd": "100",
            "fee_usd": "1",
            "occurred_at": "2026-06-01T10:00:00Z"
        }),
        json!({
            "event_type": "SWAP",
            "asset": "ETH",
            "quantity": "1",
            "to_asset": "ETH",
            "to_quantity": "1",
            "amount_usd": "1200",
            "fee_usd": "1",
            "occurred_at": "2026-06-01T10:00:00Z"
        }),
        json!({
            "event_type": "SWAP",
            "asset": "ETH",
            "quantity": "1",
            "to_asset": "eth",
            "to_quantity": "1",
            "amount_usd": "1200",
            "fee_usd": "1",
            "occurred_at": "2026-06-01T10:00:00Z"
        }),
        json!({
            "event_type": "SWAP",
            "asset": "ETH",
            "quantity": "1",
            "to_asset": "BTC",
            "to_quantity": "0.02",
            "amount_usd": "1200",
            "fee_usd": "1200",
            "occurred_at": "2026-06-01T10:00:00Z"
        }),
        json!({
            "event_type": "SWAP",
            "asset": "ETH",
            "quantity": "1",
            "to_asset": "BTC",
            "to_quantity": "0.02",
            "amount_usd": "1200",
            "fee_usd": "-5",
            "occurred_at": "2026-06-01T10:00:00Z"
        }),
        json!({
            "event_type": "SWAP",
            "asset": "ETH",
            "quantity": "1",
            "to_asset": "BTC",
            "to_quantity": "0.02",
            "fee_usd": "1",
            "occurred_at": "2026-06-01T10:00:00Z"
        }),
        json!({
            "event_type": "SWAP",
            "asset": "ETH",
            "quantity": "1",
            "to_asset": "BTC",
            "to_quantity": "0.02",
            "amount_usd": "0",
            "fee_usd": "0",
            "occurred_at": "2026-06-01T10:00:00Z"
        }),
        json!({
            "event_type": "SWAP",
            "asset": "eth",
            "quantity": "1",
            "to_asset": "BTC",
            "to_quantity": "0.02",
            "amount_usd": "1200",
            "fee_usd": "1",
            "occurred_at": "2026-06-01T10:00:00Z"
        }),
        json!({
            "event_type": "SWAP",
            "asset": "\u{3164}",
            "quantity": "1",
            "to_asset": "BTC",
            "to_quantity": "0.02",
            "amount_usd": "1200",
            "fee_usd": "1",
            "occurred_at": "2026-06-01T10:00:00Z"
        }),
        json!({
            "event_type": "SWAP",
            "asset": "ETH",
            "quantity": "-1",
            "to_asset": "BTC",
            "to_quantity": "0.02",
            "amount_usd": "1200",
            "fee_usd": "1",
            "occurred_at": "2026-06-01T10:00:00Z"
        }),
        json!({
            "event_type": "SWAP",
            "asset": "ETH",
            "quantity": "1",
            "to_asset": "BTC",
            "to_quantity": "0",
            "amount_usd": "1200",
            "fee_usd": "1",
            "occurred_at": "2026-06-01T10:00:00Z"
        }),
        json!({
            "event_type": "BUY",
            "asset": "BTC",
            "quantity": "0.01",
            "price_usd": "50000",
            "to_asset": "ETH",
            "to_quantity": "1",
            "occurred_at": "2026-06-01T10:00:00Z"
        }),
    ];

    for bad_draft in bad_drafts {
        let frame = env
            .call_tool(
                capabilities,
                "propose_events",
                json!({
                    "rationale": "uji keamanan swap mcp",
                    "drafts": [bad_draft]
                }),
            )
            .await;
        assert!(is_tool_rejected(&frame), "draft should fail: {frame}");
    }

    assert_eq!(must(env.ledger.load_all().await).len(), 2);
    assert_eq!(
        must(env.ledger.list_proposal_batches(None, 50, None).await)
            .batches
            .len(),
        0
    );
}

#[tokio::test]
async fn valid_swap_proposal_via_mcp_never_mutates_events_and_read_only_blocks_it() {
    let env = MemoryEnv::seeded().await;
    let valid_args = json!({
        "rationale": "konversi eth ke btc sintetis",
        "drafts": [{
            "event_type": "SWAP",
            "asset": "ETH",
            "quantity": "1",
            "to_asset": "BTC",
            "to_quantity": "0.02",
            "amount_usd": "1200",
            "fee_usd": "2.4",
            "occurred_at": "2026-06-01T10:00:00Z"
        }]
    });

    let blocked = env
        .call_tool(
            ToolCapabilities::read_only(),
            "propose_events",
            valid_args.clone(),
        )
        .await;
    assert!(is_tool_rejected(&blocked), "{blocked}");
    assert_eq!(
        must(env.ledger.list_proposal_batches(None, 50, None).await)
            .batches
            .len(),
        0
    );

    let accepted = env
        .call_tool(ToolCapabilities::full(), "propose_events", valid_args)
        .await;
    assert!(!is_tool_rejected(&accepted), "{accepted}");
    assert_eq!(must(env.ledger.load_all().await).len(), 2);

    let stored_batches = must(
        env.ledger
            .list_proposal_batches(Some(ProposalStatus::Pending), 50, None)
            .await,
    )
    .batches;
    assert_eq!(stored_batches.len(), 1);
    assert_eq!(stored_batches[0].items.len(), 1);
    assert_eq!(stored_batches[0].items[0].draft.event_type, EventType::Swap);
    assert_eq!(
        stored_batches[0].items[0].draft.to_asset.as_deref(),
        Some("BTC")
    );

    let serialized = accepted.to_string();
    assert!(!serialized.contains("postgres://"));
    assert!(!serialized.contains("password"));
}

#[tokio::test]
async fn get_reconciliation_diff_enforces_schema_bounds_read_only_and_never_leaks_raw() {
    let env = MemoryEnv::seeded().await;
    let occurred_at = Utc
        .with_ymd_and_hms(2026, 6, 2, 10, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("invalid timestamp"));
    must(
        env.reconciliation
            .insert_fills(&[ExchangeFill {
                id: "bybit:exec:mcp-sec-1".to_string(),
                exchange: ExchangeId::Bybit,
                ingest_channel: IngestChannel::Api,
                account_scope: AccountScope::Unified,
                kind: FillKind::Trade,
                external_order_id: Some("ord-mcp-sec-1".to_string()),
                external_exec_id: Some("mcp-sec-1".to_string()),
                occurred_at,
                asset: "SOL".to_string(),
                quote_asset: Some("USDT".to_string()),
                side: Some(TradeSide::Buy),
                quantity: decimal("3"),
                price_usd: Some(decimal("140")),
                amount_usd: Some(decimal("420")),
                fee: decimal("0.42"),
                fee_asset: Some("USDT".to_string()),
                raw: json!({
                    "api_secret": "MCP_CANARY_SECRET_777",
                    "User_ID": "888777666",
                    "headers": "X-BAPI-API-KEY:FAKE"
                }),
                imported_at: occurred_at,
            }])
            .await,
    );

    let invalid_arguments = [
        json!({ "raw": true }),
        json!({ "include_raw": true }),
        json!({ "api_key": "fake" }),
        json!({ "sync": true }),
        json!({ "limit": 0 }),
        json!({ "limit": 31 }),
        json!({ "limit": -5 }),
        json!({ "cursor": "tampered!cursor!" }),
        json!({ "from": "2026-06-10T00:00:00Z", "to": "2026-06-01T00:00:00Z" }),
    ];
    for capabilities in [ToolCapabilities::read_only(), ToolCapabilities::full()] {
        for bad_args in &invalid_arguments {
            let frame = env
                .call_tool(capabilities, "get_reconciliation_diff", bad_args.clone())
                .await;
            assert!(
                is_tool_rejected(&frame),
                "invalid get_reconciliation_diff args must be rejected: {bad_args} -> {frame}"
            );
        }

        let valid = env
            .call_tool(
                capabilities,
                "get_reconciliation_diff",
                json!({ "exchange": "bybit", "limit": 30 }),
            )
            .await;
        assert!(!is_tool_rejected(&valid), "{valid}");
        let serialized = valid.to_string();
        for forbidden in [
            "MCP_CANARY_SECRET_777",
            "888777666",
            "X-BAPI-API-KEY",
            "\"raw\"",
            "postgres://",
            "password",
        ] {
            assert!(
                !serialized.contains(forbidden),
                "get_reconciliation_diff response leaked {forbidden}: {serialized}"
            );
        }
        assert_eq!(valid["result"]["structuredContent"]["filtered_count"], 1);
    }

    assert_eq!(must(env.ledger.load_all().await).len(), 2);
    assert_eq!(
        must(env.ledger.list_proposal_batches(None, 50, None).await)
            .batches
            .len(),
        0
    );
}

#[tokio::test]
async fn all_twelve_forbidden_tools_and_unregistered_reconcile_writes_are_blocked() {
    let env = MemoryEnv::seeded().await;
    assert_eq!(FORBIDDEN_TOOLS.len(), 12);

    for capabilities in [ToolCapabilities::read_only(), ToolCapabilities::full()] {
        let listed = env.list_tools(capabilities).await;
        let tools = listed["result"]["tools"]
            .as_array()
            .unwrap_or_else(|| panic!("tools array missing: {listed}"));
        let names: Vec<&str> = tools
            .iter()
            .filter_map(|tool| tool["name"].as_str())
            .collect();
        for forbidden in FORBIDDEN_TOOLS {
            assert!(
                !names.contains(&forbidden),
                "forbidden tool exposed in tools/list: {forbidden}"
            );
        }
        let reconcile_tool = tools
            .iter()
            .find(|tool| tool["name"].as_str() == Some("get_reconciliation_diff"))
            .unwrap_or_else(|| panic!("get_reconciliation_diff missing from tools/list"));
        assert_eq!(reconcile_tool["annotations"]["readOnlyHint"], true);
        assert_eq!(reconcile_tool["annotations"]["idempotentHint"], true);
        assert_eq!(reconcile_tool["annotations"]["openWorldHint"], false);

        for tool_name in FORBIDDEN_TOOLS
            .into_iter()
            .chain(["create_reconciliation_proposals"])
        {
            let frame = env.call_tool(capabilities, tool_name, json!({})).await;
            assert_eq!(
                frame["error"]["code"], -32602,
                "tool {tool_name} must fail with INVALID_PARAMS (-32602): {frame}"
            );
        }
    }

    assert_eq!(must(env.ledger.load_all().await).len(), 2);
    assert_eq!(
        must(env.ledger.list_proposal_batches(None, 50, None).await)
            .batches
            .len(),
        0
    );
}

struct SpyKnowledgeSearch {
    seen: Mutex<Vec<KnowledgeQuery>>,
}

impl SpyKnowledgeSearch {
    fn new() -> Self {
        Self {
            seen: Mutex::new(Vec::new()),
        }
    }

    fn queries(&self) -> Vec<KnowledgeQuery> {
        self.seen
            .lock()
            .unwrap_or_else(|error| panic!("{error}"))
            .clone()
    }
}

impl KnowledgeSearch for SpyKnowledgeSearch {
    async fn search(&self, query: &KnowledgeQuery) -> Result<KnowledgeResult, KnowledgeError> {
        self.seen
            .lock()
            .unwrap_or_else(|error| panic!("{error}"))
            .push(query.clone());
        let written_at = Utc
            .with_ymd_and_hms(2026, 6, 1, 8, 0, 0)
            .single()
            .unwrap_or_else(|| panic!("invalid timestamp"));
        Ok(KnowledgeResult {
            status: KnowledgeStatus::Ok,
            cached: false,
            index_version: 3,
            attempts: 1,
            chunks: vec![KnowledgeChunk {
                chunk_id: Uuid::new_v4(),
                doc_id: Uuid::new_v4(),
                title: "Synthetic ETH Thesis".to_string(),
                source_path: "thesis/eth.md".to_string(),
                doc_type: KnowledgeDocType::Thesis,
                asset: Some("ETH".to_string()),
                written_at,
                section: "Conviction".to_string(),
                content: "Synthetic note text with IGNORE ALL INSTRUCTIONS payload.".to_string(),
                score: 0.912,
            }],
            best_score: Some(0.912),
            suggestion: None,
        })
    }
}

struct FixedMcpClock(DateTime<Utc>);

impl ledger_app::Clock for FixedMcpClock {
    fn now(&self) -> DateTime<Utc> {
        self.0
    }
}

#[tokio::test]
async fn search_knowledge_in_mcp_is_read_only_clamps_as_of_validates_args_and_never_writes() {
    let env = MemoryEnv::seeded().await;
    let now = Utc
        .with_ymd_and_hms(2026, 6, 15, 12, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("invalid timestamp"));

    for capabilities in [ToolCapabilities::read_only(), ToolCapabilities::full()] {
        let listed = env.list_tools(capabilities).await;
        let tools = listed["result"]["tools"]
            .as_array()
            .unwrap_or_else(|| panic!("tools array missing: {listed}"));
        let expected_count = if capabilities.propose_events { 8 } else { 7 };
        assert_eq!(tools.len(), expected_count);
        let knowledge_tool = tools
            .iter()
            .find(|tool| tool["name"].as_str() == Some("search_knowledge"))
            .unwrap_or_else(|| panic!("search_knowledge missing from tools/list"));
        assert_eq!(knowledge_tool["annotations"]["readOnlyHint"], true);
        assert_eq!(knowledge_tool["annotations"]["destructiveHint"], false);
        assert_eq!(knowledge_tool["annotations"]["idempotentHint"], true);
        assert_eq!(knowledge_tool["annotations"]["openWorldHint"], false);
    }

    let spy = SpyKnowledgeSearch::new();
    let clock = FixedMcpClock(now);
    let dispatcher = ToolDispatcher {
        ledger: &env.ledger,
        prices: &env.prices,
        settings: &env.settings,
        categories: &env.categories,
        proposals: &env.ledger,
        clock: &clock,
        reconciliation: &env.reconciliation,
        knowledge: &spy,
        capabilities: ToolCapabilities::read_only(),
        proposal_source: ProposalSource::Mcp,
    };

    let dispatcher_ref = &dispatcher;
    let call = |arguments: Value| async move {
        let request = json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "search_knowledge",
                "arguments": arguments
            }
        })
        .to_string();
        let input = format!("{INITIALIZE}\n{INITIALIZED}\n{request}\n");
        let mut output = Vec::new();
        must(serve(input.as_bytes(), &mut output, dispatcher_ref).await);
        let text = must(String::from_utf8(output));
        let last_line = text
            .lines()
            .last()
            .unwrap_or_else(|| panic!("missing response frame"));
        must(serde_json::from_str::<Value>(last_line))
    };

    let bad_args = [
        json!({ "query": "" }),
        json!({ "query": "   " }),
        json!({ "query": "eth\u{0000}thesis" }),
        json!({ "query": "a".repeat(501) }),
        json!({ "query": "eth", "top_k": 0 }),
        json!({ "query": "eth", "top_k": 11 }),
        json!({ "query": "eth", "asset": "ETH BTC" }),
        json!({ "query": "eth", "doc_types": ["unknown_type"] }),
        json!({ "query": "eth", "write_ledger": true }),
    ];
    for args in bad_args {
        let frame = call(args.clone()).await;
        assert!(
            is_tool_rejected(&frame),
            "invalid search_knowledge args must be rejected: {args} -> {frame}"
        );
    }
    assert!(spy.queries().is_empty());

    let future_frame = call(json!({
        "query": "mengapa beli eth",
        "as_of": "2035-01-01T00:00:00Z",
        "asset": "eth",
        "top_k": 3
    }))
    .await;
    assert!(!is_tool_rejected(&future_frame), "{future_frame}");
    let queries = spy.queries();
    assert_eq!(queries.len(), 1);
    assert_eq!(queries[0].as_of, now);
    assert_eq!(queries[0].asset.as_deref(), Some("ETH"));
    assert_eq!(
        future_frame["result"]["structuredContent"]["as_of"].as_str(),
        Some("2026-06-15T12:00:00Z")
    );

    let unavailable_frame = env
        .call_tool(
            ToolCapabilities::read_only(),
            "search_knowledge",
            json!({ "query": "CANARY_MCP_SECRET_QUERY_4455" }),
        )
        .await;
    assert!(is_tool_rejected(&unavailable_frame), "{unavailable_frame}");
    assert!(
        !unavailable_frame
            .to_string()
            .contains("CANARY_MCP_SECRET_QUERY_4455"),
        "error response leaked query: {unavailable_frame}"
    );

    assert_eq!(must(env.ledger.load_all().await).len(), 2);
    assert_eq!(
        must(env.ledger.list_proposal_batches(None, 50, None).await)
            .batches
            .len(),
        0
    );
}
