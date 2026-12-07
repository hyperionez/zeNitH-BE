use std::fmt::Display;
use std::str::FromStr;

use chrono::{TimeZone, Utc};
use ledger_app::{
    record_event, EventDraft, InMemoryCategoryStore, InMemoryLedgerStore, InMemoryPriceStore,
    InMemorySettingsStore, LedgerStore, OsSaltSource, ProposalSource, ProposalStatus,
    ProposalStore, SystemClock, ToolCapabilities, ToolDispatcher, MANUAL_SOURCE,
};
use ledger_core::EventType;
use ledger_mcp::serve;
use rust_decimal::Decimal;
use serde_json::{json, Value};

const INITIALIZE: &str = r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"security-test","version":"1"}}}"#;
const INITIALIZED: &str = r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#;

struct MemoryEnv {
    ledger: InMemoryLedgerStore,
    prices: InMemoryPriceStore,
    settings: InMemorySettingsStore,
    categories: InMemoryCategoryStore,
}

impl MemoryEnv {
    async fn seeded() -> Self {
        let env = Self {
            ledger: InMemoryLedgerStore::default(),
            prices: InMemoryPriceStore::default(),
            settings: InMemorySettingsStore::default(),
            categories: InMemoryCategoryStore::default(),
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
