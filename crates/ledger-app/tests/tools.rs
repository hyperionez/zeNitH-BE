mod assistant_support;

use assistant_support::{day, decimal, CounterSalt, Portfolio};
use ledger_app::{
    approve_proposal_batch, load_settings, AccountScope, ExchangeFill, ExchangeFillStore,
    ExchangeId, FillKind, IngestChannel, LedgerStore, ProposalSource, ProposalStatus,
    ProposalStore, ToolCapabilities, ToolFailureKind, ToolName, TradeSide, WalletBalanceSnapshot,
};
use ledger_core::EventType;
use ledger_hash::CURRENT_HASH_VERSION;
use rust_decimal::Decimal;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use uuid::Uuid;

fn text<'a>(value: &'a Value, field: &str) -> &'a str {
    value[field]
        .as_str()
        .unwrap_or_else(|| panic!("{field} bukan string: {value}"))
}

fn find<'a>(items: &'a Value, asset: &str) -> &'a Value {
    items
        .as_array()
        .unwrap_or_else(|| panic!("nilai kosong"))
        .iter()
        .find(|item| item["asset"] == asset)
        .unwrap_or_else(|| panic!("{asset} tidak ada di {items}"))
}

#[test]
fn every_tool_has_a_schema_and_only_propose_events_writes() {
    let names: Vec<&str> = ToolName::ALL.iter().map(|tool| tool.as_str()).collect();
    assert_eq!(
        names,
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
    for tool in ToolName::ALL {
        let spec = tool.spec();
        assert_eq!(spec.name, tool.as_str());
        assert_eq!(spec.parameters["type"], "object");
        assert!(!spec.description.is_empty());
        assert_eq!(tool.is_read_only(), tool != ToolName::ProposeEvents);
        assert_eq!(ToolName::from_name(tool.as_str()), Some(tool));
    }
    assert_eq!(ToolCapabilities::full().tools().len(), 8);
    let read_only = ToolCapabilities::read_only().tools();
    assert_eq!(read_only.len(), 7);
    assert!(!read_only.contains(&ToolName::ProposeEvents));
    assert!(read_only.contains(&ToolName::GetReconciliationDiff));
    assert!(read_only.contains(&ToolName::SearchKnowledge));
}

#[tokio::test]
async fn get_positions_values_holdings_with_decimal_strings() {
    let portfolio = Portfolio::seeded().await;
    let dispatcher = portfolio.dispatcher(ToolCapabilities::full(), ProposalSource::Mcp);

    let outcome = dispatcher
        .dispatch("get_positions", &json!({}))
        .await
        .unwrap();

    let content = &outcome.content;
    assert_eq!(content["head_seq"], 3);
    let abc = find(&content["positions"], "ABC");
    assert_eq!(text(abc, "quantity"), "4");
    assert_eq!(text(abc, "cost_usd"), "800");
    assert_eq!(text(abc, "average_cost_usd"), "200");
    assert_eq!(text(abc, "price_usd"), "250");
    assert_eq!(text(abc, "value_usd"), "1000");
    assert_eq!(text(abc, "unrealized_pnl_usd"), "200");
    assert_eq!(text(abc, "weight_pct"), "43.48");
    assert_eq!(abc["stale"], false);
    assert_eq!(
        text(find(&content["positions"], "XYZ"), "weight_pct"),
        "13.04"
    );
    assert_eq!(outcome.citation.tool_name, "get_positions");
    assert_eq!(outcome.citation.head_seq, Some(3));
    assert_eq!(outcome.created_batch_id, None);

    let filtered = dispatcher
        .dispatch("get_positions", &json!({ "asset": "xyz" }))
        .await
        .unwrap();
    assert_eq!(filtered.content["positions"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn get_summary_reports_totals_and_drift() {
    let portfolio = Portfolio::seeded().await;
    let dispatcher = portfolio.dispatcher(ToolCapabilities::full(), ProposalSource::Mcp);

    let content = dispatcher
        .dispatch("get_summary", &json!({}))
        .await
        .unwrap()
        .content;

    assert_eq!(text(&content, "cash_usd"), "1000");
    assert_eq!(text(&content, "capital_usd"), "2000");
    assert_eq!(text(&content, "realized_pnl_usd"), "0");
    assert_eq!(text(&content, "unrealized_pnl_usd"), "300");
    assert_eq!(text(&content, "priced_value_usd"), "2300");
    assert_eq!(text(&content, "total_value_with_unpriced_cost_usd"), "2300");
    assert_eq!(content["event_count"], 3);
    assert_eq!(content["head_seq"], 3);
    assert_eq!(text(&content, "head_chain_hash_hex").len(), 64);
    assert_eq!(content["unpriced_assets"], json!([]));
    let abc = find(&content["allocation_drift"], "ABC");
    assert_eq!(text(abc, "target_weight"), "0.3");
    assert_eq!(text(abc, "current_weight"), "0.4348");
    assert_eq!(text(abc, "drift"), "0.1348");
}

#[tokio::test]
async fn get_risk_report_returns_compact_sections_and_validates_the_window() {
    let portfolio = Portfolio::seeded().await;
    let dispatcher = portfolio.dispatcher(ToolCapabilities::full(), ProposalSource::Mcp);

    let content = dispatcher
        .dispatch("get_risk_report", &json!({ "window": "30d" }))
        .await
        .unwrap()
        .content;
    assert_eq!(content["window"], "30d");
    assert!(content.get("forward").is_some());
    assert!(content.get("historical").is_some());
    assert!(content["historical"].get("daily_returns").is_none());

    let invalid = dispatcher
        .dispatch("get_risk_report", &json!({ "window": "7d" }))
        .await
        .unwrap_err();
    assert_eq!(invalid.kind, ToolFailureKind::InvalidArguments);
}

#[tokio::test]
async fn get_events_pages_newest_first_and_caps_the_page_size() {
    let portfolio = Portfolio::seeded().await;
    let dispatcher = portfolio.dispatcher(ToolCapabilities::full(), ProposalSource::Mcp);

    let content = dispatcher
        .dispatch(
            "get_events",
            &json!({ "event_types": ["BUY"], "page": 1, "size": 10 }),
        )
        .await
        .unwrap()
        .content;
    assert_eq!(content["total"], 2);
    assert_eq!(content["size"], 10);
    let items = content["items"].as_array().unwrap();
    assert_eq!(items[0]["seq"], 3);
    assert_eq!(items[0]["type"], "BUY");
    assert_eq!(text(&items[0], "amount_usd"), "200");
    assert_eq!(items[1]["asset"], "ABC");

    for arguments in [
        json!({ "size": 100 }),
        json!({ "size": 51 }),
        json!({ "page": 0 }),
        json!({ "event_types": ["BURN"] }),
        json!({ "unknown": true }),
    ] {
        let failure = dispatcher
            .dispatch("get_events", &arguments)
            .await
            .unwrap_err();
        assert_eq!(
            failure.kind,
            ToolFailureKind::InvalidArguments,
            "{arguments}"
        );
    }
}

#[tokio::test]
async fn simulate_rebalance_with_target_override_never_saves_settings() {
    let portfolio = Portfolio::seeded().await;
    let dispatcher = portfolio.dispatcher(ToolCapabilities::full(), ProposalSource::Mcp);
    let settings_before = load_settings(&portfolio.settings).await.unwrap();
    let head_before = portfolio.ledger.head().await.unwrap();

    let content = dispatcher
        .dispatch(
            "simulate_rebalance",
            &json!({
                "mode": "target_override",
                "target_weights": { "ABC": "0.5", "XYZ": "0.2" }
            }),
        )
        .await
        .unwrap()
        .content;

    assert_eq!(text(&content, "priced_value_usd"), "2300");
    assert_eq!(text(&content, "cash_before_usd"), "1000");
    assert_eq!(text(&content, "cash_after_usd"), "690");
    assert_eq!(text(&content, "estimated_realized_pnl_delta_usd"), "0");
    let abc = find(&content["legs"], "ABC");
    assert_eq!(text(abc, "value_delta_usd"), "150");
    assert_eq!(text(abc, "quantity_delta"), "0.6");
    assert_eq!(text(abc, "after_weight"), "0.5");
    assert_eq!(
        text(find(&content["legs"], "XYZ"), "value_delta_usd"),
        "160"
    );
    assert_eq!(
        load_settings(&portfolio.settings).await.unwrap(),
        settings_before
    );
    assert_eq!(portfolio.ledger.head().await.unwrap(), head_before);
}

#[tokio::test]
async fn simulate_rebalance_can_trim_half_a_position_without_changing_state() {
    let portfolio = Portfolio::seeded().await;
    let dispatcher = portfolio.dispatcher(ToolCapabilities::full(), ProposalSource::Mcp);
    let head_before = portfolio.ledger.head().await.unwrap();

    let content = dispatcher
        .dispatch(
            "simulate_rebalance",
            &json!({
                "mode": "hypothetical_trades",
                "trades": [{ "asset": "ABC", "action": "trim_fraction", "fraction": "0.5" }]
            }),
        )
        .await
        .unwrap()
        .content;

    let abc = find(&content["legs"], "ABC");
    assert_eq!(text(abc, "quantity_delta"), "-2");
    assert_eq!(text(abc, "value_delta_usd"), "-500");
    assert_eq!(text(abc, "before_weight"), "0.4348");
    assert_eq!(text(abc, "after_weight"), "0.2174");
    assert_eq!(text(&content, "cash_after_usd"), "1500");
    assert_eq!(text(&content, "estimated_realized_pnl_delta_usd"), "100");
    assert_eq!(portfolio.ledger.head().await.unwrap(), head_before);

    let scaled = dispatcher
        .dispatch(
            "simulate_rebalance",
            &json!({
                "mode": "hypothetical_trades",
                "trades": [{ "asset": "XYZ", "action": "buy", "value_usd": "4000" }]
            }),
        )
        .await
        .unwrap()
        .content;
    let xyz = find(&scaled["legs"], "XYZ");
    assert_eq!(xyz["scaled_to_cash"], true);
    assert_eq!(text(xyz, "value_delta_usd"), "1000");
    assert_eq!(text(&scaled, "cash_after_usd"), "0");
    assert!(!scaled["warnings"].as_array().unwrap().is_empty());
}

#[tokio::test]
async fn propose_events_only_writes_pending_proposals() {
    let portfolio = Portfolio::seeded().await;
    let dispatcher = portfolio.dispatcher(ToolCapabilities::full(), ProposalSource::Mcp);
    let events_before = portfolio.ledger.load_all().await.unwrap();

    let outcome = dispatcher
        .dispatch(
            "propose_events",
            &json!({
                "rationale": "add to ABC",
                "drafts": [{
                    "event_type": "BUY",
                    "asset": "ABC",
                    "quantity": "1",
                    "price_usd": "250",
                    "amount_usd": "999",
                    "occurred_at": "2026-07-10T12:00:00Z"
                }]
            }),
        )
        .await
        .unwrap();

    let content = &outcome.content;
    assert_eq!(content["count"], 1);
    assert_eq!(content["status"], "PENDING");
    assert_eq!(content["preview_ok"], true);
    assert_eq!(content["warnings"].as_array().unwrap().len(), 1);
    assert_eq!(content["warnings"][0]["batch_ord"], 0);
    assert_eq!(
        content["warnings"][0]["warning"]["code"],
        "amount_recomputed"
    );
    assert!(content["warnings"][0]["warning"].get("text").is_none());
    let batch_id = outcome.created_batch_id.unwrap();
    assert_eq!(text(content, "batch_id"), batch_id.to_string());
    let batch = portfolio.ledger.load_batch(batch_id).await.unwrap();
    assert_eq!(batch.len(), 1);
    assert_eq!(batch[0].status, ProposalStatus::Pending);
    assert_eq!(batch[0].source, ProposalSource::Mcp);
    assert_eq!(batch[0].draft.amount_usd, decimal("250"));
    assert_eq!(portfolio.ledger.load_all().await.unwrap(), events_before);

    let unaffordable = dispatcher
        .dispatch(
            "propose_events",
            &json!({
                "rationale": "too big",
                "drafts": [{
                    "event_type": "BUY", "asset": "ABC", "quantity": "100",
                    "price_usd": "250", "occurred_at": "2026-07-10T12:00:00Z"
                }]
            }),
        )
        .await
        .unwrap();
    assert_eq!(unaffordable.content["preview_ok"], false);
    assert_eq!(unaffordable.content["preview_error"]["batch_ord"], 0);
    assert!(unaffordable.content["preview_error"]["reason"].is_string());
}

#[tokio::test]
async fn propose_events_rejects_bad_input_and_respects_read_only_mode() {
    let portfolio = Portfolio::seeded().await;
    let dispatcher = portfolio.dispatcher(ToolCapabilities::full(), ProposalSource::Mcp);
    let draft = json!({
        "event_type": "BUY", "asset": "ABC", "quantity": "1",
        "price_usd": "250", "occurred_at": "2026-07-10T12:00:00Z"
    });
    for arguments in [
        json!({ "rationale": "many", "drafts": vec![draft.clone(); 51] }),
        json!({ "rationale": "float", "drafts": [{
            "event_type": "BUY", "asset": "ABC", "quantity": 1.5,
            "price_usd": "250", "occurred_at": "2026-07-10T12:00:00Z"
        }] }),
        json!({ "rationale": "science", "drafts": [{
            "event_type": "BUY", "asset": "ABC", "quantity": "1e3",
            "price_usd": "250", "occurred_at": "2026-07-10T12:00:00Z"
        }] }),
        json!({ "drafts": [draft.clone()] }),
    ] {
        let failure = dispatcher
            .dispatch("propose_events", &arguments)
            .await
            .unwrap_err();
        assert_eq!(failure.kind, ToolFailureKind::InvalidArguments);
    }

    let read_only = portfolio.dispatcher(ToolCapabilities::read_only(), ProposalSource::Mcp);
    let disabled = read_only
        .dispatch(
            "propose_events",
            &json!({ "rationale": "x", "drafts": [draft] }),
        )
        .await
        .unwrap_err();
    assert_eq!(disabled.kind, ToolFailureKind::Disabled);
    assert!(read_only
        .declarations()
        .iter()
        .all(|declaration| declaration.name != "propose_events"));
    assert_eq!(portfolio.ledger.count_pending_batches().await.unwrap(), 0);

    for forbidden in [
        "approve_proposal_batch",
        "record_event",
        "reverse_event",
        "nope",
    ] {
        let failure = dispatcher
            .dispatch(forbidden, &json!({}))
            .await
            .unwrap_err();
        assert_eq!(failure.kind, ToolFailureKind::UnknownTool, "{forbidden}");
    }
}

#[tokio::test]
async fn huge_simulated_trades_fail_cleanly_instead_of_overflowing() {
    let portfolio = Portfolio::seeded().await;
    let dispatcher = portfolio.dispatcher(ToolCapabilities::full(), ProposalSource::Mcp);
    let huge = "70000000000000000000000000000";

    for trades in [
        json!([
            { "asset": "ABC", "action": "buy", "value_usd": huge },
            { "asset": "XYZ", "action": "buy", "value_usd": huge }
        ]),
        json!([
            { "asset": "ABC", "action": "sell", "value_usd": huge },
            { "asset": "XYZ", "action": "buy", "value_usd": huge }
        ]),
    ] {
        let simulated = dispatcher
            .dispatch(
                "simulate_rebalance",
                &json!({ "mode": "hypothetical_trades", "trades": trades }),
            )
            .await;

        assert!(
            matches!(&simulated, Err(failure) if failure.kind == ToolFailureKind::InvalidArguments)
                || simulated.is_ok(),
            "{simulated:?}"
        );
    }
}

#[tokio::test]
async fn propose_events_stores_nothing_when_the_ledger_is_tampered() {
    let portfolio = Portfolio::seeded().await;
    portfolio.tamper().await;
    let dispatcher = portfolio.dispatcher(ToolCapabilities::full(), ProposalSource::Mcp);

    let proposed = dispatcher
        .dispatch(
            "propose_events",
            &json!({ "rationale": "x", "drafts": [{
                "event_type": "DEPOSIT", "amount_usd": "10", "occurred_at": "2026-07-10T12:00:00Z"
            }] }),
        )
        .await;

    assert!(
        matches!(&proposed, Err(failure) if failure.kind == ToolFailureKind::Failed),
        "{proposed:?}"
    );
    assert_eq!(portfolio.ledger.count_pending_batches().await.unwrap(), 0);
}

#[tokio::test]
async fn swap_is_accepted_by_propose_events_and_exposed_by_get_events() {
    let portfolio = Portfolio::seeded().await;
    let dispatcher = portfolio.dispatcher(ToolCapabilities::full(), ProposalSource::Mcp);

    let outcome = dispatcher
        .dispatch(
            "propose_events",
            &json!({
                "rationale": "rotate part of ABC into ETH",
                "drafts": [{
                    "event_type": "SWAP",
                    "asset": "ABC",
                    "quantity": "1",
                    "to_asset": "ETH",
                    "to_quantity": "0.1",
                    "amount_usd": "250",
                    "fee_usd": "1",
                    "occurred_at": "2026-07-10T12:00:00Z"
                }]
            }),
        )
        .await
        .unwrap();

    assert_eq!(outcome.content["status"], "PENDING");
    assert_eq!(outcome.content["preview_ok"], true);
    let batch_id = outcome.created_batch_id.unwrap();
    let batch = portfolio.ledger.load_batch(batch_id).await.unwrap();
    assert_eq!(batch.len(), 1);
    assert_eq!(batch[0].draft.event_type, EventType::Swap);
    assert_eq!(batch[0].draft.to_asset.as_deref(), Some("ETH"));
    assert_eq!(batch[0].draft.to_quantity, Some(decimal("0.1")));

    approve_proposal_batch(
        &portfolio.ledger,
        &portfolio.clock,
        &CounterSalt::default(),
        batch_id,
    )
    .await
    .unwrap();

    let by_type = dispatcher
        .dispatch("get_events", &json!({ "event_types": ["SWAP"] }))
        .await
        .unwrap()
        .content;
    assert_eq!(by_type["total"], 1);
    let swap_item = &by_type["items"][0];
    assert_eq!(swap_item["type"], "SWAP");
    assert_eq!(swap_item["asset"], "ABC");
    assert_eq!(text(swap_item, "quantity"), "1");
    assert_eq!(swap_item["to_asset"], "ETH");
    assert_eq!(text(swap_item, "to_quantity"), "0.1");
    assert_eq!(swap_item["hash_version"], CURRENT_HASH_VERSION);

    let by_to_asset = dispatcher
        .dispatch("get_events", &json!({ "asset": "eth" }))
        .await
        .unwrap()
        .content;
    assert_eq!(by_to_asset["total"], 1);
    assert_eq!(by_to_asset["items"][0]["seq"], swap_item["seq"]);

    let buys = dispatcher
        .dispatch("get_events", &json!({ "event_types": ["BUY"] }))
        .await
        .unwrap()
        .content;
    let buy_item = &buys["items"][0];
    assert!(buy_item["to_asset"].is_null());
    assert!(buy_item["to_quantity"].is_null());
    assert_eq!(buy_item["hash_version"], CURRENT_HASH_VERSION);
}

#[tokio::test]
async fn get_reconciliation_diff_returns_compact_paginated_diff_without_raw() {
    let portfolio = Portfolio::seeded().await;
    let fill = ExchangeFill {
        id: "bybit:exec:unmatched-1".to_string(),
        exchange: ExchangeId::Bybit,
        ingest_channel: IngestChannel::Api,
        account_scope: AccountScope::Unified,
        kind: FillKind::Trade,
        external_order_id: Some("ord-unmatched".to_string()),
        external_exec_id: Some("unmatched-1".to_string()),
        occurred_at: day(6, 10),
        asset: "SOL".to_string(),
        quote_asset: Some("USDT".to_string()),
        side: Some(TradeSide::Buy),
        quantity: decimal("2"),
        price_usd: Some(decimal("150")),
        amount_usd: Some(decimal("300")),
        fee: decimal("0.3"),
        fee_asset: Some("USDT".to_string()),
        raw: json!({ "secret_raw_marker": "never-leak-raw" }),
        imported_at: day(10, 12),
    };
    portfolio
        .reconciliation
        .insert_fills(&[fill])
        .await
        .unwrap();
    let mut balances = BTreeMap::new();
    balances.insert("USDT".to_string(), decimal("980"));
    balances.insert("ABC".to_string(), decimal("4"));
    balances.insert("XYZ".to_string(), decimal("100"));
    portfolio
        .reconciliation
        .save_balance_snapshot(&WalletBalanceSnapshot {
            id: Uuid::new_v4(),
            exchange: ExchangeId::Bybit,
            account_scope: AccountScope::Unified,
            captured_at: day(10, 12),
            balances,
        })
        .await
        .unwrap();

    let dispatcher = portfolio.dispatcher(ToolCapabilities::read_only(), ProposalSource::Mcp);
    let outcome = dispatcher
        .dispatch(
            "get_reconciliation_diff",
            &json!({ "exchange": "bybit", "limit": 1 }),
        )
        .await
        .unwrap();
    let content = &outcome.content;
    assert_eq!(outcome.citation.tool_name, "get_reconciliation_diff");
    assert_eq!(outcome.created_batch_id, None);
    assert!(!content.to_string().contains("never-leak-raw"));
    assert_eq!(content["coverage"]["fill_count"], 1);
    assert_eq!(content["filtered_count"], 2);
    assert_eq!(content["findings"].as_array().unwrap().len(), 1);
    assert!(content["next_cursor"].is_string());
    let deltas = content["summary"]["wallet_deltas"].as_array().unwrap();
    assert_eq!(deltas.len(), 1);
    assert_eq!(deltas[0]["asset"], "USDT");
    assert_eq!(text(&deltas[0], "delta_qty"), "-20.00000000");

    let cursor = content["next_cursor"].as_str().unwrap();
    let page_two = dispatcher
        .dispatch(
            "get_reconciliation_diff",
            &json!({ "exchange": "bybit", "limit": 1, "cursor": cursor }),
        )
        .await
        .unwrap()
        .content;
    assert_eq!(page_two["findings"].as_array().unwrap().len(), 1);
    assert!(page_two["next_cursor"].is_null());

    for invalid in [
        json!({ "limit": 0 }),
        json!({ "limit": 31 }),
        json!({ "unknown_field": true }),
        json!({ "cursor": "not-a-valid-cursor" }),
    ] {
        let failure = dispatcher
            .dispatch("get_reconciliation_diff", &invalid)
            .await
            .unwrap_err();
        assert_eq!(failure.kind, ToolFailureKind::InvalidArguments, "{invalid}");
    }
    assert_eq!(portfolio.ledger.count_pending_batches().await.unwrap(), 0);
    assert_eq!(
        Decimal::from_str_exact(text(&deltas[0], "exchange_qty")).unwrap(),
        decimal("980")
    );
}
