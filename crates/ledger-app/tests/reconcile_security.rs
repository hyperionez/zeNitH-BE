use std::collections::BTreeMap;
use std::fmt::Debug;

use chrono::{DateTime, Duration, Utc};
use ledger_app::{
    ask_assistant, data_version, draft_proposals_from_findings, reconciliation_diff,
    reconciliation_diff_json, resolve_reconciliation_finding, unresolve_reconciliation_finding,
    validate_fingerprint, AccountScope, AppError, AskAssistantRequest, AssistantLocale,
    DatabaseClass, ExchangeFill, ExchangeFillStore, ExchangeId, FillKind, FindingKind,
    IngestChannel, LedgerStore, LlmAccess, LlmBillingTier, ProposalSource, ProposalStore,
    ReconciliationQuery, ResolutionStatus, ToolCapabilities, ToolFailureKind, TradeSide,
    WalletBalanceSnapshot, MAX_RECONCILE_LIMIT, MAX_RECONCILIATION_PROPOSAL_FINDINGS,
};
use rust_decimal::Decimal;
use serde_json::json;
use uuid::Uuid;

mod assistant_support;

use assistant_support::{
    day, decimal, demo_access, json_response, now, response, text_response, tool_call,
    FakeLlmClient, FakeSleeper, Portfolio,
};

fn must<T, E: Debug>(result: Result<T, E>) -> T {
    result.unwrap_or_else(|error| panic!("{error:?}"))
}

fn trade_fill(
    id: &str,
    exchange: ExchangeId,
    asset: &str,
    quantity: &str,
    price: &str,
    occurred_at: DateTime<Utc>,
) -> ExchangeFill {
    let qty = decimal(quantity);
    let unit_price = decimal(price);
    ExchangeFill {
        id: id.to_string(),
        exchange,
        ingest_channel: IngestChannel::Api,
        account_scope: AccountScope::Unified,
        kind: FillKind::Trade,
        external_order_id: Some(format!("ord-{id}")),
        external_exec_id: Some(id.to_string()),
        occurred_at,
        asset: asset.to_string(),
        quote_asset: Some("USDT".to_string()),
        side: Some(TradeSide::Buy),
        quantity: qty,
        price_usd: Some(unit_price),
        amount_usd: Some(qty * unit_price),
        fee: Decimal::ZERO,
        fee_asset: None,
        raw: json!({
            "secret_token": "CANARY_RAW_SECRET_999",
            "User_ID": "999888777",
            "orderId": id
        }),
        imported_at: now(),
    }
}

#[tokio::test]
async fn cursor_tampering_cross_filter_replay_and_invalid_fingerprints_are_rejected() {
    let portfolio = Portfolio::seeded().await;
    let fills = vec![
        trade_fill(
            "bybit:exec:c1",
            ExchangeId::Bybit,
            "SOL",
            "2",
            "150",
            day(4, 1),
        ),
        trade_fill(
            "bybit:exec:c2",
            ExchangeId::Bybit,
            "SOL",
            "3",
            "150",
            day(4, 2),
        ),
        trade_fill(
            "bybit:exec:c3",
            ExchangeId::Bybit,
            "SOL",
            "4",
            "150",
            day(4, 3),
        ),
        trade_fill(
            "bybit:exec:c4",
            ExchangeId::Bybit,
            "ETH",
            "1",
            "2500",
            day(4, 4),
        ),
        trade_fill(
            "csv:binance:c5",
            ExchangeId::Binance,
            "SOL",
            "5",
            "150",
            day(4, 5),
        ),
    ];
    must(portfolio.reconciliation.insert_fills(&fills).await);

    let filter_a = ReconciliationQuery {
        exchange: Some(ExchangeId::Bybit),
        asset: Some("SOL".to_string()),
        kinds: vec![FindingKind::UnmatchedExchangeFill],
        limit: 2,
        ..ReconciliationQuery::default()
    };
    let page_one = must(
        reconciliation_diff(
            &portfolio.ledger,
            &portfolio.reconciliation,
            &portfolio.reconciliation,
            &portfolio.ledger,
            &portfolio.prices,
            &filter_a,
        )
        .await,
    );
    let cursor = page_one
        .next_cursor
        .clone()
        .unwrap_or_else(|| panic!("expected next_cursor"));

    let mut tampered_offset = cursor.as_bytes().to_vec();
    tampered_offset[0] = if tampered_offset[0] == b'A' {
        b'B'
    } else {
        b'A'
    };
    let tampered_offset = String::from_utf8(tampered_offset).unwrap_or_default();

    let mut tampered_tag = cursor.as_bytes().to_vec();
    let last_index = tampered_tag.len() - 1;
    tampered_tag[last_index] = if tampered_tag[last_index] == b'A' {
        b'B'
    } else {
        b'A'
    };
    let tampered_tag = String::from_utf8(tampered_tag).unwrap_or_default();

    for bad_cursor in [
        String::new(),
        "not!valid!base64".to_string(),
        format!("{cursor}="),
        "A".repeat(65),
        tampered_offset,
        tampered_tag,
    ] {
        let query = ReconciliationQuery {
            cursor: Some(bad_cursor.clone()),
            ..filter_a.clone()
        };
        let result = reconciliation_diff(
            &portfolio.ledger,
            &portfolio.reconciliation,
            &portfolio.reconciliation,
            &portfolio.ledger,
            &portfolio.prices,
            &query,
        )
        .await;
        assert!(
            matches!(result, Err(AppError::InvalidQuery(_))),
            "tampered cursor must be rejected: {bad_cursor}"
        );
    }

    let cross_filter_queries = [
        ReconciliationQuery {
            exchange: Some(ExchangeId::Binance),
            cursor: Some(cursor.clone()),
            ..filter_a.clone()
        },
        ReconciliationQuery {
            exchange: None,
            cursor: Some(cursor.clone()),
            ..filter_a.clone()
        },
        ReconciliationQuery {
            asset: Some("ETH".to_string()),
            cursor: Some(cursor.clone()),
            ..filter_a.clone()
        },
        ReconciliationQuery {
            kinds: vec![FindingKind::WalletBalanceGap],
            cursor: Some(cursor.clone()),
            ..filter_a.clone()
        },
        ReconciliationQuery {
            include_resolved: true,
            cursor: Some(cursor.clone()),
            ..filter_a.clone()
        },
        ReconciliationQuery {
            from: Some(day(4, 2)),
            cursor: Some(cursor.clone()),
            ..filter_a.clone()
        },
    ];
    for cross_query in cross_filter_queries {
        let result = reconciliation_diff(
            &portfolio.ledger,
            &portfolio.reconciliation,
            &portfolio.reconciliation,
            &portfolio.ledger,
            &portfolio.prices,
            &cross_query,
        )
        .await;
        assert!(matches!(result, Err(AppError::InvalidQuery(_))));
    }

    for invalid_fingerprint in [
        "",
        "short",
        &"A".repeat(64),
        &"g".repeat(64),
        &"0".repeat(63),
        &"0".repeat(65),
        &format!("{} ", "a".repeat(63)),
    ] {
        assert!(matches!(
            validate_fingerprint(invalid_fingerprint),
            Err(AppError::InvalidQuery(_))
        ));
        assert!(matches!(
            resolve_reconciliation_finding(
                &portfolio.reconciliation,
                &portfolio.clock,
                invalid_fingerprint,
                ResolutionStatus::Ignored,
                "catatan",
                None,
            )
            .await,
            Err(AppError::InvalidQuery(_))
        ));
        assert!(matches!(
            unresolve_reconciliation_finding(&portfolio.reconciliation, invalid_fingerprint).await,
            Err(AppError::InvalidQuery(_))
        ));
    }
}

#[tokio::test]
async fn reconciliation_diff_enforces_limits_denies_unknown_tool_fields_and_hides_raw() {
    let portfolio = Portfolio::seeded().await;
    must(
        portfolio
            .reconciliation
            .insert_fills(&[trade_fill(
                "bybit:exec:raw-guard",
                ExchangeId::Bybit,
                "SOL",
                "1",
                "120",
                day(5, 1),
            )])
            .await,
    );

    for bad_limit in [0, MAX_RECONCILE_LIMIT + 1, 100] {
        let query = ReconciliationQuery {
            limit: bad_limit,
            ..ReconciliationQuery::default()
        };
        let result = reconciliation_diff(
            &portfolio.ledger,
            &portfolio.reconciliation,
            &portfolio.reconciliation,
            &portfolio.ledger,
            &portfolio.prices,
            &query,
        )
        .await;
        assert!(matches!(result, Err(AppError::InvalidQuery(_))));
    }

    let inverted_range = ReconciliationQuery {
        from: Some(day(6, 0)),
        to: Some(day(5, 0)),
        ..ReconciliationQuery::default()
    };
    assert!(matches!(
        reconciliation_diff(
            &portfolio.ledger,
            &portfolio.reconciliation,
            &portfolio.reconciliation,
            &portfolio.ledger,
            &portfolio.prices,
            &inverted_range,
        )
        .await,
        Err(AppError::InvalidQuery(_))
    ));

    let diff = must(
        reconciliation_diff(
            &portfolio.ledger,
            &portfolio.reconciliation,
            &portfolio.reconciliation,
            &portfolio.ledger,
            &portfolio.prices,
            &ReconciliationQuery::default(),
        )
        .await,
    );
    let diff_text = reconciliation_diff_json(&diff).to_string();
    for forbidden in [
        "CANARY_RAW_SECRET_999",
        "secret_token",
        "999888777",
        "\"raw\"",
    ] {
        assert!(
            !diff_text.contains(forbidden),
            "reconciliation_diff_json leaked {forbidden}: {diff_text}"
        );
    }

    let dispatcher = portfolio.dispatcher(ToolCapabilities::read_only(), ProposalSource::Assistant);
    for bad_args in [
        json!({ "raw": true }),
        json!({ "include_raw": true }),
        json!({ "api_key": "fake-key" }),
        json!({ "limit": 0 }),
        json!({ "limit": 31 }),
    ] {
        let error = dispatcher
            .dispatch("get_reconciliation_diff", &bad_args)
            .await
            .unwrap_err();
        assert_eq!(error.kind, ToolFailureKind::InvalidArguments, "{bad_args}");
    }

    let outcome = must(
        dispatcher
            .dispatch("get_reconciliation_diff", &json!({}))
            .await,
    );
    let tool_text = outcome.content.to_string();
    for forbidden in [
        "CANARY_RAW_SECRET_999",
        "secret_token",
        "999888777",
        "\"raw\"",
    ] {
        assert!(
            !tool_text.contains(forbidden),
            "get_reconciliation_diff tool leaked {forbidden}: {tool_text}"
        );
    }
}

#[tokio::test]
async fn draft_proposals_enforces_conflict_max_findings_non_proposable_and_recomputed_amounts() {
    let portfolio = Portfolio::seeded().await;
    let initial_events = must(portfolio.ledger.load_all().await).len();

    let mut fills = Vec::new();
    for index in 0..=MAX_RECONCILIATION_PROPOSAL_FINDINGS {
        let occurred_at = day(4, 0) + Duration::minutes(i64::try_from(index).unwrap_or(0));
        let mut fill = trade_fill(
            &format!("bybit:exec:bulk-{index}"),
            ExchangeId::Bybit,
            "SOL",
            "2",
            "100",
            occurred_at,
        );
        if index == 0 {
            fill.amount_usd = Some(decimal("999999"));
        }
        fills.push(fill);
    }

    fills.push(ExchangeFill {
        id: "bybit:deposit:btc-non-usdt".to_string(),
        exchange: ExchangeId::Bybit,
        ingest_channel: IngestChannel::Api,
        account_scope: AccountScope::Fund,
        kind: FillKind::Deposit,
        external_order_id: None,
        external_exec_id: Some("tx-btc-1".to_string()),
        occurred_at: day(5, 1),
        asset: "BTC".to_string(),
        quote_asset: None,
        side: None,
        quantity: decimal("0.5"),
        price_usd: None,
        amount_usd: None,
        fee: Decimal::ZERO,
        fee_asset: None,
        raw: json!({ "coin": "BTC" }),
        imported_at: now(),
    });

    fills.push(ExchangeFill {
        id: "bybit:convert:fee-too-high:out".to_string(),
        exchange: ExchangeId::Bybit,
        ingest_channel: IngestChannel::Api,
        account_scope: AccountScope::Unified,
        kind: FillKind::Convert,
        external_order_id: Some("conv-fee-high".to_string()),
        external_exec_id: None,
        occurred_at: day(5, 2),
        asset: "ETH".to_string(),
        quote_asset: None,
        side: Some(TradeSide::Sell),
        quantity: decimal("1"),
        price_usd: None,
        amount_usd: Some(decimal("100")),
        fee: decimal("100"),
        fee_asset: Some("USDT".to_string()),
        raw: json!({}),
        imported_at: now(),
    });
    fills.push(ExchangeFill {
        id: "bybit:convert:fee-too-high:in".to_string(),
        exchange: ExchangeId::Bybit,
        ingest_channel: IngestChannel::Api,
        account_scope: AccountScope::Unified,
        kind: FillKind::Convert,
        external_order_id: Some("conv-fee-high".to_string()),
        external_exec_id: None,
        occurred_at: day(5, 2),
        asset: "BTC".to_string(),
        quote_asset: None,
        side: Some(TradeSide::Buy),
        quantity: decimal("0.002"),
        price_usd: None,
        amount_usd: None,
        fee: Decimal::ZERO,
        fee_asset: None,
        raw: json!({}),
        imported_at: now(),
    });

    must(portfolio.reconciliation.insert_fills(&fills).await);
    let mut balances = BTreeMap::new();
    balances.insert("USDT".to_string(), decimal("900"));
    must(
        portfolio
            .reconciliation
            .save_balance_snapshot(&WalletBalanceSnapshot {
                id: Uuid::new_v4(),
                exchange: ExchangeId::Bybit,
                account_scope: AccountScope::Unified,
                captured_at: day(6, 0),
                balances,
            })
            .await,
    );

    let mut all_findings = Vec::new();
    let mut cursor = None;
    loop {
        let page = must(
            reconciliation_diff(
                &portfolio.ledger,
                &portfolio.reconciliation,
                &portfolio.reconciliation,
                &portfolio.ledger,
                &portfolio.prices,
                &ReconciliationQuery {
                    limit: MAX_RECONCILE_LIMIT,
                    cursor,
                    ..ReconciliationQuery::default()
                },
            )
            .await,
        );
        all_findings.extend(page.findings);
        cursor = page.next_cursor;
        if cursor.is_none() {
            break;
        }
    }

    let proposable_bulk: Vec<String> = all_findings
        .iter()
        .filter(|finding| {
            finding
                .exchange_ref
                .as_deref()
                .is_some_and(|reference| reference.contains("bulk-"))
        })
        .map(|finding| finding.fingerprint.clone())
        .collect();
    assert_eq!(
        proposable_bulk.len(),
        MAX_RECONCILIATION_PROPOSAL_FINDINGS + 1
    );

    assert!(matches!(
        draft_proposals_from_findings(
            &portfolio.ledger,
            &portfolio.reconciliation,
            &portfolio.reconciliation,
            &portfolio.ledger,
            &portfolio.prices,
            &portfolio.clock,
            &[],
            None,
        )
        .await,
        Err(AppError::InvalidQuery(_))
    ));

    assert!(matches!(
        draft_proposals_from_findings(
            &portfolio.ledger,
            &portfolio.reconciliation,
            &portfolio.reconciliation,
            &portfolio.ledger,
            &portfolio.prices,
            &portfolio.clock,
            &proposable_bulk,
            None,
        )
        .await,
        Err(AppError::InvalidQuery(_))
    ));

    let forged_fp = "a".repeat(64);
    assert!(matches!(
        draft_proposals_from_findings(
            &portfolio.ledger,
            &portfolio.reconciliation,
            &portfolio.reconciliation,
            &portfolio.ledger,
            &portfolio.prices,
            &portfolio.clock,
            &[forged_fp],
            None,
        )
        .await,
        Err(AppError::InvalidQuery(_))
    ));

    for non_proposable_ref in [
        "bybit:deposit:btc-non-usdt",
        "bybit:convert:fee-too-high:out",
    ] {
        let finding = all_findings
            .iter()
            .find(|finding| finding.exchange_ref.as_deref() == Some(non_proposable_ref))
            .unwrap_or_else(|| panic!("missing finding for {non_proposable_ref}"));
        assert!(
            !finding.proposable,
            "finding {non_proposable_ref} must have proposable == false"
        );
        let rejected = draft_proposals_from_findings(
            &portfolio.ledger,
            &portfolio.reconciliation,
            &portfolio.reconciliation,
            &portfolio.ledger,
            &portfolio.prices,
            &portfolio.clock,
            std::slice::from_ref(&finding.fingerprint),
            None,
        )
        .await;
        assert!(
            matches!(rejected, Err(AppError::InvalidQuery(_))),
            "non-proposable finding {non_proposable_ref} must be rejected: {rejected:?}"
        );
    }

    let wallet_gap = all_findings
        .iter()
        .find(|finding| finding.kind == FindingKind::WalletBalanceGap)
        .unwrap_or_else(|| panic!("missing wallet gap"));
    assert!(!wallet_gap.proposable);
    assert!(matches!(
        draft_proposals_from_findings(
            &portfolio.ledger,
            &portfolio.reconciliation,
            &portfolio.reconciliation,
            &portfolio.ledger,
            &portfolio.prices,
            &portfolio.clock,
            std::slice::from_ref(&wallet_gap.fingerprint),
            None,
        )
        .await,
        Err(AppError::InvalidQuery(_))
    ));

    let first_bulk = all_findings
        .iter()
        .find(|finding| {
            finding.exchange_ref.as_deref() == Some("bybit:order:ord-bybit:exec:bulk-0")
        })
        .unwrap_or_else(|| panic!("missing bulk-0"));
    assert!(first_bulk.proposable);

    assert!(matches!(
        draft_proposals_from_findings(
            &portfolio.ledger,
            &portfolio.reconciliation,
            &portfolio.reconciliation,
            &portfolio.ledger,
            &portfolio.prices,
            &portfolio.clock,
            &[
                first_bulk.fingerprint.clone(),
                first_bulk.fingerprint.clone()
            ],
            None,
        )
        .await,
        Err(AppError::InvalidQuery(_))
    ));

    let created = must(
        draft_proposals_from_findings(
            &portfolio.ledger,
            &portfolio.reconciliation,
            &portfolio.reconciliation,
            &portfolio.ledger,
            &portfolio.prices,
            &portfolio.clock,
            std::slice::from_ref(&first_bulk.fingerprint),
            Some("uji keamanan usulan rekonsiliasi"),
        )
        .await,
    );
    assert_eq!(created.proposals.len(), 1);
    assert_eq!(
        created.proposals[0].reconciliation_fingerprint.as_deref(),
        Some(first_bulk.fingerprint.as_str())
    );
    assert_eq!(
        created.proposals[0].draft.amount_usd,
        ledger_core::trade_amount(
            created.proposals[0].draft.quantity.unwrap_or(Decimal::ZERO),
            created.proposals[0]
                .draft
                .price_usd
                .unwrap_or(Decimal::ZERO),
        )
        .unwrap_or(Decimal::ZERO)
    );
    assert_eq!(
        must(portfolio.ledger.load_all().await).len(),
        initial_events
    );

    let conflict = draft_proposals_from_findings(
        &portfolio.ledger,
        &portfolio.reconciliation,
        &portfolio.reconciliation,
        &portfolio.ledger,
        &portfolio.prices,
        &portfolio.clock,
        std::slice::from_ref(&first_bulk.fingerprint),
        None,
    )
    .await;
    assert!(matches!(
        conflict,
        Err(AppError::ProposalConflict { id }) if id == created.batch_id
    ));
    assert_eq!(must(portfolio.ledger.count_pending_batches().await), 1);

    let mut duplicate_proposal = created.proposals[0].clone();
    duplicate_proposal.id = Uuid::new_v4();
    duplicate_proposal.batch_id = Uuid::new_v4();
    let direct_conflict = portfolio
        .ledger
        .insert_proposals(std::slice::from_ref(&duplicate_proposal))
        .await;
    assert!(matches!(
        direct_conflict,
        Err(AppError::ProposalConflict { id }) if id == created.batch_id
    ));
    assert_eq!(must(portfolio.ledger.count_pending_batches().await), 1);
}

#[tokio::test]
async fn zero_price_trade_and_zero_amount_deposit_are_not_marked_proposable() {
    let portfolio = Portfolio::seeded().await;
    must(
        portfolio
            .reconciliation
            .insert_fills(&[
                ExchangeFill {
                    id: "bybit:exec:zero-price".to_string(),
                    exchange: ExchangeId::Bybit,
                    ingest_channel: IngestChannel::Csv,
                    account_scope: AccountScope::Unified,
                    kind: FillKind::Trade,
                    external_order_id: Some("ord-zero-price".to_string()),
                    external_exec_id: Some("zero-price".to_string()),
                    occurred_at: day(5, 3),
                    asset: "SOL".to_string(),
                    quote_asset: Some("USDT".to_string()),
                    side: Some(TradeSide::Buy),
                    quantity: decimal("1"),
                    price_usd: Some(Decimal::ZERO),
                    amount_usd: Some(Decimal::ZERO),
                    fee: Decimal::ZERO,
                    fee_asset: None,
                    raw: json!({}),
                    imported_at: now(),
                },
                ExchangeFill {
                    id: "bybit:deposit:zero-usdt".to_string(),
                    exchange: ExchangeId::Bybit,
                    ingest_channel: IngestChannel::Csv,
                    account_scope: AccountScope::Fund,
                    kind: FillKind::Deposit,
                    external_order_id: None,
                    external_exec_id: None,
                    occurred_at: day(5, 4),
                    asset: "USDT".to_string(),
                    quote_asset: None,
                    side: None,
                    quantity: Decimal::ZERO,
                    price_usd: None,
                    amount_usd: Some(Decimal::ZERO),
                    fee: Decimal::ZERO,
                    fee_asset: None,
                    raw: json!({}),
                    imported_at: now(),
                },
            ])
            .await,
    );

    let diff = must(
        reconciliation_diff(
            &portfolio.ledger,
            &portfolio.reconciliation,
            &portfolio.reconciliation,
            &portfolio.ledger,
            &portfolio.prices,
            &ReconciliationQuery::default(),
        )
        .await,
    );
    let mut bad_proposable = Vec::new();
    for reference in ["bybit:order:ord-zero-price", "bybit:deposit:zero-usdt"] {
        let finding = diff
            .findings
            .iter()
            .find(|item| item.exchange_ref.as_deref() == Some(reference))
            .unwrap_or_else(|| panic!("missing finding {reference}"));
        if finding.proposable {
            bad_proposable.push(reference);
        }
    }
    assert!(
        bad_proposable.is_empty(),
        "unbuildable zero-value findings marked proposable: {bad_proposable:?}"
    );
}

#[tokio::test]
async fn reconciliation_assistant_obeys_privacy_guard_and_question_keyed_cache_isolation() {
    let portfolio = Portfolio::seeded().await;
    let dispatcher = portfolio.dispatcher(ToolCapabilities::read_only(), ProposalSource::Assistant);
    let sleeper = FakeSleeper::default();

    let blocked_client = FakeLlmClient::scripted(vec![text_response("should never run")]);
    let blocked_runtime = portfolio.runtime(
        &blocked_client,
        &sleeper,
        LlmAccess {
            database_class: DatabaseClass::Real,
            billing_tier: LlmBillingTier::Free,
        },
    );
    let blocked = ask_assistant(
        &dispatcher,
        &blocked_runtime,
        &portfolio.llm,
        AskAssistantRequest {
            question: "Jelaskan selisih rekonsiliasi Bybit saya".to_string(),
            locale: AssistantLocale::Id,
            quick_prompt: None,
            history: Vec::new(),
            rpm_saver: false,
        },
    )
    .await;
    assert!(matches!(blocked, Err(AppError::PrivacyBlocked(_))));
    assert_eq!(blocked_client.call_count(), 0);

    let client = FakeLlmClient::scripted(vec![
        json_response(json!({ "intent": "reconciliation", "params": {}, "cacheable": true })),
        response(vec![tool_call("c1", "get_reconciliation_diff", json!({}))]),
        text_response("Jawaban khusus Bybit"),
        json_response(json!({ "intent": "reconciliation", "params": {}, "cacheable": true })),
        text_response("Jawaban khusus Binance"),
        json_response(json!({ "intent": "reconciliation", "params": {}, "cacheable": true })),
    ]);
    let runtime = portfolio.runtime(&client, &sleeper, demo_access());

    let reply_bybit = must(
        ask_assistant(
            &dispatcher,
            &runtime,
            &portfolio.llm,
            AskAssistantRequest {
                question: "Cek selisih Bybit saja".to_string(),
                locale: AssistantLocale::Id,
                quick_prompt: None,
                history: Vec::new(),
                rpm_saver: false,
            },
        )
        .await,
    );
    assert!(!reply_bybit.from_cache);
    assert_eq!(reply_bybit.intent.as_deref(), Some("reconciliation"));
    assert_eq!(reply_bybit.answer_markdown, "Jawaban khusus Bybit");

    let reply_binance = must(
        ask_assistant(
            &dispatcher,
            &runtime,
            &portfolio.llm,
            AskAssistantRequest {
                question: "Cek selisih Binance saja".to_string(),
                locale: AssistantLocale::Id,
                quick_prompt: None,
                history: Vec::new(),
                rpm_saver: false,
            },
        )
        .await,
    );
    assert!(!reply_binance.from_cache);
    assert_eq!(reply_binance.answer_markdown, "Jawaban khusus Binance");

    let reply_bybit_cached = must(
        ask_assistant(
            &dispatcher,
            &runtime,
            &portfolio.llm,
            AskAssistantRequest {
                question: "Cek selisih Bybit saja".to_string(),
                locale: AssistantLocale::Id,
                quick_prompt: None,
                history: Vec::new(),
                rpm_saver: false,
            },
        )
        .await,
    );
    assert!(reply_bybit_cached.from_cache);
    assert_eq!(reply_bybit_cached.answer_markdown, "Jawaban khusus Bybit");

    let version_before = must(
        data_version(
            &portfolio.ledger,
            &portfolio.prices,
            &portfolio.settings,
            &portfolio.reconciliation,
        )
        .await,
    );
    must(
        portfolio
            .reconciliation
            .insert_fills(&[trade_fill(
                "bybit:exec:v2-bump",
                ExchangeId::Bybit,
                "SOL",
                "1",
                "100",
                day(5, 4),
            )])
            .await,
    );
    let version_after_fill = must(
        data_version(
            &portfolio.ledger,
            &portfolio.prices,
            &portfolio.settings,
            &portfolio.reconciliation,
        )
        .await,
    );
    assert_ne!(version_before, version_after_fill);
}
