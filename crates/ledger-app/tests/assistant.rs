mod assistant_support;

use std::time::Duration;

use assistant_support::{
    day, demo_access, json_response, response, text_response, tool_call, FakeLlmClient,
    FakeSleeper, Portfolio,
};
use ledger_app::{
    ask_assistant, data_version, resolve_reconciliation_finding, AccountScope, AppError,
    AskAssistantRequest, AssistantLocale, ChatTurn, ExchangeFill, ExchangeFillStore, ExchangeId,
    FillKind, FinishReason, IngestChannel, LlmCallStatus, LlmClientError, LlmErrorKind,
    LlmOperation, LlmPart, LlmResponse, LlmRole, LlmUsage, ProposalSource, ProposalStore,
    QuickPromptId, ResolutionStatus, ToolCapabilities, TradeSide, WalletBalanceSnapshot,
    MAX_ASSISTANT_QUESTION_CHARS,
};
use rust_decimal::Decimal;
use serde_json::json;
use std::collections::BTreeMap;
use uuid::Uuid;

fn question(text: &str) -> AskAssistantRequest {
    AskAssistantRequest {
        question: text.to_string(),
        locale: AssistantLocale::Id,
        quick_prompt: None,
        history: Vec::new(),
        rpm_saver: false,
    }
}

fn quick(prompt: QuickPromptId) -> AskAssistantRequest {
    AskAssistantRequest {
        quick_prompt: Some(prompt),
        ..question("Ringkas portofolio saya")
    }
}

async fn ask(
    portfolio: &Portfolio,
    client: &FakeLlmClient,
    sleeper: &FakeSleeper,
    input: AskAssistantRequest,
) -> Result<ledger_app::AssistantReply, AppError> {
    let dispatcher = portfolio.dispatcher(ToolCapabilities::full(), ProposalSource::Assistant);
    let runtime = portfolio.runtime(client, sleeper, demo_access());
    ask_assistant(&dispatcher, &runtime, &portfolio.llm, input).await
}

fn operations(portfolio: &Portfolio) -> Vec<(LlmOperation, bool, LlmCallStatus)> {
    portfolio
        .llm
        .calls()
        .unwrap_or_else(|error| panic!("{error:?}"))
        .iter()
        .map(|call| (call.operation, call.cache_hit, call.status))
        .collect()
}

#[tokio::test]
async fn quick_prompts_skip_the_canonicalizer() {
    let portfolio = Portfolio::seeded().await;
    let client = FakeLlmClient::scripted(vec![text_response("Ringkasan singkat.")]);
    let sleeper = FakeSleeper::default();

    let reply = ask(
        &portfolio,
        &client,
        &sleeper,
        quick(QuickPromptId::PortfolioSummary),
    )
    .await
    .unwrap();

    assert_eq!(reply.answer_markdown, "Ringkasan singkat.");
    assert_eq!(reply.intent.as_deref(), Some("portfolio_summary"));
    assert!(!reply.from_cache);
    assert_eq!(reply.model, "fake-model");
    assert_eq!(reply.input_tokens, 100);
    assert_eq!(reply.output_tokens, 20);
    let requests = client.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].model, "main-model");
    assert_eq!(requests[0].effort.as_deref(), Some("low"));
    assert_eq!(requests[0].tools.len(), 7);
    assert_eq!(
        operations(&portfolio),
        vec![(LlmOperation::Chat, false, LlmCallStatus::Ok)]
    );
}

#[tokio::test]
async fn standard_question_text_maps_locally_without_an_extra_request() {
    let portfolio = Portfolio::seeded().await;
    let client = FakeLlmClient::scripted(vec![text_response("Risk.")]);
    let sleeper = FakeSleeper::default();

    let reply = ask(
        &portfolio,
        &client,
        &sleeper,
        AskAssistantRequest {
            locale: AssistantLocale::En,
            ..question("  Analyze RISK over the last   90 days ")
        },
    )
    .await
    .unwrap();

    assert_eq!(reply.intent.as_deref(), Some("risk_90d"));
    assert_eq!(client.call_count(), 1);
}

#[tokio::test]
async fn rpm_saver_uses_the_normalized_question_instead_of_the_canonicalizer() {
    let portfolio = Portfolio::seeded().await;
    let client = FakeLlmClient::scripted(vec![text_response("A."), text_response("B.")]);
    let sleeper = FakeSleeper::default();
    let saver = |text: &str| AskAssistantRequest {
        rpm_saver: true,
        ..question(text)
    };

    let first = ask(&portfolio, &client, &sleeper, saver("Berapa  KAS saya?"))
        .await
        .unwrap();
    let second = ask(&portfolio, &client, &sleeper, saver("berapa kas saya?"))
        .await
        .unwrap();

    assert_eq!(first.intent.as_deref(), Some("normalized_query"));
    assert!(second.from_cache);
    assert_eq!(second.answer_markdown, "A.");
    assert_eq!(client.call_count(), 1);
    assert!(client
        .requests()
        .iter()
        .all(|request| request.model == "main-model"));
}

#[tokio::test]
async fn free_questions_are_canonicalized_by_the_fast_model() {
    let portfolio = Portfolio::seeded().await;
    let client = FakeLlmClient::scripted(vec![
        json_response(
            json!({ "intent": "risk_analysis", "params": { "window": "90d" }, "cacheable": true }),
        ),
        text_response("Risiko sedang."),
    ]);
    let sleeper = FakeSleeper::default();

    let reply = ask(
        &portfolio,
        &client,
        &sleeper,
        question("seberapa berisiko portofolioku?"),
    )
    .await
    .unwrap();

    assert_eq!(reply.intent.as_deref(), Some("risk_analysis"));
    let requests = client.requests();
    assert_eq!(requests[0].model, "fast-model");
    assert!(requests[0].response_schema.is_some());
    assert!(requests[0].tools.is_empty());
    assert_eq!(requests[1].model, "main-model");
    assert_eq!(
        operations(&portfolio),
        vec![
            (LlmOperation::Canonicalize, false, LlmCallStatus::Ok),
            (LlmOperation::Chat, false, LlmCallStatus::Ok)
        ]
    );
}

#[tokio::test]
async fn a_failed_canonicalizer_falls_back_to_the_normalized_question() {
    let portfolio = Portfolio::seeded().await;
    let client =
        FakeLlmClient::scripted(vec![text_response("not json"), text_response("Jawaban.")]);
    let sleeper = FakeSleeper::default();

    let reply = ask(
        &portfolio,
        &client,
        &sleeper,
        question("apa kabar portofolio?"),
    )
    .await
    .unwrap();

    assert_eq!(reply.intent.as_deref(), Some("normalized_query"));
    assert_eq!(reply.answer_markdown, "Jawaban.");
}

#[tokio::test]
async fn identical_questions_on_unchanged_data_are_served_from_cache() {
    let portfolio = Portfolio::seeded().await;
    let client = FakeLlmClient::scripted(vec![text_response("Sekali saja.")]);
    let sleeper = FakeSleeper::default();

    ask(
        &portfolio,
        &client,
        &sleeper,
        quick(QuickPromptId::PortfolioSummary),
    )
    .await
    .unwrap();
    let cached = ask(
        &portfolio,
        &client,
        &sleeper,
        quick(QuickPromptId::PortfolioSummary),
    )
    .await
    .unwrap();

    assert!(cached.from_cache);
    assert_eq!(cached.answer_markdown, "Sekali saja.");
    assert_eq!(cached.input_tokens, 0);
    assert_eq!(cached.output_tokens, 0);
    assert_eq!(client.call_count(), 1);
    let calls = portfolio.llm.calls().unwrap();
    let last = calls.last().unwrap();
    assert!(last.cache_hit);
    assert_eq!(last.input_tokens, Some(0));
    assert_eq!(last.output_tokens, Some(0));
    assert_eq!(last.status, LlmCallStatus::Ok);
}

#[tokio::test]
async fn new_events_prices_or_targets_change_the_data_version_and_miss_the_cache() {
    let portfolio = Portfolio::seeded().await;
    let client = FakeLlmClient::default();
    let sleeper = FakeSleeper::default();
    let version = || {
        data_version(
            &portfolio.ledger,
            &portfolio.prices,
            &portfolio.settings,
            &portfolio.reconciliation,
        )
    };
    let mut versions = vec![version().await.unwrap()];
    assert_eq!(version().await.unwrap(), versions[0]);

    client.push(text_response("v0"));
    ask(&portfolio, &client, &sleeper, quick(QuickPromptId::Risk90d))
        .await
        .unwrap();

    portfolio.record_buy("ABC", "1", "250").await;
    versions.push(version().await.unwrap());
    client.push(text_response("v1"));
    let after_event = ask(&portfolio, &client, &sleeper, quick(QuickPromptId::Risk90d))
        .await
        .unwrap();

    portfolio.set_close("ABC", day(10, 12), "260").await;
    versions.push(version().await.unwrap());
    client.push(text_response("v2"));
    let after_price = ask(&portfolio, &client, &sleeper, quick(QuickPromptId::Risk90d))
        .await
        .unwrap();

    portfolio.set_targets(&[("ABC", "0.4")]).await;
    versions.push(version().await.unwrap());
    client.push(text_response("v3"));
    let after_targets = ask(&portfolio, &client, &sleeper, quick(QuickPromptId::Risk90d))
        .await
        .unwrap();

    for (reply, expected) in [
        (after_event, "v1"),
        (after_price, "v2"),
        (after_targets, "v3"),
    ] {
        assert!(!reply.from_cache);
        assert_eq!(reply.answer_markdown, expected);
    }
    for (index, version) in versions.iter().enumerate() {
        assert!(!versions[index + 1..].contains(version));
    }
    assert_eq!(client.call_count(), 4);
}

#[tokio::test]
async fn tool_sources_record_every_tool_the_model_used() {
    let portfolio = Portfolio::seeded().await;
    let client = FakeLlmClient::scripted(vec![
        response(vec![
            tool_call("c1", "get_summary", json!({})),
            tool_call("c2", "get_positions", json!({ "asset": "ABC" })),
        ]),
        text_response("Kas 1000."),
    ]);
    let sleeper = FakeSleeper::default();

    let reply = ask(
        &portfolio,
        &client,
        &sleeper,
        quick(QuickPromptId::PortfolioSummary),
    )
    .await
    .unwrap();

    let names: Vec<&str> = reply
        .tool_sources
        .iter()
        .map(|source| source.tool_name.as_str())
        .collect();
    assert_eq!(names, vec!["get_summary", "get_positions"]);
    assert!(reply
        .tool_sources
        .iter()
        .all(|source| source.head_seq == Some(3)));
    assert_eq!(reply.input_tokens, 200);
    let second = &client.requests()[1];
    let results: Vec<(&str, bool)> = second
        .messages
        .iter()
        .flat_map(|message| &message.parts)
        .filter_map(|part| match part {
            LlmPart::ToolResult {
                call_id, is_error, ..
            } => Some((call_id.as_str(), *is_error)),
            _ => None,
        })
        .collect();
    assert_eq!(results, vec![("c1", false), ("c2", false)]);
}

#[tokio::test]
async fn the_tool_loop_stops_after_the_round_limit() {
    let portfolio = Portfolio::seeded().await;
    let client = FakeLlmClient::scripted(
        (1..=6)
            .map(|page| response(vec![tool_call("c", "get_events", json!({ "page": page }))]))
            .collect(),
    );
    let sleeper = FakeSleeper::default();

    let stopped = ask(
        &portfolio,
        &client,
        &sleeper,
        quick(QuickPromptId::EventsThisMonth),
    )
    .await;

    assert!(
        matches!(&stopped, Err(AppError::Llm(error)) if error.kind == LlmErrorKind::Malformed),
        "{stopped:?}"
    );
    assert_eq!(client.call_count(), 5);
    assert!(portfolio.llm.cached().unwrap().is_empty());
}

#[tokio::test]
async fn repeated_identical_tool_calls_are_not_executed_again() {
    let portfolio = Portfolio::seeded().await;
    let client = FakeLlmClient::scripted(vec![
        response(vec![tool_call("a", "get_summary", json!({}))]),
        response(vec![tool_call("b", "get_summary", json!({}))]),
        response(vec![tool_call("c", "get_summary", json!({}))]),
        text_response("never"),
    ]);
    let sleeper = FakeSleeper::default();

    let stopped = ask(
        &portfolio,
        &client,
        &sleeper,
        quick(QuickPromptId::PortfolioSummary),
    )
    .await;

    assert!(matches!(stopped, Err(AppError::Llm(_))), "{stopped:?}");
    assert_eq!(client.call_count(), 3);
    let third = &client.requests()[2];
    let duplicate_flagged = third.messages.iter().flat_map(|message| &message.parts).any(
        |part| matches!(part, LlmPart::ToolResult { call_id, is_error: true, .. } if call_id == "b"),
    );
    assert!(duplicate_flagged);
}

#[tokio::test]
async fn too_many_tool_calls_in_one_turn_are_refused() {
    let portfolio = Portfolio::seeded().await;
    let calls: Vec<LlmPart> = (1..=10)
        .map(|page| tool_call(&format!("c{page}"), "get_events", json!({ "page": page })))
        .collect();
    let client = FakeLlmClient::scripted(vec![response(calls), text_response("Selesai.")]);
    let sleeper = FakeSleeper::default();

    let reply = ask(
        &portfolio,
        &client,
        &sleeper,
        quick(QuickPromptId::EventsThisMonth),
    )
    .await
    .unwrap();

    assert_eq!(reply.tool_sources.len(), 8);
    let refused = client.requests()[1]
        .messages
        .iter()
        .flat_map(|message| &message.parts)
        .filter(|part| matches!(part, LlmPart::ToolResult { is_error: true, .. }))
        .count();
    assert_eq!(refused, 2);
}

#[tokio::test]
async fn rate_limits_are_retried_with_the_fake_sleeper() {
    let portfolio = Portfolio::seeded().await;
    let client = FakeLlmClient::scripted(vec![
        Err(LlmClientError::rate_limited(
            Some(Duration::from_secs(3)),
            "slow down",
        )),
        text_response("Setelah tunggu."),
    ]);
    let sleeper = FakeSleeper::default();

    let reply = ask(
        &portfolio,
        &client,
        &sleeper,
        quick(QuickPromptId::PortfolioSummary),
    )
    .await
    .unwrap();

    assert_eq!(reply.answer_markdown, "Setelah tunggu.");
    assert_eq!(sleeper.waits(), vec![Duration::from_secs(3)]);
    assert_eq!(
        operations(&portfolio),
        vec![
            (LlmOperation::Chat, false, LlmCallStatus::RateLimited),
            (LlmOperation::Chat, false, LlmCallStatus::Ok)
        ]
    );
}

#[tokio::test]
async fn retries_back_off_and_give_up_after_the_limit() {
    let portfolio = Portfolio::seeded().await;
    let client = FakeLlmClient::scripted(
        (0..3)
            .map(|_| Err(LlmClientError::rate_limited(None, "busy")))
            .collect(),
    );
    let sleeper = FakeSleeper::default();

    let failed = ask(
        &portfolio,
        &client,
        &sleeper,
        quick(QuickPromptId::PortfolioSummary),
    )
    .await;

    assert!(
        matches!(&failed, Err(AppError::Llm(error)) if error.kind == LlmErrorKind::RateLimited),
        "{failed:?}"
    );
    assert_eq!(
        sleeper.waits(),
        vec![Duration::from_secs(2), Duration::from_secs(4)]
    );
    assert_eq!(client.call_count(), 3);
}

#[tokio::test]
async fn exhausted_quota_and_long_waits_fail_fast() {
    for error in [
        LlmClientError::new(LlmErrorKind::QuotaExhausted, "per day"),
        LlmClientError::rate_limited(Some(Duration::from_secs(45)), "wait long"),
        LlmClientError::rate_limited(Some(Duration::from_secs(20)), "longer than one wait"),
    ] {
        let portfolio = Portfolio::seeded().await;
        let kind = error.kind;
        let client = FakeLlmClient::scripted(vec![Err(error), text_response("never")]);
        let sleeper = FakeSleeper::default();

        let failed = ask(
            &portfolio,
            &client,
            &sleeper,
            quick(QuickPromptId::PortfolioSummary),
        )
        .await;

        assert!(
            matches!(&failed, Err(AppError::Llm(error)) if error.kind == kind),
            "{failed:?}"
        );
        assert!(sleeper.waits().is_empty());
        assert_eq!(client.call_count(), 1);
    }
}

#[tokio::test]
async fn proposals_created_by_the_assistant_are_never_cached() {
    let portfolio = Portfolio::seeded().await;
    let client = FakeLlmClient::scripted(vec![
        response(vec![tool_call(
            "p",
            "propose_events",
            json!({
                "rationale": "buy more",
                "drafts": [{ "event_type": "BUY", "asset": "ABC", "quantity": "1",
                              "price_usd": "250", "occurred_at": "2026-07-10T12:00:00Z" }]
            }),
        )]),
        text_response("Usulan dibuat."),
    ]);
    let sleeper = FakeSleeper::default();

    let reply = ask(
        &portfolio,
        &client,
        &sleeper,
        quick(QuickPromptId::RebalanceToTarget),
    )
    .await
    .unwrap();

    let batch_id = reply.created_proposal_batch_id.unwrap();
    let batch = portfolio.ledger.load_batch(batch_id).await.unwrap();
    assert_eq!(batch[0].source, ProposalSource::Assistant);
    assert!(portfolio.llm.cached().unwrap().is_empty());
}

#[tokio::test]
async fn history_is_trimmed_and_makes_free_questions_uncacheable() {
    let portfolio = Portfolio::seeded().await;
    let client = FakeLlmClient::scripted(vec![text_response("Satu."), text_response("Dua.")]);
    let sleeper = FakeSleeper::default();
    let history: Vec<ChatTurn> = (0..10)
        .map(|turn| ChatTurn {
            role: if turn % 2 == 0 {
                LlmRole::User
            } else {
                LlmRole::Model
            },
            text: format!("giliran {turn}"),
        })
        .collect();
    let input = AskAssistantRequest {
        rpm_saver: true,
        history,
        ..question("lalu bagaimana?")
    };

    ask(&portfolio, &client, &sleeper, input.clone())
        .await
        .unwrap();
    let again = ask(&portfolio, &client, &sleeper, input).await.unwrap();

    assert!(!again.from_cache);
    let request = &client.requests()[0];
    assert_eq!(request.messages.len(), 7);
    assert_eq!(
        request.messages[0].parts,
        vec![LlmPart::Text("giliran 4".to_string())]
    );
}

#[tokio::test]
async fn overlong_or_empty_questions_are_rejected_before_any_request() {
    let portfolio = Portfolio::seeded().await;
    let client = FakeLlmClient::default();
    let sleeper = FakeSleeper::default();

    for text in ["x".repeat(2001), "   ".to_string()] {
        let rejected = ask(&portfolio, &client, &sleeper, question(&text)).await;
        assert!(
            matches!(rejected, Err(AppError::InvalidQuery(_))),
            "{rejected:?}"
        );
    }
    assert_eq!(client.call_count(), 0);
}

#[tokio::test]
async fn a_tampered_ledger_fails_closed_before_any_request() {
    let portfolio = Portfolio::seeded().await;
    portfolio.tamper().await;
    let client = FakeLlmClient::scripted(vec![text_response("never")]);
    let sleeper = FakeSleeper::default();

    for input in [
        quick(QuickPromptId::PortfolioSummary),
        question("berapa kas saya?"),
    ] {
        let refused = ask(&portfolio, &client, &sleeper, input).await;
        assert!(
            matches!(refused, Err(AppError::Tampered { .. })),
            "{refused:?}"
        );
    }
    assert_eq!(client.call_count(), 0);
    assert!(portfolio.llm.calls().unwrap().is_empty());
}

#[test]
fn quick_prompt_ids_use_the_ui_wire_codes() {
    let codes: Vec<String> = QuickPromptId::ALL
        .iter()
        .map(|prompt| serde_json::to_string(prompt).unwrap())
        .collect();
    assert_eq!(
        codes,
        [
            "\"portfolio_summary\"",
            "\"risk_90d\"",
            "\"allocation_drift\"",
            "\"rebalance_to_target\"",
            "\"events_this_month\"",
            "\"data_quality\""
        ]
    );
    for prompt in QuickPromptId::ALL {
        assert_eq!(prompt.intent(), serde_json::to_value(prompt).unwrap());
    }
}

#[tokio::test]
async fn quick_prompts_map_the_same_way_in_both_languages() {
    let portfolio = Portfolio::seeded().await;
    let client = FakeLlmClient::scripted(vec![text_response("Sekali."), text_response("Once.")]);
    let sleeper = FakeSleeper::default();

    let indonesian = ask(
        &portfolio,
        &client,
        &sleeper,
        quick(QuickPromptId::DataQuality),
    )
    .await
    .unwrap();
    let english = ask(
        &portfolio,
        &client,
        &sleeper,
        AskAssistantRequest {
            locale: AssistantLocale::En,
            question: "Which assets need a price check?".to_string(),
            ..quick(QuickPromptId::DataQuality)
        },
    )
    .await
    .unwrap();

    assert_eq!(indonesian.intent, english.intent);
    assert!(!english.from_cache);
    assert_eq!(client.call_count(), 2);
}

fn canonical(
    intent: &str,
    params: serde_json::Value,
    cacheable: bool,
) -> Result<LlmResponse, LlmClientError> {
    json_response(json!({ "intent": intent, "params": params, "cacheable": cacheable }))
}

#[tokio::test]
async fn questions_with_details_beyond_the_canonical_params_never_share_a_cache_entry() {
    for intent in ["simulate_trim", "rebalance_simulation", "events_summary"] {
        let portfolio = Portfolio::seeded().await;
        let client = FakeLlmClient::scripted(vec![
            canonical(intent, json!({ "asset": "ABC" }), true),
            text_response("Jawaban sepuluh persen."),
            canonical(intent, json!({ "asset": "ABC" }), true),
            text_response("Jawaban lima puluh persen."),
            canonical(intent, json!({ "asset": "ABC" }), true),
        ]);
        let sleeper = FakeSleeper::default();

        let first = ask(
            &portfolio,
            &client,
            &sleeper,
            question("Simulasikan potong 10% ABC"),
        )
        .await
        .unwrap();
        let second = ask(
            &portfolio,
            &client,
            &sleeper,
            question("Simulasikan potong 50% ABC"),
        )
        .await
        .unwrap();
        let repeat = ask(
            &portfolio,
            &client,
            &sleeper,
            question("Simulasikan potong 10% ABC"),
        )
        .await
        .unwrap();

        assert_eq!(first.intent.as_deref(), Some(intent));
        assert!(!second.from_cache, "{intent}");
        assert_eq!(second.answer_markdown, "Jawaban lima puluh persen.");
        assert!(repeat.from_cache, "{intent}");
        assert_eq!(repeat.answer_markdown, "Jawaban sepuluh persen.");
    }
}

#[tokio::test]
async fn an_uncacheable_other_question_stays_uncached() {
    let portfolio = Portfolio::seeded().await;
    let client = FakeLlmClient::scripted(vec![
        canonical("other", json!({}), false),
        text_response("Bisa sebutkan detailnya?"),
        canonical("other", json!({}), false),
        text_response("Sekali lagi."),
    ]);
    let sleeper = FakeSleeper::default();

    ask(
        &portfolio,
        &client,
        &sleeper,
        question("tolong catat sesuatu"),
    )
    .await
    .unwrap();
    let again = ask(
        &portfolio,
        &client,
        &sleeper,
        question("tolong catat sesuatu"),
    )
    .await
    .unwrap();

    assert!(!again.from_cache);
    assert_eq!(again.answer_markdown, "Sekali lagi.");
    assert!(portfolio.llm.cached().unwrap().is_empty());
}

#[tokio::test]
async fn failed_tool_calls_count_toward_the_turn_limit() {
    let portfolio = Portfolio::seeded().await;
    let calls: Vec<LlmPart> = (1..=10)
        .map(|page| {
            tool_call(
                &format!("c{page}"),
                "get_events",
                json!({ "page": page, "size": 999 }),
            )
        })
        .collect();
    let client = FakeLlmClient::scripted(vec![response(calls), text_response("Selesai.")]);
    let sleeper = FakeSleeper::default();

    ask(
        &portfolio,
        &client,
        &sleeper,
        quick(QuickPromptId::EventsThisMonth),
    )
    .await
    .unwrap();

    let limited = client.requests()[1]
        .messages
        .iter()
        .flat_map(|message| &message.parts)
        .filter(|part| {
            matches!(part, LlmPart::ToolResult { content, is_error: true, .. }
                if content.to_string().contains("batas panggilan tool"))
        })
        .count();
    assert_eq!(limited, 2);
}

#[tokio::test]
async fn long_questions_are_cached_under_a_short_key() {
    let portfolio = Portfolio::seeded().await;
    let client = FakeLlmClient::scripted(vec![text_response("Jawaban.")]);
    let sleeper = FakeSleeper::default();
    let long_question = "\u{1F600}".repeat(MAX_ASSISTANT_QUESTION_CHARS);

    ask(
        &portfolio,
        &client,
        &sleeper,
        AskAssistantRequest {
            rpm_saver: true,
            ..question(&long_question)
        },
    )
    .await
    .unwrap();

    let cached = portfolio.llm.cached().unwrap();
    assert_eq!(cached.len(), 1);
    assert!(
        cached[0].params.to_string().len() < 256,
        "{}",
        cached[0].params
    );
}

#[tokio::test]
async fn truncated_answers_are_not_cached() {
    let portfolio = Portfolio::seeded().await;
    let truncated = Ok(LlmResponse {
        model: "fake-model".to_string(),
        parts: vec![LlmPart::Text("Jawaban terpotong".to_string())],
        usage: LlmUsage::default(),
        finish_reason: FinishReason::MaxTokens,
    });
    let client = FakeLlmClient::scripted(vec![truncated, text_response("Lengkap.")]);
    let sleeper = FakeSleeper::default();

    ask(
        &portfolio,
        &client,
        &sleeper,
        quick(QuickPromptId::PortfolioSummary),
    )
    .await
    .unwrap();
    let again = ask(
        &portfolio,
        &client,
        &sleeper,
        quick(QuickPromptId::PortfolioSummary),
    )
    .await
    .unwrap();

    assert!(!again.from_cache);
    assert_eq!(again.answer_markdown, "Lengkap.");
}

#[tokio::test]
async fn reconciliation_changes_update_data_version_and_reconciliation_intent_is_question_keyed() {
    let portfolio = Portfolio::seeded().await;
    let version = || {
        data_version(
            &portfolio.ledger,
            &portfolio.prices,
            &portfolio.settings,
            &portfolio.reconciliation,
        )
    };
    let v0 = version().await.unwrap();

    let fill = ExchangeFill {
        id: "bybit:exec:e1".to_string(),
        exchange: ExchangeId::Bybit,
        ingest_channel: IngestChannel::Api,
        account_scope: AccountScope::Unified,
        kind: FillKind::Trade,
        external_order_id: Some("ord-1".to_string()),
        external_exec_id: Some("e1".to_string()),
        occurred_at: day(4, 10),
        asset: "ABC".to_string(),
        quote_asset: Some("USDT".to_string()),
        side: Some(TradeSide::Buy),
        quantity: Decimal::ONE,
        price_usd: Some(Decimal::from(200)),
        amount_usd: Some(Decimal::from(200)),
        fee: Decimal::ZERO,
        fee_asset: None,
        raw: json!({ "execId": "e1" }),
        imported_at: day(10, 12),
    };
    portfolio
        .reconciliation
        .insert_fills(&[fill])
        .await
        .unwrap();
    let v1 = version().await.unwrap();
    assert_ne!(v0, v1);

    let mut balances = BTreeMap::new();
    balances.insert("USDT".to_string(), Decimal::from(1000));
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
    let v2 = version().await.unwrap();
    assert_ne!(v1, v2);

    let fingerprint = "a".repeat(64);
    resolve_reconciliation_finding(
        &portfolio.reconciliation,
        &portfolio.clock,
        &fingerprint,
        ResolutionStatus::Ignored,
        "diabaikan untuk uji",
        None,
    )
    .await
    .unwrap();
    let v3 = version().await.unwrap();
    assert_ne!(v2, v3);

    let client = FakeLlmClient::scripted(vec![
        json_response(json!({ "intent": "reconciliation", "params": {}, "cacheable": true })),
        text_response("Selisih BTC."),
        json_response(json!({ "intent": "reconciliation", "params": {}, "cacheable": true })),
        text_response("Selisih USDT."),
        json_response(json!({ "intent": "reconciliation", "params": {}, "cacheable": true })),
    ]);
    let sleeper = FakeSleeper::default();

    let first = ask(&portfolio, &client, &sleeper, question("Cek selisih BTC"))
        .await
        .unwrap();
    let second = ask(&portfolio, &client, &sleeper, question("Cek selisih USDT"))
        .await
        .unwrap();
    let repeat_first = ask(&portfolio, &client, &sleeper, question("Cek selisih BTC"))
        .await
        .unwrap();

    assert_eq!(first.intent.as_deref(), Some("reconciliation"));
    assert!(!first.from_cache);
    assert_eq!(first.answer_markdown, "Selisih BTC.");
    assert!(!second.from_cache);
    assert_eq!(second.answer_markdown, "Selisih USDT.");
    assert!(repeat_first.from_cache);
    assert_eq!(repeat_first.answer_markdown, "Selisih BTC.");
}
