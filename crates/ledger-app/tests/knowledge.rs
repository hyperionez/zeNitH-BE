mod assistant_support;

use std::sync::Mutex;

use assistant_support::{demo_access, now, text_response, FakeLlmClient, FakeSleeper, Portfolio};
use chrono::Duration;
use ledger_app::{
    ask_assistant, data_version, AskAssistantRequest, AssistantLocale, KnowledgeChunk,
    KnowledgeCitation, KnowledgeDocType, KnowledgeError, KnowledgeErrorKind, KnowledgeQuery,
    KnowledgeResult, KnowledgeSearch, KnowledgeStatus, KnowledgeSuggestion, NoKnowledgeSearch,
    ProposalSource, ToolCapabilities, ToolCitation, ToolFailureKind, MAX_KNOWLEDGE_ASSET_CHARS,
    MAX_KNOWLEDGE_QUERY_CHARS,
};
use serde_json::json;
use uuid::Uuid;

struct RecordingKnowledgeSearch {
    outcome: Mutex<Result<KnowledgeResult, KnowledgeError>>,
    recorded: Mutex<Vec<KnowledgeQuery>>,
}

impl RecordingKnowledgeSearch {
    fn returning(outcome: Result<KnowledgeResult, KnowledgeError>) -> Self {
        Self {
            outcome: Mutex::new(outcome),
            recorded: Mutex::default(),
        }
    }

    fn queries(&self) -> Vec<KnowledgeQuery> {
        self.recorded
            .lock()
            .unwrap_or_else(|error| panic!("{error:?}"))
            .clone()
    }
}

impl KnowledgeSearch for RecordingKnowledgeSearch {
    async fn search(&self, query: &KnowledgeQuery) -> Result<KnowledgeResult, KnowledgeError> {
        self.recorded
            .lock()
            .unwrap_or_else(|error| panic!("{error:?}"))
            .push(query.clone());
        self.outcome
            .lock()
            .unwrap_or_else(|error| panic!("{error:?}"))
            .clone()
    }
}

fn sample_chunk(title: &str, source_path: &str, score: f64, offset_days: i64) -> KnowledgeChunk {
    KnowledgeChunk {
        chunk_id: Uuid::new_v4(),
        doc_id: Uuid::new_v4(),
        title: title.to_string(),
        source_path: source_path.to_string(),
        doc_type: KnowledgeDocType::Thesis,
        asset: Some("BTC".to_string()),
        written_at: now() - Duration::days(offset_days),
        section: "Supply".to_string(),
        content: "Halving cuts new supply.".to_string(),
        score,
    }
}

fn ok_result(chunks: Vec<KnowledgeChunk>) -> KnowledgeResult {
    let best_score = chunks.iter().map(|chunk| chunk.score).reduce(f64::max);
    KnowledgeResult {
        status: KnowledgeStatus::Ok,
        cached: false,
        index_version: 4,
        attempts: 1,
        chunks,
        best_score,
        suggestion: None,
    }
}

#[tokio::test]
async fn search_knowledge_validates_arguments_deduplicates_doc_types_and_clamps_future_as_of() {
    let portfolio = Portfolio::seeded().await;
    let fake = RecordingKnowledgeSearch::returning(Ok(ok_result(vec![sample_chunk(
        "Bitcoin Thesis",
        "thesis/btc.md",
        0.8156,
        5,
    )])));
    let dispatcher = portfolio.dispatcher_with_knowledge(
        &fake,
        ToolCapabilities::read_only(),
        ProposalSource::Assistant,
    );

    let max_query = "a".repeat(MAX_KNOWLEDGE_QUERY_CHARS);
    let over_query = "a".repeat(MAX_KNOWLEDGE_QUERY_CHARS + 1);
    let over_asset = "A".repeat(MAX_KNOWLEDGE_ASSET_CHARS + 1);

    for invalid_arguments in [
        json!({ "query": "" }),
        json!({ "query": "   \t\n  " }),
        json!({ "query": "halving\0btc" }),
        json!({ "query": over_query }),
        json!({ "query": "halving", "asset": "" }),
        json!({ "query": "halving", "asset": "   " }),
        json!({ "query": "halving", "asset": "BTC ETH" }),
        json!({ "query": "halving", "asset": over_asset }),
        json!({ "query": "halving", "top_k": 0 }),
        json!({ "query": "halving", "top_k": 11 }),
        json!({ "query": "halving", "doc_types": ["unknown_kind"] }),
        json!({ "query": "halving", "unexpected": true }),
    ] {
        let failed = match dispatcher
            .dispatch("search_knowledge", &invalid_arguments)
            .await
        {
            Ok(outcome) => {
                panic!("invalid arguments should be rejected: {invalid_arguments} -> {outcome:?}")
            }
            Err(failed) => failed,
        };
        assert_eq!(
            failed.kind,
            ToolFailureKind::InvalidArguments,
            "{invalid_arguments}"
        );
    }

    let past = now() - Duration::days(3);
    let future = now() + Duration::days(30);

    let first = dispatcher
        .dispatch(
            "search_knowledge",
            &json!({
                "query": format!("  {max_query}  "),
                "as_of": future,
                "doc_types": ["research", "thesis", "research", "ai_analysis"],
                "asset": " btc ",
                "top_k": 10
            }),
        )
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    assert_eq!(first.content["status"], "ok");
    assert_eq!(first.content["as_of"], json!(now()));

    let second = dispatcher
        .dispatch(
            "search_knowledge",
            &json!({
                "query": "minimum top_k",
                "as_of": past,
                "top_k": 1
            }),
        )
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    assert_eq!(second.content["as_of"], json!(past));

    let third = dispatcher
        .dispatch("search_knowledge", &json!({ "query": "default values" }))
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    assert_eq!(third.content["as_of"], json!(now()));

    let recorded = fake.queries();
    assert_eq!(recorded.len(), 3);
    assert_eq!(recorded[0].query, max_query);
    assert_eq!(recorded[0].as_of, now());
    assert_eq!(
        recorded[0].doc_types,
        vec![
            KnowledgeDocType::Thesis,
            KnowledgeDocType::Research,
            KnowledgeDocType::AiAnalysis,
        ]
    );
    assert_eq!(recorded[0].asset.as_deref(), Some("BTC"));
    assert_eq!(recorded[0].top_k, 10);

    assert_eq!(recorded[1].as_of, past);
    assert_eq!(recorded[1].top_k, 1);

    assert_eq!(recorded[2].as_of, now());
    assert_eq!(recorded[2].top_k, 5);
    assert!(recorded[2].doc_types.is_empty());
    assert_eq!(recorded[2].asset, None);
}

#[tokio::test]
async fn search_knowledge_rejects_nul_character_in_asset() {
    let portfolio = Portfolio::seeded().await;
    let fake = RecordingKnowledgeSearch::returning(Ok(ok_result(Vec::new())));
    let dispatcher = portfolio.dispatcher_with_knowledge(
        &fake,
        ToolCapabilities::read_only(),
        ProposalSource::Assistant,
    );

    for bad_asset in ["BTC\0", "BTC\x07", "\x1fBTC", "BTC\x7f"] {
        let result = dispatcher
            .dispatch(
                "search_knowledge",
                &json!({ "query": "halving", "asset": bad_asset }),
            )
            .await;
        let failure = match result {
            Ok(outcome) => {
                panic!("expected invalid arguments for {bad_asset:?}, got outcome: {outcome:?}")
            }
            Err(failure) => failure,
        };
        assert_eq!(failure.kind, ToolFailureKind::InvalidArguments);
    }
    assert!(fake.queries().is_empty());
}

#[tokio::test]
async fn search_knowledge_formats_passages_deduplicates_citations_and_maps_errors() {
    let portfolio = Portfolio::seeded().await;
    let chunk_one = sample_chunk("Bitcoin Thesis", "thesis/btc.md", 0.8156, 5);
    let chunk_two = sample_chunk("Bitcoin Thesis", "thesis/btc.md", 0.7004, 5);
    let chunk_three = sample_chunk("Macro Journal", "journal/macro.md", 0.5, 2);
    let fake_ok = RecordingKnowledgeSearch::returning(Ok(ok_result(vec![
        chunk_one.clone(),
        chunk_two,
        chunk_three.clone(),
    ])));
    let dispatcher_ok = portfolio.dispatcher_with_knowledge(
        &fake_ok,
        ToolCapabilities::full(),
        ProposalSource::Assistant,
    );

    let outcome = dispatcher_ok
        .dispatch("search_knowledge", &json!({ "query": "halving" }))
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));

    assert_eq!(outcome.content["status"], "ok");
    assert_eq!(outcome.content["index_version"], 4);
    assert_eq!(outcome.content["missing_notes"], json!(null));
    let passages = outcome.content["passages"]
        .as_array()
        .unwrap_or_else(|| panic!("passages bukan array"));
    assert_eq!(passages.len(), 3);
    assert_eq!(passages[0]["title"], "Bitcoin Thesis");
    assert_eq!(passages[0]["doc_type"], "thesis");
    assert_eq!(passages[0]["asset"], "BTC");
    assert_eq!(passages[0]["section"], "Supply");
    assert_eq!(passages[0]["source_path"], "thesis/btc.md");
    assert_eq!(passages[0]["text"], "Halving cuts new supply.");
    assert_eq!(passages[0]["relevance"], "0.816");
    assert_eq!(passages[1]["relevance"], "0.7");
    assert_eq!(passages[2]["relevance"], "0.5");

    assert_eq!(
        outcome.citation.documents,
        vec![
            KnowledgeCitation {
                title: chunk_one.title,
                source_path: chunk_one.source_path,
                written_at: chunk_one.written_at,
            },
            KnowledgeCitation {
                title: chunk_three.title,
                source_path: chunk_three.source_path,
                written_at: chunk_three.written_at,
            },
        ]
    );

    let weak = sample_chunk("Weak Match", "research/weak.md", 0.214, 10);
    let fake_insufficient = RecordingKnowledgeSearch::returning(Ok(KnowledgeResult {
        status: KnowledgeStatus::Insufficient,
        cached: false,
        index_version: 4,
        attempts: 2,
        chunks: vec![weak.clone()],
        best_score: Some(0.214),
        suggestion: Some(KnowledgeSuggestion {
            topic: "staking eth".to_string(),
            doc_types: vec![KnowledgeDocType::Thesis],
            asset: Some("ETH".to_string()),
            written_before: now(),
        }),
    }));
    let dispatcher_insufficient = portfolio.dispatcher_with_knowledge(
        &fake_insufficient,
        ToolCapabilities::full(),
        ProposalSource::Assistant,
    );
    let insufficient = dispatcher_insufficient
        .dispatch("search_knowledge", &json!({ "query": "staking eth" }))
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    assert_eq!(insufficient.content["status"], "insufficient");
    assert_eq!(insufficient.content["passages"][0]["relevance"], "0.214");
    assert_eq!(
        insufficient.content["missing_notes"]["topic"],
        "staking eth"
    );
    assert_eq!(
        insufficient.content["missing_notes"]["doc_types"],
        json!(["thesis"])
    );
    assert_eq!(insufficient.content["missing_notes"]["asset"], "ETH");
    assert_eq!(insufficient.citation.documents.len(), 1);
    assert_eq!(
        insufficient.citation.documents[0].source_path,
        weak.source_path
    );

    for (error_kind, expected_failure) in [
        (
            KnowledgeErrorKind::Rejected,
            ToolFailureKind::InvalidArguments,
        ),
        (KnowledgeErrorKind::Unavailable, ToolFailureKind::Failed),
        (KnowledgeErrorKind::Malformed, ToolFailureKind::Failed),
    ] {
        let failing = RecordingKnowledgeSearch::returning(Err(KnowledgeError::new(
            error_kind,
            "simulated failure",
        )));
        let dispatcher = portfolio.dispatcher_with_knowledge(
            &failing,
            ToolCapabilities::full(),
            ProposalSource::Assistant,
        );
        let failure = match dispatcher
            .dispatch("search_knowledge", &json!({ "query": "halving" }))
            .await
        {
            Ok(outcome) => panic!("expected error, got {outcome:?}"),
            Err(failure) => failure,
        };
        assert_eq!(failure.kind, expected_failure);
        assert_eq!(failure.message, "simulated failure");
    }

    let disabled_dispatcher = portfolio.dispatcher_with_knowledge(
        &NoKnowledgeSearch,
        ToolCapabilities::full(),
        ProposalSource::Assistant,
    );
    let no_search_failure = match disabled_dispatcher
        .dispatch("search_knowledge", &json!({ "query": "halving" }))
        .await
    {
        Ok(outcome) => panic!("expected failure, got {outcome:?}"),
        Err(failure) => failure,
    };
    assert_eq!(no_search_failure.kind, ToolFailureKind::Failed);
}

#[tokio::test]
async fn knowledge_index_version_changes_data_version_and_invalidates_assistant_cache() {
    let portfolio = Portfolio::seeded().await;
    let before = data_version(
        &portfolio.ledger,
        &portfolio.prices,
        &portfolio.settings,
        &portfolio.reconciliation,
    )
    .await
    .unwrap_or_else(|error| panic!("{error:?}"));

    portfolio.reconciliation.set_knowledge_index_version(1);
    let after = data_version(
        &portfolio.ledger,
        &portfolio.prices,
        &portfolio.settings,
        &portfolio.reconciliation,
    )
    .await
    .unwrap_or_else(|error| panic!("{error:?}"));
    assert_ne!(before, after);

    let client = FakeLlmClient::scripted(vec![
        text_response("Jawaban versi 1."),
        text_response("Jawaban versi 2."),
    ]);
    let sleeper = FakeSleeper::default();
    let request = || AskAssistantRequest {
        question: "Apa tesis BTC saya?".to_string(),
        locale: AssistantLocale::Id,
        quick_prompt: None,
        history: Vec::new(),
        rpm_saver: true,
    };
    let dispatcher = portfolio.dispatcher(ToolCapabilities::full(), ProposalSource::Assistant);
    let runtime = portfolio.runtime(&client, &sleeper, demo_access());

    let first = ask_assistant(&dispatcher, &runtime, &portfolio.llm, request())
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    assert!(!first.from_cache);
    assert_eq!(first.answer_markdown, "Jawaban versi 1.");

    let cached = ask_assistant(&dispatcher, &runtime, &portfolio.llm, request())
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    assert!(cached.from_cache);
    assert_eq!(cached.answer_markdown, "Jawaban versi 1.");
    assert_eq!(client.call_count(), 1);

    portfolio.reconciliation.set_knowledge_index_version(2);
    let refreshed = ask_assistant(&dispatcher, &runtime, &portfolio.llm, request())
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    assert!(!refreshed.from_cache);
    assert_eq!(refreshed.answer_markdown, "Jawaban versi 2.");
    assert_eq!(client.call_count(), 2);
}

#[test]
fn legacy_tool_citation_without_documents_deserializes_cleanly() {
    let legacy_json = json!({
        "tool_name": "get_summary",
        "arguments_summary": "{}",
        "head_seq": 3
    });
    let citation: ToolCitation =
        serde_json::from_value(legacy_json).unwrap_or_else(|error| panic!("{error:?}"));
    assert_eq!(citation.tool_name, "get_summary");
    assert_eq!(citation.arguments_summary, "{}");
    assert_eq!(citation.head_seq, Some(3));
    assert!(citation.documents.is_empty());
}
