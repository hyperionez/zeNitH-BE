mod assistant_support;

use assistant_support::{json_response, text_response, FakeLlmClient, FakeSleeper, Portfolio};
use ledger_app::{
    ask_assistant, check_llm_privacy, classify_other_categories_with_llm,
    import_csv_with_llm_mapping, import_screenshot, AppError, AskAssistantRequest, AssistantLocale,
    DatabaseClass, LlmAccess, LlmBillingTier, PrivacyBlockReason, ProposalSource, QuickPromptId,
    ToolCapabilities,
};
use serde_json::json;

const UNKNOWN_CSV: &[u8] = b"When,Kind,Coin,Qty,Unit Price\n2026-07-01 10:00:00,BUY,ABC,1,2\n";
const PNG: &[u8] = b"\x89PNG\r\n\x1a\n0000";

#[derive(Debug, Clone, Copy)]
enum EntryPoint {
    Assistant,
    Screenshot,
    CsvMapping,
    Categories,
}

const ENTRY_POINTS: [EntryPoint; 4] = [
    EntryPoint::Assistant,
    EntryPoint::Screenshot,
    EntryPoint::CsvMapping,
    EntryPoint::Categories,
];

fn access(database_class: DatabaseClass, billing_tier: LlmBillingTier) -> LlmAccess {
    LlmAccess {
        database_class,
        billing_tier,
    }
}

fn reply_for(
    entry: EntryPoint,
) -> Vec<Result<ledger_app::LlmResponse, ledger_app::LlmClientError>> {
    match entry {
        EntryPoint::Assistant => vec![text_response("Ringkas.")],
        EntryPoint::Screenshot => vec![json_response(json!({ "transactions": [{
            "event_type": "BUY", "occurred_at": "2026-07-06T08:00:00Z", "asset": "ABC",
            "quantity": "1", "price_usd": "2", "confidence": "high"
        }] }))],
        EntryPoint::CsvMapping => vec![json_response(json!({
            "occurred_at": "When", "type": "Kind", "asset": "Coin",
            "quantity": "Qty", "price_usd": "Unit Price"
        }))],
        EntryPoint::Categories => vec![json_response(json!({ "categories": [] }))],
    }
}

async fn run(
    portfolio: &Portfolio,
    client: &FakeLlmClient,
    access: LlmAccess,
    entry: EntryPoint,
) -> Result<(), AppError> {
    let sleeper = FakeSleeper::default();
    let runtime = portfolio.runtime(client, &sleeper, access);
    match entry {
        EntryPoint::Assistant => {
            let dispatcher =
                portfolio.dispatcher(ToolCapabilities::full(), ProposalSource::Assistant);
            ask_assistant(
                &dispatcher,
                &runtime,
                &portfolio.llm,
                AskAssistantRequest {
                    question: "Ringkas portofolio saya".to_string(),
                    locale: AssistantLocale::Id,
                    quick_prompt: Some(QuickPromptId::PortfolioSummary),
                    history: Vec::new(),
                    rpm_saver: false,
                },
            )
            .await
            .map(drop)
        }
        EntryPoint::Screenshot => {
            import_screenshot(&portfolio.ledger, &portfolio.clock, &runtime, PNG)
                .await
                .map(drop)
        }
        EntryPoint::CsvMapping => {
            import_csv_with_llm_mapping(&portfolio.ledger, &portfolio.clock, &runtime, UNKNOWN_CSV)
                .await
                .map(drop)
        }
        EntryPoint::Categories => classify_other_categories_with_llm(
            &portfolio.ledger,
            &portfolio.settings,
            &portfolio.categories,
            &runtime,
            &portfolio.clock,
        )
        .await
        .map(drop),
    }
}

#[test]
fn only_the_free_tier_on_the_real_ledger_is_blocked() {
    for (database_class, billing_tier, allowed) in [
        (DatabaseClass::Demo, LlmBillingTier::Free, true),
        (DatabaseClass::Demo, LlmBillingTier::Paid, true),
        (DatabaseClass::Real, LlmBillingTier::Paid, true),
        (DatabaseClass::Real, LlmBillingTier::Free, false),
    ] {
        let checked = check_llm_privacy(database_class, billing_tier);
        assert_eq!(
            checked.is_ok(),
            allowed,
            "{database_class:?} {billing_tier:?}"
        );
        if !allowed {
            assert_eq!(checked, Err(PrivacyBlockReason::FreeTierOnRealDatabase));
        }
    }
}

#[tokio::test]
async fn every_llm_entry_point_is_blocked_before_any_request_on_real_free() {
    for entry in ENTRY_POINTS {
        let portfolio = Portfolio::seeded().await;
        let client = FakeLlmClient::scripted(reply_for(entry));

        let blocked = run(
            &portfolio,
            &client,
            access(DatabaseClass::Real, LlmBillingTier::Free),
            entry,
        )
        .await;

        assert!(
            matches!(
                blocked,
                Err(AppError::PrivacyBlocked(
                    PrivacyBlockReason::FreeTierOnRealDatabase
                ))
            ),
            "{entry:?}: {blocked:?}"
        );
        assert_eq!(client.call_count(), 0, "{entry:?}");
        assert!(portfolio.llm.calls().unwrap().is_empty(), "{entry:?}");
        assert!(portfolio.llm.cached().unwrap().is_empty(), "{entry:?}");
    }
}

#[tokio::test]
async fn every_llm_entry_point_reaches_the_model_on_the_allowed_combinations() {
    for (database_class, billing_tier) in [
        (DatabaseClass::Demo, LlmBillingTier::Free),
        (DatabaseClass::Demo, LlmBillingTier::Paid),
        (DatabaseClass::Real, LlmBillingTier::Paid),
    ] {
        for entry in ENTRY_POINTS {
            let portfolio = Portfolio::seeded().await;
            let client = FakeLlmClient::scripted(reply_for(entry));

            run(
                &portfolio,
                &client,
                access(database_class, billing_tier),
                entry,
            )
            .await
            .unwrap_or_else(|error| panic!("{entry:?}: {error}"));

            assert_eq!(client.call_count(), 1, "{entry:?}");
        }
    }
}
