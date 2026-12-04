mod assistant_support;

use std::collections::BTreeMap;

use assistant_support::{demo_access, json_response, now, FakeLlmClient, FakeSleeper, Portfolio};
use chrono::Duration;
use ledger_app::{
    classify_other_categories_with_llm, update_settings, AssetCategory, CategoryFallbackReport,
    CategoryOrigin, CategoryStore, ClassifiedAssetCategory, FetchedCategory, LlmOperation, LlmPart,
    Settings, CATEGORY_STALE_AFTER_DAYS, MAX_CATEGORY_LOOKUPS_PER_REFRESH,
};
use serde_json::json;

async fn classify(
    portfolio: &Portfolio,
    client: &FakeLlmClient,
) -> Result<CategoryFallbackReport, ledger_app::AppError> {
    let sleeper = FakeSleeper::default();
    let runtime = portfolio.runtime(client, &sleeper, demo_access());
    classify_other_categories_with_llm(
        &portfolio.ledger,
        &portfolio.settings,
        &portfolio.categories,
        &runtime,
        &portfolio.clock,
    )
    .await
}

async fn with_coin_ids(portfolio: &Portfolio, coin_ids: &[(&str, &str)]) {
    let settings = Settings {
        coin_ids: coin_ids
            .iter()
            .map(|(asset, coin_id)| (asset.to_string(), coin_id.to_string()))
            .collect::<BTreeMap<_, _>>(),
        ..Settings::default()
    };
    update_settings(&portfolio.settings, &settings)
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
}

#[tokio::test]
async fn only_held_assets_still_in_other_are_sent_and_only_by_symbol() {
    let portfolio = Portfolio::seeded().await;
    portfolio.record_buy("NEWT", "3", "7").await;
    with_coin_ids(&portfolio, &[("XYZ", "xyz-token")]).await;
    let earlier = now() - Duration::days(1);
    portfolio
        .categories
        .upsert_category("ABC", AssetCategory::Meme, earlier)
        .await
        .unwrap();
    portfolio
        .categories
        .upsert_category("XYZ", AssetCategory::Other, earlier)
        .await
        .unwrap();
    let client = FakeLlmClient::scripted(vec![json_response(json!({
        "categories": [
            { "symbol": "XYZ", "category": "defi" },
            { "symbol": "NEWT", "category": "banana" },
            { "symbol": "ABC", "category": "layer1" }
        ]
    }))]);

    let report = classify(&portfolio, &client).await.unwrap();

    assert_eq!(
        report,
        CategoryFallbackReport {
            classified: vec![ClassifiedAssetCategory {
                asset: "XYZ".to_string(),
                category: AssetCategory::Defi,
            }],
            still_other: vec!["NEWT".to_string()],
        }
    );
    let request = &client.requests()[0];
    assert_eq!(request.model, "fast-model");
    assert!(request.response_schema.is_some());
    let LlmPart::Text(prompt) = &request.messages[0].parts[0] else {
        panic!("expected a text prompt");
    };
    assert!(prompt.contains("\"XYZ\"") && prompt.contains("xyz-token") && prompt.contains("NEWT"));
    assert!(!prompt.contains("ABC"));
    assert!(
        !prompt.chars().any(|character| character.is_ascii_digit()),
        "{prompt}"
    );
    let stored = portfolio.categories.load_categories().await.unwrap();
    let xyz = stored["XYZ"].fetched.unwrap();
    assert_eq!(xyz.category, AssetCategory::Defi);
    assert_eq!(xyz.origin, CategoryOrigin::Llm);
    assert_eq!(stored["ABC"].fetched.unwrap().category, AssetCategory::Meme);
    assert_eq!(stored["NEWT"].fetched, None);
    assert_eq!(stored["NEWT"].attempted_at, now());
    assert_eq!(
        portfolio.llm.calls().unwrap()[0].operation,
        LlmOperation::Categorize
    );

    let again = FakeLlmClient::default();
    let quiet = classify(&portfolio, &again).await.unwrap();
    assert!(quiet.classified.is_empty() && quiet.still_other.is_empty());
    assert_eq!(again.call_count(), 0);
}

#[tokio::test]
async fn one_batched_request_covers_at_most_the_lookup_limit() {
    let portfolio = Portfolio::seeded().await;
    for asset in ["AAA", "BBB", "CCC", "DDD", "EEE", "FFF"] {
        portfolio.record_buy(asset, "1", "1").await;
    }
    let client = FakeLlmClient::scripted(vec![json_response(json!({ "categories": [] }))]);

    let report = classify(&portfolio, &client).await.unwrap();

    assert_eq!(client.call_count(), 1);
    assert!(report.classified.is_empty());
    assert_eq!(report.still_other.len(), MAX_CATEGORY_LOOKUPS_PER_REFRESH);
}

#[tokio::test]
async fn unreadable_replies_leave_every_asset_in_other() {
    let portfolio = Portfolio::seeded().await;
    let client = FakeLlmClient::scripted(vec![assistant_support::text_response("no json here")]);

    let report = classify(&portfolio, &client).await.unwrap();

    assert!(report.classified.is_empty());
    assert_eq!(
        report.still_other,
        vec!["ABC".to_string(), "XYZ".to_string()]
    );
    let stored = portfolio.categories.load_categories().await.unwrap();
    assert!(stored.values().all(|category| category.fetched.is_none()));
}

#[tokio::test]
async fn a_manual_category_is_never_sent_or_overwritten() {
    let portfolio = Portfolio::seeded().await;
    let long_ago = now() - Duration::days(CATEGORY_STALE_AFTER_DAYS + 1);
    portfolio
        .categories
        .save_category(
            "ABC",
            AssetCategory::Other,
            CategoryOrigin::Manual,
            long_ago,
        )
        .await
        .unwrap();
    let client = FakeLlmClient::scripted(vec![json_response(json!({
        "categories": [
            { "symbol": "ABC", "category": "meme" },
            { "symbol": "XYZ", "category": "defi" }
        ]
    }))]);

    let report = classify(&portfolio, &client).await.unwrap();

    assert_eq!(
        report.classified,
        vec![ClassifiedAssetCategory {
            asset: "XYZ".to_string(),
            category: AssetCategory::Defi,
        }]
    );
    let LlmPart::Text(prompt) = &client.requests()[0].messages[0].parts[0] else {
        panic!("expected a text prompt");
    };
    assert!(!prompt.contains("ABC"), "{prompt}");
    let stored = portfolio.categories.load_categories().await.unwrap();
    assert_eq!(
        stored["ABC"].fetched,
        Some(FetchedCategory {
            category: AssetCategory::Other,
            fetched_at: long_ago,
            origin: CategoryOrigin::Manual,
        })
    );
}
