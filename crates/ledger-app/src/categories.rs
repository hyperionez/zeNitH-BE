use std::collections::BTreeMap;
use std::future::Future;

use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::llm::{LlmCallStore, LlmClient, LlmMessage, LlmOperation, LlmRequest, LlmRuntime};
use crate::market::{validate_coin_id, PriceFailureKind, SettingsStore, USD_CASH_ASSET};
use crate::valuation::{failure_kind, held_assets};
use crate::{AppError, Clock, LedgerStore, Sleeper};

pub const CATEGORY_STALE_AFTER_DAYS: i64 = 7;
pub const MAX_CATEGORY_LOOKUPS_PER_REFRESH: usize = 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AssetCategory {
    Stablecoin,
    Rwa,
    Meme,
    Layer2,
    Layer1,
    Ai,
    Gaming,
    Exchange,
    Defi,
    Other,
}

const CLASSIFICATION_PRIORITY: [AssetCategory; 9] = [
    AssetCategory::Stablecoin,
    AssetCategory::Rwa,
    AssetCategory::Meme,
    AssetCategory::Layer2,
    AssetCategory::Layer1,
    AssetCategory::Ai,
    AssetCategory::Gaming,
    AssetCategory::Exchange,
    AssetCategory::Defi,
];

impl AssetCategory {
    pub const ALL: [Self; 10] = [
        Self::Stablecoin,
        Self::Rwa,
        Self::Meme,
        Self::Layer2,
        Self::Layer1,
        Self::Ai,
        Self::Gaming,
        Self::Exchange,
        Self::Defi,
        Self::Other,
    ];

    pub fn as_code(self) -> &'static str {
        match self {
            Self::Stablecoin => "stablecoin",
            Self::Rwa => "rwa",
            Self::Meme => "meme",
            Self::Layer2 => "layer2",
            Self::Layer1 => "layer1",
            Self::Ai => "ai",
            Self::Gaming => "gaming",
            Self::Exchange => "exchange",
            Self::Defi => "defi",
            Self::Other => "other",
        }
    }

    pub fn from_code(code: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|category| category.as_code() == code)
    }

    fn phrases(self) -> &'static [&'static [&'static str]] {
        match self {
            Self::Stablecoin => &[&["stablecoin"], &["stablecoins"]],
            Self::Rwa => &[
                &["rwa"],
                &["real", "world", "assets"],
                &["real", "world", "asset"],
            ],
            Self::Meme => &[&["meme"], &["memes"], &["memecoin"], &["memecoins"]],
            Self::Layer2 => &[&["layer", "2"], &["layer2"], &["l2"]],
            Self::Layer1 => &[&["layer", "1"], &["layer1"], &["l1"]],
            Self::Ai => &[&["ai"], &["artificial", "intelligence"]],
            Self::Gaming => &[&["gaming"], &["gamefi"]],
            Self::Exchange => &[
                &["exchange", "based"],
                &["centralized", "exchange"],
                &["cex"],
            ],
            Self::Defi => &[
                &["defi"],
                &["decentralized", "finance"],
                &["decentralized", "exchange"],
                &["dex"],
            ],
            Self::Other => &[],
        }
    }
}

fn name_words(name: &str) -> Vec<String> {
    name.split(|character: char| !character.is_ascii_alphanumeric())
        .filter(|word| !word.is_empty())
        .map(str::to_ascii_lowercase)
        .collect()
}

fn contains_phrase(words: &[String], phrase: &[&str]) -> bool {
    words.windows(phrase.len()).any(|window| {
        window
            .iter()
            .zip(phrase)
            .all(|(word, wanted)| word == wanted)
    })
}

pub fn classify_coin_categories(names: &[String]) -> AssetCategory {
    let worded: Vec<Vec<String>> = names.iter().map(|name| name_words(name)).collect();
    CLASSIFICATION_PRIORITY
        .into_iter()
        .find(|category| {
            category
                .phrases()
                .iter()
                .any(|phrase| worded.iter().any(|words| contains_phrase(words, phrase)))
        })
        .unwrap_or(AssetCategory::Other)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CategoryOrigin {
    Coingecko,
    Llm,
    Manual,
}

impl CategoryOrigin {
    pub const ALL: [Self; 3] = [Self::Coingecko, Self::Llm, Self::Manual];

    pub fn as_code(self) -> &'static str {
        match self {
            Self::Coingecko => "coingecko",
            Self::Llm => "llm",
            Self::Manual => "manual",
        }
    }

    pub fn from_code(code: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|origin| origin.as_code() == code)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FetchedCategory {
    pub category: AssetCategory,
    pub fetched_at: DateTime<Utc>,
    pub origin: CategoryOrigin,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StoredCategory {
    pub fetched: Option<FetchedCategory>,
    pub attempted_at: DateTime<Utc>,
}

pub trait CategorySource: Send + Sync {
    fn coin_categories(
        &self,
        coin_id: &str,
    ) -> impl Future<Output = Result<Vec<String>, AppError>> + Send;
}

pub trait CategoryStore: Send + Sync {
    fn load_categories(
        &self,
    ) -> impl Future<Output = Result<BTreeMap<String, StoredCategory>, AppError>> + Send;

    fn save_category(
        &self,
        asset: &str,
        category: AssetCategory,
        origin: CategoryOrigin,
        fetched_at: DateTime<Utc>,
    ) -> impl Future<Output = Result<(), AppError>> + Send;

    fn upsert_category(
        &self,
        asset: &str,
        category: AssetCategory,
        fetched_at: DateTime<Utc>,
    ) -> impl Future<Output = Result<(), AppError>> + Send {
        self.save_category(asset, category, CategoryOrigin::Coingecko, fetched_at)
    }

    fn record_failed_attempt(
        &self,
        asset: &str,
        attempted_at: DateTime<Utc>,
    ) -> impl Future<Output = Result<(), AppError>> + Send;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CategoryOutcome {
    Categorized(AssetCategory),
    NoCoinId,
    Failed {
        kind: PriceFailureKind,
        detail: String,
    },
    Deferred,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CategoryRefresh {
    pub asset: String,
    pub outcome: CategoryOutcome,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CategoryRefreshReport {
    pub assets: Vec<CategoryRefresh>,
}

fn stops_refresh(kind: PriceFailureKind) -> bool {
    matches!(
        kind,
        PriceFailureKind::RateLimited | PriceFailureKind::Network
    )
}

pub async fn refresh_categories(
    ledger: &impl LedgerStore,
    settings_store: &impl SettingsStore,
    category_store: &impl CategoryStore,
    source: &impl CategorySource,
    clock: &impl Clock,
) -> Result<CategoryRefreshReport, AppError> {
    let now = clock.now();
    let projection = ledger.projection().await?;
    let state = &projection.state;
    let settings = settings_store.load_settings().await?;
    let stored = category_store.load_categories().await?;
    let stale_before = now - Duration::days(CATEGORY_STALE_AFTER_DAYS);
    let mut due: Vec<(Option<DateTime<Utc>>, &String)> = held_assets(state)
        .map(|(asset, _)| asset)
        .filter(|asset| *asset != USD_CASH_ASSET)
        .filter(|asset| {
            stored
                .get(*asset)
                .and_then(|known| known.fetched)
                .is_none_or(|fetched| {
                    fetched.origin != CategoryOrigin::Manual && fetched.fetched_at < stale_before
                })
        })
        .map(|asset| (stored.get(asset).map(|known| known.attempted_at), asset))
        .collect();
    due.sort();
    let mut lookups = 0;
    let mut stopped = false;
    let mut assets = Vec::new();
    for (_, asset) in due {
        let outcome = match settings.coin_ids.get(asset) {
            None => CategoryOutcome::NoCoinId,
            Some(_) if stopped || lookups == MAX_CATEGORY_LOOKUPS_PER_REFRESH => {
                CategoryOutcome::Deferred
            }
            Some(coin_id) => {
                lookups += 1;
                let previous = stored.get(asset).and_then(|known| known.fetched);
                match categorize(category_store, source, asset, coin_id, previous, now).await {
                    Ok(category) => CategoryOutcome::Categorized(category),
                    Err(error) => {
                        category_store.record_failed_attempt(asset, now).await.ok();
                        let kind = failure_kind(&error);
                        stopped = stops_refresh(kind);
                        CategoryOutcome::Failed {
                            kind,
                            detail: error.to_string(),
                        }
                    }
                }
            }
        };
        assets.push(CategoryRefresh {
            asset: asset.clone(),
            outcome,
        });
    }
    Ok(CategoryRefreshReport { assets })
}

async fn categorize(
    category_store: &impl CategoryStore,
    source: &impl CategorySource,
    asset: &str,
    coin_id: &str,
    previous: Option<FetchedCategory>,
    now: DateTime<Utc>,
) -> Result<AssetCategory, AppError> {
    validate_coin_id(coin_id)?;
    let fetched = classify_coin_categories(&source.coin_categories(coin_id).await?);
    let (category, origin) = match previous {
        Some(previous)
            if fetched == AssetCategory::Other
                && previous.origin == CategoryOrigin::Llm
                && previous.category != AssetCategory::Other =>
        {
            (previous.category, CategoryOrigin::Llm)
        }
        _ => (fetched, CategoryOrigin::Coingecko),
    };
    category_store
        .save_category(asset, category, origin, now)
        .await?;
    Ok(category)
}

pub async fn asset_categories(
    category_store: &impl CategoryStore,
) -> Result<BTreeMap<String, AssetCategory>, AppError> {
    let mut categories: BTreeMap<String, AssetCategory> = category_store
        .load_categories()
        .await?
        .into_iter()
        .filter_map(|(asset, stored)| stored.fetched.map(|fetched| (asset, fetched.category)))
        .collect();
    categories.insert(USD_CASH_ASSET.to_string(), AssetCategory::Stablecoin);
    Ok(categories)
}

const MAX_CATEGORY_TOKENS: u32 = 512;

const CATEGORY_INSTRUCTION: &str = "Classify each crypto asset into exactly one category code from the schema, using only its symbol and CoinGecko id. Reply only with JSON that matches the schema and answer every symbol once. Use other when unsure.";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClassifiedAssetCategory {
    pub asset: String,
    pub category: AssetCategory,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CategoryFallbackReport {
    pub classified: Vec<ClassifiedAssetCategory>,
    pub still_other: Vec<String>,
}

fn category_schema() -> Value {
    let codes: Vec<&str> = AssetCategory::ALL
        .iter()
        .map(|category| category.as_code())
        .collect();
    json!({
        "type": "object",
        "properties": {
            "categories": {
                "type": "array",
                "items": {
                    "type": "object",
                    "properties": {
                        "symbol": { "type": "string" },
                        "category": { "type": "string", "enum": codes }
                    },
                    "required": ["symbol", "category"]
                }
            }
        },
        "required": ["categories"]
    })
}

fn wants_llm_category(stored: Option<&StoredCategory>, stale_before: DateTime<Utc>) -> bool {
    let Some(stored) = stored else {
        return true;
    };
    match stored.fetched {
        Some(fetched) if fetched.origin == CategoryOrigin::Manual => false,
        Some(fetched) if fetched.category != AssetCategory::Other => false,
        Some(fetched) if fetched.origin == CategoryOrigin::Llm => fetched.fetched_at < stale_before,
        Some(fetched) => {
            stored.attempted_at <= fetched.fetched_at || stored.attempted_at < stale_before
        }
        None => stored.attempted_at < stale_before,
    }
}

fn parsed_categories(text: &str) -> Option<BTreeMap<String, String>> {
    let value: Value = serde_json::from_str(text.trim()).ok()?;
    let mut parsed = BTreeMap::new();
    for entry in value.get("categories")?.as_array()? {
        let symbol = entry.get("symbol")?.as_str()?.trim().to_uppercase();
        let code = entry.get("category")?.as_str()?.trim().to_lowercase();
        parsed.entry(symbol).or_insert(code);
    }
    Some(parsed)
}

pub async fn classify_other_categories_with_llm<C, S, K, L>(
    ledger: &impl LedgerStore,
    settings_store: &impl SettingsStore,
    category_store: &impl CategoryStore,
    runtime: &LlmRuntime<'_, C, S, K, L>,
    clock: &impl Clock,
) -> Result<CategoryFallbackReport, AppError>
where
    C: LlmClient,
    S: Sleeper,
    K: Clock,
    L: LlmCallStore,
{
    runtime.access.check()?;
    let now = clock.now();
    let stale_before = now - Duration::days(CATEGORY_STALE_AFTER_DAYS);
    let projection = ledger.projection().await?;
    let settings = settings_store.load_settings().await?;
    let stored = category_store.load_categories().await?;
    let mut due: Vec<(Option<DateTime<Utc>>, String)> = held_assets(&projection.state)
        .map(|(asset, _)| asset)
        .filter(|asset| *asset != USD_CASH_ASSET)
        .filter(|asset| wants_llm_category(stored.get(*asset), stale_before))
        .map(|asset| {
            (
                stored.get(asset).map(|known| known.attempted_at),
                asset.clone(),
            )
        })
        .collect();
    due.sort();
    due.truncate(MAX_CATEGORY_LOOKUPS_PER_REFRESH);
    let mut report = CategoryFallbackReport {
        classified: Vec::new(),
        still_other: Vec::new(),
    };
    if due.is_empty() {
        return Ok(report);
    }
    let assets: Vec<Value> = due
        .iter()
        .map(|(_, asset)| match settings.coin_ids.get(asset) {
            Some(coin_id) => json!({ "symbol": asset, "coin_id": coin_id }),
            None => json!({ "symbol": asset }),
        })
        .collect();
    let request = LlmRequest {
        model: runtime.models.fast_model.clone(),
        system_instruction: CATEGORY_INSTRUCTION.to_string(),
        messages: vec![LlmMessage::user_text(Value::Array(assets).to_string())],
        tools: Vec::new(),
        response_schema: Some(category_schema()),
        max_output_tokens: MAX_CATEGORY_TOKENS,
        temperature: None,
        effort: None,
    };
    let response = runtime.generate(&request, LlmOperation::Categorize).await?;
    let parsed = parsed_categories(&response.text()).unwrap_or_default();
    for (_, asset) in due {
        let category = parsed
            .get(&asset)
            .and_then(|code| AssetCategory::from_code(code))
            .filter(|category| *category != AssetCategory::Other);
        match category {
            Some(category) => {
                category_store
                    .save_category(&asset, category, CategoryOrigin::Llm, now)
                    .await?;
                report
                    .classified
                    .push(ClassifiedAssetCategory { asset, category });
            }
            None => {
                category_store.record_failed_attempt(&asset, now).await?;
                report.still_other.push(asset);
            }
        }
    }
    Ok(report)
}
