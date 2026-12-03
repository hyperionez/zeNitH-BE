use std::collections::BTreeMap;
use std::future::Future;

use chrono::{DateTime, Duration, Utc};

use crate::market::{validate_coin_id, PriceFailureKind, SettingsStore, USD_CASH_ASSET};
use crate::valuation::{failure_kind, held_assets};
use crate::{AppError, Clock, LedgerStore};

pub const CATEGORY_STALE_AFTER_DAYS: i64 = 7;
pub const MAX_CATEGORY_LOOKUPS_PER_REFRESH: usize = 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FetchedCategory {
    pub category: AssetCategory,
    pub fetched_at: DateTime<Utc>,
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

    fn upsert_category(
        &self,
        asset: &str,
        category: AssetCategory,
        fetched_at: DateTime<Utc>,
    ) -> impl Future<Output = Result<(), AppError>> + Send;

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
                .is_none_or(|fetched| fetched.fetched_at < stale_before)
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
                match categorize(category_store, source, asset, coin_id, now).await {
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
    now: DateTime<Utc>,
) -> Result<AssetCategory, AppError> {
    validate_coin_id(coin_id)?;
    let category = classify_coin_categories(&source.coin_categories(coin_id).await?);
    category_store.upsert_category(asset, category, now).await?;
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
