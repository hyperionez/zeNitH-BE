use std::future::Future;

use tokio::sync::Mutex;

use ledger_hash::{
    canonical_forecast_payload, chain_hash, leaf_hash, ForecastRecord, Hash, GENESIS_HASH,
    MAX_FORECAST_ASSET_CHARS,
};

use crate::anchor::ChainItem;
use crate::market::USD_CASH_ASSET;
use crate::valuation::held_assets;
use crate::{AppError, LedgerStore};

pub const MAX_FORECAST_ASSETS: usize = 64;
pub const STABLE_ASSETS: [&str; 6] = ["USDT", "USDC", "FDUSD", "DAI", "TUSD", "BUSD"];
pub const MAX_FORECAST_MODEL_CHARS: usize = 64;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredForecast {
    pub record: ForecastRecord,
    pub hash_version: u32,
    pub salt: Hash,
    pub leaf_hash: Hash,
    pub chain_hash: Hash,
    pub model: String,
}

impl ChainItem for StoredForecast {
    fn leaf(&self) -> Hash {
        self.leaf_hash
    }

    fn link(&self) -> Hash {
        self.chain_hash
    }
}

pub trait ForecastStore: Send + Sync {
    fn load_forecasts(&self) -> impl Future<Output = Result<Vec<StoredForecast>, AppError>> + Send;

    fn forecast_assets(&self) -> impl Future<Output = Result<Vec<String>, AppError>> + Send;

    fn replace_forecast_assets(
        &self,
        assets: &[String],
    ) -> impl Future<Output = Result<(), AppError>> + Send;
}

pub fn is_forecastable_asset(asset: &str) -> bool {
    !asset.is_empty()
        && asset.len() <= MAX_FORECAST_ASSET_CHARS
        && asset
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
        && asset != USD_CASH_ASSET
        && !STABLE_ASSETS.contains(&asset)
}

fn tampered(seq: u64, reason: impl Into<String>) -> AppError {
    AppError::Tampered {
        seq,
        reason: reason.into(),
    }
}

pub fn verify_forecast_links(forecasts: &[StoredForecast]) -> Result<(), AppError> {
    let mut previous = GENESIS_HASH;
    for (expected_seq, stored) in (1_u64..).zip(forecasts) {
        let seq = stored.record.seq;
        if seq != expected_seq {
            return Err(tampered(
                seq,
                format!("urutan ramalan loncat, seharusnya #{expected_seq}"),
            ));
        }
        let payload = canonical_forecast_payload(&stored.record, stored.hash_version)
            .map_err(|error| tampered(seq, error.to_string()))?;
        let leaf = leaf_hash(&stored.salt, &payload);
        if leaf != stored.leaf_hash {
            return Err(tampered(seq, "leaf hash ramalan tidak cocok dengan isinya"));
        }
        let link = chain_hash(&previous, &leaf);
        if link != stored.chain_hash {
            return Err(tampered(seq, "chain hash ramalan putus"));
        }
        previous = link;
    }
    Ok(())
}

pub async fn sync_forecast_assets(
    ledger: &impl LedgerStore,
    store: &impl ForecastStore,
) -> Result<Vec<String>, AppError> {
    let projection = ledger.projection().await?;
    let mut wanted: Vec<String> = held_assets(&projection.state)
        .map(|(asset, _)| asset.clone())
        .filter(|asset| is_forecastable_asset(asset))
        .collect();
    wanted.sort();
    wanted.dedup();
    wanted.truncate(MAX_FORECAST_ASSETS);
    let mut current = store.forecast_assets().await?;
    current.sort();
    if current != wanted {
        store.replace_forecast_assets(&wanted).await?;
    }
    Ok(wanted)
}

#[derive(Debug, Default)]
pub struct InMemoryForecastStore {
    forecasts: Mutex<Vec<StoredForecast>>,
    assets: Mutex<Vec<String>>,
}

impl InMemoryForecastStore {
    pub fn with_forecasts(forecasts: Vec<StoredForecast>) -> Self {
        Self {
            forecasts: Mutex::new(forecasts),
            assets: Mutex::new(Vec::new()),
        }
    }
}

impl ForecastStore for InMemoryForecastStore {
    async fn load_forecasts(&self) -> Result<Vec<StoredForecast>, AppError> {
        Ok(self.forecasts.lock().await.clone())
    }

    async fn forecast_assets(&self) -> Result<Vec<String>, AppError> {
        Ok(self.assets.lock().await.clone())
    }

    async fn replace_forecast_assets(&self, assets: &[String]) -> Result<(), AppError> {
        if assets.len() > MAX_FORECAST_ASSETS
            || !assets.iter().all(|asset| is_forecastable_asset(asset))
        {
            return Err(AppError::InvalidQuery(
                "daftar aset ramalan tidak sah".to_string(),
            ));
        }
        *self.assets.lock().await = assets.to_vec();
        Ok(())
    }
}
