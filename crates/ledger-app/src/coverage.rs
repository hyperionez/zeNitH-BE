use std::collections::BTreeSet;

use chrono::{DateTime, Duration, NaiveDate, Utc};

use crate::market::{
    validate_asset_symbol, HourlyClose, PriceStore, SettingsStore, BACKFILL_DAYS, USD_CASH_ASSET,
};
use crate::valuation::held_assets;
use crate::{AppError, Clock, LedgerStore};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AssetCoverage {
    pub asset: String,
    pub held: bool,
    pub targeted: bool,
    pub is_benchmark: bool,
    pub symbol_valid: bool,
    pub coin_id: Option<String>,
    pub latest_close: Option<HourlyClose>,
    pub has_stored_closes: bool,
    pub last_stored_hour: Option<DateTime<Utc>>,
    pub first_close_day: Option<NaiveDate>,
    pub last_close_day: Option<NaiveDate>,
    pub missing_days: u32,
}

pub async fn price_coverage(
    ledger: &impl LedgerStore,
    prices: &impl PriceStore,
    settings_store: &impl SettingsStore,
    clock: &impl Clock,
) -> Result<Vec<AssetCoverage>, AppError> {
    let settings = settings_store.load_settings().await?;
    let projection = ledger.projection().await?;
    let held: BTreeSet<&String> = held_assets(&projection.state)
        .map(|(asset, _)| asset)
        .collect();
    let assets: BTreeSet<String> = held
        .iter()
        .map(|asset| (*asset).clone())
        .chain(settings.target_allocation.keys().cloned())
        .chain([settings.benchmark_asset.clone()])
        .filter(|asset| asset != USD_CASH_ASSET)
        .collect();
    let through_day = clock.now().date_naive() - Duration::days(1);
    let first_day = through_day - Duration::days(BACKFILL_DAYS);
    let mut coverage = Vec::with_capacity(assets.len());
    for asset in assets {
        let symbol_valid = validate_asset_symbol(&asset).is_ok();
        let (latest_close, last_stored_hour, daily) = if symbol_valid {
            (
                prices.latest_close(&asset).await?,
                prices.last_stored_hour(&asset).await?,
                prices.daily_closes(&asset, first_day, through_day).await?,
            )
        } else {
            (None, None, Default::default())
        };
        let first_close_day = daily.keys().next().copied();
        let last_close_day = daily.keys().next_back().copied();
        let missing_days = first_close_day.map_or(0, |first| {
            first
                .iter_days()
                .take_while(|day| *day <= through_day)
                .filter(|day| !daily.contains_key(day))
                .count()
        });
        coverage.push(AssetCoverage {
            held: held.contains(&asset),
            targeted: settings.target_allocation.contains_key(&asset),
            is_benchmark: asset == settings.benchmark_asset,
            symbol_valid,
            coin_id: settings.coin_ids.get(&asset).cloned(),
            latest_close,
            has_stored_closes: last_stored_hour.is_some(),
            last_stored_hour,
            first_close_day,
            last_close_day,
            missing_days: u32::try_from(missing_days).unwrap_or(u32::MAX),
            asset,
        });
    }
    Ok(coverage)
}
