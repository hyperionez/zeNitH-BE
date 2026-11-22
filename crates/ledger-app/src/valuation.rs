use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Duration, Utc};
use futures_util::stream::{self, StreamExt};
use ledger_core::{replay, LedgerState, USD_DECIMAL_PLACES};
use rust_decimal::{Decimal, RoundingStrategy};

use crate::market::{
    clip_untrusted, hour_floor, is_hour_aligned, validate_asset_symbol, validate_source_name,
    HourRange, HourlyClose, PriceInterval, PricePoint, PriceSource, PriceStore, Settings,
    SettingsStore, BACKFILL_DAYS, DEFAULT_BENCHMARK_ASSET, MAX_CONCURRENT_PRICE_FETCHES,
    PRICE_CEILING, PRICE_DECIMAL_PLACES, USD_CASH_ASSET,
};
use crate::{AppError, Clock, LedgerStore, StoredEvent};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RefreshOutcome {
    Stored {
        source: String,
        requested: HourRange,
        inserted: u64,
    },
    UpToDate,
    Unavailable,
    Failed(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AssetRefresh {
    pub asset: String,
    pub outcome: RefreshOutcome,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PriceRefreshReport {
    pub complete_through: DateTime<Utc>,
    pub assets: Vec<AssetRefresh>,
}

pub async fn refresh_prices(
    store: &impl PriceStore,
    source: &impl PriceSource,
    clock: &impl Clock,
    assets: &[String],
) -> Result<PriceRefreshReport, AppError> {
    let complete_through = hour_floor(clock.now());
    let wanted: BTreeSet<String> = assets
        .iter()
        .cloned()
        .chain([DEFAULT_BENCHMARK_ASSET.to_string()])
        .filter(|asset| asset != USD_CASH_ASSET)
        .collect();
    let mut refreshed: Vec<AssetRefresh> = stream::iter(wanted)
        .map(|asset| async move {
            let outcome = refresh_asset(store, source, &asset, complete_through)
                .await
                .unwrap_or_else(|error| RefreshOutcome::Failed(error.to_string()));
            AssetRefresh { asset, outcome }
        })
        .buffer_unordered(MAX_CONCURRENT_PRICE_FETCHES)
        .collect()
        .await;
    refreshed.sort_by(|left, right| left.asset.cmp(&right.asset));
    Ok(PriceRefreshReport {
        complete_through,
        assets: refreshed,
    })
}

async fn refresh_asset(
    store: &impl PriceStore,
    source: &impl PriceSource,
    asset: &str,
    complete_through: DateTime<Utc>,
) -> Result<RefreshOutcome, AppError> {
    validate_asset_symbol(asset)?;
    let backfill_start = complete_through - Duration::days(BACKFILL_DAYS);
    let resume_start = store
        .last_stored_hour(asset)
        .await?
        .map_or(backfill_start, |last_hour| last_hour + Duration::hours(1));
    let start = resume_start.max(backfill_start);
    if start >= complete_through {
        return Ok(RefreshOutcome::UpToDate);
    }
    let requested = HourRange::new(start, complete_through)?;
    let Some(sourced) = source.hourly_closes(asset, requested).await? else {
        return Ok(RefreshOutcome::Unavailable);
    };
    validate_source_name(&sourced.source)?;
    let closes = admit_closes(&sourced.closes, requested)?;
    let inserted = store.insert_closes(asset, &sourced.source, &closes).await?;
    Ok(RefreshOutcome::Stored {
        source: sourced.source,
        requested,
        inserted,
    })
}

fn admit_closes(
    closes: &[HourlyClose],
    requested: HourRange,
) -> Result<Vec<HourlyClose>, AppError> {
    let rejected = |reason: String| AppError::PriceSource(reason);
    let mut previous_hour: Option<DateTime<Utc>> = None;
    closes
        .iter()
        .map(|candidate| {
            let hour = candidate.hour_start;
            if !is_hour_aligned(hour) || !requested.contains(hour) {
                return Err(rejected(format!(
                    "jam {hour} di luar rentang atau tidak tepat jam"
                )));
            }
            if previous_hour.is_some_and(|previous| previous >= hour) {
                return Err(rejected(format!(
                    "jam {hour} duplikat atau tidak berurutan"
                )));
            }
            previous_hour = Some(hour);
            let close = candidate.close.round_dp_with_strategy(
                PRICE_DECIMAL_PLACES,
                RoundingStrategy::MidpointNearestEven,
            );
            if close <= Decimal::ZERO || close >= PRICE_CEILING {
                return Err(rejected(format!(
                    "harga {} pada {hour} tidak sah",
                    clip_untrusted(&candidate.close.to_string())
                )));
            }
            Ok(HourlyClose {
                hour_start: hour,
                close,
            })
        })
        .collect()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HoldingValuation {
    pub asset: String,
    pub quantity: Decimal,
    pub cost: Decimal,
    pub price: Option<Decimal>,
    pub priced_at: Option<DateTime<Utc>>,
    pub value: Option<Decimal>,
    pub unrealized_pnl: Option<Decimal>,
    pub weight: Option<Decimal>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Valuation {
    pub cash: Decimal,
    pub cash_weight: Option<Decimal>,
    pub holdings: Vec<HoldingValuation>,
    pub priced_value: Decimal,
    pub total_value: Option<Decimal>,
    pub unpriced_assets: Vec<String>,
}

pub(crate) fn round_usd(value: Decimal) -> Decimal {
    value.round_dp_with_strategy(USD_DECIMAL_PLACES, RoundingStrategy::MidpointNearestEven)
}

pub(crate) fn holding_value(quantity: Decimal, price: Decimal) -> Result<Decimal, AppError> {
    quantity
        .checked_mul(price)
        .map(round_usd)
        .ok_or_else(|| AppError::InvalidQuery("nilai posisi melampaui batas desimal".to_string()))
}

pub(crate) fn held_assets(
    state: &LedgerState,
) -> impl Iterator<Item = (&String, &ledger_core::Position)> {
    state
        .positions
        .iter()
        .filter(|(_, position)| position.quantity > Decimal::ZERO)
}

pub(crate) fn value_state(
    state: &LedgerState,
    latest: &BTreeMap<String, HourlyClose>,
) -> Result<Valuation, AppError> {
    let mut holdings = Vec::new();
    let mut unpriced_assets = Vec::new();
    let mut priced_value = state.cash;
    for (asset, position) in held_assets(state) {
        let (price, priced_at) = if asset == USD_CASH_ASSET {
            (Some(Decimal::ONE), None)
        } else {
            latest.get(asset).map_or((None, None), |close| {
                (Some(close.close), Some(close.hour_start))
            })
        };
        let value = price
            .map(|price| holding_value(position.quantity, price))
            .transpose()?;
        match value {
            Some(value) => priced_value = add_usd(priced_value, value)?,
            None => unpriced_assets.push(asset.clone()),
        }
        holdings.push(HoldingValuation {
            asset: asset.clone(),
            quantity: position.quantity,
            cost: position.cost,
            price,
            priced_at,
            value,
            unrealized_pnl: value.map(|value| value - position.cost),
            weight: None,
        });
    }
    let total_value = unpriced_assets.is_empty().then_some(priced_value);
    let weight_of = |value: Decimal| {
        total_value
            .filter(|total| *total > Decimal::ZERO)
            .and_then(|total| value.checked_div(total))
    };
    for holding in &mut holdings {
        holding.weight = holding.value.and_then(weight_of);
    }
    Ok(Valuation {
        cash: state.cash,
        cash_weight: weight_of(state.cash),
        holdings,
        priced_value,
        total_value,
        unpriced_assets,
    })
}

fn add_usd(left: Decimal, right: Decimal) -> Result<Decimal, AppError> {
    left.checked_add(right)
        .ok_or_else(|| AppError::InvalidQuery("total nilai melampaui batas desimal".to_string()))
}

pub(crate) fn ledger_state(stored_events: &[StoredEvent]) -> Result<LedgerState, AppError> {
    let events: Vec<_> = stored_events
        .iter()
        .map(|stored_event| stored_event.event.clone())
        .collect();
    Ok(replay(&events)?)
}

pub(crate) async fn latest_closes(
    prices: &impl PriceStore,
    state: &LedgerState,
) -> Result<BTreeMap<String, HourlyClose>, AppError> {
    let mut latest = BTreeMap::new();
    for (asset, _) in held_assets(state) {
        if asset == USD_CASH_ASSET {
            continue;
        }
        if let Some(close) = prices.latest_close(asset).await? {
            latest.insert(asset.clone(), close);
        }
    }
    Ok(latest)
}

pub async fn valuation(
    ledger: &impl LedgerStore,
    prices: &impl PriceStore,
) -> Result<Valuation, AppError> {
    let state = ledger_state(&ledger.load_all().await?)?;
    let latest = latest_closes(prices, &state).await?;
    value_state(&state, &latest)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AllocationDrift {
    pub asset: String,
    pub current_weight: Option<Decimal>,
    pub target_weight: Option<Decimal>,
    pub drift: Option<Decimal>,
}

pub fn allocation_drift(
    valuation: &Valuation,
    targets: &BTreeMap<String, Decimal>,
) -> Vec<AllocationDrift> {
    let weights_known = valuation
        .total_value
        .is_some_and(|total| total > Decimal::ZERO);
    let mut current: BTreeMap<String, Option<Decimal>> = BTreeMap::new();
    current.insert(USD_CASH_ASSET.to_string(), valuation.cash_weight);
    for holding in &valuation.holdings {
        let entry = current
            .entry(holding.asset.clone())
            .or_insert(Some(Decimal::ZERO));
        *entry = entry.zip(holding.weight).map(|(sum, weight)| sum + weight);
    }
    for asset in targets.keys() {
        current
            .entry(asset.clone())
            .or_insert(weights_known.then_some(Decimal::ZERO));
    }
    current
        .into_iter()
        .map(|(asset, current_weight)| {
            let target_weight = targets.get(&asset).copied();
            AllocationDrift {
                drift: current_weight
                    .zip(target_weight)
                    .map(|(current, target)| current - target),
                asset,
                current_weight,
                target_weight,
            }
        })
        .collect()
}

pub async fn price_series(
    prices: &impl PriceStore,
    asset: &str,
    interval: PriceInterval,
    range: HourRange,
) -> Result<Vec<PricePoint>, AppError> {
    validate_asset_symbol(asset)?;
    prices.price_series(asset, interval, range).await
}

pub async fn load_settings(store: &impl SettingsStore) -> Result<Settings, AppError> {
    store.load_settings().await
}

pub async fn update_settings(
    store: &impl SettingsStore,
    settings: &Settings,
) -> Result<(), AppError> {
    settings.validate()?;
    store.save_settings(settings).await
}
