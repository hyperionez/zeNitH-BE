use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Duration, NaiveDate, Utc};
use futures_util::stream::{self, StreamExt};
use ledger_core::{replay, LedgerState, USD_DECIMAL_PLACES};
use rust_decimal::{Decimal, RoundingStrategy};

use crate::market::{
    clip_untrusted, day_start, hour_floor, is_hour_aligned, validate_asset_symbol,
    validate_coin_id, validate_source_name, CoinCandidate, CoinDirectory, HourRange, HourlyClose,
    PriceFailureKind, PriceInterval, PriceLookup, PricePoint, PriceSource, PriceStore, Settings,
    SettingsStore, SourcedCloses, BACKFILL_DAYS, DAILY_CLOSE_HOUR, DEFAULT_BENCHMARK_ASSET,
    MAX_CONCURRENT_PRICE_FETCHES, MAX_GAP_RANGES_PER_REFRESH, MAX_PREVIEW_DAYS,
    MAX_PRICE_JUMP_RATIO, PRICE_CEILING, PRICE_DECIMAL_PLACES, PRICE_JUMP_RETRY_DELAY,
    STALE_AFTER_HOURS, USD_CASH_ASSET,
};
use crate::{AppError, Clock, LedgerStore, Sleeper, StoredEvent};

const PRICE_JUMP_RETRIES: u32 = 2;

pub const DUST_VALUE_USD: Decimal = Decimal::ONE;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RefreshOutcome {
    Stored {
        source: String,
        requested: HourRange,
        inserted: u64,
    },
    UpToDate,
    NotListed,
    NeedsCoinId {
        candidates: Vec<CoinCandidate>,
    },
    JumpNeedsConfirmation {
        hour: DateTime<Utc>,
        previous_close: Decimal,
        candidate_close: Decimal,
        inserted: u64,
    },
    Failed {
        kind: PriceFailureKind,
        retryable: bool,
        detail: String,
    },
}

impl RefreshOutcome {
    fn failed(error: &AppError) -> Self {
        let kind = failure_kind(error);
        Self::Failed {
            kind,
            retryable: kind.is_retryable(),
            detail: error.to_string(),
        }
    }
}

pub(crate) fn failure_kind(error: &AppError) -> PriceFailureKind {
    match error {
        AppError::PriceSource { kind, .. } => *kind,
        AppError::Store(_) => PriceFailureKind::Store,
        _ => PriceFailureKind::Other,
    }
}

#[derive(Debug, Clone, Copy)]
struct PriceJump {
    hour: DateTime<Utc>,
    previous_close: Decimal,
    candidate_close: Decimal,
}

impl PriceJump {
    fn needs_confirmation(self, inserted: u64) -> RefreshOutcome {
        RefreshOutcome::JumpNeedsConfirmation {
            hour: self.hour,
            previous_close: self.previous_close,
            candidate_close: self.candidate_close,
            inserted,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AssetRefresh {
    pub asset: String,
    pub outcome: RefreshOutcome,
    pub gap_days_filled: Option<u32>,
    pub gap_days_remaining: Option<u32>,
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
    sleeper: &impl Sleeper,
    assets: &[String],
    coin_ids: &BTreeMap<String, String>,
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
            let coin_id = coin_ids.get(&asset).map(String::as_str);
            let outcome = refresh_asset(store, source, sleeper, &asset, coin_id, complete_through)
                .await
                .unwrap_or_else(|error| RefreshOutcome::failed(&error));
            let (gap_days_filled, gap_days_remaining) = match outcome {
                RefreshOutcome::Stored { .. } | RefreshOutcome::UpToDate => {
                    fill_gaps(store, source, &asset, coin_id, complete_through)
                        .await
                        .ok()
                        .unzip()
                }
                _ => (None, None),
            };
            AssetRefresh {
                asset,
                outcome,
                gap_days_filled,
                gap_days_remaining,
            }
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
    sleeper: &impl Sleeper,
    asset: &str,
    coin_id: Option<&str>,
    complete_through: DateTime<Utc>,
) -> Result<RefreshOutcome, AppError> {
    validate_asset_symbol(asset)?;
    let backfill_start = complete_through - Duration::days(BACKFILL_DAYS);
    let latest = store.latest_close(asset).await?;
    let resume_start = latest.map_or(backfill_start, |close| {
        close.hour_start + Duration::hours(1)
    });
    let start = resume_start.max(backfill_start);
    if start >= complete_through {
        return Ok(RefreshOutcome::UpToDate);
    }
    let requested = HourRange::new(start, complete_through)?;
    let mut range = requested;
    let mut anchor = latest.map(|close| close.close);
    let mut inserted = 0;
    let mut retries_left = PRICE_JUMP_RETRIES;
    loop {
        let sourced = match source.hourly_closes(asset, coin_id, range).await? {
            PriceLookup::Found(sourced) => sourced,
            PriceLookup::NotListed => return Ok(RefreshOutcome::NotListed),
            PriceLookup::NeedsCoinId(candidates) => {
                return Ok(RefreshOutcome::NeedsCoinId { candidates })
            }
        };
        let (stored, jump) = store_sourced(store, asset, &sourced, range, anchor).await?;
        inserted += stored;
        let Some(jump) = jump else {
            return Ok(RefreshOutcome::Stored {
                source: sourced.source,
                requested,
                inserted,
            });
        };
        if retries_left == 0 {
            return Ok(jump.needs_confirmation(inserted));
        }
        retries_left -= 1;
        sleeper.sleep(PRICE_JUMP_RETRY_DELAY).await;
        range = HourRange::new(jump.hour, complete_through)?;
        anchor = Some(jump.previous_close);
    }
}

async fn store_sourced(
    store: &impl PriceStore,
    asset: &str,
    sourced: &SourcedCloses,
    requested: HourRange,
    anchor: Option<Decimal>,
) -> Result<(u64, Option<PriceJump>), AppError> {
    validate_source_name(&sourced.source)?;
    let closes = admit_closes(&sourced.closes, requested)?;
    let jump = first_jump(anchor, &closes);
    let kept = jump.map_or(closes.len(), |(index, _)| index);
    let inserted = store
        .insert_closes(asset, &sourced.source, &closes[..kept])
        .await?;
    Ok((inserted, jump.map(|(_, jump)| jump)))
}

fn first_jump(anchor: Option<Decimal>, closes: &[HourlyClose]) -> Option<(usize, PriceJump)> {
    let previous_closes =
        std::iter::once(anchor).chain(closes.iter().map(|close| Some(close.close)));
    closes
        .iter()
        .zip(previous_closes)
        .enumerate()
        .find_map(|(index, (candidate, previous))| {
            let previous_close = previous?;
            is_price_jump(previous_close, candidate.close).then_some((
                index,
                PriceJump {
                    hour: candidate.hour_start,
                    previous_close,
                    candidate_close: candidate.close,
                },
            ))
        })
}

fn is_price_jump(previous: Decimal, candidate: Decimal) -> bool {
    let above = previous
        .checked_mul(MAX_PRICE_JUMP_RATIO)
        .is_some_and(|ceiling| candidate > ceiling);
    let below = candidate
        .checked_mul(MAX_PRICE_JUMP_RATIO)
        .is_some_and(|scaled| scaled < previous);
    above || below
}

pub async fn preview_source_closes(
    source: &impl PriceSource,
    asset: &str,
    coin_id: Option<&str>,
    range: HourRange,
) -> Result<PriceLookup, AppError> {
    validate_asset_symbol(asset)?;
    coin_id.map(validate_coin_id).transpose()?;
    if range.hour_count() > MAX_PREVIEW_DAYS * 24 {
        return Err(AppError::InvalidQuery(format!(
            "pratinjau harga maksimal {MAX_PREVIEW_DAYS} hari"
        )));
    }
    Ok(match source.hourly_closes(asset, coin_id, range).await? {
        PriceLookup::Found(sourced) => {
            validate_source_name(&sourced.source)?;
            let closes = admit_closes(&sourced.closes, range)?;
            PriceLookup::Found(SourcedCloses {
                source: sourced.source,
                closes,
            })
        }
        other => other,
    })
}

pub async fn accept_price_jump(
    store: &impl PriceStore,
    source: &impl PriceSource,
    clock: &impl Clock,
    asset: &str,
    coin_id: Option<&str>,
    hour: DateTime<Utc>,
    expected_close: Decimal,
) -> Result<RefreshOutcome, AppError> {
    validate_asset_symbol(asset)?;
    coin_id.map(validate_coin_id).transpose()?;
    let complete_through = hour_floor(clock.now());
    let backfill_start = complete_through - Duration::days(BACKFILL_DAYS);
    let follows_stored = store
        .latest_close(asset)
        .await?
        .is_none_or(|latest| hour == (latest.hour_start + Duration::hours(1)).max(backfill_start));
    let in_window = backfill_start <= hour && hour < complete_through;
    if !is_hour_aligned(hour) || !follows_stored || !in_window {
        return Err(AppError::InvalidQuery(format!(
            "jam lonjakan harga harus tepat jam, tepat sesudah harga tersimpan terakhir, \
             dalam {BACKFILL_DAYS} hari terakhir, dan sudah lewat"
        )));
    }
    let requested = HourRange::new(hour, complete_through)?;
    let sourced = match source.hourly_closes(asset, coin_id, requested).await? {
        PriceLookup::Found(sourced) => sourced,
        PriceLookup::NotListed => return Ok(RefreshOutcome::NotListed),
        PriceLookup::NeedsCoinId(candidates) => {
            return Ok(RefreshOutcome::NeedsCoinId { candidates })
        }
    };
    let accepted = HourlyClose {
        hour_start: hour,
        close: expected_close,
    };
    if admit_closes(&sourced.closes, requested)?.first() != Some(&accepted) {
        return Err(AppError::InvalidQuery(
            "harga berubah sejak pratinjau".to_string(),
        ));
    }
    let (inserted, jump) = store_sourced(store, asset, &sourced, requested, None).await?;
    Ok(match jump {
        Some(jump) => jump.needs_confirmation(inserted),
        None => RefreshOutcome::Stored {
            source: sourced.source,
            requested,
            inserted,
        },
    })
}

async fn fill_gaps(
    store: &impl PriceStore,
    source: &impl PriceSource,
    asset: &str,
    coin_id: Option<&str>,
    complete_through: DateTime<Utc>,
) -> Result<(u32, u32), AppError> {
    let backfill_first_day = (complete_through - Duration::days(BACKFILL_DAYS)).date_naive();
    let last_complete_day =
        (complete_through - Duration::hours(i64::from(DAILY_CLOSE_HOUR) + 1)).date_naive();
    let stored_before = store
        .daily_closes(asset, backfill_first_day, last_complete_day)
        .await?;
    let missing_before = missing_close_days(&stored_before, last_complete_day);
    if missing_before.is_empty() {
        return Ok((0, 0));
    }
    for (first, last) in consecutive_runs(&missing_before)
        .into_iter()
        .take(MAX_GAP_RANGES_PER_REFRESH)
    {
        let requested = HourRange::new(day_start(first), day_start(last + Duration::days(1)))?;
        let anchor = stored_before.get(&(first - Duration::days(1))).copied();
        if let Ok(PriceLookup::Found(sourced)) =
            source.hourly_closes(asset, coin_id, requested).await
        {
            store_sourced(store, asset, &sourced, requested, anchor)
                .await
                .ok();
        }
    }
    let stored_after = store
        .daily_closes(asset, backfill_first_day, last_complete_day)
        .await?;
    let missing_after = missing_close_days(&stored_after, last_complete_day);
    let count = |days: &[NaiveDate]| u32::try_from(days.len()).unwrap_or(u32::MAX);
    Ok((
        count(&missing_before).saturating_sub(count(&missing_after)),
        count(&missing_after),
    ))
}

fn missing_close_days(
    stored: &BTreeMap<NaiveDate, Decimal>,
    last_day: NaiveDate,
) -> Vec<NaiveDate> {
    let Some(first_stored) = stored.keys().next().copied() else {
        return Vec::new();
    };
    first_stored
        .iter_days()
        .take_while(|day| *day <= last_day)
        .filter(|day| !stored.contains_key(day))
        .collect()
}

fn consecutive_runs(days: &[NaiveDate]) -> Vec<(NaiveDate, NaiveDate)> {
    let mut runs: Vec<(NaiveDate, NaiveDate)> = Vec::new();
    for day in days {
        match runs.last_mut() {
            Some((_, last)) if *last + Duration::days(1) == *day => *last = *day,
            _ => runs.push((*day, *day)),
        }
    }
    runs
}

fn admit_closes(
    closes: &[HourlyClose],
    requested: HourRange,
) -> Result<Vec<HourlyClose>, AppError> {
    let rejected = |detail: String| AppError::PriceSource {
        kind: PriceFailureKind::Rejected,
        detail,
    };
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
    pub stale: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Valuation {
    pub cash: Decimal,
    pub cash_weight: Option<Decimal>,
    pub holdings: Vec<HoldingValuation>,
    pub priced_value: Decimal,
    pub total_value: Option<Decimal>,
    pub unpriced_assets: Vec<String>,
    pub is_partial: bool,
    pub dust_count: u32,
    pub dust_value: Decimal,
    pub realized_pnl: Decimal,
    pub unrealized_pnl: Decimal,
    pub priced_cost: Decimal,
    pub unpriced_cost: Decimal,
    pub unrealized_pnl_ratio: Option<Decimal>,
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
    now: DateTime<Utc>,
) -> Result<Valuation, AppError> {
    let mut holdings = Vec::new();
    let mut unpriced_assets = Vec::new();
    let mut priced_value = state.cash;
    let mut priced_cost = Decimal::ZERO;
    let mut unpriced_cost = Decimal::ZERO;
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
            Some(value) => {
                priced_value = add_usd(priced_value, value)?;
                priced_cost = add_usd(priced_cost, position.cost)?;
            }
            None => {
                unpriced_assets.push(asset.clone());
                unpriced_cost = add_usd(unpriced_cost, position.cost)?;
            }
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
            stale: priced_at
                .is_some_and(|priced_at| now - priced_at > Duration::hours(STALE_AFTER_HOURS)),
        });
    }
    let is_partial = !unpriced_assets.is_empty();
    let total_value = (!is_partial).then_some(priced_value);
    let weight_of = |value: Decimal| {
        (priced_value > Decimal::ZERO)
            .then(|| value.checked_div(priced_value))
            .flatten()
    };
    let mut unrealized_pnl = Decimal::ZERO;
    for holding in &mut holdings {
        holding.weight = holding.value.and_then(weight_of);
        if let Some(pnl) = holding.unrealized_pnl {
            unrealized_pnl = add_usd(unrealized_pnl, pnl)?;
        }
    }
    Ok(Valuation {
        cash: state.cash,
        cash_weight: weight_of(state.cash),
        holdings,
        priced_value,
        total_value,
        unpriced_assets,
        is_partial,
        dust_count: 0,
        dust_value: Decimal::ZERO,
        realized_pnl: state.realized_pnl,
        unrealized_pnl,
        priced_cost,
        unpriced_cost,
        unrealized_pnl_ratio: (priced_cost > Decimal::ZERO)
            .then(|| unrealized_pnl.checked_div(priced_cost))
            .flatten(),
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
    clock: &impl Clock,
) -> Result<Valuation, AppError> {
    let state = ledger_state(&ledger.load_all().await?)?;
    let latest = latest_closes(prices, &state).await?;
    let mut valued = value_state(&state, &latest, clock.now())?;
    let (listed, dust): (Vec<HoldingValuation>, Vec<HoldingValuation>) = valued
        .holdings
        .into_iter()
        .partition(|holding| holding.value.is_none_or(|value| value >= DUST_VALUE_USD));
    valued.holdings = listed;
    valued.dust_count = u32::try_from(dust.len()).unwrap_or(u32::MAX);
    for value in dust.iter().filter_map(|holding| holding.value) {
        valued.dust_value = add_usd(valued.dust_value, value)?;
    }
    valued.dust_value = round_usd(valued.dust_value);
    valued.holdings.sort_by(|left, right| {
        left.value
            .is_none()
            .cmp(&right.value.is_none())
            .then_with(|| right.weight.cmp(&left.weight))
            .then_with(|| left.asset.cmp(&right.asset))
    });
    Ok(valued)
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
    let weights_known = valuation.priced_value > Decimal::ZERO;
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
                    .filter(|_| !valuation.is_partial)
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

pub async fn coin_id_candidates(
    directory: &impl CoinDirectory,
    asset: &str,
) -> Result<Vec<CoinCandidate>, AppError> {
    validate_asset_symbol(asset)?;
    if asset == USD_CASH_ASSET {
        return Err(AppError::InvalidQuery(
            "USDT tidak butuh id koin".to_string(),
        ));
    }
    directory.coin_candidates(asset).await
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
