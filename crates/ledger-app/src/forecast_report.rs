use std::collections::BTreeMap;

use analytics::forecast_risk::{
    aligned_ewma_standardized_residuals, average_fz0_loss, correlation_matrix, coverage_test,
    fz0_loss, portfolio_forecast_variance, unpack_correlation_matrix,
};
use analytics::risk_attribution::{
    btc_factor_decomposition, effective_number_of_bets, is_valid_correlation_matrix,
    multivariate_filtered_var_es, volatility_attribution, BtcFactorDecomposition,
    DiversificationBets, MultivariateFhsMode, MultivariateVarResult, MIN_FACTOR_DAYS,
};
use chrono::{DateTime, Duration, NaiveDate, NaiveTime, Utc};
use ledger_hash::{ForecastRecord, ForecastValue};
use rust_decimal::prelude::ToPrimitive;

use crate::anchor::{AnchorRecord, AnchorStatus, FORECAST_STREAM};
use crate::forecast::{verify_forecast_links, ForecastStore, StoredForecast, STABLE_ASSETS};
use crate::market::{HourRange, PriceInterval, PriceStore, USD_CASH_ASSET};
use crate::performance::load_daily_closes;
use crate::risk::{asset_daily_returns, DailyCloses, Undefined};
use crate::risk_snapshots::{
    CorrelationSnapshot, InMemoryRiskSnapshotStore, RiskSnapshotStore, MAX_SNAPSHOT_AGE_DAYS,
};
use crate::valuation::valuation;
use crate::{AppError, Clock, LedgerStore};

pub const TRACK_RECORD_DAYS: i64 = 90;
pub const CORRELATION_WINDOW_DAYS: i64 = 90;
pub const RESIDUAL_WINDOW_DAYS: i64 = 530;
pub const VAR_LEVELS: [u8; 2] = [95, 99];
pub const TARGET_VOLATILITY_1D: &str = "vol_1d";
pub const TARGET_VOLATILITY_7D: &str = "vol_7d";
pub const SHORT_HISTORY_MODEL: &str = "ewma_short_history";
pub const BTC_FACTOR_ASSET: &str = "BTC";

const HOURS_PER_DAY: i64 = 24;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AnchorTiming {
    Pending,
    BeforeEnd { block_time: DateTime<Utc> },
    AfterEnd { block_time: DateTime<Utc> },
}

impl AnchorTiming {
    pub fn is_verified(self) -> bool {
        matches!(self, Self::BeforeEnd { .. })
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct LevelForecast {
    pub level: u8,
    pub value_at_risk: Option<f64>,
    pub expected_shortfall: Option<f64>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AssetForecast {
    pub asset: String,
    pub model: String,
    pub valid_from: DateTime<Utc>,
    pub valid_to: DateTime<Utc>,
    pub volatility_1d: f64,
    pub volatility_7d: Option<f64>,
    pub levels: Vec<LevelForecast>,
    pub weight: Option<f64>,
    pub anchor: AnchorTiming,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PortfolioForecast {
    pub volatility_1d: f64,
    pub levels: Vec<LevelForecast>,
    pub covered_weight: f64,
    pub uncovered_assets: Vec<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TrackDay {
    pub day: NaiveDate,
    pub forecast_volatility: f64,
    pub realized_volatility: Option<f64>,
    pub realized_return: Option<f64>,
    pub value_at_risk: Vec<(u8, f64)>,
    pub breaches: Vec<(u8, bool)>,
    pub anchor: AnchorTiming,
}

#[derive(Debug, Clone, PartialEq)]
pub struct CoverageSummary {
    pub level: u8,
    pub observations: usize,
    pub violations: usize,
    pub kupiec_p_value: f64,
    pub christoffersen_p_value: f64,
    pub mean_fz0: Option<f64>,
    pub fz0_observations: usize,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AssetTrackRecord {
    pub asset: String,
    pub days: Vec<TrackDay>,
    pub verified_days: usize,
    pub coverage: Vec<CoverageSummary>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ForecastRiskReport {
    pub generated_at: DateTime<Utc>,
    pub forecast_count: u64,
    pub assets: Vec<AssetForecast>,
    pub missing_assets: Vec<String>,
    pub portfolio: Result<PortfolioForecast, Undefined>,
    pub track_record: Vec<AssetTrackRecord>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CorrelationSource {
    DynamicSnapshot {
        method: String,
        as_of_date: NaiveDate,
        fallback_reason: Option<String>,
    },
    SampleFallback90d,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AssetRiskAttribution {
    pub asset: String,
    pub short_history: bool,
    pub weight: f64,
    pub marginal_volatility: f64,
    pub component_volatility: f64,
    pub volatility_share: f64,
    pub component_es: Vec<(u8, f64)>,
    pub component_es_share: Vec<(u8, f64)>,
    pub btc_beta: Option<f64>,
    pub weighted_btc_beta: Option<f64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TailCount {
    pub level: u8,
    pub tail_count: usize,
    pub sample_count: usize,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PortfolioRiskAttribution {
    pub correlation_source: CorrelationSource,
    pub fhs_mode: MultivariateFhsMode,
    pub volatility_covered_weight: f64,
    pub volatility_uncovered_assets: Vec<String>,
    pub var_covered_weight: f64,
    pub var_uncovered_assets: Vec<String>,
    pub tail_counts: Vec<TailCount>,
    pub asset_attributions: Vec<AssetRiskAttribution>,
    pub effective_bets: Option<DiversificationBets>,
    pub btc_factor: Option<BtcFactorDecomposition>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ForecastRiskAttributionReport {
    pub generated_at: DateTime<Utc>,
    pub portfolio: Result<PortfolioRiskAttribution, Undefined>,
}

fn decimal_value(forecast: &StoredForecast) -> Option<f64> {
    match &forecast.record.value {
        ForecastValue::Decimal(number) => number.to_f64().filter(|value| value.is_finite()),
        ForecastValue::Label(_) => None,
    }
}

pub fn var_target(level: u8) -> String {
    format!("var_{level}_1d")
}

pub fn es_target(level: u8) -> String {
    format!("es_{level}_1d")
}

pub fn anchor_timing(seq: u64, valid_to: DateTime<Utc>, anchors: &[AnchorRecord]) -> AnchorTiming {
    anchors
        .iter()
        .filter(|record| {
            record.key.stream == FORECAST_STREAM
                && record.status == AnchorStatus::Confirmed
                && record.from_seq <= seq
                && seq <= record.to_seq
        })
        .filter_map(|record| record.block_time)
        .min()
        .map_or(AnchorTiming::Pending, |block_time| {
            if block_time < valid_to {
                AnchorTiming::BeforeEnd { block_time }
            } else {
                AnchorTiming::AfterEnd { block_time }
            }
        })
}

fn horizon_days(target: &str) -> Option<i64> {
    if target.ends_with("_1d") {
        Some(1)
    } else if target.ends_with("_7d") {
        Some(7)
    } else {
        None
    }
}

fn has_daily_window(record: &ForecastRecord) -> bool {
    let starts_at_midnight = record.valid_from.time() == NaiveTime::MIN;
    horizon_days(&record.target).is_some_and(|days| {
        starts_at_midnight && record.valid_to == record.valid_from + Duration::days(days)
    })
}

fn combine_timings(timings: impl IntoIterator<Item = AnchorTiming>) -> AnchorTiming {
    let mut pending = false;
    let mut latest_before = None;
    let mut latest_after = None;
    for timing in timings {
        match timing {
            AnchorTiming::Pending => pending = true,
            AnchorTiming::BeforeEnd { block_time } => {
                latest_before = latest_before.max(Some(block_time));
            }
            AnchorTiming::AfterEnd { block_time } => {
                latest_after = latest_after.max(Some(block_time));
            }
        }
    }
    match (pending, latest_after, latest_before) {
        (true, _, _) | (false, None, None) => AnchorTiming::Pending,
        (false, Some(block_time), _) => AnchorTiming::AfterEnd { block_time },
        (false, None, Some(block_time)) => AnchorTiming::BeforeEnd { block_time },
    }
}

fn forecast_timing(forecast: &StoredForecast, anchors: &[AnchorRecord]) -> AnchorTiming {
    anchor_timing(forecast.record.seq, forecast.record.valid_to, anchors)
}

fn day_timing(day: &DayForecasts<'_>, anchors: &[AnchorRecord]) -> AnchorTiming {
    combine_timings(
        day.by_target
            .values()
            .filter(|forecast| horizon_days(&forecast.record.target) == Some(1))
            .map(|forecast| forecast_timing(forecast, anchors)),
    )
}

struct DayForecasts<'a> {
    volatility: &'a StoredForecast,
    by_target: BTreeMap<&'a str, &'a StoredForecast>,
}

fn group_by_asset_day(
    forecasts: &[StoredForecast],
) -> BTreeMap<(String, DateTime<Utc>), DayForecasts<'_>> {
    let mut grouped: BTreeMap<(String, DateTime<Utc>), BTreeMap<&str, &StoredForecast>> =
        BTreeMap::new();
    for forecast in forecasts
        .iter()
        .filter(|forecast| has_daily_window(&forecast.record))
    {
        let record = &forecast.record;
        grouped
            .entry((record.asset.clone(), record.valid_from))
            .or_default()
            .insert(record.target.as_str(), forecast);
    }
    grouped
        .into_iter()
        .filter_map(|(key, by_target)| {
            let volatility = *by_target.get(TARGET_VOLATILITY_1D)?;
            Some((
                key,
                DayForecasts {
                    volatility,
                    by_target,
                },
            ))
        })
        .collect()
}

fn level_forecasts(day: &DayForecasts<'_>) -> Vec<LevelForecast> {
    VAR_LEVELS
        .iter()
        .map(|level| LevelForecast {
            level: *level,
            value_at_risk: day
                .by_target
                .get(var_target(*level).as_str())
                .and_then(|forecast| decimal_value(forecast)),
            expected_shortfall: day
                .by_target
                .get(es_target(*level).as_str())
                .and_then(|forecast| decimal_value(forecast)),
        })
        .collect()
}

struct Realization {
    log_return: f64,
    realized_variance: f64,
}

fn realization(
    closes: &BTreeMap<DateTime<Utc>, f64>,
    valid_from: DateTime<Utc>,
) -> Option<Realization> {
    let points: Vec<f64> = (0..=HOURS_PER_DAY)
        .map(|offset| {
            closes
                .get(&(valid_from + Duration::hours(offset - 1)))
                .copied()
        })
        .collect::<Option<_>>()?;
    if points
        .iter()
        .any(|price| !price.is_finite() || *price <= 0.0)
    {
        return None;
    }
    let realized_variance = points
        .windows(2)
        .map(|pair| (pair[1] / pair[0]).ln().powi(2))
        .sum::<f64>();
    let log_return = (points[points.len() - 1] / points[0]).ln();
    (realized_variance.is_finite() && log_return.is_finite()).then_some(Realization {
        log_return,
        realized_variance,
    })
}

async fn hourly_closes(
    prices: &impl PriceStore,
    asset: &str,
    first: DateTime<Utc>,
    end: DateTime<Utc>,
) -> Result<BTreeMap<DateTime<Utc>, f64>, AppError> {
    if first >= end {
        return Ok(BTreeMap::new());
    }
    let range = HourRange::new(first, end)?;
    Ok(prices
        .price_series(asset, PriceInterval::OneHour, range)
        .await?
        .into_iter()
        .filter_map(|point| Some((point.bucket_start, point.close.to_f64()?)))
        .collect())
}

async fn asset_track_record(
    prices: &impl PriceStore,
    asset: &str,
    days: &[&DayForecasts<'_>],
    anchors: &[AnchorRecord],
) -> Result<AssetTrackRecord, AppError> {
    let first = days
        .iter()
        .map(|day| day.volatility.record.valid_from)
        .min();
    let end = days.iter().map(|day| day.volatility.record.valid_to).max();
    let closes = match (first, end) {
        (Some(first), Some(end)) => {
            hourly_closes(prices, asset, first - Duration::hours(1), end).await?
        }
        _ => BTreeMap::new(),
    };
    let mut track_days = Vec::with_capacity(days.len());
    let mut coverage_hits: BTreeMap<u8, Vec<bool>> = BTreeMap::new();
    let mut fz0_inputs: BTreeMap<u8, Vec<(f64, f64, f64)>> = BTreeMap::new();
    for day in days {
        let record = &day.volatility.record;
        let Some(forecast_volatility) = decimal_value(day.volatility) else {
            continue;
        };
        let realized = realization(&closes, record.valid_from);
        let value_at_risk: Vec<(u8, f64)> = level_forecasts(day)
            .into_iter()
            .filter_map(|level| Some((level.level, level.value_at_risk?)))
            .collect();
        let verified_levels: Vec<u8> = VAR_LEVELS
            .iter()
            .copied()
            .filter(|level| {
                day.by_target
                    .get(var_target(*level).as_str())
                    .is_some_and(|forecast| forecast_timing(forecast, anchors).is_verified())
            })
            .collect();
        let breaches: Vec<(u8, bool)> = realized.as_ref().map_or_else(Vec::new, |realized| {
            value_at_risk
                .iter()
                .map(|(level, var)| (*level, realized.log_return < -var))
                .collect()
        });
        for (level, hit) in &breaches {
            if verified_levels.contains(level) {
                coverage_hits.entry(*level).or_default().push(*hit);
            }
        }
        if let Some(realized) = &realized {
            for level in level_forecasts(day) {
                let es_verified = day
                    .by_target
                    .get(es_target(level.level).as_str())
                    .is_some_and(|forecast| forecast_timing(forecast, anchors).is_verified());
                let level_fraction = f64::from(level.level) / 100.0;
                if let (true, true, Some(var), Some(es)) = (
                    verified_levels.contains(&level.level),
                    es_verified,
                    level.value_at_risk,
                    level.expected_shortfall,
                ) {
                    if fz0_loss(realized.log_return, var, es, level_fraction).is_none() {
                        continue;
                    }
                    fz0_inputs
                        .entry(level.level)
                        .or_default()
                        .push((realized.log_return, var, es));
                }
            }
        }
        track_days.push(TrackDay {
            day: record.valid_from.date_naive(),
            forecast_volatility,
            realized_volatility: realized
                .as_ref()
                .map(|realized| realized.realized_variance.sqrt()),
            realized_return: realized.as_ref().map(|realized| realized.log_return),
            value_at_risk,
            breaches,
            anchor: day_timing(day, anchors),
        });
    }
    let verified_days = track_days
        .iter()
        .filter(|day| day.anchor.is_verified())
        .count();
    let coverage = VAR_LEVELS
        .iter()
        .filter_map(|level| {
            let hits = coverage_hits.get(level)?;
            let test = coverage_test(hits, f64::from(*level) / 100.0)?;
            let fz0 = fz0_inputs.get(level).map_or(&[][..], Vec::as_slice);
            Some(CoverageSummary {
                level: *level,
                observations: test.observations,
                violations: test.violations,
                kupiec_p_value: test.kupiec_p_value,
                christoffersen_p_value: test.independence_p_value,
                mean_fz0: average_fz0_loss(fz0, f64::from(*level) / 100.0),
                fz0_observations: fz0.len(),
            })
        })
        .collect();
    Ok(AssetTrackRecord {
        asset: asset.to_string(),
        verified_days,
        days: track_days,
        coverage,
    })
}

const FIAT_CASH_HOLDING: &str = "USD";

fn is_cash_like(asset: &str) -> bool {
    asset == USD_CASH_ASSET || asset == FIAT_CASH_HOLDING || STABLE_ASSETS.contains(&asset)
}

fn common_days(
    closes: &DailyCloses,
    assets: &[&str],
    first_day: NaiveDate,
    last_day: NaiveDate,
) -> Vec<NaiveDate> {
    first_day
        .iter_days()
        .take_while(|day| *day <= last_day)
        .filter(|day| {
            assets.iter().all(|asset| {
                closes.get(*asset).is_some_and(|daily| {
                    daily.contains_key(day) && daily.contains_key(&(*day - Duration::days(1)))
                })
            })
        })
        .collect()
}

fn float_returns(
    closes: &DailyCloses,
    assets: &[&str],
    days: &[NaiveDate],
) -> Result<Vec<Vec<f64>>, Undefined> {
    assets
        .iter()
        .map(|asset| {
            asset_daily_returns(closes, asset, days)?
                .iter()
                .map(|value| value.to_f64().ok_or(Undefined::NotComputable))
                .collect::<Result<Vec<f64>, Undefined>>()
        })
        .collect()
}

fn sample_correlations(
    closes: &DailyCloses,
    assets: &[&str],
    first_day: NaiveDate,
    last_day: NaiveDate,
) -> Option<Vec<Vec<f64>>> {
    let days = common_days(closes, assets, first_day, last_day);
    let returns = float_returns(closes, assets, &days).ok()?;
    let window = usize::try_from(CORRELATION_WINDOW_DAYS).unwrap_or(usize::MAX);
    let recent: Vec<Vec<f64>> = returns
        .iter()
        .map(|series| series[series.len().saturating_sub(window)..].to_vec())
        .collect();
    correlation_matrix(&recent)
}

fn snapshot_correlations(snapshot: &CorrelationSnapshot, assets: &[&str]) -> Option<Vec<Vec<f64>>> {
    if snapshot.assets.len() != snapshot.asset_tiers.len() {
        return None;
    }
    let full = unpack_correlation_matrix(snapshot.assets.len(), &snapshot.matrix_upper)?;
    let indexes: Vec<usize> = assets
        .iter()
        .map(|asset| snapshot.assets.iter().position(|known| known == asset))
        .collect::<Option<_>>()?;
    let matrix: Vec<Vec<f64>> = indexes
        .iter()
        .map(|row| indexes.iter().map(|column| full[*row][*column]).collect())
        .collect();
    is_valid_correlation_matrix(&matrix).then_some(matrix)
}

struct PortfolioAnalysis {
    forecast: Result<PortfolioForecast, Undefined>,
    attribution: Result<PortfolioRiskAttribution, Undefined>,
}

impl PortfolioAnalysis {
    fn undefined(reason: Undefined) -> Self {
        Self {
            forecast: Err(reason.clone()),
            attribution: Err(reason),
        }
    }
}

fn uncovered(held: &[(String, f64)], scope: &[(&AssetForecast, f64)]) -> Vec<String> {
    held.iter()
        .filter(|(asset, weight)| {
            *weight > 0.0
                && !is_cash_like(asset)
                && !scope.iter().any(|(forecast, _)| &forecast.asset == asset)
        })
        .map(|(asset, _)| asset.clone())
        .collect()
}

fn names<'a>(scope: &[(&'a AssetForecast, f64)]) -> Vec<&'a str> {
    scope
        .iter()
        .map(|(forecast, _)| forecast.asset.as_str())
        .collect()
}

fn scope_weights(scope: &[(&AssetForecast, f64)]) -> Vec<f64> {
    scope.iter().map(|(_, weight)| *weight).collect()
}

fn scope_variances(scope: &[(&AssetForecast, f64)]) -> Vec<f64> {
    scope
        .iter()
        .map(|(forecast, _)| forecast.volatility_1d.powi(2))
        .collect()
}

fn btc_factor(
    closes: &DailyCloses,
    assets: &[&str],
    weights: &[f64],
    first_day: NaiveDate,
    last_day: NaiveDate,
) -> Option<BtcFactorDecomposition> {
    let mut with_btc = assets.to_vec();
    with_btc.push(BTC_FACTOR_ASSET);
    let days = common_days(closes, &with_btc, first_day, last_day);
    if days.len() < MIN_FACTOR_DAYS {
        return None;
    }
    let mut returns = float_returns(closes, &with_btc, &days).ok()?;
    let btc_returns = returns.pop()?;
    btc_factor_decomposition(weights, &returns, &btc_returns)
}

fn analyze_portfolio(
    assets: &[AssetForecast],
    held: &[(String, f64)],
    closes: &DailyCloses,
    snapshot: Option<&CorrelationSnapshot>,
    first_day: NaiveDate,
    last_day: NaiveDate,
) -> PortfolioAnalysis {
    let cash_weight: f64 = held
        .iter()
        .filter(|(asset, weight)| *weight > 0.0 && is_cash_like(asset))
        .map(|(_, weight)| *weight)
        .sum();
    let volatility_scope: Vec<(&AssetForecast, f64)> = assets
        .iter()
        .filter_map(|forecast| Some((forecast, forecast.weight?)))
        .filter(|(_, weight)| *weight > 0.0)
        .collect();
    if volatility_scope.is_empty() {
        return PortfolioAnalysis::undefined(Undefined::EmptyPortfolio);
    }
    let var_scope: Vec<(&AssetForecast, f64)> = volatility_scope
        .iter()
        .copied()
        .filter(|(forecast, _)| {
            forecast
                .levels
                .iter()
                .any(|level| level.value_at_risk.is_some())
        })
        .collect();
    let volatility_names = names(&volatility_scope);
    let var_names = names(&var_scope);
    let dynamic = snapshot.and_then(|snapshot| {
        snapshot_correlations(snapshot, &volatility_names).map(|matrix| (snapshot, matrix))
    });
    let (correlation_source, requested_mode, volatility_correlations, var_correlations) =
        match dynamic {
            Some((snapshot, matrix)) => (
                CorrelationSource::DynamicSnapshot {
                    method: snapshot.method.clone(),
                    as_of_date: snapshot.as_of_date,
                    fallback_reason: snapshot.fallback_reason.clone(),
                },
                snapshot.fhs_mode,
                Some(matrix),
                snapshot_correlations(snapshot, &var_names),
            ),
            None => (
                CorrelationSource::SampleFallback90d,
                MultivariateFhsMode::Direct,
                sample_correlations(closes, &volatility_names, first_day, last_day),
                sample_correlations(closes, &var_names, first_day, last_day),
            ),
        };
    let Some(volatility_correlations) = volatility_correlations else {
        return PortfolioAnalysis::undefined(Undefined::NotComputable);
    };
    let weights = scope_weights(&volatility_scope);
    let variances = scope_variances(&volatility_scope);
    let Some(variance) =
        portfolio_forecast_variance(&weights, &variances, &volatility_correlations)
    else {
        return PortfolioAnalysis::undefined(Undefined::NotComputable);
    };
    let var_weights = scope_weights(&var_scope);
    let var_variances = scope_variances(&var_scope);
    let var_days = common_days(closes, &var_names, first_day, last_day);
    let residuals = float_returns(closes, &var_names, &var_days)
        .ok()
        .and_then(|returns| aligned_ewma_standardized_residuals(&returns));
    let var_results: Vec<(u8, Option<MultivariateVarResult>)> = VAR_LEVELS
        .iter()
        .map(|level| {
            let result = match (&var_correlations, &residuals) {
                (Some(correlations), Some(residuals)) if !var_scope.is_empty() => {
                    multivariate_filtered_var_es(
                        &var_weights,
                        &var_variances,
                        correlations,
                        residuals,
                        f64::from(*level) / 100.0,
                        requested_mode,
                    )
                }
                _ => None,
            };
            (*level, result)
        })
        .collect();
    let levels = var_results
        .iter()
        .map(|(level, result)| LevelForecast {
            level: *level,
            value_at_risk: result.as_ref().map(|result| result.value_at_risk),
            expected_shortfall: result.as_ref().map(|result| result.expected_shortfall),
        })
        .collect();
    let forecast = Ok(PortfolioForecast {
        volatility_1d: variance.sqrt(),
        levels,
        covered_weight: weights.iter().sum::<f64>() + cash_weight,
        uncovered_assets: uncovered(held, &volatility_scope),
    });
    let Some(contributions) =
        volatility_attribution(&weights, &variances, &volatility_correlations)
    else {
        return PortfolioAnalysis {
            forecast,
            attribution: Err(Undefined::NotComputable),
        };
    };
    let btc_factor = btc_factor(closes, &volatility_names, &weights, first_day, last_day);
    let asset_attributions = volatility_scope
        .iter()
        .zip(&contributions)
        .enumerate()
        .map(|(index, ((forecast, weight), contribution))| {
            let var_index = var_names
                .iter()
                .position(|name| *name == forecast.asset.as_str());
            let component = |share: bool| -> Vec<(u8, f64)> {
                var_results
                    .iter()
                    .filter_map(|(level, result)| {
                        let result = result.as_ref()?;
                        let position = var_index?;
                        let values = if share {
                            &result.component_es_share
                        } else {
                            &result.component_es
                        };
                        Some((*level, *values.get(position)?))
                    })
                    .collect()
            };
            let beta = btc_factor
                .as_ref()
                .and_then(|factor| factor.asset_betas.get(index));
            AssetRiskAttribution {
                asset: forecast.asset.clone(),
                short_history: forecast.model == SHORT_HISTORY_MODEL,
                weight: *weight,
                marginal_volatility: contribution.marginal,
                component_volatility: contribution.component,
                volatility_share: contribution.share,
                component_es: component(false),
                component_es_share: component(true),
                btc_beta: beta.map(|beta| beta.beta),
                weighted_btc_beta: beta.map(|beta| beta.weighted_beta),
            }
        })
        .collect();
    let fhs_mode = var_results
        .iter()
        .find_map(|(_, result)| result.as_ref().map(|result| result.mode_used))
        .unwrap_or(MultivariateFhsMode::Direct);
    PortfolioAnalysis {
        forecast,
        attribution: Ok(PortfolioRiskAttribution {
            correlation_source,
            fhs_mode,
            volatility_covered_weight: weights.iter().sum::<f64>() + cash_weight,
            volatility_uncovered_assets: uncovered(held, &volatility_scope),
            var_covered_weight: var_weights.iter().sum::<f64>() + cash_weight,
            var_uncovered_assets: uncovered(held, &var_scope),
            tail_counts: var_results
                .iter()
                .filter_map(|(level, result)| {
                    let result = result.as_ref()?;
                    Some(TailCount {
                        level: *level,
                        tail_count: result.tail_count,
                        sample_count: result.sample_count,
                    })
                })
                .collect(),
            asset_attributions,
            effective_bets: effective_number_of_bets(
                &weights,
                &variances,
                &volatility_correlations,
            ),
            btc_factor,
        }),
    }
}

async fn portfolio_analysis(
    prices: &impl PriceStore,
    snapshots: &impl RiskSnapshotStore,
    assets: &[AssetForecast],
    held: &[(String, f64)],
    today: NaiveDate,
) -> Result<PortfolioAnalysis, AppError> {
    let mut wanted: Vec<String> = assets
        .iter()
        .filter(|forecast| forecast.weight.is_some_and(|weight| weight > 0.0))
        .map(|forecast| forecast.asset.clone())
        .collect();
    if wanted.is_empty() {
        return Ok(PortfolioAnalysis::undefined(Undefined::EmptyPortfolio));
    }
    if !wanted.iter().any(|asset| asset == BTC_FACTOR_ASSET) {
        wanted.push(BTC_FACTOR_ASSET.to_string());
    }
    let last_day = today - Duration::days(1);
    let first_day = last_day - Duration::days(RESIDUAL_WINDOW_DAYS);
    let closes = load_daily_closes(prices, wanted, first_day - Duration::days(1), last_day).await?;
    let snapshot = snapshots
        .latest_correlation_snapshot(today)
        .await
        .ok()
        .flatten()
        .filter(|snapshot| {
            snapshot.as_of_date <= today
                && today - snapshot.as_of_date <= Duration::days(MAX_SNAPSHOT_AGE_DAYS)
        });
    Ok(analyze_portfolio(
        assets,
        held,
        &closes,
        snapshot.as_ref(),
        first_day,
        last_day,
    ))
}

struct CurrentForecasts {
    now: DateTime<Utc>,
    stored: Vec<StoredForecast>,
    assets: Vec<AssetForecast>,
    missing_assets: Vec<String>,
    held: Vec<(String, f64)>,
}

async fn current_forecasts(
    ledger: &impl LedgerStore,
    prices: &impl PriceStore,
    forecasts: &impl ForecastStore,
    anchors: &[AnchorRecord],
    clock: &impl Clock,
) -> Result<CurrentForecasts, AppError> {
    let now = clock.now();
    let stored = forecasts.load_forecasts().await?;
    verify_forecast_links(&stored)?;
    let tracked = forecasts.forecast_assets().await?;
    let valued = valuation(ledger, prices, clock).await?;
    let mut held: Vec<(String, f64)> = valued
        .holdings
        .iter()
        .filter_map(|holding| Some((holding.asset.clone(), holding.weight?.to_f64()?)))
        .collect();
    if let Some(cash) = valued
        .cash_weight
        .and_then(|weight| weight.to_f64())
        .filter(|weight| weight.is_finite() && *weight > 0.0)
    {
        held.push((FIAT_CASH_HOLDING.to_string(), cash));
    }
    let weight_of = |asset: &str| {
        held.iter()
            .find(|(held_asset, _)| held_asset == asset)
            .map(|(_, weight)| *weight)
    };
    let grouped = group_by_asset_day(&stored);
    let mut assets = Vec::new();
    let mut missing_assets = Vec::new();
    for asset in &tracked {
        let current = grouped
            .iter()
            .filter(|((forecast_asset, valid_from), day)| {
                forecast_asset == asset
                    && *valid_from <= now
                    && now < day.volatility.record.valid_to
            })
            .max_by_key(|((_, valid_from), _)| *valid_from);
        let Some((_, day)) = current else {
            missing_assets.push(asset.clone());
            continue;
        };
        let record = &day.volatility.record;
        let Some(volatility_1d) = decimal_value(day.volatility) else {
            missing_assets.push(asset.clone());
            continue;
        };
        assets.push(AssetForecast {
            asset: asset.clone(),
            model: day.volatility.model.clone(),
            valid_from: record.valid_from,
            valid_to: record.valid_to,
            volatility_1d,
            volatility_7d: day
                .by_target
                .get(TARGET_VOLATILITY_7D)
                .and_then(|forecast| decimal_value(forecast)),
            levels: level_forecasts(day),
            weight: weight_of(asset),
            anchor: day_timing(day, anchors),
        });
    }
    drop(grouped);
    Ok(CurrentForecasts {
        now,
        stored,
        assets,
        missing_assets,
        held,
    })
}

pub async fn forecast_risk_report(
    ledger: &impl LedgerStore,
    prices: &impl PriceStore,
    forecasts: &impl ForecastStore,
    anchors: &[AnchorRecord],
    clock: &impl Clock,
) -> Result<ForecastRiskReport, AppError> {
    forecast_risk_report_with_snapshots(
        ledger,
        prices,
        forecasts,
        &InMemoryRiskSnapshotStore::default(),
        anchors,
        clock,
    )
    .await
}

pub async fn forecast_risk_report_with_snapshots(
    ledger: &impl LedgerStore,
    prices: &impl PriceStore,
    forecasts: &impl ForecastStore,
    snapshots: &impl RiskSnapshotStore,
    anchors: &[AnchorRecord],
    clock: &impl Clock,
) -> Result<ForecastRiskReport, AppError> {
    let current = current_forecasts(ledger, prices, forecasts, anchors, clock).await?;
    let now = current.now;
    let analysis = portfolio_analysis(
        prices,
        snapshots,
        &current.assets,
        &current.held,
        now.date_naive(),
    )
    .await?;
    let grouped = group_by_asset_day(&current.stored);
    let window_start = now - Duration::days(TRACK_RECORD_DAYS);
    let mut by_asset: BTreeMap<&str, Vec<&DayForecasts<'_>>> = BTreeMap::new();
    for ((asset, valid_from), day) in &grouped {
        if *valid_from >= window_start && day.volatility.record.valid_to <= now {
            by_asset.entry(asset.as_str()).or_default().push(day);
        }
    }
    let mut track_record = Vec::with_capacity(by_asset.len());
    for (asset, days) in by_asset {
        track_record.push(asset_track_record(prices, asset, &days, anchors).await?);
    }
    Ok(ForecastRiskReport {
        generated_at: now,
        forecast_count: u64::try_from(current.stored.len()).unwrap_or(u64::MAX),
        assets: current.assets,
        missing_assets: current.missing_assets,
        portfolio: analysis.forecast,
        track_record,
    })
}

pub async fn forecast_risk_attribution(
    ledger: &impl LedgerStore,
    prices: &impl PriceStore,
    forecasts: &impl ForecastStore,
    snapshots: &impl RiskSnapshotStore,
    clock: &impl Clock,
) -> Result<ForecastRiskAttributionReport, AppError> {
    let current = current_forecasts(ledger, prices, forecasts, &[], clock).await?;
    let analysis = portfolio_analysis(
        prices,
        snapshots,
        &current.assets,
        &current.held,
        current.now.date_naive(),
    )
    .await?;
    Ok(ForecastRiskAttributionReport {
        generated_at: current.now,
        portfolio: analysis.attribution,
    })
}
