use std::collections::BTreeMap;

use analytics::forecast_risk::{
    correlation_matrix, coverage_test, ewma_standardized_residuals, filtered_value_at_risk,
    portfolio_forecast_variance,
};
use chrono::{DateTime, Duration, NaiveDate, NaiveTime, Utc};
use ledger_hash::{ForecastRecord, ForecastValue};
use rust_decimal::prelude::ToPrimitive;

use crate::anchor::{AnchorRecord, AnchorStatus, FORECAST_STREAM};
use crate::forecast::{verify_forecast_links, ForecastStore, StoredForecast};
use crate::market::{HourRange, PriceInterval, PriceStore};
use crate::performance::load_daily_closes;
use crate::risk::{asset_daily_returns, DailyCloses, Undefined};
use crate::valuation::valuation;
use crate::{AppError, Clock, LedgerStore};

pub const TRACK_RECORD_DAYS: i64 = 90;
pub const CORRELATION_WINDOW_DAYS: i64 = 90;
pub const RESIDUAL_WINDOW_DAYS: i64 = 365;
pub const VAR_LEVELS: [u8; 2] = [95, 99];
pub const TARGET_VOLATILITY_1D: &str = "vol_1d";
pub const TARGET_VOLATILITY_7D: &str = "vol_7d";
pub const SHORT_HISTORY_MODEL: &str = "ewma_short_history";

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
            Some(CoverageSummary {
                level: *level,
                observations: test.observations,
                violations: test.violations,
                kupiec_p_value: test.kupiec_p_value,
                christoffersen_p_value: test.independence_p_value,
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

async fn portfolio_forecast(
    prices: &impl PriceStore,
    assets: &[AssetForecast],
    held: &[(String, f64)],
    today: NaiveDate,
) -> Result<Result<PortfolioForecast, Undefined>, AppError> {
    let covered: Vec<(&AssetForecast, f64)> = assets
        .iter()
        .filter(|forecast| forecast.model != SHORT_HISTORY_MODEL)
        .filter_map(|forecast| Some((forecast, forecast.weight?)))
        .filter(|(_, weight)| *weight > 0.0)
        .collect();
    if covered.is_empty() {
        return Ok(Err(Undefined::EmptyPortfolio));
    }
    let uncovered_assets: Vec<String> = held
        .iter()
        .filter(|(asset, weight)| {
            *weight > 0.0 && !covered.iter().any(|(forecast, _)| &forecast.asset == asset)
        })
        .map(|(asset, _)| asset.clone())
        .collect();
    let last_day = today - Duration::days(1);
    let first_day = last_day - Duration::days(RESIDUAL_WINDOW_DAYS);
    let covered_assets: Vec<String> = covered
        .iter()
        .map(|(forecast, _)| forecast.asset.clone())
        .collect();
    let closes = load_daily_closes(
        prices,
        covered_assets,
        first_day - Duration::days(1),
        last_day,
    )
    .await?;
    Ok(portfolio_from_closes(
        &covered,
        &closes,
        first_day,
        last_day,
        uncovered_assets,
    ))
}

fn portfolio_from_closes(
    covered: &[(&AssetForecast, f64)],
    closes: &DailyCloses,
    first_day: NaiveDate,
    last_day: NaiveDate,
    uncovered_assets: Vec<String>,
) -> Result<PortfolioForecast, Undefined> {
    let days: Vec<NaiveDate> = first_day
        .iter_days()
        .take_while(|day| *day <= last_day)
        .filter(|day| {
            covered.iter().all(|(forecast, _)| {
                closes.get(&forecast.asset).is_some_and(|daily| {
                    daily.contains_key(day) && daily.contains_key(&(*day - Duration::days(1)))
                })
            })
        })
        .collect();
    let returns: Vec<Vec<f64>> = covered
        .iter()
        .map(|(forecast, _)| {
            asset_daily_returns(closes, &forecast.asset, &days)?
                .iter()
                .map(|value| value.to_f64().ok_or(Undefined::NotComputable))
                .collect::<Result<Vec<f64>, Undefined>>()
        })
        .collect::<Result<_, _>>()?;
    let window = usize::try_from(CORRELATION_WINDOW_DAYS).unwrap_or(usize::MAX);
    let recent: Vec<Vec<f64>> = returns
        .iter()
        .map(|series| series[series.len().saturating_sub(window)..].to_vec())
        .collect();
    let correlations = correlation_matrix(&recent).ok_or(Undefined::NotComputable)?;
    let weights: Vec<f64> = covered.iter().map(|(_, weight)| *weight).collect();
    let variances: Vec<f64> = covered
        .iter()
        .map(|(forecast, _)| forecast.volatility_1d.powi(2))
        .collect();
    let variance = portfolio_forecast_variance(&weights, &variances, &correlations)
        .ok_or(Undefined::NotComputable)?;
    let portfolio_returns: Vec<f64> = (0..days.len())
        .map(|index| {
            weights
                .iter()
                .zip(&returns)
                .map(|(weight, series)| weight * series[index])
                .sum()
        })
        .collect();
    let residuals = ewma_standardized_residuals(&portfolio_returns);
    let levels = VAR_LEVELS
        .iter()
        .map(|level| {
            let estimate = residuals.as_deref().and_then(|residuals| {
                filtered_value_at_risk(residuals, variance, f64::from(*level) / 100.0)
            });
            LevelForecast {
                level: *level,
                value_at_risk: estimate.map(|estimate| estimate.value_at_risk),
                expected_shortfall: estimate.map(|estimate| estimate.expected_shortfall),
            }
        })
        .collect();
    Ok(PortfolioForecast {
        volatility_1d: variance.sqrt(),
        levels,
        covered_weight: weights.iter().sum(),
        uncovered_assets,
    })
}

pub async fn forecast_risk_report(
    ledger: &impl LedgerStore,
    prices: &impl PriceStore,
    forecasts: &impl ForecastStore,
    anchors: &[AnchorRecord],
    clock: &impl Clock,
) -> Result<ForecastRiskReport, AppError> {
    let now = clock.now();
    let stored = forecasts.load_forecasts().await?;
    verify_forecast_links(&stored)?;
    let tracked = forecasts.forecast_assets().await?;
    let grouped = group_by_asset_day(&stored);
    let valued = valuation(ledger, prices, clock).await?;
    let held: Vec<(String, f64)> = valued
        .holdings
        .iter()
        .filter_map(|holding| Some((holding.asset.clone(), holding.weight?.to_f64()?)))
        .collect();
    let weight_of = |asset: &str| {
        held.iter()
            .find(|(held_asset, _)| held_asset == asset)
            .map(|(_, weight)| *weight)
    };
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
    let portfolio = portfolio_forecast(prices, &assets, &held, now.date_naive()).await?;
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
        forecast_count: u64::try_from(stored.len()).unwrap_or(u64::MAX),
        assets,
        missing_assets,
        portfolio,
        track_record,
    })
}
