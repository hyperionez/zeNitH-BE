use std::collections::{BTreeMap, BTreeSet, HashSet};

use chrono::{Duration, NaiveDate};
use ledger_core::{replay, Event, EventType, LedgerState};
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;

use crate::market::{PriceStore, SettingsStore, USD_CASH_ASSET};
use crate::performance::{
    covered_daily_returns, first_needed_day, load_daily_closes, CoveredDailyReturn,
};
use crate::valuation::{latest_closes, ledger_state, value_state};
use crate::{AppError, Clock, LedgerStore};

pub type DailyCloses = BTreeMap<String, BTreeMap<NaiveDate, Decimal>>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Undefined {
    NoHistory,
    FirstDay,
    ZeroPriorValue,
    PriorDayUndefined,
    MissingPrice { asset: String, day: NaiveDate },
    ReplayFailed(String),
    ArithmeticOverflow,
    Gap { day: NaiveDate },
    EmptyPortfolio,
    NotComputable,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AnalyticsReturns(Vec<f64>);

impl AnalyticsReturns {
    pub fn from_decimal_returns(returns: &[Decimal]) -> Result<Self, Undefined> {
        returns
            .iter()
            .map(|daily_return| daily_return.to_f64().ok_or(Undefined::NotComputable))
            .collect::<Result<_, _>>()
            .map(Self)
    }

    pub fn as_slice(&self) -> &[f64] {
        &self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RiskWindow {
    ThirtyDays,
    NinetyDays,
    OneYear,
    SinceInception,
}

impl RiskWindow {
    pub const FORWARD_FALLBACK_DAYS: i64 = 365;

    pub fn days(self) -> Option<i64> {
        match self {
            Self::ThirtyDays => Some(30),
            Self::NinetyDays => Some(90),
            Self::OneYear => Some(365),
            Self::SinceInception => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct PerformanceMetrics {
    pub days: usize,
    pub total_return: f64,
    pub annualized_return: Option<f64>,
    pub annualized_volatility: Option<f64>,
    pub max_drawdown: f64,
    pub sharpe_ratio: Option<f64>,
    pub sortino_ratio: Option<f64>,
    pub calmar_ratio: Option<f64>,
    pub value_at_risk: Option<f64>,
    pub conditional_value_at_risk: Option<f64>,
    pub best_day: Option<f64>,
    pub worst_day: Option<f64>,
    pub positive_day_ratio: Option<f64>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BenchmarkMetrics {
    pub asset: String,
    pub benchmark_total_return: f64,
    pub beta: Option<f64>,
    pub correlation: Option<f64>,
    pub jensen_alpha: Option<f64>,
    pub tracking_error: Option<f64>,
    pub information_ratio: Option<f64>,
    pub treynor_ratio: Option<f64>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct EquityPoint {
    pub day: NaiveDate,
    pub equity: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct WeightedAsset {
    pub asset: String,
    pub weight: Decimal,
    pub risk_contribution: Option<f64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExclusionReason {
    Unpriced,
    ShortHistory { days: usize },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExcludedAsset {
    pub asset: String,
    pub reason: ExclusionReason,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ForwardRisk {
    pub first_day: NaiveDate,
    pub excluded_assets: Vec<ExcludedAsset>,
    pub assets: Vec<WeightedAsset>,
    pub metrics: PerformanceMetrics,
    pub benchmark: Result<BenchmarkMetrics, Undefined>,
    pub diversification_ratio: Option<f64>,
    pub herfindahl_index: Option<f64>,
    pub effective_position_count: Option<f64>,
    pub largest_weight: Option<f64>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct HistoricalRisk {
    pub daily_returns: Vec<CoveredDailyReturn>,
    pub partial_days: usize,
    pub metrics: Result<PerformanceMetrics, Undefined>,
    pub equity_curve: Vec<EquityPoint>,
    pub benchmark: Result<BenchmarkMetrics, Undefined>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RiskReport {
    pub window: RiskWindow,
    pub through_day: NaiveDate,
    pub risk_free_rate: Decimal,
    pub benchmark_asset: String,
    pub forward: Result<ForwardRisk, Undefined>,
    pub historical: HistoricalRisk,
}

pub(crate) fn effective_events(events: &[Event]) -> Result<Vec<(NaiveDate, Event)>, AppError> {
    let reversed: HashSet<u64> = events
        .iter()
        .filter_map(|event| event.reverses_seq)
        .collect();
    events
        .iter()
        .filter(|event| event.event_type != EventType::Reversal && !reversed.contains(&event.seq))
        .map(|event| {
            let occurred_at = event.occurred_at.ok_or_else(|| {
                AppError::Store(format!("event #{} tanpa occurred_at", event.seq))
            })?;
            Ok((occurred_at.date_naive(), event.clone()))
        })
        .collect()
}

pub(crate) fn replay_through(
    dated_events: &[(NaiveDate, Event)],
    day: NaiveDate,
) -> Result<LedgerState, Undefined> {
    replay_where(dated_events, |(event_day, _)| *event_day <= day)
}

pub(crate) fn replay_where(
    dated_events: &[(NaiveDate, Event)],
    include: impl Fn(&(NaiveDate, Event)) -> bool,
) -> Result<LedgerState, Undefined> {
    let events: Vec<Event> = dated_events
        .iter()
        .filter(|dated| include(dated))
        .zip(1_u64..)
        .map(|((_, event), seq)| Event {
            seq,
            ..event.clone()
        })
        .collect();
    replay(&events).map_err(|error| Undefined::ReplayFailed(error.to_string()))
}

pub fn first_event_day(events: &[Event]) -> Result<Option<NaiveDate>, AppError> {
    Ok(effective_events(events)?.iter().map(|(day, _)| *day).min())
}

pub fn asset_daily_returns(
    closes: &DailyCloses,
    asset: &str,
    days: &[NaiveDate],
) -> Result<Vec<Decimal>, Undefined> {
    let close_on = |day: NaiveDate| {
        closes
            .get(asset)
            .and_then(|daily| daily.get(&day))
            .copied()
            .ok_or_else(|| Undefined::MissingPrice {
                asset: asset.to_string(),
                day,
            })
    };
    days.iter()
        .map(|day| {
            let previous = close_on(*day - Duration::days(1))?;
            let current = close_on(*day)?;
            current
                .checked_div(previous)
                .and_then(|ratio| ratio.checked_sub(Decimal::ONE))
                .ok_or(Undefined::ArithmeticOverflow)
        })
        .collect()
}

fn performance_metrics(returns: &AnalyticsReturns, risk_free_rate: f64) -> PerformanceMetrics {
    let returns = returns.as_slice();
    PerformanceMetrics {
        days: returns.len(),
        total_return: analytics::total_return(returns),
        annualized_return: analytics::annualized_return(returns),
        annualized_volatility: analytics::annualized_volatility(returns),
        max_drawdown: analytics::max_drawdown(returns),
        sharpe_ratio: analytics::sharpe_ratio(returns, risk_free_rate),
        sortino_ratio: analytics::sortino_ratio(returns, risk_free_rate),
        calmar_ratio: analytics::calmar_ratio(returns),
        value_at_risk: analytics::value_at_risk(returns),
        conditional_value_at_risk: analytics::conditional_value_at_risk(returns),
        best_day: analytics::best_day(returns),
        worst_day: analytics::worst_day(returns),
        positive_day_ratio: analytics::positive_day_ratio(returns),
    }
}

fn benchmark_metrics(
    returns: &AnalyticsReturns,
    closes: &DailyCloses,
    benchmark_asset: &str,
    days: &[NaiveDate],
    risk_free_rate: f64,
) -> Result<BenchmarkMetrics, Undefined> {
    let benchmark = AnalyticsReturns::from_decimal_returns(&asset_daily_returns(
        closes,
        benchmark_asset,
        days,
    )?)?;
    let (returns, benchmark) = (returns.as_slice(), benchmark.as_slice());
    Ok(BenchmarkMetrics {
        asset: benchmark_asset.to_string(),
        benchmark_total_return: analytics::total_return(benchmark),
        beta: analytics::beta(returns, benchmark),
        correlation: analytics::correlation(returns, benchmark),
        jensen_alpha: analytics::jensen_alpha(returns, benchmark, risk_free_rate),
        tracking_error: analytics::tracking_error(returns, benchmark),
        information_ratio: analytics::information_ratio(returns, benchmark),
        treynor_ratio: analytics::treynor_ratio(returns, benchmark, risk_free_rate),
    })
}

pub(crate) fn window_days(through_day: NaiveDate, days: i64) -> Vec<NaiveDate> {
    (0..days)
        .rev()
        .map(|offset| through_day - Duration::days(offset))
        .collect()
}

fn historical_risk(
    daily_returns: Vec<CoveredDailyReturn>,
    window: RiskWindow,
    closes: &DailyCloses,
    benchmark_asset: &str,
    risk_free_rate: Result<f64, Undefined>,
) -> HistoricalRisk {
    let in_window: Vec<&CoveredDailyReturn> = match window.days() {
        Some(days) => daily_returns
            .iter()
            .rev()
            .take(usize::try_from(days).unwrap_or(usize::MAX))
            .rev()
            .collect(),
        None => daily_returns.iter().collect(),
    };
    let partial_days = in_window.iter().filter(|daily| daily.is_partial()).count();
    let defined: Result<Vec<(NaiveDate, Decimal)>, Undefined> = in_window
        .iter()
        .skip_while(|daily| daily.daily_return.is_err())
        .map(|daily| {
            daily
                .daily_return
                .clone()
                .map(|value| (daily.day, value))
                .map_err(|_| Undefined::Gap { day: daily.day })
        })
        .collect();
    let prepared = defined.and_then(|defined| {
        if defined.is_empty() {
            return Err(if daily_returns.is_empty() {
                Undefined::NoHistory
            } else {
                Undefined::NotComputable
            });
        }
        let (days, values): (Vec<NaiveDate>, Vec<Decimal>) = defined.into_iter().unzip();
        Ok((days, AnalyticsReturns::from_decimal_returns(&values)?))
    });
    let (metrics, equity_curve, benchmark) = match (prepared, risk_free_rate) {
        (Ok((days, returns)), Ok(risk_free_rate)) => {
            let curve_days = days
                .first()
                .map(|first| *first - Duration::days(1))
                .into_iter()
                .chain(days.iter().copied());
            let equity_curve = curve_days
                .zip(analytics::equity_curve(returns.as_slice()))
                .map(|(day, equity)| EquityPoint { day, equity })
                .collect();
            (
                Ok(performance_metrics(&returns, risk_free_rate)),
                equity_curve,
                benchmark_metrics(&returns, closes, benchmark_asset, &days, risk_free_rate),
            )
        }
        (Err(reason), _) | (_, Err(reason)) => (Err(reason.clone()), Vec::new(), Err(reason)),
    };
    HistoricalRisk {
        daily_returns,
        partial_days,
        metrics,
        equity_curve,
        benchmark,
    }
}

fn forward_risk(
    valuation: &crate::Valuation,
    closes: &DailyCloses,
    days: &[NaiveDate],
    benchmark_asset: &str,
    risk_free_rate: f64,
) -> Result<ForwardRisk, Undefined> {
    if valuation.priced_value <= Decimal::ZERO {
        return Err(Undefined::EmptyPortfolio);
    }
    let first_day = *days.first().ok_or(Undefined::NotComputable)?;
    let last_day = *days.last().ok_or(Undefined::NotComputable)?;
    let mut excluded_assets: Vec<ExcludedAsset> = valuation
        .unpriced_assets
        .iter()
        .map(|asset| ExcludedAsset {
            asset: asset.clone(),
            reason: ExclusionReason::Unpriced,
        })
        .collect();
    let mut weighted = vec![(
        USD_CASH_ASSET.to_string(),
        valuation.cash_weight.unwrap_or(Decimal::ZERO),
        vec![Decimal::ZERO; days.len()],
    )];
    for holding in &valuation.holdings {
        if holding.value.is_none() {
            continue;
        }
        let weight = holding.weight.ok_or(Undefined::NotComputable)?;
        if holding.asset == USD_CASH_ASSET {
            weighted[0].1 += weight;
            continue;
        }
        let history = closes.get(&holding.asset).map_or(0, |daily| {
            daily
                .range(first_day - Duration::days(1)..=last_day)
                .count()
        });
        if history <= days.len() {
            excluded_assets.push(ExcludedAsset {
                asset: holding.asset.clone(),
                reason: ExclusionReason::ShortHistory { days: history },
            });
            continue;
        }
        weighted.push((
            holding.asset.clone(),
            weight,
            asset_daily_returns(closes, &holding.asset, days)?,
        ));
    }
    let kept_weight: Decimal = weighted.iter().map(|(_, weight, _)| *weight).sum();
    if kept_weight <= Decimal::ZERO {
        return Err(Undefined::EmptyPortfolio);
    }
    if excluded_assets
        .iter()
        .any(|excluded| excluded.reason != ExclusionReason::Unpriced)
    {
        for (_, weight, _) in &mut weighted {
            *weight = weight
                .checked_div(kept_weight)
                .ok_or(Undefined::ArithmeticOverflow)?;
        }
    }
    let asset_returns = weighted
        .iter()
        .map(|(_, _, returns)| AnalyticsReturns::from_decimal_returns(returns).map(|r| r.0))
        .collect::<Result<Vec<_>, _>>()?;
    let weights = weighted
        .iter()
        .map(|(_, weight, _)| weight.to_f64().ok_or(Undefined::NotComputable))
        .collect::<Result<Vec<_>, _>>()?;
    let portfolio = AnalyticsReturns(
        analytics::portfolio_returns(&asset_returns, &weights).ok_or(Undefined::NotComputable)?,
    );
    let contributions = analytics::risk_contributions(&asset_returns, &weights);
    Ok(ForwardRisk {
        first_day,
        excluded_assets,
        assets: weighted
            .iter()
            .enumerate()
            .map(|(index, (asset, weight, _))| WeightedAsset {
                asset: asset.clone(),
                weight: *weight,
                risk_contribution: contributions
                    .as_ref()
                    .and_then(|contributions| contributions.get(index).copied()),
            })
            .collect(),
        metrics: performance_metrics(&portfolio, risk_free_rate),
        benchmark: benchmark_metrics(&portfolio, closes, benchmark_asset, days, risk_free_rate),
        diversification_ratio: analytics::diversification_ratio(&asset_returns, &weights),
        herfindahl_index: analytics::herfindahl_index(&weights),
        effective_position_count: analytics::effective_position_count(&weights),
        largest_weight: analytics::largest_weight(&weights),
    })
}

pub async fn risk_report(
    ledger: &impl LedgerStore,
    prices: &impl PriceStore,
    settings_store: &impl SettingsStore,
    clock: &impl Clock,
    window: RiskWindow,
) -> Result<RiskReport, AppError> {
    let settings = settings_store.load_settings().await?;
    let through_day = clock.now().date_naive() - Duration::days(1);
    let stored_events = ledger.load_all().await?;
    let events: Vec<Event> = stored_events
        .iter()
        .map(|stored_event| stored_event.event.clone())
        .collect();
    let state = ledger_state(&stored_events)?;
    let valuation = value_state(&state, &latest_closes(prices, &state).await?, clock.now())?;
    let forward_days = window_days(
        through_day,
        window.days().unwrap_or(RiskWindow::FORWARD_FALLBACK_DAYS),
    );
    let first_day = first_event_day(&events)?
        .map(first_needed_day)
        .into_iter()
        .chain(forward_days.first().map(|day| *day - Duration::days(1)))
        .min()
        .unwrap_or(through_day);
    let assets: BTreeSet<String> = events
        .iter()
        .filter_map(|event| event.asset.clone())
        .chain([settings.benchmark_asset.clone()])
        .collect();
    let closes = load_daily_closes(prices, assets, first_day, through_day).await?;
    let risk_free_rate = settings
        .risk_free_rate
        .to_f64()
        .ok_or(Undefined::NotComputable);
    let daily_returns = covered_daily_returns(&events, &closes, through_day)?;
    let forward = risk_free_rate.clone().and_then(|risk_free_rate| {
        forward_risk(
            &valuation,
            &closes,
            &forward_days,
            &settings.benchmark_asset,
            risk_free_rate,
        )
    });
    let historical = historical_risk(
        daily_returns,
        window,
        &closes,
        &settings.benchmark_asset,
        risk_free_rate,
    );
    Ok(RiskReport {
        window,
        through_day,
        risk_free_rate: settings.risk_free_rate,
        benchmark_asset: settings.benchmark_asset,
        forward,
        historical,
    })
}
