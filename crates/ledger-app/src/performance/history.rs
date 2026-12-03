use std::collections::{BTreeMap, BTreeSet};

use analytics::HistogramBin;
use chrono::{Datelike, Duration, NaiveDate};
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;

use super::covered::{covered_steps, CoveredStep};
use super::prices::ledger_history;
use super::{RETURN_HISTOGRAM_BINS, ROLLING_WINDOW_DAYS};
use crate::market::{PriceStore, SettingsStore};
use crate::risk::{DailyCloses, RiskWindow};
use crate::{AppError, Clock, LedgerStore};

#[derive(Debug, Clone, PartialEq)]
pub struct RollingPoint {
    pub day: NaiveDate,
    pub annualized_volatility: Option<f64>,
    pub sharpe_ratio: Option<f64>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DrawdownPoint {
    pub day: NaiveDate,
    pub drawdown: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct MonthlyReturn {
    pub year: i32,
    pub month: u32,
    pub days: usize,
    pub portfolio: f64,
    pub benchmark: Option<f64>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ReturnDistribution {
    pub bins: Vec<HistogramBin>,
    pub value_at_risk: Option<f64>,
    pub value_at_risk_bin: Option<usize>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PerformanceHistory {
    pub window: RiskWindow,
    pub through_day: NaiveDate,
    pub benchmark_asset: String,
    pub risk_free_rate: Decimal,
    pub defined_days: usize,
    pub partial_days: usize,
    pub rolling: Vec<RollingPoint>,
    pub drawdown: Vec<DrawdownPoint>,
    pub monthly: Vec<MonthlyReturn>,
    pub distribution: ReturnDistribution,
}

pub(super) fn in_window(step: &CoveredStep, window: RiskWindow, through_day: NaiveDate) -> bool {
    window
        .days()
        .is_none_or(|days| step.daily.day > through_day - Duration::days(days))
}

fn defined_returns<'steps>(
    steps: impl Iterator<Item = &'steps CoveredStep>,
) -> Vec<(NaiveDate, f64)> {
    steps
        .filter_map(|step| {
            let daily_return = step.daily.daily_return.as_ref().ok()?.to_f64()?;
            Some((step.daily.day, daily_return))
        })
        .collect()
}

pub(crate) fn daily_return_on(closes: &DailyCloses, asset: &str, day: NaiveDate) -> Option<f64> {
    let daily = closes.get(asset)?;
    let previous = daily.get(&(day - Duration::days(1)))?;
    let current = daily.get(&day)?;
    current
        .checked_div(*previous)
        .and_then(|ratio| ratio.checked_sub(Decimal::ONE))?
        .to_f64()
}

fn monthly_returns(
    returns: &[(NaiveDate, f64)],
    closes: &DailyCloses,
    benchmark_asset: &str,
) -> Vec<MonthlyReturn> {
    let mut months: BTreeMap<(i32, u32), Vec<NaiveDate>> = BTreeMap::new();
    for (day, _) in returns {
        months
            .entry((day.year(), day.month()))
            .or_default()
            .push(*day);
    }
    months
        .into_iter()
        .map(|((year, month), days)| {
            let portfolio: Vec<f64> = returns
                .iter()
                .filter(|(day, _)| days.contains(day))
                .map(|(_, daily_return)| *daily_return)
                .collect();
            let benchmark: Vec<f64> = days
                .iter()
                .filter_map(|day| daily_return_on(closes, benchmark_asset, *day))
                .collect();
            MonthlyReturn {
                year,
                month,
                days: days.len(),
                portfolio: analytics::total_return(&portfolio),
                benchmark: (!benchmark.is_empty()).then(|| analytics::total_return(&benchmark)),
            }
        })
        .collect()
}

pub async fn performance_history(
    ledger: &impl LedgerStore,
    prices: &impl PriceStore,
    settings_store: &impl SettingsStore,
    clock: &impl Clock,
    window: RiskWindow,
) -> Result<PerformanceHistory, AppError> {
    let settings = settings_store.load_settings().await?;
    let risk_free_rate = settings
        .risk_free_rate
        .to_f64()
        .ok_or_else(|| AppError::InvalidSettings("risk-free rate".to_string()))?;
    let through_day = clock.now().date_naive() - Duration::days(1);
    let history = ledger_history(
        ledger,
        prices,
        std::slice::from_ref(&settings.benchmark_asset),
        through_day,
    )
    .await?;
    let steps = covered_steps(&history.projection.events, &history.closes, through_day)?;
    let all_returns = defined_returns(steps.iter());
    let window_returns = defined_returns(
        steps
            .iter()
            .filter(|step| in_window(step, window, through_day)),
    );
    let partial_days = steps
        .iter()
        .filter(|step| in_window(step, window, through_day))
        .filter(|step| step.daily.is_partial())
        .count();
    let all_values: Vec<f64> = all_returns.iter().map(|(_, value)| *value).collect();
    let volatility = analytics::rolling_annualized_volatility(&all_values, ROLLING_WINDOW_DAYS);
    let sharpe = analytics::rolling_sharpe_ratio(&all_values, ROLLING_WINDOW_DAYS, risk_free_rate);
    let window_days: BTreeSet<NaiveDate> = window_returns.iter().map(|(day, _)| *day).collect();
    let rolling = all_returns
        .iter()
        .zip(volatility.into_iter().zip(sharpe))
        .filter(|((day, _), _)| window_days.contains(day))
        .map(
            |((day, _), (annualized_volatility, sharpe_ratio))| RollingPoint {
                day: *day,
                annualized_volatility,
                sharpe_ratio,
            },
        )
        .collect();
    let values: Vec<f64> = window_returns.iter().map(|(_, value)| *value).collect();
    let drawdown = window_returns
        .first()
        .map(|(first, _)| *first - Duration::days(1))
        .into_iter()
        .chain(window_returns.iter().map(|(day, _)| *day))
        .zip(analytics::drawdown_series(&values))
        .map(|(day, drawdown)| DrawdownPoint { day, drawdown })
        .collect();
    let bins = analytics::histogram(&values, RETURN_HISTOGRAM_BINS);
    let value_at_risk = analytics::value_at_risk(&values);
    let value_at_risk_bin = value_at_risk.and_then(|loss| analytics::bin_index(&bins, -loss));
    Ok(PerformanceHistory {
        window,
        through_day,
        risk_free_rate: settings.risk_free_rate,
        defined_days: values.len(),
        partial_days,
        rolling,
        drawdown,
        monthly: monthly_returns(&window_returns, &history.closes, &settings.benchmark_asset),
        distribution: ReturnDistribution {
            bins,
            value_at_risk,
            value_at_risk_bin,
        },
        benchmark_asset: settings.benchmark_asset,
    })
}
