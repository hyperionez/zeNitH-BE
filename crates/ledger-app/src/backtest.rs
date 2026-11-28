use std::collections::{BTreeMap, BTreeSet};

use chrono::{Duration, NaiveDate};
use ledger_core::Event;
use rust_decimal::{Decimal, RoundingStrategy};

use crate::market::{validate_target_allocation, PriceStore, USD_CASH_ASSET};
use crate::performance::{
    close_as_of, covered_steps, first_needed_day, load_daily_closes, CoveredStep,
};
use crate::risk::{first_event_day, window_days, DailyCloses};
use crate::{AppError, Clock, LedgerStore};

pub const BACKTEST_INDEX_DECIMAL_PLACES: u32 = 8;
pub const BACKTEST_BASE_INDEX: Decimal = Decimal::ONE_HUNDRED;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BacktestWindow {
    Days90,
    Days365,
}

impl BacktestWindow {
    pub fn days(self) -> i64 {
        match self {
            Self::Days90 => 90,
            Self::Days365 => 365,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BacktestPoint {
    pub day: NaiveDate,
    pub actual_index: Option<Decimal>,
    pub target_index: Option<Decimal>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AllocationBacktest {
    pub points: Vec<BacktestPoint>,
    pub partial_days: u32,
    pub held_at_cost: Vec<String>,
    pub unpriced_targets: Vec<String>,
}

fn round_index(index: Decimal) -> Decimal {
    index.round_dp_with_strategy(
        BACKTEST_INDEX_DECIMAL_PLACES,
        RoundingStrategy::MidpointNearestEven,
    )
}

fn index_overflow() -> AppError {
    AppError::InvalidQuery("indeks backtest melampaui batas desimal".to_string())
}

pub async fn allocation_backtest(
    ledger: &impl LedgerStore,
    prices: &impl PriceStore,
    target: &BTreeMap<String, Decimal>,
    window: BacktestWindow,
    clock: &impl Clock,
) -> Result<AllocationBacktest, AppError> {
    validate_target_allocation(target)?;
    let through_day = clock.now().date_naive() - Duration::days(1);
    let days = window_days(through_day, window.days());
    let first_day = days.first().copied().unwrap_or(through_day);
    let events: Vec<Event> = ledger
        .load_all()
        .await?
        .into_iter()
        .map(|stored_event| stored_event.event)
        .collect();
    let weighted: BTreeMap<&str, Decimal> = target
        .iter()
        .filter(|(asset, weight)| **weight > Decimal::ZERO && *asset != USD_CASH_ASSET)
        .map(|(asset, weight)| (asset.as_str(), *weight))
        .collect();
    let assets: BTreeSet<String> = events
        .iter()
        .filter_map(|event| event.asset.clone())
        .chain(weighted.keys().map(|asset| (*asset).to_string()))
        .collect();
    let earliest_day = first_event_day(&events)?.map_or(first_day, |day| day.min(first_day));
    let closes =
        load_daily_closes(prices, assets, first_needed_day(earliest_day), through_day).await?;
    let steps = covered_steps(&events, &closes, through_day)?;
    let by_day: BTreeMap<NaiveDate, &CoveredStep> =
        steps.iter().map(|step| (step.daily.day, step)).collect();
    let (listed, unpriced): (Vec<&str>, Vec<&str>) = weighted
        .keys()
        .partition(|asset| closes.get(**asset).is_some_and(|daily| !daily.is_empty()));
    let target_ready = |day: &NaiveDate| {
        (weighted.is_empty() || !listed.is_empty())
            && listed
                .iter()
                .all(|asset| close_as_of(&closes, asset, *day).is_some())
    };
    let base = days.iter().position(|day| {
        by_day.get(day).is_some_and(|step| {
            step.daily
                .value
                .as_ref()
                .is_ok_and(|value| *value > Decimal::ZERO)
        }) && target_ready(day)
    });
    let mut points: Vec<BacktestPoint> = days
        .iter()
        .map(|day| BacktestPoint {
            day: *day,
            actual_index: None,
            target_index: None,
        })
        .collect();
    let held_at_cost: BTreeSet<String> = days
        .iter()
        .filter_map(|day| by_day.get(day))
        .flat_map(|step| step.daily.held_at_cost.iter().cloned())
        .collect();
    let mut backtest = AllocationBacktest {
        points: Vec::new(),
        partial_days: 0,
        held_at_cost: held_at_cost.into_iter().collect(),
        unpriced_targets: unpriced.iter().map(|asset| (*asset).to_string()).collect(),
    };
    let Some(base) = base else {
        backtest.points = points;
        return Ok(backtest);
    };
    let actual = actual_indexes(&by_day, &days[base..])?;
    let targeted = target_indexes(&weighted, &listed, &closes, &days[base..])?;
    for (((point, actual_index), target_index), day) in points[base..]
        .iter_mut()
        .zip(actual)
        .zip(targeted)
        .zip(&days[base..])
    {
        let holdings_partial = by_day.get(day).is_some_and(|step| {
            !step.daily.held_at_cost.is_empty() || !step.daily.carried_prices.is_empty()
        });
        let target_partial = !unpriced.is_empty()
            || listed.iter().any(|asset| {
                close_as_of(&closes, asset, *day).is_some_and(|(close_day, _)| close_day < *day)
            });
        if actual_index.is_none() || target_index.is_none() || holdings_partial || target_partial {
            backtest.partial_days += 1;
        }
        point.actual_index = actual_index;
        point.target_index = target_index;
    }
    backtest.points = points;
    Ok(backtest)
}

fn actual_indexes(
    by_day: &BTreeMap<NaiveDate, &CoveredStep>,
    days_from_base: &[NaiveDate],
) -> Result<Vec<Option<Decimal>>, AppError> {
    let mut index = BACKTEST_BASE_INDEX;
    let mut indexes = Vec::with_capacity(days_from_base.len());
    for (offset, day) in days_from_base.iter().enumerate() {
        if offset == 0 {
            indexes.push(Some(index));
            continue;
        }
        let next = match by_day.get(day).map(|step| (&step.pair, &step.daily.flow)) {
            Some((Ok(pair), Ok(_))) if pair.before.is_zero() => Some(index),
            Some((Ok(pair), Ok(flow))) => Some(
                pair.after
                    .checked_sub(*flow)
                    .and_then(|grown| index.checked_mul(grown))
                    .and_then(|scaled| scaled.checked_div(pair.before))
                    .map(round_index)
                    .ok_or_else(index_overflow)?,
            ),
            _ => None,
        };
        if let Some(next) = next {
            index = next;
        }
        indexes.push(next);
    }
    Ok(indexes)
}

fn target_indexes(
    weighted: &BTreeMap<&str, Decimal>,
    listed: &[&str],
    closes: &DailyCloses,
    days_from_base: &[NaiveDate],
) -> Result<Vec<Option<Decimal>>, AppError> {
    let mut index = BACKTEST_BASE_INDEX;
    let mut indexes = Vec::with_capacity(days_from_base.len());
    for (offset, day) in days_from_base.iter().enumerate() {
        if offset > 0 {
            let mut growth = Decimal::ONE;
            for asset in listed {
                let (Some((_, previous)), Some((_, current))) = (
                    close_as_of(closes, asset, *day - Duration::days(1)),
                    close_as_of(closes, asset, *day),
                ) else {
                    continue;
                };
                let asset_return = current
                    .checked_div(previous)
                    .and_then(|ratio| ratio.checked_sub(Decimal::ONE))
                    .and_then(|change| change.checked_mul(weighted[asset]))
                    .ok_or_else(index_overflow)?;
                growth = growth
                    .checked_add(asset_return)
                    .ok_or_else(index_overflow)?;
            }
            index = index
                .checked_mul(growth)
                .map(round_index)
                .ok_or_else(index_overflow)?;
        }
        indexes.push(Some(index));
    }
    Ok(indexes)
}
