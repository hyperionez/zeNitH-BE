use std::collections::{BTreeMap, BTreeSet};

use chrono::{Duration, NaiveDate};
use ledger_core::Event;
use rust_decimal::{Decimal, RoundingStrategy};

use crate::market::{validate_target_allocation, PriceStore, USD_CASH_ASSET};
use crate::risk::{daily_time_weighted_returns, window_days, DailyCloses, DailyReturn};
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
}

type ValuesByDay<'series> = BTreeMap<NaiveDate, &'series DailyReturn>;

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
        .filter(|asset| asset != USD_CASH_ASSET)
        .collect();
    let mut closes = DailyCloses::new();
    for asset in assets {
        let positive = prices
            .daily_closes(&asset, first_day, through_day)
            .await?
            .into_iter()
            .filter(|(_, close)| *close > Decimal::ZERO)
            .collect();
        closes.insert(asset, positive);
    }
    let series = daily_time_weighted_returns(&events, &closes, through_day)?;
    let values: ValuesByDay = series.iter().map(|daily| (daily.day, daily)).collect();
    let base = days.iter().position(|day| {
        values.get(day).is_some_and(|daily| {
            daily
                .value
                .as_ref()
                .is_ok_and(|value| *value > Decimal::ZERO)
        }) && closes_on(&weighted, &closes, day).is_some()
    });
    let mut points: Vec<BacktestPoint> = days
        .iter()
        .map(|day| BacktestPoint {
            day: *day,
            actual_index: None,
            target_index: None,
        })
        .collect();
    let Some(base) = base else {
        return Ok(AllocationBacktest {
            points,
            partial_days: 0,
        });
    };
    let actual = actual_indexes(&values, &days[base..])?;
    let targeted = target_indexes(&weighted, &closes, &days[base..])?;
    let mut partial_days = 0;
    for ((point, actual_index), target_index) in points[base..].iter_mut().zip(actual).zip(targeted)
    {
        if actual_index.is_none() || target_index.is_none() {
            partial_days += 1;
        }
        point.actual_index = actual_index;
        point.target_index = target_index;
    }
    Ok(AllocationBacktest {
        points,
        partial_days,
    })
}

fn closes_on<'asset>(
    weighted: &BTreeMap<&'asset str, Decimal>,
    closes: &DailyCloses,
    day: &NaiveDate,
) -> Option<BTreeMap<&'asset str, Decimal>> {
    weighted
        .keys()
        .map(|asset| {
            closes
                .get(*asset)
                .and_then(|daily| daily.get(day))
                .map(|close| (*asset, *close))
        })
        .collect()
}

fn actual_indexes(
    values: &ValuesByDay,
    days_from_base: &[NaiveDate],
) -> Result<Vec<Option<Decimal>>, AppError> {
    let mut anchor: Option<(Decimal, Decimal)> = None;
    let mut flow_since_anchor = Some(Decimal::ZERO);
    let mut indexes = Vec::with_capacity(days_from_base.len());
    for day in days_from_base {
        let Some(daily) = values.get(day) else {
            indexes.push(None);
            continue;
        };
        flow_since_anchor = flow_since_anchor
            .zip(daily.flow.as_ref().ok())
            .and_then(|(pending, flow)| pending.checked_add(*flow));
        let index = match (anchor, &daily.value, flow_since_anchor) {
            (None, Ok(_), _) => Some(BACKTEST_BASE_INDEX),
            (Some((index, previous_value)), Ok(_), Some(_)) if previous_value.is_zero() => {
                Some(index)
            }
            (Some((index, previous_value)), Ok(value), Some(flow)) => Some(
                value
                    .checked_sub(flow)
                    .and_then(|grown| index.checked_mul(grown))
                    .and_then(|scaled| scaled.checked_div(previous_value))
                    .map(round_index)
                    .ok_or_else(index_overflow)?,
            ),
            _ => None,
        };
        if let (Some(index), Ok(value)) = (index, &daily.value) {
            anchor = Some((index, *value));
            flow_since_anchor = Some(Decimal::ZERO);
        }
        indexes.push(index);
    }
    Ok(indexes)
}

fn target_indexes(
    weighted: &BTreeMap<&str, Decimal>,
    closes: &DailyCloses,
    days_from_base: &[NaiveDate],
) -> Result<Vec<Option<Decimal>>, AppError> {
    let mut previous: Option<(Decimal, BTreeMap<&str, Decimal>)> = None;
    let mut indexes = Vec::with_capacity(days_from_base.len());
    for day in days_from_base {
        let Some(today) = closes_on(weighted, closes, day) else {
            indexes.push(None);
            continue;
        };
        let index = match &previous {
            None => BACKTEST_BASE_INDEX,
            Some((index, anchor_closes)) => {
                let mut growth = Decimal::ONE;
                for (asset, weight) in weighted {
                    let asset_return = today[asset]
                        .checked_div(anchor_closes[asset])
                        .and_then(|ratio| ratio.checked_sub(Decimal::ONE))
                        .and_then(|change| change.checked_mul(*weight))
                        .ok_or_else(index_overflow)?;
                    growth = growth
                        .checked_add(asset_return)
                        .ok_or_else(index_overflow)?;
                }
                index
                    .checked_mul(growth)
                    .map(round_index)
                    .ok_or_else(index_overflow)?
            }
        };
        previous = Some((index, today));
        indexes.push(Some(index));
    }
    Ok(indexes)
}
