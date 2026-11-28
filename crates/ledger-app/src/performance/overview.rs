use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Datelike, Duration, NaiveDate, Utc};
use ledger_core::{Event, LedgerState};
use rust_decimal::Decimal;

use super::covered::{
    as_of_price, capital_flow, close_as_of, covered_steps, estimated_value, pair_return,
    pair_values, CarriedPrice, CoveredDailyReturn,
};
use super::prices::{hourly_close_as_of, ledger_history, LedgerHistory};
use super::DAY_REFERENCE_MAX_AGE_HOURS;
use crate::market::{day_start, hour_floor, PriceStore, SettingsStore, USD_CASH_ASSET};
use crate::risk::{replay_through, replay_where, DailyCloses, Undefined};
use crate::valuation::{held_assets, latest_closes, round_usd};
use crate::{AppError, Clock, LedgerStore};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PerformancePeriod {
    Day,
    Week,
    Month,
    Quarter,
    YearToDate,
    Year,
    SinceInception,
}

impl PerformancePeriod {
    pub const ALL: [Self; 7] = [
        Self::Day,
        Self::Week,
        Self::Month,
        Self::Quarter,
        Self::YearToDate,
        Self::Year,
        Self::SinceInception,
    ];

    fn nominal_start_day(self, today: NaiveDate, first_day: Option<NaiveDate>) -> NaiveDate {
        let days_back = |days: i64| today - Duration::days(days + 1);
        match self {
            Self::Day => days_back(1),
            Self::Week => days_back(7),
            Self::Month => days_back(30),
            Self::Quarter => days_back(90),
            Self::Year => days_back(365),
            Self::YearToDate => today.with_ordinal(1).unwrap_or(today) - Duration::days(1),
            Self::SinceInception => first_day.map_or(today, |first| first - Duration::days(1)),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeriodPerformance {
    pub period: PerformancePeriod,
    pub start: DateTime<Utc>,
    pub starts_at_inception: bool,
    pub start_value: Result<Decimal, Undefined>,
    pub change_usd: Result<Decimal, Undefined>,
    pub change_ratio: Result<Decimal, Undefined>,
    pub net_flow_usd: Result<Decimal, Undefined>,
    pub time_weighted_return: Result<Decimal, Undefined>,
    pub benchmark_return: Result<Decimal, Undefined>,
    pub excess_return: Result<Decimal, Undefined>,
    pub held_at_cost: Vec<String>,
    pub carried_prices: Vec<CarriedPrice>,
}

impl PeriodPerformance {
    pub fn is_partial(&self) -> bool {
        (self.start_value.is_ok() || self.benchmark_return.is_ok())
            && (!self.held_at_cost.is_empty() || !self.carried_prices.is_empty())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PerformanceOverview {
    pub as_of: DateTime<Utc>,
    pub benchmark_asset: String,
    pub value_now: Decimal,
    pub held_at_cost: Vec<String>,
    pub periods: Vec<PeriodPerformance>,
    pub daily: Vec<CoveredDailyReturn>,
}

struct PeriodStart {
    start: DateTime<Utc>,
    starts_at_inception: bool,
    state: Result<LedgerState, Undefined>,
    value: Result<Decimal, Undefined>,
    benchmark_price: Option<Decimal>,
    benchmark_day: NaiveDate,
    held_at_cost: Vec<String>,
    carried_prices: Vec<CarriedPrice>,
}

struct PeriodEnd<'inputs> {
    state: &'inputs LedgerState,
    value: Decimal,
    benchmark_price: Option<Decimal>,
    today: NaiveDate,
}

fn growth_return(
    returns: impl IntoIterator<Item = Result<Decimal, Undefined>>,
) -> Result<Decimal, Undefined> {
    let mut growth = Decimal::ONE;
    let mut compounded = false;
    for daily_return in returns {
        match daily_return {
            Ok(daily_return) => {
                growth = Decimal::ONE
                    .checked_add(daily_return)
                    .and_then(|factor| growth.checked_mul(factor))
                    .ok_or(Undefined::ArithmeticOverflow)?;
                compounded = true;
            }
            Err(Undefined::FirstDay | Undefined::ZeroPriorValue) => {}
            Err(reason) => return Err(reason),
        }
    }
    if !compounded {
        return Err(Undefined::NotComputable);
    }
    growth
        .checked_sub(Decimal::ONE)
        .ok_or(Undefined::ArithmeticOverflow)
}

fn ratio_change(end: Decimal, start: Decimal) -> Result<Decimal, Undefined> {
    if start.is_zero() {
        return Err(Undefined::ZeroPriorValue);
    }
    end.checked_div(start)
        .and_then(|ratio| ratio.checked_sub(Decimal::ONE))
        .ok_or(Undefined::ArithmeticOverflow)
}

fn period_performance(
    period: PerformancePeriod,
    start: PeriodStart,
    end: &PeriodEnd,
    benchmark_asset: &str,
    time_weighted_return: Result<Decimal, Undefined>,
) -> PeriodPerformance {
    let change_usd = start.value.clone().and_then(|start_value| {
        end.value
            .checked_sub(start_value)
            .map(round_usd)
            .ok_or(Undefined::ArithmeticOverflow)
    });
    let change_ratio = change_usd.clone().and_then(|change| {
        let start_value = start.value.clone()?;
        if start_value.is_zero() {
            return Err(Undefined::ZeroPriorValue);
        }
        change
            .checked_div(start_value)
            .ok_or(Undefined::ArithmeticOverflow)
    });
    let net_flow_usd = start
        .state
        .as_ref()
        .map_err(Clone::clone)
        .and_then(|state| capital_flow(state, end.state));
    let benchmark_return = match (start.benchmark_price, end.benchmark_price) {
        (Some(first), Some(last)) => ratio_change(last, first),
        (None, _) => Err(Undefined::MissingPrice {
            asset: benchmark_asset.to_string(),
            day: start.benchmark_day,
        }),
        (_, None) => Err(Undefined::MissingPrice {
            asset: benchmark_asset.to_string(),
            day: end.today,
        }),
    };
    let excess_return = time_weighted_return
        .clone()
        .and_then(|portfolio| {
            benchmark_return
                .clone()
                .map(|benchmark| (portfolio, benchmark))
        })
        .and_then(|(portfolio, benchmark)| {
            portfolio
                .checked_sub(benchmark)
                .ok_or(Undefined::ArithmeticOverflow)
        });
    PeriodPerformance {
        period,
        start: start.start,
        starts_at_inception: start.starts_at_inception,
        start_value: start.value,
        change_usd,
        change_ratio,
        net_flow_usd,
        time_weighted_return,
        benchmark_return,
        excess_return,
        held_at_cost: start.held_at_cost,
        carried_prices: start.carried_prices,
    }
}

fn start_held_assets(state: &Result<LedgerState, Undefined>) -> BTreeSet<&str> {
    state
        .iter()
        .flat_map(|state| held_assets(state).map(|(asset, _)| asset.as_str()))
        .filter(|asset| *asset != USD_CASH_ASSET)
        .collect()
}

fn start_coverage(
    state: &Result<LedgerState, Undefined>,
    closes: &DailyCloses,
    benchmark_asset: &str,
    day: NaiveDate,
) -> (Vec<String>, Vec<CarriedPrice>) {
    let held = start_held_assets(state);
    let mut held_at_cost = Vec::new();
    let mut carried_prices = Vec::new();
    for asset in held
        .iter()
        .copied()
        .chain([benchmark_asset])
        .collect::<BTreeSet<_>>()
    {
        match close_as_of(closes, asset, day) {
            Some((close_day, _)) if close_day < day => carried_prices.push(CarriedPrice {
                asset: asset.to_string(),
                close_day,
                age_days: (day - close_day).num_days(),
            }),
            Some(_) => {}
            None if held.contains(asset) => held_at_cost.push(asset.to_string()),
            None => {}
        }
    }
    (held_at_cost, carried_prices)
}

fn no_history(period: PerformancePeriod, today: NaiveDate) -> PeriodPerformance {
    let undefined = || Err(Undefined::NoHistory);
    PeriodPerformance {
        period,
        start: day_start(period.nominal_start_day(today, None) + Duration::days(1)),
        starts_at_inception: false,
        start_value: undefined(),
        change_usd: undefined(),
        change_ratio: undefined(),
        net_flow_usd: undefined(),
        time_weighted_return: undefined(),
        benchmark_return: undefined(),
        excess_return: undefined(),
        held_at_cost: Vec::new(),
        carried_prices: Vec::new(),
    }
}

pub async fn performance_overview(
    ledger: &impl LedgerStore,
    prices: &impl PriceStore,
    settings_store: &impl SettingsStore,
    clock: &impl Clock,
) -> Result<PerformanceOverview, AppError> {
    let settings = settings_store.load_settings().await?;
    let benchmark_asset = settings.benchmark_asset;
    let now = clock.now();
    let today = now.date_naive();
    let yesterday = today - Duration::days(1);
    let history = ledger_history(
        ledger,
        prices,
        std::slice::from_ref(&benchmark_asset),
        yesterday,
    )
    .await?;
    let now_state = ledger_core::replay(&history.events)?;
    let latest = latest_closes(prices, &now_state).await?;
    let latest_price = |asset: &str| latest.get(asset).map(|close| close.close);
    let value_now = estimated_value(&now_state, latest_price)
        .map_err(|reason| AppError::InvalidQuery(format!("nilai portofolio: {reason:?}")))?;
    let held_at_cost: Vec<String> = held_assets(&now_state)
        .map(|(asset, _)| asset)
        .filter(|asset| *asset != USD_CASH_ASSET && !latest.contains_key(*asset))
        .cloned()
        .collect();
    let Some(first_day) = history.first_day else {
        return Ok(PerformanceOverview {
            as_of: now,
            benchmark_asset,
            value_now,
            held_at_cost,
            periods: PerformancePeriod::ALL
                .into_iter()
                .map(|period| no_history(period, today))
                .collect(),
            daily: Vec::new(),
        });
    };
    let benchmark_now = prices
        .latest_close(&benchmark_asset)
        .await?
        .map(|close| close.close);
    let end = PeriodEnd {
        state: &now_state,
        value: value_now,
        benchmark_price: benchmark_now,
        today,
    };
    let steps = covered_steps(&history.events, &history.closes, yesterday)?;
    let closes = &history.closes;
    let yesterday_state = replay_through(&history.dated_events, yesterday);
    let final_return = yesterday_state.clone().and_then(|before| {
        let pair = pair_values(
            &before,
            &now_state,
            as_of_price(closes, yesterday),
            latest_price,
        )?;
        pair_return(&pair, capital_flow(&before, &now_state)?)
    });
    let mut periods = vec![day_performance(prices, &history, &end, &benchmark_asset, now).await?];
    let inception_start = first_day - Duration::days(1);
    for period in &PerformancePeriod::ALL[1..] {
        let nominal = period.nominal_start_day(today, Some(first_day));
        let start_day = nominal.max(inception_start);
        let state = replay_through(&history.dated_events, start_day);
        let value = state
            .as_ref()
            .map_err(Clone::clone)
            .and_then(|state| estimated_value(state, as_of_price(closes, start_day)));
        let (held_at_cost, carried_prices) =
            start_coverage(&state, closes, &benchmark_asset, start_day);
        let start = PeriodStart {
            start: day_start(start_day + Duration::days(1)),
            starts_at_inception: nominal <= inception_start,
            state,
            value,
            benchmark_price: close_as_of(closes, &benchmark_asset, start_day)
                .map(|(_, close)| close),
            benchmark_day: start_day,
            held_at_cost,
            carried_prices,
        };
        let time_weighted_return = growth_return(
            steps
                .iter()
                .filter(|step| step.daily.day > start_day)
                .map(|step| step.daily.daily_return.clone())
                .chain([final_return.clone()]),
        );
        periods.push(period_performance(
            *period,
            start,
            &end,
            &benchmark_asset,
            time_weighted_return,
        ));
    }
    Ok(PerformanceOverview {
        as_of: now,
        benchmark_asset,
        value_now,
        held_at_cost,
        periods,
        daily: steps.into_iter().map(|step| step.daily).collect(),
    })
}

pub(crate) struct DayStart {
    pub(crate) start: DateTime<Utc>,
    pub(crate) price_hour: DateTime<Utc>,
    pub(crate) state: Result<LedgerState, Undefined>,
    pub(crate) prices: BTreeMap<String, Decimal>,
    pub(crate) value: Result<Decimal, Undefined>,
}

impl DayStart {
    pub(crate) fn price(&self, asset: &str) -> Option<Decimal> {
        self.prices.get(asset).copied()
    }
}

pub(crate) fn occurred_before(event: &Event, moment: DateTime<Utc>) -> bool {
    event
        .occurred_at
        .is_some_and(|occurred_at| occurred_at < moment)
}

pub(crate) async fn day_start_snapshot(
    prices: &impl PriceStore,
    dated_events: &[(NaiveDate, Event)],
    end_state: &LedgerState,
    extra_assets: &[String],
    now: DateTime<Utc>,
) -> Result<DayStart, AppError> {
    let start = hour_floor(now) - Duration::hours(24);
    let price_hour = start - Duration::hours(1);
    let state = replay_where(dated_events, |(_, event)| occurred_before(event, start));
    let assets: BTreeSet<String> = state
        .iter()
        .flat_map(|state| held_assets(state).map(|(asset, _)| asset.clone()))
        .chain(held_assets(end_state).map(|(asset, _)| asset.clone()))
        .chain(extra_assets.iter().cloned())
        .collect();
    let mut start_prices = BTreeMap::new();
    for asset in assets {
        if let Some(close) =
            hourly_close_as_of(prices, &asset, price_hour, DAY_REFERENCE_MAX_AGE_HOURS).await?
        {
            start_prices.insert(asset, close);
        }
    }
    let value = state
        .as_ref()
        .map_err(Clone::clone)
        .and_then(|state| estimated_value(state, |asset| start_prices.get(asset).copied()));
    Ok(DayStart {
        start,
        price_hour,
        state,
        prices: start_prices,
        value,
    })
}

async fn day_performance(
    prices: &impl PriceStore,
    history: &LedgerHistory,
    end: &PeriodEnd<'_>,
    benchmark_asset: &str,
    now: DateTime<Utc>,
) -> Result<PeriodPerformance, AppError> {
    let day = day_start_snapshot(
        prices,
        &history.dated_events,
        end.state,
        &[benchmark_asset.to_string()],
        now,
    )
    .await?;
    let latest = latest_closes(prices, end.state).await?;
    let latest_price = |asset: &str| latest.get(asset).map(|close| close.close);
    let time_weighted_return = day.state.as_ref().map_err(Clone::clone).and_then(|before| {
        let pair = pair_values(before, end.state, |asset| day.price(asset), latest_price)?;
        pair_return(&pair, capital_flow(before, end.state)?)
    });
    let starts_at_inception = history
        .dated_events
        .iter()
        .all(|(_, event)| !occurred_before(event, day.start));
    let held_at_cost = start_held_assets(&day.state)
        .into_iter()
        .filter(|asset| day.price(asset).is_none())
        .map(str::to_string)
        .collect();
    Ok(period_performance(
        PerformancePeriod::Day,
        PeriodStart {
            start: day.start,
            starts_at_inception,
            benchmark_price: day.price(benchmark_asset),
            benchmark_day: day.price_hour.date_naive(),
            held_at_cost,
            carried_prices: Vec::new(),
            state: day.state,
            value: day.value,
        },
        end,
        benchmark_asset,
        time_weighted_return,
    ))
}
