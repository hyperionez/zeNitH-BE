use std::collections::BTreeSet;

use chrono::{Duration, NaiveDate};
use ledger_core::{Event, LedgerState};
use rust_decimal::Decimal;

use crate::market::USD_CASH_ASSET;
use crate::risk::{effective_events, replay_through, DailyCloses, Undefined};
use crate::valuation::{held_assets, holding_value};
use crate::AppError;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CarriedPrice {
    pub asset: String,
    pub close_day: NaiveDate,
    pub age_days: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoveredDailyReturn {
    pub day: NaiveDate,
    pub value: Result<Decimal, Undefined>,
    pub flow: Result<Decimal, Undefined>,
    pub daily_return: Result<Decimal, Undefined>,
    pub held_at_cost: Vec<String>,
    pub carried_prices: Vec<CarriedPrice>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AssetMove {
    pub(crate) asset: String,
    pub(crate) prior_value: Decimal,
    pub(crate) price_return: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PairValues {
    pub(crate) before: Decimal,
    pub(crate) after: Decimal,
    pub(crate) held_at_cost: Vec<String>,
    pub(crate) moves: Vec<AssetMove>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CoveredStep {
    pub(crate) daily: CoveredDailyReturn,
    pub(crate) pair: Result<PairValues, Undefined>,
}

pub(crate) fn close_as_of(
    closes: &DailyCloses,
    asset: &str,
    day: NaiveDate,
) -> Option<(NaiveDate, Decimal)> {
    closes
        .get(asset)?
        .range(..=day)
        .next_back()
        .map(|(close_day, close)| (*close_day, *close))
}

pub(crate) fn as_of_price(
    closes: &DailyCloses,
    day: NaiveDate,
) -> impl Fn(&str) -> Option<Decimal> + '_ {
    move |asset| close_as_of(closes, asset, day).map(|(_, close)| close)
}

fn position_of(state: &LedgerState, asset: &str) -> (Decimal, Decimal) {
    state
        .positions
        .get(asset)
        .filter(|position| position.quantity > Decimal::ZERO)
        .map_or((Decimal::ZERO, Decimal::ZERO), |position| {
            (position.quantity, position.cost)
        })
}

fn add_value(left: Decimal, right: Decimal) -> Result<Decimal, Undefined> {
    left.checked_add(right).ok_or(Undefined::ArithmeticOverflow)
}

fn market_value(quantity: Decimal, price: Decimal) -> Result<Decimal, Undefined> {
    holding_value(quantity, price).map_err(|_| Undefined::ArithmeticOverflow)
}

pub(crate) fn pair_values(
    before: &LedgerState,
    after: &LedgerState,
    price_before: impl Fn(&str) -> Option<Decimal>,
    price_after: impl Fn(&str) -> Option<Decimal>,
) -> Result<PairValues, Undefined> {
    let assets: BTreeSet<&String> = held_assets(before)
        .chain(held_assets(after))
        .map(|(asset, _)| asset)
        .collect();
    let mut values = PairValues {
        before: before.cash,
        after: after.cash,
        held_at_cost: Vec::new(),
        moves: Vec::new(),
    };
    for asset in assets {
        let (quantity_before, cost_before) = position_of(before, asset);
        let (quantity_after, cost_after) = position_of(after, asset);
        let prices = if asset == USD_CASH_ASSET {
            Some((Decimal::ONE, Decimal::ONE))
        } else {
            price_before(asset).zip(price_after(asset))
        };
        let (value_before, value_after) = match prices {
            Some((start_price, end_price)) => {
                let value_before = market_value(quantity_before, start_price)?;
                let value_after = market_value(quantity_after, end_price)?;
                if value_before > Decimal::ZERO && asset != USD_CASH_ASSET {
                    values.moves.push(AssetMove {
                        asset: asset.clone(),
                        prior_value: value_before,
                        price_return: end_price
                            .checked_div(start_price)
                            .and_then(|ratio| ratio.checked_sub(Decimal::ONE))
                            .ok_or(Undefined::ArithmeticOverflow)?,
                    });
                }
                (value_before, value_after)
            }
            None => {
                values.held_at_cost.push(asset.clone());
                (cost_before, cost_after)
            }
        };
        values.before = add_value(values.before, value_before)?;
        values.after = add_value(values.after, value_after)?;
    }
    Ok(values)
}

pub(crate) fn pair_return(pair: &PairValues, flow: Decimal) -> Result<Decimal, Undefined> {
    if pair.before.is_zero() {
        return Err(Undefined::ZeroPriorValue);
    }
    pair.after
        .checked_sub(flow)
        .and_then(|grown| grown.checked_div(pair.before))
        .and_then(|ratio| ratio.checked_sub(Decimal::ONE))
        .ok_or(Undefined::ArithmeticOverflow)
}

pub(crate) fn estimated_value(
    state: &LedgerState,
    price_of: impl Fn(&str) -> Option<Decimal>,
) -> Result<Decimal, Undefined> {
    let mut value = state.cash;
    for (asset, position) in held_assets(state) {
        let price = if asset == USD_CASH_ASSET {
            Some(Decimal::ONE)
        } else {
            price_of(asset)
        };
        let holding = match price {
            Some(price) => market_value(position.quantity, price)?,
            None => position.cost,
        };
        value = add_value(value, holding)?;
    }
    Ok(value)
}

pub(super) fn capital_flow(
    before: &LedgerState,
    after: &LedgerState,
) -> Result<Decimal, Undefined> {
    after
        .capital
        .checked_sub(before.capital)
        .ok_or(Undefined::ArithmeticOverflow)
}

pub(crate) fn covered_steps(
    events: &[Event],
    closes: &DailyCloses,
    through_day: NaiveDate,
) -> Result<Vec<CoveredStep>, AppError> {
    let dated_events = effective_events(events)?;
    let Some(first_day) = dated_events.iter().map(|(day, _)| *day).min() else {
        return Ok(Vec::new());
    };
    let mut steps = Vec::new();
    let mut previous_state: Result<LedgerState, Undefined> = Ok(LedgerState::default());
    let mut previous_count = 0;
    let mut day = first_day;
    while day <= through_day {
        let count = dated_events
            .iter()
            .filter(|(event_day, _)| *event_day <= day)
            .count();
        let state = if count == previous_count {
            previous_state.clone()
        } else {
            replay_through(&dated_events, day)
        };
        let (pair, flow) = match (&previous_state, &state) {
            (Ok(before), Ok(after)) => (
                pair_values(
                    before,
                    after,
                    as_of_price(closes, day - Duration::days(1)),
                    as_of_price(closes, day),
                ),
                capital_flow(before, after),
            ),
            (_, Err(error)) => (Err(error.clone()), Err(error.clone())),
            (Err(_), _) => (
                Err(Undefined::PriorDayUndefined),
                Err(Undefined::PriorDayUndefined),
            ),
        };
        let value = state
            .as_ref()
            .map_err(Clone::clone)
            .and_then(|state| estimated_value(state, as_of_price(closes, day)));
        let daily_return = if day == first_day {
            Err(Undefined::FirstDay)
        } else {
            pair.as_ref()
                .map_err(Clone::clone)
                .and_then(|pair| pair_return(pair, flow.clone()?))
        };
        let carried_prices = state.as_ref().map_or_else(
            |_| Vec::new(),
            |state| {
                held_assets(state)
                    .filter_map(|(asset, _)| {
                        let (close_day, _) = close_as_of(closes, asset, day)?;
                        (close_day < day).then(|| CarriedPrice {
                            asset: asset.clone(),
                            close_day,
                            age_days: (day - close_day).num_days(),
                        })
                    })
                    .collect()
            },
        );
        let held_at_cost = pair
            .as_ref()
            .map(|pair| pair.held_at_cost.clone())
            .unwrap_or_default();
        steps.push(CoveredStep {
            daily: CoveredDailyReturn {
                day,
                value,
                flow,
                daily_return,
                held_at_cost,
                carried_prices,
            },
            pair,
        });
        previous_state = state;
        previous_count = count;
        day += Duration::days(1);
    }
    Ok(steps)
}

impl CoveredDailyReturn {
    pub fn is_partial(&self) -> bool {
        self.daily_return.is_ok()
            && (!self.held_at_cost.is_empty() || !self.carried_prices.is_empty())
    }
}

pub fn covered_daily_returns(
    events: &[Event],
    closes: &DailyCloses,
    through_day: NaiveDate,
) -> Result<Vec<CoveredDailyReturn>, AppError> {
    Ok(covered_steps(events, closes, through_day)?
        .into_iter()
        .map(|step| step.daily)
        .collect())
}
