use std::collections::BTreeMap;

use chrono::{Duration, NaiveDate};
use rust_decimal::prelude::ToPrimitive;

use super::covered::covered_steps;
use super::history::in_window;
use super::prices::ledger_history;
use crate::market::PriceStore;
use crate::risk::RiskWindow;
use crate::{AppError, Clock, LedgerStore};

#[derive(Debug, Clone, PartialEq)]
pub struct AssetAttribution {
    pub asset: String,
    pub contribution: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ReturnAttribution {
    pub window: RiskWindow,
    pub through_day: NaiveDate,
    pub defined_days: usize,
    pub assets: Vec<AssetAttribution>,
    pub time_weighted_return: f64,
    pub residual_trading_and_events: f64,
    pub residual_compounding: f64,
}

pub async fn return_attribution(
    ledger: &impl LedgerStore,
    prices: &impl PriceStore,
    clock: &impl Clock,
    window: RiskWindow,
) -> Result<ReturnAttribution, AppError> {
    let through_day = clock.now().date_naive() - Duration::days(1);
    let history = ledger_history(ledger, prices, &[], through_day).await?;
    let steps = covered_steps(&history.projection.events, &history.closes, through_day)?;
    let mut contributions: BTreeMap<String, f64> = BTreeMap::new();
    let mut growth = 1.0;
    let mut sum_of_returns = 0.0;
    let mut defined_days = 0;
    for step in steps
        .iter()
        .filter(|step| in_window(step, window, through_day))
    {
        let (Ok(daily_return), Ok(pair)) = (&step.daily.daily_return, &step.pair) else {
            continue;
        };
        let Some(daily_return) = daily_return.to_f64() else {
            continue;
        };
        for asset in &pair.held_at_cost {
            contributions.entry(asset.clone()).or_insert(0.0);
        }
        for asset_move in &pair.moves {
            let contribution = asset_move
                .prior_value
                .checked_mul(asset_move.price_return)
                .and_then(|scaled| scaled.checked_div(pair.before))
                .and_then(|contribution| contribution.to_f64())
                .unwrap_or(0.0);
            *contributions.entry(asset_move.asset.clone()).or_insert(0.0) += contribution;
        }
        growth *= 1.0 + daily_return;
        sum_of_returns += daily_return;
        defined_days += 1;
    }
    let assets: Vec<AssetAttribution> = contributions
        .into_iter()
        .map(|(asset, contribution)| AssetAttribution {
            asset,
            contribution,
        })
        .collect();
    let attributed: f64 = assets.iter().map(|row| row.contribution).sum();
    let time_weighted_return = growth - 1.0;
    Ok(ReturnAttribution {
        window,
        through_day,
        defined_days,
        assets,
        time_weighted_return,
        residual_trading_and_events: sum_of_returns - attributed,
        residual_compounding: time_weighted_return - sum_of_returns,
    })
}
