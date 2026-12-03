use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Duration, Utc};
use ledger_core::USD_DECIMAL_PLACES;
use rust_decimal::{Decimal, RoundingStrategy};

use crate::market::{
    validate_target_allocation, PriceStore, SettingsStore, STALE_AFTER_HOURS, USD_CASH_ASSET,
};
use crate::valuation::{latest_closes, round_usd, value_state, HoldingValuation};
use crate::{AppError, Clock, LedgerStore};

pub const REBALANCE_QUANTITY_DECIMAL_PLACES: u32 = 8;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RebalanceSkip {
    Unpriced,
    BelowThreshold,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RebalanceLeg {
    pub asset: String,
    pub price: Option<Decimal>,
    pub priced_at: Option<DateTime<Utc>>,
    pub stale: bool,
    pub current_value: Option<Decimal>,
    pub current_weight: Option<Decimal>,
    pub target_weight: Decimal,
    pub target_value: Option<Decimal>,
    pub value_delta: Option<Decimal>,
    pub quantity_delta: Option<Decimal>,
    pub skipped: Option<RebalanceSkip>,
    pub scaled_to_cash: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RebalancePlan {
    pub priced_value: Decimal,
    pub legs: Vec<RebalanceLeg>,
    pub cash_after: Decimal,
    pub unpriced_assets: Vec<String>,
}

fn overflow() -> AppError {
    AppError::InvalidQuery("rencana rebalancing melampaui batas desimal".to_string())
}

fn weight_of(value: Decimal, total: Decimal) -> Option<Decimal> {
    (total > Decimal::ZERO)
        .then(|| value.checked_div(total))
        .flatten()
}

fn quantity_for(value_delta: Decimal, price: Decimal) -> Result<Decimal, AppError> {
    Ok(value_delta
        .checked_div(price)
        .ok_or_else(overflow)?
        .round_dp_with_strategy(
            REBALANCE_QUANTITY_DECIMAL_PLACES,
            RoundingStrategy::MidpointNearestEven,
        ))
}

fn executed_delta(leg: &RebalanceLeg) -> Option<Decimal> {
    leg.value_delta.filter(|_| leg.skipped.is_none())
}

fn fit_buys_to_cash(
    legs: &mut [RebalanceLeg],
    cash_value: Decimal,
    min_trade_usd: Decimal,
) -> Result<(), AppError> {
    let mut buys = Vec::new();
    let mut available = cash_value;
    for (index, leg) in legs.iter().enumerate() {
        let (Some(delta), Some(price)) = (executed_delta(leg), leg.price) else {
            continue;
        };
        if delta > Decimal::ZERO {
            buys.push((index, delta, price));
        } else {
            available = available.checked_sub(delta).ok_or_else(overflow)?;
        }
    }
    loop {
        let mut wanted = Decimal::ZERO;
        for (_, delta, _) in &buys {
            wanted = wanted.checked_add(*delta).ok_or_else(overflow)?;
        }
        let scale = if wanted <= available {
            None
        } else {
            Some(
                available
                    .max(Decimal::ZERO)
                    .checked_div(wanted)
                    .ok_or_else(overflow)?,
            )
        };
        let mut kept = Vec::with_capacity(buys.len());
        for &(index, delta, price) in &buys {
            let leg = &mut legs[index];
            let value = match scale {
                Some(scale) => delta
                    .checked_mul(scale)
                    .ok_or_else(overflow)?
                    .round_dp_with_strategy(USD_DECIMAL_PLACES, RoundingStrategy::ToZero),
                None => delta,
            };
            leg.value_delta = Some(value);
            leg.quantity_delta = Some(quantity_for(value, price)?);
            leg.scaled_to_cash = scale.is_some();
            if value < min_trade_usd {
                leg.skipped = Some(RebalanceSkip::BelowThreshold);
            } else {
                kept.push((index, delta, price));
            }
        }
        if kept.len() == buys.len() {
            return Ok(());
        }
        buys = kept;
    }
}

pub async fn rebalance_plan(
    ledger: &impl LedgerStore,
    prices: &impl PriceStore,
    settings_store: &impl SettingsStore,
    clock: &impl Clock,
    min_trade_usd: Decimal,
) -> Result<RebalancePlan, AppError> {
    if min_trade_usd < Decimal::ZERO {
        return Err(AppError::InvalidQuery(
            "ambang transaksi minimum tidak boleh negatif".to_string(),
        ));
    }
    let targets = settings_store.load_settings().await?.target_allocation;
    validate_target_allocation(&targets)?;
    let now = clock.now();
    let projection = ledger.projection().await?;
    let state = &projection.state;
    let valued = value_state(state, &latest_closes(prices, state).await?, now)?;
    let total = valued.priced_value;
    let holdings: BTreeMap<&str, &HoldingValuation> = valued
        .holdings
        .iter()
        .map(|holding| (holding.asset.as_str(), holding))
        .collect();
    let assets: BTreeSet<&str> = holdings
        .keys()
        .copied()
        .chain(targets.keys().map(String::as_str))
        .filter(|asset| *asset != USD_CASH_ASSET)
        .collect();
    let mut legs = Vec::with_capacity(assets.len() + 1);
    for asset in assets {
        let holding = holdings.get(asset);
        let (price, priced_at) = match holding {
            Some(holding) => (holding.price, holding.priced_at),
            None => prices
                .latest_close(asset)
                .await?
                .map_or((None, None), |close| {
                    (Some(close.close), Some(close.hour_start))
                }),
        };
        let current_value = match holding {
            Some(holding) => holding.value,
            None => price.map(|_| Decimal::ZERO),
        };
        let target_weight = targets.get(asset).copied().unwrap_or(Decimal::ZERO);
        let mut leg = RebalanceLeg {
            asset: asset.to_string(),
            price,
            priced_at,
            stale: priced_at
                .is_some_and(|priced_at| now - priced_at > Duration::hours(STALE_AFTER_HOURS)),
            current_value,
            current_weight: current_value.and_then(|value| weight_of(value, total)),
            target_weight,
            target_value: None,
            value_delta: None,
            quantity_delta: None,
            skipped: Some(RebalanceSkip::Unpriced),
            scaled_to_cash: false,
        };
        if let (Some(price), Some(current_value)) = (price, current_value) {
            let target_value = round_usd(target_weight.checked_mul(total).ok_or_else(overflow)?);
            let value_delta = target_value
                .checked_sub(current_value)
                .ok_or_else(overflow)?;
            let below_threshold = !value_delta.is_zero() && value_delta.abs() < min_trade_usd;
            leg.target_value = Some(target_value);
            leg.value_delta = Some(value_delta);
            let held = holding.map_or(Decimal::ZERO, |holding| holding.quantity);
            let quantity = quantity_for(value_delta, price)?;
            leg.quantity_delta = Some(
                match (value_delta < Decimal::ZERO, target_weight.is_zero()) {
                    (true, true) => -held,
                    (true, false) => quantity.max(-held),
                    (false, _) => quantity,
                },
            );
            leg.skipped = below_threshold.then_some(RebalanceSkip::BelowThreshold);
        }
        legs.push(leg);
    }
    let cash_value = valued
        .cash
        .checked_add(
            holdings
                .get(USD_CASH_ASSET)
                .and_then(|holding| holding.value)
                .unwrap_or(Decimal::ZERO),
        )
        .ok_or_else(overflow)?;
    fit_buys_to_cash(&mut legs, cash_value, min_trade_usd)?;
    let mut executed = Decimal::ZERO;
    for delta in legs.iter().filter_map(executed_delta) {
        executed = executed.checked_add(delta).ok_or_else(overflow)?;
    }
    let allocated: Decimal = targets
        .iter()
        .filter(|(asset, _)| *asset != USD_CASH_ASSET)
        .map(|(_, weight)| *weight)
        .sum();
    let cash_target_weight = Decimal::ONE - allocated;
    let cash_delta = -executed;
    legs.push(RebalanceLeg {
        asset: USD_CASH_ASSET.to_string(),
        price: Some(Decimal::ONE),
        priced_at: None,
        stale: false,
        current_value: Some(cash_value),
        current_weight: weight_of(cash_value, total),
        target_weight: cash_target_weight,
        target_value: Some(round_usd(
            cash_target_weight.checked_mul(total).ok_or_else(overflow)?,
        )),
        value_delta: Some(cash_delta),
        quantity_delta: Some(cash_delta),
        skipped: None,
        scaled_to_cash: false,
    });
    Ok(RebalancePlan {
        priced_value: total,
        legs,
        cash_after: cash_value.checked_add(cash_delta).ok_or_else(overflow)?,
        unpriced_assets: valued.unpriced_assets,
    })
}
