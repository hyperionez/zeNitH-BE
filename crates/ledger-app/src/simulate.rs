use std::collections::{BTreeMap, BTreeSet};

use ledger_core::{LedgerState, USD_DECIMAL_PLACES};
use rust_decimal::{Decimal, RoundingStrategy};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::canonical::{decimal_string, decimal_text, parse_decimal_text};
use crate::market::{
    validate_asset_symbol, validate_target_allocation, PriceStore, Settings, SettingsStore,
    USD_CASH_ASSET,
};
use crate::rebalance::{rebalance_plan, RebalanceSkip, REBALANCE_QUANTITY_DECIMAL_PLACES};
use crate::tools::{weight_text, ToolFailure, ToolFailureKind};
use crate::valuation::{latest_closes, round_usd, value_state, Valuation};
use crate::{AppError, Clock, LedgerStore};

pub const MAX_SIMULATED_TRADES: usize = 20;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SimulateArguments {
    mode: SimulationMode,
    target_weights: Option<BTreeMap<String, String>>,
    trades: Option<Vec<TradeArguments>>,
    #[serde(default, deserialize_with = "decimal_string::optional")]
    min_trade_usd: Option<Decimal>,
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum SimulationMode {
    TargetOverride,
    HypotheticalTrades,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum TradeAction {
    Buy,
    Sell,
    TrimFraction,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct TradeArguments {
    asset: String,
    action: TradeAction,
    #[serde(default, deserialize_with = "decimal_string::optional")]
    value_usd: Option<Decimal>,
    #[serde(default, deserialize_with = "decimal_string::optional")]
    quantity: Option<Decimal>,
    #[serde(default, deserialize_with = "decimal_string::optional")]
    fraction: Option<Decimal>,
}

struct OverrideSettings<'a, S> {
    inner: &'a S,
    targets: BTreeMap<String, Decimal>,
}

impl<S: SettingsStore> SettingsStore for OverrideSettings<'_, S> {
    async fn load_settings(&self) -> Result<Settings, AppError> {
        Ok(Settings {
            target_allocation: self.targets.clone(),
            ..self.inner.load_settings().await?
        })
    }

    async fn save_settings(&self, _settings: &Settings) -> Result<(), AppError> {
        Err(AppError::InvalidSettings(
            "simulasi tidak boleh menyimpan pengaturan".to_string(),
        ))
    }
}

struct Leg {
    asset: String,
    before_value: Decimal,
    value_delta: Decimal,
    quantity_delta: Decimal,
    price: Option<Decimal>,
    skipped: Option<&'static str>,
    scaled_to_cash: bool,
}

fn invalid(message: impl Into<String>) -> ToolFailure {
    ToolFailure {
        kind: ToolFailureKind::InvalidArguments,
        message: message.into(),
    }
}

fn failed(error: AppError) -> ToolFailure {
    ToolFailure::from_app_error(&error)
}

fn overflow() -> ToolFailure {
    invalid("simulasi melampaui batas desimal")
}

fn checked_sum(mut values: impl Iterator<Item = Decimal>) -> Result<Decimal, ToolFailure> {
    values
        .try_fold(Decimal::ZERO, |total, value| total.checked_add(value))
        .ok_or_else(overflow)
}

fn quantity_of(value: Decimal, price: Decimal) -> Result<Decimal, ToolFailure> {
    Ok(value
        .checked_div(price)
        .ok_or_else(overflow)?
        .round_dp_with_strategy(REBALANCE_QUANTITY_DECIMAL_PLACES, RoundingStrategy::ToZero))
}

fn value_of(quantity: Decimal, price: Decimal) -> Result<Decimal, ToolFailure> {
    quantity
        .checked_mul(price)
        .map(round_usd)
        .ok_or_else(overflow)
}

fn realized_delta(state: &LedgerState, legs: &[Leg]) -> Result<Decimal, ToolFailure> {
    let mut delta = Decimal::ZERO;
    for leg in legs.iter().filter(|leg| leg.skipped.is_none()) {
        if leg.quantity_delta >= Decimal::ZERO {
            continue;
        }
        let Some(position) = state.positions.get(&leg.asset) else {
            continue;
        };
        let sold = -leg.quantity_delta;
        let cost_share = position
            .cost
            .checked_mul(sold)
            .and_then(|cost| cost.checked_div(position.quantity))
            .map(round_usd)
            .ok_or_else(overflow)?;
        delta = (-leg.value_delta)
            .checked_sub(cost_share)
            .and_then(|realized| delta.checked_add(realized))
            .ok_or_else(overflow)?;
    }
    Ok(round_usd(delta))
}

fn cash_value(valued: &Valuation) -> Result<Decimal, ToolFailure> {
    let usdt = valued
        .holdings
        .iter()
        .find(|holding| holding.asset == USD_CASH_ASSET)
        .and_then(|holding| holding.value)
        .unwrap_or(Decimal::ZERO);
    valued.cash.checked_add(usdt).ok_or_else(overflow)
}

fn render(
    valued: &Valuation,
    state: &LedgerState,
    legs: &[Leg],
    cash_before: Decimal,
    cash_after: Decimal,
    warnings: Vec<String>,
) -> Result<Value, ToolFailure> {
    let total = valued.priced_value;
    let weight = |value: Decimal| {
        (total > Decimal::ZERO)
            .then(|| value.checked_div(total))
            .flatten()
            .map(weight_text)
    };
    let rendered: Vec<Value> = legs
        .iter()
        .map(|leg| {
            let executed = if leg.skipped.is_none() {
                leg.value_delta
            } else {
                Decimal::ZERO
            };
            let after_value = leg
                .before_value
                .checked_add(executed)
                .ok_or_else(overflow)?;
            Ok(json!({
                "asset": leg.asset,
                "price_usd": leg.price.map(decimal_text),
                "before_weight": weight(leg.before_value),
                "after_weight": weight(after_value),
                "value_delta_usd": decimal_text(leg.value_delta),
                "quantity_delta": decimal_text(leg.quantity_delta),
                "skipped": leg.skipped,
                "scaled_to_cash": leg.scaled_to_cash,
            }))
        })
        .collect::<Result<_, ToolFailure>>()?;
    Ok(json!({
        "priced_value_usd": decimal_text(total),
        "cash_before_usd": decimal_text(cash_before),
        "cash_after_usd": decimal_text(cash_after),
        "estimated_realized_pnl_delta_usd": decimal_text(realized_delta(state, legs)?),
        "unpriced_assets": valued.unpriced_assets,
        "legs": rendered,
        "warnings": warnings,
    }))
}

pub(crate) async fn simulate_rebalance(
    ledger: &impl LedgerStore,
    prices: &impl PriceStore,
    settings: &impl SettingsStore,
    clock: &impl Clock,
    arguments: SimulateArguments,
) -> Result<Value, ToolFailure> {
    let projection = ledger.projection().await.map_err(failed)?;
    let state = &projection.state;
    let latest = latest_closes(prices, state).await.map_err(failed)?;
    let valued = value_state(state, &latest, clock.now()).map_err(failed)?;
    match arguments.mode {
        SimulationMode::TargetOverride => {
            let targets = parse_targets(arguments.target_weights.unwrap_or_default())?;
            target_override(
                ledger,
                prices,
                settings,
                clock,
                &valued,
                state,
                targets,
                arguments.min_trade_usd,
            )
            .await
        }
        SimulationMode::HypotheticalTrades => {
            hypothetical_trades(prices, &valued, state, arguments.trades.unwrap_or_default()).await
        }
    }
}

fn parse_targets(raw: BTreeMap<String, String>) -> Result<BTreeMap<String, Decimal>, ToolFailure> {
    if raw.is_empty() {
        return Err(invalid("target_weights wajib diisi untuk target_override"));
    }
    let mut targets = BTreeMap::new();
    for (asset, weight) in raw {
        let weight = parse_decimal_text(&weight)
            .ok_or_else(|| invalid(format!("bobot {asset} bukan desimal")))?;
        targets.insert(asset.trim().to_uppercase(), weight);
    }
    validate_target_allocation(&targets).map_err(failed)?;
    Ok(targets)
}

#[allow(clippy::too_many_arguments)]
async fn target_override(
    ledger: &impl LedgerStore,
    prices: &impl PriceStore,
    settings: &impl SettingsStore,
    clock: &impl Clock,
    valued: &Valuation,
    state: &LedgerState,
    targets: BTreeMap<String, Decimal>,
    min_trade_usd: Option<Decimal>,
) -> Result<Value, ToolFailure> {
    let overridden = OverrideSettings {
        inner: settings,
        targets,
    };
    let plan = rebalance_plan(
        ledger,
        prices,
        &overridden,
        clock,
        min_trade_usd.unwrap_or(Decimal::ZERO),
    )
    .await
    .map_err(failed)?;
    let mut warnings = Vec::new();
    let mut legs = Vec::new();
    let mut cash_before = Decimal::ZERO;
    for leg in plan.legs {
        if leg.asset == USD_CASH_ASSET {
            cash_before = leg.current_value.unwrap_or(Decimal::ZERO);
            continue;
        }
        if leg.stale {
            warnings.push(format!("harga {} sudah basi", leg.asset));
        }
        if leg.scaled_to_cash {
            warnings.push(format!("pembelian {} dikecilkan sesuai kas", leg.asset));
        }
        legs.push(Leg {
            before_value: leg.current_value.unwrap_or(Decimal::ZERO),
            value_delta: leg.value_delta.unwrap_or(Decimal::ZERO),
            quantity_delta: leg.quantity_delta.unwrap_or(Decimal::ZERO),
            price: leg.price,
            skipped: leg.skipped.map(|skip| match skip {
                RebalanceSkip::Unpriced => "unpriced",
                RebalanceSkip::BelowThreshold => "below_threshold",
            }),
            scaled_to_cash: leg.scaled_to_cash,
            asset: leg.asset,
        });
    }
    for asset in &plan.unpriced_assets {
        warnings.push(format!("{asset} tanpa harga tersimpan"));
    }
    render(valued, state, &legs, cash_before, plan.cash_after, warnings)
}

async fn hypothetical_trades(
    prices: &impl PriceStore,
    valued: &Valuation,
    state: &LedgerState,
    trades: Vec<TradeArguments>,
) -> Result<Value, ToolFailure> {
    if trades.is_empty() || trades.len() > MAX_SIMULATED_TRADES {
        return Err(invalid(format!("trades harus 1-{MAX_SIMULATED_TRADES}")));
    }
    let mut seen = BTreeSet::new();
    let mut warnings = Vec::new();
    let mut sells = Vec::new();
    let mut buys = Vec::new();
    for trade in trades {
        let asset = trade.asset.trim().to_uppercase();
        validate_asset_symbol(&asset).map_err(failed)?;
        if asset == USD_CASH_ASSET || !seen.insert(asset.clone()) {
            return Err(invalid(format!("aset {asset} tidak sah atau berulang")));
        }
        let holding = valued
            .holdings
            .iter()
            .find(|holding| holding.asset == asset);
        let held = holding.map_or(Decimal::ZERO, |holding| holding.quantity);
        let price = match holding.and_then(|holding| holding.price) {
            Some(price) => Some(price),
            None => prices
                .latest_close(&asset)
                .await
                .map_err(failed)?
                .map(|close| close.close),
        };
        let mut leg = Leg {
            asset: asset.clone(),
            before_value: holding
                .and_then(|holding| holding.value)
                .unwrap_or(Decimal::ZERO),
            value_delta: Decimal::ZERO,
            quantity_delta: Decimal::ZERO,
            price,
            skipped: None,
            scaled_to_cash: false,
        };
        let Some(price) = price else {
            leg.skipped = Some("unpriced");
            warnings.push(format!("{asset} tanpa harga tersimpan"));
            sells.push(leg);
            continue;
        };
        match trade.action {
            TradeAction::Buy => {
                let value = match (trade.value_usd, trade.quantity) {
                    (Some(value), None) if value > Decimal::ZERO => round_usd(value),
                    (None, Some(quantity)) if quantity > Decimal::ZERO => {
                        value_of(quantity, price)?
                    }
                    _ => {
                        return Err(invalid(
                            "buy butuh tepat satu value_usd atau quantity positif",
                        ))
                    }
                };
                leg.value_delta = value;
                leg.quantity_delta = quantity_of(value, price)?;
                buys.push(leg);
            }
            TradeAction::Sell | TradeAction::TrimFraction => {
                let wanted = match (
                    trade.action,
                    trade.value_usd,
                    trade.quantity,
                    trade.fraction,
                ) {
                    (TradeAction::Sell, Some(value), None, None) if value > Decimal::ZERO => {
                        quantity_of(value, price)?
                    }
                    (TradeAction::Sell, None, Some(quantity), None) if quantity > Decimal::ZERO => {
                        quantity
                    }
                    (TradeAction::TrimFraction, None, None, Some(fraction))
                        if fraction > Decimal::ZERO && fraction <= Decimal::ONE =>
                    {
                        held.checked_mul(fraction)
                            .ok_or_else(overflow)?
                            .round_dp_with_strategy(
                                REBALANCE_QUANTITY_DECIMAL_PLACES,
                                RoundingStrategy::ToZero,
                            )
                    }
                    _ => {
                        return Err(invalid(
                            "sell butuh value_usd atau quantity; trim_fraction butuh fraction 0-1",
                        ))
                    }
                };
                let sold = if wanted > held {
                    warnings.push(format!(
                        "penjualan {asset} dibatasi ke jumlah yang dipegang"
                    ));
                    held
                } else {
                    wanted
                };
                leg.quantity_delta = -sold;
                leg.value_delta = -value_of(sold, price)?;
                sells.push(leg);
            }
        }
    }
    let cash_before = cash_value(valued)?;
    let mut available = cash_before;
    for leg in sells.iter().filter(|leg| leg.skipped.is_none()) {
        available = available
            .checked_sub(leg.value_delta)
            .ok_or_else(overflow)?;
    }
    let wanted = checked_sum(buys.iter().map(|leg| leg.value_delta))?;
    if wanted > available {
        let scale = available
            .max(Decimal::ZERO)
            .checked_div(wanted)
            .ok_or_else(overflow)?;
        for leg in &mut buys {
            let price = leg.price.ok_or_else(overflow)?;
            leg.value_delta = leg
                .value_delta
                .checked_mul(scale)
                .ok_or_else(overflow)?
                .round_dp_with_strategy(USD_DECIMAL_PLACES, RoundingStrategy::ToZero);
            leg.quantity_delta = quantity_of(leg.value_delta, price)?;
            leg.scaled_to_cash = true;
            warnings.push(format!("pembelian {} dikecilkan sesuai kas", leg.asset));
        }
    }
    let spent = checked_sum(buys.iter().map(|leg| leg.value_delta))?;
    let cash_after = available.checked_sub(spent).ok_or_else(overflow)?;
    let legs: Vec<Leg> = sells.into_iter().chain(buys).collect();
    render(valued, state, &legs, cash_before, cash_after, warnings)
}
