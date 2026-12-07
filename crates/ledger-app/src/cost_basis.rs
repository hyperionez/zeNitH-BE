use chrono::{DateTime, Utc};
use ledger_core::{Event, EventType, USD_DECIMAL_PLACES};
use rust_decimal::{Decimal, RoundingStrategy};

use crate::market::validate_asset_symbol;
use crate::risk::{effective_events, replay_where, Undefined};
use crate::{AppError, LedgerStore};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SwapRole {
    Outgoing,
    Incoming,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CostBasisPoint {
    pub seq: u64,
    pub occurred_at: DateTime<Utc>,
    pub event_type: EventType,
    pub quantity: Decimal,
    pub price_usd: Option<Decimal>,
    pub held_quantity: Decimal,
    pub average_cost: Option<Decimal>,
    pub swap_role: Option<SwapRole>,
    pub counter_asset: Option<String>,
}

struct AssetLeg {
    quantity: Decimal,
    price_usd: Option<Decimal>,
    swap_role: Option<SwapRole>,
    counter_asset: Option<String>,
}

fn unit_price(value_usd: Decimal, quantity: Decimal) -> Option<Decimal> {
    value_usd.checked_div(quantity).map(|price| {
        price.round_dp_with_strategy(USD_DECIMAL_PLACES, RoundingStrategy::MidpointNearestEven)
    })
}

fn swap_leg(event: &Event, asset: &str) -> Option<AssetLeg> {
    if event.asset.as_deref() == Some(asset) {
        let quantity = event.quantity?;
        return Some(AssetLeg {
            quantity,
            price_usd: unit_price(event.amount_usd, quantity),
            swap_role: Some(SwapRole::Outgoing),
            counter_asset: event.to_asset.clone(),
        });
    }
    if event.to_asset.as_deref() == Some(asset) {
        let quantity = event.to_quantity?;
        let acquired_usd = event.amount_usd.checked_sub(event.fee_usd)?;
        return Some(AssetLeg {
            quantity,
            price_usd: unit_price(acquired_usd, quantity),
            swap_role: Some(SwapRole::Incoming),
            counter_asset: event.asset.clone(),
        });
    }
    None
}

fn asset_leg(event: &Event, asset: &str) -> Option<AssetLeg> {
    if event.event_type == EventType::Swap {
        return swap_leg(event, asset);
    }
    if !event.event_type.changes_position() || event.asset.as_deref() != Some(asset) {
        return None;
    }
    Some(AssetLeg {
        quantity: event.quantity?,
        price_usd: event.price_usd,
        swap_role: None,
        counter_asset: None,
    })
}

pub async fn cost_basis_history(
    ledger: &impl LedgerStore,
    asset: &str,
) -> Result<Vec<CostBasisPoint>, AppError> {
    validate_asset_symbol(asset)?;
    let dated_events = effective_events(&ledger.events().await?)?;
    let mut history = Vec::new();
    for (index, (_, event)) in dated_events.iter().enumerate() {
        let Some(occurred_at) = event.occurred_at else {
            continue;
        };
        let Some(leg) = asset_leg(event, asset) else {
            continue;
        };
        let state =
            replay_where(&dated_events[..=index], |_| true).map_err(|error| match error {
                Undefined::ReplayFailed(reason) => AppError::Store(reason),
                other => AppError::Store(format!("{other:?}")),
            })?;
        let position = state.positions.get(asset).cloned().unwrap_or_default();
        history.push(CostBasisPoint {
            seq: event.seq,
            occurred_at,
            event_type: event.event_type,
            quantity: leg.quantity,
            price_usd: leg.price_usd,
            held_quantity: position.quantity,
            average_cost: position.cost.checked_div(position.quantity),
            swap_role: leg.swap_role,
            counter_asset: leg.counter_asset,
        });
    }
    Ok(history)
}
