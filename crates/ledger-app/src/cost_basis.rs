use chrono::{DateTime, Utc};
use ledger_core::{Event, EventType};
use rust_decimal::Decimal;

use crate::market::validate_asset_symbol;
use crate::risk::{effective_events, replay_where, Undefined};
use crate::{AppError, LedgerStore};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CostBasisPoint {
    pub seq: u64,
    pub occurred_at: DateTime<Utc>,
    pub event_type: EventType,
    pub quantity: Decimal,
    pub price_usd: Option<Decimal>,
    pub held_quantity: Decimal,
    pub average_cost: Option<Decimal>,
}

pub async fn cost_basis_history(
    ledger: &impl LedgerStore,
    asset: &str,
) -> Result<Vec<CostBasisPoint>, AppError> {
    validate_asset_symbol(asset)?;
    let events: Vec<Event> = ledger
        .load_all()
        .await?
        .into_iter()
        .map(|stored_event| stored_event.event)
        .collect();
    ledger_core::replay(&events)?;
    let dated_events = effective_events(&events)?;
    let mut history = Vec::new();
    for (index, (_, event)) in dated_events.iter().enumerate() {
        let (Some(occurred_at), Some(quantity)) = (event.occurred_at, event.quantity) else {
            continue;
        };
        if !event.event_type.changes_position() || event.asset.as_deref() != Some(asset) {
            continue;
        }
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
            quantity,
            price_usd: event.price_usd,
            held_quantity: position.quantity,
            average_cost: position.cost.checked_div(position.quantity),
        });
    }
    Ok(history)
}
