use rust_decimal::Decimal;

use crate::rounding::multiply_divide_usd;
use crate::{Event, EventType, LedgerError, LedgerState};

pub(crate) fn apply_event(state: &mut LedgerState, event: &Event) -> Result<(), LedgerError> {
    let amount = event.amount_usd;
    let fee = event.fee_usd;
    match event.event_type {
        EventType::Deposit => {
            state.cash += amount;
            state.capital += amount;
        }
        EventType::Withdraw => {
            state.cash -= amount;
            state.capital -= amount;
        }
        EventType::Loss => {
            state.cash -= amount;
            state.realized_pnl -= amount;
        }
        EventType::Profit => {
            state.cash += amount;
            state.realized_pnl += amount;
        }
        EventType::Buy => {
            add_to_position(state, event)?;
            state.cash -= amount + fee;
            state.realized_pnl -= fee;
        }
        EventType::Sell => {
            let released_cost = release_from_position(state, event)?;
            state.cash += amount - fee;
            state.realized_pnl += amount - released_cost - fee;
        }
        EventType::FiatBuy => {
            add_to_position(state, event)?;
            state.capital += amount + fee;
            state.realized_pnl -= fee;
        }
        EventType::FiatSell => {
            let released_cost = release_from_position(state, event)?;
            state.capital -= amount - fee;
            state.realized_pnl += amount - released_cost - fee;
        }
        EventType::Airdrop => {
            add_to_position(state, event)?;
            state.realized_pnl += amount;
        }
        EventType::CoinLoss => {
            let released_cost = release_from_position(state, event)?;
            state.realized_pnl -= released_cost;
        }
        EventType::Reversal => {}
    }

    if state.cash < Decimal::ZERO {
        return Err(LedgerError::NegativeCash {
            seq: event.seq,
            cash: state.cash,
        });
    }
    Ok(())
}

fn asset_and_quantity(event: &Event) -> Result<(&String, Decimal), LedgerError> {
    match (&event.asset, event.quantity) {
        (Some(asset), Some(quantity)) => Ok((asset, quantity)),
        _ => Err(LedgerError::InvalidEvent {
            seq: event.seq,
            reason: format!("{:?} tanpa asset/quantity", event.event_type),
        }),
    }
}

fn add_to_position(state: &mut LedgerState, event: &Event) -> Result<(), LedgerError> {
    let (asset, quantity) = asset_and_quantity(event)?;
    let position = state.positions.entry(asset.clone()).or_default();
    position.quantity += quantity;
    position.cost += event.amount_usd;
    Ok(())
}

fn release_from_position(state: &mut LedgerState, event: &Event) -> Result<Decimal, LedgerError> {
    let (asset, quantity) = asset_and_quantity(event)?;
    let position = match state.positions.get_mut(asset) {
        Some(position) if quantity <= position.quantity => position,
        missing_or_too_small => {
            let held_quantity =
                missing_or_too_small.map_or(Decimal::ZERO, |position| position.quantity);
            return Err(LedgerError::InsufficientQuantity {
                seq: event.seq,
                event_type: event.event_type,
                asset: asset.clone(),
                quantity,
                held_quantity,
            });
        }
    };

    let released_cost = if quantity == position.quantity {
        position.cost
    } else {
        multiply_divide_usd(position.cost, quantity, position.quantity).ok_or_else(|| {
            LedgerError::InvalidEvent {
                seq: event.seq,
                reason: "cost yang dilepas terlalu besar".to_string(),
            }
        })?
    };
    position.quantity -= quantity;
    position.cost -= released_cost;
    if position.quantity.is_zero() {
        state.positions.remove(asset);
    }
    Ok(released_cost)
}
