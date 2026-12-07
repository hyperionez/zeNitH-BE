use rust_decimal::Decimal;

use crate::rounding::multiply_divide_usd;
use crate::{Event, EventType, LedgerError, LedgerState};

pub(crate) fn apply_event(state: &mut LedgerState, event: &Event) -> Result<(), LedgerError> {
    let seq = event.seq;
    let amount = event.amount_usd;
    let fee = event.fee_usd;
    match event.event_type {
        EventType::Deposit => {
            state.cash = add(seq, state.cash, amount)?;
            state.capital = add(seq, state.capital, amount)?;
        }
        EventType::Withdraw => {
            state.cash = subtract(seq, state.cash, amount)?;
            state.capital = subtract(seq, state.capital, amount)?;
        }
        EventType::Loss => {
            state.cash = subtract(seq, state.cash, amount)?;
            state.realized_pnl = subtract(seq, state.realized_pnl, amount)?;
        }
        EventType::Profit => {
            state.cash = add(seq, state.cash, amount)?;
            state.realized_pnl = add(seq, state.realized_pnl, amount)?;
        }
        EventType::Buy => {
            add_to_position(state, event)?;
            state.cash = subtract(seq, state.cash, add(seq, amount, fee)?)?;
            state.realized_pnl = subtract(seq, state.realized_pnl, fee)?;
        }
        EventType::Sell => {
            let released_cost = release_from_position(state, event)?;
            let proceeds = subtract(seq, amount, fee)?;
            state.cash = add(seq, state.cash, proceeds)?;
            state.realized_pnl = add(
                seq,
                state.realized_pnl,
                subtract(seq, subtract(seq, amount, released_cost)?, fee)?,
            )?;
        }
        EventType::FiatBuy => {
            add_to_position(state, event)?;
            state.capital = add(seq, state.capital, add(seq, amount, fee)?)?;
            state.realized_pnl = subtract(seq, state.realized_pnl, fee)?;
        }
        EventType::FiatSell => {
            let released_cost = release_from_position(state, event)?;
            let proceeds = subtract(seq, amount, fee)?;
            state.capital = subtract(seq, state.capital, proceeds)?;
            state.realized_pnl = add(
                seq,
                state.realized_pnl,
                subtract(seq, subtract(seq, amount, released_cost)?, fee)?,
            )?;
        }
        EventType::Airdrop => {
            add_to_position(state, event)?;
            state.realized_pnl = add(seq, state.realized_pnl, amount)?;
        }
        EventType::CoinLoss => {
            let released_cost = release_from_position(state, event)?;
            state.realized_pnl = subtract(seq, state.realized_pnl, released_cost)?;
        }
        EventType::Swap => {
            let released_cost = release_from_position(state, event)?;
            let acquired_cost = subtract(seq, amount, fee)?;
            let (to_asset, to_quantity) = to_asset_and_quantity(event)?;
            add_holding(state, seq, to_asset, to_quantity, acquired_cost)?;
            state.realized_pnl = add(
                seq,
                state.realized_pnl,
                subtract(seq, subtract(seq, amount, released_cost)?, fee)?,
            )?;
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

fn add(seq: u64, left: Decimal, right: Decimal) -> Result<Decimal, LedgerError> {
    left.checked_add(right)
        .ok_or(LedgerError::AmountOverflow { seq })
}

fn subtract(seq: u64, left: Decimal, right: Decimal) -> Result<Decimal, LedgerError> {
    left.checked_sub(right)
        .ok_or(LedgerError::AmountOverflow { seq })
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

fn to_asset_and_quantity(event: &Event) -> Result<(&String, Decimal), LedgerError> {
    match (&event.to_asset, event.to_quantity) {
        (Some(to_asset), Some(to_quantity)) => Ok((to_asset, to_quantity)),
        _ => Err(LedgerError::InvalidEvent {
            seq: event.seq,
            reason: format!("{:?} tanpa to_asset/to_quantity", event.event_type),
        }),
    }
}

fn add_holding(
    state: &mut LedgerState,
    seq: u64,
    asset: &str,
    quantity: Decimal,
    cost: Decimal,
) -> Result<(), LedgerError> {
    let position = state.positions.entry(asset.to_string()).or_default();
    position.quantity = add(seq, position.quantity, quantity)?;
    position.cost = add(seq, position.cost, cost)?;
    Ok(())
}

fn add_to_position(state: &mut LedgerState, event: &Event) -> Result<(), LedgerError> {
    let (asset, quantity) = asset_and_quantity(event)?;
    add_holding(state, event.seq, asset, quantity, event.amount_usd)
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
    position.quantity = subtract(event.seq, position.quantity, quantity)?;
    position.cost = subtract(event.seq, position.cost, released_cost)?;
    if position.quantity.is_zero() {
        state.positions.remove(asset);
    }
    Ok(released_cost)
}
