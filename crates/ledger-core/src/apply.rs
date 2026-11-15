//! Menerapkan satu event yang sudah lolos validasi ke saldo (metode average cost, USDT = kas).
//!
//! Fee langsung dicatat sebagai rugi (realized PnL negatif), tidak masuk cost basis.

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
            let (Some(asset), Some(buy_quantity)) = (&event.asset, event.quantity) else {
                return Err(LedgerError::InvalidEvent {
                    seq: event.seq,
                    reason: "BUY tanpa asset/quantity".to_string(),
                });
            };
            let position = state.positions.entry(asset.clone()).or_default();
            position.quantity += buy_quantity;
            position.cost += amount;
            state.cash -= amount + fee;
            state.realized_pnl -= fee;
        }
        EventType::Sell => {
            let (Some(asset), Some(sell_quantity)) = (&event.asset, event.quantity) else {
                return Err(LedgerError::InvalidEvent {
                    seq: event.seq,
                    reason: "SELL tanpa asset/quantity".to_string(),
                });
            };
            let position = match state.positions.get_mut(asset) {
                Some(position) if sell_quantity <= position.quantity => position,
                missing_or_too_small => {
                    let held_quantity =
                        missing_or_too_small.map_or(Decimal::ZERO, |position| position.quantity);
                    return Err(LedgerError::InsufficientQuantity {
                        seq: event.seq,
                        asset: asset.clone(),
                        sell_quantity,
                        held_quantity,
                    });
                }
            };

            // Cost yang dilepas sebanding dengan porsi yang dijual. Jual habis melepas
            // seluruh cost supaya tidak tersisa receh hasil pembulatan.
            let released_cost = if sell_quantity == position.quantity {
                position.cost
            } else {
                multiply_divide_usd(position.cost, sell_quantity, position.quantity).ok_or_else(
                    || LedgerError::InvalidEvent {
                        seq: event.seq,
                        reason: "cost yang dilepas terlalu besar".to_string(),
                    },
                )?
            };
            position.quantity -= sell_quantity;
            position.cost -= released_cost;
            let is_fully_sold = position.quantity.is_zero();

            state.cash += amount - fee;
            state.realized_pnl += amount - released_cost - fee;
            if is_fully_sold {
                state.positions.remove(asset);
            }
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
