use std::{collections::BTreeMap};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use uuid::Uuid;

mod rounding;
mod validate;

pub const USD_PLACES : u32 = 8;
pub const QTY_PLACES : u32 = 18;

#[derive(Error, Debug, PartialEq, Eq)]
pub enum LedgerError{
    #[error("seq harus berurutan dari 1 tanpa lubang : posisi {pos} berisi #{seq}")]
    SequenceGap {pos : usize, seq:u64},

    #[error("#{seq}: kas jadi minus ({cash})")]
    NegativeCash {
        seq : u64,
        cash : Decimal
    },

    #[error("#{seq}: jual {sell_qty} {asset}, hanya {held_qty} dipegang")]
    InsufficientQuantity {
        seq : u64, asset: String, sell_qty: Decimal, held_qty : Decimal
    },

    #[error("#{seq}: sasaran #{reverses_seq} tidak ada sebelum event ini")]
    TargetNotFound{
        seq : u64, reverses_seq:u64
    },
    
    #[error("#{seq}: REVERSAL tidak bisa di reverses")]
    CannotReverseReversal{seq : u64},

    #[error("#{seq} : sudah pernah di reverses ({reverses_seq})")]
    AlreadyReversed{seq : u64, reverses_seq: u64},

    #[error("#{seq}: {msg}")]
    InvalidEvent{seq:u64, msg : String},
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum EventType{
    Buy, Sell, Deposit, Withdraw, Loss, Profit, Reversal
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Event{
    pub seq:u64,
    #[serde(rename = "type")]
    pub event_type : EventType,
    pub asset: Option<String>,
    pub quantity: Option<Decimal>,
    pub price_usd : Option<Decimal>,
    pub amount_usd: Decimal,
    pub fee_usd : Decimal,
    pub note : Option<String>,
    pub reverses_seq: Option<u64>,
    #[serde(default)]
    pub event_id: Option<Uuid>,
    #[serde(default)]
    pub occurred_at : Option<DateTime<Utc>>,
    #[serde(default)]
    pub recorded_at : Option<DateTime<Utc>>,
    #[serde(default)]
    pub source : Option<String>
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Position {
    pub quantity : Decimal,
    pub cost : Decimal
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct LedgerState {
    pub cash : Decimal,
    pub capital : Decimal,
    pub realized_pnl : Decimal,
    pub positions: BTreeMap<String, Position>,
}

pub fn replay(events: &[Event]) -> Result<LedgerState, LedgerError> {
    todo!()
}

pub fn mul(a: Decimal, b : Decimal) -> Decimal{
    return a * b;
}