// pub fn add(left: u64, right: u64) -> u64 {
//     left + right
// }

// #[cfg(test)]
// mod tests {
//     use super::*;

//     #[test]
//     fn it_works() {
//         let result = add(2, 2);
//         assert_eq!(result, 4);
//     }
// }

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use uuid::Uuid;

pub const USD_PLACES : u32 = 8;
pub const QTY_PLACES : u32 = 18;

#[derive(Error, Debug, PartialEq, Eq)]
pub enum LedgerError{
    #[error("seq harus berurutan dari 1 tanpa lubang : posisi {pos} berisi #{seq}")]
    SequenceGap {pos : usize, seq:u64},

    #[error("#{seq}: kas jadi minus ({cash})")]
    NegativeCheck {
        seq : u64,
        cash : Decimal
    },

    #[error("#{seq}: jual {sell_qty} {asset}, hanya {held_qty} dipegang")]
    InsufficientQuantity {
        seq : u64, asset: String, sell_qty: Decimal, held_qty : Decimal
    },

    #[error("#{seq}: sasaran #{reverse_seq} tidak ada sebelum event ini")]
    TargetNotFound{
        seq : u64, reverse_seq:u64
    },
    
    #[error("#{seq}: REVERSAL tidak bisa di reverse")]
    CannotReverseReversal{seq : u64},

    #[error("#{seq} : sudah pernah di reverse ({reverse_seq})")]
    AlreadyReveresed{seq : u64, reverse_seq: u64},

    #[error("#{seq}: {msg}")]
    InvalidEvent{seq:u64, msg : String},
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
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
    pub reverse_seq: Option<u64>,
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