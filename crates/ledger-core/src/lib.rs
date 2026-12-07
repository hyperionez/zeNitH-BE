use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};
use thiserror::Error;
use uuid::Uuid;

mod apply;
mod rounding;
mod validate;

use apply::apply_event;
use validate::validate_event;
pub use validate::{validate_draft_fields, validate_swap_event};

pub const USD_DECIMAL_PLACES: u32 = 8;
pub const QUANTITY_DECIMAL_PLACES: u32 = 18;
pub const CASH_ASSET: &str = "USDT";

pub fn trade_amount(quantity: Decimal, price: Decimal) -> Option<Decimal> {
    rounding::multiply_usd(quantity, price)
}

#[derive(Error, Debug, PartialEq, Eq)]
pub enum LedgerError {
    #[error(
        "seq harus berurutan dari 1 tanpa lubang: diharapkan #{expected_seq}, ditemukan #{seq}"
    )]
    SequenceGap { expected_seq: u64, seq: u64 },

    #[error("#{seq}: kas jadi minus ({cash})")]
    NegativeCash { seq: u64, cash: Decimal },

    #[error("#{seq}: {event_type:?} {quantity} {asset}, hanya {held_quantity} dipegang")]
    InsufficientQuantity {
        seq: u64,
        event_type: EventType,
        asset: String,
        quantity: Decimal,
        held_quantity: Decimal,
    },

    #[error("#{seq}: sasaran #{reverses_seq} tidak ada sebelum event ini")]
    TargetNotFound { seq: u64, reverses_seq: u64 },

    #[error("#{seq}: REVERSAL tidak bisa di-reverse")]
    CannotReverseReversal { seq: u64 },

    #[error("#{seq}: #{reverses_seq} sudah pernah di-reverse")]
    AlreadyReversed { seq: u64, reverses_seq: u64 },

    #[error("#{seq}: {reason}")]
    InvalidEvent { seq: u64, reason: String },

    #[error("#{seq}: nilai melampaui batas desimal")]
    AmountOverflow { seq: u64 },

    #[error("#{seq}: fee_usd SWAP harus lebih kecil dari amount_usd")]
    SwapFeeNotBelowAmount { seq: u64 },

    #[error("#{seq}: SWAP tidak boleh memakai USDT; pakai BUY atau SELL")]
    SwapCashAsset { seq: u64 },

    #[error("#{seq}: SWAP butuh to_asset yang berbeda dari asset")]
    SwapSameAsset { seq: u64 },

    #[error("#{seq}: SWAP tidak boleh punya price_usd")]
    SwapPriceNotAllowed { seq: u64 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum EventType {
    Buy,
    Sell,
    Deposit,
    Withdraw,
    Loss,
    Profit,
    Reversal,
    FiatBuy,
    FiatSell,
    Airdrop,
    CoinLoss,
    Swap,
}

impl EventType {
    pub fn changes_position(self) -> bool {
        matches!(
            self,
            Self::Buy
                | Self::Sell
                | Self::FiatBuy
                | Self::FiatSell
                | Self::Airdrop
                | Self::CoinLoss
                | Self::Swap
        )
    }

    pub fn requires_note(self) -> bool {
        matches!(
            self,
            Self::Loss | Self::Profit | Self::Reversal | Self::Airdrop | Self::CoinLoss
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Event {
    pub seq: u64,
    #[serde(rename = "type")]
    pub event_type: EventType,
    pub asset: Option<String>,
    pub quantity: Option<Decimal>,
    pub price_usd: Option<Decimal>,
    pub amount_usd: Decimal,
    pub fee_usd: Decimal,
    pub note: Option<String>,
    pub reverses_seq: Option<u64>,
    #[serde(default)]
    pub event_id: Option<Uuid>,
    #[serde(default)]
    pub occurred_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub recorded_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to_asset: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to_quantity: Option<Decimal>,
}

impl Event {
    pub fn involved_assets(&self) -> impl Iterator<Item = &String> {
        self.asset.iter().chain(self.to_asset.iter())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Position {
    pub quantity: Decimal,
    pub cost: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct LedgerState {
    pub cash: Decimal,
    pub capital: Decimal,
    pub realized_pnl: Decimal,
    pub positions: BTreeMap<String, Position>,
}

pub fn replay(events: &[Event]) -> Result<LedgerState, LedgerError> {
    for (index, event) in events.iter().enumerate() {
        let expected_seq = index as u64 + 1;
        if event.seq != expected_seq {
            return Err(LedgerError::SequenceGap {
                expected_seq,
                seq: event.seq,
            });
        }
        validate_event(event, &events[..index])?;
    }

    let reversed_seqs: HashSet<u64> = events
        .iter()
        .filter_map(|event| event.reverses_seq)
        .collect();
    let mut state = LedgerState::default();
    for event in events {
        if event.event_type != EventType::Reversal && !reversed_seqs.contains(&event.seq) {
            apply_event(&mut state, event)?;
        }
    }
    Ok(state)
}
