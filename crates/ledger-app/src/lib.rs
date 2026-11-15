use std::future::Future;

use chrono::{DateTime, Utc};
use ledger_core::{Event, EventType, LedgerError};
use ledger_hash::{Hash, HashError};
use rust_decimal::Decimal;
use thiserror::Error;

mod system;
mod use_cases;

pub use system::{OsSaltSource, SystemClock};
pub use use_cases::{current_state, record_event, reverse_event, verify_history};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredEvent {
    pub event: Event,
    pub salt: Hash,
    pub leaf_hash: Hash,
    pub chain_hash: Hash,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventDraft {
    pub event_type: EventType,
    pub asset: Option<String>,
    pub quantity: Option<Decimal>,
    pub price_usd: Option<Decimal>,
    pub amount_usd: Decimal,
    pub fee_usd: Decimal,
    pub note: Option<String>,
    pub reverses_seq: Option<u64>,
    pub occurred_at: DateTime<Utc>,
    pub source: String,
}

#[derive(Error, Debug)]
pub enum AppError {
    #[error(transparent)]
    Ledger(#[from] LedgerError),

    #[error(transparent)]
    Hash(#[from] HashError),

    #[error("penyimpanan gagal: {0}")]
    Store(String),

    #[error("sumber acak gagal: {0}")]
    Randomness(String),

    #[error("riwayat rusak di #{seq}: {reason}")]
    Tampered { seq: u64, reason: String },
}

pub trait Clock: Send + Sync {
    fn now(&self) -> DateTime<Utc>;
}

pub trait SaltSource: Send + Sync {
    fn next_salt(&self) -> Result<Hash, AppError>;
}

pub trait LedgerStore: Send + Sync {
    fn load_all(&self) -> impl Future<Output = Result<Vec<StoredEvent>, AppError>> + Send;

    fn append_with<F>(
        &self,
        build_next: F,
    ) -> impl Future<Output = Result<StoredEvent, AppError>> + Send
    where
        F: FnOnce(&[StoredEvent]) -> Result<StoredEvent, AppError> + Send;
}
