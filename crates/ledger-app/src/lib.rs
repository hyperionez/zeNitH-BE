use std::future::Future;

use chrono::{DateTime, Utc};
use ledger_core::{Event, EventType, LedgerError};
use ledger_hash::{Hash, HashError};
use rust_decimal::Decimal;
use thiserror::Error;

mod in_memory;
mod query;
mod system;
mod use_cases;

pub use in_memory::InMemoryLedgerStore;
pub use query::{
    EventFilter, EventPage, EventPreview, EventView, LedgerSummary, PageRequest, PageSize,
    PositionView, MAX_FILTER_TEXT_BYTES,
};
pub use system::{OsSaltSource, SystemClock};
pub use use_cases::{
    current_state, event_detail, health, ledger_summary, list_events, preview_event,
    preview_reversal, record_event, reverse_event, verify_history,
};

pub const MANUAL_SOURCE: &str = "manual";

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

#[derive(Error, Debug, PartialEq, Eq)]
pub enum DraftRejection {
    #[error(transparent)]
    Rule(#[from] LedgerError),

    #[error(transparent)]
    Format(#[from] HashError),
}

#[derive(Error, Debug)]
pub enum AppError {
    #[error(transparent)]
    Ledger(#[from] LedgerError),

    #[error("draft ditolak: {0}")]
    Rejected(DraftRejection),

    #[error(transparent)]
    Hash(#[from] HashError),

    #[error("penyimpanan gagal: {0}")]
    Store(String),

    #[error("sumber acak gagal: {0}")]
    Randomness(String),

    #[error("riwayat rusak di #{seq}: {reason}")]
    Tampered { seq: u64, reason: String },

    #[error("query tidak sah: {0}")]
    InvalidQuery(String),

    #[error("event #{seq} tidak ditemukan")]
    NotFound { seq: u64 },

    #[error("skema database tertinggal: versi {applied}, aplikasi butuh {required}")]
    SchemaOutdated { applied: i64, required: i64 },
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

pub trait LedgerReader: Send + Sync {
    fn ping(&self) -> impl Future<Output = Result<(), AppError>> + Send;

    fn find_event(
        &self,
        seq: u64,
    ) -> impl Future<Output = Result<Option<EventView>, AppError>> + Send;

    fn query_events(
        &self,
        filter: &EventFilter,
        page: PageRequest,
    ) -> impl Future<Output = Result<EventPage, AppError>> + Send;
}
