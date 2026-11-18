use std::collections::BTreeMap;
use std::sync::Mutex;

use chrono::{DateTime, Utc};
use ledger_app::{
    record_event, verify_history, AppError, Clock, EventDraft, LedgerStore, OsSaltSource,
    SaltSource, StoredEvent, SystemClock,
};
use ledger_core::EventType;
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::Value;
use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ImportRecord {
    pub event_type: EventType,
    pub asset: Option<String>,
    #[serde(with = "rust_decimal::serde::str_option")]
    pub quantity: Option<Decimal>,
    #[serde(with = "rust_decimal::serde::str_option")]
    pub price_usd: Option<Decimal>,
    #[serde(with = "rust_decimal::serde::str")]
    pub amount_usd: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub fee_usd: Decimal,
    pub note: Option<String>,
    pub reverses_index: Option<usize>,
    pub occurred_at: DateTime<Utc>,
    pub source: String,
}

pub type ImportSummary = BTreeMap<String, usize>;

#[derive(Error, Debug)]
pub enum ImportError {
    #[error("file bukan array JSON berisi event: {0}")]
    NotAnArray(String),

    #[error("elemen {index}: {reason}")]
    InvalidElement { index: usize, reason: String },

    #[error("elemen {index}: ditolak saat dry run: {source}")]
    Rejected { index: usize, source: AppError },

    #[error("ledger sudah berisi {existing_count} event, import ditolak")]
    LedgerNotEmpty { existing_count: usize },

    #[error("elemen {index}: gagal disimpan, {index} event sebelumnya sudah tersimpan: {source}")]
    AppendFailed { index: usize, source: AppError },

    #[error(transparent)]
    Store(AppError),

    #[error("verifikasi riwayat gagal: {0}")]
    Verification(AppError),
}

pub fn parse_events(json: &str) -> Result<Vec<ImportRecord>, ImportError> {
    let elements: Vec<Value> =
        serde_json::from_str(json).map_err(|error| ImportError::NotAnArray(error.to_string()))?;
    elements
        .into_iter()
        .enumerate()
        .map(|(index, element)| parse_element(index, element))
        .collect()
}

fn parse_element(index: usize, element: Value) -> Result<ImportRecord, ImportError> {
    let record: ImportRecord =
        serde_json::from_value(element).map_err(|error| ImportError::InvalidElement {
            index,
            reason: error.to_string(),
        })?;
    if let Some(target_index) = record.reverses_index.filter(|&target| target >= index) {
        return Err(ImportError::InvalidElement {
            index,
            reason: format!("reverses_index {target_index} harus menunjuk elemen sebelumnya"),
        });
    }
    Ok(record)
}

pub async fn dry_run(records: &[ImportRecord]) -> Result<(), ImportError> {
    append_all(
        &InMemoryStore::default(),
        &SystemClock,
        &OsSaltSource,
        records,
        |index, source| ImportError::Rejected { index, source },
    )
    .await
}

pub async fn import_events(
    store: &impl LedgerStore,
    clock: &impl Clock,
    salt_source: &impl SaltSource,
    records: &[ImportRecord],
) -> Result<ImportSummary, ImportError> {
    dry_run(records).await?;
    let existing_count = store.load_all().await.map_err(ImportError::Store)?.len();
    if existing_count > 0 {
        return Err(ImportError::LedgerNotEmpty { existing_count });
    }
    append_all(store, clock, salt_source, records, |index, source| {
        ImportError::AppendFailed { index, source }
    })
    .await?;
    verify_history(store)
        .await
        .map_err(ImportError::Verification)?;

    let mut summary = ImportSummary::new();
    for record in records {
        *summary
            .entry(format!("{:?}", record.event_type))
            .or_default() += 1;
    }
    Ok(summary)
}

async fn append_all(
    store: &impl LedgerStore,
    clock: &impl Clock,
    salt_source: &impl SaltSource,
    records: &[ImportRecord],
    on_failure: fn(usize, AppError) -> ImportError,
) -> Result<(), ImportError> {
    let mut stored_seqs: Vec<u64> = Vec::with_capacity(records.len());
    for (index, record) in records.iter().enumerate() {
        let reverses_seq = match record.reverses_index {
            None => None,
            Some(target_index) => {
                Some(stored_seqs.get(target_index).copied().ok_or_else(|| {
                    ImportError::InvalidElement {
                        index,
                        reason: format!(
                            "reverses_index {target_index} harus menunjuk elemen sebelumnya"
                        ),
                    }
                })?)
            }
        };
        let draft = EventDraft {
            event_type: record.event_type,
            asset: record.asset.clone(),
            quantity: record.quantity,
            price_usd: record.price_usd,
            amount_usd: record.amount_usd,
            fee_usd: record.fee_usd,
            note: record.note.clone(),
            reverses_seq,
            occurred_at: record.occurred_at,
            source: record.source.clone(),
        };
        let stored = record_event(store, clock, salt_source, draft)
            .await
            .map_err(|source| on_failure(index, source))?;
        stored_seqs.push(stored.event.seq);
    }
    Ok(())
}

#[derive(Default)]
struct InMemoryStore {
    stored_events: Mutex<Vec<StoredEvent>>,
}

impl LedgerStore for InMemoryStore {
    async fn load_all(&self) -> Result<Vec<StoredEvent>, AppError> {
        self.stored_events
            .lock()
            .map(|stored_events| stored_events.clone())
            .map_err(|error| AppError::Store(error.to_string()))
    }

    async fn append_with<F>(&self, build_next: F) -> Result<StoredEvent, AppError>
    where
        F: FnOnce(&[StoredEvent]) -> Result<StoredEvent, AppError> + Send,
    {
        let mut stored_events = self
            .stored_events
            .lock()
            .map_err(|error| AppError::Store(error.to_string()))?;
        let next_event = build_next(&stored_events)?;
        stored_events.push(next_event.clone());
        Ok(next_event)
    }
}
