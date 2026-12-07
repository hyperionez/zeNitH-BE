use std::collections::BTreeMap;
use std::fs::File;
use std::io::Read;
use std::path::Path;

use chrono::{DateTime, Utc};
use ledger_app::{
    record_event, verify_history, AppError, Clock, EventDraft, InMemoryLedgerStore, LedgerStore,
    OsSaltSource, SaltSource, SystemClock,
};
use ledger_core::EventType;
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::Value;
use thiserror::Error;

mod demo;

pub use demo::{reset_demo, seed_demo, DEMO_DATABASE, DEMO_EVENTS};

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

pub const MAX_IMPORT_FILE_BYTES: u64 = 16 * 1024 * 1024;

#[derive(Error, Debug)]
pub enum ImportError {
    #[error("gagal membaca file: {0}")]
    ReadFailed(String),

    #[error("file berukuran {size} byte, batasnya {limit} byte")]
    FileTooLarge { size: u64, limit: u64 },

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

pub fn read_events_file(path: &Path) -> Result<String, ImportError> {
    let read_failed = |error: std::io::Error| ImportError::ReadFailed(error.to_string());
    let file = File::open(path).map_err(read_failed)?;
    let size = file.metadata().map_err(read_failed)?.len();
    if size > MAX_IMPORT_FILE_BYTES {
        return Err(ImportError::FileTooLarge {
            size,
            limit: MAX_IMPORT_FILE_BYTES,
        });
    }
    let mut json = String::new();
    let read_bytes = file
        .take(MAX_IMPORT_FILE_BYTES + 1)
        .read_to_string(&mut json)
        .map_err(read_failed)?;
    let read_bytes = u64::try_from(read_bytes).unwrap_or(u64::MAX);
    if read_bytes > MAX_IMPORT_FILE_BYTES {
        return Err(ImportError::FileTooLarge {
            size: read_bytes,
            limit: MAX_IMPORT_FILE_BYTES,
        });
    }
    Ok(json)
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

pub async fn load_validated_records(path: &Path) -> Result<Vec<ImportRecord>, ImportError> {
    let records = parse_events(&read_events_file(path)?)?;
    dry_run(&records).await?;
    Ok(records)
}

pub async fn dry_run(records: &[ImportRecord]) -> Result<(), ImportError> {
    append_all(
        &InMemoryLedgerStore::default(),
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
            to_asset: None,
            to_quantity: None,
        };
        let stored = record_event(store, clock, salt_source, draft)
            .await
            .map_err(|source| on_failure(index, source))?;
        stored_seqs.push(stored.event.seq);
    }
    Ok(())
}
