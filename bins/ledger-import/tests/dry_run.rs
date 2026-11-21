mod common;

use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};

use common::sample_events;
use ledger_app::{
    AppError, DraftRejection, InMemoryLedgerStore, LedgerStore, OsSaltSource, StoredEvent,
    SystemClock,
};
use ledger_core::LedgerError;
use ledger_import::{
    dry_run, import_events, load_validated_records, parse_events, ImportError, ImportRecord,
};
use serde_json::{json, Value};
use uuid::Uuid;

struct UntouchableStore;

impl LedgerStore for UntouchableStore {
    async fn load_all(&self) -> Result<Vec<StoredEvent>, AppError> {
        panic!("store must not be read before the dry run passes")
    }

    async fn append_with<F>(&self, _build_next: F) -> Result<StoredEvent, AppError>
    where
        F: FnOnce(&[StoredEvent]) -> Result<StoredEvent, AppError> + Send,
    {
        panic!("store must not be written before the dry run passes")
    }
}

fn records(events: &Value) -> Vec<ImportRecord> {
    parse_events(&events.to_string()).unwrap_or_else(|error| panic!("fixture tidak valid: {error}"))
}

fn overspending_events() -> Value {
    let mut events = sample_events();
    events[9]["amount_usd"] = json!("5000");
    events
}

#[tokio::test]
async fn valid_sequence_passes_dry_run() {
    dry_run(&records(&sample_events())).await.unwrap();
}

#[tokio::test]
async fn negative_cash_is_rejected_with_index() {
    let result = dry_run(&records(&overspending_events())).await;

    match result {
        Err(ImportError::Rejected {
            index: 9,
            source:
                AppError::Rejected(DraftRejection::Rule(LedgerError::NegativeCash { seq: 10, .. })),
        }) => {}
        other => panic!("expected NegativeCash at element 9, got {other:?}"),
    }
}

#[tokio::test]
async fn ledger_rule_violation_is_rejected_with_index() {
    let mut events = sample_events();
    events[7]["note"] = json!(null);

    let result = dry_run(&records(&events)).await;

    assert!(
        matches!(
            result,
            Err(ImportError::Rejected {
                index: 7,
                source: AppError::Rejected(DraftRejection::Rule(LedgerError::InvalidEvent {
                    seq: 8,
                    ..
                })),
            })
        ),
        "{result:?}"
    );
}

#[tokio::test]
async fn import_runs_dry_run_before_touching_the_store() {
    let result = import_events(
        &UntouchableStore,
        &SystemClock,
        &OsSaltSource,
        &records(&overspending_events()),
    )
    .await;

    assert!(
        matches!(result, Err(ImportError::Rejected { index: 9, .. })),
        "{result:?}"
    );
}

struct UnreadableStore;

impl LedgerStore for UnreadableStore {
    async fn load_all(&self) -> Result<Vec<StoredEvent>, AppError> {
        Err(AppError::Store("disk tidak terbaca".to_string()))
    }

    async fn append_with<F>(&self, _build_next: F) -> Result<StoredEvent, AppError>
    where
        F: FnOnce(&[StoredEvent]) -> Result<StoredEvent, AppError> + Send,
    {
        panic!("store must not be written when it cannot be read")
    }
}

struct ReadOnlyStore;

impl LedgerStore for ReadOnlyStore {
    async fn load_all(&self) -> Result<Vec<StoredEvent>, AppError> {
        Ok(Vec::new())
    }

    async fn append_with<F>(&self, _build_next: F) -> Result<StoredEvent, AppError>
    where
        F: FnOnce(&[StoredEvent]) -> Result<StoredEvent, AppError> + Send,
    {
        Err(AppError::Store("hanya baca".to_string()))
    }
}

#[derive(Default)]
struct TamperAfterFirstLoadStore {
    inner: InMemoryLedgerStore,
    load_count: AtomicUsize,
}

impl LedgerStore for TamperAfterFirstLoadStore {
    async fn load_all(&self) -> Result<Vec<StoredEvent>, AppError> {
        let mut stored_events = self.inner.load_all().await?;
        if self.load_count.fetch_add(1, Ordering::SeqCst) > 0 {
            if let Some(first_event) = stored_events.first_mut() {
                first_event.event.note = Some("diubah diam-diam".to_string());
            }
        }
        Ok(stored_events)
    }

    async fn append_with<F>(&self, build_next: F) -> Result<StoredEvent, AppError>
    where
        F: FnOnce(&[StoredEvent]) -> Result<StoredEvent, AppError> + Send,
    {
        self.inner.append_with(build_next).await
    }
}

struct TempEventsFile {
    path: std::path::PathBuf,
}

impl TempEventsFile {
    fn with(events: &Value) -> Self {
        let path =
            std::env::temp_dir().join(format!("ledger_import_{}.json", Uuid::new_v4().simple()));
        std::fs::write(&path, events.to_string())
            .unwrap_or_else(|error| panic!("file sementara gagal ditulis: {error}"));
        Self { path }
    }
}

impl Drop for TempEventsFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

#[tokio::test]
async fn invalid_file_is_rejected_by_validation_without_a_store() {
    let events_file = TempEventsFile::with(&overspending_events());

    let result = load_validated_records(&events_file.path).await;

    assert!(
        matches!(result, Err(ImportError::Rejected { index: 9, .. })),
        "{result:?}"
    );
}

#[tokio::test]
async fn valid_file_is_loaded_and_validated() {
    let events_file = TempEventsFile::with(&sample_events());

    let records = load_validated_records(&events_file.path).await.unwrap();

    assert_eq!(records, self::records(&sample_events()));
}

#[test]
fn binary_rejects_invalid_file_before_connecting() {
    let events_file = TempEventsFile::with(&overspending_events());

    let output = Command::new(env!("CARGO_BIN_EXE_ledger-import"))
        .arg(&events_file.path)
        .env("DATABASE_URL", "postgres://nobody@127.0.0.1:1/unreachable")
        .output()
        .unwrap_or_else(|error| panic!("ledger-import gagal dijalankan: {error}"));

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success());
    assert!(
        stderr.contains("elemen 9: ditolak saat dry run"),
        "{stderr}"
    );
}

#[tokio::test]
async fn import_into_non_empty_in_memory_ledger_is_refused() {
    let store = InMemoryLedgerStore::default();
    let sample_records = records(&sample_events());
    import_events(&store, &SystemClock, &OsSaltSource, &sample_records)
        .await
        .unwrap();

    let result = import_events(&store, &SystemClock, &OsSaltSource, &sample_records).await;

    assert!(
        matches!(
            result,
            Err(ImportError::LedgerNotEmpty { existing_count: 12 })
        ),
        "{result:?}"
    );
    assert_eq!(store.load_all().await.unwrap().len(), 12);
}

#[tokio::test]
async fn unreadable_store_is_a_store_error() {
    let result = import_events(
        &UnreadableStore,
        &SystemClock,
        &OsSaltSource,
        &records(&sample_events()),
    )
    .await;

    assert!(
        matches!(result, Err(ImportError::Store(AppError::Store(_)))),
        "{result:?}"
    );
}

#[tokio::test]
async fn failed_append_reports_the_element_index() {
    let result = import_events(
        &ReadOnlyStore,
        &SystemClock,
        &OsSaltSource,
        &records(&sample_events()),
    )
    .await;

    assert!(
        matches!(
            result,
            Err(ImportError::AppendFailed {
                index: 0,
                source: AppError::Store(_)
            })
        ),
        "{result:?}"
    );
}

#[tokio::test]
async fn history_tampered_during_import_fails_verification() {
    let store = TamperAfterFirstLoadStore::default();

    let result = import_events(
        &store,
        &SystemClock,
        &OsSaltSource,
        &records(&sample_events()),
    )
    .await;

    assert!(
        matches!(
            result,
            Err(ImportError::Verification(AppError::Tampered { seq: 1, .. }))
        ),
        "{result:?}"
    );
}
