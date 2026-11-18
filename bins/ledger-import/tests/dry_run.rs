mod common;

use common::sample_events;
use ledger_app::{AppError, LedgerStore, OsSaltSource, StoredEvent, SystemClock};
use ledger_core::LedgerError;
use ledger_import::{dry_run, import_events, parse_events, ImportError, ImportRecord};
use serde_json::{json, Value};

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
            source: AppError::Ledger(LedgerError::NegativeCash { seq: 10, .. }),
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
                source: AppError::Ledger(LedgerError::InvalidEvent { seq: 8, .. }),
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
