use adapter_postgres::PostgresLedgerStore;
use ledger_app::{Clock, LedgerStore, SaltSource};

use crate::{import_events, parse_events, ImportError, ImportSummary};

pub const DEMO_DATABASE: &str = "ledger_demo";
pub const DEMO_EVENTS: &str = include_str!("../../../spec/fixtures/demo-v1.json");

pub async fn seed_demo(
    store: &PostgresLedgerStore,
    expected_database: &str,
    clock: &impl Clock,
    salt_source: &impl SaltSource,
) -> Result<Option<ImportSummary>, ImportError> {
    store
        .ensure_demo_target(expected_database)
        .await
        .map_err(ImportError::Store)?;
    store.migrate().await.map_err(ImportError::Store)?;
    if !store
        .load_all()
        .await
        .map_err(ImportError::Store)?
        .is_empty()
    {
        return Ok(None);
    }
    import_events(store, clock, salt_source, &parse_events(DEMO_EVENTS)?)
        .await
        .map(Some)
}

pub async fn reset_demo(
    store: &PostgresLedgerStore,
    expected_database: &str,
    clock: &impl Clock,
    salt_source: &impl SaltSource,
) -> Result<ImportSummary, ImportError> {
    store
        .drop_owned_objects(expected_database)
        .await
        .map_err(ImportError::Store)?;
    store.migrate().await.map_err(ImportError::Store)?;
    import_events(store, clock, salt_source, &parse_events(DEMO_EVENTS)?).await
}
