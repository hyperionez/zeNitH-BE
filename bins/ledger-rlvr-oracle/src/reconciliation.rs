use std::collections::BTreeMap;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use ledger_app::{
    reconciliation_diff, AccountScope, AppError, ExchangeFill, ExchangeFillStore, ExchangeId,
    InMemoryLedgerStore, InMemoryPriceStore, InMemoryReconciliationStore, LedgerProjection,
    LedgerStore, ReconciliationQuery, StoredEvent, WalletBalanceSnapshot,
};
use ledger_core::{Event, LedgerState};
use rust_decimal::Decimal;
use uuid::Uuid;

use crate::protocol::{ErrorCode, Failure};

pub(crate) struct ReconciliationOutcome {
    pub(crate) finding_count: u32,
    pub(crate) wallet_delta_count: u32,
}

struct ReplayedLedger {
    projection: Arc<LedgerProjection>,
}

fn read_only() -> AppError {
    AppError::Store("the oracle ledger only exposes its projection".to_string())
}

impl LedgerStore for ReplayedLedger {
    async fn load_all(&self) -> Result<Vec<StoredEvent>, AppError> {
        Err(read_only())
    }

    async fn projection(&self) -> Result<Arc<LedgerProjection>, AppError> {
        Ok(Arc::clone(&self.projection))
    }

    async fn append_with<F>(&self, build_next: F) -> Result<StoredEvent, AppError>
    where
        F: FnOnce(&[StoredEvent]) -> Result<StoredEvent, AppError> + Send,
    {
        drop(build_next);
        Err(read_only())
    }
}

fn failed(error: AppError) -> Failure {
    Failure::new(ErrorCode::ReconcileError, &error.to_string())
}

pub(crate) async fn reconcile(
    events: Vec<Event>,
    state: LedgerState,
    fills: &[ExchangeFill],
    wallet_balances: BTreeMap<String, Decimal>,
) -> Result<ReconciliationOutcome, Failure> {
    let captured_at = events
        .iter()
        .filter_map(|event| event.occurred_at)
        .chain(fills.iter().map(|fill| fill.occurred_at))
        .max()
        .unwrap_or(DateTime::<Utc>::UNIX_EPOCH);
    let exchange = fills
        .iter()
        .map(|fill| fill.exchange)
        .min()
        .unwrap_or(ExchangeId::Bybit);
    let ledger = ReplayedLedger {
        projection: Arc::new(LedgerProjection {
            head: None,
            event_count: u64::try_from(events.len()).unwrap_or(u64::MAX),
            state,
            events: events.into(),
        }),
    };
    let exchange_store = InMemoryReconciliationStore::default();
    exchange_store.insert_fills(fills).await.map_err(failed)?;
    exchange_store
        .save_balance_snapshot(&WalletBalanceSnapshot {
            id: Uuid::nil(),
            exchange,
            account_scope: AccountScope::Unified,
            captured_at,
            balances: wallet_balances,
        })
        .await
        .map_err(failed)?;
    let diff = reconciliation_diff(
        &ledger,
        &exchange_store,
        &exchange_store,
        &InMemoryLedgerStore::default(),
        &InMemoryPriceStore::default(),
        &ReconciliationQuery::default(),
    )
    .await
    .map_err(failed)?;
    Ok(ReconciliationOutcome {
        finding_count: diff.filtered_count,
        wallet_delta_count: u32::try_from(diff.summary.wallet_deltas.len()).unwrap_or(u32::MAX),
    })
}
