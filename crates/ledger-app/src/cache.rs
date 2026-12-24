use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use chrono::{DateTime, NaiveDate, Utc};
use rust_decimal::Decimal;
use tokio::sync::{Mutex, RwLock};
use uuid::Uuid;

use crate::anomalies::{
    TransactionAnomalyCode, TransactionAnomalyConfirmation, TransactionAnomalyConfirmationStore,
};
use crate::categories::{AssetCategory, CategoryOrigin, CategoryStore, StoredCategory};
use crate::exchange::{
    ExchangeFill, ExchangeFillStore, ExchangeId, ExchangeSyncCursor, ReconciliationResolution,
    ReconciliationResolutionStore, ReconciliationRevision, WalletBalanceSnapshot,
};
use crate::forecast::{ForecastStore, StoredForecast};
use crate::knowledge::KnowledgeIndexStore;
use crate::llm::{CachedAnswer, LlmCacheStore, LlmCall, LlmCallStore, LlmTelemetry};
use crate::market::{
    HourRange, HourlyClose, PriceInterval, PricePoint, PriceStore, Settings, SettingsStore,
};
use crate::risk_snapshots::{
    CorrelationSnapshot, MarketAnomaly, RegimeSnapshot, RiskSnapshotStore,
};
use crate::{
    AppError, ApprovedProposalBatch, EventFilter, EventPage, EventView, ExportedEvent,
    LedgerExport, LedgerHead, LedgerProjection, LedgerReader, LedgerStore, PageRequest, Proposal,
    ProposalBatchCursor, ProposalBatchPage, ProposalDraft, ProposalStatus, ProposalStore,
    ProposalWarning, StoredEvent,
};
use ledger_hash::Hash;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CacheStats {
    pub hits: u64,
    pub misses: u64,
}

#[derive(Debug, Clone)]
pub struct CachedLedgerStore<S> {
    inner: S,
    slot: Arc<RwLock<Option<Arc<LedgerProjection>>>>,
    fill_lock: Arc<Mutex<()>>,
    generation: Arc<AtomicU64>,
    hits: Arc<AtomicU64>,
    misses: Arc<AtomicU64>,
}

impl<S> CachedLedgerStore<S> {
    pub fn new(inner: S) -> Self {
        Self {
            inner,
            slot: Arc::default(),
            fill_lock: Arc::default(),
            generation: Arc::default(),
            hits: Arc::default(),
            misses: Arc::default(),
        }
    }

    pub fn inner(&self) -> &S {
        &self.inner
    }

    pub fn stats(&self) -> CacheStats {
        CacheStats {
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
        }
    }

    pub fn reset_stats(&self) {
        self.hits.store(0, Ordering::Relaxed);
        self.misses.store(0, Ordering::Relaxed);
    }

    pub async fn clear(&self) {
        let mut slot = self.slot.write().await;
        self.generation.fetch_add(1, Ordering::AcqRel);
        *slot = None;
    }

    async fn clear_after<T>(&self, written: Result<T, AppError>) -> Result<T, AppError> {
        if matches!(written, Ok(_) | Err(AppError::Tampered { .. })) {
            self.clear().await;
        }
        written
    }

    async fn cached_at(&self, head: Option<LedgerHead>) -> Option<Arc<LedgerProjection>> {
        let hit = self
            .slot
            .read()
            .await
            .as_ref()
            .filter(|projection| projection.head == head)
            .map(Arc::clone);
        if hit.is_some() {
            self.hits.fetch_add(1, Ordering::Relaxed);
        }
        hit
    }
}

impl<S: LedgerStore> LedgerStore for CachedLedgerStore<S> {
    async fn load_all(&self) -> Result<Vec<StoredEvent>, AppError> {
        self.inner.load_all().await
    }

    async fn head(&self) -> Result<Option<LedgerHead>, AppError> {
        self.inner.head().await
    }

    async fn projection(&self) -> Result<Arc<LedgerProjection>, AppError> {
        let head = self.inner.head().await?;
        if let Some(hit) = self.cached_at(head).await {
            return Ok(hit);
        }
        let _filling = self.fill_lock.lock().await;
        if let Some(hit) = self.cached_at(head).await {
            return Ok(hit);
        }
        if self.slot.read().await.is_some() {
            let current_head = self.inner.head().await?;
            if let Some(hit) = self.cached_at(current_head).await {
                return Ok(hit);
            }
        }
        self.misses.fetch_add(1, Ordering::Relaxed);
        let generation = self.generation.load(Ordering::Acquire);
        let projection = Arc::new(LedgerProjection::from_stored(self.inner.load_all().await?)?);
        let mut slot = self.slot.write().await;
        if self.generation.load(Ordering::Acquire) == generation {
            *slot = Some(Arc::clone(&projection));
        }
        Ok(projection)
    }

    async fn append_with<F>(&self, build_next: F) -> Result<StoredEvent, AppError>
    where
        F: FnOnce(&[StoredEvent]) -> Result<StoredEvent, AppError> + Send,
    {
        let appended = self.inner.append_with(build_next).await;
        self.clear_after(appended).await
    }

    async fn append_batch_with<F>(&self, build_batch: F) -> Result<Vec<StoredEvent>, AppError>
    where
        F: FnOnce(&[StoredEvent]) -> Result<Vec<StoredEvent>, AppError> + Send,
    {
        let appended = self.inner.append_batch_with(build_batch).await;
        self.clear_after(appended).await
    }
}

impl<S: ProposalStore> ProposalStore for CachedLedgerStore<S> {
    async fn insert_proposals(&self, proposals: &[Proposal]) -> Result<(), AppError> {
        self.inner.insert_proposals(proposals).await
    }

    async fn count_pending_batches(&self) -> Result<u32, AppError> {
        self.inner.count_pending_batches().await
    }

    async fn list_proposal_batches(
        &self,
        status: Option<ProposalStatus>,
        limit: u32,
        before: Option<ProposalBatchCursor>,
    ) -> Result<ProposalBatchPage, AppError> {
        self.inner
            .list_proposal_batches(status, limit, before)
            .await
    }

    async fn load_proposal(&self, id: Uuid) -> Result<Option<Proposal>, AppError> {
        self.inner.load_proposal(id).await
    }

    async fn load_batch(&self, batch_id: Uuid) -> Result<Vec<Proposal>, AppError> {
        self.inner.load_batch(batch_id).await
    }

    async fn update_pending_draft(
        &self,
        id: Uuid,
        draft: &ProposalDraft,
        warnings: &[ProposalWarning],
        updated_at: DateTime<Utc>,
    ) -> Result<Proposal, AppError> {
        self.inner
            .update_pending_draft(id, draft, warnings, updated_at)
            .await
    }

    async fn reject_batch(
        &self,
        batch_id: Uuid,
        decided_at: DateTime<Utc>,
    ) -> Result<Vec<Proposal>, AppError> {
        self.inner.reject_batch(batch_id, decided_at).await
    }

    async fn approve_batch_with<F>(
        &self,
        batch_id: Uuid,
        decided_at: DateTime<Utc>,
        build_events: F,
    ) -> Result<ApprovedProposalBatch, AppError>
    where
        F: FnOnce(&[StoredEvent], &[Proposal]) -> Result<Vec<StoredEvent>, AppError> + Send,
    {
        let approved = self
            .inner
            .approve_batch_with(batch_id, decided_at, build_events)
            .await;
        self.clear_after(approved).await
    }

    async fn pending_reconciliation_batches(
        &self,
        fingerprints: &[String],
    ) -> Result<BTreeMap<String, Uuid>, AppError> {
        self.inner
            .pending_reconciliation_batches(fingerprints)
            .await
    }
}

impl<S: ExchangeFillStore> ExchangeFillStore for CachedLedgerStore<S> {
    async fn insert_fills(&self, fills: &[ExchangeFill]) -> Result<u64, AppError> {
        self.inner.insert_fills(fills).await
    }

    async fn load_fills(
        &self,
        exchange: Option<ExchangeId>,
        from: Option<DateTime<Utc>>,
        to: Option<DateTime<Utc>>,
    ) -> Result<Vec<ExchangeFill>, AppError> {
        self.inner.load_fills(exchange, from, to).await
    }

    async fn upsert_sync_cursor(&self, cursor: &ExchangeSyncCursor) -> Result<(), AppError> {
        self.inner.upsert_sync_cursor(cursor).await
    }

    async fn load_sync_cursors(
        &self,
        exchange: Option<ExchangeId>,
    ) -> Result<Vec<ExchangeSyncCursor>, AppError> {
        self.inner.load_sync_cursors(exchange).await
    }

    async fn save_balance_snapshot(
        &self,
        snapshot: &WalletBalanceSnapshot,
    ) -> Result<(), AppError> {
        self.inner.save_balance_snapshot(snapshot).await
    }

    async fn latest_balance_snapshots(
        &self,
        exchange: Option<ExchangeId>,
    ) -> Result<Vec<WalletBalanceSnapshot>, AppError> {
        self.inner.latest_balance_snapshots(exchange).await
    }

    async fn reconciliation_revision(&self) -> Result<ReconciliationRevision, AppError> {
        self.inner.reconciliation_revision().await
    }
}

impl<S: ReconciliationResolutionStore> ReconciliationResolutionStore for CachedLedgerStore<S> {
    async fn load_resolutions(
        &self,
    ) -> Result<BTreeMap<String, ReconciliationResolution>, AppError> {
        self.inner.load_resolutions().await
    }

    async fn upsert_resolution(
        &self,
        resolution: &ReconciliationResolution,
    ) -> Result<(), AppError> {
        self.inner.upsert_resolution(resolution).await
    }

    async fn delete_resolution(&self, finding_fingerprint: &str) -> Result<bool, AppError> {
        self.inner.delete_resolution(finding_fingerprint).await
    }
}

impl<S: LedgerReader> LedgerReader for CachedLedgerStore<S> {
    async fn ping(&self) -> Result<(), AppError> {
        self.inner.ping().await
    }

    async fn find_event(&self, seq: u64) -> Result<Option<EventView>, AppError> {
        self.inner.find_event(seq).await
    }

    async fn query_events(
        &self,
        filter: &EventFilter,
        page: PageRequest,
    ) -> Result<EventPage, AppError> {
        self.inner.query_events(filter, page).await
    }
}

impl<S: LedgerExport> LedgerExport for CachedLedgerStore<S> {
    async fn export_events(&self) -> Result<Vec<ExportedEvent>, AppError> {
        self.inner.export_events().await
    }
}

impl<S: PriceStore> PriceStore for CachedLedgerStore<S> {
    async fn last_stored_hour(&self, asset: &str) -> Result<Option<DateTime<Utc>>, AppError> {
        self.inner.last_stored_hour(asset).await
    }

    async fn insert_closes(
        &self,
        asset: &str,
        source: &str,
        closes: &[HourlyClose],
    ) -> Result<u64, AppError> {
        self.inner.insert_closes(asset, source, closes).await
    }

    async fn latest_close(&self, asset: &str) -> Result<Option<HourlyClose>, AppError> {
        self.inner.latest_close(asset).await
    }

    async fn daily_closes(
        &self,
        asset: &str,
        first_day: NaiveDate,
        last_day: NaiveDate,
    ) -> Result<BTreeMap<NaiveDate, Decimal>, AppError> {
        self.inner.daily_closes(asset, first_day, last_day).await
    }

    async fn price_series(
        &self,
        asset: &str,
        interval: PriceInterval,
        range: HourRange,
    ) -> Result<Vec<PricePoint>, AppError> {
        self.inner.price_series(asset, interval, range).await
    }
}

impl<S: SettingsStore> SettingsStore for CachedLedgerStore<S> {
    async fn load_settings(&self) -> Result<Settings, AppError> {
        self.inner.load_settings().await
    }

    async fn save_settings(&self, settings: &Settings) -> Result<(), AppError> {
        self.inner.save_settings(settings).await
    }
}

impl<S: CategoryStore> CategoryStore for CachedLedgerStore<S> {
    async fn load_categories(&self) -> Result<BTreeMap<String, StoredCategory>, AppError> {
        self.inner.load_categories().await
    }

    async fn save_category(
        &self,
        asset: &str,
        category: AssetCategory,
        origin: CategoryOrigin,
        fetched_at: DateTime<Utc>,
    ) -> Result<(), AppError> {
        self.inner
            .save_category(asset, category, origin, fetched_at)
            .await
    }

    async fn record_failed_attempt(
        &self,
        asset: &str,
        attempted_at: DateTime<Utc>,
    ) -> Result<(), AppError> {
        self.inner.record_failed_attempt(asset, attempted_at).await
    }
}

impl<S: LlmCacheStore> LlmCacheStore for CachedLedgerStore<S> {
    async fn get_cached(&self, key: &Hash) -> Result<Option<CachedAnswer>, AppError> {
        self.inner.get_cached(key).await
    }

    async fn put_cached(&self, answer: &CachedAnswer) -> Result<(), AppError> {
        self.inner.put_cached(answer).await
    }

    async fn clear_cache(&self) -> Result<u64, AppError> {
        self.inner.clear_cache().await
    }
}

impl<S: KnowledgeIndexStore> KnowledgeIndexStore for CachedLedgerStore<S> {
    async fn knowledge_index_version(&self) -> Result<u64, AppError> {
        self.inner.knowledge_index_version().await
    }
}

impl<S: ForecastStore> ForecastStore for CachedLedgerStore<S> {
    async fn load_forecasts(&self) -> Result<Vec<StoredForecast>, AppError> {
        self.inner.load_forecasts().await
    }

    async fn forecast_assets(&self) -> Result<Vec<String>, AppError> {
        self.inner.forecast_assets().await
    }

    async fn replace_forecast_assets(&self, assets: &[String]) -> Result<(), AppError> {
        self.inner.replace_forecast_assets(assets).await
    }
}

impl<S: RiskSnapshotStore> RiskSnapshotStore for CachedLedgerStore<S> {
    async fn latest_correlation_snapshot(
        &self,
        as_of: NaiveDate,
    ) -> Result<Option<CorrelationSnapshot>, AppError> {
        self.inner.latest_correlation_snapshot(as_of).await
    }

    async fn regime_history(
        &self,
        asset: &str,
        since: NaiveDate,
        until: NaiveDate,
    ) -> Result<Vec<RegimeSnapshot>, AppError> {
        self.inner.regime_history(asset, since, until).await
    }

    async fn market_anomalies(
        &self,
        since: NaiveDate,
        until: NaiveDate,
    ) -> Result<Vec<MarketAnomaly>, AppError> {
        self.inner.market_anomalies(since, until).await
    }
}

impl<S: TransactionAnomalyConfirmationStore> TransactionAnomalyConfirmationStore
    for CachedLedgerStore<S>
{
    async fn load_confirmations(&self) -> Result<Vec<TransactionAnomalyConfirmation>, AppError> {
        self.inner.load_confirmations().await
    }

    async fn upsert_confirmation(
        &self,
        confirmation: &TransactionAnomalyConfirmation,
    ) -> Result<TransactionAnomalyConfirmation, AppError> {
        self.inner.upsert_confirmation(confirmation).await
    }

    async fn delete_confirmation(
        &self,
        seq: u64,
        code: TransactionAnomalyCode,
    ) -> Result<bool, AppError> {
        self.inner.delete_confirmation(seq, code).await
    }
}

impl<S: LlmCallStore> LlmCallStore for CachedLedgerStore<S> {
    async fn insert_call(&self, call: &LlmCall) -> Result<(), AppError> {
        self.inner.insert_call(call).await
    }

    async fn telemetry(&self, since: DateTime<Utc>) -> Result<LlmTelemetry, AppError> {
        self.inner.telemetry(since).await
    }
}
