use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use chrono::{DateTime, NaiveDate, Utc};
use rust_decimal::Decimal;
use tokio::sync::{Mutex, RwLock};

use crate::categories::{AssetCategory, CategoryStore, StoredCategory};
use crate::market::{
    HourRange, HourlyClose, PriceInterval, PricePoint, PriceStore, Settings, SettingsStore,
};
use crate::{
    AppError, EventFilter, EventPage, EventView, ExportedEvent, LedgerExport, LedgerHead,
    LedgerProjection, LedgerReader, LedgerStore, PageRequest, StoredEvent,
};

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
        if matches!(appended, Ok(_) | Err(AppError::Tampered { .. })) {
            self.clear().await;
        }
        appended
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

    async fn upsert_category(
        &self,
        asset: &str,
        category: AssetCategory,
        fetched_at: DateTime<Utc>,
    ) -> Result<(), AppError> {
        self.inner
            .upsert_category(asset, category, fetched_at)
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
