use std::collections::btree_map::Entry;
use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard};

use chrono::{DateTime, NaiveDate, Timelike, Utc};
use ledger_core::Event;
use ledger_hash::HASH_VERSION;
use rust_decimal::Decimal;
use uuid::Uuid;

use crate::categories::{
    AssetCategory, CategoryOrigin, CategoryStore, FetchedCategory, StoredCategory,
};
use crate::llm::{CachedAnswer, LlmCacheStore, LlmCall, LlmCallStatus, LlmCallStore, LlmTelemetry};
use crate::market::{
    validate_asset_symbol, HourRange, HourlyClose, PriceInterval, PricePoint, PriceStore, Settings,
    SettingsStore, DAILY_CLOSE_HOUR,
};
use crate::proposals::{
    approve_in_place, ensure_pending_batch, page_proposal_batches, ProposalBatchCursor,
    ProposalBatchPage, ProposalWarning,
};
use crate::{
    AppError, ApprovedProposalBatch, EventFilter, EventPage, EventView, ExportedEvent,
    LedgerExport, LedgerHead, LedgerReader, LedgerStore, PageRequest, Proposal, ProposalDraft,
    ProposalStatus, ProposalStore, StoredEvent,
};
use ledger_hash::Hash;

#[derive(Debug, Default)]
pub struct InMemoryLedgerStore {
    stored_events: Mutex<Vec<StoredEvent>>,
    proposals: Mutex<Vec<Proposal>>,
}

fn poisoned(error: impl std::fmt::Display) -> AppError {
    AppError::Store(error.to_string())
}

impl InMemoryLedgerStore {
    fn locked(&self) -> Result<MutexGuard<'_, Vec<StoredEvent>>, AppError> {
        self.stored_events.lock().map_err(poisoned)
    }

    fn locked_proposals(&self) -> Result<MutexGuard<'_, Vec<Proposal>>, AppError> {
        self.proposals.lock().map_err(poisoned)
    }
}

fn sorted_batch(proposals: &[Proposal], batch_id: Uuid) -> Vec<Proposal> {
    let mut batch: Vec<Proposal> = proposals
        .iter()
        .filter(|proposal| proposal.batch_id == batch_id)
        .cloned()
        .collect();
    batch.sort_by_key(|proposal| proposal.batch_ord);
    batch
}

fn replace_batch(proposals: &mut [Proposal], batch: &[Proposal]) {
    for updated in batch {
        if let Some(slot) = proposals
            .iter_mut()
            .find(|proposal| proposal.id == updated.id)
        {
            *slot = updated.clone();
        }
    }
}

impl ProposalStore for InMemoryLedgerStore {
    async fn insert_proposals(&self, proposals: &[Proposal]) -> Result<(), AppError> {
        let mut stored = self.locked_proposals()?;
        if proposals.iter().any(|proposal| {
            stored.iter().any(|existing| {
                existing.id == proposal.id
                    || (existing.batch_id == proposal.batch_id
                        && existing.batch_ord == proposal.batch_ord)
            })
        }) {
            return Err(AppError::Store("usulan duplikat".to_string()));
        }
        stored.extend_from_slice(proposals);
        Ok(())
    }

    async fn count_pending_batches(&self) -> Result<u32, AppError> {
        let stored = self.locked_proposals()?;
        let mut pending: Vec<Uuid> = stored
            .iter()
            .filter(|proposal| proposal.status == ProposalStatus::Pending)
            .map(|proposal| proposal.batch_id)
            .collect();
        pending.sort_unstable();
        pending.dedup();
        Ok(u32::try_from(pending.len()).unwrap_or(u32::MAX))
    }

    async fn list_proposal_batches(
        &self,
        status: Option<ProposalStatus>,
        limit: u32,
        before: Option<ProposalBatchCursor>,
    ) -> Result<ProposalBatchPage, AppError> {
        let stored = self.locked_proposals()?.clone();
        Ok(page_proposal_batches(stored, status, limit, before))
    }

    async fn load_proposal(&self, id: Uuid) -> Result<Option<Proposal>, AppError> {
        Ok(self
            .locked_proposals()?
            .iter()
            .find(|proposal| proposal.id == id)
            .cloned())
    }

    async fn load_batch(&self, batch_id: Uuid) -> Result<Vec<Proposal>, AppError> {
        Ok(sorted_batch(&self.locked_proposals()?, batch_id))
    }

    async fn update_pending_draft(
        &self,
        id: Uuid,
        draft: &ProposalDraft,
        warnings: &[ProposalWarning],
        updated_at: DateTime<Utc>,
    ) -> Result<Proposal, AppError> {
        let mut stored = self.locked_proposals()?;
        let proposal = stored
            .iter_mut()
            .find(|proposal| proposal.id == id)
            .ok_or(AppError::ProposalNotFound { id })?;
        if proposal.status != ProposalStatus::Pending {
            return Err(AppError::ProposalConflict { id });
        }
        proposal.draft = draft.clone();
        proposal.warnings = warnings.to_vec();
        proposal.updated_at = updated_at;
        Ok(proposal.clone())
    }

    async fn reject_batch(
        &self,
        batch_id: Uuid,
        decided_at: DateTime<Utc>,
    ) -> Result<Vec<Proposal>, AppError> {
        let mut stored = self.locked_proposals()?;
        let mut batch = sorted_batch(&stored, batch_id);
        ensure_pending_batch(&batch, batch_id)?;
        for proposal in &mut batch {
            proposal.status = ProposalStatus::Rejected;
            proposal.decided_at = Some(decided_at);
            proposal.updated_at = decided_at;
        }
        replace_batch(&mut stored, &batch);
        Ok(batch)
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
        let mut stored_events = self.locked()?;
        let mut stored = self.locked_proposals()?;
        let mut batch = sorted_batch(&stored, batch_id);
        ensure_pending_batch(&batch, batch_id)?;
        let events = build_events(&stored_events, &batch)?;
        approve_in_place(&mut batch, &events, decided_at)?;
        stored_events.extend_from_slice(&events);
        replace_batch(&mut stored, &batch);
        Ok(ApprovedProposalBatch {
            batch_id,
            events,
            proposals: batch,
        })
    }
}

impl LedgerStore for InMemoryLedgerStore {
    async fn load_all(&self) -> Result<Vec<StoredEvent>, AppError> {
        Ok(self.locked()?.clone())
    }

    async fn head(&self) -> Result<Option<LedgerHead>, AppError> {
        Ok(self.locked()?.last().map(|head_event| LedgerHead {
            seq: head_event.event.seq,
            chain_hash: head_event.chain_hash,
        }))
    }

    async fn append_with<F>(&self, build_next: F) -> Result<StoredEvent, AppError>
    where
        F: FnOnce(&[StoredEvent]) -> Result<StoredEvent, AppError> + Send,
    {
        let mut stored_events = self.locked()?;
        let next_event = build_next(&stored_events)?;
        stored_events.push(next_event.clone());
        Ok(next_event)
    }

    async fn append_batch_with<F>(&self, build_batch: F) -> Result<Vec<StoredEvent>, AppError>
    where
        F: FnOnce(&[StoredEvent]) -> Result<Vec<StoredEvent>, AppError> + Send,
    {
        let mut stored_events = self.locked()?;
        let batch = build_batch(&stored_events)?;
        stored_events.extend_from_slice(&batch);
        Ok(batch)
    }
}

impl LedgerExport for InMemoryLedgerStore {
    async fn export_events(&self) -> Result<Vec<ExportedEvent>, AppError> {
        Ok(self
            .locked()?
            .iter()
            .map(|stored_event| ExportedEvent {
                stored_event: stored_event.clone(),
                hash_version: HASH_VERSION,
            })
            .collect())
    }
}

impl LedgerReader for InMemoryLedgerStore {
    async fn ping(&self) -> Result<(), AppError> {
        self.locked().map(|_| ())
    }

    async fn find_event(&self, seq: u64) -> Result<Option<EventView>, AppError> {
        let stored_events = self.locked()?;
        Ok(stored_events
            .iter()
            .find(|stored_event| stored_event.event.seq == seq)
            .map(|stored_event| event_view(stored_event, &stored_events)))
    }

    async fn query_events(
        &self,
        filter: &EventFilter,
        page: PageRequest,
    ) -> Result<EventPage, AppError> {
        filter.validate()?;
        let offset = usize::try_from(page.offset()?).unwrap_or(usize::MAX);
        let rows = usize::try_from(page.size.rows()).unwrap_or(usize::MAX);
        let stored_events = self.locked()?;
        let matching: Vec<&StoredEvent> = stored_events
            .iter()
            .rev()
            .filter(|stored_event| matches_filter(&stored_event.event, filter))
            .collect();
        Ok(EventPage {
            total: u64::try_from(matching.len()).unwrap_or(u64::MAX),
            items: matching
                .into_iter()
                .skip(offset)
                .take(rows)
                .map(|stored_event| event_view(stored_event, &stored_events))
                .collect(),
        })
    }
}

fn event_view(stored_event: &StoredEvent, stored_events: &[StoredEvent]) -> EventView {
    let seq = stored_event.event.seq;
    EventView {
        stored_event: stored_event.clone(),
        reversed_by: stored_events
            .iter()
            .find(|candidate| candidate.event.reverses_seq == Some(seq))
            .map(|reversal| reversal.event.seq),
    }
}

fn matches_filter(event: &Event, filter: &EventFilter) -> bool {
    let type_matches =
        filter.event_types.is_empty() || filter.event_types.contains(&event.event_type);
    let asset_matches = filter.asset.as_deref().is_none_or(|wanted| {
        event
            .asset
            .as_deref()
            .is_some_and(|asset| asset.to_lowercase() == wanted.to_lowercase())
    });
    let from_matches = filter.occurred_from.is_none_or(|from| {
        event
            .occurred_at
            .is_some_and(|occurred_at| occurred_at >= from)
    });
    let to_matches = filter.occurred_to.is_none_or(|to| {
        event
            .occurred_at
            .is_some_and(|occurred_at| occurred_at <= to)
    });
    let note_matches = filter.note_contains.as_deref().is_none_or(|wanted| {
        event
            .note
            .as_deref()
            .is_some_and(|note| note.to_lowercase().contains(&wanted.to_lowercase()))
    });
    type_matches && asset_matches && from_matches && to_matches && note_matches
}

type PriceRows = BTreeMap<(String, DateTime<Utc>), (Decimal, String)>;

#[derive(Debug, Default)]
pub struct InMemoryPriceStore {
    rows: Mutex<PriceRows>,
}

impl InMemoryPriceStore {
    fn locked(&self) -> Result<MutexGuard<'_, PriceRows>, AppError> {
        self.rows
            .lock()
            .map_err(|error| AppError::Store(error.to_string()))
    }

    fn asset_closes(&self, asset: &str) -> Result<Vec<HourlyClose>, AppError> {
        Ok(self
            .locked()?
            .iter()
            .filter(|((row_asset, _), _)| row_asset == asset)
            .map(|((_, hour_start), (close, _))| HourlyClose {
                hour_start: *hour_start,
                close: *close,
            })
            .collect())
    }
}

impl PriceStore for InMemoryPriceStore {
    async fn last_stored_hour(&self, asset: &str) -> Result<Option<DateTime<Utc>>, AppError> {
        Ok(self
            .asset_closes(asset)?
            .last()
            .map(|close| close.hour_start))
    }

    async fn insert_closes(
        &self,
        asset: &str,
        source: &str,
        closes: &[HourlyClose],
    ) -> Result<u64, AppError> {
        let mut rows = self.locked()?;
        let mut inserted = 0;
        for close in closes {
            if let Entry::Vacant(slot) = rows.entry((asset.to_string(), close.hour_start)) {
                slot.insert((close.close, source.to_string()));
                inserted += 1;
            }
        }
        Ok(inserted)
    }

    async fn latest_close(&self, asset: &str) -> Result<Option<HourlyClose>, AppError> {
        Ok(self.asset_closes(asset)?.last().copied())
    }

    async fn daily_closes(
        &self,
        asset: &str,
        first_day: NaiveDate,
        last_day: NaiveDate,
    ) -> Result<BTreeMap<NaiveDate, Decimal>, AppError> {
        Ok(self
            .asset_closes(asset)?
            .into_iter()
            .filter(|close| close.hour_start.hour() == DAILY_CLOSE_HOUR)
            .map(|close| (close.hour_start.date_naive(), close.close))
            .filter(|(day, _)| first_day <= *day && *day <= last_day)
            .collect())
    }

    async fn price_series(
        &self,
        asset: &str,
        interval: PriceInterval,
        range: HourRange,
    ) -> Result<Vec<PricePoint>, AppError> {
        let mut buckets: BTreeMap<DateTime<Utc>, Decimal> = BTreeMap::new();
        for close in self.asset_closes(asset)? {
            if range.contains(close.hour_start) {
                buckets.insert(interval.bucket_start(close.hour_start), close.close);
            }
        }
        Ok(buckets
            .into_iter()
            .map(|(bucket_start, close)| PricePoint {
                bucket_start,
                close,
            })
            .collect())
    }
}

#[derive(Debug, Default)]
pub struct InMemorySettingsStore {
    settings: Mutex<Settings>,
}

impl SettingsStore for InMemorySettingsStore {
    async fn load_settings(&self) -> Result<Settings, AppError> {
        self.settings
            .lock()
            .map(|settings| settings.clone())
            .map_err(|error| AppError::Store(error.to_string()))
    }

    async fn save_settings(&self, settings: &Settings) -> Result<(), AppError> {
        settings.validate()?;
        let mut stored = self
            .settings
            .lock()
            .map_err(|error| AppError::Store(error.to_string()))?;
        *stored = settings.clone();
        Ok(())
    }
}

#[derive(Debug, Default)]
pub struct InMemoryCategoryStore {
    categories: Mutex<BTreeMap<String, StoredCategory>>,
}

impl InMemoryCategoryStore {
    fn locked(&self) -> Result<MutexGuard<'_, BTreeMap<String, StoredCategory>>, AppError> {
        self.categories
            .lock()
            .map_err(|error| AppError::Store(error.to_string()))
    }
}

impl CategoryStore for InMemoryCategoryStore {
    async fn load_categories(&self) -> Result<BTreeMap<String, StoredCategory>, AppError> {
        Ok(self.locked()?.clone())
    }

    async fn save_category(
        &self,
        asset: &str,
        category: AssetCategory,
        origin: CategoryOrigin,
        fetched_at: DateTime<Utc>,
    ) -> Result<(), AppError> {
        validate_asset_symbol(asset)?;
        self.locked()?.insert(
            asset.to_string(),
            StoredCategory {
                fetched: Some(FetchedCategory {
                    category,
                    fetched_at,
                    origin,
                }),
                attempted_at: fetched_at,
            },
        );
        Ok(())
    }

    async fn record_failed_attempt(
        &self,
        asset: &str,
        attempted_at: DateTime<Utc>,
    ) -> Result<(), AppError> {
        validate_asset_symbol(asset)?;
        self.locked()?
            .entry(asset.to_string())
            .and_modify(|stored| stored.attempted_at = attempted_at)
            .or_insert(StoredCategory {
                fetched: None,
                attempted_at,
            });
        Ok(())
    }
}

#[derive(Debug, Default)]
pub struct InMemoryLlmStore {
    calls: Mutex<Vec<LlmCall>>,
    cache: Mutex<BTreeMap<Hash, CachedAnswer>>,
}

impl InMemoryLlmStore {
    pub fn calls(&self) -> Result<Vec<LlmCall>, AppError> {
        Ok(self.calls.lock().map_err(poisoned)?.clone())
    }

    pub fn cached(&self) -> Result<Vec<CachedAnswer>, AppError> {
        Ok(self
            .cache
            .lock()
            .map_err(poisoned)?
            .values()
            .cloned()
            .collect())
    }
}

impl LlmCallStore for InMemoryLlmStore {
    async fn insert_call(&self, call: &LlmCall) -> Result<(), AppError> {
        self.calls.lock().map_err(poisoned)?.push(call.clone());
        Ok(())
    }

    async fn telemetry(&self, since: DateTime<Utc>) -> Result<LlmTelemetry, AppError> {
        let calls = self.calls.lock().map_err(poisoned)?;
        let window: Vec<&LlmCall> = calls
            .iter()
            .filter(|call| call.created_at >= since)
            .collect();
        let count = |wanted: fn(&LlmCall) -> bool| {
            u64::try_from(window.iter().filter(|call| wanted(call)).count()).unwrap_or(u64::MAX)
        };
        let latencies: Vec<u64> = window
            .iter()
            .filter_map(|call| call.latency_ms.map(u64::from))
            .collect();
        let latency_count = u64::try_from(latencies.len()).unwrap_or(u64::MAX);
        Ok(LlmTelemetry {
            total_calls: count(|_| true),
            cache_hits: count(|call| call.cache_hit),
            rate_limited_calls: count(|call| call.status == LlmCallStatus::RateLimited),
            error_calls: count(|call| call.status == LlmCallStatus::Error),
            total_input_tokens: window
                .iter()
                .filter_map(|call| call.input_tokens.map(u64::from))
                .sum(),
            total_output_tokens: window
                .iter()
                .filter_map(|call| call.output_tokens.map(u64::from))
                .sum(),
            avg_latency_ms: latencies
                .iter()
                .sum::<u64>()
                .checked_div(latency_count)
                .and_then(|average| u32::try_from(average).ok()),
        })
    }
}

impl LlmCacheStore for InMemoryLlmStore {
    async fn get_cached(&self, key: &Hash) -> Result<Option<CachedAnswer>, AppError> {
        Ok(self.cache.lock().map_err(poisoned)?.get(key).cloned())
    }

    async fn put_cached(&self, answer: &CachedAnswer) -> Result<(), AppError> {
        self.cache
            .lock()
            .map_err(poisoned)?
            .insert(answer.key, answer.clone());
        Ok(())
    }

    async fn clear_cache(&self) -> Result<u64, AppError> {
        let mut cache = self.cache.lock().map_err(poisoned)?;
        let cleared = u64::try_from(cache.len()).unwrap_or(u64::MAX);
        cache.clear();
        Ok(cleared)
    }
}
