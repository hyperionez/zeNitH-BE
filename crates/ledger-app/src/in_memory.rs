use std::sync::{Mutex, MutexGuard};

use ledger_core::Event;

use crate::{
    AppError, EventFilter, EventPage, EventView, LedgerReader, LedgerStore, PageRequest,
    StoredEvent,
};

#[derive(Debug, Default)]
pub struct InMemoryLedgerStore {
    stored_events: Mutex<Vec<StoredEvent>>,
}

impl InMemoryLedgerStore {
    fn locked(&self) -> Result<MutexGuard<'_, Vec<StoredEvent>>, AppError> {
        self.stored_events
            .lock()
            .map_err(|error| AppError::Store(error.to_string()))
    }
}

impl LedgerStore for InMemoryLedgerStore {
    async fn load_all(&self) -> Result<Vec<StoredEvent>, AppError> {
        Ok(self.locked()?.clone())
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
