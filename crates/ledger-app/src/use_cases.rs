use chrono::{DateTime, SubsecRound, Utc};
use ledger_core::{replay, Event, EventType, LedgerState};
use ledger_hash::{canonical_payload, chain_hash, leaf_hash, Hash, GENESIS_HASH};
use rust_decimal::Decimal;
use uuid::Uuid;

use crate::{
    AppError, Clock, EventDraft, EventFilter, EventPage, EventView, LedgerReader, LedgerStore,
    LedgerSummary, PageRequest, PositionView, SaltSource, StoredEvent,
};

const STORED_TIMESTAMP_SUBSECOND_DIGITS: u16 = 6;

fn ledger_events(stored_events: &[StoredEvent]) -> Vec<Event> {
    stored_events
        .iter()
        .map(|stored_event| stored_event.event.clone())
        .collect()
}

fn sequence_number(position: usize) -> u64 {
    u64::try_from(position)
        .unwrap_or(u64::MAX)
        .saturating_add(1)
}

pub async fn record_event(
    store: &impl LedgerStore,
    clock: &impl Clock,
    salt_source: &impl SaltSource,
    draft: EventDraft,
) -> Result<StoredEvent, AppError> {
    let salt = salt_source.next_salt()?;
    let event_id = Uuid::new_v4();
    let occurred_at = draft
        .occurred_at
        .trunc_subsecs(STORED_TIMESTAMP_SUBSECOND_DIGITS);

    store
        .append_with(move |stored_events| {
            let recorded_at = clock.now().trunc_subsecs(STORED_TIMESTAMP_SUBSECOND_DIGITS);
            let event = Event {
                seq: sequence_number(stored_events.len()),
                event_type: draft.event_type,
                asset: draft.asset,
                quantity: draft.quantity,
                price_usd: draft.price_usd,
                amount_usd: draft.amount_usd,
                fee_usd: draft.fee_usd,
                note: draft.note,
                reverses_seq: draft.reverses_seq,
                event_id: Some(event_id),
                occurred_at: Some(occurred_at),
                recorded_at: Some(recorded_at),
                source: Some(draft.source),
            };

            let mut events_after_append = ledger_events(stored_events);
            events_after_append.push(event.clone());
            replay(&events_after_append)?;

            let previous_chain_hash = stored_events
                .last()
                .map_or(GENESIS_HASH, |previous_event| previous_event.chain_hash);
            let payload = canonical_payload(&event)?;
            let event_leaf_hash = leaf_hash(&salt, &payload);
            Ok(StoredEvent {
                event,
                salt,
                leaf_hash: event_leaf_hash,
                chain_hash: chain_hash(&previous_chain_hash, &event_leaf_hash),
            })
        })
        .await
}

pub async fn reverse_event(
    store: &impl LedgerStore,
    clock: &impl Clock,
    salt_source: &impl SaltSource,
    target_seq: u64,
    note: String,
    occurred_at: DateTime<Utc>,
    source: String,
) -> Result<StoredEvent, AppError> {
    let reversal_draft = EventDraft {
        event_type: EventType::Reversal,
        asset: None,
        quantity: None,
        price_usd: None,
        amount_usd: Decimal::ZERO,
        fee_usd: Decimal::ZERO,
        note: Some(note),
        reverses_seq: Some(target_seq),
        occurred_at,
        source,
    };
    record_event(store, clock, salt_source, reversal_draft).await
}

pub async fn current_state(store: &impl LedgerStore) -> Result<LedgerState, AppError> {
    let stored_events = store.load_all().await?;
    Ok(replay(&ledger_events(&stored_events))?)
}

pub async fn ledger_summary(store: &impl LedgerStore) -> Result<LedgerSummary, AppError> {
    let stored_events = store.load_all().await?;
    let state = replay(&ledger_events(&stored_events))?;
    Ok(LedgerSummary {
        cash: state.cash,
        capital: state.capital,
        realized_pnl: state.realized_pnl,
        positions: state
            .positions
            .iter()
            .map(|(asset, position)| PositionView::from_position(asset, position))
            .collect(),
        event_count: u64::try_from(stored_events.len()).unwrap_or(u64::MAX),
        head: stored_events
            .last()
            .map(|head_event| (head_event.event.seq, head_event.chain_hash)),
    })
}

pub async fn list_events(
    reader: &impl LedgerReader,
    filter: &EventFilter,
    page: PageRequest,
) -> Result<EventPage, AppError> {
    reader.query_events(filter, page).await
}

pub async fn event_detail(reader: &impl LedgerReader, seq: u64) -> Result<EventView, AppError> {
    reader
        .find_event(seq)
        .await?
        .ok_or(AppError::NotFound { seq })
}

pub async fn health(reader: &impl LedgerReader) -> Result<(), AppError> {
    reader.ping().await
}

pub async fn verify_history(store: &impl LedgerStore) -> Result<Option<Hash>, AppError> {
    let stored_events = store.load_all().await?;
    let mut previous_chain_hash = GENESIS_HASH;

    for (position, stored_event) in stored_events.iter().enumerate() {
        let seq = stored_event.event.seq;
        let expected_seq = sequence_number(position);
        if seq != expected_seq {
            return Err(AppError::Tampered {
                seq,
                reason: format!("urutan seq bolong, seharusnya #{expected_seq}"),
            });
        }

        let payload = canonical_payload(&stored_event.event)?;
        if leaf_hash(&stored_event.salt, &payload) != stored_event.leaf_hash {
            return Err(AppError::Tampered {
                seq,
                reason: "leaf hash tidak cocok dengan isi event".to_string(),
            });
        }
        if chain_hash(&previous_chain_hash, &stored_event.leaf_hash) != stored_event.chain_hash {
            return Err(AppError::Tampered {
                seq,
                reason: "chain hash tidak cocok dengan event sebelumnya".to_string(),
            });
        }
        previous_chain_hash = stored_event.chain_hash;
    }

    replay(&ledger_events(&stored_events))?;
    Ok(stored_events.last().map(|head_event| head_event.chain_hash))
}
