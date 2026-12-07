use chrono::{DateTime, SubsecRound, Utc};
use ledger_core::{replay, validate_draft_fields, Event, EventType, LedgerError, LedgerState};
use ledger_hash::{
    canonical_payload_for_version, chain_hash, leaf_hash, Hash, CURRENT_HASH_VERSION, GENESIS_HASH,
};
use rust_decimal::Decimal;
use uuid::Uuid;

use crate::market::validate_asset_symbol;
use crate::{
    AppError, Clock, DraftRejection, EventDraft, EventFilter, EventPage, EventPreview, EventView,
    LedgerReader, LedgerStore, LedgerSummary, PageRequest, PositionView, SaltSource, StoredEvent,
    MANUAL_SOURCE,
};

pub(crate) const STORED_TIMESTAMP_SUBSECOND_DIGITS: u16 = 6;

pub(crate) fn ledger_events(stored_events: &[StoredEvent]) -> Vec<Event> {
    stored_events
        .iter()
        .map(|stored_event| stored_event.event.clone())
        .collect()
}

pub(crate) fn event_count(length: usize) -> u64 {
    u64::try_from(length).unwrap_or(u64::MAX)
}

pub(crate) fn sequence_number(position: usize) -> u64 {
    event_count(position).saturating_add(1)
}

fn rejected(reason: impl Into<DraftRejection>) -> AppError {
    AppError::Rejected(reason.into())
}

struct AdmittedDraft {
    event: Event,
    payload: Vec<u8>,
    state_before: LedgerState,
    state_after: LedgerState,
}

fn validate_swap_symbols(event: &Event) -> Result<(), AppError> {
    for symbol in [event.asset.as_deref(), event.to_asset.as_deref()]
        .into_iter()
        .flatten()
    {
        validate_asset_symbol(symbol).map_err(|error| {
            rejected(LedgerError::InvalidEvent {
                seq: event.seq,
                reason: error.to_string(),
            })
        })?;
    }
    Ok(())
}

fn admit_draft(
    stored_events: &[StoredEvent],
    clock: &impl Clock,
    draft: EventDraft,
    event_id: Uuid,
) -> Result<AdmittedDraft, AppError> {
    let state_before = verify_chain(stored_events)?;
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
        occurred_at: Some(
            draft
                .occurred_at
                .trunc_subsecs(STORED_TIMESTAMP_SUBSECOND_DIGITS),
        ),
        recorded_at: Some(clock.now().trunc_subsecs(STORED_TIMESTAMP_SUBSECOND_DIGITS)),
        source: Some(draft.source),
        to_asset: draft.to_asset,
        to_quantity: draft.to_quantity,
    };

    validate_draft_fields(&event).map_err(rejected)?;
    let mut events_after_append = ledger_events(stored_events);
    events_after_append.push(event.clone());
    let state_after = replay(&events_after_append).map_err(rejected)?;
    if event.event_type == EventType::Swap {
        validate_swap_symbols(&event)?;
    }
    let payload = canonical_payload_for_version(&event, CURRENT_HASH_VERSION).map_err(rejected)?;
    Ok(AdmittedDraft {
        event,
        payload,
        state_before,
        state_after,
    })
}

fn reversal_draft(
    target_seq: u64,
    note: String,
    occurred_at: DateTime<Utc>,
    source: String,
) -> EventDraft {
    EventDraft {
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
        to_asset: None,
        to_quantity: None,
    }
}

pub async fn record_event(
    store: &impl LedgerStore,
    clock: &impl Clock,
    salt_source: &impl SaltSource,
    draft: EventDraft,
) -> Result<StoredEvent, AppError> {
    let salt = salt_source.next_salt()?;
    let event_id = Uuid::new_v4();

    store
        .append_with(move |stored_events| {
            let admitted = admit_draft(stored_events, clock, draft, event_id)?;
            let previous_chain_hash = stored_events
                .last()
                .map_or(GENESIS_HASH, |previous_event| previous_event.chain_hash);
            let event_leaf_hash = leaf_hash(&salt, &admitted.payload);
            Ok(StoredEvent {
                event: admitted.event,
                salt,
                leaf_hash: event_leaf_hash,
                chain_hash: chain_hash(&previous_chain_hash, &event_leaf_hash),
                hash_version: CURRENT_HASH_VERSION,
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
    let draft = reversal_draft(target_seq, note, occurred_at, source);
    record_event(store, clock, salt_source, draft).await
}

pub async fn preview_event(
    store: &impl LedgerStore,
    clock: &impl Clock,
    draft: EventDraft,
) -> Result<EventPreview, AppError> {
    let stored_events = store.load_all().await?;
    let admitted = admit_draft(&stored_events, clock, draft, Uuid::new_v4())?;
    Ok(EventPreview {
        before: summarize(
            &admitted.state_before,
            event_count(stored_events.len()),
            chain_head(&stored_events),
        ),
        after: summarize(
            &admitted.state_after,
            event_count(stored_events.len()).saturating_add(1),
            None,
        ),
    })
}

pub async fn preview_reversal(
    store: &impl LedgerStore,
    clock: &impl Clock,
    target_seq: u64,
    note: String,
) -> Result<EventPreview, AppError> {
    let draft = reversal_draft(target_seq, note, clock.now(), MANUAL_SOURCE.to_string());
    preview_event(store, clock, draft).await
}

pub async fn current_state(store: &impl LedgerStore) -> Result<LedgerState, AppError> {
    Ok(store.projection().await?.state.clone())
}

pub async fn ledger_summary(store: &impl LedgerStore) -> Result<LedgerSummary, AppError> {
    let projection = store.projection().await?;
    Ok(summarize(
        &projection.state,
        projection.event_count,
        projection.head.map(|head| (head.seq, head.chain_hash)),
    ))
}

pub(crate) fn summarize(
    state: &LedgerState,
    event_count: u64,
    head: Option<(u64, Hash)>,
) -> LedgerSummary {
    LedgerSummary {
        cash: state.cash,
        capital: state.capital,
        realized_pnl: state.realized_pnl,
        positions: state
            .positions
            .iter()
            .map(|(asset, position)| PositionView::from_position(asset, position))
            .collect(),
        event_count,
        head,
    }
}

pub(crate) fn chain_head(stored_events: &[StoredEvent]) -> Option<(u64, Hash)> {
    stored_events
        .last()
        .map(|head_event| (head_event.event.seq, head_event.chain_hash))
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

pub async fn verify_history(store: &impl LedgerStore) -> Result<Option<(u64, Hash)>, AppError> {
    verify_stored_events(&store.load_all().await?)
}

pub fn verify_stored_events(
    stored_events: &[StoredEvent],
) -> Result<Option<(u64, Hash)>, AppError> {
    verify_chain(stored_events)?;
    Ok(chain_head(stored_events))
}

pub(crate) fn verify_chain(stored_events: &[StoredEvent]) -> Result<LedgerState, AppError> {
    verify_links(stored_events)?;
    Ok(replay(&ledger_events(stored_events))?)
}

pub(crate) fn verify_links(stored_events: &[StoredEvent]) -> Result<(), AppError> {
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

        let payload =
            canonical_payload_for_version(&stored_event.event, stored_event.hash_version)?;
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

    Ok(())
}
