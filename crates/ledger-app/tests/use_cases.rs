use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Mutex;

use chrono::{DateTime, Duration, TimeZone, Utc};
use ledger_app::{
    current_state, record_event, reverse_event, verify_history, AppError, Clock, DraftRejection,
    EventDraft, LedgerStore, SaltSource, StoredEvent,
};
use ledger_core::{Event, EventType, LedgerError, LedgerState, Position};
use ledger_hash::{canonical_payload, chain_hash, leaf_hash, Hash, HashError, GENESIS_HASH};
use rust_decimal::Decimal;
use uuid::Uuid;

#[derive(Default)]
struct InMemoryStore {
    stored_events: Mutex<Vec<StoredEvent>>,
}

impl InMemoryStore {
    fn snapshot(&self) -> Vec<StoredEvent> {
        self.stored_events
            .lock()
            .unwrap_or_else(|error| panic!("kunci store rusak: {error}"))
            .clone()
    }

    fn overwrite_note(&self, seq: u64, note: &str) {
        let mut stored_events = self
            .stored_events
            .lock()
            .unwrap_or_else(|error| panic!("kunci store rusak: {error}"));
        let target_event = stored_events
            .iter_mut()
            .find(|stored_event| stored_event.event.seq == seq)
            .unwrap_or_else(|| panic!("event #{seq} tidak ada"));
        target_event.event.note = Some(note.to_string());
    }
}

impl LedgerStore for InMemoryStore {
    async fn load_all(&self) -> Result<Vec<StoredEvent>, AppError> {
        Ok(self.snapshot())
    }

    async fn append_with<F>(&self, build_next: F) -> Result<StoredEvent, AppError>
    where
        F: FnOnce(&[StoredEvent]) -> Result<StoredEvent, AppError> + Send,
    {
        let mut stored_events = self
            .stored_events
            .lock()
            .map_err(|error| AppError::Store(error.to_string()))?;
        let next_event = build_next(&stored_events)?;
        stored_events.push(next_event.clone());
        Ok(next_event)
    }
}

struct FixedClock {
    now: DateTime<Utc>,
}

impl Clock for FixedClock {
    fn now(&self) -> DateTime<Utc> {
        self.now
    }
}

#[derive(Default)]
struct CounterSaltSource {
    counter: AtomicU8,
}

impl SaltSource for CounterSaltSource {
    fn next_salt(&self) -> Result<Hash, AppError> {
        let next_value = self.counter.fetch_add(1, Ordering::SeqCst).wrapping_add(1);
        Ok([next_value; 32])
    }
}

fn base_time() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 1, 2, 3, 4, 5)
        .single()
        .unwrap_or_else(|| panic!("waktu dasar tidak sah"))
}

fn fixed_clock() -> FixedClock {
    FixedClock {
        now: base_time() + Duration::hours(1),
    }
}

fn cash_draft(event_type: EventType, amount_usd: i64) -> EventDraft {
    EventDraft {
        event_type,
        asset: None,
        quantity: None,
        price_usd: None,
        amount_usd: Decimal::from(amount_usd),
        fee_usd: Decimal::ZERO,
        note: None,
        reverses_seq: None,
        occurred_at: base_time(),
        source: "manual".to_string(),
    }
}

fn buy_draft(asset: &str, quantity: i64, price_usd: i64, fee_usd: i64) -> EventDraft {
    EventDraft {
        event_type: EventType::Buy,
        asset: Some(asset.to_string()),
        quantity: Some(Decimal::from(quantity)),
        price_usd: Some(Decimal::from(price_usd)),
        amount_usd: Decimal::from(quantity * price_usd),
        fee_usd: Decimal::from(fee_usd),
        note: None,
        reverses_seq: None,
        occurred_at: base_time(),
        source: "manual".to_string(),
    }
}

#[tokio::test]
async fn deposit_then_buy_is_stored_chained_and_replayed() {
    let store = InMemoryStore::default();
    let clock = fixed_clock();
    let salt_source = CounterSaltSource::default();

    record_event(
        &store,
        &clock,
        &salt_source,
        cash_draft(EventType::Deposit, 1000),
    )
    .await
    .unwrap();
    record_event(&store, &clock, &salt_source, buy_draft("ABC", 2, 150, 1))
        .await
        .unwrap();

    let stored_events = store.snapshot();
    let stored_seqs: Vec<u64> = stored_events
        .iter()
        .map(|stored_event| stored_event.event.seq)
        .collect();
    assert_eq!(stored_seqs, vec![1, 2]);

    let first_event = &stored_events[0];
    let first_leaf_hash = leaf_hash(
        &first_event.salt,
        &canonical_payload(&first_event.event).unwrap(),
    );
    assert_eq!(first_event.leaf_hash, first_leaf_hash);
    assert_eq!(
        first_event.chain_hash,
        chain_hash(&GENESIS_HASH, &first_leaf_hash)
    );
    assert_eq!(
        stored_events[1].chain_hash,
        chain_hash(&first_event.chain_hash, &stored_events[1].leaf_hash)
    );

    let expected_state = LedgerState {
        cash: Decimal::from(699),
        capital: Decimal::from(1000),
        realized_pnl: Decimal::from(-1),
        positions: BTreeMap::from([(
            "ABC".to_string(),
            Position {
                quantity: Decimal::from(2),
                cost: Decimal::from(300),
            },
        )]),
    };
    assert_eq!(current_state(&store).await.unwrap(), expected_state);
}

#[tokio::test]
async fn invalid_event_is_rejected_and_nothing_is_stored() {
    let store = InMemoryStore::default();
    let clock = fixed_clock();
    let salt_source = CounterSaltSource::default();

    record_event(
        &store,
        &clock,
        &salt_source,
        cash_draft(EventType::Deposit, 100),
    )
    .await
    .unwrap();
    let rejection = record_event(
        &store,
        &clock,
        &salt_source,
        cash_draft(EventType::Withdraw, 500),
    )
    .await;

    assert!(matches!(
        rejection,
        Err(AppError::Rejected(DraftRejection::Rule(
            LedgerError::NegativeCash { seq: 2, .. }
        )))
    ));
    assert_eq!(store.snapshot().len(), 1);
}

#[tokio::test]
async fn reversing_a_buy_restores_the_state_without_it() {
    let store = InMemoryStore::default();
    let clock = fixed_clock();
    let salt_source = CounterSaltSource::default();

    record_event(
        &store,
        &clock,
        &salt_source,
        cash_draft(EventType::Deposit, 1000),
    )
    .await
    .unwrap();
    let state_before_buy = current_state(&store).await.unwrap();
    record_event(&store, &clock, &salt_source, buy_draft("ABC", 2, 150, 1))
        .await
        .unwrap();

    let reversal = reverse_event(
        &store,
        &clock,
        &salt_source,
        2,
        "salah input".to_string(),
        base_time(),
        "manual".to_string(),
    )
    .await
    .unwrap();

    assert_eq!(reversal.event.seq, 3);
    assert_eq!(reversal.event.reverses_seq, Some(2));
    assert_eq!(reversal.event.amount_usd, Decimal::ZERO);
    assert_eq!(current_state(&store).await.unwrap(), state_before_buy);
}

#[tokio::test]
async fn verify_history_returns_head_and_detects_tampering() {
    let store = InMemoryStore::default();
    let clock = fixed_clock();
    let salt_source = CounterSaltSource::default();

    assert_eq!(verify_history(&store).await.unwrap(), None);

    record_event(
        &store,
        &clock,
        &salt_source,
        cash_draft(EventType::Deposit, 1000),
    )
    .await
    .unwrap();
    let head_event = record_event(&store, &clock, &salt_source, buy_draft("ABC", 2, 150, 1))
        .await
        .unwrap();
    assert_eq!(
        verify_history(&store).await.unwrap(),
        Some((2, head_event.chain_hash))
    );

    store.overwrite_note(1, "diubah diam-diam");
    assert!(matches!(
        verify_history(&store).await,
        Err(AppError::Tampered { seq: 1, .. })
    ));
}

#[tokio::test]
async fn timestamps_are_stored_truncated_to_microseconds() {
    let store = InMemoryStore::default();
    let nanosecond_offset = Duration::nanoseconds(123_456_789);
    let microsecond_offset = Duration::microseconds(123_456);
    let clock = FixedClock {
        now: base_time() + Duration::hours(1) + nanosecond_offset,
    };
    let salt_source = CounterSaltSource::default();
    let mut deposit = cash_draft(EventType::Deposit, 1000);
    deposit.occurred_at = base_time() + nanosecond_offset;

    let stored_event = record_event(&store, &clock, &salt_source, deposit)
        .await
        .unwrap();

    assert_eq!(
        stored_event.event.occurred_at,
        Some(base_time() + microsecond_offset)
    );
    assert_eq!(
        stored_event.event.recorded_at,
        Some(base_time() + Duration::hours(1) + microsecond_offset)
    );
}

#[tokio::test]
async fn record_event_refuses_to_append_onto_a_tampered_history() {
    let store = InMemoryStore::default();
    let clock = fixed_clock();
    let salt_source = CounterSaltSource::default();
    record_event(
        &store,
        &clock,
        &salt_source,
        cash_draft(EventType::Deposit, 1000),
    )
    .await
    .unwrap();
    record_event(&store, &clock, &salt_source, buy_draft("ABC", 2, 150, 1))
        .await
        .unwrap();
    store.overwrite_note(1, "diubah diam-diam");
    let tampered_snapshot = store.snapshot();

    let appended = record_event(
        &store,
        &clock,
        &salt_source,
        cash_draft(EventType::Deposit, 50),
    )
    .await;
    assert!(
        matches!(appended, Err(AppError::Tampered { seq: 1, .. })),
        "{appended:?}"
    );

    let reversed = reverse_event(
        &store,
        &clock,
        &salt_source,
        2,
        "salah input".to_string(),
        base_time(),
        "manual".to_string(),
    )
    .await;
    assert!(
        matches!(reversed, Err(AppError::Tampered { seq: 1, .. })),
        "{reversed:?}"
    );
    assert_eq!(store.snapshot(), tampered_snapshot);
}

#[tokio::test]
async fn record_event_reports_amount_overflow_instead_of_panicking() {
    let store = InMemoryStore::default();
    let clock = fixed_clock();
    let salt_source = CounterSaltSource::default();
    let maximal_deposit = EventDraft {
        amount_usd: Decimal::MAX,
        ..cash_draft(EventType::Deposit, 1)
    };
    let unhashable = record_event(&store, &clock, &salt_source, maximal_deposit).await;
    assert!(
        matches!(
            unhashable,
            Err(AppError::Rejected(DraftRejection::Format(
                HashError::InvalidDecimal {
                    seq: 1,
                    field: "amount_usd",
                    ..
                }
            )))
        ),
        "{unhashable:?}"
    );
    record_event(
        &store,
        &clock,
        &salt_source,
        cash_draft(EventType::Deposit, 10),
    )
    .await
    .unwrap();

    let overflowing_fee = EventDraft {
        fee_usd: Decimal::MAX,
        ..buy_draft("ABC", 1, 1, 0)
    };
    let overflowing = record_event(&store, &clock, &salt_source, overflowing_fee).await;

    assert!(
        matches!(
            overflowing,
            Err(AppError::Rejected(DraftRejection::Rule(
                LedgerError::AmountOverflow { seq: 2 }
            )))
        ),
        "{overflowing:?}"
    );
    assert_eq!(store.snapshot().len(), 1);
    record_event(
        &store,
        &clock,
        &salt_source,
        cash_draft(EventType::Deposit, 5),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn stored_unused_fields_still_verify_while_new_drafts_with_them_are_rejected() {
    let store = InMemoryStore::default();
    let clock = fixed_clock();
    let salt_source = CounterSaltSource::default();
    let legacy_deposit = Event {
        seq: 1,
        event_type: EventType::Deposit,
        asset: Some("USDT".to_string()),
        quantity: Some(Decimal::from(1000)),
        price_usd: Some(Decimal::ONE),
        amount_usd: Decimal::from(1000),
        fee_usd: Decimal::from(2),
        note: None,
        reverses_seq: None,
        event_id: Some(Uuid::new_v4()),
        occurred_at: Some(base_time()),
        recorded_at: Some(base_time()),
        source: Some("legacy".to_string()),
    };
    store
        .append_with(|_| {
            let salt = [9; 32];
            let leaf = leaf_hash(&salt, &canonical_payload(&legacy_deposit)?);
            Ok(StoredEvent {
                event: legacy_deposit.clone(),
                salt,
                leaf_hash: leaf,
                chain_hash: chain_hash(&GENESIS_HASH, &leaf),
            })
        })
        .await
        .unwrap();

    assert_eq!(
        verify_history(&store).await.unwrap().map(|(seq, _)| seq),
        Some(1)
    );
    assert_eq!(
        current_state(&store).await.unwrap().cash,
        Decimal::from(1000)
    );

    let drafts_with_unused_fields = [
        EventDraft {
            asset: Some("USDT".to_string()),
            ..cash_draft(EventType::Deposit, 10)
        },
        EventDraft {
            fee_usd: Decimal::ONE,
            ..cash_draft(EventType::Withdraw, 10)
        },
    ];
    for draft in drafts_with_unused_fields {
        let rejected = record_event(&store, &clock, &salt_source, draft).await;
        assert!(
            matches!(
                rejected,
                Err(AppError::Rejected(DraftRejection::Rule(
                    LedgerError::InvalidEvent { seq: 2, .. }
                )))
            ),
            "{rejected:?}"
        );
    }
    let reversal_with_fee = EventDraft {
        event_type: EventType::Reversal,
        fee_usd: Decimal::ONE,
        note: Some("salah input".to_string()),
        reverses_seq: Some(1),
        amount_usd: Decimal::ZERO,
        ..cash_draft(EventType::Reversal, 0)
    };
    let rejected = record_event(&store, &clock, &salt_source, reversal_with_fee).await;
    assert!(
        matches!(
            rejected,
            Err(AppError::Rejected(DraftRejection::Rule(
                LedgerError::InvalidEvent { seq: 2, .. }
            )))
        ),
        "{rejected:?}"
    );
    assert_eq!(store.snapshot().len(), 1);

    record_event(
        &store,
        &clock,
        &salt_source,
        cash_draft(EventType::Deposit, 10),
    )
    .await
    .unwrap();
    assert_eq!(
        verify_history(&store).await.unwrap().map(|(seq, _)| seq),
        Some(2)
    );
}

#[tokio::test]
async fn reversal_draft_must_have_zero_amount() {
    let store = InMemoryStore::default();
    let clock = fixed_clock();
    let salt_source = CounterSaltSource::default();
    record_event(
        &store,
        &clock,
        &salt_source,
        cash_draft(EventType::Deposit, 10),
    )
    .await
    .unwrap();
    let reversal_with_amount = EventDraft {
        event_type: EventType::Reversal,
        note: Some("salah input".to_string()),
        reverses_seq: Some(1),
        amount_usd: Decimal::new(1, 9),
        ..cash_draft(EventType::Reversal, 0)
    };

    let rejected = record_event(&store, &clock, &salt_source, reversal_with_amount.clone()).await;

    assert!(
        matches!(
            rejected,
            Err(AppError::Rejected(DraftRejection::Rule(
                LedgerError::InvalidEvent { seq: 2, .. }
            )))
        ),
        "{rejected:?}"
    );
    assert_eq!(store.snapshot().len(), 1);

    let reversal = EventDraft {
        amount_usd: Decimal::ZERO,
        ..reversal_with_amount
    };
    record_event(&store, &clock, &salt_source, reversal)
        .await
        .unwrap();
    assert_eq!(current_state(&store).await.unwrap().cash, Decimal::ZERO);
}

#[tokio::test]
async fn stored_reversal_with_amount_still_replays_and_verifies() {
    let store = InMemoryStore::default();
    let legacy_event = |seq: u64, event_type: EventType, reverses_seq: Option<u64>| Event {
        seq,
        event_type,
        asset: None,
        quantity: None,
        price_usd: None,
        amount_usd: Decimal::from(7),
        fee_usd: Decimal::ZERO,
        note: Some("legacy".to_string()),
        reverses_seq,
        event_id: Some(Uuid::new_v4()),
        occurred_at: Some(base_time()),
        recorded_at: Some(base_time()),
        source: Some("legacy".to_string()),
    };
    for event in [
        legacy_event(1, EventType::Deposit, None),
        legacy_event(2, EventType::Reversal, Some(1)),
    ] {
        store
            .append_with(|stored_events| {
                let salt = [9; 32];
                let leaf = leaf_hash(&salt, &canonical_payload(&event)?);
                let previous = stored_events
                    .last()
                    .map_or(GENESIS_HASH, |stored_event| stored_event.chain_hash);
                Ok(StoredEvent {
                    event: event.clone(),
                    salt,
                    leaf_hash: leaf,
                    chain_hash: chain_hash(&previous, &leaf),
                })
            })
            .await
            .unwrap();
    }

    assert_eq!(
        verify_history(&store).await.unwrap().map(|(seq, _)| seq),
        Some(2)
    );
    assert_eq!(current_state(&store).await.unwrap().cash, Decimal::ZERO);
}
