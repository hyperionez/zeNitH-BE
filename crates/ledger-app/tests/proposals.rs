use std::str::FromStr;
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
use std::sync::Mutex;

use chrono::{DateTime, Duration, TimeZone, Utc};
use ledger_app::{
    approve_proposal_batch, count_pending_batches, create_proposals, ledger_summary,
    list_proposal_batches, normalize_draft, preview_proposal_batch, record_event,
    reject_proposal_batch, update_proposal_draft, verify_history, AppError, ApprovedProposalBatch,
    CachedLedgerStore, Clock, DraftInput, DraftRejection, EventDraft, InMemoryLedgerStore,
    LedgerHead, LedgerStore, PositionDelta, Proposal, ProposalBatchCursor, ProposalBatchPage,
    ProposalDraft, ProposalSource, ProposalStatus, ProposalStore, ProposalWarning,
    ProposalWarningCode, SaltSource, StoredEvent, SummaryDelta, WarningAmounts,
};
use ledger_core::{Event, EventType, LedgerError};
use ledger_hash::{
    canonical_payload, chain_hash, leaf_hash, Hash, CURRENT_HASH_VERSION, GENESIS_HASH,
};
use rust_decimal::Decimal;
use uuid::Uuid;

struct MovingClock(Mutex<DateTime<Utc>>);

impl MovingClock {
    fn starting() -> Self {
        Self(Mutex::new(start()))
    }

    fn advance(&self, minutes: i64) {
        let mut now = self.0.lock().unwrap_or_else(|error| panic!("{error:?}"));
        *now += Duration::minutes(minutes);
    }
}

impl Clock for MovingClock {
    fn now(&self) -> DateTime<Utc> {
        *self.0.lock().unwrap_or_else(|error| panic!("{error:?}"))
    }
}

#[derive(Default)]
struct CounterSalt(AtomicU8);

impl SaltSource for CounterSalt {
    fn next_salt(&self) -> Result<Hash, AppError> {
        Ok([self.0.fetch_add(1, Ordering::SeqCst).wrapping_add(1); 32])
    }
}

fn start() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 7, 1, 9, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("nilai kosong"))
}

fn decimal(text: &str) -> Decimal {
    Decimal::from_str(text).unwrap_or_else(|error| panic!("{error:?}"))
}

fn deposit(amount: &str) -> EventDraft {
    EventDraft {
        event_type: EventType::Deposit,
        asset: None,
        quantity: None,
        price_usd: None,
        amount_usd: decimal(amount),
        fee_usd: Decimal::ZERO,
        note: None,
        reverses_seq: None,
        occurred_at: start() - Duration::days(3),
        source: "manual".to_string(),
        to_asset: None,
        to_quantity: None,
    }
}

fn buy_draft(asset: &str, quantity: &str, price: &str) -> EventDraft {
    EventDraft {
        event_type: EventType::Buy,
        asset: Some(asset.to_string()),
        quantity: Some(decimal(quantity)),
        price_usd: Some(decimal(price)),
        amount_usd: decimal(quantity) * decimal(price),
        fee_usd: Decimal::ZERO,
        note: None,
        reverses_seq: None,
        occurred_at: start() - Duration::days(2),
        source: "manual".to_string(),
        to_asset: None,
        to_quantity: None,
    }
}

fn buy_input(asset: &str, quantity: &str, price: &str, amount: Option<&str>) -> DraftInput {
    DraftInput {
        event_type: EventType::Buy,
        asset: Some(asset.to_string()),
        quantity: Some(decimal(quantity)),
        price_usd: Some(decimal(price)),
        amount_usd: amount.map(decimal),
        fee_usd: None,
        note: Some("made-up buy".to_string()),
        reverses_seq: None,
        occurred_at: start() - Duration::hours(1),
        warnings: Vec::new(),
        to_asset: None,
        to_quantity: None,
    }
}

fn reversal_input(target_seq: u64) -> DraftInput {
    DraftInput {
        event_type: EventType::Reversal,
        asset: None,
        quantity: None,
        price_usd: None,
        amount_usd: Some(Decimal::ZERO),
        fee_usd: None,
        note: Some("wrong price".to_string()),
        reverses_seq: Some(target_seq),
        occurred_at: start() - Duration::hours(1),
        warnings: Vec::new(),
        to_asset: None,
        to_quantity: None,
    }
}

async fn funded_store(salts: &CounterSalt, clock: &MovingClock) -> InMemoryLedgerStore {
    let store = InMemoryLedgerStore::default();
    record_event(&store, clock, salts, deposit("1000"))
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    record_event(&store, clock, salts, buy_draft("ABC", "4", "200"))
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    store
}

#[tokio::test]
async fn create_proposals_recomputes_amount_and_warns_when_input_differs() {
    let clock = MovingClock::starting();
    let store = InMemoryLedgerStore::default();

    let created = create_proposals(
        &store,
        &clock,
        ProposalSource::Assistant,
        "rebalance idea",
        vec![
            buy_input("ABC", "0.5", "123.45", Some("70")),
            buy_input("XYZ", "2", "10", None),
            buy_input("QRS", "3", "7", Some("21")),
        ],
    )
    .await
    .unwrap();

    assert_eq!(created.proposals.len(), 3);
    let drafts: Vec<&ProposalDraft> = created
        .proposals
        .iter()
        .map(|proposal| &proposal.draft)
        .collect();
    assert_eq!(drafts[0].amount_usd, decimal("61.725"));
    assert_eq!(drafts[1].amount_usd, decimal("20"));
    assert_eq!(drafts[2].amount_usd, decimal("21"));
    assert_eq!(created.proposals[0].warnings.len(), 1);
    assert_eq!(
        created.proposals[0].warnings[0],
        ProposalWarning {
            code: ProposalWarningCode::AmountRecomputed,
            asset: None,
            amounts: Some(WarningAmounts {
                from: decimal("70"),
                to: decimal("61.725"),
            }),
            text: None,
        }
    );
    assert!(created.proposals[1].warnings.is_empty());
    assert!(created.proposals[2].warnings.is_empty());
    for (ord, proposal) in created.proposals.iter().enumerate() {
        assert_eq!(proposal.batch_id, created.batch_id);
        assert_eq!(proposal.batch_ord, u32::try_from(ord).unwrap());
        assert_eq!(proposal.status, ProposalStatus::Pending);
        assert_eq!(proposal.source, ProposalSource::Assistant);
        assert_eq!(proposal.draft.source, ProposalSource::Assistant);
        assert_eq!(proposal.rationale, "rebalance idea");
        assert_eq!(proposal.decided_at, None);
        assert_eq!(proposal.resulting_seq, None);
        assert_eq!(proposal.created_at, start());
    }
    assert_eq!(
        store.load_batch(created.batch_id).await.unwrap(),
        created.proposals
    );
    assert!(store.load_all().await.unwrap().is_empty());
}

#[tokio::test]
async fn create_proposals_rejects_any_invalid_draft_and_stores_nothing() {
    let clock = MovingClock::starting();
    let store = InMemoryLedgerStore::default();
    let mut missing_price = buy_input("XYZ", "1", "1", None);
    missing_price.price_usd = None;

    let rejected = create_proposals(
        &store,
        &clock,
        ProposalSource::ImportCsv,
        "import",
        vec![buy_input("ABC", "1", "2", None), missing_price],
    )
    .await;

    assert!(
        matches!(
            rejected,
            Err(AppError::ProposalRejected { batch_ord: 1, .. })
        ),
        "{rejected:?}"
    );
    assert_eq!(count_pending_batches(&store).await.unwrap(), 0);

    let blank = create_proposals(
        &store,
        &clock,
        ProposalSource::Mcp,
        "   ",
        vec![buy_input("ABC", "1", "2", None)],
    )
    .await;
    assert!(matches!(blank, Err(AppError::InvalidQuery(_))), "{blank:?}");
    let empty = create_proposals(
        &store,
        &clock,
        ProposalSource::ImportCsv,
        "empty",
        Vec::new(),
    )
    .await;
    assert!(matches!(empty, Err(AppError::InvalidQuery(_))), "{empty:?}");
}

#[tokio::test]
async fn create_proposals_strips_control_characters_from_notes() {
    let clock = MovingClock::starting();
    let store = InMemoryLedgerStore::default();
    let mut noisy = buy_input("ABC", "1", "2", None);
    noisy.note = Some("line\u{0}one\u{7}\ttwo\u{1b}[31m".to_string());

    let created = create_proposals(
        &store,
        &clock,
        ProposalSource::ImportCsv,
        "import",
        vec![noisy],
    )
    .await
    .unwrap();

    assert_eq!(
        created.proposals[0].draft.note.as_deref(),
        Some("lineone two[31m")
    );
}

#[tokio::test]
async fn pending_drafts_can_be_edited_with_a_recomputed_amount() {
    let clock = MovingClock::starting();
    let store = InMemoryLedgerStore::default();
    let created = create_proposals(
        &store,
        &clock,
        ProposalSource::Assistant,
        "idea",
        vec![buy_input("ABC", "1", "2", None)],
    )
    .await
    .unwrap();
    let id = created.proposals[0].id;
    clock.advance(5);

    let edited = update_proposal_draft(&store, &clock, id, buy_input("ABC", "3", "2.5", Some("9")))
        .await
        .unwrap();

    assert_eq!(edited.draft.quantity, Some(decimal("3")));
    assert_eq!(edited.draft.amount_usd, decimal("7.5"));
    assert_eq!(edited.draft.source, ProposalSource::Assistant);
    assert_eq!(edited.warnings.len(), 1);
    assert_eq!(edited.updated_at, start() + Duration::minutes(5));
    assert_eq!(edited.created_at, start());
    assert_eq!(edited.status, ProposalStatus::Pending);
    assert_eq!(store.load_proposal(id).await.unwrap(), Some(edited));

    let unknown = update_proposal_draft(
        &store,
        &clock,
        Uuid::new_v4(),
        buy_input("ABC", "1", "2", None),
    )
    .await;
    assert!(
        matches!(unknown, Err(AppError::ProposalNotFound { .. })),
        "{unknown:?}"
    );
}

#[tokio::test]
async fn decided_drafts_are_locked_for_editing() {
    let clock = MovingClock::starting();
    let salts = CounterSalt::default();
    let store = funded_store(&salts, &clock).await;
    let approved = create_proposals(
        &store,
        &clock,
        ProposalSource::Assistant,
        "approve me",
        vec![buy_input("ABC", "1", "2", None)],
    )
    .await
    .unwrap();
    let rejected = create_proposals(
        &store,
        &clock,
        ProposalSource::Assistant,
        "reject me",
        vec![buy_input("ABC", "1", "2", None)],
    )
    .await
    .unwrap();
    approve_proposal_batch(&store, &clock, &salts, approved.batch_id)
        .await
        .unwrap();
    reject_proposal_batch(&store, &clock, rejected.batch_id)
        .await
        .unwrap();

    for id in [approved.proposals[0].id, rejected.proposals[0].id] {
        let edit =
            update_proposal_draft(&store, &clock, id, buy_input("ABC", "9", "9", None)).await;
        assert!(
            matches!(edit, Err(AppError::ProposalConflict { .. })),
            "{edit:?}"
        );
    }
}

#[tokio::test]
async fn approving_a_reversal_and_replacement_appends_a_continuous_chain() {
    let clock = MovingClock::starting();
    let salts = CounterSalt::default();
    let store = funded_store(&salts, &clock).await;
    let created = create_proposals(
        &store,
        &clock,
        ProposalSource::Assistant,
        "fix the price of #2",
        vec![reversal_input(2), buy_input("ABC", "4", "240", None)],
    )
    .await
    .unwrap();
    clock.advance(10);

    let ApprovedProposalBatch {
        batch_id,
        events,
        proposals,
    } = approve_proposal_batch(&store, &clock, &salts, created.batch_id)
        .await
        .unwrap();

    assert_eq!(batch_id, created.batch_id);
    let seqs: Vec<u64> = events.iter().map(|stored| stored.event.seq).collect();
    assert_eq!(seqs, vec![3, 4]);
    let history = store.load_all().await.unwrap();
    assert_eq!(history.len(), 4);
    assert_eq!(history[2..], events[..]);
    assert_eq!(events[0].event.event_type, EventType::Reversal);
    assert_eq!(events[0].event.reverses_seq, Some(2));
    assert_eq!(events[1].event.amount_usd, decimal("960"));
    assert_eq!(
        events[1].event.source.as_deref(),
        Some("proposal:assistant")
    );
    assert_eq!(
        events[1].event.recorded_at,
        Some(start() + Duration::minutes(10))
    );
    assert_eq!(
        verify_history(&store).await.unwrap(),
        Some((4, events[1].chain_hash))
    );
    for (proposal, stored) in proposals.iter().zip(&events) {
        assert_eq!(proposal.status, ProposalStatus::Approved);
        assert_eq!(proposal.resulting_seq, Some(stored.event.seq));
        assert_eq!(proposal.decided_at, Some(start() + Duration::minutes(10)));
        assert_eq!(proposal.updated_at, start() + Duration::minutes(10));
    }
    assert_eq!(store.load_batch(batch_id).await.unwrap(), proposals);
    let summary = ledger_summary(&store).await.unwrap();
    assert_eq!(summary.cash, decimal("40"));

    let again = approve_proposal_batch(&store, &clock, &salts, batch_id).await;
    assert!(
        matches!(again, Err(AppError::ProposalConflict { .. })),
        "{again:?}"
    );
    assert_eq!(store.load_all().await.unwrap().len(), 4);
    let unknown = approve_proposal_batch(&store, &clock, &salts, Uuid::new_v4()).await;
    assert!(
        matches!(unknown, Err(AppError::ProposalNotFound { .. })),
        "{unknown:?}"
    );
}

#[tokio::test]
async fn a_failing_second_item_rolls_back_the_whole_batch() {
    let clock = MovingClock::starting();
    let salts = CounterSalt::default();
    let store = funded_store(&salts, &clock).await;
    let created = create_proposals(
        &store,
        &clock,
        ProposalSource::Assistant,
        "too expensive",
        vec![
            buy_input("XYZ", "1", "100", None),
            buy_input("XYZ", "1", "5000", None),
        ],
    )
    .await
    .unwrap();
    let head_before = store.head().await.unwrap();

    let failed = approve_proposal_batch(&store, &clock, &salts, created.batch_id).await;

    assert!(
        matches!(failed, Err(AppError::ProposalRejected { batch_ord: 1, .. })),
        "{failed:?}"
    );
    assert_eq!(store.head().await.unwrap(), head_before);
    assert_eq!(store.load_all().await.unwrap().len(), 2);
    for proposal in store.load_batch(created.batch_id).await.unwrap() {
        assert_eq!(proposal.status, ProposalStatus::Pending);
        assert_eq!(proposal.resulting_seq, None);
        assert_eq!(proposal.decided_at, None);
    }
}

#[tokio::test]
async fn rejecting_a_batch_decides_every_item_once() {
    let clock = MovingClock::starting();
    let store = InMemoryLedgerStore::default();
    let created = create_proposals(
        &store,
        &clock,
        ProposalSource::ImportCsv,
        "import",
        vec![
            buy_input("ABC", "1", "2", None),
            buy_input("XYZ", "1", "2", None),
        ],
    )
    .await
    .unwrap();
    clock.advance(1);

    let rejected = reject_proposal_batch(&store, &clock, created.batch_id)
        .await
        .unwrap();

    assert_eq!(rejected.len(), 2);
    for proposal in &rejected {
        assert_eq!(proposal.status, ProposalStatus::Rejected);
        assert_eq!(proposal.decided_at, Some(start() + Duration::minutes(1)));
        assert_eq!(proposal.resulting_seq, None);
    }
    let again = reject_proposal_batch(&store, &clock, created.batch_id).await;
    assert!(
        matches!(again, Err(AppError::ProposalConflict { .. })),
        "{again:?}"
    );
    let pending = list_proposal_batches(&store, Some(ProposalStatus::Pending), 50, None)
        .await
        .unwrap();
    assert!(pending.batches.is_empty());
    assert_eq!(count_pending_batches(&store).await.unwrap(), 0);
    let decided = list_proposal_batches(&store, Some(ProposalStatus::Rejected), 50, None)
        .await
        .unwrap();
    assert_eq!(decided.batches.len(), 1);
    assert_eq!(decided.batches[0].items, rejected);
    assert_eq!(decided.batches[0].status, ProposalStatus::Rejected);
    assert_eq!(
        decided.batches[0].decided_at,
        Some(start() + Duration::minutes(1))
    );
}

#[tokio::test]
async fn preview_replays_the_batch_on_the_current_head() {
    let clock = MovingClock::starting();
    let salts = CounterSalt::default();
    let store = funded_store(&salts, &clock).await;
    let valid = create_proposals(
        &store,
        &clock,
        ProposalSource::Assistant,
        "valid",
        vec![reversal_input(2), buy_input("ABC", "4", "240", None)],
    )
    .await
    .unwrap();
    let invalid = create_proposals(
        &store,
        &clock,
        ProposalSource::Assistant,
        "invalid",
        vec![
            buy_input("XYZ", "1", "100", None),
            buy_input("XYZ", "1", "5000", None),
        ],
    )
    .await
    .unwrap();

    let good = preview_proposal_batch(&store, &store, &clock, valid.batch_id)
        .await
        .unwrap();
    assert!(good.valid);
    assert!(good.item_errors.is_empty());
    assert_eq!(good.before.cash, decimal("200"));
    assert_eq!(good.batch_id, valid.batch_id);
    let after = good.after.unwrap();
    assert_eq!(after.cash, decimal("40"));
    assert_eq!(after.event_count, 4);
    assert_eq!(
        good.delta,
        Some(SummaryDelta {
            cash: decimal("-160"),
            capital: Decimal::ZERO,
            realized_pnl: Decimal::ZERO,
            positions: vec![PositionDelta {
                asset: "ABC".to_string(),
                quantity: Decimal::ZERO,
                cost: decimal("160"),
            }],
        })
    );

    let bad = preview_proposal_batch(&store, &store, &clock, invalid.batch_id)
        .await
        .unwrap();
    assert!(!bad.valid);
    assert_eq!(bad.after, None);
    assert_eq!(bad.delta, None);
    assert_eq!(bad.item_errors.len(), 1);
    assert_eq!(bad.item_errors[0].batch_ord, 1);
    assert_eq!(bad.item_errors[0].proposal_id, invalid.proposals[1].id);
    assert_eq!(store.load_all().await.unwrap().len(), 2);
}

fn stored_after(previous: &[StoredEvent], event: Event, salt_byte: u8) -> StoredEvent {
    let salt = [salt_byte; 32];
    let payload = canonical_payload(&event).unwrap_or_else(|error| panic!("{error:?}"));
    let leaf = leaf_hash(&salt, &payload);
    let previous_chain = previous.last().map_or(GENESIS_HASH, |last| last.chain_hash);
    StoredEvent {
        event,
        salt,
        leaf_hash: leaf,
        chain_hash: chain_hash(&previous_chain, &leaf),
        hash_version: 1,
    }
}

fn raw_deposit(seq: u64, amount: &str) -> Event {
    Event {
        seq,
        event_type: EventType::Deposit,
        asset: None,
        quantity: None,
        price_usd: None,
        amount_usd: decimal(amount),
        fee_usd: Decimal::ZERO,
        note: None,
        reverses_seq: None,
        event_id: Some(Uuid::new_v4()),
        occurred_at: Some(start()),
        recorded_at: Some(start()),
        source: Some("manual".to_string()),
        to_asset: None,
        to_quantity: None,
    }
}

#[tokio::test]
async fn in_memory_batch_append_is_all_or_nothing() {
    let store = InMemoryLedgerStore::default();

    let appended = store
        .append_batch_with(|stored| {
            let first = stored_after(stored, raw_deposit(1, "10"), 1);
            let second = stored_after(std::slice::from_ref(&first), raw_deposit(2, "5"), 2);
            Ok(vec![first, second])
        })
        .await
        .unwrap();
    assert_eq!(appended.len(), 2);
    assert_eq!(store.load_all().await.unwrap(), appended);

    let failed = store
        .append_batch_with(|_| Err(AppError::Store("made-up".to_string())))
        .await;
    assert!(failed.is_err());
    assert_eq!(store.load_all().await.unwrap(), appended);
}

#[derive(Default)]
struct DefaultBatchStore;

impl LedgerStore for DefaultBatchStore {
    async fn load_all(&self) -> Result<Vec<StoredEvent>, AppError> {
        Ok(Vec::new())
    }

    async fn append_with<F>(&self, _build_next: F) -> Result<StoredEvent, AppError>
    where
        F: FnOnce(&[StoredEvent]) -> Result<StoredEvent, AppError> + Send,
    {
        Err(AppError::Store("unused".to_string()))
    }
}

#[tokio::test]
async fn batch_append_fails_closed_when_a_store_does_not_support_it() {
    let built = AtomicUsize::new(0);
    let result = DefaultBatchStore
        .append_batch_with(|_| {
            built.fetch_add(1, Ordering::SeqCst);
            Ok(Vec::new())
        })
        .await;
    assert!(matches!(result, Err(AppError::Store(_))), "{result:?}");
    assert_eq!(built.load(Ordering::SeqCst), 0);
}

#[derive(Clone, Copy)]
enum Outcome {
    Ok,
    Tampered,
    Rejected,
}

struct FrozenHeadStore {
    stored_events: Mutex<Vec<StoredEvent>>,
    outcome: Outcome,
}

impl FrozenHeadStore {
    fn new(outcome: Outcome) -> Self {
        let first = stored_after(&[], raw_deposit(1, "10"), 1);
        Self {
            stored_events: Mutex::new(vec![first]),
            outcome,
        }
    }

    fn grow(&self) {
        let mut stored_events = self
            .stored_events
            .lock()
            .unwrap_or_else(|error| panic!("{error:?}"));
        let next_seq =
            u64::try_from(stored_events.len()).unwrap_or_else(|error| panic!("{error:?}")) + 1;
        let next = stored_after(&stored_events, raw_deposit(next_seq, "1"), 9);
        stored_events.push(next);
    }

    fn finish<T>(&self, value: T) -> Result<T, AppError> {
        self.grow();
        match self.outcome {
            Outcome::Ok => Ok(value),
            Outcome::Tampered => Err(AppError::Tampered {
                seq: 1,
                reason: "made-up".to_string(),
            }),
            Outcome::Rejected => Err(AppError::Store("made-up".to_string())),
        }
    }
}

impl LedgerStore for FrozenHeadStore {
    async fn load_all(&self) -> Result<Vec<StoredEvent>, AppError> {
        Ok(self
            .stored_events
            .lock()
            .unwrap_or_else(|error| panic!("{error:?}"))
            .clone())
    }

    async fn head(&self) -> Result<Option<LedgerHead>, AppError> {
        let stored_events = self
            .stored_events
            .lock()
            .unwrap_or_else(|error| panic!("{error:?}"));
        Ok(stored_events.first().map(|first| LedgerHead {
            seq: first.event.seq,
            chain_hash: first.chain_hash,
        }))
    }

    async fn append_with<F>(&self, _build_next: F) -> Result<StoredEvent, AppError>
    where
        F: FnOnce(&[StoredEvent]) -> Result<StoredEvent, AppError> + Send,
    {
        Err(AppError::Store("unused".to_string()))
    }

    async fn append_batch_with<F>(&self, _build_batch: F) -> Result<Vec<StoredEvent>, AppError>
    where
        F: FnOnce(&[StoredEvent]) -> Result<Vec<StoredEvent>, AppError> + Send,
    {
        self.finish(Vec::new())
    }
}

impl ProposalStore for FrozenHeadStore {
    async fn insert_proposals(&self, _proposals: &[Proposal]) -> Result<(), AppError> {
        Ok(())
    }

    async fn count_pending_batches(&self) -> Result<u32, AppError> {
        Ok(0)
    }

    async fn list_proposal_batches(
        &self,
        _status: Option<ProposalStatus>,
        _limit: u32,
        _before: Option<ProposalBatchCursor>,
    ) -> Result<ProposalBatchPage, AppError> {
        Ok(ProposalBatchPage {
            batches: Vec::new(),
            next_cursor: None,
        })
    }

    async fn load_proposal(&self, _id: Uuid) -> Result<Option<Proposal>, AppError> {
        Ok(None)
    }

    async fn load_batch(&self, _batch_id: Uuid) -> Result<Vec<Proposal>, AppError> {
        Ok(Vec::new())
    }

    async fn update_pending_draft(
        &self,
        id: Uuid,
        _draft: &ProposalDraft,
        _warnings: &[ProposalWarning],
        _updated_at: DateTime<Utc>,
    ) -> Result<Proposal, AppError> {
        Err(AppError::ProposalNotFound { id })
    }

    async fn reject_batch(
        &self,
        _batch_id: Uuid,
        _decided_at: DateTime<Utc>,
    ) -> Result<Vec<Proposal>, AppError> {
        Ok(Vec::new())
    }

    async fn approve_batch_with<F>(
        &self,
        batch_id: Uuid,
        _decided_at: DateTime<Utc>,
        _build_events: F,
    ) -> Result<ApprovedProposalBatch, AppError>
    where
        F: FnOnce(&[StoredEvent], &[Proposal]) -> Result<Vec<StoredEvent>, AppError> + Send,
    {
        self.finish(ApprovedProposalBatch {
            batch_id,
            events: Vec::new(),
            proposals: Vec::new(),
        })
    }
}

async fn event_count(cached: &CachedLedgerStore<FrozenHeadStore>) -> u64 {
    cached
        .projection()
        .await
        .unwrap_or_else(|error| panic!("{error:?}"))
        .event_count
}

#[tokio::test]
async fn cache_is_cleared_after_batch_writes_that_succeed_or_find_tampering() {
    for (outcome, cleared) in [
        (Outcome::Ok, true),
        (Outcome::Tampered, true),
        (Outcome::Rejected, false),
    ] {
        for write in ["approve", "append"] {
            let cached = CachedLedgerStore::new(FrozenHeadStore::new(outcome));
            assert_eq!(event_count(&cached).await, 1);
            if write == "approve" {
                let _ = cached
                    .approve_batch_with(Uuid::new_v4(), start(), |_, _| Ok(Vec::new()))
                    .await;
            } else {
                let _ = cached.append_batch_with(|_| Ok(Vec::new())).await;
            }
            let expected = if cleared { 2 } else { 1 };
            assert_eq!(
                event_count(&cached).await,
                expected,
                "{write} with cleared={cleared}"
            );
        }
    }
}

#[test]
fn proposal_sources_and_warnings_use_the_closed_wire_codes() {
    let codes: Vec<String> = ProposalSource::ALL
        .iter()
        .map(|source| serde_json::to_string(source).unwrap())
        .collect();
    assert_eq!(
        codes,
        [
            "\"proposal:assistant\"",
            "\"proposal:mcp\"",
            "\"proposal:reconciliation\"",
            "\"import:csv\"",
            "\"import:screenshot\""
        ]
    );
    for source in ProposalSource::ALL {
        assert_eq!(ProposalSource::from_code(source.as_code()), Some(source));
    }
    assert_eq!(ProposalSource::from_code("Bad Source"), None);
    assert!(serde_json::from_str::<ProposalSource>("\"proposal:x\"").is_err());

    let fee = serde_json::to_value(ProposalWarning::fee_in_asset("ABC")).unwrap();
    assert_eq!(
        fee,
        serde_json::json!({ "code": "fee_in_asset", "asset": "ABC" })
    );
    let recomputed = serde_json::to_value(ProposalWarning::amount_recomputed(
        decimal("70"),
        decimal("61.725"),
    ))
    .unwrap();
    assert_eq!(
        recomputed,
        serde_json::json!({
            "code": "amount_recomputed",
            "amounts": { "from": "70", "to": "61.725" }
        })
    );
    let fair_value = serde_json::to_value(ProposalWarning {
        code: ProposalWarningCode::FairValueEstimated,
        asset: None,
        amounts: None,
        text: None,
    })
    .unwrap();
    assert_eq!(
        fair_value,
        serde_json::json!({ "code": "fair_value_estimated" })
    );
    let noisy = ProposalWarning::with_text(ProposalWarningCode::Ambiguity, "  two\nlines\u{7} ");
    assert_eq!(noisy.text.as_deref(), Some("two lines"));
}

#[tokio::test]
async fn batches_are_listed_newest_first_with_a_stable_cursor() {
    let clock = MovingClock::starting();
    let store = InMemoryLedgerStore::default();
    let mut created = Vec::new();
    for index in 0..5 {
        let batch = create_proposals(
            &store,
            &clock,
            ProposalSource::ImportCsv,
            "import",
            vec![
                buy_input("ABC", "1", "2", Some("3")),
                buy_input("XYZ", "1", "2", None),
            ],
        )
        .await
        .unwrap();
        created.push(batch.batch_id);
        if index != 1 {
            clock.advance(1);
        }
    }
    clock.advance(10);
    reject_proposal_batch(&store, &clock, created[0])
        .await
        .unwrap();
    clock.advance(1);
    reject_proposal_batch(&store, &clock, created[4])
        .await
        .unwrap();

    assert_eq!(count_pending_batches(&store).await.unwrap(), 3);
    let first = list_proposal_batches(&store, Some(ProposalStatus::Pending), 2, None)
        .await
        .unwrap();
    assert_eq!(first.batches.len(), 2);
    assert_eq!(first.batches[0].batch_id, created[3]);
    let tied = [created[1], created[2]];
    let expected_second = *tied.iter().max().unwrap();
    let expected_third = *tied.iter().min().unwrap();
    assert_eq!(first.batches[1].batch_id, expected_second);
    let batch = &first.batches[0];
    assert_eq!(batch.item_count, 2);
    assert_eq!(batch.warning_count, 1);
    assert_eq!(batch.source, ProposalSource::ImportCsv);
    assert_eq!(batch.rationale, "import");
    assert_eq!(batch.items.len(), 2);
    assert_eq!(batch.updated_at, batch.created_at);
    let cursor = first.next_cursor.unwrap();
    assert_eq!(cursor.batch_id, expected_second);

    let second = list_proposal_batches(&store, Some(ProposalStatus::Pending), 2, Some(cursor))
        .await
        .unwrap();
    assert_eq!(second.batches.len(), 1);
    assert_eq!(second.batches[0].batch_id, expected_third);
    assert_eq!(second.next_cursor, None);

    let decided = list_proposal_batches(&store, Some(ProposalStatus::Rejected), 50, None)
        .await
        .unwrap();
    let decided_ids: Vec<Uuid> = decided.batches.iter().map(|batch| batch.batch_id).collect();
    assert_eq!(decided_ids, vec![created[4], created[0]]);

    let all = list_proposal_batches(&store, None, 50, None).await.unwrap();
    assert_eq!(all.batches.len(), 5);
    assert_eq!(all.batches[0].batch_id, created[4]);

    for limit in [0, 51] {
        let invalid = list_proposal_batches(&store, None, limit, None).await;
        assert!(
            matches!(invalid, Err(AppError::InvalidQuery(_))),
            "{invalid:?}"
        );
    }
}

#[tokio::test]
async fn deterministic_warnings_survive_the_warning_cap() {
    let clock = MovingClock::starting();
    let salts = CounterSalt::default();
    let store = funded_store(&salts, &clock).await;
    let mut input = buy_input("ABC", "1", "100", Some("999999"));
    input.warnings = (0..10)
        .map(|index| {
            ProposalWarning::with_text(
                ProposalWarningCode::Ambiguity,
                &format!("tidak jelas {index}"),
            )
        })
        .collect();

    let created = create_proposals(
        &store,
        &clock,
        ProposalSource::ImportScreenshot,
        "screenshot",
        vec![input],
    )
    .await
    .unwrap();

    let warnings = &created.proposals[0].warnings;
    assert_eq!(warnings.len(), 10);
    assert_eq!(warnings[0].code, ProposalWarningCode::AmountRecomputed);
    assert_eq!(
        warnings[0].amounts,
        Some(WarningAmounts {
            from: decimal("999999"),
            to: decimal("100"),
        })
    );
}

#[tokio::test]
async fn decided_batches_cannot_be_previewed() {
    let clock = MovingClock::starting();
    let salts = CounterSalt::default();
    let store = funded_store(&salts, &clock).await;
    let approved = create_proposals(
        &store,
        &clock,
        ProposalSource::Assistant,
        "approve me",
        vec![buy_input("ABC", "1", "2", None)],
    )
    .await
    .unwrap();
    let rejected = create_proposals(
        &store,
        &clock,
        ProposalSource::Assistant,
        "reject me",
        vec![buy_input("ABC", "1", "2", None)],
    )
    .await
    .unwrap();
    approve_proposal_batch(&store, &clock, &salts, approved.batch_id)
        .await
        .unwrap();
    reject_proposal_batch(&store, &clock, rejected.batch_id)
        .await
        .unwrap();

    for batch_id in [approved.batch_id, rejected.batch_id] {
        let preview = preview_proposal_batch(&store, &store, &clock, batch_id).await;
        assert!(
            matches!(preview, Err(AppError::ProposalConflict { id }) if id == batch_id),
            "{preview:?}"
        );
    }
}

fn swap_input(
    asset: &str,
    quantity: &str,
    to_asset: &str,
    to_quantity: &str,
    amount_usd: &str,
    fee_usd: Option<&str>,
) -> DraftInput {
    DraftInput {
        event_type: EventType::Swap,
        asset: Some(asset.to_string()),
        quantity: Some(decimal(quantity)),
        price_usd: None,
        amount_usd: Some(decimal(amount_usd)),
        fee_usd: fee_usd.map(decimal),
        note: Some("made-up swap".to_string()),
        reverses_seq: None,
        occurred_at: start() - Duration::hours(1),
        warnings: Vec::new(),
        to_asset: Some(to_asset.to_string()),
        to_quantity: Some(decimal(to_quantity)),
    }
}

#[tokio::test]
async fn swap_proposal_preview_orders_outgoing_leg_first_and_approval_uses_v2_hash() {
    let clock = MovingClock::starting();
    let salts = CounterSalt::default();
    let store = funded_store(&salts, &clock).await;
    record_event(&store, &clock, &salts, buy_draft("ETH", "2", "100"))
        .await
        .unwrap();

    let single = create_proposals(
        &store,
        &clock,
        ProposalSource::Assistant,
        "swap eth into aaa",
        vec![swap_input("ETH", "2", "AAA", "10", "250", Some("5"))],
    )
    .await
    .unwrap();
    let single_preview = preview_proposal_batch(&store, &store, &clock, single.batch_id)
        .await
        .unwrap();
    let single_delta = single_preview.delta.unwrap();
    assert_eq!(single_delta.cash, Decimal::ZERO);
    assert_eq!(single_delta.realized_pnl, decimal("45"));
    assert_eq!(
        single_delta.positions,
        vec![
            PositionDelta {
                asset: "ETH".to_string(),
                quantity: decimal("-2"),
                cost: decimal("-200"),
            },
            PositionDelta {
                asset: "AAA".to_string(),
                quantity: decimal("10"),
                cost: decimal("245"),
            },
        ]
    );

    let multi = create_proposals(
        &store,
        &clock,
        ProposalSource::Assistant,
        "two swaps",
        vec![
            swap_input("ETH", "1", "AAA", "5", "125", Some("2")),
            swap_input("ABC", "1", "ZZZ", "2", "220", Some("3")),
        ],
    )
    .await
    .unwrap();
    let multi_preview = preview_proposal_batch(&store, &store, &clock, multi.batch_id)
        .await
        .unwrap();
    let multi_delta = multi_preview.delta.unwrap();
    let assets_in_order: Vec<&str> = multi_delta
        .positions
        .iter()
        .map(|position| position.asset.as_str())
        .collect();
    assert_eq!(assets_in_order, vec!["ABC", "ETH", "AAA", "ZZZ"]);

    let approved = approve_proposal_batch(&store, &clock, &salts, single.batch_id)
        .await
        .unwrap();
    assert_eq!(approved.events.len(), 1);
    assert_eq!(approved.events[0].hash_version, CURRENT_HASH_VERSION);
    assert_eq!(approved.events[0].event.event_type, EventType::Swap);
    assert_eq!(approved.events[0].event.to_asset.as_deref(), Some("AAA"));
    assert_eq!(approved.events[0].event.to_quantity, Some(decimal("10")));
    assert_eq!(
        verify_history(&store).await.unwrap(),
        Some((approved.events[0].event.seq, approved.events[0].chain_hash))
    );
}

#[tokio::test]
async fn swap_proposal_validation_rejects_typed_errors_and_invalid_numeric_fields() {
    let clock = MovingClock::starting();
    let store = InMemoryLedgerStore::default();

    let mut with_price = swap_input("ETH", "1", "BTC", "0.02", "2000", None);
    with_price.price_usd = Some(decimal("2000"));
    let typed_cases = [
        (
            "cash_source",
            swap_input("USDT", "100", "BTC", "0.002", "100", None),
            LedgerError::SwapCashAsset { seq: 0 },
        ),
        (
            "cash_destination",
            swap_input("ETH", "1", "USDT", "2000", "2000", None),
            LedgerError::SwapCashAsset { seq: 0 },
        ),
        (
            "same_asset",
            swap_input("ETH", "1", "ETH", "1", "2000", None),
            LedgerError::SwapSameAsset { seq: 0 },
        ),
        (
            "with_price",
            with_price,
            LedgerError::SwapPriceNotAllowed { seq: 0 },
        ),
        (
            "fee_equals_amount",
            swap_input("ETH", "1", "BTC", "0.02", "2000", Some("2000")),
            LedgerError::SwapFeeNotBelowAmount { seq: 0 },
        ),
    ];

    for (label, input, expected) in typed_cases {
        let rejected = create_proposals(
            &store,
            &clock,
            ProposalSource::Assistant,
            label,
            vec![input],
        )
        .await;
        assert!(
            matches!(
                &rejected,
                Err(AppError::ProposalRejected {
                    batch_ord: 0,
                    rejection: DraftRejection::Rule(error)
                }) if *error == expected
            ),
            "{label}: {rejected:?}"
        );
    }

    let invalid_numeric_cases = [
        (
            "zero_quantity",
            swap_input("ETH", "0", "BTC", "0.02", "2000", None),
        ),
        (
            "negative_to_quantity",
            swap_input("ETH", "1", "BTC", "-0.02", "2000", None),
        ),
        (
            "negative_fee",
            swap_input("ETH", "1", "BTC", "0.02", "2000", Some("-1")),
        ),
        (
            "to_quantity_nineteen_decimals",
            swap_input("ETH", "1", "BTC", "0.0000000000000000001", "2000", None),
        ),
        (
            "amount_nine_decimals",
            swap_input("ETH", "1", "BTC", "0.02", "2000.000000001", None),
        ),
    ];

    for (label, input) in invalid_numeric_cases {
        let rejected = create_proposals(
            &store,
            &clock,
            ProposalSource::Assistant,
            label,
            vec![input],
        )
        .await;
        assert!(
            matches!(
                rejected,
                Err(AppError::ProposalRejected { batch_ord: 0, .. })
            ),
            "{label} seharusnya ditolak saat create_proposals: {rejected:?}"
        );
    }
    assert_eq!(count_pending_batches(&store).await.unwrap(), 0);
}

#[tokio::test]
async fn swap_proposal_rejects_zero_amount_missing_amount_and_negative_zero_fee() {
    let zero_amount_zero_fee = swap_input("ETH", "1", "BTC", "0.02", "0", Some("0"));
    assert!(matches!(
        normalize_draft(zero_amount_zero_fee.clone(), ProposalSource::Assistant),
        Err(DraftRejection::Rule(LedgerError::InvalidEvent {
            seq: 0,
            ..
        }))
    ));

    let mut missing_amount = swap_input("ETH", "1", "BTC", "0.02", "100", None);
    missing_amount.amount_usd = None;
    assert!(matches!(
        normalize_draft(missing_amount.clone(), ProposalSource::Assistant),
        Err(DraftRejection::Rule(LedgerError::InvalidEvent {
            seq: 0,
            ..
        }))
    ));

    let mut missing_amount_with_usdt = swap_input("USDT", "1", "BTC", "0.02", "100", None);
    missing_amount_with_usdt.amount_usd = None;
    assert_eq!(
        normalize_draft(missing_amount_with_usdt, ProposalSource::Assistant),
        Err(DraftRejection::Rule(LedgerError::SwapCashAsset { seq: 0 }))
    );

    let negative_zero = -Decimal::ZERO;
    assert!(negative_zero.is_sign_negative());
    let mut negative_zero_fee = swap_input("ETH", "1", "BTC", "0.02", "100", None);
    negative_zero_fee.fee_usd = Some(negative_zero);
    assert!(matches!(
        normalize_draft(negative_zero_fee.clone(), ProposalSource::Assistant),
        Err(DraftRejection::Rule(LedgerError::InvalidEvent {
            seq: 0,
            ..
        }))
    ));

    let nine_decimal_fee = swap_input("ETH", "1", "BTC", "0.02", "100", Some("0.000000001"));
    assert!(matches!(
        normalize_draft(nine_decimal_fee, ProposalSource::Assistant),
        Err(DraftRejection::Rule(LedgerError::InvalidEvent {
            seq: 0,
            ..
        }))
    ));

    let clock = MovingClock::starting();
    let store = InMemoryLedgerStore::default();
    let valid_batch = create_proposals(
        &store,
        &clock,
        ProposalSource::Assistant,
        "valid swap",
        vec![swap_input("ETH", "1", "BTC", "0.02", "2000", Some("2"))],
    )
    .await
    .unwrap();
    let proposal_id = valid_batch.proposals[0].id;

    for (label, bad_input) in [
        ("zero_amount_zero_fee", zero_amount_zero_fee),
        ("missing_amount", missing_amount),
        ("negative_zero_fee", negative_zero_fee),
    ] {
        let updated = update_proposal_draft(&store, &clock, proposal_id, bad_input).await;
        assert!(
            matches!(
                updated,
                Err(AppError::ProposalRejected {
                    batch_ord: 0,
                    rejection: DraftRejection::Rule(LedgerError::InvalidEvent { seq: 0, .. }),
                })
            ),
            "{label}: {updated:?}"
        );
    }

    let unchanged = store.load_proposal(proposal_id).await.unwrap().unwrap();
    assert_eq!(unchanged.draft.amount_usd, decimal("2000"));
    assert_eq!(unchanged.draft.fee_usd, decimal("2"));
}
