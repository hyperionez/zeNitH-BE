use std::fmt::Display;
use std::str::FromStr;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Mutex;
use std::time::Duration;

use chrono::{DateTime, Duration as ChronoDuration, TimeZone, Utc};
use ledger_app::{
    anchor_due, anchor_overview, record_event, AnchorConfig, AnchorDueReason, AnchorKey,
    AnchorRecord, AnchorSchedule, AnchorStatus, AnchorStore, AppError, Clock, ContractAddress,
    EventDraft, InMemoryAnchorStore, LedgerStore, SaltSource, StoredEvent, LEDGER_STREAM,
    MANUAL_SOURCE,
};
use ledger_core::EventType;
use ledger_hash::{merkle_root, Hash};
use rust_decimal::Decimal;

const TEST_CHAIN_ID: u64 = 998;
const TEST_CONTRACT_HEX: &str = "0x1111111111111111111111111111111111111111";
const TEST_RPC_URL: &str = "https://rpc.hyperliquid-testnet.example/evm";

struct FixedClock {
    current: Mutex<DateTime<Utc>>,
}

impl FixedClock {
    fn new(timestamp: DateTime<Utc>) -> Self {
        Self {
            current: Mutex::new(timestamp),
        }
    }

    fn advance(&self, delta: ChronoDuration) {
        let mut guard = self
            .current
            .lock()
            .unwrap_or_else(|error| panic!("clock lock poisoned: {error}"));
        *guard += delta;
    }
}

impl Clock for FixedClock {
    fn now(&self) -> DateTime<Utc> {
        *self
            .current
            .lock()
            .unwrap_or_else(|error| panic!("clock lock poisoned: {error}"))
    }
}

#[derive(Default)]
struct CounterSalt(AtomicU8);

impl SaltSource for CounterSalt {
    fn next_salt(&self) -> Result<Hash, AppError> {
        Ok([self.0.fetch_add(1, Ordering::SeqCst).wrapping_add(1); 32])
    }
}

#[derive(Default)]
struct MutableLedgerStore {
    events: Mutex<Vec<StoredEvent>>,
}

impl MutableLedgerStore {
    fn snapshot(&self) -> Vec<StoredEvent> {
        self.events
            .lock()
            .unwrap_or_else(|error| panic!("ledger lock poisoned: {error}"))
            .clone()
    }

    fn mutate(&self, index: usize, edit: impl FnOnce(&mut StoredEvent)) {
        let mut guard = self
            .events
            .lock()
            .unwrap_or_else(|error| panic!("ledger lock poisoned: {error}"));
        let stored_event = guard
            .get_mut(index)
            .unwrap_or_else(|| panic!("missing event at index {index}"));
        edit(stored_event);
    }

    fn truncate(&self, new_len: usize) {
        let mut guard = self
            .events
            .lock()
            .unwrap_or_else(|error| panic!("ledger lock poisoned: {error}"));
        guard.truncate(new_len);
    }

    fn replace_all(&self, events: Vec<StoredEvent>) {
        let mut guard = self
            .events
            .lock()
            .unwrap_or_else(|error| panic!("ledger lock poisoned: {error}"));
        *guard = events;
    }
}

impl LedgerStore for MutableLedgerStore {
    async fn load_all(&self) -> Result<Vec<StoredEvent>, AppError> {
        Ok(self.snapshot())
    }

    async fn append_with<F>(&self, build_next: F) -> Result<StoredEvent, AppError>
    where
        F: FnOnce(&[StoredEvent]) -> Result<StoredEvent, AppError> + Send,
    {
        let mut guard = self
            .events
            .lock()
            .map_err(|error| AppError::Store(error.to_string()))?;
        let next_event = build_next(&guard)?;
        guard.push(next_event.clone());
        Ok(next_event)
    }
}

fn must<T, E: Display>(result: Result<T, E>) -> T {
    result.unwrap_or_else(|error| panic!("{error}"))
}

fn utc(year: i32, month: u32, day: u32, hour: u32, minute: u32, second: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(year, month, day, hour, minute, second)
        .single()
        .unwrap_or_else(|| panic!("invalid utc timestamp"))
}

fn test_contract() -> ContractAddress {
    must(ContractAddress::from_str(TEST_CONTRACT_HEX))
}

fn valid_config() -> AnchorConfig {
    AnchorConfig {
        rpc_url: TEST_RPC_URL.to_string(),
        chain_id: TEST_CHAIN_ID,
        contract: test_contract(),
        perp_indices: vec![0, 1],
    }
}

fn deposit_draft(amount: i64, occurred_at: DateTime<Utc>) -> EventDraft {
    EventDraft {
        event_type: EventType::Deposit,
        asset: None,
        quantity: None,
        price_usd: None,
        amount_usd: Decimal::new(amount, 0),
        fee_usd: Decimal::ZERO,
        note: Some("made-up-deposit".to_string()),
        reverses_seq: None,
        occurred_at,
        source: MANUAL_SOURCE.to_string(),
        to_asset: None,
        to_quantity: None,
    }
}

async fn seed_ledger(count: usize, start: DateTime<Utc>) -> MutableLedgerStore {
    let ledger = MutableLedgerStore::default();
    let clock = FixedClock::new(start);
    let salt = CounterSalt::default();
    for index in 0..count {
        let occurred_at = clock.now();
        let amount = 100 + i64::try_from(index).unwrap_or(0) * 10;
        must(record_event(&ledger, &clock, &salt, deposit_draft(amount, occurred_at)).await);
        clock.advance(ChronoDuration::minutes(5));
    }
    ledger
}

async fn store_confirmed_batch(
    store: &InMemoryAnchorStore,
    events: &[StoredEvent],
    batch_id: u64,
    from_seq: u64,
    to_seq: u64,
    created_at: DateTime<Utc>,
) {
    let start = usize::try_from(from_seq - 1).unwrap_or(0);
    let end = usize::try_from(to_seq).unwrap_or(0);
    let leaves: Vec<Hash> = events[start..end].iter().map(|ev| ev.leaf_hash).collect();
    let root = must(merkle_root(&leaves));
    let head = events[end - 1].chain_hash;
    let key = AnchorKey {
        chain_id: TEST_CHAIN_ID,
        contract: test_contract(),
        stream: LEDGER_STREAM,
        batch_id,
    };
    let record = AnchorRecord {
        key,
        from_seq,
        to_seq,
        merkle_root: root,
        head_hash: head,
        tx_hash: Some([0xaa; 32]),
        block_number: Some(12345),
        block_time: Some(created_at),
        status: AnchorStatus::Pending,
        error: None,
        created_at,
    };
    must(store.upsert_pending(&record).await);
    must(
        store
            .mark_confirmed(
                key,
                ledger_app::ChainConfirmation {
                    from_seq,
                    to_seq,
                    merkle_root: root,
                    head_hash: head,
                    block_number: 12345,
                    block_time: Some(created_at),
                },
            )
            .await,
    );
}

#[tokio::test]
async fn anchor_overview_detects_leaf_chain_gap_and_hash_version_tampering() {
    let base = utc(2026, 6, 1, 10, 0, 0);
    let store = InMemoryAnchorStore::default();
    must(store.save_anchor_config(&valid_config()).await);

    let leaf_ledger = seed_ledger(3, base).await;
    leaf_ledger.mutate(1, |event| {
        event.event.amount_usd = Decimal::new(999_999, 0);
    });
    let leaf_overview =
        must(anchor_overview(&leaf_ledger, &store, base, AnchorSchedule::default()).await);
    assert_eq!(
        leaf_overview.tamper.as_ref().and_then(|t| t.seq),
        Some(2),
        "modified event payload must trigger tamper at seq 2"
    );

    let chain_ledger = seed_ledger(3, base).await;
    chain_ledger.mutate(2, |event| {
        event.chain_hash[0] ^= 0xff;
    });
    let chain_overview =
        must(anchor_overview(&chain_ledger, &store, base, AnchorSchedule::default()).await);
    assert_eq!(
        chain_overview.tamper.as_ref().and_then(|t| t.seq),
        Some(3),
        "corrupted chain hash must trigger tamper at seq 3"
    );

    let gap_ledger = seed_ledger(3, base).await;
    gap_ledger.mutate(1, |event| {
        event.event.seq = 99;
    });
    let gap_overview =
        must(anchor_overview(&gap_ledger, &store, base, AnchorSchedule::default()).await);
    assert_eq!(
        gap_overview.tamper.as_ref().and_then(|t| t.seq),
        Some(99),
        "sequence gap must trigger tamper"
    );

    let version_ledger = seed_ledger(2, base).await;
    version_ledger.mutate(0, |event| {
        event.hash_version = 999;
    });
    let version_overview =
        must(anchor_overview(&version_ledger, &store, base, AnchorSchedule::default()).await);
    assert!(
        version_overview.tamper.is_some(),
        "unsupported hash_version must produce local tamper alarm"
    );
    assert_eq!(
        version_overview.tamper.as_ref().and_then(|t| t.seq),
        None,
        "AppError::Hash produces tamper with seq=None"
    );
}

#[tokio::test]
async fn anchor_overview_detects_tail_truncation_against_confirmed_batch() {
    let base = utc(2026, 6, 1, 10, 0, 0);
    let ledger = seed_ledger(5, base).await;
    let store = InMemoryAnchorStore::default();
    must(store.save_anchor_config(&valid_config()).await);
    store_confirmed_batch(&store, &ledger.snapshot(), 1, 1, 5, base).await;

    ledger.truncate(3);

    let overview = must(
        anchor_overview(
            &ledger,
            &store,
            base + ChronoDuration::hours(1),
            AnchorSchedule::default(),
        )
        .await,
    );
    assert!(
        overview.tamper.is_some(),
        "truncating ledger tail below confirmed batch to_seq must raise tamper alarm, got: {overview:?}"
    );
}

#[tokio::test]
async fn anchor_overview_detects_rewritten_valid_chain_against_confirmed_batch() {
    let base = utc(2026, 6, 1, 10, 0, 0);
    let original_ledger = seed_ledger(5, base).await;
    let store = InMemoryAnchorStore::default();
    must(store.save_anchor_config(&valid_config()).await);
    store_confirmed_batch(&store, &original_ledger.snapshot(), 1, 1, 5, base).await;

    let forged_ledger = seed_ledger(5, base + ChronoDuration::hours(2)).await;
    original_ledger.replace_all(forged_ledger.snapshot());

    let overview = must(
        anchor_overview(
            &original_ledger,
            &store,
            base + ChronoDuration::hours(3),
            AnchorSchedule::default(),
        )
        .await,
    );
    assert!(
        overview.tamper.is_some(),
        "replacing ledger with a different valid hash chain must raise tamper alarm against confirmed batch, got: {overview:?}"
    );
}

#[test]
fn confirmed_batch_for_rejects_seq_zero_even_with_corrupted_zero_from_seq_record() {
    let base = utc(2026, 6, 1, 10, 0, 0);
    let key = AnchorKey {
        chain_id: TEST_CHAIN_ID,
        contract: test_contract(),
        stream: LEDGER_STREAM,
        batch_id: 1,
    };
    let corrupted_record = AnchorRecord {
        key,
        from_seq: 0,
        to_seq: 2,
        merkle_root: [0x11; 32],
        head_hash: [0x22; 32],
        tx_hash: Some([0x33; 32]),
        block_number: Some(10),
        block_time: Some(base),
        status: AnchorStatus::Confirmed,
        error: None,
        created_at: base,
    };
    let overview = ledger_app::AnchorOverview {
        config: Some(valid_config()),
        batches: vec![corrupted_record],
        ledger_head_seq: 2,
        anchored_to_seq: 2,
        unanchored_events: 0,
        oldest_unanchored_at: None,
        next_due_at: None,
        due: None,
        tamper: None,
    };
    assert!(
        overview.confirmed_batch_for(0).is_none(),
        "seq 0 is never a valid ledger event and must never match a confirmed batch"
    );
}

#[tokio::test]
async fn anchor_due_handles_extreme_schedule_and_overflow_timestamps_without_panicking() {
    let base = utc(2026, 6, 1, 10, 0, 0);
    let ledger = seed_ledger(2, base).await;
    let mut events = ledger.snapshot();

    let zero_threshold = AnchorSchedule {
        max_age: Duration::from_secs(3600),
        event_threshold: 0,
    };
    assert_eq!(anchor_due(&events, 2, base, zero_threshold), None);
    assert_eq!(
        anchor_due(&events, 99, base, zero_threshold),
        None,
        "anchored_to_seq above event count must not underflow"
    );
    assert_eq!(
        anchor_due(&events, 1, base, zero_threshold),
        Some(AnchorDueReason::EventCount),
        "event_threshold 0 must clamp to 1"
    );

    let max_duration_schedule = AnchorSchedule {
        max_age: Duration::MAX,
        event_threshold: 20,
    };
    assert_eq!(
        anchor_due(&events, 0, base, max_duration_schedule),
        Some(AnchorDueReason::Age),
        "overflowing max_age must fail safe to due by age without panicking"
    );

    events[0].event.recorded_at = Some(DateTime::<Utc>::MAX_UTC);
    events[0].event.occurred_at = Some(DateTime::<Utc>::MAX_UTC);
    assert_eq!(
        anchor_due(&events, 0, base, AnchorSchedule::default()),
        Some(AnchorDueReason::Age),
        "timestamp overflow on checked_add_signed must fail safe to due without panicking"
    );

    events[0].event.recorded_at = None;
    events[0].event.occurred_at = None;
    assert_eq!(
        anchor_due(&events, 0, base, AnchorSchedule::default()),
        Some(AnchorDueReason::Age),
        "event without timestamps must fail safe to due"
    );
}
