use std::fmt::Display;
use std::str::FromStr;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Duration as ChronoDuration, TimeZone, Utc};
use ledger_app::{
    hex_text, record_event, run_anchor_cycle, verify_history_against_chain, verify_proof_package,
    verify_record, AnchorConfig, AnchorCycleOutcome, AnchorFailure, AnchorFailureKind, AnchorKey,
    AnchorReceipt, AnchorRecord, AnchorStatus, AnchorStore, AnchorSubmission, AppError,
    ChainAnchor, ChainClientError, ChainConfirmation, ChainErrorKind, Clock, ContractAddress,
    EventDraft, FakeChainAnchor, InMemoryAnchorStore, LedgerStore, OnChainAnchor, OnChainStream,
    PriceSnapshot, ProofPackage, SaltSource, Sleeper, StoredEvent, LEDGER_STREAM, MANUAL_SOURCE,
    MAX_PERP_INDICES, MAX_PROOF_SIBLINGS, MAX_RPC_URL_BYTES, MAX_STREAM, PROOF_PACKAGE_VERSION,
    SUBMITTED_STALE_AFTER,
};
use ledger_core::EventType;
use ledger_hash::{merkle_root, Hash, MerkleProof};
use rust_decimal::Decimal;

const TEST_CHAIN_ID: u64 = 998;
const TEST_CONTRACT_HEX: &str = "0x1111111111111111111111111111111111111111";
const OTHER_CONTRACT_HEX: &str = "0x2222222222222222222222222222222222222222";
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

    fn rewind(&self, delta: ChronoDuration) {
        let mut guard = self
            .current
            .lock()
            .unwrap_or_else(|error| panic!("clock lock poisoned: {error}"));
        *guard -= delta;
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
struct NoopSleeper;

impl Sleeper for NoopSleeper {
    async fn sleep(&self, _duration: Duration) {}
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

    fn snapshot(&self) -> Vec<StoredEvent> {
        self.events
            .lock()
            .unwrap_or_else(|error| panic!("ledger lock poisoned: {error}"))
            .clone()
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

struct ScriptedChain {
    chain_id: u64,
    contract: ContractAddress,
    stream_state: OnChainStream,
    anchors: Mutex<Vec<(u8, u64, OnChainAnchor)>>,
    receipts: Mutex<Vec<(Hash, AnchorReceipt)>>,
    tamper_readback_root: Mutex<Option<Hash>>,
    submissions: Mutex<u64>,
    verify_leaf_override: Option<bool>,
}

impl ScriptedChain {
    fn new(chain_id: u64, contract: ContractAddress, stream_state: OnChainStream) -> Self {
        Self {
            chain_id,
            contract,
            stream_state,
            anchors: Mutex::new(Vec::new()),
            receipts: Mutex::new(Vec::new()),
            tamper_readback_root: Mutex::new(None),
            submissions: Mutex::new(0),
            verify_leaf_override: None,
        }
    }

    fn with_anchor(self, stream: u8, batch_id: u64, anchor: OnChainAnchor) -> Self {
        self.anchors
            .lock()
            .unwrap_or_else(|error| panic!("anchors lock poisoned: {error}"))
            .push((stream, batch_id, anchor));
        self
    }

    fn with_receipt(self, tx_hash: Hash, receipt: AnchorReceipt) -> Self {
        self.receipts
            .lock()
            .unwrap_or_else(|error| panic!("receipts lock poisoned: {error}"))
            .push((tx_hash, receipt));
        self
    }

    fn with_tampered_readback_root(self, forged_root: Hash) -> Self {
        *self
            .tamper_readback_root
            .lock()
            .unwrap_or_else(|error| panic!("tamper lock poisoned: {error}")) = Some(forged_root);
        self
    }

    fn with_verify_leaf_override(mut self, result: bool) -> Self {
        self.verify_leaf_override = Some(result);
        self
    }

    fn submission_count(&self) -> u64 {
        *self
            .submissions
            .lock()
            .unwrap_or_else(|error| panic!("submissions lock poisoned: {error}"))
    }
}

impl ChainAnchor for ScriptedChain {
    async fn chain_id(&self) -> Result<u64, ChainClientError> {
        Ok(self.chain_id)
    }

    fn contract(&self) -> ContractAddress {
        self.contract
    }

    async fn stream_state(&self, _stream: u8) -> Result<OnChainStream, ChainClientError> {
        Ok(self.stream_state)
    }

    async fn anchor_at(
        &self,
        stream: u8,
        batch_id: u64,
    ) -> Result<OnChainAnchor, ChainClientError> {
        let anchors = self
            .anchors
            .lock()
            .unwrap_or_else(|error| panic!("anchors lock poisoned: {error}"));
        Ok(anchors
            .iter()
            .rev()
            .find(|(item_stream, item_batch, _)| *item_stream == stream && *item_batch == batch_id)
            .map(|(_, _, anchor)| *anchor)
            .unwrap_or_default())
    }

    async fn submit_anchor(&self, submission: &AnchorSubmission) -> Result<Hash, ChainClientError> {
        let mut count = self
            .submissions
            .lock()
            .unwrap_or_else(|error| panic!("submissions lock poisoned: {error}"));
        *count += 1;
        let tx_hash = [0xAB; 32];
        let forged_root = *self
            .tamper_readback_root
            .lock()
            .unwrap_or_else(|error| panic!("tamper lock poisoned: {error}"));
        self.anchors
            .lock()
            .unwrap_or_else(|error| panic!("anchors lock poisoned: {error}"))
            .push((
                submission.stream,
                submission.batch_id,
                OnChainAnchor {
                    from_seq: submission.from_seq,
                    to_seq: submission.to_seq,
                    timestamp: 1_767_225_601,
                    block_number: 100,
                    merkle_root: forged_root.unwrap_or(submission.merkle_root),
                    head_hash: submission.head_hash,
                },
            ));
        self.receipts
            .lock()
            .unwrap_or_else(|error| panic!("receipts lock poisoned: {error}"))
            .push((
                tx_hash,
                AnchorReceipt {
                    success: true,
                    block_number: 100,
                    prices: Vec::new(),
                },
            ));
        Ok(tx_hash)
    }

    async fn receipt(&self, tx_hash: Hash) -> Result<Option<AnchorReceipt>, ChainClientError> {
        let receipts = self
            .receipts
            .lock()
            .unwrap_or_else(|error| panic!("receipts lock poisoned: {error}"));
        Ok(receipts
            .iter()
            .rev()
            .find(|(item_hash, _)| *item_hash == tx_hash)
            .map(|(_, receipt)| receipt.clone()))
    }

    async fn verify_leaf(
        &self,
        _stream: u8,
        _batch_id: u64,
        _leaf: Hash,
        _proof: &MerkleProof,
    ) -> Result<bool, ChainClientError> {
        Ok(self.verify_leaf_override.unwrap_or(false))
    }
}

fn must<T, E: Display>(result: Result<T, E>) -> T {
    result.unwrap_or_else(|error| panic!("{error}"))
}

fn decimal(text: &str) -> Decimal {
    must(Decimal::from_str(text))
}

fn base_time() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 15, 10, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("invalid timestamp"))
}

fn test_contract() -> ContractAddress {
    must(ContractAddress::from_str(TEST_CONTRACT_HEX))
}

fn other_contract() -> ContractAddress {
    must(ContractAddress::from_str(OTHER_CONTRACT_HEX))
}

fn valid_config() -> AnchorConfig {
    AnchorConfig {
        rpc_url: TEST_RPC_URL.to_string(),
        chain_id: TEST_CHAIN_ID,
        contract: test_contract(),
        perp_indices: vec![0, 3],
    }
}

fn anchor_failure(error: AppError) -> AnchorFailure {
    match error {
        AppError::Anchor(failure) => failure,
        other => panic!("expected AppError::Anchor, got {other:?}"),
    }
}

fn deposit_draft(amount: &str, hour_offset: i64) -> EventDraft {
    EventDraft {
        event_type: EventType::Deposit,
        asset: None,
        quantity: None,
        price_usd: None,
        amount_usd: decimal(amount),
        fee_usd: Decimal::ZERO,
        note: Some("synthetic deposit".to_string()),
        reverses_seq: None,
        occurred_at: base_time() + ChronoDuration::hours(hour_offset),
        source: MANUAL_SOURCE.to_string(),
        to_asset: None,
        to_quantity: None,
    }
}

async fn seeded_ledger(count: usize) -> MutableLedgerStore {
    let ledger = MutableLedgerStore::default();
    let clock = FixedClock::new(base_time());
    let salt = CounterSalt::default();
    for index in 0..count {
        let hour = i64::try_from(index).unwrap_or(0);
        let amount = format!("{}", 100 + (index * 10));
        must(record_event(&ledger, &clock, &salt, deposit_draft(&amount, hour)).await);
    }
    ledger
}

async fn configured_store() -> InMemoryAnchorStore {
    let store = InMemoryAnchorStore::default();
    must(store.save_anchor_config(&valid_config()).await);
    store
}

fn sample_record(key: AnchorKey, from_seq: u64, to_seq: u64) -> AnchorRecord {
    AnchorRecord {
        key,
        from_seq,
        to_seq,
        merkle_root: [0x11; 32],
        head_hash: [0x22; 32],
        tx_hash: None,
        block_number: None,
        block_time: None,
        status: AnchorStatus::Pending,
        error: None,
        created_at: base_time(),
    }
}

fn sample_confirmation(from_seq: u64, to_seq: u64) -> ChainConfirmation {
    ChainConfirmation {
        from_seq,
        to_seq,
        merkle_root: [0x11; 32],
        head_hash: [0x22; 32],
        block_number: 42,
        block_time: Some(base_time()),
    }
}

type EventMutation = fn(&mut StoredEvent);

#[tokio::test]
async fn tampered_event_payload_salt_leaf_or_chain_hash_triggers_alarm_without_submission() {
    let mutations: [(&str, EventMutation); 4] = [
        ("payload amount_usd", |stored_event| {
            stored_event.event.amount_usd = decimal("999999");
        }),
        ("salt", |stored_event| {
            stored_event.salt[0] ^= 0xFF;
        }),
        ("leaf_hash", |stored_event| {
            stored_event.leaf_hash[0] ^= 0xFF;
        }),
        ("chain_hash", |stored_event| {
            stored_event.chain_hash[0] ^= 0xFF;
        }),
    ];

    for (label, mutate_event) in mutations {
        let ledger = seeded_ledger(3).await;
        let store = configured_store().await;
        let chain = FakeChainAnchor::new(TEST_CHAIN_ID, test_contract());
        let clock = FixedClock::new(base_time());
        ledger.mutate(1, mutate_event);

        let cycle_error =
            run_anchor_cycle(&ledger, &store, &chain, &NoopSleeper, &clock, LEDGER_STREAM)
                .await
                .err()
                .unwrap_or_else(|| panic!("expected Alarm for tampered {label}"));
        assert_eq!(
            anchor_failure(cycle_error).kind,
            AnchorFailureKind::Alarm,
            "run_anchor_cycle must alarm on tampered {label}"
        );
        assert_eq!(
            must(chain.submissions()),
            0,
            "must not submit tx when {label} is tampered"
        );

        let history_error = verify_history_against_chain(&ledger, &store, &chain, LEDGER_STREAM)
            .await
            .err()
            .unwrap_or_else(|| panic!("verify_history must alarm on tampered {label}"));
        assert_eq!(
            anchor_failure(history_error).kind,
            AnchorFailureKind::Alarm,
            "verify_history_against_chain must alarm on tampered {label}"
        );
    }
}

#[tokio::test]
async fn forged_on_chain_root_or_head_triggers_alarm_during_sync_and_head_check() {
    let ledger = seeded_ledger(2).await;
    let events = ledger.snapshot();
    let real_root = must(merkle_root(&[events[0].leaf_hash, events[1].leaf_hash]));
    let real_head = events[1].chain_hash;

    for (label, forged_root, forged_head) in [
        ("forged merkle_root", [0x99; 32], real_head),
        ("forged head_hash", real_root, [0x88; 32]),
    ] {
        let store = configured_store().await;
        let chain = FakeChainAnchor::new(TEST_CHAIN_ID, test_contract());
        let clock = FixedClock::new(base_time());
        must(run_anchor_cycle(&ledger, &store, &chain, &NoopSleeper, &clock, LEDGER_STREAM).await);
        let submissions_before = must(chain.submissions());
        must(chain.set_anchor(
            LEDGER_STREAM,
            1,
            OnChainAnchor {
                from_seq: 1,
                to_seq: 2,
                timestamp: 1_767_225_601,
                block_number: 1,
                merkle_root: forged_root,
                head_hash: forged_head,
            },
        ));

        let head_check_error =
            run_anchor_cycle(&ledger, &store, &chain, &NoopSleeper, &clock, LEDGER_STREAM)
                .await
                .err()
                .unwrap_or_else(|| panic!("expected Alarm on {label} during head check"));
        assert_eq!(
            anchor_failure(head_check_error).kind,
            AnchorFailureKind::Alarm
        );
        assert_eq!(must(chain.submissions()), submissions_before);

        let fresh_store = configured_store().await;
        let sync_error = run_anchor_cycle(
            &ledger,
            &fresh_store,
            &chain,
            &NoopSleeper,
            &clock,
            LEDGER_STREAM,
        )
        .await
        .err()
        .unwrap_or_else(|| panic!("expected Alarm on {label} during sync"));
        assert_eq!(anchor_failure(sync_error).kind, AnchorFailureKind::Alarm);
        assert_eq!(must(chain.submissions()), submissions_before);

        let verify_error =
            verify_history_against_chain(&ledger, &fresh_store, &chain, LEDGER_STREAM)
                .await
                .err()
                .unwrap_or_else(|| panic!("expected Alarm on {label} in verify_history"));
        assert_eq!(anchor_failure(verify_error).kind, AnchorFailureKind::Alarm);
    }
}

#[tokio::test]
async fn chain_reset_after_confirmed_batch_raises_alarm_without_submission() {
    let ledger = seeded_ledger(2).await;
    let store = configured_store().await;
    let chain = FakeChainAnchor::new(TEST_CHAIN_ID, test_contract());
    let clock = FixedClock::new(base_time());

    let outcome =
        must(run_anchor_cycle(&ledger, &store, &chain, &NoopSleeper, &clock, LEDGER_STREAM).await);
    assert!(matches!(outcome, AnchorCycleOutcome::Confirmed { .. }));
    must(chain.reset());
    assert_eq!(must(chain.submissions()), 0);

    let reset_error =
        run_anchor_cycle(&ledger, &store, &chain, &NoopSleeper, &clock, LEDGER_STREAM)
            .await
            .err()
            .unwrap_or_else(|| panic!("expected Alarm after chain reset"));
    assert_eq!(anchor_failure(reset_error).kind, AnchorFailureKind::Alarm);
    assert_eq!(must(chain.submissions()), 0);
}

#[tokio::test]
async fn chain_ahead_of_ledger_raises_alarm_without_submission() {
    let ledger = seeded_ledger(1).await;
    let store = configured_store().await;
    let chain = ScriptedChain::new(
        TEST_CHAIN_ID,
        test_contract(),
        OnChainStream {
            last_batch_id: 1,
            last_to_seq: 5,
        },
    );
    let clock = FixedClock::new(base_time());

    let cycle_error =
        run_anchor_cycle(&ledger, &store, &chain, &NoopSleeper, &clock, LEDGER_STREAM)
            .await
            .err()
            .unwrap_or_else(|| panic!("expected Alarm when chain is ahead of ledger"));
    assert_eq!(anchor_failure(cycle_error).kind, AnchorFailureKind::Alarm);
    assert_eq!(chain.submission_count(), 0);

    let history_error = verify_history_against_chain(&ledger, &store, &chain, LEDGER_STREAM)
        .await
        .err()
        .unwrap_or_else(|| panic!("expected Alarm in verify_history when chain ahead"));
    assert_eq!(anchor_failure(history_error).kind, AnchorFailureKind::Alarm);
}

#[tokio::test]
async fn wrong_chain_id_and_mismatched_contract_fail_closed_before_submission() {
    let ledger = seeded_ledger(2).await;
    let store = configured_store().await;
    let clock = FixedClock::new(base_time());

    let wrong_chain = FakeChainAnchor::new(999, test_contract());
    let wrong_chain_error = run_anchor_cycle(
        &ledger,
        &store,
        &wrong_chain,
        &NoopSleeper,
        &clock,
        LEDGER_STREAM,
    )
    .await
    .err()
    .unwrap_or_else(|| panic!("expected WrongChain"));
    assert_eq!(
        anchor_failure(wrong_chain_error).kind,
        AnchorFailureKind::Chain(ChainErrorKind::WrongChain)
    );
    assert_eq!(must(wrong_chain.submissions()), 0);

    let wrong_contract_chain = FakeChainAnchor::new(TEST_CHAIN_ID, other_contract());
    let wrong_contract_error = run_anchor_cycle(
        &ledger,
        &store,
        &wrong_contract_chain,
        &NoopSleeper,
        &clock,
        LEDGER_STREAM,
    )
    .await
    .err()
    .unwrap_or_else(|| panic!("expected InvalidConfig on contract mismatch"));
    assert_eq!(
        anchor_failure(wrong_contract_error).kind,
        AnchorFailureKind::InvalidConfig
    );
    assert_eq!(must(wrong_contract_chain.submissions()), 0);

    let unsupported_stream_error = run_anchor_cycle(
        &ledger,
        &store,
        &FakeChainAnchor::new(TEST_CHAIN_ID, test_contract()),
        &NoopSleeper,
        &clock,
        1,
    )
    .await
    .err()
    .unwrap_or_else(|| panic!("expected InvalidConfig for stream 1"));
    assert_eq!(
        anchor_failure(unsupported_stream_error).kind,
        AnchorFailureKind::InvalidConfig
    );
}

#[tokio::test]
async fn readback_mismatch_after_receipt_raises_alarm_and_never_confirms_row() {
    let ledger = seeded_ledger(2).await;
    let store = configured_store().await;
    let chain = ScriptedChain::new(TEST_CHAIN_ID, test_contract(), OnChainStream::default())
        .with_tampered_readback_root([0xEE; 32]);
    let clock = FixedClock::new(base_time());

    let error = run_anchor_cycle(&ledger, &store, &chain, &NoopSleeper, &clock, LEDGER_STREAM)
        .await
        .err()
        .unwrap_or_else(|| panic!("expected Alarm on read-back mismatch"));
    assert_eq!(anchor_failure(error).kind, AnchorFailureKind::Alarm);

    let records = must(
        store
            .anchors(TEST_CHAIN_ID, test_contract(), LEDGER_STREAM)
            .await,
    );
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].status, AnchorStatus::Submitted);
}

#[tokio::test]
async fn stream_lock_prevents_concurrent_cycles_and_releases_on_drop() {
    let ledger = seeded_ledger(2).await;
    let store = configured_store().await;
    let chain = FakeChainAnchor::new(TEST_CHAIN_ID, test_contract());
    let clock = FixedClock::new(base_time());

    let held_lock = must(store.try_lock_stream(LEDGER_STREAM).await)
        .unwrap_or_else(|| panic!("expected first stream lock"));
    assert!(must(store.try_lock_stream(LEDGER_STREAM).await).is_none());
    let other_stream_lock = must(store.try_lock_stream(1).await);
    assert!(other_stream_lock.is_some());
    drop(other_stream_lock);

    let busy_error = run_anchor_cycle(&ledger, &store, &chain, &NoopSleeper, &clock, LEDGER_STREAM)
        .await
        .err()
        .unwrap_or_else(|| panic!("expected Busy when stream is locked"));
    assert_eq!(anchor_failure(busy_error).kind, AnchorFailureKind::Busy);
    assert_eq!(must(chain.submissions()), 0);

    drop(held_lock);
    let outcome =
        must(run_anchor_cycle(&ledger, &store, &chain, &NoopSleeper, &clock, LEDGER_STREAM).await);
    assert!(matches!(outcome, AnchorCycleOutcome::Confirmed { .. }));
}

#[tokio::test]
async fn stale_submitted_boundary_prevents_double_submit_until_timeout_and_tolerates_clock_rewind()
{
    let ledger = seeded_ledger(2).await;
    let store = configured_store().await;
    let clock = FixedClock::new(base_time());
    let key = AnchorKey {
        chain_id: TEST_CHAIN_ID,
        contract: test_contract(),
        stream: LEDGER_STREAM,
        batch_id: 1,
    };
    must(store.upsert_pending(&sample_record(key, 1, 2)).await);
    must(store.mark_submitted(key, [0x77; 32]).await);

    let chain = FakeChainAnchor::new(TEST_CHAIN_ID, test_contract());
    must(chain.hide_receipts(true));

    clock.rewind(ChronoDuration::seconds(30));
    let rewind_outcome =
        must(run_anchor_cycle(&ledger, &store, &chain, &NoopSleeper, &clock, LEDGER_STREAM).await);
    assert!(matches!(
        rewind_outcome,
        AnchorCycleOutcome::Submitted { batch_id: 1, .. }
    ));
    assert_eq!(must(chain.submissions()), 0);

    clock.advance(ChronoDuration::seconds(
        30 + i64::try_from(SUBMITTED_STALE_AFTER.as_secs()).unwrap_or(900) - 1,
    ));
    let just_before_stale =
        must(run_anchor_cycle(&ledger, &store, &chain, &NoopSleeper, &clock, LEDGER_STREAM).await);
    assert!(matches!(
        just_before_stale,
        AnchorCycleOutcome::Submitted { batch_id: 1, .. }
    ));
    assert_eq!(must(chain.submissions()), 0);

    must(chain.hide_receipts(false));
    clock.advance(ChronoDuration::seconds(1));
    let retried_outcome =
        must(run_anchor_cycle(&ledger, &store, &chain, &NoopSleeper, &clock, LEDGER_STREAM).await);
    assert!(matches!(
        retried_outcome,
        AnchorCycleOutcome::Confirmed { batch_id: 1, .. }
    ));
    assert_eq!(must(chain.submissions()), 1);
}

#[tokio::test]
async fn in_memory_anchor_store_rejects_illegal_status_transitions_and_isolates_composite_keys() {
    let store = InMemoryAnchorStore::default();
    let primary_key = AnchorKey {
        chain_id: TEST_CHAIN_ID,
        contract: test_contract(),
        stream: LEDGER_STREAM,
        batch_id: 1,
    };
    let tx_hash = [0xAA; 32];

    assert!(store.mark_submitted(primary_key, tx_hash).await.is_err());
    assert!(store
        .mark_confirmed(primary_key, sample_confirmation(1, 1))
        .await
        .is_err());
    assert!(store.mark_failed(primary_key, "no row").await.is_err());
    assert!(store
        .save_prices(
            primary_key,
            &[PriceSnapshot {
                perp_index: 0,
                raw_oracle_px: Some(100),
            }]
        )
        .await
        .is_err());

    assert!(store
        .upsert_pending(&sample_record(primary_key, 0, 1))
        .await
        .is_err());
    assert!(store
        .upsert_pending(&sample_record(primary_key, 3, 2))
        .await
        .is_err());

    must(
        store
            .upsert_pending(&sample_record(primary_key, 1, 2))
            .await,
    );
    must(store.mark_submitted(primary_key, tx_hash).await);

    assert!(store
        .upsert_pending(&sample_record(primary_key, 1, 2))
        .await
        .is_err());
    assert!(store.mark_submitted(primary_key, [0xBB; 32]).await.is_err());

    must(store.mark_failed(primary_key, "reverted").await);
    assert!(store.mark_submitted(primary_key, [0xCC; 32]).await.is_err());
    assert!(store.mark_failed(primary_key, "again").await.is_err());

    must(
        store
            .upsert_pending(&sample_record(primary_key, 1, 2))
            .await,
    );
    must(store.mark_submitted(primary_key, [0xDD; 32]).await);
    must(
        store
            .mark_confirmed(primary_key, sample_confirmation(1, 2))
            .await,
    );

    assert!(store
        .upsert_pending(&sample_record(primary_key, 1, 2))
        .await
        .is_err());
    assert!(store.mark_submitted(primary_key, [0xEE; 32]).await.is_err());
    assert!(store
        .mark_confirmed(primary_key, sample_confirmation(1, 2))
        .await
        .is_err());
    assert!(store
        .mark_failed(primary_key, "mutate confirmed")
        .await
        .is_err());

    let other_chain_key = AnchorKey {
        chain_id: 999,
        ..primary_key
    };
    let other_contract_key = AnchorKey {
        contract: other_contract(),
        ..primary_key
    };
    let other_stream_key = AnchorKey {
        stream: 1,
        ..primary_key
    };
    for isolated_key in [other_chain_key, other_contract_key, other_stream_key] {
        must(
            store
                .upsert_pending(&sample_record(isolated_key, 1, 1))
                .await,
        );
    }

    let primary_rows = must(
        store
            .anchors(TEST_CHAIN_ID, test_contract(), LEDGER_STREAM)
            .await,
    );
    assert_eq!(primary_rows.len(), 1);
    assert_eq!(primary_rows[0].status, AnchorStatus::Confirmed);
}

#[test]
fn anchor_config_validate_enforces_url_chain_id_perp_indices_and_contract_parsing() {
    assert!(valid_config().validate().is_ok());

    let max_perps = AnchorConfig {
        perp_indices: (0..u32::try_from(MAX_PERP_INDICES - 1).unwrap_or(15))
            .chain(std::iter::once(u32::MAX))
            .collect(),
        ..valid_config()
    };
    assert!(max_perps.validate().is_ok());

    let too_many_perps = AnchorConfig {
        perp_indices: (0..=u32::try_from(MAX_PERP_INDICES).unwrap_or(16)).collect(),
        ..valid_config()
    };
    assert_eq!(
        anchor_failure(
            too_many_perps
                .validate()
                .err()
                .unwrap_or_else(|| panic!("must fail"))
        )
        .kind,
        AnchorFailureKind::InvalidConfig
    );

    let duplicate_perps = AnchorConfig {
        perp_indices: vec![3, 1, 3],
        ..valid_config()
    };
    assert_eq!(
        anchor_failure(
            duplicate_perps
                .validate()
                .err()
                .unwrap_or_else(|| panic!("must fail"))
        )
        .kind,
        AnchorFailureKind::InvalidConfig
    );

    let max_chain_id = AnchorConfig {
        chain_id: u64::try_from(i64::MAX).unwrap_or(0),
        ..valid_config()
    };
    assert!(max_chain_id.validate().is_ok());

    for bad_chain_id in [0, u64::try_from(i64::MAX).unwrap_or(0) + 1, u64::MAX] {
        let config = AnchorConfig {
            chain_id: bad_chain_id,
            ..valid_config()
        };
        let error = config
            .validate()
            .err()
            .unwrap_or_else(|| panic!("chain_id {bad_chain_id} must be rejected"));
        assert_eq!(anchor_failure(error).kind, AnchorFailureKind::InvalidConfig);
    }

    let exact_max_url = format!(
        "https://rpc.example/{}",
        "a".repeat(MAX_RPC_URL_BYTES - "https://rpc.example/".len())
    );
    assert_eq!(exact_max_url.len(), MAX_RPC_URL_BYTES);
    assert!(AnchorConfig {
        rpc_url: exact_max_url,
        ..valid_config()
    }
    .validate()
    .is_ok());

    let over_max_url = format!(
        "https://rpc.example/{}",
        "a".repeat(MAX_RPC_URL_BYTES + 1 - "https://rpc.example/".len())
    );
    let invalid_urls = [
        String::new(),
        over_max_url,
        "rpc.example.com/evm".to_string(),
        "ftp://rpc.example.com/evm".to_string(),
        "file:///etc/passwd".to_string(),
        "ws://rpc.example.com/evm".to_string(),
        "wss://rpc.example.com/evm".to_string(),
        "javascript:alert(1)".to_string(),
        "HTTPS://rpc.example.com/evm".to_string(),
        "https://rpc.example.com/evm path".to_string(),
        "https://rpc.example.com/evm\r\nX-Injected: 1".to_string(),
        "https://rpc.example.com/evm\n".to_string(),
        "https://rpc.example.com/evm\t".to_string(),
        "https://rpc.example.com/evm\0".to_string(),
        "https://rpc.example.com/evm\u{007f}".to_string(),
    ];
    for bad_url in invalid_urls {
        let config = AnchorConfig {
            rpc_url: bad_url.clone(),
            ..valid_config()
        };
        let error = config
            .validate()
            .err()
            .unwrap_or_else(|| panic!("bad url {bad_url:?} must be rejected"));
        assert_eq!(anchor_failure(error).kind, AnchorFailureKind::InvalidConfig);
    }

    for bad_contract in [
        "0x0000000000000000000000000000000000000000",
        "1111111111111111111111111111111111111111",
        "0X1111111111111111111111111111111111111111",
        "0x111111111111111111111111111111111111111",
        "0x11111111111111111111111111111111111111111",
        "0x111111111111111111111111111111111111111g",
        "0x1111111111111111111111111111111111111111 ",
    ] {
        let error = ContractAddress::from_str(bad_contract)
            .err()
            .unwrap_or_else(|| panic!("bad contract {bad_contract:?} must be rejected"));
        assert_eq!(anchor_failure(error).kind, AnchorFailureKind::InvalidConfig);
    }

    let checksummed = must(ContractAddress::from_str(
        "0xAbCdEf0123456789aBcDeF0123456789AbCdEf01",
    ));
    assert_eq!(
        checksummed.to_string(),
        "0xabcdef0123456789abcdef0123456789abcdef01"
    );
}

#[tokio::test]
async fn verify_record_rejects_unconfirmed_batches_and_tampered_stored_root() {
    let ledger = seeded_ledger(2).await;
    let store = configured_store().await;
    let key = AnchorKey {
        chain_id: TEST_CHAIN_ID,
        contract: test_contract(),
        stream: LEDGER_STREAM,
        batch_id: 1,
    };

    must(store.upsert_pending(&sample_record(key, 1, 2)).await);
    let pending_error = verify_record(&ledger, &store, LEDGER_STREAM, 1)
        .await
        .err()
        .unwrap_or_else(|| panic!("PENDING batch must be rejected"));
    assert_eq!(
        anchor_failure(pending_error).kind,
        AnchorFailureKind::NotAnchored
    );

    must(store.mark_submitted(key, [0x44; 32]).await);
    let submitted_error = verify_record(&ledger, &store, LEDGER_STREAM, 1)
        .await
        .err()
        .unwrap_or_else(|| panic!("SUBMITTED batch must be rejected"));
    assert_eq!(
        anchor_failure(submitted_error).kind,
        AnchorFailureKind::NotAnchored
    );

    must(store.mark_failed(key, "reverted").await);
    let failed_error = verify_record(&ledger, &store, LEDGER_STREAM, 1)
        .await
        .err()
        .unwrap_or_else(|| panic!("FAILED batch must be rejected"));
    assert_eq!(
        anchor_failure(failed_error).kind,
        AnchorFailureKind::NotAnchored
    );

    must(
        store
            .mark_confirmed(
                key,
                ChainConfirmation {
                    from_seq: 1,
                    to_seq: 2,
                    merkle_root: [0xFE; 32],
                    head_hash: [0xFD; 32],
                    block_number: 7,
                    block_time: Some(base_time()),
                },
            )
            .await,
    );
    let root_mismatch_error = verify_record(&ledger, &store, LEDGER_STREAM, 1)
        .await
        .err()
        .unwrap_or_else(|| panic!("tampered DB root must trigger Alarm"));
    assert_eq!(
        anchor_failure(root_mismatch_error).kind,
        AnchorFailureKind::Alarm
    );
}

#[tokio::test]
async fn verify_proof_package_rejects_all_tampering_and_malformed_inputs() {
    let ledger = seeded_ledger(4).await;
    let store = configured_store().await;
    let chain = FakeChainAnchor::new(TEST_CHAIN_ID, test_contract());
    let clock = FixedClock::new(base_time());

    must(run_anchor_cycle(&ledger, &store, &chain, &NoopSleeper, &clock, LEDGER_STREAM).await);
    let valid_package = must(verify_record(&ledger, &store, LEDGER_STREAM, 3).await);
    let valid_check = must(verify_proof_package(&chain, &valid_package).await);
    assert!(valid_check.is_valid());

    let mut payload_mutated = valid_package.clone();
    payload_mutated.payload = payload_mutated
        .payload
        .replacen("120.00000000", "121.00000000", 1);
    assert_ne!(payload_mutated.payload, valid_package.payload);
    let payload_check = must(verify_proof_package(&chain, &payload_mutated).await);
    assert!(!payload_check.leaf_matches);
    assert!(!payload_check.root_matches);
    assert!(!payload_check.on_chain);
    assert!(!payload_check.is_valid());

    let mut broken_json = valid_package.clone();
    broken_json.payload.push('}');
    assert_eq!(
        anchor_failure(
            verify_proof_package(&chain, &broken_json)
                .await
                .err()
                .unwrap_or_else(|| panic!("broken payload JSON must fail"))
        )
        .kind,
        AnchorFailureKind::InvalidProof
    );

    let mut mutated_salt = valid_package.clone();
    mutated_salt.salt = hex_text(&[0xFF; 32]);
    let salt_check = must(verify_proof_package(&chain, &mutated_salt).await);
    assert!(!salt_check.leaf_matches);
    assert!(!salt_check.is_valid());

    let mut mutated_leaf = valid_package.clone();
    mutated_leaf.leaf = hex_text(&[0xEE; 32]);
    let leaf_check = must(verify_proof_package(&chain, &mutated_leaf).await);
    assert!(!leaf_check.leaf_matches);
    assert!(!leaf_check.is_valid());

    let mut mutated_root = valid_package.clone();
    mutated_root.merkle_root = hex_text(&[0xDD; 32]);
    let root_check = must(verify_proof_package(&chain, &mutated_root).await);
    assert!(!root_check.root_matches);
    assert!(!root_check.is_valid());

    let mut mutated_proof = valid_package.clone();
    mutated_proof.proof[0] = hex_text(&[0xCC; 32]);
    let proof_check = must(verify_proof_package(&chain, &mutated_proof).await);
    assert!(!proof_check.root_matches);
    assert!(!proof_check.on_chain);
    assert!(!proof_check.is_valid());

    let mut flipped_bitmask = valid_package.clone();
    let current_mask: u64 = must(flipped_bitmask.sibling_on_left.parse());
    flipped_bitmask.sibling_on_left = (current_mask ^ 1).to_string();
    let mask_check = must(verify_proof_package(&chain, &flipped_bitmask).await);
    assert!(!mask_check.root_matches);
    assert!(!mask_check.on_chain);
    assert!(!mask_check.is_valid());

    let out_of_range_bit = 1_u64 << valid_package.proof.len();
    for bad_mask in [
        out_of_range_bit.to_string(),
        "-1".to_string(),
        "18446744073709551616".to_string(),
        "0x0".to_string(),
        "not_a_number".to_string(),
        String::new(),
    ] {
        let mut package = valid_package.clone();
        package.sibling_on_left = bad_mask.clone();
        let error = verify_proof_package(&chain, &package)
            .await
            .err()
            .unwrap_or_else(|| panic!("bad sibling_on_left {bad_mask:?} must fail"));
        assert_eq!(anchor_failure(error).kind, AnchorFailureKind::InvalidProof);
    }

    let mut too_long_proof = valid_package.clone();
    too_long_proof.proof = vec![hex_text(&[0x01; 32]); MAX_PROOF_SIBLINGS + 1];
    too_long_proof.sibling_on_left = "0".to_string();
    assert_eq!(
        anchor_failure(
            verify_proof_package(&chain, &too_long_proof)
                .await
                .err()
                .unwrap_or_else(|| panic!("proof > 64 must fail"))
        )
        .kind,
        AnchorFailureKind::InvalidProof
    );

    let mut wrong_seq = valid_package.clone();
    wrong_seq.seq = 2;
    assert_eq!(
        anchor_failure(
            verify_proof_package(&chain, &wrong_seq)
                .await
                .err()
                .unwrap_or_else(|| panic!("seq mismatch must fail"))
        )
        .kind,
        AnchorFailureKind::InvalidProof
    );

    let mut wrong_hash_version = valid_package.clone();
    wrong_hash_version.hash_version = 1;
    assert_eq!(
        anchor_failure(
            verify_proof_package(&chain, &wrong_hash_version)
                .await
                .err()
                .unwrap_or_else(|| panic!("hash_version mismatch must fail"))
        )
        .kind,
        AnchorFailureKind::InvalidProof
    );

    let mut wrong_package_version = valid_package.clone();
    wrong_package_version.version = PROOF_PACKAGE_VERSION + 1;
    assert_eq!(
        anchor_failure(
            verify_proof_package(&chain, &wrong_package_version)
                .await
                .err()
                .unwrap_or_else(|| panic!("unknown package version must fail"))
        )
        .kind,
        AnchorFailureKind::InvalidProof
    );

    let mut wrong_stream = valid_package.clone();
    wrong_stream.stream = MAX_STREAM + 1;
    assert_eq!(
        anchor_failure(
            verify_proof_package(&chain, &wrong_stream)
                .await
                .err()
                .unwrap_or_else(|| panic!("stream > MAX_STREAM must fail"))
        )
        .kind,
        AnchorFailureKind::InvalidProof
    );

    let mut zero_batch = valid_package.clone();
    zero_batch.batch_id = 0;
    assert_eq!(
        anchor_failure(
            verify_proof_package(&chain, &zero_batch)
                .await
                .err()
                .unwrap_or_else(|| panic!("batch_id 0 must fail"))
        )
        .kind,
        AnchorFailureKind::InvalidProof
    );

    let mut wrong_contract = valid_package.clone();
    wrong_contract.contract = OTHER_CONTRACT_HEX.to_string();
    assert_eq!(
        anchor_failure(
            verify_proof_package(&chain, &wrong_contract)
                .await
                .err()
                .unwrap_or_else(|| panic!("contract mismatch must fail"))
        )
        .kind,
        AnchorFailureKind::InvalidProof
    );

    let mut wrong_chain = valid_package.clone();
    wrong_chain.chain_id = 999;
    assert_eq!(
        anchor_failure(
            verify_proof_package(&chain, &wrong_chain)
                .await
                .err()
                .unwrap_or_else(|| panic!("chain_id mismatch must fail"))
        )
        .kind,
        AnchorFailureKind::Chain(ChainErrorKind::WrongChain)
    );

    let mut package_json: serde_json::Value = must(serde_json::to_value(&valid_package));
    if let Some(object) = package_json.as_object_mut() {
        object.insert("injected_field".to_string(), serde_json::json!(true));
    }
    let unknown_field_result: Result<ProofPackage, _> = serde_json::from_value(package_json);
    assert!(
        unknown_field_result.is_err(),
        "ProofPackage must deny unknown fields"
    );

    let rejecting_chain =
        ScriptedChain::new(TEST_CHAIN_ID, test_contract(), OnChainStream::default())
            .with_verify_leaf_override(false);
    let on_chain_false = must(verify_proof_package(&rejecting_chain, &valid_package).await);
    assert!(on_chain_false.leaf_matches);
    assert!(on_chain_false.root_matches);
    assert!(!on_chain_false.on_chain);
    assert!(!on_chain_false.is_valid());
}

#[test]
fn anchor_config_validate_rejects_zero_contract_from_bytes() {
    let zero_contract_config = AnchorConfig {
        contract: ContractAddress::from_bytes([0u8; 20]),
        ..valid_config()
    };
    assert!(
        zero_contract_config.validate().is_err(),
        "AnchorConfig::validate must reject zero ContractAddress created via from_bytes"
    );
}

#[test]
fn anchor_config_validate_rejects_empty_host_and_embedded_credentials() {
    for unsafe_url in [
        "http://",
        "https://",
        "https:///",
        "https://?api_key=secret",
        "https://#fragment",
        "https://user:secret_pass@rpc.example.com/evm",
        "https://token_only@rpc.example.com/evm",
    ] {
        let config = AnchorConfig {
            rpc_url: unsafe_url.to_string(),
            ..valid_config()
        };
        assert!(
            config.validate().is_err(),
            "AnchorConfig::validate must reject unsafe/malformed RPC URL: {unsafe_url}"
        );
    }
}

#[tokio::test]
async fn verify_history_and_cycle_reject_inconsistent_stream_state() {
    let ledger = seeded_ledger(2).await;
    let store = configured_store().await;
    let clock = FixedClock::new(base_time());

    let inconsistent_stream_chain = ScriptedChain::new(
        TEST_CHAIN_ID,
        test_contract(),
        OnChainStream {
            last_batch_id: 0,
            last_to_seq: 1,
        },
    );
    let history_result =
        verify_history_against_chain(&ledger, &store, &inconsistent_stream_chain, LEDGER_STREAM)
            .await;
    assert!(
        matches!(
            history_result,
            Err(AppError::Anchor(AnchorFailure {
                kind: AnchorFailureKind::Alarm,
                ..
            }))
        ),
        "verify_history_against_chain must raise Alarm when last_batch_id == 0 but last_to_seq > 0, got {history_result:?}"
    );

    let cycle_result = run_anchor_cycle(
        &ledger,
        &store,
        &inconsistent_stream_chain,
        &NoopSleeper,
        &clock,
        LEDGER_STREAM,
    )
    .await;
    assert!(
        matches!(
            cycle_result,
            Err(AppError::Anchor(AnchorFailure {
                kind: AnchorFailureKind::Alarm,
                ..
            }))
        ),
        "run_anchor_cycle must raise Alarm when last_batch_id == 0 but last_to_seq > 0, got {cycle_result:?}"
    );
    assert_eq!(inconsistent_stream_chain.submission_count(), 0);
}

#[tokio::test]
async fn sync_with_chain_rejects_overlapping_or_non_contiguous_batches() {
    let ledger = seeded_ledger(2).await;
    let events = ledger.snapshot();
    let clock = FixedClock::new(base_time());
    let full_root = must(merkle_root(&[events[0].leaf_hash, events[1].leaf_hash]));
    let overlapping_chain = ScriptedChain::new(
        TEST_CHAIN_ID,
        test_contract(),
        OnChainStream {
            last_batch_id: 2,
            last_to_seq: 2,
        },
    )
    .with_anchor(
        LEDGER_STREAM,
        1,
        OnChainAnchor {
            from_seq: 1,
            to_seq: 2,
            timestamp: 1_767_225_601,
            block_number: 10,
            merkle_root: full_root,
            head_hash: events[1].chain_hash,
        },
    )
    .with_anchor(
        LEDGER_STREAM,
        2,
        OnChainAnchor {
            from_seq: 1,
            to_seq: 2,
            timestamp: 1_767_225_602,
            block_number: 11,
            merkle_root: full_root,
            head_hash: events[1].chain_hash,
        },
    );
    let fresh_store = configured_store().await;
    let overlap_result = run_anchor_cycle(
        &ledger,
        &fresh_store,
        &overlapping_chain,
        &NoopSleeper,
        &clock,
        LEDGER_STREAM,
    )
    .await;
    assert!(
        matches!(
            overlap_result,
            Err(AppError::Anchor(AnchorFailure {
                kind: AnchorFailureKind::Alarm,
                ..
            }))
        ),
        "sync_with_chain must raise Alarm on overlapping/non-contiguous on-chain batches, got {overlap_result:?}"
    );
}

#[tokio::test]
async fn run_anchor_cycle_raises_alarm_when_chain_diverges_from_existing_confirmed_batch() {
    let ledger = seeded_ledger(2).await;
    let events = ledger.snapshot();
    let store = configured_store().await;
    let chain = FakeChainAnchor::new(TEST_CHAIN_ID, test_contract());
    let clock = FixedClock::new(base_time());

    must(run_anchor_cycle(&ledger, &store, &chain, &NoopSleeper, &clock, LEDGER_STREAM).await);

    let reanchored_single_root = must(merkle_root(&[events[0].leaf_hash]));
    let diverged_chain = ScriptedChain::new(
        TEST_CHAIN_ID,
        test_contract(),
        OnChainStream {
            last_batch_id: 1,
            last_to_seq: 1,
        },
    )
    .with_anchor(
        LEDGER_STREAM,
        1,
        OnChainAnchor {
            from_seq: 1,
            to_seq: 1,
            timestamp: 1_767_225_650,
            block_number: 5,
            merkle_root: reanchored_single_root,
            head_hash: events[0].chain_hash,
        },
    );

    let diverged_result = run_anchor_cycle(
        &ledger,
        &store,
        &diverged_chain,
        &NoopSleeper,
        &clock,
        LEDGER_STREAM,
    )
    .await;
    assert!(
        matches!(
            diverged_result,
            Err(AppError::Anchor(AnchorFailure {
                kind: AnchorFailureKind::Alarm,
                ..
            }))
        ),
        "run_anchor_cycle must raise Alarm when DB CONFIRMED batch 1 (1..=2) disagrees with chain batch 1 (1..=1), got {diverged_result:?}"
    );
    assert_eq!(diverged_chain.submission_count(), 0);
}

#[tokio::test]
async fn sync_with_chain_clears_reverted_tx_hash_when_confirming_previously_failed_batch() {
    let ledger = seeded_ledger(2).await;
    let events = ledger.snapshot();
    let store = configured_store().await;
    let clock = FixedClock::new(base_time());
    let key = AnchorKey {
        chain_id: TEST_CHAIN_ID,
        contract: test_contract(),
        stream: LEDGER_STREAM,
        batch_id: 1,
    };
    let reverted_tx_hash = [0x9F; 32];
    must(store.upsert_pending(&sample_record(key, 1, 2)).await);
    must(store.mark_submitted(key, reverted_tx_hash).await);
    must(store.mark_failed(key, "tx revert di blok 50").await);

    let real_root = must(merkle_root(&[events[0].leaf_hash, events[1].leaf_hash]));
    let synced_chain = ScriptedChain::new(
        TEST_CHAIN_ID,
        test_contract(),
        OnChainStream {
            last_batch_id: 1,
            last_to_seq: 2,
        },
    )
    .with_anchor(
        LEDGER_STREAM,
        1,
        OnChainAnchor {
            from_seq: 1,
            to_seq: 2,
            timestamp: 1_767_225_700,
            block_number: 55,
            merkle_root: real_root,
            head_hash: events[1].chain_hash,
        },
    )
    .with_receipt(
        reverted_tx_hash,
        AnchorReceipt {
            success: false,
            block_number: 50,
            prices: vec![PriceSnapshot {
                perp_index: 0,
                raw_oracle_px: Some(123_456),
            }],
        },
    );

    must(
        run_anchor_cycle(
            &ledger,
            &store,
            &synced_chain,
            &NoopSleeper,
            &clock,
            LEDGER_STREAM,
        )
        .await,
    );

    let records = must(
        store
            .anchors(TEST_CHAIN_ID, test_contract(), LEDGER_STREAM)
            .await,
    );
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].status, AnchorStatus::Confirmed);
    assert_ne!(
        records[0].tx_hash,
        Some(reverted_tx_hash),
        "CONFIRMED row must not retain tx_hash from a previously FAILED/reverted transaction"
    );
    assert!(
        must(store.prices(key)).is_empty(),
        "prices from a reverted receipt must not be saved when syncing a FAILED row"
    );
}

#[tokio::test]
async fn concurrent_run_anchor_cycle_calls_only_allow_one_winner_and_reject_others_as_busy() {
    let ledger = Arc::new(seeded_ledger(2).await);
    let store = Arc::new(configured_store().await);
    let chain = Arc::new(FakeChainAnchor::new(TEST_CHAIN_ID, test_contract()));
    let clock = Arc::new(FixedClock::new(base_time()));

    struct YieldingSleeper;
    impl Sleeper for YieldingSleeper {
        async fn sleep(&self, _duration: Duration) {
            tokio::task::yield_now().await;
        }
    }

    let barrier = Arc::new(tokio::sync::Barrier::new(4));
    let mut handles = Vec::new();
    for _ in 0..4 {
        let ledger_clone = Arc::clone(&ledger);
        let store_clone = Arc::clone(&store);
        let chain_clone = Arc::clone(&chain);
        let clock_clone = Arc::clone(&clock);
        let sync_barrier = Arc::clone(&barrier);
        handles.push(tokio::spawn(async move {
            sync_barrier.wait().await;
            run_anchor_cycle(
                ledger_clone.as_ref(),
                store_clone.as_ref(),
                chain_clone.as_ref(),
                &YieldingSleeper,
                clock_clone.as_ref(),
                LEDGER_STREAM,
            )
            .await
        }));
    }

    let mut confirmed = 0usize;
    let mut busy_or_noop = 0usize;
    for handle in handles {
        match handle
            .await
            .unwrap_or_else(|error| panic!("join failed: {error}"))
        {
            Ok(AnchorCycleOutcome::Confirmed { .. }) => confirmed += 1,
            Ok(AnchorCycleOutcome::NothingToAnchor { .. }) => busy_or_noop += 1,
            Err(AppError::Anchor(AnchorFailure {
                kind: AnchorFailureKind::Busy,
                ..
            })) => busy_or_noop += 1,
            other => panic!("unexpected concurrent outcome: {other:?}"),
        }
    }
    assert_eq!(confirmed, 1);
    assert_eq!(busy_or_noop, 3);
    assert_eq!(must(chain.submissions()), 1);
}

#[test]
fn anchor_config_validate_allows_at_sign_in_path_or_query_while_blocking_authority_at_sign() {
    for allowed_url in [
        "https://rpc.example.com/v2/@team/evm",
        "https://rpc.example.com/evm?owner=ops@example.com",
        "https://rpc.example.com/evm#section@1",
    ] {
        let config = AnchorConfig {
            rpc_url: allowed_url.to_string(),
            ..valid_config()
        };
        assert!(
            config.validate().is_ok(),
            "AnchorConfig::validate should allow @ outside authority: {allowed_url}"
        );
    }

    for rejected_url in [
        "https://@rpc.example.com/evm",
        "https://user:@rpc.example.com/evm",
        "https://:pass@rpc.example.com/evm",
        "http://user:pass@127.0.0.1:8545/evm",
    ] {
        let config = AnchorConfig {
            rpc_url: rejected_url.to_string(),
            ..valid_config()
        };
        assert!(
            config.validate().is_err(),
            "AnchorConfig::validate must reject @ inside authority: {rejected_url}"
        );
    }
}

#[tokio::test]
async fn checks_and_sync_reject_stream_invariants_gaps_inverted_ranges_and_tail_mismatch() {
    let ledger = seeded_ledger(4).await;
    let events = ledger.snapshot();
    let clock = FixedClock::new(base_time());

    for bad_stream in [
        OnChainStream {
            last_batch_id: 1,
            last_to_seq: 0,
        },
        OnChainStream {
            last_batch_id: 3,
            last_to_seq: 2,
        },
    ] {
        let store = configured_store().await;
        let chain = ScriptedChain::new(TEST_CHAIN_ID, test_contract(), bad_stream);
        let cycle_error =
            run_anchor_cycle(&ledger, &store, &chain, &NoopSleeper, &clock, LEDGER_STREAM)
                .await
                .err()
                .unwrap_or_else(|| panic!("expected Alarm for {bad_stream:?}"));
        assert_eq!(anchor_failure(cycle_error).kind, AnchorFailureKind::Alarm);
        let history_error = verify_history_against_chain(&ledger, &store, &chain, LEDGER_STREAM)
            .await
            .err()
            .unwrap_or_else(|| panic!("expected verify_history Alarm for {bad_stream:?}"));
        assert_eq!(anchor_failure(history_error).kind, AnchorFailureKind::Alarm);
    }

    let root_first = must(merkle_root(&[events[0].leaf_hash]));
    let root_third = must(merkle_root(&[events[2].leaf_hash]));
    let gapped_chain = ScriptedChain::new(
        TEST_CHAIN_ID,
        test_contract(),
        OnChainStream {
            last_batch_id: 2,
            last_to_seq: 3,
        },
    )
    .with_anchor(
        LEDGER_STREAM,
        1,
        OnChainAnchor {
            from_seq: 1,
            to_seq: 1,
            timestamp: 1_767_225_601,
            block_number: 10,
            merkle_root: root_first,
            head_hash: events[0].chain_hash,
        },
    )
    .with_anchor(
        LEDGER_STREAM,
        2,
        OnChainAnchor {
            from_seq: 3,
            to_seq: 3,
            timestamp: 1_767_225_602,
            block_number: 11,
            merkle_root: root_third,
            head_hash: events[2].chain_hash,
        },
    );
    let gap_store = configured_store().await;
    let gap_error = run_anchor_cycle(
        &ledger,
        &gap_store,
        &gapped_chain,
        &NoopSleeper,
        &clock,
        LEDGER_STREAM,
    )
    .await
    .err()
    .unwrap_or_else(|| panic!("expected Alarm on batch gap"));
    assert_eq!(anchor_failure(gap_error).kind, AnchorFailureKind::Alarm);

    let inverted_chain = ScriptedChain::new(
        TEST_CHAIN_ID,
        test_contract(),
        OnChainStream {
            last_batch_id: 1,
            last_to_seq: 2,
        },
    )
    .with_anchor(
        LEDGER_STREAM,
        1,
        OnChainAnchor {
            from_seq: 2,
            to_seq: 1,
            timestamp: 1_767_225_601,
            block_number: 10,
            merkle_root: root_first,
            head_hash: events[0].chain_hash,
        },
    );
    let inverted_store = configured_store().await;
    let inverted_error = run_anchor_cycle(
        &ledger,
        &inverted_store,
        &inverted_chain,
        &NoopSleeper,
        &clock,
        LEDGER_STREAM,
    )
    .await
    .err()
    .unwrap_or_else(|| panic!("expected Alarm on inverted from_seq > to_seq"));
    assert_eq!(
        anchor_failure(inverted_error).kind,
        AnchorFailureKind::Alarm
    );

    let tail_mismatch_chain = ScriptedChain::new(
        TEST_CHAIN_ID,
        test_contract(),
        OnChainStream {
            last_batch_id: 1,
            last_to_seq: 2,
        },
    )
    .with_anchor(
        LEDGER_STREAM,
        1,
        OnChainAnchor {
            from_seq: 1,
            to_seq: 1,
            timestamp: 1_767_225_601,
            block_number: 10,
            merkle_root: root_first,
            head_hash: events[0].chain_hash,
        },
    );
    let tail_store = configured_store().await;
    let tail_error = run_anchor_cycle(
        &ledger,
        &tail_store,
        &tail_mismatch_chain,
        &NoopSleeper,
        &clock,
        LEDGER_STREAM,
    )
    .await
    .err()
    .unwrap_or_else(|| panic!("expected Alarm on tail last_to_seq mismatch"));
    assert_eq!(anchor_failure(tail_error).kind, AnchorFailureKind::Alarm);
}

#[tokio::test]
async fn in_memory_anchor_store_save_prices_does_not_overwrite_and_mark_confirmed_clears_tx_hash() {
    let store = InMemoryAnchorStore::default();
    let failed_key = AnchorKey {
        chain_id: TEST_CHAIN_ID,
        contract: test_contract(),
        stream: LEDGER_STREAM,
        batch_id: 1,
    };
    let pending_key = AnchorKey {
        batch_id: 2,
        ..failed_key
    };
    let submitted_key = AnchorKey {
        batch_id: 3,
        ..failed_key
    };

    must(store.upsert_pending(&sample_record(failed_key, 1, 2)).await);
    must(store.mark_submitted(failed_key, [0x41; 32]).await);
    must(store.mark_failed(failed_key, "reverted").await);
    must(
        store
            .mark_confirmed(failed_key, sample_confirmation(1, 2))
            .await,
    );

    must(
        store
            .upsert_pending(&sample_record(pending_key, 3, 4))
            .await,
    );
    must(
        store
            .mark_confirmed(pending_key, sample_confirmation(3, 4))
            .await,
    );

    let confirmed_tx = [0x42; 32];
    must(
        store
            .upsert_pending(&sample_record(submitted_key, 5, 6))
            .await,
    );
    must(store.mark_submitted(submitted_key, confirmed_tx).await);
    must(
        store
            .mark_confirmed(submitted_key, sample_confirmation(5, 6))
            .await,
    );

    let rows = must(
        store
            .anchors(TEST_CHAIN_ID, test_contract(), LEDGER_STREAM)
            .await,
    );
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].tx_hash, None);
    assert_eq!(rows[1].tx_hash, None);
    assert_eq!(rows[2].tx_hash, Some(confirmed_tx));

    must(
        store
            .save_prices(
                failed_key,
                &[
                    PriceSnapshot {
                        perp_index: 0,
                        raw_oracle_px: Some(100),
                    },
                    PriceSnapshot {
                        perp_index: 3,
                        raw_oracle_px: None,
                    },
                ],
            )
            .await,
    );
    must(
        store
            .save_prices(
                failed_key,
                &[
                    PriceSnapshot {
                        perp_index: 0,
                        raw_oracle_px: Some(999),
                    },
                    PriceSnapshot {
                        perp_index: 3,
                        raw_oracle_px: Some(500),
                    },
                    PriceSnapshot {
                        perp_index: 5,
                        raw_oracle_px: Some(777),
                    },
                ],
            )
            .await,
    );
    assert_eq!(
        must(store.prices(failed_key)),
        vec![
            PriceSnapshot {
                perp_index: 0,
                raw_oracle_px: Some(100),
            },
            PriceSnapshot {
                perp_index: 3,
                raw_oracle_px: None,
            },
            PriceSnapshot {
                perp_index: 5,
                raw_oracle_px: Some(777),
            },
        ]
    );
}

#[tokio::test]
async fn resolve_open_record_rejects_overlapping_or_gapped_anchor_on_chain() {
    let ledger = seeded_ledger(4).await;
    let events = ledger.snapshot();
    let clock = FixedClock::new(base_time());
    let store = configured_store().await;

    let first_root = must(merkle_root(&[events[0].leaf_hash, events[1].leaf_hash]));
    let batch_one_key = AnchorKey {
        chain_id: TEST_CHAIN_ID,
        contract: test_contract(),
        stream: LEDGER_STREAM,
        batch_id: 1,
    };
    must(
        store
            .upsert_pending(&sample_record(batch_one_key, 1, 2))
            .await,
    );
    must(
        store
            .mark_confirmed(
                batch_one_key,
                ChainConfirmation {
                    from_seq: 1,
                    to_seq: 2,
                    merkle_root: first_root,
                    head_hash: events[1].chain_hash,
                    block_number: 10,
                    block_time: Some(base_time()),
                },
            )
            .await,
    );

    let batch_two_key = AnchorKey {
        batch_id: 2,
        ..batch_one_key
    };
    let submitted_tx = [0x55; 32];
    must(
        store
            .upsert_pending(&sample_record(batch_two_key, 3, 4))
            .await,
    );
    must(store.mark_submitted(batch_two_key, submitted_tx).await);

    let overlapping_open_chain = ScriptedChain::new(
        TEST_CHAIN_ID,
        test_contract(),
        OnChainStream {
            last_batch_id: 1,
            last_to_seq: 2,
        },
    )
    .with_anchor(
        LEDGER_STREAM,
        1,
        OnChainAnchor {
            from_seq: 1,
            to_seq: 2,
            timestamp: 1_767_225_601,
            block_number: 10,
            merkle_root: first_root,
            head_hash: events[1].chain_hash,
        },
    )
    .with_anchor(
        LEDGER_STREAM,
        2,
        OnChainAnchor {
            from_seq: 1,
            to_seq: 2,
            timestamp: 1_767_225_620,
            block_number: 20,
            merkle_root: first_root,
            head_hash: events[1].chain_hash,
        },
    )
    .with_receipt(
        submitted_tx,
        AnchorReceipt {
            success: true,
            block_number: 20,
            prices: Vec::new(),
        },
    );

    let result = run_anchor_cycle(
        &ledger,
        &store,
        &overlapping_open_chain,
        &NoopSleeper,
        &clock,
        LEDGER_STREAM,
    )
    .await;
    assert!(
        matches!(
            result,
            Err(AppError::Anchor(AnchorFailure {
                kind: AnchorFailureKind::Alarm,
                ..
            }))
        ),
        "resolve_open_record must raise Alarm when on-chain anchor for open SUBMITTED batch overlaps batch 1, got {result:?}"
    );
}

#[tokio::test]
async fn sync_with_chain_clears_reverted_or_missing_tx_hash_when_confirming_submitted_batch() {
    let ledger = seeded_ledger(2).await;
    let events = ledger.snapshot();
    let real_root = must(merkle_root(&[events[0].leaf_hash, events[1].leaf_hash]));
    let clock = FixedClock::new(base_time());

    for (label, receipt_outcome) in [
        (
            "reverted receipt",
            Some(AnchorReceipt {
                success: false,
                block_number: 50,
                prices: vec![PriceSnapshot {
                    perp_index: 0,
                    raw_oracle_px: Some(123_456),
                }],
            }),
        ),
        ("missing receipt", None),
    ] {
        let store = configured_store().await;
        let key = AnchorKey {
            chain_id: TEST_CHAIN_ID,
            contract: test_contract(),
            stream: LEDGER_STREAM,
            batch_id: 1,
        };
        let stale_tx_hash = [0x8E; 32];
        must(store.upsert_pending(&sample_record(key, 1, 2)).await);
        must(store.mark_submitted(key, stale_tx_hash).await);

        let mut synced_chain = ScriptedChain::new(
            TEST_CHAIN_ID,
            test_contract(),
            OnChainStream {
                last_batch_id: 1,
                last_to_seq: 2,
            },
        )
        .with_anchor(
            LEDGER_STREAM,
            1,
            OnChainAnchor {
                from_seq: 1,
                to_seq: 2,
                timestamp: 1_767_225_700,
                block_number: 55,
                merkle_root: real_root,
                head_hash: events[1].chain_hash,
            },
        );
        if let Some(receipt) = receipt_outcome {
            synced_chain = synced_chain.with_receipt(stale_tx_hash, receipt);
        }

        must(
            run_anchor_cycle(
                &ledger,
                &store,
                &synced_chain,
                &NoopSleeper,
                &clock,
                LEDGER_STREAM,
            )
            .await,
        );

        let records = must(
            store
                .anchors(TEST_CHAIN_ID, test_contract(), LEDGER_STREAM)
                .await,
        );
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].status, AnchorStatus::Confirmed);
        assert_eq!(
            records[0].tx_hash, None,
            "CONFIRMED row must clear tx_hash when syncing SUBMITTED batch with {label}"
        );
        assert!(
            must(store.prices(key)).is_empty(),
            "prices must not be saved when syncing SUBMITTED batch with {label}"
        );
    }
}

#[tokio::test]
async fn check_latest_head_and_cycle_reject_first_batch_not_starting_at_seq_one() {
    let ledger = seeded_ledger(3).await;
    let events = ledger.snapshot();
    let store = configured_store().await;
    let clock = FixedClock::new(base_time());
    let skipped_root = must(merkle_root(&[events[1].leaf_hash, events[2].leaf_hash]));

    let skipped_first_chain = ScriptedChain::new(
        TEST_CHAIN_ID,
        test_contract(),
        OnChainStream {
            last_batch_id: 1,
            last_to_seq: 3,
        },
    )
    .with_anchor(
        LEDGER_STREAM,
        1,
        OnChainAnchor {
            from_seq: 2,
            to_seq: 3,
            timestamp: 1_767_225_601,
            block_number: 15,
            merkle_root: skipped_root,
            head_hash: events[2].chain_hash,
        },
    );

    let history_error =
        verify_history_against_chain(&ledger, &store, &skipped_first_chain, LEDGER_STREAM)
            .await
            .err()
            .unwrap_or_else(|| {
                panic!("verify_history_against_chain must reject batch 1 starting at seq 2")
            });
    assert_eq!(anchor_failure(history_error).kind, AnchorFailureKind::Alarm);

    let cycle_error = run_anchor_cycle(
        &ledger,
        &store,
        &skipped_first_chain,
        &NoopSleeper,
        &clock,
        LEDGER_STREAM,
    )
    .await
    .err()
    .unwrap_or_else(|| panic!("run_anchor_cycle must reject batch 1 starting at seq 2"));
    assert_eq!(anchor_failure(cycle_error).kind, AnchorFailureKind::Alarm);
    assert_eq!(skipped_first_chain.submission_count(), 0);
}

#[tokio::test]
async fn mismatched_receipt_block_clears_tx_hash_and_skips_prices_in_sync_and_confirm_receipt() {
    let ledger = seeded_ledger(4).await;
    let events = ledger.snapshot();
    let clock = FixedClock::new(base_time());
    let first_root = must(merkle_root(&[events[0].leaf_hash, events[1].leaf_hash]));
    let second_root = must(merkle_root(&[events[2].leaf_hash, events[3].leaf_hash]));

    let sync_store = configured_store().await;
    let sync_key = AnchorKey {
        chain_id: TEST_CHAIN_ID,
        contract: test_contract(),
        stream: LEDGER_STREAM,
        batch_id: 1,
    };
    let wrong_block_sync_tx = [0x6A; 32];
    let mut sync_record = sample_record(sync_key, 1, 2);
    sync_record.merkle_root = first_root;
    sync_record.head_hash = events[1].chain_hash;
    must(sync_store.upsert_pending(&sync_record).await);
    must(
        sync_store
            .mark_submitted(sync_key, wrong_block_sync_tx)
            .await,
    );

    let sync_chain = ScriptedChain::new(
        TEST_CHAIN_ID,
        test_contract(),
        OnChainStream {
            last_batch_id: 1,
            last_to_seq: 2,
        },
    )
    .with_anchor(
        LEDGER_STREAM,
        1,
        OnChainAnchor {
            from_seq: 1,
            to_seq: 2,
            timestamp: 1_767_225_700,
            block_number: 55,
            merkle_root: first_root,
            head_hash: events[1].chain_hash,
        },
    )
    .with_receipt(
        wrong_block_sync_tx,
        AnchorReceipt {
            success: true,
            block_number: 50,
            prices: vec![PriceSnapshot {
                perp_index: 0,
                raw_oracle_px: Some(777_000),
            }],
        },
    );

    let sync_outcome = must(
        run_anchor_cycle(
            &ledger,
            &sync_store,
            &sync_chain,
            &NoopSleeper,
            &clock,
            LEDGER_STREAM,
        )
        .await,
    );
    assert!(matches!(
        sync_outcome,
        AnchorCycleOutcome::Confirmed {
            batch_id: 2,
            synced_batches: 1,
            ..
        }
    ));
    let sync_rows = must(
        sync_store
            .anchors(TEST_CHAIN_ID, test_contract(), LEDGER_STREAM)
            .await,
    );
    assert_eq!(sync_rows[0].key, sync_key);
    assert_eq!(sync_rows[0].status, AnchorStatus::Confirmed);
    assert_eq!(sync_rows[0].block_number, Some(55));
    assert_eq!(
        sync_rows[0].tx_hash, None,
        "sync_with_chain must clear tx_hash when receipt block differs from anchored block"
    );
    assert!(
        must(sync_store.prices(sync_key)).is_empty(),
        "sync_with_chain must not save prices from receipt in a different block"
    );

    let open_store = configured_store().await;
    let batch_one_key = AnchorKey {
        chain_id: TEST_CHAIN_ID,
        contract: test_contract(),
        stream: LEDGER_STREAM,
        batch_id: 1,
    };
    let batch_two_key = AnchorKey {
        batch_id: 2,
        ..batch_one_key
    };
    must(
        open_store
            .upsert_pending(&sample_record(batch_one_key, 1, 2))
            .await,
    );
    must(
        open_store
            .mark_confirmed(
                batch_one_key,
                ChainConfirmation {
                    from_seq: 1,
                    to_seq: 2,
                    merkle_root: first_root,
                    head_hash: events[1].chain_hash,
                    block_number: 10,
                    block_time: Some(base_time()),
                },
            )
            .await,
    );
    let wrong_block_open_tx = [0x6B; 32];
    let mut batch_two_record = sample_record(batch_two_key, 3, 4);
    batch_two_record.merkle_root = second_root;
    batch_two_record.head_hash = events[3].chain_hash;
    must(open_store.upsert_pending(&batch_two_record).await);
    must(
        open_store
            .mark_submitted(batch_two_key, wrong_block_open_tx)
            .await,
    );

    let open_chain = ScriptedChain::new(
        TEST_CHAIN_ID,
        test_contract(),
        OnChainStream {
            last_batch_id: 1,
            last_to_seq: 2,
        },
    )
    .with_anchor(
        LEDGER_STREAM,
        1,
        OnChainAnchor {
            from_seq: 1,
            to_seq: 2,
            timestamp: 1_767_225_601,
            block_number: 10,
            merkle_root: first_root,
            head_hash: events[1].chain_hash,
        },
    )
    .with_anchor(
        LEDGER_STREAM,
        2,
        OnChainAnchor {
            from_seq: 3,
            to_seq: 4,
            timestamp: 1_767_225_625,
            block_number: 25,
            merkle_root: second_root,
            head_hash: events[3].chain_hash,
        },
    )
    .with_receipt(
        wrong_block_open_tx,
        AnchorReceipt {
            success: true,
            block_number: 20,
            prices: vec![PriceSnapshot {
                perp_index: 0,
                raw_oracle_px: Some(888_000),
            }],
        },
    );

    let open_outcome = must(
        run_anchor_cycle(
            &ledger,
            &open_store,
            &open_chain,
            &NoopSleeper,
            &clock,
            LEDGER_STREAM,
        )
        .await,
    );
    assert_eq!(
        open_outcome,
        AnchorCycleOutcome::Confirmed {
            batch_id: 2,
            from_seq: 3,
            to_seq: 4,
            block_number: 25,
            synced_batches: 0,
        }
    );
    assert_eq!(open_chain.submission_count(), 0);
    let open_rows = must(
        open_store
            .anchors(TEST_CHAIN_ID, test_contract(), LEDGER_STREAM)
            .await,
    );
    assert_eq!(open_rows.len(), 2);
    assert_eq!(open_rows[1].key, batch_two_key);
    assert_eq!(open_rows[1].status, AnchorStatus::Confirmed);
    assert_eq!(open_rows[1].block_number, Some(25));
    assert_eq!(
        open_rows[1].tx_hash, None,
        "confirm_receipt must clear tx_hash when receipt block differs from anchored block"
    );
    assert!(
        must(open_store.prices(batch_two_key)).is_empty(),
        "confirm_receipt must not save prices from receipt in a different block"
    );
}

#[test]
fn anchor_config_validate_rejects_colon_prefix_and_backslash_authorities() {
    for rejected_url in [
        "https://:8545",
        "http://:8545/evm",
        "https://:/evm",
        r"https://rpc.example.com\evil",
        r"http://rpc.example.com\evil/evm",
        r"https://\evil.example.com",
    ] {
        let config = AnchorConfig {
            rpc_url: rejected_url.to_string(),
            ..valid_config()
        };
        let error = config
            .validate()
            .err()
            .unwrap_or_else(|| panic!("AnchorConfig::validate must reject {rejected_url:?}"));
        assert_eq!(anchor_failure(error).kind, AnchorFailureKind::InvalidConfig);
    }

    for allowed_url in ["http://[::1]:8545", "https://rpc.example.com:8545/evm"] {
        let config = AnchorConfig {
            rpc_url: allowed_url.to_string(),
            ..valid_config()
        };
        assert!(
            config.validate().is_ok(),
            "AnchorConfig::validate must accept valid authority {allowed_url:?}"
        );
    }
}
