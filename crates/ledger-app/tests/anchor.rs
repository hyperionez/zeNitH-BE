use std::str::FromStr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::Duration;

use chrono::{DateTime, TimeZone, Utc};
use ledger_app::{
    parse_hash, run_anchor_cycle, verify_history_against_chain, verify_proof_package,
    verify_record, AnchorConfig, AnchorCycleOutcome, AnchorFailureKind, AnchorKey, AnchorReceipt,
    AnchorRecord, AnchorStatus, AnchorStore, AnchorSubmission, AppError, ChainAnchor,
    ChainClientError, ChainErrorKind, ChainHistory, Clock, ContractAddress, FakeChainAnchor,
    InMemoryAnchorStore, InMemoryLedgerStore, LedgerStore, OnChainAnchor, OnChainStream,
    PriceSnapshot, ProofCheck, ProofPackage, Sleeper, StoredEvent, LEDGER_STREAM,
    PROOF_PACKAGE_VERSION, RECEIPT_TOTAL_WAIT, SUBMITTED_STALE_AFTER,
};
use ledger_core::{Event, EventType};
use ledger_hash::{verify_proof, Hash, MerkleProof, HASH_VERSION_V1};
use rust_decimal::Decimal;
use serde::Deserialize;
use uuid::Uuid;

const STREAM0_V1_JSON: &str = include_str!("../../../spec/test-vectors/stream0-v1.json");
const STREAM0_V2_JSON: &str = include_str!("../../../spec/test-vectors/stream0-v2.json");
const TEST_CHAIN_ID: u64 = 998;
const TEST_RPC_URL: &str = "https://rpc.example.test/evm";
const TEST_CONTRACT: &str = "0x1111111111111111111111111111111111111111";

#[derive(Deserialize)]
struct VectorEvent {
    amount_usd: String,
    asset: Option<String>,
    event_id: Uuid,
    fee_usd: String,
    note: Option<String>,
    occurred_at: DateTime<Utc>,
    price_usd: Option<String>,
    quantity: Option<String>,
    recorded_at: DateTime<Utc>,
    reverses_seq: Option<u64>,
    seq: u64,
    source: String,
    #[serde(default)]
    to_asset: Option<String>,
    #[serde(default)]
    to_quantity: Option<String>,
    #[serde(rename = "type")]
    event_type: String,
}

#[derive(Deserialize)]
struct VectorRecord {
    #[serde(default)]
    hash_version: Option<u32>,
    event: VectorEvent,
    salt: String,
    payload: String,
    leaf_hash: String,
    chain_hash: String,
}

#[derive(Deserialize)]
struct VectorProof {
    index: usize,
    proof: Vec<String>,
    sibling_on_left: u64,
}

#[derive(Deserialize)]
struct VectorBatch {
    from_seq: u64,
    to_seq: u64,
    merkle_root: String,
    head_hash: String,
    proofs: Vec<VectorProof>,
}

#[derive(Deserialize)]
struct Stream0V1 {
    records: Vec<VectorRecord>,
    batches: Vec<VectorBatch>,
}

#[derive(Deserialize)]
struct Stream0V2Chain {
    name: String,
    records: Vec<VectorRecord>,
    batches: Vec<VectorBatch>,
}

#[derive(Deserialize)]
struct Stream0V2 {
    chains: Vec<Stream0V2Chain>,
}

struct MutableClock {
    current: Mutex<DateTime<Utc>>,
}

impl MutableClock {
    fn new(start: DateTime<Utc>) -> Self {
        Self {
            current: Mutex::new(start),
        }
    }

    fn set(&self, next: DateTime<Utc>) {
        let mut guard = self
            .current
            .lock()
            .unwrap_or_else(|error| panic!("clock mutex poisoned: {error}"));
        *guard = next;
    }
}

impl Clock for MutableClock {
    fn now(&self) -> DateTime<Utc> {
        *self
            .current
            .lock()
            .unwrap_or_else(|error| panic!("clock mutex poisoned: {error}"))
    }
}

#[derive(Default)]
struct RecordingSleeper {
    sleeps: Mutex<Vec<Duration>>,
}

impl RecordingSleeper {
    fn recorded(&self) -> Vec<Duration> {
        self.sleeps
            .lock()
            .unwrap_or_else(|error| panic!("sleeper mutex poisoned: {error}"))
            .clone()
    }
}

impl Sleeper for RecordingSleeper {
    async fn sleep(&self, duration: Duration) {
        self.sleeps
            .lock()
            .unwrap_or_else(|error| panic!("sleeper mutex poisoned: {error}"))
            .push(duration);
    }
}

struct ScriptedReceiptChain {
    inner: FakeChainAnchor,
    scripted_receipts: Mutex<Vec<Result<Option<AnchorReceipt>, ChainClientError>>>,
    receipt_calls: AtomicUsize,
}

impl ScriptedReceiptChain {
    fn new(
        inner: FakeChainAnchor,
        scripted_receipts: Vec<Result<Option<AnchorReceipt>, ChainClientError>>,
    ) -> Self {
        Self {
            inner,
            scripted_receipts: Mutex::new(scripted_receipts),
            receipt_calls: AtomicUsize::new(0),
        }
    }

    fn receipt_call_count(&self) -> usize {
        self.receipt_calls.load(Ordering::SeqCst)
    }
}

impl ChainAnchor for ScriptedReceiptChain {
    async fn chain_id(&self) -> Result<u64, ChainClientError> {
        self.inner.chain_id().await
    }

    fn contract(&self) -> ContractAddress {
        self.inner.contract()
    }

    async fn stream_state(&self, stream: u8) -> Result<OnChainStream, ChainClientError> {
        self.inner.stream_state(stream).await
    }

    async fn anchor_at(
        &self,
        stream: u8,
        batch_id: u64,
    ) -> Result<OnChainAnchor, ChainClientError> {
        self.inner.anchor_at(stream, batch_id).await
    }

    async fn submit_anchor(&self, submission: &AnchorSubmission) -> Result<Hash, ChainClientError> {
        self.inner.submit_anchor(submission).await
    }

    async fn receipt(&self, tx_hash: Hash) -> Result<Option<AnchorReceipt>, ChainClientError> {
        self.receipt_calls.fetch_add(1, Ordering::SeqCst);
        let next = {
            let mut queue = self
                .scripted_receipts
                .lock()
                .unwrap_or_else(|error| panic!("scripted receipts mutex poisoned: {error}"));
            if queue.is_empty() {
                None
            } else {
                Some(queue.remove(0))
            }
        };
        match next {
            Some(response) => response,
            None => self.inner.receipt(tx_hash).await,
        }
    }

    async fn verify_leaf(
        &self,
        stream: u8,
        batch_id: u64,
        leaf: Hash,
        proof: &MerkleProof,
    ) -> Result<bool, ChainClientError> {
        self.inner.verify_leaf(stream, batch_id, leaf, proof).await
    }
}

fn parse_decimal(text: &str) -> Decimal {
    Decimal::from_str(text).unwrap_or_else(|error| panic!("invalid decimal {text}: {error}"))
}

fn parse_event_type(name: &str) -> EventType {
    match name {
        "BUY" => EventType::Buy,
        "SELL" => EventType::Sell,
        "DEPOSIT" => EventType::Deposit,
        "WITHDRAW" => EventType::Withdraw,
        "LOSS" => EventType::Loss,
        "PROFIT" => EventType::Profit,
        "REVERSAL" => EventType::Reversal,
        "FIAT_BUY" => EventType::FiatBuy,
        "FIAT_SELL" => EventType::FiatSell,
        "AIRDROP" => EventType::Airdrop,
        "COIN_LOSS" => EventType::CoinLoss,
        "SWAP" => EventType::Swap,
        other => panic!("unknown event type {other}"),
    }
}

fn must_hash(hex: &str) -> Hash {
    parse_hash(hex).unwrap_or_else(|| panic!("invalid hash {hex}"))
}

fn must_contract(hex: &str) -> ContractAddress {
    hex.parse()
        .unwrap_or_else(|error| panic!("invalid contract {hex}: {error}"))
}

fn test_config(perp_indices: Vec<u32>) -> AnchorConfig {
    AnchorConfig {
        rpc_url: TEST_RPC_URL.to_string(),
        chain_id: TEST_CHAIN_ID,
        contract: must_contract(TEST_CONTRACT),
        perp_indices,
    }
}

fn base_time() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 6, 1, 12, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("invalid base timestamp"))
}

fn to_stored_event(record: &VectorRecord, default_version: u32) -> StoredEvent {
    StoredEvent {
        event: Event {
            seq: record.event.seq,
            event_type: parse_event_type(&record.event.event_type),
            asset: record.event.asset.clone(),
            quantity: record.event.quantity.as_deref().map(parse_decimal),
            price_usd: record.event.price_usd.as_deref().map(parse_decimal),
            amount_usd: parse_decimal(&record.event.amount_usd),
            fee_usd: parse_decimal(&record.event.fee_usd),
            note: record.event.note.clone(),
            reverses_seq: record.event.reverses_seq,
            event_id: Some(record.event.event_id),
            occurred_at: Some(record.event.occurred_at),
            recorded_at: Some(record.event.recorded_at),
            source: Some(record.event.source.clone()),
            to_asset: record.event.to_asset.clone(),
            to_quantity: record.event.to_quantity.as_deref().map(parse_decimal),
        },
        salt: must_hash(&record.salt),
        leaf_hash: must_hash(&record.leaf_hash),
        chain_hash: must_hash(&record.chain_hash),
        hash_version: record.hash_version.unwrap_or(default_version),
    }
}

async fn append_stored(ledger: &InMemoryLedgerStore, events: &[StoredEvent]) {
    for stored in events {
        let next = stored.clone();
        let result = ledger.append_with(move |_| Ok(next)).await;
        assert!(result.is_ok(), "append failed: {result:?}");
    }
}

fn load_v1_vector() -> Stream0V1 {
    serde_json::from_str(STREAM0_V1_JSON)
        .unwrap_or_else(|error| panic!("failed to parse stream0-v1.json: {error}"))
}

fn load_v2_vector() -> Stream0V2 {
    serde_json::from_str(STREAM0_V2_JSON)
        .unwrap_or_else(|error| panic!("failed to parse stream0-v2.json: {error}"))
}

fn assert_anchor_failure(
    result: Result<impl std::fmt::Debug, AppError>,
    expected: AnchorFailureKind,
) {
    match result {
        Err(AppError::Anchor(failure)) => {
            assert_eq!(failure.kind, expected, "unexpected failure: {failure}")
        }
        other => panic!("expected Anchor({expected:?}), got {other:?}"),
    }
}

fn assert_package_matches_vector(
    package: &ProofPackage,
    vector_record: &VectorRecord,
    vector_batch: &VectorBatch,
    vector_proof: &VectorProof,
) {
    assert_eq!(package.version, PROOF_PACKAGE_VERSION);
    assert_eq!(package.stream, LEDGER_STREAM);
    assert_eq!(package.seq, vector_record.event.seq);
    assert_eq!(package.payload, vector_record.payload);
    assert_eq!(package.salt, vector_record.salt);
    assert_eq!(package.leaf, vector_record.leaf_hash);
    assert_eq!(package.merkle_root, vector_batch.merkle_root);
    assert_eq!(package.proof, vector_proof.proof);
    assert_eq!(
        package.sibling_on_left,
        vector_proof.sibling_on_left.to_string()
    );

    let parsed_proof = MerkleProof {
        siblings: package
            .proof
            .iter()
            .map(|sibling| must_hash(sibling))
            .collect(),
        sibling_on_left: package
            .sibling_on_left
            .parse()
            .unwrap_or_else(|error| panic!("invalid sibling_on_left: {error}")),
    };
    assert!(verify_proof(
        &must_hash(&package.leaf),
        &parsed_proof,
        &must_hash(&package.merkle_root),
    ));
}

#[tokio::test]
async fn first_and_subsequent_batches_match_stream0_v1_vector() {
    let vector = load_v1_vector();
    let stored_events: Vec<StoredEvent> = vector
        .records
        .iter()
        .map(|record| to_stored_event(record, HASH_VERSION_V1))
        .collect();
    let config = test_config(vec![]);
    let ledger = InMemoryLedgerStore::default();
    let store = InMemoryAnchorStore::default();
    store
        .save_anchor_config(&config)
        .await
        .unwrap_or_else(|error| panic!("save config failed: {error}"));
    let chain = FakeChainAnchor::new(config.chain_id, config.contract);
    let sleeper = RecordingSleeper::default();
    let clock = MutableClock::new(base_time());

    append_stored(&ledger, &stored_events[..2]).await;
    let first = run_anchor_cycle(&ledger, &store, &chain, &sleeper, &clock, LEDGER_STREAM)
        .await
        .unwrap_or_else(|error| panic!("first cycle failed: {error}"));
    assert_eq!(
        first,
        AnchorCycleOutcome::Confirmed {
            batch_id: 1,
            from_seq: 1,
            to_seq: 2,
            block_number: 1,
            synced_batches: 0,
        }
    );

    let batch_1_2 = vector
        .batches
        .iter()
        .find(|batch| batch.from_seq == 1 && batch.to_seq == 2)
        .unwrap_or_else(|| panic!("missing batch 1..2 in v1 vector"));
    let on_chain_first = chain
        .anchor_at(LEDGER_STREAM, 1)
        .await
        .unwrap_or_else(|error| panic!("anchor_at(1) failed: {error}"));
    assert_eq!(on_chain_first.from_seq, 1);
    assert_eq!(on_chain_first.to_seq, 2);
    assert_eq!(
        on_chain_first.merkle_root,
        must_hash(&batch_1_2.merkle_root)
    );
    assert_eq!(on_chain_first.head_hash, must_hash(&batch_1_2.head_hash));

    append_stored(&ledger, &stored_events[2..]).await;
    let second = run_anchor_cycle(&ledger, &store, &chain, &sleeper, &clock, LEDGER_STREAM)
        .await
        .unwrap_or_else(|error| panic!("second cycle failed: {error}"));
    assert_eq!(
        second,
        AnchorCycleOutcome::Confirmed {
            batch_id: 2,
            from_seq: 3,
            to_seq: 5,
            block_number: 2,
            synced_batches: 0,
        }
    );

    let expected_second_leaves: Vec<Hash> = stored_events[2..]
        .iter()
        .map(|stored| stored.leaf_hash)
        .collect();
    let expected_second_root = ledger_hash::merkle_root(&expected_second_leaves)
        .unwrap_or_else(|error| panic!("merkle_root failed: {error}"));
    let on_chain_second = chain
        .anchor_at(LEDGER_STREAM, 2)
        .await
        .unwrap_or_else(|error| panic!("anchor_at(2) failed: {error}"));
    assert_eq!(on_chain_second.from_seq, 3);
    assert_eq!(on_chain_second.to_seq, 5);
    assert_eq!(on_chain_second.merkle_root, expected_second_root);
    assert_eq!(on_chain_second.head_hash, stored_events[4].chain_hash);

    for seq in 1..=5 {
        let package = verify_record(&ledger, &store, LEDGER_STREAM, seq)
            .await
            .unwrap_or_else(|error| panic!("verify_record({seq}) failed: {error}"));
        let check = verify_proof_package(&chain, &package)
            .await
            .unwrap_or_else(|error| panic!("verify_proof_package({seq}) failed: {error}"));
        assert_eq!(
            check,
            ProofCheck {
                leaf_matches: true,
                root_matches: true,
                on_chain: true,
            }
        );
        assert!(check.is_valid());
    }

    let full_ledger = InMemoryLedgerStore::default();
    let full_store = InMemoryAnchorStore::default();
    full_store
        .save_anchor_config(&config)
        .await
        .unwrap_or_else(|error| panic!("save config failed: {error}"));
    let full_chain = FakeChainAnchor::new(config.chain_id, config.contract);
    append_stored(&full_ledger, &stored_events).await;
    let full_outcome = run_anchor_cycle(
        &full_ledger,
        &full_store,
        &full_chain,
        &sleeper,
        &clock,
        LEDGER_STREAM,
    )
    .await
    .unwrap_or_else(|error| panic!("full v1 cycle failed: {error}"));
    assert_eq!(
        full_outcome,
        AnchorCycleOutcome::Confirmed {
            batch_id: 1,
            from_seq: 1,
            to_seq: 5,
            block_number: 1,
            synced_batches: 0,
        }
    );
    let batch_1_5 = vector
        .batches
        .iter()
        .find(|batch| batch.from_seq == 1 && batch.to_seq == 5)
        .unwrap_or_else(|| panic!("missing batch 1..5 in v1 vector"));
    let anchored = full_chain
        .anchor_at(LEDGER_STREAM, 1)
        .await
        .unwrap_or_else(|error| panic!("anchor_at failed: {error}"));
    assert_eq!(anchored.merkle_root, must_hash(&batch_1_5.merkle_root));
    assert_eq!(anchored.head_hash, must_hash(&batch_1_5.head_hash));
    for vector_proof in &batch_1_5.proofs {
        let seq = u64::try_from(vector_proof.index + 1)
            .unwrap_or_else(|error| panic!("seq conversion failed: {error}"));
        let package = verify_record(&full_ledger, &full_store, LEDGER_STREAM, seq)
            .await
            .unwrap_or_else(|error| panic!("verify_record({seq}) failed: {error}"));
        assert_package_matches_vector(
            &package,
            &vector.records[vector_proof.index],
            batch_1_5,
            vector_proof,
        );
        let check = verify_proof_package(&full_chain, &package)
            .await
            .unwrap_or_else(|error| panic!("verify_proof_package failed: {error}"));
        assert!(check.is_valid());
    }
}

#[tokio::test]
async fn stream0_v2_pure_and_mixed_batches_match_vector_and_proofs() {
    let vector = load_v2_vector();
    let config = test_config(vec![]);
    let sleeper = RecordingSleeper::default();
    let clock = MutableClock::new(base_time());

    let pure_chain_vec = vector
        .chains
        .iter()
        .find(|chain| chain.name == "v2-murni")
        .unwrap_or_else(|| panic!("missing v2-murni chain"));
    let pure_events: Vec<StoredEvent> = pure_chain_vec
        .records
        .iter()
        .map(|record| to_stored_event(record, 2))
        .collect();
    let pure_ledger = InMemoryLedgerStore::default();
    let pure_store = InMemoryAnchorStore::default();
    pure_store
        .save_anchor_config(&config)
        .await
        .unwrap_or_else(|error| panic!("save config failed: {error}"));
    let pure_chain = FakeChainAnchor::new(config.chain_id, config.contract);
    append_stored(&pure_ledger, &pure_events).await;
    let pure_outcome = run_anchor_cycle(
        &pure_ledger,
        &pure_store,
        &pure_chain,
        &sleeper,
        &clock,
        LEDGER_STREAM,
    )
    .await
    .unwrap_or_else(|error| panic!("v2-murni cycle failed: {error}"));
    assert_eq!(
        pure_outcome,
        AnchorCycleOutcome::Confirmed {
            batch_id: 1,
            from_seq: 1,
            to_seq: 5,
            block_number: 1,
            synced_batches: 0,
        }
    );
    let pure_batch = pure_chain_vec
        .batches
        .iter()
        .find(|batch| batch.from_seq == 1 && batch.to_seq == 5)
        .unwrap_or_else(|| panic!("missing batch 1..5 in v2-murni"));
    let pure_on_chain = pure_chain
        .anchor_at(LEDGER_STREAM, 1)
        .await
        .unwrap_or_else(|error| panic!("anchor_at failed: {error}"));
    assert_eq!(
        pure_on_chain.merkle_root,
        must_hash(&pure_batch.merkle_root)
    );
    assert_eq!(pure_on_chain.head_hash, must_hash(&pure_batch.head_hash));
    for vector_proof in &pure_batch.proofs {
        let seq = u64::try_from(vector_proof.index + 1)
            .unwrap_or_else(|error| panic!("seq overflow: {error}"));
        let package = verify_record(&pure_ledger, &pure_store, LEDGER_STREAM, seq)
            .await
            .unwrap_or_else(|error| panic!("verify_record failed: {error}"));
        assert_package_matches_vector(
            &package,
            &pure_chain_vec.records[vector_proof.index],
            pure_batch,
            vector_proof,
        );
        let serialized = serde_json::to_string(&package)
            .unwrap_or_else(|error| panic!("serialize ProofPackage failed: {error}"));
        let round_tripped: ProofPackage = serde_json::from_str(&serialized)
            .unwrap_or_else(|error| panic!("deserialize ProofPackage failed: {error}"));
        assert_eq!(round_tripped, package);
        let check = verify_proof_package(&pure_chain, &round_tripped)
            .await
            .unwrap_or_else(|error| panic!("verify_proof_package failed: {error}"));
        assert!(check.is_valid());
    }

    let mixed_chain_vec = vector
        .chains
        .iter()
        .find(|chain| chain.name == "campuran-v1-v2")
        .unwrap_or_else(|| panic!("missing campuran-v1-v2 chain"));
    let mixed_events: Vec<StoredEvent> = mixed_chain_vec
        .records
        .iter()
        .map(|record| to_stored_event(record, 2))
        .collect();
    let mixed_ledger = InMemoryLedgerStore::default();
    let mixed_store = InMemoryAnchorStore::default();
    mixed_store
        .save_anchor_config(&config)
        .await
        .unwrap_or_else(|error| panic!("save config failed: {error}"));
    let mixed_chain = FakeChainAnchor::new(config.chain_id, config.contract);

    append_stored(&mixed_ledger, &mixed_events[..3]).await;
    let batch1 = run_anchor_cycle(
        &mixed_ledger,
        &mixed_store,
        &mixed_chain,
        &sleeper,
        &clock,
        LEDGER_STREAM,
    )
    .await
    .unwrap_or_else(|error| panic!("mixed batch 1 failed: {error}"));
    assert_eq!(
        batch1,
        AnchorCycleOutcome::Confirmed {
            batch_id: 1,
            from_seq: 1,
            to_seq: 3,
            block_number: 1,
            synced_batches: 0,
        }
    );

    append_stored(&mixed_ledger, &mixed_events[3..8]).await;
    let batch2 = run_anchor_cycle(
        &mixed_ledger,
        &mixed_store,
        &mixed_chain,
        &sleeper,
        &clock,
        LEDGER_STREAM,
    )
    .await
    .unwrap_or_else(|error| panic!("mixed batch 2 failed: {error}"));
    assert_eq!(
        batch2,
        AnchorCycleOutcome::Confirmed {
            batch_id: 2,
            from_seq: 4,
            to_seq: 8,
            block_number: 2,
            synced_batches: 0,
        }
    );
    let batch_4_8 = mixed_chain_vec
        .batches
        .iter()
        .find(|batch| batch.from_seq == 4 && batch.to_seq == 8)
        .unwrap_or_else(|| panic!("missing batch 4..8 in campuran-v1-v2"));
    let anchored_batch2 = mixed_chain
        .anchor_at(LEDGER_STREAM, 2)
        .await
        .unwrap_or_else(|error| panic!("anchor_at(2) failed: {error}"));
    assert_eq!(
        anchored_batch2.merkle_root,
        must_hash(&batch_4_8.merkle_root)
    );
    assert_eq!(anchored_batch2.head_hash, must_hash(&batch_4_8.head_hash));
    for vector_proof in &batch_4_8.proofs {
        let seq = 4 + u64::try_from(vector_proof.index)
            .unwrap_or_else(|error| panic!("seq overflow: {error}"));
        let package = verify_record(&mixed_ledger, &mixed_store, LEDGER_STREAM, seq)
            .await
            .unwrap_or_else(|error| panic!("verify_record({seq}) failed: {error}"));
        assert_package_matches_vector(
            &package,
            &mixed_chain_vec.records[3 + vector_proof.index],
            batch_4_8,
            vector_proof,
        );
        let check = verify_proof_package(&mixed_chain, &package)
            .await
            .unwrap_or_else(|error| panic!("verify_proof_package({seq}) failed: {error}"));
        assert!(check.is_valid());
    }
}

#[tokio::test]
async fn nothing_to_anchor_on_empty_ledger_and_when_up_to_date() {
    let vector = load_v1_vector();
    let stored_events: Vec<StoredEvent> = vector
        .records
        .iter()
        .take(2)
        .map(|record| to_stored_event(record, HASH_VERSION_V1))
        .collect();
    let config = test_config(vec![]);
    let ledger = InMemoryLedgerStore::default();
    let store = InMemoryAnchorStore::default();
    store
        .save_anchor_config(&config)
        .await
        .unwrap_or_else(|error| panic!("save config failed: {error}"));
    let chain = FakeChainAnchor::new(config.chain_id, config.contract);
    let sleeper = RecordingSleeper::default();
    let clock = MutableClock::new(base_time());

    let empty = run_anchor_cycle(&ledger, &store, &chain, &sleeper, &clock, LEDGER_STREAM)
        .await
        .unwrap_or_else(|error| panic!("empty cycle failed: {error}"));
    assert_eq!(
        empty,
        AnchorCycleOutcome::NothingToAnchor {
            synced_batches: 0,
            last_batch_id: 0,
            last_to_seq: 0,
        }
    );
    assert_eq!(
        chain
            .submissions()
            .unwrap_or_else(|error| panic!("submissions failed: {error}")),
        0
    );

    append_stored(&ledger, &stored_events).await;
    let first = run_anchor_cycle(&ledger, &store, &chain, &sleeper, &clock, LEDGER_STREAM)
        .await
        .unwrap_or_else(|error| panic!("first cycle failed: {error}"));
    assert!(matches!(
        first,
        AnchorCycleOutcome::Confirmed { batch_id: 1, .. }
    ));

    let idle = run_anchor_cycle(&ledger, &store, &chain, &sleeper, &clock, LEDGER_STREAM)
        .await
        .unwrap_or_else(|error| panic!("idle cycle failed: {error}"));
    assert_eq!(
        idle,
        AnchorCycleOutcome::NothingToAnchor {
            synced_batches: 0,
            last_batch_id: 1,
            last_to_seq: 2,
        }
    );
    assert_eq!(
        chain
            .submissions()
            .unwrap_or_else(|error| panic!("submissions failed: {error}")),
        1
    );
}

#[tokio::test]
async fn failed_submit_marks_failed_and_retries_with_same_batch_id() {
    let vector = load_v1_vector();
    let stored_events: Vec<StoredEvent> = vector
        .records
        .iter()
        .take(3)
        .map(|record| to_stored_event(record, HASH_VERSION_V1))
        .collect();
    let config = test_config(vec![]);
    let ledger = InMemoryLedgerStore::default();
    let store = InMemoryAnchorStore::default();
    store
        .save_anchor_config(&config)
        .await
        .unwrap_or_else(|error| panic!("save config failed: {error}"));
    let chain = FakeChainAnchor::new(config.chain_id, config.contract);
    let sleeper = RecordingSleeper::default();
    let start_time = base_time();
    let clock = MutableClock::new(start_time);

    append_stored(&ledger, &stored_events[..2]).await;
    chain
        .fail_next_submit(ChainClientError::new(
            ChainErrorKind::Network,
            "temporary rpc disconnect",
        ))
        .unwrap_or_else(|error| panic!("fail_next_submit failed: {error}"));

    let failed = run_anchor_cycle(&ledger, &store, &chain, &sleeper, &clock, LEDGER_STREAM).await;
    assert_anchor_failure(failed, AnchorFailureKind::Chain(ChainErrorKind::Network));

    let records_after_fail = store
        .anchors(config.chain_id, config.contract, LEDGER_STREAM)
        .await
        .unwrap_or_else(|error| panic!("anchors failed: {error}"));
    assert_eq!(records_after_fail.len(), 1);
    assert_eq!(records_after_fail[0].key.batch_id, 1);
    assert_eq!(records_after_fail[0].status, AnchorStatus::Failed);
    assert_eq!(records_after_fail[0].tx_hash, None);
    assert!(records_after_fail[0].error.is_some());

    append_stored(&ledger, &stored_events[2..3]).await;
    let retry_time = start_time + chrono::Duration::minutes(2);
    clock.set(retry_time);

    let retried = run_anchor_cycle(&ledger, &store, &chain, &sleeper, &clock, LEDGER_STREAM)
        .await
        .unwrap_or_else(|error| panic!("retry cycle failed: {error}"));
    assert_eq!(
        retried,
        AnchorCycleOutcome::Confirmed {
            batch_id: 1,
            from_seq: 1,
            to_seq: 3,
            block_number: 1,
            synced_batches: 0,
        }
    );

    let records_after_retry = store
        .anchors(config.chain_id, config.contract, LEDGER_STREAM)
        .await
        .unwrap_or_else(|error| panic!("anchors failed: {error}"));
    assert_eq!(records_after_retry.len(), 1);
    assert_eq!(records_after_retry[0].key.batch_id, 1);
    assert_eq!(records_after_retry[0].status, AnchorStatus::Confirmed);
    assert_eq!(records_after_retry[0].from_seq, 1);
    assert_eq!(records_after_retry[0].to_seq, 3);
    assert_eq!(records_after_retry[0].error, None);
    assert_eq!(records_after_retry[0].created_at, retry_time);
}

#[tokio::test]
async fn hidden_receipts_returns_submitted_then_next_cycle_syncs_to_confirmed_with_prices() {
    let vector = load_v1_vector();
    let stored_events: Vec<StoredEvent> = vector
        .records
        .iter()
        .take(2)
        .map(|record| to_stored_event(record, HASH_VERSION_V1))
        .collect();
    let config = test_config(vec![0, 1]);
    let ledger = InMemoryLedgerStore::default();
    let store = InMemoryAnchorStore::default();
    store
        .save_anchor_config(&config)
        .await
        .unwrap_or_else(|error| panic!("save config failed: {error}"));
    let chain = FakeChainAnchor::new(config.chain_id, config.contract);
    chain
        .set_oracle_price(0, 95_000_000_000)
        .unwrap_or_else(|error| panic!("set_oracle_price failed: {error}"));
    chain
        .hide_receipts(true)
        .unwrap_or_else(|error| panic!("hide_receipts failed: {error}"));
    let sleeper = RecordingSleeper::default();
    let clock = MutableClock::new(base_time());

    append_stored(&ledger, &stored_events).await;
    let first = run_anchor_cycle(&ledger, &store, &chain, &sleeper, &clock, LEDGER_STREAM)
        .await
        .unwrap_or_else(|error| panic!("first cycle failed: {error}"));
    let tx_hash = match first {
        AnchorCycleOutcome::Submitted {
            batch_id,
            tx_hash,
            synced_batches,
        } => {
            assert_eq!(batch_id, 1);
            assert_eq!(synced_batches, 0);
            tx_hash
        }
        other => panic!("expected Submitted, got {other:?}"),
    };

    let after_first = store
        .anchors(config.chain_id, config.contract, LEDGER_STREAM)
        .await
        .unwrap_or_else(|error| panic!("anchors failed: {error}"));
    assert_eq!(after_first.len(), 1);
    assert_eq!(after_first[0].status, AnchorStatus::Submitted);
    assert_eq!(after_first[0].tx_hash, Some(tx_hash));

    chain
        .hide_receipts(false)
        .unwrap_or_else(|error| panic!("unhide_receipts failed: {error}"));
    let second = run_anchor_cycle(&ledger, &store, &chain, &sleeper, &clock, LEDGER_STREAM)
        .await
        .unwrap_or_else(|error| panic!("second cycle failed: {error}"));
    assert_eq!(
        second,
        AnchorCycleOutcome::NothingToAnchor {
            synced_batches: 1,
            last_batch_id: 1,
            last_to_seq: 2,
        }
    );

    let after_second = store
        .anchors(config.chain_id, config.contract, LEDGER_STREAM)
        .await
        .unwrap_or_else(|error| panic!("anchors failed: {error}"));
    assert_eq!(after_second.len(), 1);
    assert_eq!(after_second[0].status, AnchorStatus::Confirmed);
    assert_eq!(after_second[0].block_number, Some(1));
    assert!(after_second[0].block_time.is_some());

    let prices = store
        .prices(after_second[0].key)
        .unwrap_or_else(|error| panic!("prices failed: {error}"));
    assert_eq!(
        prices,
        vec![
            PriceSnapshot {
                perp_index: 0,
                raw_oracle_px: Some(95_000_000_000),
            },
            PriceSnapshot {
                perp_index: 1,
                raw_oracle_px: None,
            },
        ]
    );
}

#[tokio::test]
async fn fresh_submitted_waits_and_stale_submitted_marks_failed_and_resubmits() {
    let vector = load_v1_vector();
    let stored_events: Vec<StoredEvent> = vector
        .records
        .iter()
        .take(2)
        .map(|record| to_stored_event(record, HASH_VERSION_V1))
        .collect();
    let config = test_config(vec![]);
    let ledger = InMemoryLedgerStore::default();
    let store = InMemoryAnchorStore::default();
    store
        .save_anchor_config(&config)
        .await
        .unwrap_or_else(|error| panic!("save config failed: {error}"));
    let chain = FakeChainAnchor::new(config.chain_id, config.contract);
    let sleeper = RecordingSleeper::default();
    let submitted_at = base_time();
    let clock = MutableClock::new(submitted_at);

    append_stored(&ledger, &stored_events).await;
    let key = AnchorKey {
        chain_id: config.chain_id,
        contract: config.contract,
        stream: LEDGER_STREAM,
        batch_id: 1,
    };
    let orphan_tx_hash = [0xab; 32];
    let pending = AnchorRecord {
        key,
        from_seq: 1,
        to_seq: 2,
        merkle_root: stored_events[0].leaf_hash,
        head_hash: stored_events[1].chain_hash,
        tx_hash: None,
        block_number: None,
        block_time: None,
        status: AnchorStatus::Pending,
        error: None,
        created_at: submitted_at,
    };
    store
        .upsert_pending(&pending)
        .await
        .unwrap_or_else(|error| panic!("upsert_pending failed: {error}"));
    store
        .mark_submitted(key, orphan_tx_hash)
        .await
        .unwrap_or_else(|error| panic!("mark_submitted failed: {error}"));

    let just_before_stale = submitted_at
        + chrono::Duration::from_std(SUBMITTED_STALE_AFTER - Duration::from_secs(1))
            .unwrap_or_else(|error| panic!("duration conversion failed: {error}"));
    clock.set(just_before_stale);
    let waiting = run_anchor_cycle(&ledger, &store, &chain, &sleeper, &clock, LEDGER_STREAM)
        .await
        .unwrap_or_else(|error| panic!("waiting cycle failed: {error}"));
    assert_eq!(
        waiting,
        AnchorCycleOutcome::Submitted {
            batch_id: 1,
            tx_hash: orphan_tx_hash,
            synced_batches: 0,
        }
    );
    assert_eq!(
        chain
            .submissions()
            .unwrap_or_else(|error| panic!("submissions failed: {error}")),
        0
    );

    let at_stale_boundary = submitted_at
        + chrono::Duration::from_std(SUBMITTED_STALE_AFTER)
            .unwrap_or_else(|error| panic!("duration conversion failed: {error}"));
    clock.set(at_stale_boundary);
    let resent = run_anchor_cycle(&ledger, &store, &chain, &sleeper, &clock, LEDGER_STREAM)
        .await
        .unwrap_or_else(|error| panic!("stale retry cycle failed: {error}"));
    assert_eq!(
        resent,
        AnchorCycleOutcome::Confirmed {
            batch_id: 1,
            from_seq: 1,
            to_seq: 2,
            block_number: 1,
            synced_batches: 0,
        }
    );
    assert_eq!(
        chain
            .submissions()
            .unwrap_or_else(|error| panic!("submissions failed: {error}")),
        1
    );

    let final_records = store
        .anchors(config.chain_id, config.contract, LEDGER_STREAM)
        .await
        .unwrap_or_else(|error| panic!("anchors failed: {error}"));
    assert_eq!(final_records.len(), 1);
    assert_eq!(final_records[0].status, AnchorStatus::Confirmed);
    assert_eq!(final_records[0].created_at, at_stale_boundary);
    assert_ne!(final_records[0].tx_hash, Some(orphan_tx_hash));
}

#[tokio::test]
async fn pending_row_without_tx_recovers_and_submits_same_batch_id() {
    let vector = load_v1_vector();
    let stored_events: Vec<StoredEvent> = vector
        .records
        .iter()
        .take(2)
        .map(|record| to_stored_event(record, HASH_VERSION_V1))
        .collect();
    let config = test_config(vec![]);
    let ledger = InMemoryLedgerStore::default();
    let store = InMemoryAnchorStore::default();
    store
        .save_anchor_config(&config)
        .await
        .unwrap_or_else(|error| panic!("save config failed: {error}"));
    let chain = FakeChainAnchor::new(config.chain_id, config.contract);
    let sleeper = RecordingSleeper::default();
    let clock = MutableClock::new(base_time());

    append_stored(&ledger, &stored_events).await;
    let key = AnchorKey {
        chain_id: config.chain_id,
        contract: config.contract,
        stream: LEDGER_STREAM,
        batch_id: 1,
    };
    store
        .upsert_pending(&AnchorRecord {
            key,
            from_seq: 1,
            to_seq: 1,
            merkle_root: stored_events[0].leaf_hash,
            head_hash: stored_events[0].chain_hash,
            tx_hash: None,
            block_number: None,
            block_time: None,
            status: AnchorStatus::Pending,
            error: None,
            created_at: base_time(),
        })
        .await
        .unwrap_or_else(|error| panic!("upsert_pending failed: {error}"));

    let recovered = run_anchor_cycle(&ledger, &store, &chain, &sleeper, &clock, LEDGER_STREAM)
        .await
        .unwrap_or_else(|error| panic!("recovery cycle failed: {error}"));
    assert_eq!(
        recovered,
        AnchorCycleOutcome::Confirmed {
            batch_id: 1,
            from_seq: 1,
            to_seq: 2,
            block_number: 1,
            synced_batches: 0,
        }
    );
}

#[tokio::test]
async fn empty_db_syncs_existing_on_chain_batches_as_confirmed() {
    let vector = load_v1_vector();
    let stored_events: Vec<StoredEvent> = vector
        .records
        .iter()
        .take(4)
        .map(|record| to_stored_event(record, HASH_VERSION_V1))
        .collect();
    let config = test_config(vec![]);
    let ledger = InMemoryLedgerStore::default();
    let writer_store = InMemoryAnchorStore::default();
    writer_store
        .save_anchor_config(&config)
        .await
        .unwrap_or_else(|error| panic!("save config failed: {error}"));
    let chain = FakeChainAnchor::new(config.chain_id, config.contract);
    let sleeper = RecordingSleeper::default();
    let clock = MutableClock::new(base_time());

    append_stored(&ledger, &stored_events[..2]).await;
    run_anchor_cycle(
        &ledger,
        &writer_store,
        &chain,
        &sleeper,
        &clock,
        LEDGER_STREAM,
    )
    .await
    .unwrap_or_else(|error| panic!("batch 1 failed: {error}"));
    append_stored(&ledger, &stored_events[2..4]).await;
    run_anchor_cycle(
        &ledger,
        &writer_store,
        &chain,
        &sleeper,
        &clock,
        LEDGER_STREAM,
    )
    .await
    .unwrap_or_else(|error| panic!("batch 2 failed: {error}"));

    let fresh_store = InMemoryAnchorStore::default();
    fresh_store
        .save_anchor_config(&config)
        .await
        .unwrap_or_else(|error| panic!("save config failed: {error}"));
    let synced = run_anchor_cycle(
        &ledger,
        &fresh_store,
        &chain,
        &sleeper,
        &clock,
        LEDGER_STREAM,
    )
    .await
    .unwrap_or_else(|error| panic!("sync cycle failed: {error}"));
    assert_eq!(
        synced,
        AnchorCycleOutcome::NothingToAnchor {
            synced_batches: 2,
            last_batch_id: 2,
            last_to_seq: 4,
        }
    );

    let records = fresh_store
        .anchors(config.chain_id, config.contract, LEDGER_STREAM)
        .await
        .unwrap_or_else(|error| panic!("anchors failed: {error}"));
    assert_eq!(records.len(), 2);
    assert_eq!(records[0].key.batch_id, 1);
    assert_eq!(records[0].from_seq, 1);
    assert_eq!(records[0].to_seq, 2);
    assert_eq!(records[0].status, AnchorStatus::Confirmed);
    assert_eq!(records[0].tx_hash, None);
    assert_eq!(records[0].block_number, Some(1));
    assert_eq!(Some(records[0].created_at), records[0].block_time);
    assert_eq!(records[1].key.batch_id, 2);
    assert_eq!(records[1].from_seq, 3);
    assert_eq!(records[1].to_seq, 4);
    assert_eq!(records[1].status, AnchorStatus::Confirmed);
    assert_eq!(records[1].tx_hash, None);
    assert_eq!(records[1].block_number, Some(2));
    assert_eq!(Some(records[1].created_at), records[1].block_time);
}

#[tokio::test]
async fn oracle_price_present_zero_max_and_missing_saved_on_confirm() {
    let vector = load_v1_vector();
    let stored_events: Vec<StoredEvent> = vector
        .records
        .iter()
        .take(1)
        .map(|record| to_stored_event(record, HASH_VERSION_V1))
        .collect();
    let config = test_config(vec![0, 1, u32::MAX]);
    let ledger = InMemoryLedgerStore::default();
    let store = InMemoryAnchorStore::default();
    store
        .save_anchor_config(&config)
        .await
        .unwrap_or_else(|error| panic!("save config failed: {error}"));
    let chain = FakeChainAnchor::new(config.chain_id, config.contract);
    chain
        .set_oracle_price(0, u64::MAX)
        .unwrap_or_else(|error| panic!("set price 0 failed: {error}"));
    chain
        .set_oracle_price(1, 0)
        .unwrap_or_else(|error| panic!("set price 1 failed: {error}"));
    let sleeper = RecordingSleeper::default();
    let clock = MutableClock::new(base_time());

    append_stored(&ledger, &stored_events).await;
    let outcome = run_anchor_cycle(&ledger, &store, &chain, &sleeper, &clock, LEDGER_STREAM)
        .await
        .unwrap_or_else(|error| panic!("cycle failed: {error}"));
    assert!(matches!(
        outcome,
        AnchorCycleOutcome::Confirmed { batch_id: 1, .. }
    ));

    let key = AnchorKey {
        chain_id: config.chain_id,
        contract: config.contract,
        stream: LEDGER_STREAM,
        batch_id: 1,
    };
    let prices = store
        .prices(key)
        .unwrap_or_else(|error| panic!("prices failed: {error}"));
    assert_eq!(
        prices,
        vec![
            PriceSnapshot {
                perp_index: 0,
                raw_oracle_px: Some(u64::MAX),
            },
            PriceSnapshot {
                perp_index: 1,
                raw_oracle_px: Some(0),
            },
            PriceSnapshot {
                perp_index: u32::MAX,
                raw_oracle_px: None,
            },
        ]
    );
}

#[tokio::test]
async fn polling_backoff_follows_2_4_8_16_30_sequence_up_to_five_minutes() {
    let vector = load_v1_vector();
    let stored_events: Vec<StoredEvent> = vector
        .records
        .iter()
        .take(1)
        .map(|record| to_stored_event(record, HASH_VERSION_V1))
        .collect();
    let config = test_config(vec![]);
    let ledger = InMemoryLedgerStore::default();
    let store = InMemoryAnchorStore::default();
    store
        .save_anchor_config(&config)
        .await
        .unwrap_or_else(|error| panic!("save config failed: {error}"));
    let chain = FakeChainAnchor::new(config.chain_id, config.contract);
    chain
        .hide_receipts(true)
        .unwrap_or_else(|error| panic!("hide_receipts failed: {error}"));
    let sleeper = RecordingSleeper::default();
    let clock = MutableClock::new(base_time());

    append_stored(&ledger, &stored_events).await;
    let outcome = run_anchor_cycle(&ledger, &store, &chain, &sleeper, &clock, LEDGER_STREAM)
        .await
        .unwrap_or_else(|error| panic!("cycle failed: {error}"));
    assert!(matches!(
        outcome,
        AnchorCycleOutcome::Submitted { batch_id: 1, .. }
    ));

    let recorded = sleeper.recorded();
    let expected_seconds = [2_u64, 4, 8, 16, 30, 30, 30, 30, 30, 30, 30, 30, 30];
    let expected: Vec<Duration> = expected_seconds
        .into_iter()
        .map(Duration::from_secs)
        .collect();
    assert_eq!(recorded, expected);
    let total: Duration = recorded.iter().copied().sum();
    assert!(total <= RECEIPT_TOTAL_WAIT);
    assert_eq!(total, RECEIPT_TOTAL_WAIT);
}

#[tokio::test]
async fn polling_retries_transient_errors_and_handles_reverted_receipts() {
    let vector = load_v1_vector();
    let stored_events: Vec<StoredEvent> = vector
        .records
        .iter()
        .take(2)
        .map(|record| to_stored_event(record, HASH_VERSION_V1))
        .collect();
    let config = test_config(vec![]);
    let ledger = InMemoryLedgerStore::default();
    let store = InMemoryAnchorStore::default();
    store
        .save_anchor_config(&config)
        .await
        .unwrap_or_else(|error| panic!("save config failed: {error}"));
    append_stored(&ledger, &stored_events).await;

    let inner = FakeChainAnchor::new(config.chain_id, config.contract);
    let scripted = ScriptedReceiptChain::new(
        inner,
        vec![
            Err(ChainClientError::new(ChainErrorKind::RateLimited, "429")),
            Err(ChainClientError::new(ChainErrorKind::Network, "reset")),
            Ok(None),
        ],
    );
    let sleeper = RecordingSleeper::default();
    let clock = MutableClock::new(base_time());

    let confirmed = run_anchor_cycle(&ledger, &store, &scripted, &sleeper, &clock, LEDGER_STREAM)
        .await
        .unwrap_or_else(|error| panic!("cycle after transient errors failed: {error}"));
    assert_eq!(
        confirmed,
        AnchorCycleOutcome::Confirmed {
            batch_id: 1,
            from_seq: 1,
            to_seq: 2,
            block_number: 1,
            synced_batches: 0,
        }
    );
    assert_eq!(scripted.receipt_call_count(), 4);
    assert_eq!(
        sleeper.recorded(),
        vec![
            Duration::from_secs(2),
            Duration::from_secs(4),
            Duration::from_secs(8),
            Duration::from_secs(16),
        ]
    );

    let revert_store = InMemoryAnchorStore::default();
    revert_store
        .save_anchor_config(&config)
        .await
        .unwrap_or_else(|error| panic!("save config failed: {error}"));
    let revert_chain = ScriptedReceiptChain::new(
        FakeChainAnchor::new(config.chain_id, config.contract),
        vec![Ok(Some(AnchorReceipt {
            success: false,
            block_number: 77,
            prices: vec![],
        }))],
    );
    let revert_sleeper = RecordingSleeper::default();
    let reverted = run_anchor_cycle(
        &ledger,
        &revert_store,
        &revert_chain,
        &revert_sleeper,
        &clock,
        LEDGER_STREAM,
    )
    .await;
    assert_anchor_failure(reverted, AnchorFailureKind::Chain(ChainErrorKind::Reverted));
    let rows = revert_store
        .anchors(config.chain_id, config.contract, LEDGER_STREAM)
        .await
        .unwrap_or_else(|error| panic!("anchors failed: {error}"));
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].status, AnchorStatus::Failed);
    assert!(rows[0].tx_hash.is_some());
}

#[tokio::test]
async fn verify_record_handles_single_record_not_anchored_and_not_found() {
    let vector = load_v1_vector();
    let stored_events: Vec<StoredEvent> = vector
        .records
        .iter()
        .take(3)
        .map(|record| to_stored_event(record, HASH_VERSION_V1))
        .collect();
    let config = test_config(vec![]);
    let ledger = InMemoryLedgerStore::default();
    let store = InMemoryAnchorStore::default();
    let chain = FakeChainAnchor::new(config.chain_id, config.contract);
    let sleeper = RecordingSleeper::default();
    let clock = MutableClock::new(base_time());

    let unconfigured = verify_record(&ledger, &store, LEDGER_STREAM, 1).await;
    assert_anchor_failure(unconfigured, AnchorFailureKind::NotConfigured);

    store
        .save_anchor_config(&config)
        .await
        .unwrap_or_else(|error| panic!("save config failed: {error}"));

    append_stored(&ledger, &stored_events[..1]).await;
    let unanchored = verify_record(&ledger, &store, LEDGER_STREAM, 1).await;
    assert_anchor_failure(unanchored, AnchorFailureKind::NotAnchored);

    run_anchor_cycle(&ledger, &store, &chain, &sleeper, &clock, LEDGER_STREAM)
        .await
        .unwrap_or_else(|error| panic!("single-record anchor failed: {error}"));

    let single = verify_record(&ledger, &store, LEDGER_STREAM, 1)
        .await
        .unwrap_or_else(|error| panic!("verify_record(1) failed: {error}"));
    assert!(single.proof.is_empty());
    assert_eq!(single.sibling_on_left, "0");
    assert_eq!(single.merkle_root, single.leaf);
    let check = verify_proof_package(&chain, &single)
        .await
        .unwrap_or_else(|error| panic!("verify_proof_package failed: {error}"));
    assert!(check.is_valid());

    append_stored(&ledger, &stored_events[1..3]).await;
    let not_anchored_yet = verify_record(&ledger, &store, LEDGER_STREAM, 2).await;
    assert_anchor_failure(not_anchored_yet, AnchorFailureKind::NotAnchored);

    let seq_zero = verify_record(&ledger, &store, LEDGER_STREAM, 0).await;
    assert!(matches!(seq_zero, Err(AppError::NotFound { seq: 0 })));

    let out_of_bounds = verify_record(&ledger, &store, LEDGER_STREAM, 4).await;
    assert!(matches!(out_of_bounds, Err(AppError::NotFound { seq: 4 })));

    let bad_stream = verify_record(&ledger, &store, 1, 1).await;
    assert_anchor_failure(bad_stream, AnchorFailureKind::InvalidConfig);
}

#[tokio::test]
async fn verify_history_and_stream_lock_busy_behave_correctly() {
    let vector = load_v1_vector();
    let stored_events: Vec<StoredEvent> = vector
        .records
        .iter()
        .take(5)
        .map(|record| to_stored_event(record, HASH_VERSION_V1))
        .collect();
    let config = test_config(vec![]);
    let ledger = InMemoryLedgerStore::default();
    let store = InMemoryAnchorStore::default();
    store
        .save_anchor_config(&config)
        .await
        .unwrap_or_else(|error| panic!("save config failed: {error}"));
    let chain = FakeChainAnchor::new(config.chain_id, config.contract);
    let sleeper = RecordingSleeper::default();
    let clock = MutableClock::new(base_time());

    let empty_history = verify_history_against_chain(&ledger, &store, &chain, LEDGER_STREAM)
        .await
        .unwrap_or_else(|error| panic!("empty verify_history failed: {error}"));
    assert_eq!(
        empty_history,
        ChainHistory {
            head: None,
            last_batch_id: 0,
            anchored_to_seq: 0,
            unanchored_events: 0,
        }
    );

    append_stored(&ledger, &stored_events[..2]).await;
    let held_lock = store
        .try_lock_stream(LEDGER_STREAM)
        .await
        .unwrap_or_else(|error| panic!("try_lock_stream failed: {error}"));
    assert!(held_lock.is_some());
    let busy = run_anchor_cycle(&ledger, &store, &chain, &sleeper, &clock, LEDGER_STREAM).await;
    assert_anchor_failure(busy, AnchorFailureKind::Busy);
    assert_eq!(
        chain
            .submissions()
            .unwrap_or_else(|error| panic!("submissions failed: {error}")),
        0
    );
    drop(held_lock);

    run_anchor_cycle(&ledger, &store, &chain, &sleeper, &clock, LEDGER_STREAM)
        .await
        .unwrap_or_else(|error| panic!("cycle after unlock failed: {error}"));
    append_stored(&ledger, &stored_events[2..5]).await;

    let history = verify_history_against_chain(&ledger, &store, &chain, LEDGER_STREAM)
        .await
        .unwrap_or_else(|error| panic!("verify_history failed: {error}"));
    assert_eq!(
        history,
        ChainHistory {
            head: Some((5, stored_events[4].chain_hash)),
            last_batch_id: 1,
            anchored_to_seq: 2,
            unanchored_events: 3,
        }
    );
}

#[tokio::test]
async fn anchor_config_validate_rejects_zero_contract_from_bytes_and_bare_scheme_url() {
    let zero_contract = AnchorConfig {
        rpc_url: TEST_RPC_URL.to_string(),
        chain_id: TEST_CHAIN_ID,
        contract: ContractAddress::from_bytes([0; 20]),
        perp_indices: vec![],
    };
    assert_anchor_failure(zero_contract.validate(), AnchorFailureKind::InvalidConfig);

    for bare_url in ["http://", "https://"] {
        let config = AnchorConfig {
            rpc_url: bare_url.to_string(),
            chain_id: TEST_CHAIN_ID,
            contract: must_contract(TEST_CONTRACT),
            perp_indices: vec![],
        };
        assert_anchor_failure(config.validate(), AnchorFailureKind::InvalidConfig);
    }
}

#[tokio::test]
async fn sync_preserves_prices_after_transient_receipt_error_and_clears_reverted_tx_hash() {
    let vector = load_v1_vector();
    let stored_events: Vec<StoredEvent> = vector
        .records
        .iter()
        .take(2)
        .map(|record| to_stored_event(record, HASH_VERSION_V1))
        .collect();
    let config = test_config(vec![0]);
    let ledger = InMemoryLedgerStore::default();
    append_stored(&ledger, &stored_events).await;

    let store = InMemoryAnchorStore::default();
    store
        .save_anchor_config(&config)
        .await
        .unwrap_or_else(|error| panic!("save config failed: {error}"));
    let inner_chain = FakeChainAnchor::new(config.chain_id, config.contract);
    inner_chain
        .set_oracle_price(0, 77_000_000)
        .unwrap_or_else(|error| panic!("set_oracle_price failed: {error}"));
    inner_chain
        .hide_receipts(true)
        .unwrap_or_else(|error| panic!("hide_receipts failed: {error}"));
    let sleeper = RecordingSleeper::default();
    let clock = MutableClock::new(base_time());

    let submitted = run_anchor_cycle(
        &ledger,
        &store,
        &inner_chain,
        &sleeper,
        &clock,
        LEDGER_STREAM,
    )
    .await
    .unwrap_or_else(|error| panic!("first cycle failed: {error}"));
    assert!(matches!(
        submitted,
        AnchorCycleOutcome::Submitted { batch_id: 1, .. }
    ));

    inner_chain
        .hide_receipts(false)
        .unwrap_or_else(|error| panic!("unhide_receipts failed: {error}"));
    let flaky_sync = ScriptedReceiptChain::new(
        inner_chain,
        vec![Err(ChainClientError::new(
            ChainErrorKind::RateLimited,
            "429 during sync receipt fetch",
        ))],
    );
    let sync_err = run_anchor_cycle(
        &ledger,
        &store,
        &flaky_sync,
        &sleeper,
        &clock,
        LEDGER_STREAM,
    )
    .await;
    assert_anchor_failure(
        sync_err,
        AnchorFailureKind::Chain(ChainErrorKind::RateLimited),
    );

    let recovered = run_anchor_cycle(
        &ledger,
        &store,
        &flaky_sync,
        &sleeper,
        &clock,
        LEDGER_STREAM,
    )
    .await
    .unwrap_or_else(|error| panic!("recovery sync failed: {error}"));
    assert_eq!(
        recovered,
        AnchorCycleOutcome::NothingToAnchor {
            synced_batches: 1,
            last_batch_id: 1,
            last_to_seq: 2,
        }
    );
    let key = AnchorKey {
        chain_id: config.chain_id,
        contract: config.contract,
        stream: LEDGER_STREAM,
        batch_id: 1,
    };
    let prices = store
        .prices(key)
        .unwrap_or_else(|error| panic!("prices failed: {error}"));
    assert_eq!(
        prices,
        vec![PriceSnapshot {
            perp_index: 0,
            raw_oracle_px: Some(77_000_000),
        }]
    );

    let failed_store = InMemoryAnchorStore::default();
    failed_store
        .save_anchor_config(&config)
        .await
        .unwrap_or_else(|error| panic!("save config failed: {error}"));
    let reverted_tx_hash = [0xee; 32];
    failed_store
        .upsert_pending(&AnchorRecord {
            key,
            from_seq: 1,
            to_seq: 2,
            merkle_root: stored_events[0].leaf_hash,
            head_hash: stored_events[1].chain_hash,
            tx_hash: None,
            block_number: None,
            block_time: None,
            status: AnchorStatus::Pending,
            error: None,
            created_at: base_time(),
        })
        .await
        .unwrap_or_else(|error| panic!("upsert_pending failed: {error}"));
    failed_store
        .mark_submitted(key, reverted_tx_hash)
        .await
        .unwrap_or_else(|error| panic!("mark_submitted failed: {error}"));
    failed_store
        .mark_failed(key, "tx revert di blok 5")
        .await
        .unwrap_or_else(|error| panic!("mark_failed failed: {error}"));

    let synced_from_failed = run_anchor_cycle(
        &ledger,
        &failed_store,
        &flaky_sync,
        &sleeper,
        &clock,
        LEDGER_STREAM,
    )
    .await
    .unwrap_or_else(|error| panic!("sync from failed failed: {error}"));
    assert_eq!(
        synced_from_failed,
        AnchorCycleOutcome::NothingToAnchor {
            synced_batches: 1,
            last_batch_id: 1,
            last_to_seq: 2,
        }
    );
    let rows = failed_store
        .anchors(config.chain_id, config.contract, LEDGER_STREAM)
        .await
        .unwrap_or_else(|error| panic!("anchors failed: {error}"));
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].status, AnchorStatus::Confirmed);
    assert_eq!(rows[0].tx_hash, None);
}

#[tokio::test]
async fn in_memory_save_prices_is_idempotent_like_postgres() {
    let config = test_config(vec![0]);
    let store = InMemoryAnchorStore::default();
    let key = AnchorKey {
        chain_id: config.chain_id,
        contract: config.contract,
        stream: LEDGER_STREAM,
        batch_id: 1,
    };
    store
        .upsert_pending(&AnchorRecord {
            key,
            from_seq: 1,
            to_seq: 1,
            merkle_root: [0x11; 32],
            head_hash: [0x22; 32],
            tx_hash: None,
            block_number: None,
            block_time: None,
            status: AnchorStatus::Pending,
            error: None,
            created_at: base_time(),
        })
        .await
        .unwrap_or_else(|error| panic!("upsert_pending failed: {error}"));

    store
        .save_prices(
            key,
            &[PriceSnapshot {
                perp_index: 0,
                raw_oracle_px: Some(12_345),
            }],
        )
        .await
        .unwrap_or_else(|error| panic!("first save_prices failed: {error}"));
    store
        .save_prices(
            key,
            &[PriceSnapshot {
                perp_index: 0,
                raw_oracle_px: Some(99_999),
            }],
        )
        .await
        .unwrap_or_else(|error| panic!("second save_prices failed: {error}"));

    let saved = store
        .prices(key)
        .unwrap_or_else(|error| panic!("prices failed: {error}"));
    assert_eq!(
        saved,
        vec![PriceSnapshot {
            perp_index: 0,
            raw_oracle_px: Some(12_345),
        }]
    );
}
