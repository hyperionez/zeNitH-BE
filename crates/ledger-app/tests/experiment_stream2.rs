use std::sync::atomic::{AtomicU8, Ordering};
use std::time::Duration as StdDuration;

use chrono::{DateTime, Duration, TimeZone, Utc};
use ledger_app::{
    record_experiment, run_experiment_anchor_cycle, verify_experiment_links, AnchorConfig,
    AnchorCycleOutcome, AnchorFailureKind, AnchorStore, AppError, ChainAnchor, Clock,
    ContractAddress, ExperimentDraft, ExperimentStore, FakeChainAnchor, InMemoryAnchorStore,
    InMemoryExperimentStore, SaltSource, Sleeper, EXPERIMENT_STREAM, FORECAST_STREAM,
    LEDGER_STREAM,
};
use ledger_hash::{
    canonical_experiment_payload, chain_hash, leaf_hash, merkle_proof, merkle_root, ExperimentKind,
    Hash, EXPERIMENT_HASH_VERSION_V1, GENESIS_HASH,
};
use uuid::Uuid;

const TEST_CHAIN_ID: u64 = 998;
const TEST_RPC_URL: &str = "https://rpc.example.test/evm";
const TEST_CONTRACT: &str = "0x2222222222222222222222222222222222222222";

struct FixedClock(DateTime<Utc>);

impl Clock for FixedClock {
    fn now(&self) -> DateTime<Utc> {
        self.0
    }
}

struct CountingSalt(AtomicU8);

impl CountingSalt {
    fn new(start: u8) -> Self {
        Self(AtomicU8::new(start))
    }
}

impl SaltSource for CountingSalt {
    fn next_salt(&self) -> Result<Hash, AppError> {
        let byte = self.0.fetch_add(1, Ordering::SeqCst);
        Ok([byte; 32])
    }
}

struct NoSleep;

impl Sleeper for NoSleep {
    async fn sleep(&self, _duration: StdDuration) {}
}

fn contract() -> ContractAddress {
    TEST_CONTRACT
        .parse()
        .unwrap_or_else(|error| panic!("invalid test contract: {error:?}"))
}

fn anchor_config() -> AnchorConfig {
    AnchorConfig {
        rpc_url: TEST_RPC_URL.to_string(),
        chain_id: TEST_CHAIN_ID,
        contract: contract(),
        perp_indices: vec![],
    }
}

fn utc_nanos(year: i32, month: u32, day: u32, hour: u32, nanos: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(year, month, day, hour, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("invalid date"))
        + Duration::nanoseconds(i64::from(nanos))
}

fn draft(
    id_seed: u128,
    experiment_id: &str,
    kind: ExperimentKind,
    testset_hash: Option<Hash>,
    note: &str,
) -> ExperimentDraft {
    ExperimentDraft {
        record_id: Uuid::from_u128(id_seed),
        experiment_id: experiment_id.to_string(),
        kind,
        protocol_hash: [0x33; 32],
        testset_hash,
        git_commit: "deadbeef12345678".to_string(),
        note: note.to_string(),
    }
}

#[tokio::test]
async fn record_experiment_truncates_sub_microsecond_timestamp_and_chains_hashes() {
    let store = InMemoryExperimentStore::default();
    let clock = FixedClock(utc_nanos(2026, 5, 10, 8, 123_456_789));
    let salts = CountingSalt::new(7);

    let first = record_experiment(
        &store,
        &clock,
        &salts,
        draft(
            1,
            "exp-alpha-01",
            ExperimentKind::Preregistration,
            Some([0x44; 32]),
            "start",
        ),
    )
    .await
    .unwrap_or_else(|error| panic!("first record failed: {error:?}"));

    assert_eq!(first.record.seq, 1);
    assert_eq!(
        first.record.created_at,
        utc_nanos(2026, 5, 10, 8, 123_456_000)
    );
    assert_eq!(first.hash_version, EXPERIMENT_HASH_VERSION_V1);
    assert_eq!(first.salt, [7; 32]);

    let expected_payload_1 =
        canonical_experiment_payload(&first.record, EXPERIMENT_HASH_VERSION_V1)
            .unwrap_or_else(|error| panic!("payload 1 failed: {error}"));
    let expected_leaf_1 = leaf_hash(&[7; 32], &expected_payload_1);
    let expected_chain_1 = chain_hash(&GENESIS_HASH, &expected_leaf_1);
    assert_eq!(first.leaf_hash, expected_leaf_1);
    assert_eq!(first.chain_hash, expected_chain_1);

    let second = record_experiment(
        &store,
        &clock,
        &salts,
        draft(
            2,
            "exp-alpha-01",
            ExperimentKind::Amendment,
            None,
            "lr tuned",
        ),
    )
    .await
    .unwrap_or_else(|error| panic!("second record failed: {error:?}"));

    assert_eq!(second.record.seq, 2);
    assert_eq!(second.salt, [8; 32]);
    let expected_payload_2 =
        canonical_experiment_payload(&second.record, EXPERIMENT_HASH_VERSION_V1)
            .unwrap_or_else(|error| panic!("payload 2 failed: {error}"));
    let expected_leaf_2 = leaf_hash(&[8; 32], &expected_payload_2);
    let expected_chain_2 = chain_hash(&expected_chain_1, &expected_leaf_2);
    assert_eq!(second.leaf_hash, expected_leaf_2);
    assert_eq!(second.chain_hash, expected_chain_2);

    let loaded = store
        .load_experiments()
        .await
        .unwrap_or_else(|error| panic!("load failed: {error:?}"));
    assert_eq!(loaded.len(), 2);
    assert!(verify_experiment_links(&loaded).is_ok());

    let duplicate = record_experiment(
        &store,
        &clock,
        &salts,
        draft(1, "exp-alpha-01", ExperimentKind::Result, None, "dup id"),
    )
    .await;
    assert!(matches!(duplicate, Err(AppError::Store(_))));
}

#[tokio::test]
async fn verify_experiment_links_detects_seq_jump_and_tampering_on_every_field() {
    assert!(verify_experiment_links(&[]).is_ok());

    let store = InMemoryExperimentStore::default();
    let clock = FixedClock(utc_nanos(2026, 5, 11, 9, 500_000_000));
    let salts = CountingSalt::new(11);

    let _ = record_experiment(
        &store,
        &clock,
        &salts,
        draft(
            101,
            "exp-beta-01",
            ExperimentKind::Preregistration,
            Some([0x55; 32]),
            "note one",
        ),
    )
    .await
    .unwrap_or_else(|error| panic!("record 1 failed: {error:?}"));
    let _ = record_experiment(
        &store,
        &clock,
        &salts,
        draft(102, "exp-beta-01", ExperimentKind::Result, None, "note two"),
    )
    .await
    .unwrap_or_else(|error| panic!("record 2 failed: {error:?}"));

    let valid = store
        .load_experiments()
        .await
        .unwrap_or_else(|error| panic!("load failed: {error:?}"));
    assert!(verify_experiment_links(&valid).is_ok());

    let mut seq_jump = valid.clone();
    seq_jump[1].record.seq = 3;
    assert!(matches!(
        verify_experiment_links(&seq_jump),
        Err(AppError::Tampered { seq: 3, .. })
    ));

    let mut seq_zero = valid.clone();
    seq_zero[0].record.seq = 0;
    assert!(matches!(
        verify_experiment_links(&seq_zero),
        Err(AppError::Tampered { seq: 0, .. })
    ));

    let mut bad_record_id = valid.clone();
    bad_record_id[0].record.record_id = Uuid::from_u128(999);
    assert!(matches!(
        verify_experiment_links(&bad_record_id),
        Err(AppError::Tampered { seq: 1, .. })
    ));

    let mut bad_created_at = valid.clone();
    bad_created_at[0].record.created_at += Duration::microseconds(1);
    assert!(matches!(
        verify_experiment_links(&bad_created_at),
        Err(AppError::Tampered { seq: 1, .. })
    ));

    let mut bad_experiment_id = valid.clone();
    bad_experiment_id[0].record.experiment_id = "exp-beta-99".to_string();
    assert!(matches!(
        verify_experiment_links(&bad_experiment_id),
        Err(AppError::Tampered { seq: 1, .. })
    ));

    let mut bad_kind = valid.clone();
    bad_kind[0].record.kind = ExperimentKind::Amendment;
    assert!(matches!(
        verify_experiment_links(&bad_kind),
        Err(AppError::Tampered { seq: 1, .. })
    ));

    let mut bad_protocol_hash = valid.clone();
    bad_protocol_hash[0].record.protocol_hash[0] ^= 0xff;
    assert!(matches!(
        verify_experiment_links(&bad_protocol_hash),
        Err(AppError::Tampered { seq: 1, .. })
    ));

    let mut bad_testset_dropped = valid.clone();
    bad_testset_dropped[0].record.testset_hash = None;
    assert!(matches!(
        verify_experiment_links(&bad_testset_dropped),
        Err(AppError::Tampered { seq: 1, .. })
    ));

    let mut bad_testset_added = valid.clone();
    bad_testset_added[1].record.testset_hash = Some([0x77; 32]);
    assert!(matches!(
        verify_experiment_links(&bad_testset_added),
        Err(AppError::Tampered { seq: 2, .. })
    ));

    let mut bad_git_commit = valid.clone();
    bad_git_commit[0].record.git_commit = "cafebabe".to_string();
    assert!(matches!(
        verify_experiment_links(&bad_git_commit),
        Err(AppError::Tampered { seq: 1, .. })
    ));

    let mut bad_note = valid.clone();
    bad_note[0].record.note = "altered".to_string();
    assert!(matches!(
        verify_experiment_links(&bad_note),
        Err(AppError::Tampered { seq: 1, .. })
    ));

    let mut bad_version = valid.clone();
    bad_version[0].hash_version = 2;
    assert!(matches!(
        verify_experiment_links(&bad_version),
        Err(AppError::Tampered { seq: 1, .. })
    ));

    let mut bad_salt = valid.clone();
    bad_salt[0].salt[0] ^= 0x01;
    assert!(matches!(
        verify_experiment_links(&bad_salt),
        Err(AppError::Tampered { seq: 1, .. })
    ));

    let mut bad_leaf = valid.clone();
    bad_leaf[0].leaf_hash[0] ^= 0x01;
    assert!(matches!(
        verify_experiment_links(&bad_leaf),
        Err(AppError::Tampered { seq: 1, .. })
    ));

    let mut bad_chain = valid;
    bad_chain[1].chain_hash[0] ^= 0x01;
    assert!(matches!(
        verify_experiment_links(&bad_chain),
        Err(AppError::Tampered { seq: 2, .. })
    ));
}

#[tokio::test]
async fn run_experiment_anchor_cycle_anchors_stream2_and_blocks_tampered_chain() {
    assert_eq!(EXPERIMENT_STREAM, 2);

    let experiments = InMemoryExperimentStore::default();
    let anchor_store = InMemoryAnchorStore::default();
    anchor_store
        .save_anchor_config(&anchor_config())
        .await
        .unwrap_or_else(|error| panic!("save config failed: {error:?}"));
    let chain = FakeChainAnchor::new(TEST_CHAIN_ID, contract());
    let clock = FixedClock(utc_nanos(2026, 5, 12, 10, 0));
    let salts = CountingSalt::new(21);

    let empty = run_experiment_anchor_cycle(&experiments, &anchor_store, &chain, &NoSleep, &clock)
        .await
        .unwrap_or_else(|error| panic!("empty anchor cycle failed: {error:?}"));
    assert_eq!(
        empty,
        AnchorCycleOutcome::NothingToAnchor {
            synced_batches: 0,
            last_batch_id: 0,
            last_to_seq: 0,
        }
    );

    let first = record_experiment(
        &experiments,
        &clock,
        &salts,
        draft(
            201,
            "exp-anchor-01",
            ExperimentKind::Preregistration,
            Some([0x66; 32]),
            "batch 1 a",
        ),
    )
    .await
    .unwrap_or_else(|error| panic!("record 1 failed: {error:?}"));
    let second = record_experiment(
        &experiments,
        &clock,
        &salts,
        draft(
            202,
            "exp-anchor-01",
            ExperimentKind::Amendment,
            None,
            "batch 1 b",
        ),
    )
    .await
    .unwrap_or_else(|error| panic!("record 2 failed: {error:?}"));

    let first_cycle =
        run_experiment_anchor_cycle(&experiments, &anchor_store, &chain, &NoSleep, &clock)
            .await
            .unwrap_or_else(|error| panic!("first anchor cycle failed: {error:?}"));
    assert_eq!(
        first_cycle,
        AnchorCycleOutcome::Confirmed {
            batch_id: 1,
            from_seq: 1,
            to_seq: 2,
            block_number: 1,
            synced_batches: 0,
        }
    );

    let stream2 = chain
        .stream_state(EXPERIMENT_STREAM)
        .await
        .unwrap_or_else(|error| panic!("stream_state failed: {error:?}"));
    assert_eq!(stream2.last_batch_id, 1);
    assert_eq!(stream2.last_to_seq, 2);

    let stream0 = chain
        .stream_state(LEDGER_STREAM)
        .await
        .unwrap_or_else(|error| panic!("stream 0 state failed: {error:?}"));
    let stream1 = chain
        .stream_state(FORECAST_STREAM)
        .await
        .unwrap_or_else(|error| panic!("stream 1 state failed: {error:?}"));
    assert_eq!(stream0.last_batch_id, 0);
    assert_eq!(stream1.last_batch_id, 0);

    let on_chain = chain
        .anchor_at(EXPERIMENT_STREAM, 1)
        .await
        .unwrap_or_else(|error| panic!("anchor_at failed: {error:?}"));
    let leaves = [first.leaf_hash, second.leaf_hash];
    let expected_root =
        merkle_root(&leaves).unwrap_or_else(|error| panic!("merkle_root failed: {error}"));
    assert_eq!(on_chain.merkle_root, expected_root);
    assert_eq!(on_chain.head_hash, second.chain_hash);

    for (index, leaf) in leaves.iter().enumerate() {
        let proof = merkle_proof(&leaves, index)
            .unwrap_or_else(|error| panic!("merkle_proof failed: {error}"));
        let verified = chain
            .verify_leaf(EXPERIMENT_STREAM, 1, *leaf, &proof)
            .await
            .unwrap_or_else(|error| panic!("verify_leaf failed: {error:?}"));
        assert!(verified);
    }

    let idle = run_experiment_anchor_cycle(&experiments, &anchor_store, &chain, &NoSleep, &clock)
        .await
        .unwrap_or_else(|error| panic!("idle cycle failed: {error:?}"));
    assert_eq!(
        idle,
        AnchorCycleOutcome::NothingToAnchor {
            synced_batches: 0,
            last_batch_id: 1,
            last_to_seq: 2,
        }
    );

    let _third = record_experiment(
        &experiments,
        &clock,
        &salts,
        draft(
            203,
            "exp-anchor-01",
            ExperimentKind::Result,
            Some([0x66; 32]),
            "batch 2",
        ),
    )
    .await
    .unwrap_or_else(|error| panic!("record 3 failed: {error:?}"));
    let second_cycle =
        run_experiment_anchor_cycle(&experiments, &anchor_store, &chain, &NoSleep, &clock)
            .await
            .unwrap_or_else(|error| panic!("second anchor cycle failed: {error:?}"));
    assert_eq!(
        second_cycle,
        AnchorCycleOutcome::Confirmed {
            batch_id: 2,
            from_seq: 3,
            to_seq: 3,
            block_number: 2,
            synced_batches: 0,
        }
    );

    let mut tampered_items = experiments
        .load_experiments()
        .await
        .unwrap_or_else(|error| panic!("load failed: {error:?}"));
    tampered_items[0].record.note = "tampered".to_string();
    let tampered_store = InMemoryExperimentStore::with_experiments(tampered_items);
    let alarm =
        run_experiment_anchor_cycle(&tampered_store, &anchor_store, &chain, &NoSleep, &clock).await;
    assert!(matches!(
        alarm,
        Err(AppError::Anchor(failure)) if failure.kind == AnchorFailureKind::Alarm
    ));
}
