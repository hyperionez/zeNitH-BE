use std::fmt::Display;
use std::str::FromStr;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Mutex;
use std::time::Duration;

use chrono::{DateTime, TimeZone, Utc};
use ledger_app::{
    record_experiment, run_experiment_anchor_cycle, verify_experiment_links, AnchorConfig,
    AnchorCycleOutcome, AnchorFailureKind, AnchorStore, AppError, ChainAnchor, Clock,
    ContractAddress, ExperimentDraft, ExperimentStore, FakeChainAnchor, InMemoryAnchorStore,
    InMemoryExperimentStore, SaltSource, Sleeper, StoredExperiment, EXPERIMENT_STREAM,
    FORECAST_STREAM, LEDGER_STREAM,
};
use ledger_hash::{ExperimentKind, Hash};
use uuid::Uuid;

const TEST_CHAIN_ID: u64 = 998;
const TEST_CONTRACT_HEX: &str = "0x1111111111111111111111111111111111111111";
const OTHER_CONTRACT_HEX: &str = "0x2222222222222222222222222222222222222222";
const TEST_RPC_URL: &str = "https://rpc.hyperliquid-testnet.example/evm";

fn must<T, E: Display>(result: Result<T, E>) -> T {
    result.unwrap_or_else(|error| panic!("{error}"))
}

struct FixedClock {
    current: Mutex<DateTime<Utc>>,
}

impl FixedClock {
    fn new(timestamp: DateTime<Utc>) -> Self {
        Self {
            current: Mutex::new(timestamp),
        }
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
struct NoopSleeper;

impl Sleeper for NoopSleeper {
    async fn sleep(&self, _duration: Duration) {}
}

fn sample_draft(index: u128, kind: ExperimentKind) -> ExperimentDraft {
    ExperimentDraft {
        record_id: Uuid::from_u128(0x5000 + index),
        experiment_id: "r1-rlvr-security-app".to_string(),
        kind,
        protocol_hash: [0x33; 32],
        testset_hash: Some([0x44; 32]),
        git_commit: "0123456789abcdef0123456789abcdef01234567".to_string(),
        note: format!("synthetic note {index}"),
    }
}

fn sample_config(contract: ContractAddress) -> AnchorConfig {
    AnchorConfig {
        rpc_url: TEST_RPC_URL.to_string(),
        chain_id: TEST_CHAIN_ID,
        contract,
        perp_indices: vec![],
    }
}

#[tokio::test]
async fn verify_experiment_links_rejects_every_tamper_vector() {
    let store = InMemoryExperimentStore::default();
    let clock = FixedClock::new(
        Utc.with_ymd_and_hms(2026, 6, 1, 10, 0, 0)
            .single()
            .unwrap_or_else(|| panic!("invalid timestamp")),
    );
    let salts = CounterSalt::default();

    must(
        record_experiment(
            &store,
            &clock,
            &salts,
            sample_draft(1, ExperimentKind::Preregistration),
        )
        .await,
    );
    must(
        record_experiment(
            &store,
            &clock,
            &salts,
            sample_draft(2, ExperimentKind::Amendment),
        )
        .await,
    );
    must(
        record_experiment(
            &store,
            &clock,
            &salts,
            sample_draft(3, ExperimentKind::Result),
        )
        .await,
    );

    let baseline = must(store.load_experiments().await);
    must(verify_experiment_links(&baseline));

    let mut skipped_seq = baseline.clone();
    skipped_seq.remove(1);
    assert!(matches!(
        verify_experiment_links(&skipped_seq),
        Err(AppError::Tampered { seq: 3, .. })
    ));

    let mut starts_at_two = baseline.clone();
    starts_at_two.remove(0);
    assert!(matches!(
        verify_experiment_links(&starts_at_two),
        Err(AppError::Tampered { seq: 2, .. })
    ));

    let mut reversed_order = baseline.clone();
    reversed_order.swap(0, 1);
    assert!(matches!(
        verify_experiment_links(&reversed_order),
        Err(AppError::Tampered { seq: 2, .. })
    ));

    type ExperimentMutation = fn(&mut StoredExperiment);
    let mutations: [(&str, ExperimentMutation); 12] = [
        ("record_id", |stored| {
            stored.record.record_id = Uuid::from_u128(0xbeef);
        }),
        ("created_at", |stored| {
            stored.record.created_at += chrono::Duration::microseconds(1);
        }),
        ("experiment_id", |stored| {
            stored.record.experiment_id = "forged-exp-01".to_string();
        }),
        ("kind", |stored| {
            stored.record.kind = ExperimentKind::Result;
        }),
        ("protocol_hash", |stored| {
            stored.record.protocol_hash[0] ^= 0x01;
        }),
        ("testset_hash", |stored| {
            stored.record.testset_hash = None;
        }),
        ("git_commit", |stored| {
            stored.record.git_commit = "deadbeef".to_string();
        }),
        ("note", |stored| {
            stored.record.note = "forged claim: ci_low > 0".to_string();
        }),
        ("hash_version", |stored| {
            stored.hash_version = 2;
        }),
        ("salt", |stored| {
            stored.salt[0] ^= 0x01;
        }),
        ("leaf_hash", |stored| {
            stored.leaf_hash[31] ^= 0x01;
        }),
        ("chain_hash", |stored| {
            stored.chain_hash[31] ^= 0x01;
        }),
    ];

    for (label, mutate) in mutations {
        let mut tampered = baseline.clone();
        mutate(&mut tampered[1]);
        assert!(
            matches!(
                verify_experiment_links(&tampered),
                Err(AppError::Tampered { seq: 2, .. })
            ),
            "tampering {label} must fail verify_experiment_links"
        );
    }

    let mut broken_genesis = baseline;
    broken_genesis[0].chain_hash[0] ^= 0x01;
    assert!(matches!(
        verify_experiment_links(&broken_genesis),
        Err(AppError::Tampered { seq: 1, .. })
    ));
}

#[tokio::test]
async fn record_experiment_blocks_tampered_chain_duplicates_and_invalid_drafts() {
    let submicro_timestamp = Utc
        .with_ymd_and_hms(2026, 6, 1, 10, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("invalid timestamp"))
        + chrono::Duration::nanoseconds(123_456_789);
    let clock = FixedClock::new(submicro_timestamp);
    let salts = CounterSalt::default();
    let store = InMemoryExperimentStore::default();

    let first = must(
        record_experiment(
            &store,
            &clock,
            &salts,
            sample_draft(1, ExperimentKind::Preregistration),
        )
        .await,
    );
    assert_eq!(
        first.record.created_at.timestamp_subsec_nanos(),
        123_456_000
    );
    must(verify_experiment_links(&must(
        store.load_experiments().await,
    )));

    let duplicate_error = record_experiment(
        &store,
        &clock,
        &salts,
        sample_draft(1, ExperimentKind::Result),
    )
    .await
    .err()
    .unwrap_or_else(|| panic!("duplicate record_id must be rejected"));
    assert!(matches!(duplicate_error, AppError::Store(_)));

    for invalid_draft in [
        ExperimentDraft {
            experiment_id: "../escape".to_string(),
            ..sample_draft(2, ExperimentKind::Result)
        },
        ExperimentDraft {
            git_commit: "abc;rm".to_string(),
            ..sample_draft(3, ExperimentKind::Result)
        },
        ExperimentDraft {
            note: "bad\0nul".to_string(),
            ..sample_draft(4, ExperimentKind::Result)
        },
        ExperimentDraft {
            note: "a".repeat(2001),
            ..sample_draft(5, ExperimentKind::Result)
        },
    ] {
        assert!(record_experiment(&store, &clock, &salts, invalid_draft)
            .await
            .is_err());
    }
    assert_eq!(must(store.load_experiments().await).len(), 1);

    let mut tampered = first;
    tampered.record.note = "forged after storage".to_string();
    let tampered_store = InMemoryExperimentStore::with_experiments(vec![tampered]);
    let append_error = record_experiment(
        &tampered_store,
        &clock,
        &salts,
        sample_draft(6, ExperimentKind::Result),
    )
    .await
    .err()
    .unwrap_or_else(|| panic!("append onto tampered chain must fail"));
    assert!(matches!(append_error, AppError::Tampered { seq: 1, .. }));
    assert_eq!(must(tampered_store.load_experiments().await).len(), 1);
}

#[tokio::test]
async fn experiment_anchor_cycle_enforces_stream2_isolation_and_blocks_tampered_or_rewound_history()
{
    let clock = FixedClock::new(
        Utc.with_ymd_and_hms(2026, 6, 1, 12, 0, 0)
            .single()
            .unwrap_or_else(|| panic!("invalid timestamp")),
    );
    let salts = CounterSalt::default();
    let sleeper = NoopSleeper;
    let contract = must(ContractAddress::from_str(TEST_CONTRACT_HEX));
    let other_contract = must(ContractAddress::from_str(OTHER_CONTRACT_HEX));

    let experiment_store = InMemoryExperimentStore::default();
    must(
        record_experiment(
            &experiment_store,
            &clock,
            &salts,
            sample_draft(1, ExperimentKind::Preregistration),
        )
        .await,
    );
    must(
        record_experiment(
            &experiment_store,
            &clock,
            &salts,
            sample_draft(2, ExperimentKind::Result),
        )
        .await,
    );

    let anchor_store = InMemoryAnchorStore::default();
    must(
        anchor_store
            .save_anchor_config(&sample_config(contract))
            .await,
    );
    let chain = FakeChainAnchor::new(TEST_CHAIN_ID, contract);

    let confirmed = must(
        run_experiment_anchor_cycle(&experiment_store, &anchor_store, &chain, &sleeper, &clock)
            .await,
    );
    assert!(matches!(
        confirmed,
        AnchorCycleOutcome::Confirmed {
            batch_id: 1,
            from_seq: 1,
            to_seq: 2,
            ..
        }
    ));

    let stream0_state = must(chain.stream_state(LEDGER_STREAM).await);
    let stream1_state = must(chain.stream_state(FORECAST_STREAM).await);
    let stream2_state = must(chain.stream_state(EXPERIMENT_STREAM).await);
    assert_eq!(stream0_state.last_batch_id, 0);
    assert_eq!(stream1_state.last_batch_id, 0);
    assert_eq!(stream2_state.last_batch_id, 1);
    assert_eq!(stream2_state.last_to_seq, 2);

    let wrong_contract_chain = FakeChainAnchor::new(TEST_CHAIN_ID, other_contract);
    let contract_error = run_experiment_anchor_cycle(
        &experiment_store,
        &anchor_store,
        &wrong_contract_chain,
        &sleeper,
        &clock,
    )
    .await
    .err()
    .unwrap_or_else(|| panic!("mismatched contract must fail"));
    assert!(matches!(
        contract_error,
        AppError::Anchor(failure) if failure.kind == AnchorFailureKind::InvalidConfig
    ));

    let busy_lock = must(anchor_store.try_lock_stream(EXPERIMENT_STREAM).await)
        .unwrap_or_else(|| panic!("expected stream 2 lock"));
    let busy_error =
        run_experiment_anchor_cycle(&experiment_store, &anchor_store, &chain, &sleeper, &clock)
            .await
            .err()
            .unwrap_or_else(|| panic!("busy stream 2 lock must fail"));
    assert!(matches!(
        busy_error,
        AppError::Anchor(failure) if failure.kind == AnchorFailureKind::Busy
    ));
    drop(busy_lock);

    let mut stored_records = must(experiment_store.load_experiments().await);
    let rewound_store = InMemoryExperimentStore::with_experiments(vec![stored_records[0].clone()]);
    let rewind_error =
        run_experiment_anchor_cycle(&rewound_store, &anchor_store, &chain, &sleeper, &clock)
            .await
            .err()
            .unwrap_or_else(|| panic!("rewound DB behind chain must raise Alarm"));
    assert!(matches!(
        rewind_error,
        AppError::Anchor(failure) if failure.kind == AnchorFailureKind::Alarm
    ));

    stored_records[1].record.note = "tampered after anchor".to_string();
    let tampered_store = InMemoryExperimentStore::with_experiments(stored_records);
    let fresh_anchor_store = InMemoryAnchorStore::default();
    must(
        fresh_anchor_store
            .save_anchor_config(&sample_config(contract))
            .await,
    );
    let fresh_chain = FakeChainAnchor::new(TEST_CHAIN_ID, contract);
    let tamper_error = run_experiment_anchor_cycle(
        &tampered_store,
        &fresh_anchor_store,
        &fresh_chain,
        &sleeper,
        &clock,
    )
    .await
    .err()
    .unwrap_or_else(|| panic!("tampered experiment records must raise Alarm"));
    assert!(matches!(
        tamper_error,
        AppError::Anchor(failure) if failure.kind == AnchorFailureKind::Alarm
    ));
    assert_eq!(
        must(fresh_chain.stream_state(EXPERIMENT_STREAM).await).last_batch_id,
        0
    );
}
