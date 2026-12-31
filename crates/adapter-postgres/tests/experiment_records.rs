use std::sync::atomic::{AtomicU8, Ordering};

use chrono::{DateTime, Duration, TimeZone, Utc};
use ledger_app::{
    record_experiment, verify_experiment_links, AppError, Clock, ExperimentDraft, ExperimentStore,
    SaltSource,
};
use ledger_hash::{ExperimentKind, Hash};
use uuid::Uuid;

mod common;

use common::TestDatabase;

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

fn utc_nanos(year: i32, month: u32, day: u32, hour: u32, nanos: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(year, month, day, hour, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("invalid datetime"))
        + Duration::nanoseconds(i64::from(nanos))
}

#[tokio::test]
async fn postgres_experiment_records_round_trip_with_non_ascii_and_optional_testset_hash() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };

    let clock = FixedClock(utc_nanos(2026, 6, 1, 14, 654_321_999));
    let salts = CountingSalt::new(31);

    let first = record_experiment(
        &database.store,
        &clock,
        &salts,
        ExperimentDraft {
            record_id: Uuid::new_v4(),
            experiment_id: "r1-synthetic-001".to_string(),
            kind: ExperimentKind::Preregistration,
            protocol_hash: [0xaa; 32],
            testset_hash: Some([0xbb; 32]),
            git_commit: "0123456789abcdef0123456789abcdef01234567".to_string(),
            note: "Initial synthetic pre-registration.".to_string(),
        },
    )
    .await
    .unwrap_or_else(|error| panic!("record 1 failed: {error:?}"));

    let non_ascii_note =
        "Perubahan: lr 5e-6 → 2e-6, “kutip” \"ganda\" \\ backslash\nbaris baru\ttab é 漢字 🧪";
    let second = record_experiment(
        &database.store,
        &clock,
        &salts,
        ExperimentDraft {
            record_id: Uuid::new_v4(),
            experiment_id: "r1-synthetic-001".to_string(),
            kind: ExperimentKind::Amendment,
            protocol_hash: [0xcc; 32],
            testset_hash: None,
            git_commit: "v0.13.0-test".to_string(),
            note: non_ascii_note.to_string(),
        },
    )
    .await
    .unwrap_or_else(|error| panic!("record 2 failed: {error:?}"));

    let third = record_experiment(
        &database.store,
        &clock,
        &salts,
        ExperimentDraft {
            record_id: Uuid::new_v4(),
            experiment_id: "r1-synthetic-001".to_string(),
            kind: ExperimentKind::Result,
            protocol_hash: [0xdd; 32],
            testset_hash: Some([0xbb; 32]),
            git_commit: "fedcba9876543210".to_string(),
            note: "".to_string(),
        },
    )
    .await
    .unwrap_or_else(|error| panic!("record 3 failed: {error:?}"));

    let loaded = database
        .store
        .load_experiments()
        .await
        .unwrap_or_else(|error| panic!("load_experiments failed: {error:?}"));

    assert_eq!(loaded.len(), 3);
    assert_eq!(loaded[0], first);
    assert_eq!(loaded[1], second);
    assert_eq!(loaded[2], third);
    assert_eq!(loaded[0].record.testset_hash, Some([0xbb; 32]));
    assert_eq!(loaded[1].record.testset_hash, None);
    assert_eq!(loaded[1].record.note, non_ascii_note);
    assert_eq!(loaded[2].record.testset_hash, Some([0xbb; 32]));
    assert_eq!(loaded[2].record.note, "");
    assert!(verify_experiment_links(&loaded).is_ok());

    database.drop_database().await;
}

#[tokio::test]
async fn concurrent_record_experiment_calls_produce_gapless_sequences_via_advisory_lock() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };

    let clock = FixedClock(utc_nanos(2026, 6, 2, 15, 111_222_000));
    let salts = CountingSalt::new(51);

    let draft_one = ExperimentDraft {
        record_id: Uuid::new_v4(),
        experiment_id: "r1-concurrent-001".to_string(),
        kind: ExperimentKind::Preregistration,
        protocol_hash: [0x12; 32],
        testset_hash: Some([0x34; 32]),
        git_commit: "aaaa1111".to_string(),
        note: "concurrent one".to_string(),
    };
    let draft_two = ExperimentDraft {
        record_id: Uuid::new_v4(),
        experiment_id: "r1-concurrent-001".to_string(),
        kind: ExperimentKind::Amendment,
        protocol_hash: [0x56; 32],
        testset_hash: None,
        git_commit: "bbbb2222".to_string(),
        note: "concurrent two".to_string(),
    };

    let (first_result, second_result) = tokio::join!(
        record_experiment(&database.store, &clock, &salts, draft_one),
        record_experiment(&database.store, &clock, &salts, draft_two),
    );
    let first = first_result.unwrap_or_else(|error| panic!("concurrent 1 failed: {error:?}"));
    let second = second_result.unwrap_or_else(|error| panic!("concurrent 2 failed: {error:?}"));

    let mut seqs = [first.record.seq, second.record.seq];
    seqs.sort_unstable();
    assert_eq!(seqs, [1, 2]);

    let loaded = database
        .store
        .load_experiments()
        .await
        .unwrap_or_else(|error| panic!("load_experiments failed: {error:?}"));
    assert_eq!(loaded.len(), 2);
    assert_eq!(loaded[0].record.seq, 1);
    assert_eq!(loaded[1].record.seq, 2);
    assert!(verify_experiment_links(&loaded).is_ok());

    database.drop_database().await;
}
