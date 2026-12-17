use std::time::Duration;

use chrono::{DateTime, TimeDelta, TimeZone, Utc};
use ledger_app::{
    anchor_due, anchor_overview, AnchorConfig, AnchorDueReason, AnchorKey, AnchorRecord,
    AnchorSchedule, AnchorStatus, AnchorStore, AppError, CachedLedgerStore, ChainConfirmation,
    ContractAddress, InMemoryAnchorStore, InMemoryLedgerStore, KnowledgeIndexStore, LedgerStore,
    StoredEvent, ANCHOR_EVENT_THRESHOLD, ANCHOR_MAX_AGE, LEDGER_STREAM,
};
use ledger_core::{Event, EventType};
use ledger_hash::{
    canonical_payload_for_version, chain_hash, leaf_hash, merkle_root, Hash, GENESIS_HASH,
    HASH_VERSION_V2,
};
use rust_decimal::Decimal;
use uuid::Uuid;

const TEST_CHAIN_ID: u64 = 998;
const TEST_RPC_URL: &str = "https://rpc.example.test/evm";
const TEST_CONTRACT: &str = "0x1111111111111111111111111111111111111111";

type EventTimestamps = (Option<DateTime<Utc>>, Option<DateTime<Utc>>);

fn utc(year: i32, month: u32, day: u32, hour: u32, minute: u32, second: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(year, month, day, hour, minute, second)
        .single()
        .unwrap_or_else(|| panic!("invalid test timestamp"))
}

fn test_config() -> AnchorConfig {
    AnchorConfig {
        rpc_url: TEST_RPC_URL.to_string(),
        chain_id: TEST_CHAIN_ID,
        contract: TEST_CONTRACT
            .parse::<ContractAddress>()
            .unwrap_or_else(|error| panic!("invalid contract: {error}")),
        perp_indices: vec![],
    }
}

fn build_chain(timestamps: &[EventTimestamps]) -> Vec<StoredEvent> {
    let mut previous = GENESIS_HASH;
    let mut stored = Vec::with_capacity(timestamps.len());
    for (index, &(recorded_at, occurred_at)) in timestamps.iter().enumerate() {
        let seq = u64::try_from(index + 1).unwrap_or_else(|error| panic!("seq overflow: {error}"));
        let event = Event {
            seq,
            event_type: EventType::Deposit,
            asset: None,
            quantity: None,
            price_usd: None,
            amount_usd: Decimal::from(100),
            fee_usd: Decimal::ZERO,
            note: None,
            reverses_seq: None,
            event_id: Some(Uuid::from_u128(u128::from(seq))),
            occurred_at,
            recorded_at,
            source: Some("manual".to_string()),
            to_asset: None,
            to_quantity: None,
        };
        let salt = [u8::try_from((seq % 250) + 1).unwrap_or(1); 32];
        let payload = canonical_payload_for_version(&event, HASH_VERSION_V2)
            .unwrap_or_else(|error| panic!("canonical payload failed: {error}"));
        let leaf = leaf_hash(&salt, &payload);
        let link = chain_hash(&previous, &leaf);
        previous = link;
        stored.push(StoredEvent {
            event,
            salt,
            leaf_hash: leaf,
            chain_hash: link,
            hash_version: HASH_VERSION_V2,
        });
    }
    stored
}

fn root_and_head(events: &[StoredEvent], from_seq: u64, to_seq: u64) -> (Hash, Hash) {
    let start = usize::try_from(from_seq - 1).unwrap_or_else(|error| panic!("{error}"));
    let end = usize::try_from(to_seq).unwrap_or_else(|error| panic!("{error}"));
    let leaves: Vec<Hash> = events[start..end]
        .iter()
        .map(|stored| stored.leaf_hash)
        .collect();
    let root = merkle_root(&leaves).unwrap_or_else(|error| panic!("merkle_root failed: {error}"));
    let head = events[end - 1].chain_hash;
    (root, head)
}

async fn append_events(ledger: &InMemoryLedgerStore, events: &[StoredEvent]) {
    for stored in events {
        let next = stored.clone();
        ledger
            .append_with(move |_| Ok(next))
            .await
            .unwrap_or_else(|error| panic!("append failed: {error}"));
    }
}

fn anchor_record_with_hashes(
    config: &AnchorConfig,
    batch_id: u64,
    range: (u64, u64),
    hashes: (Hash, Hash),
    status: AnchorStatus,
    created_at: DateTime<Utc>,
) -> AnchorRecord {
    AnchorRecord {
        key: AnchorKey {
            chain_id: config.chain_id,
            contract: config.contract,
            stream: LEDGER_STREAM,
            batch_id,
        },
        from_seq: range.0,
        to_seq: range.1,
        merkle_root: hashes.0,
        head_hash: hashes.1,
        tx_hash: None,
        block_number: None,
        block_time: None,
        status,
        error: None,
        created_at,
    }
}

fn anchor_record(
    config: &AnchorConfig,
    batch_id: u64,
    from_seq: u64,
    to_seq: u64,
    status: AnchorStatus,
    created_at: DateTime<Utc>,
) -> AnchorRecord {
    let root_byte = u8::try_from((batch_id % 250) + 1).unwrap_or(1);
    anchor_record_with_hashes(
        config,
        batch_id,
        (from_seq, to_seq),
        ([root_byte; 32], [root_byte.wrapping_add(1); 32]),
        status,
        created_at,
    )
}

async fn save_batch(store: &InMemoryAnchorStore, record: &AnchorRecord, block_number: u64) {
    store
        .upsert_pending(record)
        .await
        .unwrap_or_else(|error| panic!("upsert_pending failed: {error}"));
    match record.status {
        AnchorStatus::Pending => {}
        AnchorStatus::Submitted => {
            store
                .mark_submitted(record.key, [0xaa; 32])
                .await
                .unwrap_or_else(|error| panic!("mark_submitted failed: {error}"));
        }
        AnchorStatus::Confirmed => {
            store
                .mark_confirmed(
                    record.key,
                    ChainConfirmation {
                        from_seq: record.from_seq,
                        to_seq: record.to_seq,
                        merkle_root: record.merkle_root,
                        head_hash: record.head_hash,
                        block_number,
                        block_time: Some(record.created_at),
                    },
                )
                .await
                .unwrap_or_else(|error| panic!("mark_confirmed failed: {error}"));
        }
        AnchorStatus::Failed => {
            store
                .mark_failed(record.key, "rpc timeout")
                .await
                .unwrap_or_else(|error| panic!("mark_failed failed: {error}"));
        }
    }
}

struct FakeKnowledgeStore {
    version: Result<u64, String>,
}

impl KnowledgeIndexStore for FakeKnowledgeStore {
    async fn knowledge_index_version(&self) -> Result<u64, AppError> {
        match &self.version {
            Ok(version) => Ok(*version),
            Err(detail) => Err(AppError::Store(detail.clone())),
        }
    }
}

#[test]
fn default_schedule_constants_match_spec() {
    let schedule = AnchorSchedule::default();
    assert_eq!(schedule.max_age, ANCHOR_MAX_AGE);
    assert_eq!(schedule.max_age, Duration::from_secs(24 * 60 * 60));
    assert_eq!(schedule.event_threshold, ANCHOR_EVENT_THRESHOLD);
    assert_eq!(schedule.event_threshold, 20);
}

#[test]
fn anchor_due_handles_empty_and_fully_anchored_ledgers() {
    let now = utc(2026, 6, 10, 12, 0, 0);
    let schedule = AnchorSchedule::default();
    assert_eq!(anchor_due(&[], 0, now, schedule), None);

    let events = build_chain(&[
        (
            Some(utc(2026, 6, 1, 0, 0, 0)),
            Some(utc(2026, 6, 1, 0, 0, 0)),
        ),
        (
            Some(utc(2026, 6, 2, 0, 0, 0)),
            Some(utc(2026, 6, 2, 0, 0, 0)),
        ),
    ]);
    assert_eq!(anchor_due(&events, 2, now, schedule), None);
    assert_eq!(anchor_due(&events, 99, now, schedule), None);
}

#[test]
fn anchor_due_respects_20_event_threshold_and_24_hour_boundary() {
    let start = utc(2026, 6, 10, 12, 0, 0);
    let schedule = AnchorSchedule::default();

    let nineteen = build_chain(&vec![(Some(start), Some(start)); 19]);
    let just_before_24h = start + TimeDelta::hours(24) - TimeDelta::seconds(1);
    let at_24h = start + TimeDelta::hours(24);
    assert_eq!(anchor_due(&nineteen, 0, just_before_24h, schedule), None);
    assert_eq!(
        anchor_due(&nineteen, 0, at_24h, schedule),
        Some(AnchorDueReason::Age)
    );

    let twenty = build_chain(&vec![(Some(start), Some(start)); 20]);
    assert_eq!(
        anchor_due(&twenty, 0, start + TimeDelta::seconds(1), schedule),
        Some(AnchorDueReason::EventCount)
    );
    assert_eq!(
        anchor_due(&twenty, 0, at_24h + TimeDelta::hours(5), schedule),
        Some(AnchorDueReason::EventCount)
    );
    assert_eq!(
        anchor_due(&twenty, 1, start + TimeDelta::seconds(1), schedule),
        None
    );

    let zero_threshold = AnchorSchedule {
        max_age: ANCHOR_MAX_AGE,
        event_threshold: 0,
    };
    assert_eq!(
        anchor_due(&nineteen[..1], 0, start, zero_threshold),
        Some(AnchorDueReason::EventCount)
    );
}

#[test]
fn anchor_due_prefers_recorded_at_falls_back_to_occurred_at_and_marks_timeless_due() {
    let now = utc(2026, 6, 10, 12, 0, 0);
    let old = now - TimeDelta::hours(48);
    let recent = now - TimeDelta::hours(1);
    let schedule = AnchorSchedule::default();

    let recorded_recent_occurred_old = build_chain(&[(Some(recent), Some(old))]);
    assert_eq!(
        anchor_due(&recorded_recent_occurred_old, 0, now, schedule),
        None
    );

    let mut fallback_old = build_chain(&[(Some(recent), Some(old))]);
    fallback_old[0].event.recorded_at = None;
    assert_eq!(
        anchor_due(&fallback_old, 0, now, schedule),
        Some(AnchorDueReason::Age)
    );

    let mut fallback_recent = build_chain(&[(Some(old), Some(recent))]);
    fallback_recent[0].event.recorded_at = None;
    assert_eq!(anchor_due(&fallback_recent, 0, now, schedule), None);

    let mut timeless = build_chain(&[(Some(recent), Some(recent))]);
    timeless[0].event.recorded_at = None;
    timeless[0].event.occurred_at = None;
    assert_eq!(
        anchor_due(&timeless, 0, now, schedule),
        Some(AnchorDueReason::Age)
    );

    let mixed = build_chain(&[(Some(old), Some(old)), (Some(recent), Some(recent))]);
    assert_eq!(
        anchor_due(&mixed, 0, now, schedule),
        Some(AnchorDueReason::Age)
    );
    assert_eq!(anchor_due(&mixed, 1, now, schedule), None);
}

#[tokio::test]
async fn anchor_overview_orders_batches_clamps_anchored_to_head_and_resolves_helpers() {
    let config = test_config();
    let ledger = InMemoryLedgerStore::default();
    let store = InMemoryAnchorStore::default();
    let start = utc(2026, 6, 10, 8, 0, 0);
    let events = build_chain(&[
        (Some(start), Some(start)),
        (
            Some(start + TimeDelta::hours(1)),
            Some(start + TimeDelta::hours(1)),
        ),
        (
            Some(start + TimeDelta::hours(2)),
            Some(start + TimeDelta::hours(2)),
        ),
        (
            Some(start + TimeDelta::hours(3)),
            Some(start + TimeDelta::hours(3)),
        ),
    ]);
    append_events(&ledger, &events).await;

    let unconfigured = anchor_overview(
        &ledger,
        &store,
        start + TimeDelta::hours(4),
        AnchorSchedule::default(),
    )
    .await
    .unwrap_or_else(|error| panic!("unconfigured overview failed: {error}"));
    assert_eq!(unconfigured.config, None);
    assert!(unconfigured.batches.is_empty());
    assert_eq!(unconfigured.ledger_head_seq, 4);
    assert_eq!(unconfigured.anchored_to_seq, 0);
    assert_eq!(unconfigured.unanchored_events, 4);
    assert_eq!(unconfigured.oldest_unanchored_at, Some(start));
    assert_eq!(unconfigured.next_due_at, Some(start + TimeDelta::hours(24)));
    assert_eq!(unconfigured.due, None);
    assert_eq!(unconfigured.tamper, None);

    store
        .save_anchor_config(&config)
        .await
        .unwrap_or_else(|error| panic!("save config failed: {error}"));
    let (batch1_root, batch1_head) = root_and_head(&events, 1, 2);
    save_batch(
        &store,
        &anchor_record_with_hashes(
            &config,
            1,
            (1, 2),
            (batch1_root, batch1_head),
            AnchorStatus::Confirmed,
            start,
        ),
        10,
    )
    .await;
    save_batch(
        &store,
        &anchor_record(
            &config,
            3,
            3,
            4,
            AnchorStatus::Submitted,
            start + TimeDelta::hours(3),
        ),
        12,
    )
    .await;
    save_batch(
        &store,
        &anchor_record(
            &config,
            2,
            3,
            3,
            AnchorStatus::Failed,
            start + TimeDelta::hours(2),
        ),
        11,
    )
    .await;

    let overview = anchor_overview(
        &ledger,
        &store,
        start + TimeDelta::hours(25),
        AnchorSchedule::default(),
    )
    .await
    .unwrap_or_else(|error| panic!("overview failed: {error}"));
    assert_eq!(overview.tamper, None);
    let batch_ids: Vec<u64> = overview
        .batches
        .iter()
        .map(|record| record.key.batch_id)
        .collect();
    assert_eq!(batch_ids, vec![3, 2, 1]);
    assert_eq!(
        overview.latest_batch().map(|record| record.key.batch_id),
        Some(3)
    );
    assert_eq!(
        overview
            .confirmed_batch_for(1)
            .map(|record| record.key.batch_id),
        Some(1)
    );
    assert_eq!(
        overview
            .confirmed_batch_for(2)
            .map(|record| record.key.batch_id),
        Some(1)
    );
    assert_eq!(overview.confirmed_batch_for(0), None);
    assert_eq!(overview.confirmed_batch_for(3), None);
    assert_eq!(overview.anchored_to_seq, 2);
    assert_eq!(overview.unanchored_events, 2);
    assert_eq!(
        overview.oldest_unanchored_at,
        Some(start + TimeDelta::hours(2))
    );
    assert_eq!(
        overview.next_due_at,
        Some(start + TimeDelta::hours(2) + TimeDelta::hours(24))
    );
    assert_eq!(overview.due, None);

    save_batch(
        &store,
        &anchor_record(
            &config,
            4,
            3,
            10,
            AnchorStatus::Confirmed,
            start + TimeDelta::hours(4),
        ),
        15,
    )
    .await;
    let clamped = anchor_overview(
        &ledger,
        &store,
        start + TimeDelta::hours(50),
        AnchorSchedule::default(),
    )
    .await
    .unwrap_or_else(|error| panic!("clamped overview failed: {error}"));
    assert_eq!(clamped.ledger_head_seq, 4);
    assert_eq!(clamped.anchored_to_seq, 4);
    assert_eq!(clamped.unanchored_events, 0);
    assert_eq!(clamped.oldest_unanchored_at, None);
    assert_eq!(clamped.next_due_at, None);
    assert_eq!(clamped.due, None);
    let truncated_tamper = clamped
        .tamper
        .unwrap_or_else(|| panic!("expected truncation tamper when confirmed to_seq > head"));
    assert_eq!(truncated_tamper.seq, Some(5));
}

#[tokio::test]
async fn anchor_overview_detects_confirmed_batch_root_head_and_range_mismatch() {
    let config = test_config();
    let start = utc(2026, 6, 10, 8, 0, 0);
    let events = build_chain(&[
        (Some(start), Some(start)),
        (
            Some(start + TimeDelta::hours(1)),
            Some(start + TimeDelta::hours(1)),
        ),
    ]);
    let (valid_root, valid_head) = root_and_head(&events, 1, 2);

    let ledger = InMemoryLedgerStore::default();
    append_events(&ledger, &events).await;

    let bad_root_store = InMemoryAnchorStore::default();
    bad_root_store
        .save_anchor_config(&config)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    save_batch(
        &bad_root_store,
        &anchor_record_with_hashes(
            &config,
            1,
            (1, 2),
            ([0xee; 32], valid_head),
            AnchorStatus::Confirmed,
            start,
        ),
        10,
    )
    .await;
    let bad_root = anchor_overview(
        &ledger,
        &bad_root_store,
        start + TimeDelta::hours(2),
        AnchorSchedule::default(),
    )
    .await
    .unwrap_or_else(|error| panic!("{error}"));
    let bad_root_tamper = bad_root
        .tamper
        .unwrap_or_else(|| panic!("expected root mismatch tamper"));
    assert_eq!(bad_root_tamper.seq, None);

    let bad_head_store = InMemoryAnchorStore::default();
    bad_head_store
        .save_anchor_config(&config)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    save_batch(
        &bad_head_store,
        &anchor_record_with_hashes(
            &config,
            1,
            (1, 2),
            (valid_root, [0xdd; 32]),
            AnchorStatus::Confirmed,
            start,
        ),
        10,
    )
    .await;
    let bad_head = anchor_overview(
        &ledger,
        &bad_head_store,
        start + TimeDelta::hours(2),
        AnchorSchedule::default(),
    )
    .await
    .unwrap_or_else(|error| panic!("{error}"));
    let bad_head_tamper = bad_head
        .tamper
        .unwrap_or_else(|| panic!("expected head mismatch tamper"));
    assert_eq!(bad_head_tamper.seq, None);

    let bad_range_store = InMemoryAnchorStore::default();
    bad_range_store
        .save_anchor_config(&config)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    save_batch(
        &bad_range_store,
        &anchor_record_with_hashes(
            &config,
            1,
            (1, 2),
            (valid_root, valid_head),
            AnchorStatus::Pending,
            start,
        ),
        10,
    )
    .await;
    bad_range_store
        .mark_confirmed(
            AnchorKey {
                chain_id: config.chain_id,
                contract: config.contract,
                stream: LEDGER_STREAM,
                batch_id: 1,
            },
            ChainConfirmation {
                from_seq: 0,
                to_seq: 2,
                merkle_root: valid_root,
                head_hash: valid_head,
                block_number: 10,
                block_time: Some(start),
            },
        )
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let bad_range = anchor_overview(
        &ledger,
        &bad_range_store,
        start + TimeDelta::hours(2),
        AnchorSchedule::default(),
    )
    .await
    .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(bad_range.confirmed_batch_for(0), None);
    let bad_range_tamper = bad_range
        .tamper
        .unwrap_or_else(|| panic!("expected bad range tamper"));
    assert_eq!(bad_range_tamper.seq, None);
}

#[tokio::test]
async fn anchor_overview_reports_tamper_and_hash_errors() {
    let start = utc(2026, 6, 10, 8, 0, 0);
    let mut tampered_events = build_chain(&[
        (Some(start), Some(start)),
        (
            Some(start + TimeDelta::hours(1)),
            Some(start + TimeDelta::hours(1)),
        ),
    ]);
    tampered_events[1].event.note = Some("altered silently".to_string());

    let tampered_ledger = InMemoryLedgerStore::default();
    append_events(&tampered_ledger, &tampered_events).await;
    let store = InMemoryAnchorStore::default();
    let tampered_overview = anchor_overview(
        &tampered_ledger,
        &store,
        start + TimeDelta::hours(2),
        AnchorSchedule::default(),
    )
    .await
    .unwrap_or_else(|error| panic!("tampered overview should succeed with alarm: {error}"));
    let tamper = tampered_overview
        .tamper
        .unwrap_or_else(|| panic!("expected tamper report"));
    assert_eq!(tamper.seq, Some(2));
    assert!(!tamper.reason.is_empty());

    let mut hash_broken_events = build_chain(&[(Some(start), Some(start))]);
    hash_broken_events[0].event.source = None;
    let hash_ledger = InMemoryLedgerStore::default();
    append_events(&hash_ledger, &hash_broken_events).await;
    let hash_overview = anchor_overview(
        &hash_ledger,
        &store,
        start + TimeDelta::hours(2),
        AnchorSchedule::default(),
    )
    .await
    .unwrap_or_else(|error| panic!("hash-error overview should succeed with alarm: {error}"));
    let hash_tamper = hash_overview
        .tamper
        .unwrap_or_else(|| panic!("expected hash tamper report"));
    assert_eq!(hash_tamper.seq, None);
    assert!(!hash_tamper.reason.is_empty());
}

#[tokio::test]
async fn cached_ledger_store_forwards_knowledge_index_version() {
    let ok_store = CachedLedgerStore::new(FakeKnowledgeStore { version: Ok(42) });
    assert_eq!(
        ok_store
            .knowledge_index_version()
            .await
            .unwrap_or_else(|error| panic!("knowledge_index_version failed: {error}")),
        42
    );

    let err_store = CachedLedgerStore::new(FakeKnowledgeStore {
        version: Err("index unavailable".to_string()),
    });
    let err = err_store
        .knowledge_index_version()
        .await
        .err()
        .unwrap_or_else(|| panic!("expected store error"));
    assert!(matches!(err, AppError::Store(detail) if detail == "index unavailable"));
}
