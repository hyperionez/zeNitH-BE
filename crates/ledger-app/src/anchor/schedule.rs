use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};

use super::checks::{batch_root, head_at};
use super::{AnchorConfig, AnchorRecord, AnchorStatus, AnchorStore, LEDGER_STREAM};
use crate::use_cases::{event_count, verify_links};
use crate::{AppError, LedgerStore, StoredEvent};

pub const ANCHOR_MAX_AGE: Duration = Duration::from_secs(24 * 60 * 60);
pub const ANCHOR_EVENT_THRESHOLD: u64 = 20;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AnchorSchedule {
    pub max_age: Duration,
    pub event_threshold: u64,
}

impl Default for AnchorSchedule {
    fn default() -> Self {
        Self {
            max_age: ANCHOR_MAX_AGE,
            event_threshold: ANCHOR_EVENT_THRESHOLD,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AnchorDueReason {
    Age,
    EventCount,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LedgerTamper {
    pub seq: Option<u64>,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnchorOverview {
    pub config: Option<AnchorConfig>,
    pub batches: Vec<AnchorRecord>,
    pub ledger_head_seq: u64,
    pub anchored_to_seq: u64,
    pub unanchored_events: u64,
    pub oldest_unanchored_at: Option<DateTime<Utc>>,
    pub next_due_at: Option<DateTime<Utc>>,
    pub due: Option<AnchorDueReason>,
    pub tamper: Option<LedgerTamper>,
}

impl AnchorOverview {
    pub fn latest_batch(&self) -> Option<&AnchorRecord> {
        self.batches.iter().max_by_key(|record| record.key.batch_id)
    }

    pub fn confirmed_batch_for(&self, seq: u64) -> Option<&AnchorRecord> {
        if seq == 0 {
            return None;
        }
        self.batches.iter().find(|record| {
            record.status == AnchorStatus::Confirmed
                && record.from_seq <= seq
                && seq <= record.to_seq
        })
    }
}

pub fn anchor_due(
    events: &[StoredEvent],
    anchored_to_seq: u64,
    now: DateTime<Utc>,
    schedule: AnchorSchedule,
) -> Option<AnchorDueReason> {
    let unanchored = event_count(events.len()).saturating_sub(anchored_to_seq);
    if unanchored == 0 {
        return None;
    }
    if unanchored >= schedule.event_threshold.max(1) {
        return Some(AnchorDueReason::EventCount);
    }
    match due_at(events, anchored_to_seq, schedule) {
        Some(due_at) if due_at > now => None,
        _ => Some(AnchorDueReason::Age),
    }
}

pub async fn anchor_overview(
    ledger: &impl LedgerStore,
    store: &impl AnchorStore,
    now: DateTime<Utc>,
    schedule: AnchorSchedule,
) -> Result<AnchorOverview, AppError> {
    let config = store.load_anchor_config().await?;
    let mut batches = match &config {
        Some(config) => {
            store
                .anchors(config.chain_id, config.contract, LEDGER_STREAM)
                .await?
        }
        None => Vec::new(),
    };
    batches.sort_by_key(|record| std::cmp::Reverse(record.key.batch_id));
    let events = ledger.load_all().await?;
    let tamper = match verify_links(&events) {
        Ok(()) => None,
        Err(AppError::Tampered { seq, reason }) => Some(LedgerTamper {
            seq: Some(seq),
            reason,
        }),
        Err(AppError::Hash(error)) => Some(LedgerTamper {
            seq: None,
            reason: error.to_string(),
        }),
        Err(other) => return Err(other),
    }
    .or_else(|| confirmed_batch_tamper(&batches, &events));
    let ledger_head_seq = event_count(events.len());
    let anchored_to_seq = batches
        .iter()
        .filter(|record| record.status == AnchorStatus::Confirmed)
        .map(|record| record.to_seq)
        .max()
        .unwrap_or(0)
        .min(ledger_head_seq);
    let unanchored_events = ledger_head_seq - anchored_to_seq;
    let oldest_unanchored_at = first_unanchored(&events, anchored_to_seq).and_then(event_time);
    let next_due_at = (unanchored_events > 0)
        .then(|| due_at(&events, anchored_to_seq, schedule))
        .flatten();
    Ok(AnchorOverview {
        due: anchor_due(&events, anchored_to_seq, now, schedule),
        config,
        batches,
        ledger_head_seq,
        anchored_to_seq,
        unanchored_events,
        oldest_unanchored_at,
        next_due_at,
        tamper,
    })
}

fn confirmed_batch_tamper(
    batches: &[AnchorRecord],
    events: &[StoredEvent],
) -> Option<LedgerTamper> {
    let head = event_count(events.len());
    batches
        .iter()
        .rev()
        .filter(|record| record.status == AnchorStatus::Confirmed)
        .find_map(|record| {
            let batch_id = record.key.batch_id;
            if record.from_seq == 0 || record.from_seq > record.to_seq {
                return Some(LedgerTamper {
                    seq: None,
                    reason: format!("rentang batch {batch_id} di DB tidak sah"),
                });
            }
            if record.to_seq > head {
                return Some(LedgerTamper {
                    seq: Some(head.saturating_add(1)),
                    reason: format!(
                        "batch {batch_id} ter-anchor sampai #{}, ledger hanya punya {head} event",
                        record.to_seq
                    ),
                });
            }
            let root_matches = batch_root(events, record.from_seq, record.to_seq)
                .is_ok_and(|root| root == record.merkle_root);
            let head_matches =
                head_at(events, record.to_seq).is_ok_and(|hash| hash == record.head_hash);
            (!root_matches || !head_matches).then(|| LedgerTamper {
                seq: None,
                reason: format!(
                    "isi event #{}..#{} tidak cocok dengan batch {batch_id} yang ter-anchor",
                    record.from_seq, record.to_seq
                ),
            })
        })
}

fn first_unanchored(events: &[StoredEvent], anchored_to_seq: u64) -> Option<&StoredEvent> {
    usize::try_from(anchored_to_seq)
        .ok()
        .and_then(|index| events.get(index))
}

fn event_time(stored_event: &StoredEvent) -> Option<DateTime<Utc>> {
    stored_event
        .event
        .recorded_at
        .or(stored_event.event.occurred_at)
}

fn due_at(
    events: &[StoredEvent],
    anchored_to_seq: u64,
    schedule: AnchorSchedule,
) -> Option<DateTime<Utc>> {
    let since = first_unanchored(events, anchored_to_seq).and_then(event_time)?;
    let max_age = TimeDelta::from_std(schedule.max_age).ok()?;
    since.checked_add_signed(max_age)
}
