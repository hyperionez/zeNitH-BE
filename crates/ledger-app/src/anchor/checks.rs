use chrono::{DateTime, Utc};
use ledger_hash::{merkle_root, Hash};

use super::ChainItem;
use super::{
    alarm, AnchorConfig, AnchorKey, AnchorRecord, AnchorStatus, ChainConfirmation, OnChainAnchor,
    OnChainStream,
};
use crate::AppError;

pub(super) fn check_stream_state(stream: u8, on_chain: OnChainStream) -> Result<(), AppError> {
    let empty_batches = on_chain.last_batch_id == 0;
    let empty_events = on_chain.last_to_seq == 0;
    if empty_batches != empty_events || on_chain.last_batch_id > on_chain.last_to_seq {
        return Err(alarm(format!(
            "state stream {stream} di chain tidak konsisten: batch {} sampai #{}",
            on_chain.last_batch_id, on_chain.last_to_seq
        )));
    }
    Ok(())
}

pub(super) fn ensure_record_matches_chain(
    record: &AnchorRecord,
    anchored: &OnChainAnchor,
) -> Result<(), AppError> {
    let matches = anchored.exists()
        && record.from_seq == anchored.from_seq
        && record.to_seq == anchored.to_seq
        && record.merkle_root == anchored.merkle_root
        && record.head_hash == anchored.head_hash;
    if !matches {
        return Err(alarm(format!(
            "batch {} di DB berbeda dengan isi kontrak",
            record.key.batch_id
        )));
    }
    Ok(())
}

pub(super) fn confirmation_from_chain(
    batch_id: u64,
    anchored: &OnChainAnchor,
    events: &[impl ChainItem],
) -> Result<ChainConfirmation, AppError> {
    if !anchored.exists() {
        return Err(alarm(format!("batch {batch_id} tidak ada di kontrak")));
    }
    let root = batch_root(events, anchored.from_seq, anchored.to_seq)
        .map_err(|_| alarm(format!("rentang batch {batch_id} di chain di luar ledger")))?;
    if root != anchored.merkle_root {
        return Err(alarm(format!(
            "merkle root batch {batch_id} di chain tidak cocok dengan ledger"
        )));
    }
    if head_at(events, anchored.to_seq)? != anchored.head_hash {
        return Err(alarm(format!(
            "head hash batch {batch_id} di chain tidak cocok dengan chain hash #{}",
            anchored.to_seq
        )));
    }
    Ok(ChainConfirmation {
        from_seq: anchored.from_seq,
        to_seq: anchored.to_seq,
        merkle_root: anchored.merkle_root,
        head_hash: anchored.head_hash,
        block_number: anchored.block_number,
        block_time: anchored_time(anchored),
    })
}

pub(super) fn record_from_confirmation(
    key: AnchorKey,
    confirmation: &ChainConfirmation,
    created_at: Option<DateTime<Utc>>,
) -> AnchorRecord {
    AnchorRecord {
        key,
        from_seq: confirmation.from_seq,
        to_seq: confirmation.to_seq,
        merkle_root: confirmation.merkle_root,
        head_hash: confirmation.head_hash,
        tx_hash: None,
        block_number: None,
        block_time: None,
        status: AnchorStatus::Pending,
        error: None,
        created_at: created_at.unwrap_or(DateTime::<Utc>::UNIX_EPOCH),
    }
}

pub(crate) fn batch_root(
    events: &[impl ChainItem],
    from_seq: u64,
    to_seq: u64,
) -> Result<Hash, AppError> {
    let leaves = batch_leaves(events, from_seq, to_seq)?;
    Ok(merkle_root(&leaves)?)
}

pub(crate) fn batch_leaves(
    events: &[impl ChainItem],
    from_seq: u64,
    to_seq: u64,
) -> Result<Vec<Hash>, AppError> {
    let start = usize::try_from(from_seq.saturating_sub(1)).map_err(range_error)?;
    let end = usize::try_from(to_seq).map_err(range_error)?;
    if from_seq == 0 || from_seq > to_seq {
        return Err(alarm(format!(
            "rentang batch #{from_seq}..#{to_seq} tidak sah"
        )));
    }
    events
        .get(start..end)
        .map(|batch| batch.iter().map(ChainItem::leaf).collect())
        .ok_or_else(|| alarm(format!("rentang #{from_seq}..#{to_seq} di luar ledger")))
}

pub(super) fn head_at(events: &[impl ChainItem], to_seq: u64) -> Result<Hash, AppError> {
    let index = usize::try_from(to_seq.saturating_sub(1)).map_err(range_error)?;
    events
        .get(index)
        .filter(|_| to_seq != 0)
        .map(ChainItem::link)
        .ok_or_else(|| alarm(format!("event #{to_seq} tidak ada di ledger")))
}

pub(super) fn range_error(error: impl std::fmt::Display) -> AppError {
    alarm(error.to_string())
}

pub(super) fn anchored_time(anchored: &OnChainAnchor) -> Option<DateTime<Utc>> {
    i64::try_from(anchored.timestamp)
        .ok()
        .and_then(|seconds| DateTime::from_timestamp(seconds, 0))
}

pub(super) fn key_for(config: &AnchorConfig, stream: u8, batch_id: u64) -> AnchorKey {
    AnchorKey {
        chain_id: config.chain_id,
        contract: config.contract,
        stream,
        batch_id,
    }
}
