use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, MutexGuard};

use ledger_hash::{verify_proof, Hash, MerkleProof};

use crate::anchor::{
    AnchorConfig, AnchorKey, AnchorReceipt, AnchorRecord, AnchorStatus, AnchorStore,
    AnchorSubmission, ChainAnchor, ChainClientError, ChainConfirmation, ChainErrorKind,
    ContractAddress, OnChainAnchor, OnChainStream, PriceSnapshot, MAX_PERP_INDICES,
    MAX_PROOF_SIBLINGS, MAX_STREAM,
};
use crate::canonical::keccak;
use crate::AppError;

const FAKE_GENESIS_TIMESTAMP: u64 = 1_767_225_600;

#[derive(Debug, Default)]
struct AnchorState {
    config: Option<AnchorConfig>,
    records: BTreeMap<AnchorKey, AnchorRecord>,
    prices: BTreeMap<(AnchorKey, u32), Option<u64>>,
}

#[derive(Debug, Default)]
pub struct InMemoryAnchorStore {
    state: Mutex<AnchorState>,
    locked_streams: Arc<Mutex<BTreeSet<u8>>>,
}

#[derive(Debug)]
pub struct InMemoryStreamLock {
    stream: u8,
    locked_streams: Arc<Mutex<BTreeSet<u8>>>,
}

impl Drop for InMemoryStreamLock {
    fn drop(&mut self) {
        if let Ok(mut locked) = self.locked_streams.lock() {
            locked.remove(&self.stream);
        }
    }
}

fn poisoned(error: impl std::fmt::Display) -> AppError {
    AppError::Store(error.to_string())
}

fn illegal_transition(key: AnchorKey, target: AnchorStatus) -> AppError {
    AppError::Store(format!(
        "transisi status anchor batch {} ke {} tidak sah",
        key.batch_id,
        target.as_str()
    ))
}

impl InMemoryAnchorStore {
    fn locked(&self) -> Result<MutexGuard<'_, AnchorState>, AppError> {
        self.state.lock().map_err(poisoned)
    }

    pub fn prices(&self, key: AnchorKey) -> Result<Vec<PriceSnapshot>, AppError> {
        Ok(self
            .locked()?
            .prices
            .iter()
            .filter(|((price_key, _), _)| *price_key == key)
            .map(|((_, perp_index), raw_oracle_px)| PriceSnapshot {
                perp_index: *perp_index,
                raw_oracle_px: *raw_oracle_px,
            })
            .collect())
    }

    fn transition(
        &self,
        key: AnchorKey,
        target: AnchorStatus,
        allowed: &[AnchorStatus],
        apply: impl FnOnce(&mut AnchorRecord, AnchorStatus),
    ) -> Result<(), AppError> {
        let mut state = self.locked()?;
        let record = state
            .records
            .get_mut(&key)
            .filter(|record| allowed.contains(&record.status))
            .ok_or_else(|| illegal_transition(key, target))?;
        let previous = record.status;
        record.status = target;
        apply(record, previous);
        Ok(())
    }
}

impl AnchorStore for InMemoryAnchorStore {
    type StreamLock = InMemoryStreamLock;

    async fn load_anchor_config(&self) -> Result<Option<AnchorConfig>, AppError> {
        Ok(self.locked()?.config.clone())
    }

    async fn save_anchor_config(&self, config: &AnchorConfig) -> Result<(), AppError> {
        config.validate()?;
        self.locked()?.config = Some(config.clone());
        Ok(())
    }

    async fn try_lock_stream(&self, stream: u8) -> Result<Option<InMemoryStreamLock>, AppError> {
        let mut locked = self.locked_streams.lock().map_err(poisoned)?;
        if !locked.insert(stream) {
            return Ok(None);
        }
        Ok(Some(InMemoryStreamLock {
            stream,
            locked_streams: Arc::clone(&self.locked_streams),
        }))
    }

    async fn anchors(
        &self,
        chain_id: u64,
        contract: ContractAddress,
        stream: u8,
    ) -> Result<Vec<AnchorRecord>, AppError> {
        Ok(self
            .locked()?
            .records
            .values()
            .filter(|record| {
                record.key.chain_id == chain_id
                    && record.key.contract == contract
                    && record.key.stream == stream
            })
            .cloned()
            .collect())
    }

    async fn upsert_pending(&self, record: &AnchorRecord) -> Result<(), AppError> {
        let mut state = self.locked()?;
        let replaceable = state.records.get(&record.key).is_none_or(|existing| {
            matches!(
                existing.status,
                AnchorStatus::Failed | AnchorStatus::Pending
            )
        });
        if !replaceable || record.from_seq == 0 || record.from_seq > record.to_seq {
            return Err(illegal_transition(record.key, AnchorStatus::Pending));
        }
        let pending = AnchorRecord {
            tx_hash: None,
            block_number: None,
            block_time: None,
            status: AnchorStatus::Pending,
            error: None,
            ..record.clone()
        };
        state.records.insert(record.key, pending);
        Ok(())
    }

    async fn mark_submitted(&self, key: AnchorKey, tx_hash: Hash) -> Result<(), AppError> {
        self.transition(
            key,
            AnchorStatus::Submitted,
            &[AnchorStatus::Pending],
            |record, _| {
                record.tx_hash = Some(tx_hash);
            },
        )
    }

    async fn mark_confirmed(
        &self,
        key: AnchorKey,
        confirmation: ChainConfirmation,
    ) -> Result<(), AppError> {
        self.transition(
            key,
            AnchorStatus::Confirmed,
            &[
                AnchorStatus::Pending,
                AnchorStatus::Submitted,
                AnchorStatus::Failed,
            ],
            |record, previous| {
                if previous != AnchorStatus::Submitted {
                    record.tx_hash = None;
                }
                record.from_seq = confirmation.from_seq;
                record.to_seq = confirmation.to_seq;
                record.merkle_root = confirmation.merkle_root;
                record.head_hash = confirmation.head_hash;
                record.block_number = Some(confirmation.block_number);
                record.block_time = confirmation.block_time;
                record.error = None;
            },
        )
    }

    async fn mark_failed(&self, key: AnchorKey, error: &str) -> Result<(), AppError> {
        let detail = crate::anchor::clip_error(error);
        self.transition(
            key,
            AnchorStatus::Failed,
            &[AnchorStatus::Pending, AnchorStatus::Submitted],
            |record, _| record.error = Some(detail),
        )
    }

    async fn save_prices(&self, key: AnchorKey, prices: &[PriceSnapshot]) -> Result<(), AppError> {
        let mut state = self.locked()?;
        if !state.records.contains_key(&key) {
            return Err(AppError::Store(format!(
                "anchor batch {} tidak ada",
                key.batch_id
            )));
        }
        for price in prices {
            state
                .prices
                .entry((key, price.perp_index))
                .or_insert(price.raw_oracle_px);
        }
        Ok(())
    }
}

#[derive(Debug, Default)]
struct FakeChainState {
    streams: BTreeMap<u8, OnChainStream>,
    anchors: BTreeMap<(u8, u64), OnChainAnchor>,
    receipts: BTreeMap<Hash, AnchorReceipt>,
    oracle_prices: BTreeMap<u32, u64>,
    block_number: u64,
    submissions: u64,
    next_submit_error: Option<ChainClientError>,
    hide_receipts: bool,
}

#[derive(Debug)]
pub struct FakeChainAnchor {
    chain_id: u64,
    contract: ContractAddress,
    state: Mutex<FakeChainState>,
}

fn chain_poisoned(error: impl std::fmt::Display) -> ChainClientError {
    ChainClientError::new(ChainErrorKind::Malformed, error.to_string())
}

fn reverted(reason: &str) -> ChainClientError {
    ChainClientError::new(ChainErrorKind::Reverted, reason)
}

impl FakeChainAnchor {
    pub fn new(chain_id: u64, contract: ContractAddress) -> Self {
        Self {
            chain_id,
            contract,
            state: Mutex::new(FakeChainState::default()),
        }
    }

    fn locked(&self) -> Result<MutexGuard<'_, FakeChainState>, ChainClientError> {
        self.state.lock().map_err(chain_poisoned)
    }

    pub fn set_oracle_price(
        &self,
        perp_index: u32,
        raw_oracle_px: u64,
    ) -> Result<(), ChainClientError> {
        self.locked()?
            .oracle_prices
            .insert(perp_index, raw_oracle_px);
        Ok(())
    }

    pub fn fail_next_submit(&self, error: ChainClientError) -> Result<(), ChainClientError> {
        self.locked()?.next_submit_error = Some(error);
        Ok(())
    }

    pub fn hide_receipts(&self, hidden: bool) -> Result<(), ChainClientError> {
        self.locked()?.hide_receipts = hidden;
        Ok(())
    }

    pub fn set_anchor(
        &self,
        stream: u8,
        batch_id: u64,
        anchor: OnChainAnchor,
    ) -> Result<(), ChainClientError> {
        self.locked()?.anchors.insert((stream, batch_id), anchor);
        Ok(())
    }

    pub fn reset(&self) -> Result<(), ChainClientError> {
        let mut state = self.locked()?;
        let oracle_prices = std::mem::take(&mut state.oracle_prices);
        *state = FakeChainState {
            oracle_prices,
            ..FakeChainState::default()
        };
        Ok(())
    }

    pub fn submissions(&self) -> Result<u64, ChainClientError> {
        Ok(self.locked()?.submissions)
    }
}

impl ChainAnchor for FakeChainAnchor {
    async fn chain_id(&self) -> Result<u64, ChainClientError> {
        Ok(self.chain_id)
    }

    fn contract(&self) -> ContractAddress {
        self.contract
    }

    async fn stream_state(&self, stream: u8) -> Result<OnChainStream, ChainClientError> {
        Ok(self
            .locked()?
            .streams
            .get(&stream)
            .copied()
            .unwrap_or_default())
    }

    async fn anchor_at(
        &self,
        stream: u8,
        batch_id: u64,
    ) -> Result<OnChainAnchor, ChainClientError> {
        Ok(self
            .locked()?
            .anchors
            .get(&(stream, batch_id))
            .copied()
            .unwrap_or_default())
    }

    async fn submit_anchor(&self, submission: &AnchorSubmission) -> Result<Hash, ChainClientError> {
        let mut state = self.locked()?;
        state.submissions += 1;
        if let Some(error) = state.next_submit_error.take() {
            return Err(error);
        }
        if submission.stream > MAX_STREAM {
            return Err(reverted("UnknownStream"));
        }
        if submission.perp_indices.len() > MAX_PERP_INDICES {
            return Err(reverted("TooManyAssets"));
        }
        let current = state
            .streams
            .get(&submission.stream)
            .copied()
            .unwrap_or_default();
        if submission.batch_id != current.last_batch_id.saturating_add(1) {
            return Err(reverted("BadBatchId"));
        }
        if submission.from_seq != current.last_to_seq.saturating_add(1)
            || submission.to_seq < submission.from_seq
        {
            return Err(reverted("BadRange"));
        }
        state.block_number += 1;
        let block_number = state.block_number;
        state.anchors.insert(
            (submission.stream, submission.batch_id),
            OnChainAnchor {
                from_seq: submission.from_seq,
                to_seq: submission.to_seq,
                timestamp: FAKE_GENESIS_TIMESTAMP + block_number,
                block_number,
                merkle_root: submission.merkle_root,
                head_hash: submission.head_hash,
            },
        );
        state.streams.insert(
            submission.stream,
            OnChainStream {
                last_batch_id: submission.batch_id,
                last_to_seq: submission.to_seq,
            },
        );
        let prices = submission
            .perp_indices
            .iter()
            .map(|perp_index| PriceSnapshot {
                perp_index: *perp_index,
                raw_oracle_px: state.oracle_prices.get(perp_index).copied(),
            })
            .collect();
        let tx_hash = keccak(&[
            &[submission.stream],
            &submission.batch_id.to_be_bytes(),
            &block_number.to_be_bytes(),
        ]);
        state.receipts.insert(
            tx_hash,
            AnchorReceipt {
                success: true,
                block_number,
                prices,
            },
        );
        Ok(tx_hash)
    }

    async fn receipt(&self, tx_hash: Hash) -> Result<Option<AnchorReceipt>, ChainClientError> {
        let state = self.locked()?;
        if state.hide_receipts {
            return Ok(None);
        }
        Ok(state.receipts.get(&tx_hash).cloned())
    }

    async fn verify_leaf(
        &self,
        stream: u8,
        batch_id: u64,
        leaf: Hash,
        proof: &MerkleProof,
    ) -> Result<bool, ChainClientError> {
        if proof.siblings.len() > MAX_PROOF_SIBLINGS {
            return Err(reverted("ProofTooLong"));
        }
        let state = self.locked()?;
        Ok(state
            .anchors
            .get(&(stream, batch_id))
            .is_some_and(|anchor| {
                anchor.exists() && verify_proof(&leaf, proof, &anchor.merkle_root)
            }))
    }
}
