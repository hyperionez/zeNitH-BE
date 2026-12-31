use std::future::Future;

use ledger_hash::{
    canonical_experiment_payload, chain_hash, leaf_hash, ExperimentKind, ExperimentRecord, Hash,
    EXPERIMENT_HASH_VERSION_V1, GENESIS_HASH,
};
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::anchor::ChainItem;
use crate::proposals::stored_timestamp;
use crate::{AppError, Clock, SaltSource};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExperimentDraft {
    pub record_id: Uuid,
    pub experiment_id: String,
    pub kind: ExperimentKind,
    pub protocol_hash: Hash,
    pub testset_hash: Option<Hash>,
    pub git_commit: String,
    pub note: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredExperiment {
    pub record: ExperimentRecord,
    pub hash_version: u32,
    pub salt: Hash,
    pub leaf_hash: Hash,
    pub chain_hash: Hash,
}

impl ChainItem for StoredExperiment {
    fn leaf(&self) -> Hash {
        self.leaf_hash
    }

    fn link(&self) -> Hash {
        self.chain_hash
    }
}

pub trait ExperimentStore: Send + Sync {
    fn load_experiments(
        &self,
    ) -> impl Future<Output = Result<Vec<StoredExperiment>, AppError>> + Send;

    fn append_experiment_with<F>(
        &self,
        build_next: F,
    ) -> impl Future<Output = Result<StoredExperiment, AppError>> + Send
    where
        F: FnOnce(&[StoredExperiment]) -> Result<StoredExperiment, AppError> + Send;
}

fn tampered(seq: u64, reason: impl Into<String>) -> AppError {
    AppError::Tampered {
        seq,
        reason: reason.into(),
    }
}

pub fn verify_experiment_links(experiments: &[StoredExperiment]) -> Result<(), AppError> {
    let mut previous = GENESIS_HASH;
    for (expected_seq, stored) in (1_u64..).zip(experiments) {
        let seq = stored.record.seq;
        if seq != expected_seq {
            return Err(tampered(
                seq,
                format!("urutan eksperimen loncat, seharusnya #{expected_seq}"),
            ));
        }
        let payload = canonical_experiment_payload(&stored.record, stored.hash_version)
            .map_err(|error| tampered(seq, error.to_string()))?;
        let leaf = leaf_hash(&stored.salt, &payload);
        if leaf != stored.leaf_hash {
            return Err(tampered(
                seq,
                "leaf hash eksperimen tidak cocok dengan isinya",
            ));
        }
        let link = chain_hash(&previous, &leaf);
        if link != stored.chain_hash {
            return Err(tampered(seq, "chain hash eksperimen putus"));
        }
        previous = link;
    }
    Ok(())
}

pub async fn record_experiment(
    store: &impl ExperimentStore,
    clock: &impl Clock,
    salts: &impl SaltSource,
    draft: ExperimentDraft,
) -> Result<StoredExperiment, AppError> {
    let salt = salts.next_salt()?;
    let created_at = stored_timestamp(clock.now());
    store
        .append_experiment_with(move |existing| {
            verify_experiment_links(existing)?;
            let previous = existing
                .last()
                .map_or(GENESIS_HASH, |stored| stored.chain_hash);
            let record = ExperimentRecord {
                seq: u64::try_from(existing.len())
                    .unwrap_or(u64::MAX)
                    .saturating_add(1),
                record_id: draft.record_id,
                created_at,
                experiment_id: draft.experiment_id,
                kind: draft.kind,
                protocol_hash: draft.protocol_hash,
                testset_hash: draft.testset_hash,
                git_commit: draft.git_commit,
                note: draft.note,
            };
            let payload = canonical_experiment_payload(&record, EXPERIMENT_HASH_VERSION_V1)?;
            let leaf = leaf_hash(&salt, &payload);
            Ok(StoredExperiment {
                record,
                hash_version: EXPERIMENT_HASH_VERSION_V1,
                salt,
                leaf_hash: leaf,
                chain_hash: chain_hash(&previous, &leaf),
            })
        })
        .await
}

#[derive(Debug, Default)]
pub struct InMemoryExperimentStore {
    experiments: Mutex<Vec<StoredExperiment>>,
}

impl InMemoryExperimentStore {
    pub fn with_experiments(experiments: Vec<StoredExperiment>) -> Self {
        Self {
            experiments: Mutex::new(experiments),
        }
    }
}

impl ExperimentStore for InMemoryExperimentStore {
    async fn load_experiments(&self) -> Result<Vec<StoredExperiment>, AppError> {
        Ok(self.experiments.lock().await.clone())
    }

    async fn append_experiment_with<F>(&self, build_next: F) -> Result<StoredExperiment, AppError>
    where
        F: FnOnce(&[StoredExperiment]) -> Result<StoredExperiment, AppError> + Send,
    {
        let mut experiments = self.experiments.lock().await;
        let next = build_next(&experiments)?;
        if experiments
            .iter()
            .any(|stored| stored.record.record_id == next.record.record_id)
        {
            return Err(AppError::Store(
                "record_id eksperimen sudah ada".to_string(),
            ));
        }
        experiments.push(next.clone());
        Ok(next)
    }
}
