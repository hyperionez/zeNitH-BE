use ledger_app::{AppError, ExperimentStore, StoredExperiment};
use ledger_hash::{ExperimentKind, ExperimentRecord, Hash};
use sqlx::postgres::PgRow;
use sqlx::Row;
use uuid::Uuid;

use crate::{database_error, from_database_seq, store_error, to_database_seq, PostgresLedgerStore};

const EXPERIMENT_LOCK_KEY: i64 = 7_302_001;

const LOCK_EXPERIMENTS: &str = "SELECT pg_advisory_xact_lock($1)";

const SELECT_EXPERIMENTS: &str = "SELECT seq, record_id, created_at, experiment_id, kind, \
     protocol_hash, testset_hash, git_commit, note, hash_version, salt, leaf_hash, chain_hash \
     FROM experiment_records ORDER BY seq";

const INSERT_EXPERIMENT: &str = "INSERT INTO experiment_records (seq, record_id, created_at, \
     experiment_id, kind, protocol_hash, testset_hash, git_commit, note, hash_version, salt, \
     leaf_hash, chain_hash) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)";

fn hash_from_bytes(bytes: Vec<u8>, column: &str) -> Result<Hash, AppError> {
    bytes
        .try_into()
        .map_err(|_| AppError::Store(format!("{column} eksperimen di database bukan 32 byte")))
}

fn hash_column(row: &PgRow, column: &str) -> Result<Hash, AppError> {
    hash_from_bytes(row.try_get(column).map_err(store_error)?, column)
}

fn experiment_from_row(row: &PgRow) -> Result<StoredExperiment, AppError> {
    let kind: String = row.try_get("kind").map_err(store_error)?;
    let testset_hash: Option<Vec<u8>> = row.try_get("testset_hash").map_err(store_error)?;
    let hash_version: i16 = row.try_get("hash_version").map_err(store_error)?;
    Ok(StoredExperiment {
        record: ExperimentRecord {
            seq: from_database_seq(row.try_get("seq").map_err(store_error)?)?,
            record_id: row.try_get::<Uuid, _>("record_id").map_err(store_error)?,
            created_at: row.try_get("created_at").map_err(store_error)?,
            experiment_id: row.try_get("experiment_id").map_err(store_error)?,
            kind: ExperimentKind::from_code(&kind)
                .ok_or_else(|| AppError::Store("kind eksperimen tidak dikenal".to_string()))?,
            protocol_hash: hash_column(row, "protocol_hash")?,
            testset_hash: testset_hash
                .map(|bytes| hash_from_bytes(bytes, "testset_hash"))
                .transpose()?,
            git_commit: row.try_get("git_commit").map_err(store_error)?,
            note: row.try_get("note").map_err(store_error)?,
        },
        hash_version: u32::try_from(hash_version).map_err(store_error)?,
        salt: hash_column(row, "salt")?,
        leaf_hash: hash_column(row, "leaf_hash")?,
        chain_hash: hash_column(row, "chain_hash")?,
    })
}

impl ExperimentStore for PostgresLedgerStore {
    async fn load_experiments(&self) -> Result<Vec<StoredExperiment>, AppError> {
        let rows = sqlx::query(SELECT_EXPERIMENTS)
            .fetch_all(&self.pool)
            .await
            .map_err(store_error)?;
        rows.iter().map(experiment_from_row).collect()
    }

    async fn append_experiment_with<F>(&self, build_next: F) -> Result<StoredExperiment, AppError>
    where
        F: FnOnce(&[StoredExperiment]) -> Result<StoredExperiment, AppError> + Send,
    {
        let mut transaction = self.pool.begin().await.map_err(database_error)?;
        sqlx::query(LOCK_EXPERIMENTS)
            .bind(EXPERIMENT_LOCK_KEY)
            .execute(&mut *transaction)
            .await
            .map_err(database_error)?;
        let rows = sqlx::query(SELECT_EXPERIMENTS)
            .fetch_all(&mut *transaction)
            .await
            .map_err(store_error)?;
        let existing = rows
            .iter()
            .map(experiment_from_row)
            .collect::<Result<Vec<_>, _>>()?;
        let next = build_next(&existing)?;
        let record = &next.record;
        sqlx::query(INSERT_EXPERIMENT)
            .bind(to_database_seq(record.seq)?)
            .bind(record.record_id)
            .bind(record.created_at)
            .bind(&record.experiment_id)
            .bind(record.kind.as_code())
            .bind(record.protocol_hash.as_slice())
            .bind(record.testset_hash.as_ref().map(<[u8; 32]>::as_slice))
            .bind(&record.git_commit)
            .bind(&record.note)
            .bind(i16::try_from(next.hash_version).map_err(store_error)?)
            .bind(next.salt.as_slice())
            .bind(next.leaf_hash.as_slice())
            .bind(next.chain_hash.as_slice())
            .execute(&mut *transaction)
            .await
            .map_err(database_error)?;
        transaction.commit().await.map_err(database_error)?;
        Ok(next)
    }
}
