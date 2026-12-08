use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};
use ledger_app::{
    AppError, ApprovedProposalBatch, Proposal, ProposalBatch, ProposalBatchCursor,
    ProposalBatchPage, ProposalDraft, ProposalSource, ProposalStatus, ProposalStore,
    ProposalWarning, StoredEvent,
};
use sqlx::postgres::PgRow;
use sqlx::{PgConnection, Row};
use uuid::Uuid;

use crate::{
    database_error, from_database_seq, insert_event, load_events, lock_ledger, store_error,
    to_database_seq, PostgresLedgerStore,
};

macro_rules! select_proposals {
    () => {
        "SELECT id, batch_id, batch_ord, created_at, updated_at, decided_at, source, \
         draft::text AS draft, rationale, warnings::text AS warnings, status, resulting_seq, \
         reconciliation_fingerprint FROM proposals "
    };
}

const INSERT_PROPOSAL: &str = "INSERT INTO proposals (id, batch_id, batch_ord, created_at, \
     updated_at, decided_at, source, draft, rationale, warnings, status, resulting_seq, \
     reconciliation_fingerprint) VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb, $9, \
     $10::jsonb, $11, $12, $13)";

const SELECT_PENDING_RECONCILIATION: &str = "SELECT DISTINCT ON (reconciliation_fingerprint) \
     reconciliation_fingerprint, batch_id FROM proposals \
     WHERE status = 'PENDING' AND reconciliation_fingerprint = ANY($1) \
     ORDER BY reconciliation_fingerprint, created_at, batch_id";

const LOCK_RECONCILIATION_FINGERPRINT: &str =
    "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))";

const SELECT_PROPOSAL: &str = concat!(select_proposals!(), "WHERE id = $1");

const SELECT_BATCH: &str = concat!(
    select_proposals!(),
    "WHERE batch_id = $1 ORDER BY batch_ord"
);

const LOCK_BATCH: &str = concat!(
    select_proposals!(),
    "WHERE batch_id = $1 ORDER BY batch_ord FOR UPDATE"
);

const SELECT_BATCHES: &str = concat!(
    select_proposals!(),
    "WHERE batch_id = ANY($1) ORDER BY batch_id, batch_ord"
);

const COUNT_PENDING_BATCHES: &str =
    "SELECT COUNT(DISTINCT batch_id) FROM proposals WHERE status = 'PENDING'";

const SELECT_BATCH_PAGE: &str = "WITH batches AS ( \
       SELECT batch_id, max(status) AS status, min(created_at) AS created_at, \
              max(decided_at) AS decided_at \
       FROM proposals GROUP BY batch_id \
     ), keyed AS ( \
       SELECT batch_id, CASE WHEN $1::text IN ('APPROVED', 'REJECTED') \
              THEN coalesce(decided_at, created_at) ELSE created_at END AS sort_at \
       FROM batches WHERE $1::text IS NULL OR status = $1::text \
     ) \
     SELECT batch_id FROM keyed \
     WHERE $2::timestamptz IS NULL OR (sort_at, batch_id) < ($2::timestamptz, $3::uuid) \
     ORDER BY sort_at DESC, batch_id DESC LIMIT $4";

const UPDATE_PENDING_DRAFT: &str = concat!(
    "WITH updated AS (UPDATE proposals SET draft = $2::jsonb, warnings = $3::jsonb, \
     updated_at = $4 WHERE id = $1 AND status = 'PENDING' RETURNING *) ",
    "SELECT id, batch_id, batch_ord, created_at, updated_at, decided_at, source, \
     draft::text AS draft, rationale, warnings::text AS warnings, status, resulting_seq, \
     reconciliation_fingerprint FROM updated"
);

const REJECT_BATCH: &str = "UPDATE proposals SET status = 'REJECTED', decided_at = $2, \
     updated_at = $2 WHERE batch_id = $1 AND status = 'PENDING'";

const APPROVE_PROPOSAL: &str = "UPDATE proposals SET status = 'APPROVED', resulting_seq = $2, \
     decided_at = $3, updated_at = $3 WHERE id = $1 AND status = 'PENDING'";

fn json_text<T: serde::Serialize>(value: &T) -> Result<String, AppError> {
    serde_json::to_string(value).map_err(store_error)
}

fn proposal_from_row(row: &PgRow) -> Result<Proposal, AppError> {
    let source: String = row.try_get("source").map_err(store_error)?;
    let status: String = row.try_get("status").map_err(store_error)?;
    let draft: String = row.try_get("draft").map_err(store_error)?;
    let warnings: String = row.try_get("warnings").map_err(store_error)?;
    let batch_ord: i32 = row.try_get("batch_ord").map_err(store_error)?;
    let resulting_seq: Option<i64> = row.try_get("resulting_seq").map_err(store_error)?;
    Ok(Proposal {
        id: row.try_get("id").map_err(store_error)?,
        batch_id: row.try_get("batch_id").map_err(store_error)?,
        batch_ord: u32::try_from(batch_ord).map_err(store_error)?,
        created_at: row.try_get("created_at").map_err(store_error)?,
        updated_at: row.try_get("updated_at").map_err(store_error)?,
        decided_at: row.try_get("decided_at").map_err(store_error)?,
        source: ProposalSource::from_code(&source)
            .ok_or_else(|| AppError::Store(format!("sumber usulan tidak dikenal: {source}")))?,
        draft: serde_json::from_str::<ProposalDraft>(&draft).map_err(store_error)?,
        rationale: row.try_get("rationale").map_err(store_error)?,
        warnings: serde_json::from_str::<Vec<ProposalWarning>>(&warnings).map_err(store_error)?,
        status: ProposalStatus::from_code(&status)
            .ok_or_else(|| AppError::Store(format!("status usulan tidak dikenal: {status}")))?,
        resulting_seq: resulting_seq.map(from_database_seq).transpose()?,
        reconciliation_fingerprint: row
            .try_get("reconciliation_fingerprint")
            .map_err(store_error)?,
    })
}

fn proposals_from_rows(rows: &[PgRow]) -> Result<Vec<Proposal>, AppError> {
    rows.iter().map(proposal_from_row).collect()
}

async fn locked_pending_batch(
    connection: &mut PgConnection,
    batch_id: Uuid,
) -> Result<Vec<Proposal>, AppError> {
    let rows = sqlx::query(LOCK_BATCH)
        .bind(batch_id)
        .fetch_all(&mut *connection)
        .await
        .map_err(database_error)?;
    let batch = proposals_from_rows(&rows)?;
    if batch.is_empty() {
        return Err(AppError::ProposalNotFound { id: batch_id });
    }
    if batch
        .iter()
        .any(|proposal| proposal.status != ProposalStatus::Pending)
    {
        return Err(AppError::ProposalConflict { id: batch_id });
    }
    Ok(batch)
}

impl ProposalStore for PostgresLedgerStore {
    async fn insert_proposals(&self, proposals: &[Proposal]) -> Result<(), AppError> {
        let mut transaction = self.pool.begin().await.map_err(database_error)?;
        let fingerprints: BTreeSet<&str> = proposals
            .iter()
            .filter_map(|proposal| proposal.reconciliation_fingerprint.as_deref())
            .collect();
        if !fingerprints.is_empty() {
            for fingerprint in &fingerprints {
                sqlx::query(LOCK_RECONCILIATION_FINGERPRINT)
                    .bind(*fingerprint)
                    .execute(&mut *transaction)
                    .await
                    .map_err(database_error)?;
            }
            let wanted: Vec<&str> = fingerprints.into_iter().collect();
            let rows = sqlx::query(SELECT_PENDING_RECONCILIATION)
                .bind(&wanted)
                .fetch_all(&mut *transaction)
                .await
                .map_err(database_error)?;
            if let Some(row) = rows.first() {
                let id: Uuid = row.try_get("batch_id").map_err(store_error)?;
                return Err(AppError::ProposalConflict { id });
            }
        }
        for proposal in proposals {
            sqlx::query(INSERT_PROPOSAL)
                .bind(proposal.id)
                .bind(proposal.batch_id)
                .bind(i32::try_from(proposal.batch_ord).map_err(store_error)?)
                .bind(proposal.created_at)
                .bind(proposal.updated_at)
                .bind(proposal.decided_at)
                .bind(proposal.source.as_code())
                .bind(json_text(&proposal.draft)?)
                .bind(&proposal.rationale)
                .bind(json_text(&proposal.warnings)?)
                .bind(proposal.status.as_code())
                .bind(proposal.resulting_seq.map(to_database_seq).transpose()?)
                .bind(proposal.reconciliation_fingerprint.as_deref())
                .execute(&mut *transaction)
                .await
                .map_err(database_error)?;
        }
        transaction.commit().await.map_err(database_error)
    }

    async fn count_pending_batches(&self) -> Result<u32, AppError> {
        let count: i64 = sqlx::query_scalar(COUNT_PENDING_BATCHES)
            .fetch_one(&self.pool)
            .await
            .map_err(database_error)?;
        u32::try_from(count).map_err(store_error)
    }

    async fn list_proposal_batches(
        &self,
        status: Option<ProposalStatus>,
        limit: u32,
        before: Option<ProposalBatchCursor>,
    ) -> Result<ProposalBatchPage, AppError> {
        let mut snapshot = self
            .pool
            .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .await
            .map_err(database_error)?;
        let batch_ids: Vec<Uuid> = sqlx::query_scalar(SELECT_BATCH_PAGE)
            .bind(status.map(ProposalStatus::as_code))
            .bind(before.map(|cursor| cursor.sort_at))
            .bind(before.map(|cursor| cursor.batch_id))
            .bind(i64::from(limit) + 1)
            .fetch_all(&mut *snapshot)
            .await
            .map_err(database_error)?;
        let rows = sqlx::query(SELECT_BATCHES)
            .bind(&batch_ids)
            .fetch_all(&mut *snapshot)
            .await
            .map_err(database_error)?;
        snapshot.commit().await.map_err(database_error)?;
        let items = proposals_from_rows(&rows)?;
        let mut batches: Vec<ProposalBatch> = batch_ids
            .iter()
            .filter_map(|batch_id| {
                ProposalBatch::from_items(
                    items
                        .iter()
                        .filter(|item| item.batch_id == *batch_id)
                        .cloned()
                        .collect(),
                )
            })
            .collect();
        let limit = usize::try_from(limit).map_err(store_error)?;
        let next_cursor = (batches.len() > limit)
            .then(|| {
                batches
                    .get(limit.saturating_sub(1))
                    .map(|batch| batch.cursor(status))
            })
            .flatten();
        batches.truncate(limit);
        Ok(ProposalBatchPage {
            batches,
            next_cursor,
        })
    }

    async fn load_proposal(&self, id: Uuid) -> Result<Option<Proposal>, AppError> {
        let row = sqlx::query(SELECT_PROPOSAL)
            .bind(id)
            .fetch_optional(&self.pool)
            .await
            .map_err(database_error)?;
        row.as_ref().map(proposal_from_row).transpose()
    }

    async fn load_batch(&self, batch_id: Uuid) -> Result<Vec<Proposal>, AppError> {
        let rows = sqlx::query(SELECT_BATCH)
            .bind(batch_id)
            .fetch_all(&self.pool)
            .await
            .map_err(database_error)?;
        proposals_from_rows(&rows)
    }

    async fn update_pending_draft(
        &self,
        id: Uuid,
        draft: &ProposalDraft,
        warnings: &[ProposalWarning],
        updated_at: DateTime<Utc>,
    ) -> Result<Proposal, AppError> {
        let row = sqlx::query(UPDATE_PENDING_DRAFT)
            .bind(id)
            .bind(json_text(draft)?)
            .bind(json_text(&warnings)?)
            .bind(updated_at)
            .fetch_optional(&self.pool)
            .await
            .map_err(database_error)?;
        match row {
            Some(row) => proposal_from_row(&row),
            None if self.load_proposal(id).await?.is_some() => {
                Err(AppError::ProposalConflict { id })
            }
            None => Err(AppError::ProposalNotFound { id }),
        }
    }

    async fn reject_batch(
        &self,
        batch_id: Uuid,
        decided_at: DateTime<Utc>,
    ) -> Result<Vec<Proposal>, AppError> {
        let mut transaction = self.pool.begin().await.map_err(database_error)?;
        locked_pending_batch(&mut transaction, batch_id).await?;
        sqlx::query(REJECT_BATCH)
            .bind(batch_id)
            .bind(decided_at)
            .execute(&mut *transaction)
            .await
            .map_err(database_error)?;
        let rows = sqlx::query(SELECT_BATCH)
            .bind(batch_id)
            .fetch_all(&mut *transaction)
            .await
            .map_err(database_error)?;
        transaction.commit().await.map_err(database_error)?;
        proposals_from_rows(&rows)
    }

    async fn approve_batch_with<F>(
        &self,
        batch_id: Uuid,
        decided_at: DateTime<Utc>,
        build_events: F,
    ) -> Result<ApprovedProposalBatch, AppError>
    where
        F: FnOnce(&[StoredEvent], &[Proposal]) -> Result<Vec<StoredEvent>, AppError> + Send,
    {
        let mut transaction = self.pool.begin().await.map_err(database_error)?;
        lock_ledger(&mut transaction).await?;
        let batch = locked_pending_batch(&mut transaction, batch_id).await?;
        let stored_events = load_events(&mut transaction).await?;
        let events = build_events(&stored_events, &batch)?;
        if events.len() != batch.len() {
            return Err(AppError::Store(
                "jumlah event batch tidak sama dengan jumlah usulan".to_string(),
            ));
        }
        for (proposal, stored_event) in batch.iter().zip(&events) {
            insert_event(&mut transaction, stored_event).await?;
            let updated = sqlx::query(APPROVE_PROPOSAL)
                .bind(proposal.id)
                .bind(to_database_seq(stored_event.event.seq)?)
                .bind(decided_at)
                .execute(&mut *transaction)
                .await
                .map_err(database_error)?;
            if updated.rows_affected() != 1 {
                return Err(AppError::ProposalConflict { id: batch_id });
            }
        }
        let rows = sqlx::query(SELECT_BATCH)
            .bind(batch_id)
            .fetch_all(&mut *transaction)
            .await
            .map_err(database_error)?;
        transaction.commit().await.map_err(database_error)?;
        Ok(ApprovedProposalBatch {
            batch_id,
            events,
            proposals: proposals_from_rows(&rows)?,
        })
    }

    async fn pending_reconciliation_batches(
        &self,
        fingerprints: &[String],
    ) -> Result<BTreeMap<String, Uuid>, AppError> {
        if fingerprints.is_empty() {
            return Ok(BTreeMap::new());
        }
        let rows = sqlx::query(SELECT_PENDING_RECONCILIATION)
            .bind(fingerprints)
            .fetch_all(&self.pool)
            .await
            .map_err(database_error)?;
        rows.iter()
            .map(|row| {
                Ok((
                    row.try_get::<String, _>("reconciliation_fingerprint")
                        .map_err(store_error)?,
                    row.try_get::<Uuid, _>("batch_id").map_err(store_error)?,
                ))
            })
            .collect()
    }
}
