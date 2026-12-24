use ledger_app::{
    AppError, TransactionAnomalyCode, TransactionAnomalyConfirmation,
    TransactionAnomalyConfirmationStore, TransactionAnomalyStatus, MAX_ANOMALY_CONFIRMATION_ROWS,
};
use sqlx::postgres::PgRow;
use sqlx::Row;

use crate::{database_error, store_error, PostgresLedgerStore};

const SELECT_CONFIRMATIONS: &str = "SELECT event_seq, anomaly_code, status, note, created_at, \
     updated_at FROM transaction_anomaly_confirmations \
     ORDER BY updated_at DESC, event_seq DESC, anomaly_code ASC LIMIT $1";

const UPSERT_CONFIRMATION: &str = "INSERT INTO transaction_anomaly_confirmations \
     (event_seq, anomaly_code, status, note, created_at, updated_at) \
     VALUES ($1, $2, $3, $4, $5, $6) \
     ON CONFLICT (event_seq, anomaly_code) DO UPDATE \
     SET status = EXCLUDED.status, note = EXCLUDED.note, updated_at = CASE \
     WHEN transaction_anomaly_confirmations.status IS DISTINCT FROM EXCLUDED.status \
     OR transaction_anomaly_confirmations.note IS DISTINCT FROM EXCLUDED.note \
     THEN GREATEST(EXCLUDED.updated_at, transaction_anomaly_confirmations.updated_at) \
     ELSE transaction_anomaly_confirmations.updated_at END \
     RETURNING event_seq, anomaly_code, status, note, created_at, updated_at";

const DELETE_CONFIRMATION: &str = "DELETE FROM transaction_anomaly_confirmations \
     WHERE event_seq = $1 AND anomaly_code = $2";

fn unknown(column: &str, code: &str) -> AppError {
    let clipped: String = code.chars().take(32).collect();
    AppError::Store(format!("kode {column} tidak dikenal: {clipped}"))
}

fn sequence(seq: u64) -> Result<i64, AppError> {
    i64::try_from(seq)
        .map_err(|_| AppError::InvalidQuery("nomor urutan event tidak sah".to_string()))
}

fn confirmation_from_row(row: &PgRow) -> Result<TransactionAnomalyConfirmation, AppError> {
    let seq: i64 = row.try_get("event_seq").map_err(store_error)?;
    let code: String = row.try_get("anomaly_code").map_err(store_error)?;
    let status: String = row.try_get("status").map_err(store_error)?;
    Ok(TransactionAnomalyConfirmation {
        seq: u64::try_from(seq).map_err(store_error)?,
        code: TransactionAnomalyCode::from_code(&code)
            .ok_or_else(|| unknown("anomaly_code", &code))?,
        status: TransactionAnomalyStatus::from_code(&status)
            .ok_or_else(|| unknown("status", &status))?,
        note: row.try_get("note").map_err(store_error)?,
        created_at: row.try_get("created_at").map_err(store_error)?,
        updated_at: row.try_get("updated_at").map_err(store_error)?,
    })
}

impl TransactionAnomalyConfirmationStore for PostgresLedgerStore {
    async fn load_confirmations(&self) -> Result<Vec<TransactionAnomalyConfirmation>, AppError> {
        let rows = sqlx::query(SELECT_CONFIRMATIONS)
            .bind(MAX_ANOMALY_CONFIRMATION_ROWS as i64)
            .fetch_all(&self.pool)
            .await
            .map_err(database_error)?;
        rows.iter().map(confirmation_from_row).collect()
    }

    async fn upsert_confirmation(
        &self,
        confirmation: &TransactionAnomalyConfirmation,
    ) -> Result<TransactionAnomalyConfirmation, AppError> {
        let row = sqlx::query(UPSERT_CONFIRMATION)
            .bind(sequence(confirmation.seq)?)
            .bind(confirmation.code.as_code())
            .bind(confirmation.status.as_code())
            .bind(&confirmation.note)
            .bind(confirmation.created_at)
            .bind(confirmation.updated_at)
            .fetch_one(&self.pool)
            .await
            .map_err(database_error)?;
        confirmation_from_row(&row)
    }

    async fn delete_confirmation(
        &self,
        seq: u64,
        code: TransactionAnomalyCode,
    ) -> Result<bool, AppError> {
        let result = sqlx::query(DELETE_CONFIRMATION)
            .bind(sequence(seq)?)
            .bind(code.as_code())
            .execute(&self.pool)
            .await
            .map_err(database_error)?;
        Ok(result.rows_affected() > 0)
    }
}
