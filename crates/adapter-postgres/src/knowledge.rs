use ledger_app::{AppError, KnowledgeIndexStore};

use crate::{database_error, store_error, PostgresLedgerStore};

const SELECT_KNOWLEDGE_INDEX_VERSION: &str = "SELECT version FROM rag_index_state WHERE singleton";

impl KnowledgeIndexStore for PostgresLedgerStore {
    async fn knowledge_index_version(&self) -> Result<u64, AppError> {
        let version: Option<i64> = sqlx::query_scalar(SELECT_KNOWLEDGE_INDEX_VERSION)
            .fetch_optional(&self.pool)
            .await
            .map_err(database_error)?;
        u64::try_from(version.unwrap_or(0)).map_err(store_error)
    }
}
