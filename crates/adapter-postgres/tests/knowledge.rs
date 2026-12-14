mod common;

use adapter_postgres::PostgresLedgerStore;
use common::{connect_as_runtime_role, TestDatabase};
use ledger_app::KnowledgeIndexStore;
use sqlx::AssertSqlSafe;
use uuid::Uuid;

#[tokio::test]
async fn knowledge_index_version_reads_rag_index_state_for_owner_and_runtime_role() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };

    let initial = database
        .store
        .knowledge_index_version()
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    assert_eq!(initial, 0);

    sqlx::query("UPDATE rag_index_state SET version = 7 WHERE singleton")
        .execute(&database.pool)
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));

    let updated = database
        .store
        .knowledge_index_version()
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    assert_eq!(updated, 7);

    let role = format!("ledger_rag_runtime_{}", Uuid::new_v4().simple());
    let runtime_pool = connect_as_runtime_role(&database, &role).await;
    let runtime_store = PostgresLedgerStore::from_pool(runtime_pool.clone());
    let runtime_version = runtime_store
        .knowledge_index_version()
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    assert_eq!(runtime_version, 7);

    runtime_pool.close().await;
    let admin_pool = database.admin_pool.clone();
    database.drop_database().await;
    sqlx::query(AssertSqlSafe(format!("DROP ROLE \"{role}\"")))
        .execute(&admin_pool)
        .await
        .unwrap_or_else(|error| panic!("DROP ROLE gagal: {error}"));
}
