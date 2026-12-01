use ledger_app::AppError;
use sqlx::PgConnection;

use crate::{store_error, PostgresLedgerStore};

impl PostgresLedgerStore {
    pub async fn ensure_demo_target(&self, expected_database: &str) -> Result<(), AppError> {
        let mut connection = self.pool.acquire().await.map_err(store_error)?;
        check_demo_target(&mut connection, expected_database).await
    }

    pub async fn drop_owned_objects(&self, expected_database: &str) -> Result<(), AppError> {
        let mut transaction = self.pool.begin().await.map_err(store_error)?;
        check_demo_target(&mut transaction, expected_database).await?;
        sqlx::query("DROP OWNED BY CURRENT_USER")
            .execute(&mut *transaction)
            .await
            .map_err(store_error)?;
        transaction.commit().await.map_err(store_error)
    }
}

async fn check_demo_target(
    connection: &mut PgConnection,
    expected_database: &str,
) -> Result<(), AppError> {
    let (database, owns_database, superuser): (String, bool, bool) = sqlx::query_as(
        "SELECT pg_catalog.current_database()::text, \
         pg_catalog.pg_get_userbyid(d.datdba) = CURRENT_USER, r.rolsuper \
         FROM pg_catalog.pg_database d JOIN pg_catalog.pg_roles r ON r.rolname = CURRENT_USER \
         WHERE d.datname = pg_catalog.current_database()",
    )
    .fetch_one(connection)
    .await
    .map_err(store_error)?;
    if database != expected_database {
        return Err(AppError::InvalidQuery(format!(
            "mode demo hanya untuk database {expected_database:?}, bukan {database:?}"
        )));
    }
    if superuser || !owns_database {
        return Err(AppError::InvalidQuery(
            "mode demo hanya boleh oleh pemilik database yang bukan superuser".to_string(),
        ));
    }
    Ok(())
}
