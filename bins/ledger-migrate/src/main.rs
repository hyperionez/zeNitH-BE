use std::process::ExitCode;

use adapter_postgres::PostgresLedgerStore;

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(applied_versions) => {
            for version in applied_versions {
                println!("{version}");
            }
            ExitCode::SUCCESS
        }
        Err(message) => {
            eprintln!("ledger-migrate: {message}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<Vec<i64>, String> {
    let database_url = std::env::var("DATABASE_URL").map_err(|_| "DATABASE_URL belum diset")?;
    let store = PostgresLedgerStore::connect(&database_url)
        .await
        .map_err(|error| error.to_string())?;
    let versions_before = store
        .applied_versions()
        .await
        .map_err(|error| error.to_string())?;
    store.migrate().await.map_err(|error| error.to_string())?;
    let versions_after = store
        .applied_versions()
        .await
        .map_err(|error| error.to_string())?;
    Ok(versions_after
        .into_iter()
        .filter(|version| !versions_before.contains(version))
        .collect())
}
