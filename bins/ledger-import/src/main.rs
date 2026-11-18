use std::process::ExitCode;

use adapter_postgres::PostgresLedgerStore;
use ledger_app::{OsSaltSource, SystemClock};
use ledger_import::{dry_run, import_events, parse_events, ImportSummary};

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(summary) => {
            let total: usize = summary.values().sum();
            println!("{total} event diimpor");
            for (event_type, count) in &summary {
                println!("  {event_type}: {count}");
            }
            println!("verifikasi riwayat: OK");
            ExitCode::SUCCESS
        }
        Err(message) => {
            eprintln!("ledger-import: {message}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<ImportSummary, String> {
    let events_path = std::env::args()
        .nth(1)
        .ok_or("pemakaian: ledger-import <events.json>")?;
    let database_url = std::env::var("DATABASE_URL").map_err(|_| "DATABASE_URL belum diset")?;
    let json = std::fs::read_to_string(&events_path)
        .map_err(|error| format!("gagal membaca {events_path}: {error}"))?;

    let records = parse_events(&json).map_err(|error| error.to_string())?;
    dry_run(&records).await.map_err(|error| error.to_string())?;

    let store = PostgresLedgerStore::connect(&database_url)
        .await
        .map_err(|error| error.to_string())?;
    store.migrate().await.map_err(|error| error.to_string())?;
    import_events(&store, &SystemClock, &OsSaltSource, &records)
        .await
        .map_err(|error| error.to_string())
}
