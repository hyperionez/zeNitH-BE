use std::process::ExitCode;

use adapter_hyperevm::HyperEvmAnchor;
use adapter_postgres::PostgresLedgerStore;
use ledger_app::{
    run_experiment_anchor_cycle, AnchorStore, OsSaltSource, SystemClock, SystemSleeper,
};
use ledger_experiment::{describe_outcome, parse_args, record, verify, Command};
use secrecy::SecretString;
use uuid::Uuid;

const DATABASE_URL_VARIABLE: &str = "DATABASE_URL";
const SIGNER_KEY_VARIABLE: &str = "DEPLOYER_PRIVATE_KEY";

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(report) => {
            print!("{report}");
            ExitCode::SUCCESS
        }
        Err(message) => {
            eprintln!("ledger-experiment: {message}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<String, String> {
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    let command = parse_args(&arguments)?;
    let database_url = std::env::var(DATABASE_URL_VARIABLE)
        .map_err(|_| format!("{DATABASE_URL_VARIABLE} belum diset"))?;
    let store = PostgresLedgerStore::connect(&database_url)
        .await
        .map_err(|error| error.to_string())?;
    store
        .ensure_schema_current()
        .await
        .map_err(|error| error.to_string())?;
    match command {
        Command::Record(record_arguments) => {
            record(
                &store,
                &SystemClock,
                &OsSaltSource,
                Uuid::new_v4(),
                record_arguments,
            )
            .await
        }
        Command::Verify => verify(&store).await,
        Command::Anchor => anchor(&store).await,
    }
}

async fn anchor(store: &PostgresLedgerStore) -> Result<String, String> {
    let config = store
        .load_anchor_config()
        .await
        .map_err(|error| error.to_string())?
        .ok_or("pengaturan anchoring belum diisi lewat aplikasi")?;
    let signer_key = std::env::var(SIGNER_KEY_VARIABLE)
        .map(SecretString::from)
        .map_err(|_| format!("{SIGNER_KEY_VARIABLE} belum diset"))?;
    let chain =
        HyperEvmAnchor::with_signer(&config, &signer_key).map_err(|error| error.to_string())?;
    let outcome = run_experiment_anchor_cycle(store, store, &chain, &SystemSleeper, &SystemClock)
        .await
        .map_err(|error| error.to_string())?;
    Ok(describe_outcome(&outcome))
}
