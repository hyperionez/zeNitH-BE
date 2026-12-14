use std::process::ExitCode;
use std::time::Duration;

use adapter_mlworker::MlWorkerClient;
use adapter_postgres::PostgresLedgerStore;
use adapter_secrets::{CredentialStore, ExposeSecret};
use ledger_app::{
    AppError, CachedLedgerStore, ProposalSource, SystemClock, ToolCapabilities, ToolDispatcher,
};
use ledger_mcp::{
    default_config_dir, serve, ConnectionSettings, Options, CREDENTIAL_SERVICE, DEMO_DATABASE,
    DEMO_PASSWORD_ACCOUNT, PASSWORD_ACCOUNT,
};
use sqlx::postgres::PgPoolOptions;
use tokio::io::BufReader;

const ACQUIRE_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_CONNECTIONS: u32 = 4;

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("ledger-mcp: {message}");
            ExitCode::FAILURE
        }
    }
}

fn connection_failure(error: &sqlx::Error) -> String {
    match error {
        sqlx::Error::Database(database_error) => match database_error.code() {
            Some(code) => format!("server menolak koneksi (SQLSTATE {code})"),
            None => "server menolak koneksi".to_string(),
        },
        sqlx::Error::PoolTimedOut => "koneksi database melewati batas waktu".to_string(),
        sqlx::Error::Io(_) => "server database tidak terjangkau".to_string(),
        sqlx::Error::Tls(_) => "TLS ke database gagal".to_string(),
        _ => "koneksi database gagal".to_string(),
    }
}

fn startup_failure(error: &AppError) -> String {
    match error {
        AppError::SchemaOutdated { .. } | AppError::Rejected(_) | AppError::InvalidSettings(_) => {
            error.to_string()
        }
        _ => "database tidak dapat diverifikasi".to_string(),
    }
}

async fn run() -> Result<(), String> {
    let options = Options::parse(std::env::args().skip(1))?;
    let config_dir = match &options.config_dir {
        Some(directory) => directory.clone(),
        None => default_config_dir()?,
    };
    let saved = ConnectionSettings::load(&config_dir)?;
    let (settings, account) = if options.demo {
        (saved.for_demo(), DEMO_PASSWORD_ACCOUNT)
    } else {
        (saved, PASSWORD_ACCOUNT)
    };
    settings.validated_port()?;
    let password = CredentialStore::new(CREDENTIAL_SERVICE)
        .read(account)
        .map_err(|_| "Credential Manager tidak dapat dibaca".to_string())?
        .filter(|secret| !secret.expose_secret().is_empty())
        .ok_or_else(|| "password database belum disimpan lewat aplikasi zeNitH".to_string())?;
    let pool = PgPoolOptions::new()
        .max_connections(MAX_CONNECTIONS)
        .acquire_timeout(ACQUIRE_TIMEOUT)
        .connect_with(settings.connect_options(&password)?)
        .await
        .map_err(|error| connection_failure(&error))?;
    let store = PostgresLedgerStore::from_pool(pool);
    if options.demo {
        store
            .ensure_demo_target(DEMO_DATABASE)
            .await
            .map_err(|error| startup_failure(&error))?;
    }
    store
        .ensure_schema_current()
        .await
        .map_err(|error| startup_failure(&error))?;
    let store = CachedLedgerStore::new(store);
    let capabilities = if options.read_only {
        ToolCapabilities::read_only()
    } else {
        ToolCapabilities::full()
    };
    let knowledge = MlWorkerClient::from_environment().map_err(|error| error.to_string())?;
    let dispatcher = ToolDispatcher {
        ledger: &store,
        prices: &store,
        settings: &store,
        categories: &store,
        proposals: &store,
        clock: &SystemClock,
        reconciliation: &store,
        knowledge: &knowledge,
        capabilities,
        proposal_source: ProposalSource::Mcp,
    };
    serve(
        BufReader::new(tokio::io::stdin()),
        tokio::io::stdout(),
        &dispatcher,
    )
    .await
    .map_err(|_| "saluran stdio gagal".to_string())
}
