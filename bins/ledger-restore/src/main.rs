use std::io::IsTerminal;
use std::process::ExitCode;

use backup::files::read_backup_file;
use backup::open_backup;
use chrono::Utc;
use ledger_restore::{check_target, parse_args, render_report, restore};
use secrecy::SecretString;
use zeroize::Zeroizing;

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(report) => {
            print!("{report}");
            ExitCode::SUCCESS
        }
        Err(message) => {
            eprintln!("ledger-restore: {message}");
            ExitCode::FAILURE
        }
    }
}

fn read_passphrase() -> Result<SecretString, String> {
    let stdin = std::io::stdin();
    if stdin.is_terminal() {
        return rpassword::prompt_password("Passphrase backup: ")
            .map(SecretString::from)
            .map_err(|error| format!("gagal membaca passphrase: {error}"));
    }
    let mut line = Zeroizing::new(String::new());
    stdin
        .read_line(&mut line)
        .map_err(|error| format!("gagal membaca passphrase: {error}"))?;
    Ok(SecretString::from(
        line.trim_end_matches(['\r', '\n']).to_string(),
    ))
}

async fn run() -> Result<String, String> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let parsed = parse_args(&args, Utc::now())?;
    let database_url = std::env::var("DATABASE_URL").map_err(|_| "DATABASE_URL belum diset")?;
    check_target(&database_url, &parsed.target)?;
    let bytes = read_backup_file(&parsed.backup_path).map_err(|error| error.to_string())?;
    let passphrase = read_passphrase()?;
    let payload = open_backup(&bytes, &passphrase).map_err(|error| error.to_string())?;
    let report = restore(&database_url, &parsed.target, &payload).await?;
    Ok(render_report(&report))
}
