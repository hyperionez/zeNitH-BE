use std::process::ExitCode;

use ledger_price_purge::{parse_args, purge};

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(report) => {
            print!("{report}");
            ExitCode::SUCCESS
        }
        Err(message) => {
            eprintln!("ledger-price-purge: {message}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<String, String> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let parsed = parse_args(&args)?;
    let database_url = std::env::var("DATABASE_URL").map_err(|_| "DATABASE_URL belum diset")?;
    purge(&database_url, &parsed).await
}
