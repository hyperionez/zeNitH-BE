use std::io;
use std::process::ExitCode;

use ledger_rlvr_oracle::Oracle;

fn main() -> ExitCode {
    match Oracle::new().and_then(|oracle| oracle.serve(io::stdin().lock(), io::stdout().lock())) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("ledger-rlvr-oracle: {error}");
            ExitCode::FAILURE
        }
    }
}
