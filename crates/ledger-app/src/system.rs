use std::time::Duration;

use chrono::{DateTime, Utc};
use ledger_hash::Hash;

use crate::{AppError, Clock, SaltSource, Sleeper};

#[derive(Debug, Clone, Copy, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> DateTime<Utc> {
        Utc::now()
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct SystemSleeper;

impl Sleeper for SystemSleeper {
    async fn sleep(&self, duration: Duration) {
        tokio::time::sleep(duration).await;
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct OsSaltSource;

impl SaltSource for OsSaltSource {
    fn next_salt(&self) -> Result<Hash, AppError> {
        let mut salt: Hash = [0; 32];
        getrandom::fill(&mut salt).map_err(|error| AppError::Randomness(error.to_string()))?;
        Ok(salt)
    }
}
