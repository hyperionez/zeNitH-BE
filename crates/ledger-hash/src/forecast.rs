use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::Serialize;
use uuid::Uuid;

use crate::{fixed_scale_decimal, HashError, TIMESTAMP_FORMAT};

pub const FORECAST_STREAM: u8 = 1;
pub const FORECAST_HASH_VERSION_V1: u32 = 1;
pub const FORECAST_DECIMAL_PLACES: u32 = 12;
pub const MAX_FORECAST_ASSET_CHARS: usize = 20;
pub const MAX_FORECAST_TOKEN_CHARS: usize = 32;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ForecastValue {
    Decimal(Decimal),
    Label(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForecastRecord {
    pub seq: u64,
    pub forecast_id: Uuid,
    pub created_at: DateTime<Utc>,
    pub model_run_id: Uuid,
    pub asset: String,
    pub target: String,
    pub value: ForecastValue,
    pub valid_from: DateTime<Utc>,
    pub valid_to: DateTime<Utc>,
}

#[derive(Serialize)]
struct ForecastPayload<'a> {
    asset: &'a str,
    created_at: String,
    forecast_id: String,
    model_run_id: String,
    seq: u64,
    stream: u8,
    target: &'a str,
    v: u32,
    valid_from: String,
    valid_to: String,
    value: String,
}

fn is_asset(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= MAX_FORECAST_ASSET_CHARS
        && text
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
}

fn is_token(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= MAX_FORECAST_TOKEN_CHARS
        && text
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
}

fn timestamp(value: DateTime<Utc>) -> String {
    value.format(TIMESTAMP_FORMAT).to_string()
}

pub fn canonical_forecast_payload(
    record: &ForecastRecord,
    hash_version: u32,
) -> Result<Vec<u8>, HashError> {
    let seq = record.seq;
    if hash_version != FORECAST_HASH_VERSION_V1 {
        return Err(HashError::UnsupportedVersion { seq, hash_version });
    }
    let invalid = |field: &'static str| HashError::InvalidField { seq, field };
    if seq == 0 {
        return Err(invalid("seq"));
    }
    if !is_asset(&record.asset) {
        return Err(invalid("asset"));
    }
    if !is_token(&record.target) {
        return Err(invalid("target"));
    }
    if record.valid_from >= record.valid_to {
        return Err(invalid("valid_to"));
    }
    let value = match &record.value {
        ForecastValue::Decimal(number) => {
            fixed_scale_decimal(seq, "value", *number, FORECAST_DECIMAL_PLACES)?
        }
        ForecastValue::Label(label) if is_token(label) => label.clone(),
        ForecastValue::Label(_) => return Err(invalid("value")),
    };
    let payload = ForecastPayload {
        asset: &record.asset,
        created_at: timestamp(record.created_at),
        forecast_id: record.forecast_id.to_string(),
        model_run_id: record.model_run_id.to_string(),
        seq,
        stream: FORECAST_STREAM,
        target: &record.target,
        v: hash_version,
        valid_from: timestamp(record.valid_from),
        valid_to: timestamp(record.valid_to),
        value,
    };
    serde_json::to_vec(&payload).map_err(|error| HashError::PayloadEncoding {
        seq,
        reason: error.to_string(),
    })
}
