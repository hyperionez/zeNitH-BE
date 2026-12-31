use ledger_core::{Event, EventType, QUANTITY_DECIMAL_PLACES, USD_DECIMAL_PLACES};
use rust_decimal::Decimal;
use serde::Serialize;
use sha3::{Digest, Keccak256};
use thiserror::Error;

mod experiment;
mod forecast;

pub use experiment::{
    canonical_experiment_payload, ExperimentKind, ExperimentRecord, EXPERIMENT_HASH_VERSION_V1,
    EXPERIMENT_STREAM, MAX_EXPERIMENT_ID_CHARS, MAX_EXPERIMENT_NOTE_CHARS, MAX_GIT_COMMIT_CHARS,
    MIN_EXPERIMENT_ID_CHARS,
};
pub use forecast::{
    canonical_forecast_payload, ForecastRecord, ForecastValue, FORECAST_DECIMAL_PLACES,
    FORECAST_HASH_VERSION_V1, FORECAST_STREAM, MAX_FORECAST_ASSET_CHARS, MAX_FORECAST_TOKEN_CHARS,
};

pub type Hash = [u8; 32];

pub const HASH_VERSION_V1: u32 = 1;
pub const HASH_VERSION_V2: u32 = 2;
pub const HASH_VERSION: u32 = HASH_VERSION_V1;
pub const CURRENT_HASH_VERSION: u32 = HASH_VERSION_V2;
pub const GENESIS_HASH: Hash = [0; 32];

pub fn is_supported_hash_version(version: u32) -> bool {
    matches!(version, HASH_VERSION_V1 | HASH_VERSION_V2)
}

const LEAF_PREFIX: u8 = 0x00;
const NODE_PREFIX: u8 = 0x01;
const TIMESTAMP_FORMAT: &str = "%Y-%m-%dT%H:%M:%S%.6fZ";

#[derive(Error, Debug, PartialEq, Eq)]
pub enum HashError {
    #[error("#{seq}: {field} wajib diisi untuk hashing")]
    MissingField { seq: u64, field: &'static str },

    #[error("#{seq}: {field} tidak sah untuk skala {decimal_places} desimal: {value}")]
    InvalidDecimal {
        seq: u64,
        field: &'static str,
        value: Decimal,
        decimal_places: u32,
    },

    #[error("#{seq}: gagal menulis payload JSON: {reason}")]
    PayloadEncoding { seq: u64, reason: String },

    #[error("batch kosong tidak punya merkle root")]
    EmptyBatch,

    #[error("index {index} di luar batch berukuran {batch_size}")]
    IndexOutOfRange { index: usize, batch_size: usize },

    #[error("#{seq}: hash_version {hash_version} tidak didukung")]
    UnsupportedVersion { seq: u64, hash_version: u32 },

    #[error("#{seq}: event ini tidak bisa di-hash dengan hash_version {hash_version}")]
    UnsupportedEventForVersion { seq: u64, hash_version: u32 },

    #[error("#{seq}: {field} tidak sah untuk hashing")]
    InvalidField { seq: u64, field: &'static str },
}

#[derive(Serialize)]
struct CanonicalPayload<'a> {
    amount_usd: String,
    asset: Option<&'a str>,
    event_id: String,
    fee_usd: String,
    note: Option<&'a str>,
    occurred_at: String,
    price_usd: Option<String>,
    quantity: Option<String>,
    recorded_at: String,
    reverses_seq: Option<u64>,
    seq: u64,
    source: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    to_asset: Option<Option<&'a str>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    to_quantity: Option<Option<String>>,
    #[serde(rename = "type")]
    event_type: EventType,
    v: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MerkleProof {
    pub siblings: Vec<Hash>,
    pub sibling_on_left: u64,
}

fn keccak256(parts: &[&[u8]]) -> Hash {
    let mut hasher = Keccak256::new();
    for part in parts {
        hasher.update(part);
    }
    hasher.finalize().into()
}

pub(crate) fn fixed_scale_decimal(
    seq: u64,
    field: &'static str,
    value: Decimal,
    decimal_places: u32,
) -> Result<String, HashError> {
    let invalid = || HashError::InvalidDecimal {
        seq,
        field,
        value,
        decimal_places,
    };
    if value.is_sign_negative() || value != value.round_dp(decimal_places) {
        return Err(invalid());
    }
    let mut scaled = value;
    scaled.rescale(decimal_places);
    if scaled.scale() != decimal_places {
        return Err(invalid());
    }
    Ok(scaled.to_string())
}

pub fn canonical_payload(event: &Event) -> Result<Vec<u8>, HashError> {
    canonical_payload_for_version(event, HASH_VERSION_V1)
}

pub fn canonical_payload_for_version(
    event: &Event,
    hash_version: u32,
) -> Result<Vec<u8>, HashError> {
    let seq = event.seq;
    if !is_supported_hash_version(hash_version) {
        return Err(HashError::UnsupportedVersion { seq, hash_version });
    }
    let has_swap_shape = event.event_type == EventType::Swap
        || event.to_asset.is_some()
        || event.to_quantity.is_some();
    if hash_version == HASH_VERSION_V1 && has_swap_shape {
        return Err(HashError::UnsupportedEventForVersion { seq, hash_version });
    }
    let quantity_text = |field: &'static str, value: Decimal| {
        fixed_scale_decimal(seq, field, value, QUANTITY_DECIMAL_PLACES)
    };
    let (to_asset, to_quantity) = if hash_version == HASH_VERSION_V2 {
        (
            Some(event.to_asset.as_deref()),
            Some(
                event
                    .to_quantity
                    .map(|to_quantity| quantity_text("to_quantity", to_quantity))
                    .transpose()?,
            ),
        )
    } else {
        (None, None)
    };
    let missing = |field: &'static str| HashError::MissingField { seq, field };
    let usd = |field: &'static str, value: Decimal| {
        fixed_scale_decimal(seq, field, value, USD_DECIMAL_PLACES)
    };

    let event_id = event
        .event_id
        .ok_or_else(|| missing("event_id"))?
        .to_string();
    let occurred_at = event
        .occurred_at
        .ok_or_else(|| missing("occurred_at"))?
        .format(TIMESTAMP_FORMAT)
        .to_string();
    let recorded_at = event
        .recorded_at
        .ok_or_else(|| missing("recorded_at"))?
        .format(TIMESTAMP_FORMAT)
        .to_string();
    let source = event
        .source
        .as_deref()
        .filter(|source| !source.is_empty())
        .ok_or_else(|| missing("source"))?;

    let payload = CanonicalPayload {
        amount_usd: usd("amount_usd", event.amount_usd)?,
        asset: event.asset.as_deref(),
        event_id,
        fee_usd: usd("fee_usd", event.fee_usd)?,
        note: event.note.as_deref(),
        occurred_at,
        price_usd: event
            .price_usd
            .map(|price| usd("price_usd", price))
            .transpose()?,
        quantity: event
            .quantity
            .map(|quantity| quantity_text("quantity", quantity))
            .transpose()?,
        recorded_at,
        reverses_seq: event.reverses_seq,
        seq,
        source,
        to_asset,
        to_quantity,
        event_type: event.event_type,
        v: hash_version,
    };
    serde_json::to_vec(&payload).map_err(|error| HashError::PayloadEncoding {
        seq,
        reason: error.to_string(),
    })
}

pub fn leaf_hash(salt: &Hash, payload: &[u8]) -> Hash {
    keccak256(&[&[LEAF_PREFIX], salt, payload])
}

pub fn chain_hash(previous_chain_hash: &Hash, leaf: &Hash) -> Hash {
    keccak256(&[previous_chain_hash, leaf])
}

fn node_hash(left: &Hash, right: &Hash) -> Hash {
    keccak256(&[&[NODE_PREFIX], left, right])
}

fn next_level(level: &[Hash]) -> Vec<Hash> {
    level
        .chunks(2)
        .map(|pair| match *pair {
            [left, right] => node_hash(&left, &right),
            [promoted] => promoted,
            _ => unreachable!("chunks(2) selalu berisi 1 atau 2 elemen"),
        })
        .collect()
}

pub fn merkle_root(leaves: &[Hash]) -> Result<Hash, HashError> {
    let mut level = leaves.to_vec();
    while level.len() > 1 {
        level = next_level(&level);
    }
    level.first().copied().ok_or(HashError::EmptyBatch)
}

pub fn merkle_proof(leaves: &[Hash], index: usize) -> Result<MerkleProof, HashError> {
    if index >= leaves.len() {
        return Err(HashError::IndexOutOfRange {
            index,
            batch_size: leaves.len(),
        });
    }
    let mut proof = MerkleProof {
        siblings: Vec::new(),
        sibling_on_left: 0,
    };
    let mut level = leaves.to_vec();
    let mut position = index;
    while level.len() > 1 {
        let sibling_position = position ^ 1;
        if let Some(sibling) = level.get(sibling_position) {
            if sibling_position < position {
                proof.sibling_on_left |= 1 << proof.siblings.len();
            }
            proof.siblings.push(*sibling);
        }
        level = next_level(&level);
        position /= 2;
    }
    Ok(proof)
}

pub fn verify_proof(leaf: &Hash, proof: &MerkleProof, root: &Hash) -> bool {
    if proof.siblings.len() > u64::BITS as usize {
        return false;
    }
    let computed_root = proof
        .siblings
        .iter()
        .enumerate()
        .fold(*leaf, |current, (bit, sibling)| {
            if (proof.sibling_on_left >> bit) & 1 == 1 {
                node_hash(sibling, &current)
            } else {
                node_hash(&current, sibling)
            }
        });
    computed_root == *root
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decimal(text: &str) -> Decimal {
        text.parse().unwrap()
    }

    #[test]
    fn decimal_is_padded_to_fixed_scale() {
        assert_eq!(
            fixed_scale_decimal(1, "amount_usd", decimal("5000"), 8),
            Ok("5000.00000000".to_string())
        );
    }

    #[test]
    fn negative_or_too_precise_decimal_is_rejected() {
        assert!(fixed_scale_decimal(1, "amount_usd", decimal("-1"), 8).is_err());
        assert!(fixed_scale_decimal(1, "amount_usd", decimal("0.000000001"), 8).is_err());
    }
}
