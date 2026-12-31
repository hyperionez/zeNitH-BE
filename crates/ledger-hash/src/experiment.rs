use chrono::{DateTime, Utc};
use serde::Serialize;
use uuid::Uuid;

use crate::{Hash, HashError, TIMESTAMP_FORMAT};

pub const EXPERIMENT_STREAM: u8 = 2;
pub const EXPERIMENT_HASH_VERSION_V1: u32 = 1;
pub const MIN_EXPERIMENT_ID_CHARS: usize = 2;
pub const MAX_EXPERIMENT_ID_CHARS: usize = 64;
pub const MAX_GIT_COMMIT_CHARS: usize = 64;
pub const MAX_EXPERIMENT_NOTE_CHARS: usize = 2000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExperimentKind {
    Preregistration,
    Result,
    Amendment,
}

impl ExperimentKind {
    pub const ALL: [Self; 3] = [Self::Preregistration, Self::Result, Self::Amendment];

    pub fn as_code(self) -> &'static str {
        match self {
            Self::Preregistration => "preregistration",
            Self::Result => "result",
            Self::Amendment => "amendment",
        }
    }

    pub fn from_code(code: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|kind| kind.as_code() == code)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExperimentRecord {
    pub seq: u64,
    pub record_id: Uuid,
    pub created_at: DateTime<Utc>,
    pub experiment_id: String,
    pub kind: ExperimentKind,
    pub protocol_hash: Hash,
    pub testset_hash: Option<Hash>,
    pub git_commit: String,
    pub note: String,
}

#[derive(Serialize)]
struct ExperimentPayload<'a> {
    created_at: String,
    experiment_id: &'a str,
    git_commit: &'a str,
    kind: &'static str,
    note: &'a str,
    protocol_hash: String,
    record_id: String,
    seq: u64,
    stream: u8,
    testset_hash: Option<String>,
    v: u32,
}

fn is_experiment_id(text: &str) -> bool {
    let is_lead = |byte: u8| byte.is_ascii_lowercase() || byte.is_ascii_digit();
    (MIN_EXPERIMENT_ID_CHARS..=MAX_EXPERIMENT_ID_CHARS).contains(&text.len())
        && text.bytes().next().is_some_and(is_lead)
        && text
            .bytes()
            .all(|byte| is_lead(byte) || matches!(byte, b'.' | b'_' | b'-'))
}

fn is_git_commit(text: &str) -> bool {
    (1..=MAX_GIT_COMMIT_CHARS).contains(&text.len())
        && text
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

fn is_note(text: &str) -> bool {
    text.chars().count() <= MAX_EXPERIMENT_NOTE_CHARS && !text.contains('\0')
}

fn lowercase_hex(hash: &Hash) -> String {
    hash.iter().map(|byte| format!("{byte:02x}")).collect()
}

pub fn canonical_experiment_payload(
    record: &ExperimentRecord,
    hash_version: u32,
) -> Result<Vec<u8>, HashError> {
    let seq = record.seq;
    if hash_version != EXPERIMENT_HASH_VERSION_V1 {
        return Err(HashError::UnsupportedVersion { seq, hash_version });
    }
    let invalid = |field: &'static str| HashError::InvalidField { seq, field };
    if seq == 0 {
        return Err(invalid("seq"));
    }
    if !is_experiment_id(&record.experiment_id) {
        return Err(invalid("experiment_id"));
    }
    if !is_git_commit(&record.git_commit) {
        return Err(invalid("git_commit"));
    }
    if !is_note(&record.note) {
        return Err(invalid("note"));
    }
    let payload = ExperimentPayload {
        created_at: record.created_at.format(TIMESTAMP_FORMAT).to_string(),
        experiment_id: &record.experiment_id,
        git_commit: &record.git_commit,
        kind: record.kind.as_code(),
        note: &record.note,
        protocol_hash: lowercase_hex(&record.protocol_hash),
        record_id: record.record_id.to_string(),
        seq,
        stream: EXPERIMENT_STREAM,
        testset_hash: record.testset_hash.as_ref().map(lowercase_hex),
        v: hash_version,
    };
    serde_json::to_vec(&payload).map_err(|error| HashError::PayloadEncoding {
        seq,
        reason: error.to_string(),
    })
}
