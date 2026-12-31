use std::fmt;
use std::future::Future;
use std::str::FromStr;
use std::time::Duration;

use chrono::{DateTime, Utc};
use ledger_hash::{Hash, MerkleProof};

mod checks;
mod cycle;
mod proof;
mod schedule;

pub use cycle::{
    run_anchor_cycle, run_experiment_anchor_cycle, run_forecast_anchor_cycle,
    verify_history_against_chain, AnchorCycleOutcome, ChainHistory,
};
pub use proof::{
    verify_proof_package, verify_record, ProofCheck, ProofPackage, PROOF_PACKAGE_VERSION,
};
pub use schedule::{
    anchor_due, anchor_overview, AnchorDueReason, AnchorOverview, AnchorSchedule, LedgerTamper,
    ANCHOR_EVENT_THRESHOLD, ANCHOR_MAX_AGE,
};

use crate::AppError;

pub const LEDGER_STREAM: u8 = 0;
pub const FORECAST_STREAM: u8 = ledger_hash::FORECAST_STREAM;
pub const EXPERIMENT_STREAM: u8 = ledger_hash::EXPERIMENT_STREAM;
pub const MAX_STREAM: u8 = 2;
pub const MAX_PERP_INDICES: usize = 16;
pub const MAX_PROOF_SIBLINGS: usize = 64;
pub const MAX_RPC_URL_BYTES: usize = 1024;
pub const MAX_ANCHOR_ERROR_CHARS: usize = 500;
pub const RECEIPT_FIRST_WAIT: Duration = Duration::from_secs(2);
pub const RECEIPT_MAX_WAIT: Duration = Duration::from_secs(30);
pub const RECEIPT_TOTAL_WAIT: Duration = Duration::from_secs(300);
pub const SUBMITTED_STALE_AFTER: Duration = Duration::from_secs(900);

const ADDRESS_BYTES: usize = 20;
const HEX_PREFIX: &str = "0x";

pub trait ChainItem {
    fn leaf(&self) -> Hash;

    fn link(&self) -> Hash;
}

impl ChainItem for crate::StoredEvent {
    fn leaf(&self) -> Hash {
        self.leaf_hash
    }

    fn link(&self) -> Hash {
        self.chain_hash
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ContractAddress([u8; ADDRESS_BYTES]);

impl ContractAddress {
    pub fn from_bytes(bytes: [u8; ADDRESS_BYTES]) -> Self {
        Self(bytes)
    }

    pub fn as_bytes(&self) -> &[u8; ADDRESS_BYTES] {
        &self.0
    }
}

impl fmt::Display for ContractAddress {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", hex_text(&self.0))
    }
}

impl FromStr for ContractAddress {
    type Err = AppError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let bytes = parse_hex_bytes(text)
            .filter(|bytes| bytes.len() == ADDRESS_BYTES)
            .ok_or_else(|| invalid_config("alamat kontrak harus 0x + 40 digit hex"))?;
        let mut address = [0; ADDRESS_BYTES];
        address.copy_from_slice(&bytes);
        if address == [0; ADDRESS_BYTES] {
            return Err(invalid_config("alamat kontrak tidak boleh nol"));
        }
        Ok(Self(address))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnchorConfig {
    pub rpc_url: String,
    pub chain_id: u64,
    pub contract: ContractAddress,
    pub perp_indices: Vec<u32>,
}

impl AnchorConfig {
    pub fn validate(&self) -> Result<(), AppError> {
        let url = self.rpc_url.as_str();
        if url.is_empty() || url.len() > MAX_RPC_URL_BYTES {
            return Err(invalid_config("RPC URL kosong atau terlalu panjang"));
        }
        let host_part = url
            .strip_prefix("https://")
            .or_else(|| url.strip_prefix("http://"))
            .unwrap_or_default();
        let authority = host_part.split(['/', '?', '#']).next().unwrap_or_default();
        if authority.is_empty() || authority.starts_with(':') || authority.contains(['@', '\\']) {
            return Err(invalid_config(
                "RPC URL harus punya host dan tanpa user:password",
            ));
        }
        if host_part.is_empty()
            || url
                .chars()
                .any(|character| character.is_whitespace() || character.is_control())
        {
            return Err(invalid_config(
                "RPC URL harus diawali http:// atau https:// tanpa spasi",
            ));
        }
        if self.contract.as_bytes() == &[0; ADDRESS_BYTES] {
            return Err(invalid_config("alamat kontrak tidak boleh nol"));
        }
        if self.chain_id == 0 || i64::try_from(self.chain_id).is_err() {
            return Err(invalid_config("chain id tidak sah"));
        }
        if self.perp_indices.len() > MAX_PERP_INDICES {
            return Err(invalid_config(format!(
                "maksimal {MAX_PERP_INDICES} indeks perps"
            )));
        }
        let mut seen = self.perp_indices.clone();
        seen.sort_unstable();
        seen.dedup();
        if seen.len() != self.perp_indices.len() {
            return Err(invalid_config("indeks perps tidak boleh duplikat"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct OnChainStream {
    pub last_batch_id: u64,
    pub last_to_seq: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct OnChainAnchor {
    pub from_seq: u64,
    pub to_seq: u64,
    pub timestamp: u64,
    pub block_number: u64,
    pub merkle_root: Hash,
    pub head_hash: Hash,
}

impl OnChainAnchor {
    pub fn exists(&self) -> bool {
        self.to_seq != 0
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnchorSubmission {
    pub stream: u8,
    pub batch_id: u64,
    pub from_seq: u64,
    pub to_seq: u64,
    pub merkle_root: Hash,
    pub head_hash: Hash,
    pub perp_indices: Vec<u32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PriceSnapshot {
    pub perp_index: u32,
    pub raw_oracle_px: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnchorReceipt {
    pub success: bool,
    pub block_number: u64,
    pub prices: Vec<PriceSnapshot>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChainErrorKind {
    Network,
    RateLimited,
    Reverted,
    WrongChain,
    MissingSigner,
    Malformed,
}

impl ChainErrorKind {
    pub fn as_code(self) -> &'static str {
        match self {
            Self::Network => "network",
            Self::RateLimited => "rate_limited",
            Self::Reverted => "reverted",
            Self::WrongChain => "wrong_chain",
            Self::MissingSigner => "missing_signer",
            Self::Malformed => "malformed",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChainClientError {
    pub kind: ChainErrorKind,
    pub detail: String,
}

impl ChainClientError {
    pub fn new(kind: ChainErrorKind, detail: impl Into<String>) -> Self {
        Self {
            kind,
            detail: clip_error(&detail.into()),
        }
    }
}

impl fmt::Display for ChainClientError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}: {}", self.kind.as_code(), self.detail)
    }
}

pub trait ChainAnchor: Send + Sync {
    fn chain_id(&self) -> impl Future<Output = Result<u64, ChainClientError>> + Send;

    fn contract(&self) -> ContractAddress;

    fn stream_state(
        &self,
        stream: u8,
    ) -> impl Future<Output = Result<OnChainStream, ChainClientError>> + Send;

    fn anchor_at(
        &self,
        stream: u8,
        batch_id: u64,
    ) -> impl Future<Output = Result<OnChainAnchor, ChainClientError>> + Send;

    fn submit_anchor(
        &self,
        submission: &AnchorSubmission,
    ) -> impl Future<Output = Result<Hash, ChainClientError>> + Send;

    fn receipt(
        &self,
        tx_hash: Hash,
    ) -> impl Future<Output = Result<Option<AnchorReceipt>, ChainClientError>> + Send;

    fn verify_leaf(
        &self,
        stream: u8,
        batch_id: u64,
        leaf: Hash,
        proof: &MerkleProof,
    ) -> impl Future<Output = Result<bool, ChainClientError>> + Send;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AnchorStatus {
    Pending,
    Submitted,
    Confirmed,
    Failed,
}

impl AnchorStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "PENDING",
            Self::Submitted => "SUBMITTED",
            Self::Confirmed => "CONFIRMED",
            Self::Failed => "FAILED",
        }
    }

    pub fn parse(text: &str) -> Result<Self, AppError> {
        match text {
            "PENDING" => Ok(Self::Pending),
            "SUBMITTED" => Ok(Self::Submitted),
            "CONFIRMED" => Ok(Self::Confirmed),
            "FAILED" => Ok(Self::Failed),
            unknown => Err(AppError::Store(format!(
                "status anchor tidak dikenal: {unknown}"
            ))),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AnchorKey {
    pub chain_id: u64,
    pub contract: ContractAddress,
    pub stream: u8,
    pub batch_id: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnchorRecord {
    pub key: AnchorKey,
    pub from_seq: u64,
    pub to_seq: u64,
    pub merkle_root: Hash,
    pub head_hash: Hash,
    pub tx_hash: Option<Hash>,
    pub block_number: Option<u64>,
    pub block_time: Option<DateTime<Utc>>,
    pub status: AnchorStatus,
    pub error: Option<String>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChainConfirmation {
    pub from_seq: u64,
    pub to_seq: u64,
    pub merkle_root: Hash,
    pub head_hash: Hash,
    pub block_number: u64,
    pub block_time: Option<DateTime<Utc>>,
}

pub trait AnchorStore: Send + Sync {
    type StreamLock: Send;

    fn load_anchor_config(
        &self,
    ) -> impl Future<Output = Result<Option<AnchorConfig>, AppError>> + Send;

    fn save_anchor_config(
        &self,
        config: &AnchorConfig,
    ) -> impl Future<Output = Result<(), AppError>> + Send;

    fn try_lock_stream(
        &self,
        stream: u8,
    ) -> impl Future<Output = Result<Option<Self::StreamLock>, AppError>> + Send;

    fn anchors(
        &self,
        chain_id: u64,
        contract: ContractAddress,
        stream: u8,
    ) -> impl Future<Output = Result<Vec<AnchorRecord>, AppError>> + Send;

    fn upsert_pending(
        &self,
        record: &AnchorRecord,
    ) -> impl Future<Output = Result<(), AppError>> + Send;

    fn mark_submitted(
        &self,
        key: AnchorKey,
        tx_hash: Hash,
    ) -> impl Future<Output = Result<(), AppError>> + Send;

    fn mark_confirmed(
        &self,
        key: AnchorKey,
        confirmation: ChainConfirmation,
    ) -> impl Future<Output = Result<(), AppError>> + Send;

    fn mark_failed(
        &self,
        key: AnchorKey,
        error: &str,
    ) -> impl Future<Output = Result<(), AppError>> + Send;

    fn save_prices(
        &self,
        key: AnchorKey,
        prices: &[PriceSnapshot],
    ) -> impl Future<Output = Result<(), AppError>> + Send;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AnchorFailureKind {
    NotConfigured,
    InvalidConfig,
    Busy,
    Alarm,
    NotAnchored,
    InvalidProof,
    Chain(ChainErrorKind),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnchorFailure {
    pub kind: AnchorFailureKind,
    pub detail: String,
}

impl AnchorFailure {
    pub fn new(kind: AnchorFailureKind, detail: impl Into<String>) -> Self {
        Self {
            kind,
            detail: clip_error(&detail.into()),
        }
    }
}

impl fmt::Display for AnchorFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let label = match self.kind {
            AnchorFailureKind::NotConfigured => "anchoring belum diatur",
            AnchorFailureKind::InvalidConfig => "pengaturan anchoring tidak sah",
            AnchorFailureKind::Busy => "siklus anchor lain sedang berjalan",
            AnchorFailureKind::Alarm => "pre-anchor check gagal",
            AnchorFailureKind::NotAnchored => "event belum di-anchor",
            AnchorFailureKind::InvalidProof => "paket bukti tidak sah",
            AnchorFailureKind::Chain(kind) => kind.as_code(),
        };
        write!(formatter, "{label}: {}", self.detail)
    }
}

impl From<ChainClientError> for AppError {
    fn from(error: ChainClientError) -> Self {
        AppError::Anchor(AnchorFailure::new(
            AnchorFailureKind::Chain(error.kind),
            error.detail,
        ))
    }
}

pub(crate) fn anchor_error(kind: AnchorFailureKind, detail: impl Into<String>) -> AppError {
    AppError::Anchor(AnchorFailure::new(kind, detail))
}

pub(crate) fn invalid_config(detail: impl Into<String>) -> AppError {
    anchor_error(AnchorFailureKind::InvalidConfig, detail)
}

pub(crate) fn alarm(detail: impl Into<String>) -> AppError {
    anchor_error(AnchorFailureKind::Alarm, detail)
}

pub fn clip_error(detail: &str) -> String {
    detail.chars().take(MAX_ANCHOR_ERROR_CHARS).collect()
}

pub fn hex_text(bytes: &[u8]) -> String {
    format!("{HEX_PREFIX}{}", crate::canonical::hex(bytes))
}

pub fn parse_hex_bytes(text: &str) -> Option<Vec<u8>> {
    let digits = text.strip_prefix(HEX_PREFIX)?;
    if digits.len() % 2 != 0 || !digits.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    (0..digits.len())
        .step_by(2)
        .map(|start| u8::from_str_radix(digits.get(start..start + 2)?, 16).ok())
        .collect()
}

pub fn parse_hash(text: &str) -> Option<Hash> {
    parse_hex_bytes(text)?.try_into().ok()
}
