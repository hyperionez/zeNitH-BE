use std::collections::BTreeMap;
use std::fmt;

use aes_gcm::aead::{Aead, Payload};
use aes_gcm::{Aes256Gcm, KeyInit, Nonce};
use argon2::{Algorithm, Argon2, Params, Version};
use chrono::{DateTime, Utc};
use ledger_app::{
    verify_stored_events, AppError, Clock, ExportedEvent, LedgerExport, Settings, SettingsStore,
    StoredEvent,
};
use ledger_core::Event;
use ledger_hash::{is_supported_hash_version, Hash};
use rust_decimal::Decimal;
use secrecy::{ExposeSecret, SecretString};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use unicode_normalization::UnicodeNormalization;
use zeroize::Zeroizing;

pub mod files;

pub const MAGIC: [u8; 4] = *b"ZNBK";
pub const FILE_FORMAT_VERSION: u8 = 1;
pub const PAYLOAD_FORMAT_VERSION: u32 = 1;
pub const MIN_PASSPHRASE_CHARS: usize = 12;
pub const MAX_BACKUP_BYTES: usize = 512 * 1024 * 1024;

const SALT_BYTES: usize = 16;
const NONCE_BYTES: usize = 12;
const TAG_BYTES: usize = 16;
const KEY_BYTES: usize = 32;
const NFC_MAX_UTF8_EXPANSION: usize = 3;
const VERSION_OFFSET: usize = MAGIC.len();
const PARAMS_OFFSET: usize = VERSION_OFFSET + 1;
const SALT_OFFSET: usize = PARAMS_OFFSET + 12;
const NONCE_OFFSET: usize = SALT_OFFSET + SALT_BYTES;
pub const HEADER_BYTES: usize = NONCE_OFFSET + NONCE_BYTES;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KdfParams {
    pub memory_kib: u32,
    pub iterations: u32,
    pub parallelism: u32,
}

impl KdfParams {
    pub const DEFAULT: Self = Self {
        memory_kib: 65_536,
        iterations: 3,
        parallelism: 1,
    };
    pub const MINIMUM: Self = Self {
        memory_kib: 19_456,
        iterations: 1,
        parallelism: 1,
    };
    pub const MAXIMUM: Self = Self {
        memory_kib: 262_144,
        iterations: 10,
        parallelism: 4,
    };

    fn within_bounds(self) -> bool {
        (Self::MINIMUM.memory_kib..=Self::MAXIMUM.memory_kib).contains(&self.memory_kib)
            && (Self::MINIMUM.iterations..=Self::MAXIMUM.iterations).contains(&self.iterations)
            && (Self::MINIMUM.parallelism..=Self::MAXIMUM.parallelism).contains(&self.parallelism)
    }
}

#[derive(Error, Debug, Clone, PartialEq, Eq)]
pub enum BackupError {
    #[error("bukan file backup zenith")]
    BadMagic,

    #[error("versi format backup {0} tidak didukung")]
    UnsupportedVersion(u32),

    #[error("parameter Argon2 di file backup di luar batas wajar")]
    ParamsOutOfBounds,

    #[error("file backup melebihi batas {MAX_BACKUP_BYTES} byte")]
    TooLarge,

    #[error("backup tidak bisa dibuka: passphrase salah atau file rusak")]
    Decrypt,

    #[error("backup tidak sah: {0}")]
    Malformed(String),

    #[error("passphrase minimal {MIN_PASSPHRASE_CHARS} karakter")]
    PassphraseTooShort,

    #[error("verifikasi chain gagal: {0}")]
    ChainBroken(String),

    #[error("gagal membaca data untuk backup: {0}")]
    Source(String),

    #[error("sumber acak gagal: {0}")]
    Randomness(String),

    #[error("operasi file backup gagal: {0}")]
    Io(String),
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BackupEvent {
    pub event: Event,
    pub hash_version: u32,
    pub salt: Hash,
    pub leaf_hash: Hash,
    pub chain_hash: Hash,
}

impl fmt::Debug for BackupEvent {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BackupEvent")
            .field("seq", &self.event.seq)
            .field("hash_version", &self.hash_version)
            .finish_non_exhaustive()
    }
}

impl From<&ExportedEvent> for BackupEvent {
    fn from(exported: &ExportedEvent) -> Self {
        let stored = &exported.stored_event;
        Self {
            event: stored.event.clone(),
            hash_version: exported.hash_version,
            salt: stored.salt,
            leaf_hash: stored.leaf_hash,
            chain_hash: stored.chain_hash,
        }
    }
}

impl From<&BackupEvent> for ExportedEvent {
    fn from(backup_event: &BackupEvent) -> Self {
        Self {
            stored_event: StoredEvent {
                event: backup_event.event.clone(),
                salt: backup_event.salt,
                leaf_hash: backup_event.leaf_hash,
                chain_hash: backup_event.chain_hash,
                hash_version: backup_event.hash_version,
            },
            hash_version: backup_event.hash_version,
        }
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BackupSettings {
    pub risk_free_rate: Decimal,
    pub benchmark_asset: String,
    pub target_allocation: BTreeMap<String, Decimal>,
    pub backup_target: Option<String>,
    pub backup_interval_hours: Option<u32>,
    #[serde(default)]
    pub coin_ids: BTreeMap<String, String>,
}

impl fmt::Debug for BackupSettings {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BackupSettings")
            .field("target_count", &self.target_allocation.len())
            .field("coin_id_count", &self.coin_ids.len())
            .finish_non_exhaustive()
    }
}

impl From<&Settings> for BackupSettings {
    fn from(settings: &Settings) -> Self {
        Self {
            risk_free_rate: settings.risk_free_rate,
            benchmark_asset: settings.benchmark_asset.clone(),
            target_allocation: settings.target_allocation.clone(),
            backup_target: settings.backup_target.clone(),
            backup_interval_hours: settings.backup_interval_hours,
            coin_ids: settings.coin_ids.clone(),
        }
    }
}

impl From<&BackupSettings> for Settings {
    fn from(backup_settings: &BackupSettings) -> Self {
        Self {
            risk_free_rate: backup_settings.risk_free_rate,
            benchmark_asset: backup_settings.benchmark_asset.clone(),
            target_allocation: backup_settings.target_allocation.clone(),
            backup_target: backup_settings.backup_target.clone(),
            backup_interval_hours: backup_settings.backup_interval_hours,
            coin_ids: backup_settings.coin_ids.clone(),
        }
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BackupPayload {
    pub format_version: u32,
    pub created_at: DateTime<Utc>,
    pub event_count: u64,
    pub head_seq: Option<u64>,
    pub head_hash: Option<Hash>,
    pub events: Vec<BackupEvent>,
    pub settings: BackupSettings,
}

impl fmt::Debug for BackupPayload {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BackupPayload")
            .field("format_version", &self.format_version)
            .field("event_count", &self.event_count)
            .field("head_seq", &self.head_seq)
            .field("head_hash", &self.head_hash)
            .finish_non_exhaustive()
    }
}

impl BackupPayload {
    pub fn exported_events(&self) -> Vec<ExportedEvent> {
        self.events.iter().map(ExportedEvent::from).collect()
    }

    pub fn settings(&self) -> Settings {
        Settings::from(&self.settings)
    }

    pub fn head(&self) -> Option<(u64, Hash)> {
        self.head_seq.zip(self.head_hash)
    }
}

#[derive(Deserialize)]
struct PayloadVersion {
    format_version: u32,
}

fn check_passphrase(passphrase: &SecretString) -> Result<Zeroizing<String>, BackupError> {
    let raw = passphrase.expose_secret();
    let mut normalized = Zeroizing::new(String::with_capacity(
        raw.len().saturating_mul(NFC_MAX_UTF8_EXPANSION),
    ));
    normalized.extend(raw.nfc());
    if normalized.chars().count() < MIN_PASSPHRASE_CHARS {
        return Err(BackupError::PassphraseTooShort);
    }
    Ok(normalized)
}

#[cfg(test)]
thread_local! {
    static KEY_DERIVATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn exceeds_max_backup_bytes(len: usize) -> bool {
    len > MAX_BACKUP_BYTES
}

fn derive_key(
    passphrase: &str,
    salt: &[u8],
    params: KdfParams,
) -> Result<Zeroizing<[u8; KEY_BYTES]>, BackupError> {
    #[cfg(test)]
    KEY_DERIVATIONS.with(|calls| calls.set(calls.get() + 1));
    if !params.within_bounds() {
        return Err(BackupError::ParamsOutOfBounds);
    }
    let argon2_params = Params::new(
        params.memory_kib,
        params.iterations,
        params.parallelism,
        Some(KEY_BYTES),
    )
    .map_err(|_| BackupError::ParamsOutOfBounds)?;
    let mut key = Zeroizing::new([0u8; KEY_BYTES]);
    Argon2::new(Algorithm::Argon2id, Version::V0x13, argon2_params)
        .hash_password_into(passphrase.as_bytes(), salt, key.as_mut())
        .map_err(|_| BackupError::ParamsOutOfBounds)?;
    Ok(key)
}

fn cipher(key: &[u8; KEY_BYTES]) -> Result<Aes256Gcm, BackupError> {
    Aes256Gcm::new_from_slice(key).map_err(|_| BackupError::Decrypt)
}

fn read_u32(bytes: &[u8], offset: usize) -> Result<u32, BackupError> {
    bytes
        .get(offset..offset + 4)
        .and_then(|slice| <[u8; 4]>::try_from(slice).ok())
        .map(u32::from_le_bytes)
        .ok_or_else(|| BackupError::Malformed("header terpotong".to_string()))
}

pub fn encrypt(
    plaintext: &[u8],
    passphrase: &SecretString,
    params: KdfParams,
) -> Result<Vec<u8>, BackupError> {
    seal(plaintext, &check_passphrase(passphrase)?, params)
}

fn seal(
    plaintext: &[u8],
    normalized_passphrase: &str,
    params: KdfParams,
) -> Result<Vec<u8>, BackupError> {
    if plaintext.len() > MAX_BACKUP_BYTES - HEADER_BYTES - TAG_BYTES {
        return Err(BackupError::TooLarge);
    }
    let mut salt = [0u8; SALT_BYTES];
    let mut nonce = [0u8; NONCE_BYTES];
    getrandom::fill(&mut salt).map_err(|error| BackupError::Randomness(error.to_string()))?;
    getrandom::fill(&mut nonce).map_err(|error| BackupError::Randomness(error.to_string()))?;
    let key = derive_key(normalized_passphrase, &salt, params)?;

    let mut bytes = Vec::with_capacity(HEADER_BYTES + plaintext.len() + TAG_BYTES);
    bytes.extend_from_slice(&MAGIC);
    bytes.push(FILE_FORMAT_VERSION);
    bytes.extend_from_slice(&params.memory_kib.to_le_bytes());
    bytes.extend_from_slice(&params.iterations.to_le_bytes());
    bytes.extend_from_slice(&params.parallelism.to_le_bytes());
    bytes.extend_from_slice(&salt);
    bytes.extend_from_slice(&nonce);
    let ciphertext = cipher(&key)?
        .encrypt(
            &Nonce::from(nonce),
            Payload {
                msg: plaintext,
                aad: &bytes,
            },
        )
        .map_err(|_| BackupError::TooLarge)?;
    bytes.extend_from_slice(&ciphertext);
    Ok(bytes)
}

pub fn decrypt(bytes: &[u8], passphrase: &SecretString) -> Result<Zeroizing<Vec<u8>>, BackupError> {
    if exceeds_max_backup_bytes(bytes.len()) {
        return Err(BackupError::TooLarge);
    }
    let normalized_passphrase = check_passphrase(passphrase)?;
    if bytes.get(..MAGIC.len()) != Some(MAGIC.as_slice()) {
        return Err(BackupError::BadMagic);
    }
    let version = *bytes
        .get(VERSION_OFFSET)
        .ok_or_else(|| BackupError::Malformed("header terpotong".to_string()))?;
    if version != FILE_FORMAT_VERSION {
        return Err(BackupError::UnsupportedVersion(u32::from(version)));
    }
    if bytes.len() < HEADER_BYTES + TAG_BYTES {
        return Err(BackupError::Malformed("header terpotong".to_string()));
    }
    let params = KdfParams {
        memory_kib: read_u32(bytes, PARAMS_OFFSET)?,
        iterations: read_u32(bytes, PARAMS_OFFSET + 4)?,
        parallelism: read_u32(bytes, PARAMS_OFFSET + 8)?,
    };
    if !params.within_bounds() {
        return Err(BackupError::ParamsOutOfBounds);
    }
    let (header, ciphertext) = bytes.split_at(HEADER_BYTES);
    let nonce = <[u8; NONCE_BYTES]>::try_from(&header[NONCE_OFFSET..])
        .map_err(|_| BackupError::Malformed("header terpotong".to_string()))?;
    let key = derive_key(
        &normalized_passphrase,
        &header[SALT_OFFSET..NONCE_OFFSET],
        params,
    )?;
    cipher(&key)?
        .decrypt(
            &Nonce::from(nonce),
            Payload {
                msg: ciphertext,
                aad: header,
            },
        )
        .map(Zeroizing::new)
        .map_err(|_| BackupError::Decrypt)
}

pub fn verify_exported_events(
    events: &[ExportedEvent],
) -> Result<Option<(u64, Hash)>, BackupError> {
    if let Some(unsupported) = events
        .iter()
        .find(|exported| !is_supported_hash_version(exported.hash_version))
    {
        return Err(BackupError::ChainBroken(format!(
            "#{}: versi hash {} tidak didukung",
            unsupported.stored_event.event.seq, unsupported.hash_version
        )));
    }
    let stored_events: Vec<StoredEvent> = events
        .iter()
        .map(|exported| StoredEvent {
            hash_version: exported.hash_version,
            ..exported.stored_event.clone()
        })
        .collect();
    verify_stored_events(&stored_events).map_err(|error| match error {
        AppError::Tampered { seq, reason } => BackupError::ChainBroken(format!("#{seq}: {reason}")),
        _ => BackupError::ChainBroken("isi event tidak lolos validasi ledger".to_string()),
    })
}

pub async fn create_backup(
    ledger: &impl LedgerExport,
    settings_store: &impl SettingsStore,
    clock: &impl Clock,
    passphrase: &SecretString,
) -> Result<Vec<u8>, BackupError> {
    let normalized_passphrase = check_passphrase(passphrase)?;
    let source_error = |error: AppError| BackupError::Source(error.to_string());
    let events = ledger.export_events().await.map_err(source_error)?;
    let head = verify_exported_events(&events)?;
    let settings = settings_store.load_settings().await.map_err(source_error)?;
    let payload = BackupPayload {
        format_version: PAYLOAD_FORMAT_VERSION,
        created_at: clock.now(),
        event_count: u64::try_from(events.len()).map_err(|_| BackupError::TooLarge)?,
        head_seq: head.map(|(seq, _)| seq),
        head_hash: head.map(|(_, hash)| hash),
        events: events.iter().map(BackupEvent::from).collect(),
        settings: BackupSettings::from(&settings),
    };
    let plaintext = Zeroizing::new(
        serde_json::to_vec(&payload).map_err(|error| BackupError::Malformed(error.to_string()))?,
    );
    seal(&plaintext, &normalized_passphrase, KdfParams::DEFAULT)
}

fn malformed_json(error: &serde_json::Error) -> BackupError {
    BackupError::Malformed(format!(
        "payload bukan JSON yang sah ({:?})",
        error.classify()
    ))
}

pub fn open_backup(bytes: &[u8], passphrase: &SecretString) -> Result<BackupPayload, BackupError> {
    let plaintext = decrypt(bytes, passphrase)?;
    let version: PayloadVersion =
        serde_json::from_slice(&plaintext).map_err(|error| malformed_json(&error))?;
    if version.format_version != PAYLOAD_FORMAT_VERSION {
        return Err(BackupError::UnsupportedVersion(version.format_version));
    }
    let payload: BackupPayload =
        serde_json::from_slice(&plaintext).map_err(|error| malformed_json(&error))?;
    let head = verify_exported_events(&payload.exported_events())?;
    if u64::try_from(payload.events.len()).ok() != Some(payload.event_count) {
        return Err(BackupError::Malformed(
            "jumlah event tidak cocok dengan isi".to_string(),
        ));
    }
    if head != payload.head() || payload.head_seq.is_some() != payload.head_hash.is_some() {
        return Err(BackupError::Malformed(
            "head chain tidak cocok dengan isi".to_string(),
        ));
    }
    payload
        .settings()
        .validate()
        .map_err(|_| BackupError::Malformed("pengaturan di backup tidak sah".to_string()))?;
    Ok(payload)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn passphrase() -> SecretString {
        SecretString::from("kuda-laut-ungu-42".to_string())
    }

    fn key_derivations() -> usize {
        KEY_DERIVATIONS.with(std::cell::Cell::get)
    }

    fn with_params(bytes: &[u8], params: KdfParams) -> Vec<u8> {
        let mut edited = bytes.to_vec();
        edited[PARAMS_OFFSET..PARAMS_OFFSET + 4].copy_from_slice(&params.memory_kib.to_le_bytes());
        edited[PARAMS_OFFSET + 4..PARAMS_OFFSET + 8]
            .copy_from_slice(&params.iterations.to_le_bytes());
        edited[PARAMS_OFFSET + 8..SALT_OFFSET].copy_from_slice(&params.parallelism.to_le_bytes());
        edited
    }

    #[test]
    fn out_of_bounds_header_never_reaches_key_derivation() {
        let sealed = encrypt(b"isi", &passphrase(), KdfParams::MINIMUM).unwrap();
        let before = key_derivations();
        for params in [
            KdfParams {
                memory_kib: u32::MAX,
                ..KdfParams::DEFAULT
            },
            KdfParams {
                memory_kib: KdfParams::MAXIMUM.memory_kib + 1,
                ..KdfParams::MINIMUM
            },
            KdfParams {
                iterations: u32::MAX,
                ..KdfParams::DEFAULT
            },
            KdfParams {
                parallelism: 0,
                ..KdfParams::DEFAULT
            },
        ] {
            assert_eq!(
                decrypt(&with_params(&sealed, params), &passphrase()).unwrap_err(),
                BackupError::ParamsOutOfBounds
            );
        }
        assert_eq!(key_derivations(), before);
        assert_eq!(decrypt(&sealed, &passphrase()).unwrap().as_slice(), b"isi");
        assert_eq!(key_derivations(), before + 1);
    }

    #[test]
    fn size_limit_is_checked_on_length_alone() {
        assert!(!exceeds_max_backup_bytes(0));
        assert!(!exceeds_max_backup_bytes(MAX_BACKUP_BYTES));
        assert!(exceeds_max_backup_bytes(MAX_BACKUP_BYTES + 1));
        assert!(exceeds_max_backup_bytes(usize::MAX));
    }
}
