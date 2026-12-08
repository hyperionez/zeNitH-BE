use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::time::Duration;

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use uuid::Uuid;

use crate::{AppError, Clock, Sleeper};

pub const MAX_SYNC_RANGE_DAYS: i64 = 730;
pub const MAX_SYNC_FUTURE_SKEW: chrono::Duration = chrono::Duration::minutes(5);
pub const MAX_EXCHANGE_RETRY_WAIT: Duration = Duration::from_secs(60);
pub const KEY_EXPIRES_SOON_DAYS: i64 = 14;
pub const MAX_FILL_ID_CHARS: usize = 160;
pub const MAX_EXTERNAL_ID_CHARS: usize = 128;
pub const MAX_FILL_ASSET_CHARS: usize = 32;
pub const MAX_FILL_RAW_BYTES: usize = 32 * 1024;
pub const MAX_BALANCE_SNAPSHOT_BYTES: usize = 64 * 1024;
pub const MAX_SYNC_CURSOR_CHARS: usize = 512;

const MAX_RAW_VALUE_CHARS: usize = 256;
const MAX_RAW_ENTRIES: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExchangeId {
    Bybit,
    Binance,
}

impl ExchangeId {
    pub const ALL: [Self; 2] = [Self::Bybit, Self::Binance];

    pub fn as_code(self) -> &'static str {
        match self {
            Self::Bybit => "bybit",
            Self::Binance => "binance",
        }
    }

    pub fn from_code(code: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|item| item.as_code() == code)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IngestChannel {
    Api,
    Csv,
}

impl IngestChannel {
    pub const ALL: [Self; 2] = [Self::Api, Self::Csv];

    pub fn as_code(self) -> &'static str {
        match self {
            Self::Api => "api",
            Self::Csv => "csv",
        }
    }

    pub fn from_code(code: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|item| item.as_code() == code)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AccountScope {
    Unified,
    Fund,
    Spot,
    Unknown,
}

impl AccountScope {
    pub const ALL: [Self; 4] = [Self::Unified, Self::Fund, Self::Spot, Self::Unknown];

    pub fn as_code(self) -> &'static str {
        match self {
            Self::Unified => "unified",
            Self::Fund => "fund",
            Self::Spot => "spot",
            Self::Unknown => "unknown",
        }
    }

    pub fn from_code(code: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|item| item.as_code() == code)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FillKind {
    Trade,
    Deposit,
    Withdraw,
    Convert,
    InternalTransfer,
    Distribution,
    Other,
}

impl FillKind {
    pub const ALL: [Self; 7] = [
        Self::Trade,
        Self::Deposit,
        Self::Withdraw,
        Self::Convert,
        Self::InternalTransfer,
        Self::Distribution,
        Self::Other,
    ];

    pub fn as_code(self) -> &'static str {
        match self {
            Self::Trade => "trade",
            Self::Deposit => "deposit",
            Self::Withdraw => "withdraw",
            Self::Convert => "convert",
            Self::InternalTransfer => "internal_transfer",
            Self::Distribution => "distribution",
            Self::Other => "other",
        }
    }

    pub fn from_code(code: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|item| item.as_code() == code)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TradeSide {
    Buy,
    Sell,
}

impl TradeSide {
    pub fn as_code(self) -> &'static str {
        match self {
            Self::Buy => "BUY",
            Self::Sell => "SELL",
        }
    }

    pub fn from_code(code: &str) -> Option<Self> {
        [Self::Buy, Self::Sell]
            .into_iter()
            .find(|item| item.as_code() == code)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExchangeFill {
    pub id: String,
    pub exchange: ExchangeId,
    pub ingest_channel: IngestChannel,
    pub account_scope: AccountScope,
    pub kind: FillKind,
    pub external_order_id: Option<String>,
    pub external_exec_id: Option<String>,
    pub occurred_at: DateTime<Utc>,
    pub asset: String,
    pub quote_asset: Option<String>,
    pub side: Option<TradeSide>,
    pub quantity: Decimal,
    pub price_usd: Option<Decimal>,
    pub amount_usd: Option<Decimal>,
    pub fee: Decimal,
    pub fee_asset: Option<String>,
    pub raw: Value,
    pub imported_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExchangeApiKeyInfo {
    pub exchange: ExchangeId,
    pub read_only: bool,
    pub is_unified_account: bool,
    pub expires_at: Option<DateTime<Utc>>,
    pub expires_soon: bool,
    pub has_ip_restriction: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalletBalanceSnapshot {
    pub id: Uuid,
    pub exchange: ExchangeId,
    pub account_scope: AccountScope,
    pub captured_at: DateTime<Utc>,
    pub balances: BTreeMap<String, Decimal>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExchangeErrorKind {
    KeyNotReadOnly,
    KeyWithdrawPermission,
    KeyExpired,
    AccountNotUnified,
    ClockSkew,
    Auth,
    RateLimited,
    Network,
    Status(u16),
    Malformed,
    ResponseTooLarge,
}

impl ExchangeErrorKind {
    pub fn as_code(self) -> &'static str {
        match self {
            Self::KeyNotReadOnly => "key_not_read_only",
            Self::KeyWithdrawPermission => "key_withdraw_permission",
            Self::KeyExpired => "key_expired",
            Self::AccountNotUnified => "account_not_unified",
            Self::ClockSkew => "clock_skew",
            Self::Auth => "auth",
            Self::RateLimited => "rate_limited",
            Self::Network => "network",
            Self::Status(_) => "status",
            Self::Malformed => "malformed",
            Self::ResponseTooLarge => "response_too_large",
        }
    }

    pub fn is_key_rejection(self) -> bool {
        matches!(
            self,
            Self::KeyNotReadOnly
                | Self::KeyWithdrawPermission
                | Self::KeyExpired
                | Self::AccountNotUnified
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SyncStream {
    SpotExecutions,
    UtaTxLog,
    Deposits,
    InternalDeposits,
    Withdrawals,
    Convert,
    WalletBalances,
    CsvImport,
}

impl SyncStream {
    pub const ALL: [Self; 8] = [
        Self::SpotExecutions,
        Self::UtaTxLog,
        Self::Deposits,
        Self::InternalDeposits,
        Self::Withdrawals,
        Self::Convert,
        Self::WalletBalances,
        Self::CsvImport,
    ];

    pub fn channel(self) -> IngestChannel {
        match self {
            Self::CsvImport => IngestChannel::Csv,
            _ => IngestChannel::Api,
        }
    }

    pub fn as_code(self) -> &'static str {
        match self {
            Self::SpotExecutions => "spot_executions",
            Self::UtaTxLog => "uta_tx_log",
            Self::Deposits => "deposits",
            Self::InternalDeposits => "internal_deposits",
            Self::Withdrawals => "withdrawals",
            Self::Convert => "convert",
            Self::WalletBalances => "wallet_balances",
            Self::CsvImport => "csv_import",
        }
    }

    pub fn from_code(code: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|item| item.as_code() == code)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncProgress {
    pub stream: SyncStream,
    pub slice_index: u32,
    pub slice_total: u32,
}

pub trait SyncProgressSink: Send + Sync {
    fn report(&self, progress: SyncProgress);
}

#[derive(Debug, Clone, Copy, Default)]
pub struct NoSyncProgress;

impl SyncProgressSink for NoSyncProgress {
    fn report(&self, _progress: SyncProgress) {}
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExchangeClientError {
    pub kind: ExchangeErrorKind,
    pub retry_after: Option<Duration>,
    pub detail: String,
}

impl ExchangeClientError {
    pub fn new(kind: ExchangeErrorKind, detail: impl Into<String>) -> Self {
        Self {
            kind,
            retry_after: None,
            detail: detail.into(),
        }
    }
}

impl fmt::Display for ExchangeClientError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.kind {
            ExchangeErrorKind::Status(status) => {
                write!(formatter, "status {status}: {}", self.detail)
            }
            kind => write!(formatter, "{}: {}", kind.as_code(), self.detail),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExchangeSyncCursor {
    pub exchange: ExchangeId,
    pub stream: SyncStream,
    pub synced_from: DateTime<Utc>,
    pub synced_to: DateTime<Utc>,
    pub last_cursor: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExchangeSyncBatch {
    pub fills: Vec<ExchangeFill>,
    pub coverage: Vec<ExchangeSyncCursor>,
    pub failure: Option<ExchangeClientError>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ReconciliationRevision {
    pub fill_count: u64,
    pub latest_fill_imported_at: Option<DateTime<Utc>>,
    pub latest_snapshot_at: Option<DateTime<Utc>>,
    pub resolution_count: u64,
    pub latest_resolution_updated_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ResolutionStatus {
    Ignored,
    Resolved,
}

impl ResolutionStatus {
    pub fn as_code(self) -> &'static str {
        match self {
            Self::Ignored => "IGNORED",
            Self::Resolved => "RESOLVED",
        }
    }

    pub fn from_code(code: &str) -> Option<Self> {
        [Self::Ignored, Self::Resolved]
            .into_iter()
            .find(|item| item.as_code() == code)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconciliationResolution {
    pub finding_fingerprint: String,
    pub status: ResolutionStatus,
    pub note: String,
    pub proposal_batch_id: Option<Uuid>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExchangeSyncReport {
    pub exchange: ExchangeId,
    pub fills_inserted: u64,
    pub fills_skipped_duplicate: u64,
    pub streams_synced: Vec<SyncStream>,
    pub balance_accounts_synced: Vec<AccountScope>,
    pub key_expires_soon: bool,
    pub synced_at: DateTime<Utc>,
}

pub trait ExchangeSource: Send + Sync {
    fn exchange(&self) -> ExchangeId;

    fn verify_read_only_key(
        &self,
        now: DateTime<Utc>,
    ) -> impl Future<Output = Result<ExchangeApiKeyInfo, AppError>> + Send;

    fn fetch_fills(
        &self,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        sleeper: &impl Sleeper,
        progress: &impl SyncProgressSink,
    ) -> impl Future<Output = Result<ExchangeSyncBatch, AppError>> + Send;

    fn fetch_wallet_balances(
        &self,
        now: DateTime<Utc>,
        sleeper: &impl Sleeper,
        progress: &impl SyncProgressSink,
    ) -> impl Future<Output = Result<Vec<WalletBalanceSnapshot>, AppError>> + Send;
}

pub trait ExchangeFillStore: Send + Sync {
    fn insert_fills(
        &self,
        fills: &[ExchangeFill],
    ) -> impl Future<Output = Result<u64, AppError>> + Send;

    fn load_fills(
        &self,
        exchange: Option<ExchangeId>,
        from: Option<DateTime<Utc>>,
        to: Option<DateTime<Utc>>,
    ) -> impl Future<Output = Result<Vec<ExchangeFill>, AppError>> + Send;

    fn upsert_sync_cursor(
        &self,
        cursor: &ExchangeSyncCursor,
    ) -> impl Future<Output = Result<(), AppError>> + Send;

    fn load_sync_cursors(
        &self,
        exchange: Option<ExchangeId>,
    ) -> impl Future<Output = Result<Vec<ExchangeSyncCursor>, AppError>> + Send;

    fn save_balance_snapshot(
        &self,
        snapshot: &WalletBalanceSnapshot,
    ) -> impl Future<Output = Result<(), AppError>> + Send;

    fn latest_balance_snapshots(
        &self,
        exchange: Option<ExchangeId>,
    ) -> impl Future<Output = Result<Vec<WalletBalanceSnapshot>, AppError>> + Send;

    fn reconciliation_revision(
        &self,
    ) -> impl Future<Output = Result<ReconciliationRevision, AppError>> + Send;
}

pub trait ReconciliationResolutionStore: Send + Sync {
    fn load_resolutions(
        &self,
    ) -> impl Future<Output = Result<BTreeMap<String, ReconciliationResolution>, AppError>> + Send;

    fn upsert_resolution(
        &self,
        resolution: &ReconciliationResolution,
    ) -> impl Future<Output = Result<(), AppError>> + Send;

    fn delete_resolution(
        &self,
        finding_fingerprint: &str,
    ) -> impl Future<Output = Result<bool, AppError>> + Send;
}

pub(crate) fn exchange_error(kind: ExchangeErrorKind, detail: impl Into<String>) -> AppError {
    AppError::Exchange(ExchangeClientError::new(kind, detail))
}

fn malformed_fill(fill: &ExchangeFill, reason: &str) -> AppError {
    let shown: String = fill.id.chars().take(MAX_FILL_ID_CHARS).collect();
    exchange_error(
        ExchangeErrorKind::Malformed,
        format!("fill {shown} tidak sah: {reason}"),
    )
}

fn bounded_text(text: &str, max_chars: usize) -> bool {
    let trimmed = text.trim();
    !trimmed.is_empty() && text.chars().count() <= max_chars && !text.chars().any(char::is_control)
}

pub fn validate_fill(fill: &ExchangeFill) -> Result<(), AppError> {
    if !bounded_text(&fill.id, MAX_FILL_ID_CHARS) {
        return Err(malformed_fill(fill, "id"));
    }
    if !bounded_text(&fill.asset, MAX_FILL_ASSET_CHARS) {
        return Err(malformed_fill(fill, "asset"));
    }
    for (label, value) in [
        ("quote_asset", fill.quote_asset.as_deref()),
        ("fee_asset", fill.fee_asset.as_deref()),
    ] {
        if value.is_some_and(|value| !bounded_text(value, MAX_FILL_ASSET_CHARS)) {
            return Err(malformed_fill(fill, label));
        }
    }
    for (label, value) in [
        ("external_order_id", fill.external_order_id.as_deref()),
        ("external_exec_id", fill.external_exec_id.as_deref()),
    ] {
        if value.is_some_and(|value| !bounded_text(value, MAX_EXTERNAL_ID_CHARS)) {
            return Err(malformed_fill(fill, label));
        }
    }
    let negative = |value: Decimal| value.is_sign_negative() && !value.is_zero();
    if negative(fill.quantity)
        || negative(fill.fee)
        || fill.price_usd.is_some_and(negative)
        || fill.amount_usd.is_some_and(negative)
    {
        return Err(malformed_fill(fill, "nilai negatif"));
    }
    if !fill.raw.is_object() || fill.raw.to_string().len() >= MAX_FILL_RAW_BYTES {
        return Err(malformed_fill(fill, "raw"));
    }
    Ok(())
}

fn clip_raw_text(text: &str) -> String {
    text.chars()
        .filter(|character| !character.is_control())
        .take(MAX_RAW_VALUE_CHARS)
        .collect()
}

fn sanitize_raw_value(value: &Value, depth: usize) -> Value {
    match value {
        Value::String(text) => Value::String(clip_raw_text(text)),
        Value::Array(items) if depth < 3 => Value::Array(
            items
                .iter()
                .take(MAX_RAW_ENTRIES)
                .map(|item| sanitize_raw_value(item, depth + 1))
                .collect(),
        ),
        Value::Object(map) if depth < 3 => Value::Object(
            map.iter()
                .take(MAX_RAW_ENTRIES)
                .map(|(key, item)| (clip_raw_text(key), sanitize_raw_value(item, depth + 1)))
                .collect(),
        ),
        Value::Array(_) | Value::Object(_) => Value::Null,
        scalar => scalar.clone(),
    }
}

pub fn sanitize_raw(value: &Value) -> Value {
    let sanitized = match value {
        Value::Object(_) => sanitize_raw_value(value, 0),
        other => {
            let mut wrapped = Map::new();
            wrapped.insert("value".to_string(), sanitize_raw_value(other, 1));
            Value::Object(wrapped)
        }
    };
    if sanitized.to_string().len() < MAX_FILL_RAW_BYTES {
        sanitized
    } else {
        let mut truncated = Map::new();
        truncated.insert("truncated".to_string(), Value::Bool(true));
        Value::Object(truncated)
    }
}

fn validate_sync_range(
    from: DateTime<Utc>,
    to: DateTime<Utc>,
    now: DateTime<Utc>,
) -> Result<(), AppError> {
    if from >= to {
        return Err(AppError::InvalidQuery(
            "awal rentang sinkronisasi harus sebelum akhirnya".to_string(),
        ));
    }
    if now
        .checked_add_signed(MAX_SYNC_FUTURE_SKEW)
        .is_none_or(|limit| to > limit)
    {
        return Err(AppError::InvalidQuery(
            "akhir rentang sinkronisasi tidak boleh di masa depan".to_string(),
        ));
    }
    if to - from > chrono::Duration::days(MAX_SYNC_RANGE_DAYS) {
        return Err(AppError::InvalidQuery(format!(
            "rentang sinkronisasi maksimal {MAX_SYNC_RANGE_DAYS} hari"
        )));
    }
    Ok(())
}

pub(crate) fn merged_cursor(
    existing: Option<&ExchangeSyncCursor>,
    fresh: &ExchangeSyncCursor,
) -> ExchangeSyncCursor {
    match existing {
        Some(existing) => ExchangeSyncCursor {
            exchange: fresh.exchange,
            stream: fresh.stream,
            synced_from: existing.synced_from.min(fresh.synced_from),
            synced_to: existing.synced_to.max(fresh.synced_to),
            last_cursor: fresh
                .last_cursor
                .clone()
                .or_else(|| existing.last_cursor.clone()),
        },
        None => fresh.clone(),
    }
}

pub(crate) async fn record_coverage(
    store: &impl ExchangeFillStore,
    cursor: &ExchangeSyncCursor,
) -> Result<(), AppError> {
    if cursor.synced_from > cursor.synced_to {
        return Err(AppError::InvalidQuery(
            "cakupan sinkronisasi terbalik".to_string(),
        ));
    }
    if cursor
        .last_cursor
        .as_deref()
        .is_some_and(|value| value.chars().count() > MAX_SYNC_CURSOR_CHARS)
    {
        return Err(AppError::InvalidQuery(
            "cursor sinkronisasi terlalu panjang".to_string(),
        ));
    }
    let existing = store.load_sync_cursors(Some(cursor.exchange)).await?;
    let previous = existing.iter().find(|item| item.stream == cursor.stream);
    store
        .upsert_sync_cursor(&merged_cursor(previous, cursor))
        .await
}

pub(crate) fn validate_snapshot(snapshot: &WalletBalanceSnapshot) -> Result<(), AppError> {
    if matches!(snapshot.account_scope, AccountScope::Unknown) {
        return Err(exchange_error(
            ExchangeErrorKind::Malformed,
            "snapshot saldo butuh akun yang jelas",
        ));
    }
    let mut size = 2usize;
    for (asset, quantity) in &snapshot.balances {
        if !bounded_text(asset, MAX_FILL_ASSET_CHARS) || quantity.is_sign_negative() {
            return Err(exchange_error(
                ExchangeErrorKind::Malformed,
                "snapshot saldo memuat aset atau jumlah tidak sah",
            ));
        }
        size = size
            .saturating_add(asset.len())
            .saturating_add(quantity.to_string().len())
            .saturating_add(6);
    }
    if size >= MAX_BALANCE_SNAPSHOT_BYTES {
        return Err(exchange_error(
            ExchangeErrorKind::ResponseTooLarge,
            "snapshot saldo terlalu besar",
        ));
    }
    Ok(())
}

pub async fn sync_exchange(
    source: &impl ExchangeSource,
    store: &impl ExchangeFillStore,
    clock: &impl Clock,
    sleeper: &impl Sleeper,
    progress: &impl SyncProgressSink,
    from: DateTime<Utc>,
    to: DateTime<Utc>,
) -> Result<ExchangeSyncReport, AppError> {
    let now = clock.now();
    validate_sync_range(from, to, now)?;
    let key = source.verify_read_only_key(now).await?;
    if !key.read_only {
        return Err(exchange_error(
            ExchangeErrorKind::KeyNotReadOnly,
            "kunci API bukan read-only",
        ));
    }
    let exchange = source.exchange();
    let batch = source.fetch_fills(from, to, sleeper, progress).await?;
    for fill in &batch.fills {
        if fill.exchange != exchange {
            return Err(malformed_fill(fill, "exchange berbeda dari sumber"));
        }
        validate_fill(fill)?;
    }
    let fills_inserted = if batch.fills.is_empty() {
        0
    } else {
        store.insert_fills(&batch.fills).await?
    };
    let fill_total = u64::try_from(batch.fills.len()).unwrap_or(u64::MAX);
    let mut streams_synced = Vec::new();
    for cursor in batch
        .coverage
        .iter()
        .filter(|cursor| cursor.exchange == exchange)
    {
        record_coverage(store, cursor).await?;
        streams_synced.push(cursor.stream);
    }
    if let Some(failure) = batch.failure {
        return Err(AppError::Exchange(failure));
    }
    let snapshots = source.fetch_wallet_balances(now, sleeper, progress).await?;
    let mut balance_accounts_synced = Vec::new();
    for snapshot in &snapshots {
        if snapshot.exchange != exchange {
            return Err(exchange_error(
                ExchangeErrorKind::Malformed,
                "snapshot saldo dari exchange lain",
            ));
        }
        validate_snapshot(snapshot)?;
    }
    for snapshot in &snapshots {
        store.save_balance_snapshot(snapshot).await?;
        balance_accounts_synced.push(snapshot.account_scope);
    }
    if let Some(captured_at) = snapshots.iter().map(|snapshot| snapshot.captured_at).max() {
        record_coverage(
            store,
            &ExchangeSyncCursor {
                exchange,
                stream: SyncStream::WalletBalances,
                synced_from: captured_at,
                synced_to: captured_at,
                last_cursor: None,
            },
        )
        .await?;
        streams_synced.push(SyncStream::WalletBalances);
    }
    streams_synced.sort_unstable();
    streams_synced.dedup();
    balance_accounts_synced.sort_unstable();
    balance_accounts_synced.dedup();
    Ok(ExchangeSyncReport {
        exchange,
        fills_inserted,
        fills_skipped_duplicate: fill_total.saturating_sub(fills_inserted),
        streams_synced,
        balance_accounts_synced,
        key_expires_soon: key.expires_soon,
        synced_at: clock.now(),
    })
}
