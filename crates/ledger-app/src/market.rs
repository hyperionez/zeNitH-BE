use std::collections::BTreeMap;
use std::future::Future;

use chrono::{DateTime, Duration, NaiveDate, TimeZone, Timelike, Utc};
use rust_decimal::Decimal;

use crate::AppError;

pub const USD_CASH_ASSET: &str = "USDT";
pub const DEFAULT_BENCHMARK_ASSET: &str = "BTC";
pub const BACKFILL_DAYS: i64 = 365;
pub const MAX_CONCURRENT_PRICE_FETCHES: usize = 4;
pub const MAX_GAP_RANGES_PER_REFRESH: usize = 20;
pub const MAX_ASSET_SYMBOL_BYTES: usize = 20;
pub const PRICE_DECIMAL_PLACES: u32 = 18;
pub const PRICE_CEILING: Decimal = Decimal::from_parts(1_410_065_408, 2, 0, false, 0);
pub const DAILY_CLOSE_HOUR: u32 = 23;
pub const MAX_SOURCE_NAME_BYTES: usize = 32;
pub const MAX_BACKUP_TARGET_BYTES: usize = 1024;
pub const MAX_BACKUP_INTERVAL_HOURS: u32 = 8760;
pub const SETTINGS_RATE_DECIMAL_PLACES: u32 = 8;
pub const MAX_TARGET_ALLOCATION_ENTRIES: usize = 100;
pub const MAX_UNTRUSTED_TEXT_CHARS: usize = 64;
pub const MAX_COIN_ID_BYTES: usize = 128;
pub const MAX_COIN_ID_ENTRIES: usize = 100;
pub const MAX_COIN_CANDIDATES: usize = 10;
pub const STALE_AFTER_HOURS: i64 = 24;
pub const MAX_PRICE_JUMP_RATIO: Decimal = Decimal::TEN;
pub const PRICE_JUMP_RETRY_DELAY: std::time::Duration = std::time::Duration::from_secs(2);
pub const MAX_PREVIEW_DAYS: i64 = 30;

pub fn clip_untrusted(text: &str) -> &str {
    text.char_indices()
        .nth(MAX_UNTRUSTED_TEXT_CHARS)
        .map_or(text, |(end, _)| &text[..end])
}

const INVISIBLE_LETTERS: [char; 4] = ['\u{115F}', '\u{1160}', '\u{3164}', '\u{FFA0}'];

pub fn validate_asset_symbol(asset: &str) -> Result<(), AppError> {
    let has_ascii_letter = asset.bytes().any(|byte| byte.is_ascii_alphabetic());
    let well_formed = !asset.is_empty()
        && asset.len() <= MAX_ASSET_SYMBOL_BYTES
        && asset.chars().all(|character| {
            character.is_ascii_uppercase()
                || character.is_ascii_digit()
                || (!character.is_ascii()
                    && !has_ascii_letter
                    && character.is_alphabetic()
                    && !character.is_lowercase()
                    && !INVISIBLE_LETTERS.contains(&character))
        });
    if well_formed {
        Ok(())
    } else {
        Err(AppError::InvalidQuery(format!(
            "simbol aset {:?} harus 1-{MAX_ASSET_SYMBOL_BYTES} byte huruf besar, angka, \
             atau huruf satu aksara lain tanpa dicampur huruf latin",
            clip_untrusted(asset)
        )))
    }
}

pub fn is_exchange_symbol(asset: &str) -> bool {
    asset
        .bytes()
        .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
}

pub fn validate_coin_id(id: &str) -> Result<(), AppError> {
    let well_formed = !id.is_empty()
        && id.len() <= MAX_COIN_ID_BYTES
        && id.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-' || byte == b'_'
        });
    if well_formed {
        Ok(())
    } else {
        Err(AppError::InvalidQuery(format!(
            "id koin {:?} harus 1-{MAX_COIN_ID_BYTES} huruf kecil, angka, - atau _",
            clip_untrusted(id)
        )))
    }
}

pub fn validate_source_name(source: &str) -> Result<(), AppError> {
    let well_formed = !source.is_empty()
        && source.len() <= MAX_SOURCE_NAME_BYTES
        && source.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_' || byte == b'-'
        });
    if well_formed {
        Ok(())
    } else {
        Err(AppError::PriceSource {
            kind: PriceFailureKind::Rejected,
            detail: format!("nama sumber harga {:?} tidak sah", clip_untrusted(source)),
        })
    }
}

pub fn is_hour_aligned(timestamp: DateTime<Utc>) -> bool {
    timestamp.minute() == 0 && timestamp.second() == 0 && timestamp.nanosecond() == 0
}

pub fn hour_floor(timestamp: DateTime<Utc>) -> DateTime<Utc> {
    timestamp
        - Duration::minutes(i64::from(timestamp.minute()))
        - Duration::seconds(i64::from(timestamp.second()))
        - Duration::nanoseconds(i64::from(timestamp.nanosecond()))
}

pub fn day_start(day: NaiveDate) -> DateTime<Utc> {
    Utc.from_utc_datetime(&day.and_time(chrono::NaiveTime::MIN))
}

pub fn daily_close_hour(day: NaiveDate) -> DateTime<Utc> {
    day_start(day) + Duration::hours(i64::from(DAILY_CLOSE_HOUR))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HourRange {
    start: DateTime<Utc>,
    end: DateTime<Utc>,
}

impl HourRange {
    pub fn new(start: DateTime<Utc>, end: DateTime<Utc>) -> Result<Self, AppError> {
        if !is_hour_aligned(start) || !is_hour_aligned(end) {
            return Err(AppError::InvalidQuery(
                "rentang harga harus tepat di awal jam".to_string(),
            ));
        }
        if start >= end {
            return Err(AppError::InvalidQuery(
                "awal rentang harga harus sebelum akhirnya".to_string(),
            ));
        }
        Ok(Self { start, end })
    }

    pub fn start(self) -> DateTime<Utc> {
        self.start
    }

    pub fn end(self) -> DateTime<Utc> {
        self.end
    }

    pub fn contains(self, timestamp: DateTime<Utc>) -> bool {
        self.start <= timestamp && timestamp < self.end
    }

    pub fn hour_count(self) -> i64 {
        (self.end - self.start).num_hours()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HourlyClose {
    pub hour_start: DateTime<Utc>,
    pub close: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourcedCloses {
    pub source: String,
    pub closes: Vec<HourlyClose>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoinCandidate {
    pub id: String,
    pub symbol: String,
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PriceLookup {
    Found(SourcedCloses),
    NotListed,
    NeedsCoinId(Vec<CoinCandidate>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PriceFailureKind {
    RateLimited,
    Network,
    Status(u16),
    Malformed,
    Rejected,
    Store,
    Other,
}

impl PriceFailureKind {
    pub fn is_retryable(self) -> bool {
        match self {
            Self::RateLimited | Self::Network => true,
            Self::Status(status) => (500..600).contains(&status),
            Self::Malformed | Self::Rejected | Self::Store | Self::Other => false,
        }
    }
}

pub trait PriceSource: Send + Sync {
    fn hourly_closes(
        &self,
        asset: &str,
        coin_id: Option<&str>,
        range: HourRange,
    ) -> impl Future<Output = Result<PriceLookup, AppError>> + Send;
}

pub trait CoinDirectory: Send + Sync {
    fn coin_candidates(
        &self,
        asset: &str,
    ) -> impl Future<Output = Result<Vec<CoinCandidate>, AppError>> + Send;
}

#[derive(Debug, Clone)]
pub struct FallbackPriceSource<Primary, Fallback> {
    pub primary: Primary,
    pub fallback: Fallback,
}

impl<Primary: PriceSource, Fallback: PriceSource> PriceSource
    for FallbackPriceSource<Primary, Fallback>
{
    async fn hourly_closes(
        &self,
        asset: &str,
        coin_id: Option<&str>,
        range: HourRange,
    ) -> Result<PriceLookup, AppError> {
        if coin_id.is_some() || !is_exchange_symbol(asset) {
            return self.fallback.hourly_closes(asset, coin_id, range).await;
        }
        match self.primary.hourly_closes(asset, None, range).await? {
            PriceLookup::NotListed => self.fallback.hourly_closes(asset, coin_id, range).await,
            other => Ok(other),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PriceInterval {
    OneHour,
    FourHours,
    OneDay,
    OneWeek,
}

impl PriceInterval {
    pub fn duration(self) -> Duration {
        match self {
            Self::OneHour => Duration::hours(1),
            Self::FourHours => Duration::hours(4),
            Self::OneDay => Duration::days(1),
            Self::OneWeek => Duration::weeks(1),
        }
    }

    pub fn postgres_interval(self) -> &'static str {
        match self {
            Self::OneHour => "1 hour",
            Self::FourHours => "4 hours",
            Self::OneDay => "1 day",
            Self::OneWeek => "7 days",
        }
    }

    pub fn bucket_origin() -> DateTime<Utc> {
        DateTime::<Utc>::from_timestamp(978_307_200, 0).unwrap_or(DateTime::<Utc>::UNIX_EPOCH)
    }

    pub fn bucket_start(self, timestamp: DateTime<Utc>) -> DateTime<Utc> {
        let origin = Self::bucket_origin();
        let width = self.duration().num_seconds();
        let offset = (timestamp - origin).num_seconds();
        origin + Duration::seconds(offset.div_euclid(width) * width)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PricePoint {
    pub bucket_start: DateTime<Utc>,
    pub close: Decimal,
}

pub trait PriceStore: Send + Sync {
    fn last_stored_hour(
        &self,
        asset: &str,
    ) -> impl Future<Output = Result<Option<DateTime<Utc>>, AppError>> + Send;

    fn insert_closes(
        &self,
        asset: &str,
        source: &str,
        closes: &[HourlyClose],
    ) -> impl Future<Output = Result<u64, AppError>> + Send;

    fn latest_close(
        &self,
        asset: &str,
    ) -> impl Future<Output = Result<Option<HourlyClose>, AppError>> + Send;

    fn daily_closes(
        &self,
        asset: &str,
        first_day: NaiveDate,
        last_day: NaiveDate,
    ) -> impl Future<Output = Result<BTreeMap<NaiveDate, Decimal>, AppError>> + Send;

    fn price_series(
        &self,
        asset: &str,
        interval: PriceInterval,
        range: HourRange,
    ) -> impl Future<Output = Result<Vec<PricePoint>, AppError>> + Send;
}

#[derive(Clone, PartialEq, Eq)]
pub struct Settings {
    pub risk_free_rate: Decimal,
    pub benchmark_asset: String,
    pub target_allocation: BTreeMap<String, Decimal>,
    pub backup_target: Option<String>,
    pub backup_interval_hours: Option<u32>,
    pub coin_ids: BTreeMap<String, String>,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            risk_free_rate: Decimal::ZERO,
            benchmark_asset: DEFAULT_BENCHMARK_ASSET.to_string(),
            target_allocation: BTreeMap::new(),
            backup_target: None,
            backup_interval_hours: None,
            coin_ids: BTreeMap::new(),
        }
    }
}

impl std::fmt::Debug for Settings {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Settings")
            .field("risk_free_rate", &self.risk_free_rate)
            .field("benchmark_asset", &self.benchmark_asset)
            .field("target_count", &self.target_allocation.len())
            .field("backup_target", &self.backup_target)
            .field("backup_interval_hours", &self.backup_interval_hours)
            .field("coin_id_count", &self.coin_ids.len())
            .finish()
    }
}

pub fn validate_target_allocation(targets: &BTreeMap<String, Decimal>) -> Result<(), AppError> {
    let invalid = |reason: String| Err(AppError::InvalidSettings(reason));
    if targets.len() > MAX_TARGET_ALLOCATION_ENTRIES {
        return invalid(format!(
            "target alokasi maksimal {MAX_TARGET_ALLOCATION_ENTRIES} aset"
        ));
    }
    let mut target_total = Decimal::ZERO;
    for (asset, weight) in targets {
        validate_asset_symbol(asset).or_else(|error| invalid(error.to_string()))?;
        if *weight < Decimal::ZERO || *weight > Decimal::ONE {
            return invalid(format!("target {asset} harus di antara 0 dan 1"));
        }
        target_total += *weight;
    }
    if target_total > Decimal::ONE {
        return invalid(format!("total target alokasi {target_total} melebihi 1"));
    }
    Ok(())
}

impl Settings {
    pub fn validate(&self) -> Result<(), AppError> {
        let invalid = |reason: String| Err(AppError::InvalidSettings(reason));
        if self.risk_free_rate < Decimal::NEGATIVE_ONE || self.risk_free_rate > Decimal::ONE {
            return invalid("risk-free rate harus di antara -1 dan 1".to_string());
        }
        if self.risk_free_rate != self.risk_free_rate.round_dp(SETTINGS_RATE_DECIMAL_PLACES) {
            return invalid(format!(
                "risk-free rate maksimal {SETTINGS_RATE_DECIMAL_PLACES} desimal"
            ));
        }
        validate_asset_symbol(&self.benchmark_asset).or_else(|error| invalid(error.to_string()))?;
        if self.benchmark_asset == USD_CASH_ASSET {
            return invalid("benchmark tidak boleh USDT".to_string());
        }
        validate_target_allocation(&self.target_allocation)?;
        if let Some(target) = &self.backup_target {
            if target.trim().is_empty() || target.len() > MAX_BACKUP_TARGET_BYTES {
                return invalid(format!(
                    "tujuan backup harus 1-{MAX_BACKUP_TARGET_BYTES} byte"
                ));
            }
        }
        if self
            .backup_interval_hours
            .is_some_and(|hours| hours == 0 || hours > MAX_BACKUP_INTERVAL_HOURS)
        {
            return invalid(format!(
                "interval backup harus 1-{MAX_BACKUP_INTERVAL_HOURS} jam"
            ));
        }
        if self.coin_ids.len() > MAX_COIN_ID_ENTRIES {
            return invalid(format!("id koin maksimal {MAX_COIN_ID_ENTRIES} aset"));
        }
        for (asset, coin_id) in &self.coin_ids {
            validate_asset_symbol(asset).or_else(|error| invalid(error.to_string()))?;
            if asset == USD_CASH_ASSET {
                return invalid("USDT tidak butuh id koin".to_string());
            }
            validate_coin_id(coin_id).or_else(|error| invalid(error.to_string()))?;
        }
        Ok(())
    }
}

pub trait SettingsStore: Send + Sync {
    fn load_settings(&self) -> impl Future<Output = Result<Settings, AppError>> + Send;

    fn save_settings(
        &self,
        settings: &Settings,
    ) -> impl Future<Output = Result<(), AppError>> + Send;
}
