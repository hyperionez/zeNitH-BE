use std::collections::BTreeMap;
use std::future::Future;

use chrono::{DateTime, Duration, NaiveDate, TimeZone, Timelike, Utc};
use rust_decimal::Decimal;

use crate::AppError;

pub const USD_CASH_ASSET: &str = "USDT";
pub const DEFAULT_BENCHMARK_ASSET: &str = "BTC";
pub const BACKFILL_DAYS: i64 = 365;
pub const MAX_CONCURRENT_PRICE_FETCHES: usize = 4;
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

pub fn clip_untrusted(text: &str) -> &str {
    text.char_indices()
        .nth(MAX_UNTRUSTED_TEXT_CHARS)
        .map_or(text, |(end, _)| &text[..end])
}

pub fn validate_asset_symbol(asset: &str) -> Result<(), AppError> {
    let well_formed = !asset.is_empty()
        && asset.len() <= MAX_ASSET_SYMBOL_BYTES
        && asset
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit());
    if well_formed {
        Ok(())
    } else {
        Err(AppError::InvalidQuery(format!(
            "simbol aset {asset:?} harus 1-{MAX_ASSET_SYMBOL_BYTES} huruf besar atau angka"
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
        Err(AppError::PriceSource(format!(
            "nama sumber harga {source:?} tidak sah"
        )))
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

pub trait PriceSource: Send + Sync {
    fn hourly_closes(
        &self,
        asset: &str,
        range: HourRange,
    ) -> impl Future<Output = Result<Option<SourcedCloses>, AppError>> + Send;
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
        range: HourRange,
    ) -> Result<Option<SourcedCloses>, AppError> {
        match self.primary.hourly_closes(asset, range).await? {
            Some(sourced) => Ok(Some(sourced)),
            None => self.fallback.hourly_closes(asset, range).await,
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Settings {
    pub risk_free_rate: Decimal,
    pub benchmark_asset: String,
    pub target_allocation: BTreeMap<String, Decimal>,
    pub backup_target: Option<String>,
    pub backup_interval_hours: Option<u32>,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            risk_free_rate: Decimal::ZERO,
            benchmark_asset: DEFAULT_BENCHMARK_ASSET.to_string(),
            target_allocation: BTreeMap::new(),
            backup_target: None,
            backup_interval_hours: None,
        }
    }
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
        if self.target_allocation.len() > MAX_TARGET_ALLOCATION_ENTRIES {
            return invalid(format!(
                "target alokasi maksimal {MAX_TARGET_ALLOCATION_ENTRIES} aset"
            ));
        }
        let mut target_total = Decimal::ZERO;
        for (asset, weight) in &self.target_allocation {
            validate_asset_symbol(asset).or_else(|error| invalid(error.to_string()))?;
            if *weight < Decimal::ZERO || *weight > Decimal::ONE {
                return invalid(format!("target {asset} harus di antara 0 dan 1"));
            }
            target_total += *weight;
        }
        if target_total > Decimal::ONE {
            return invalid(format!("total target alokasi {target_total} melebihi 1"));
        }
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
