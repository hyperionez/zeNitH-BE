use std::str::FromStr;

use chrono::{DateTime, Duration, Utc};
use ledger_app::{
    clip_untrusted, is_exchange_symbol, AppError, HourRange, HourlyClose, PriceLookup, PriceSource,
    SourcedCloses, USD_CASH_ASSET,
};
use reqwest::header::HeaderMap;
use reqwest::StatusCode;
use rust_decimal::Decimal;
use serde::Deserialize;

use crate::http::{
    json_error, price_source_error, validate_asset, HttpLimits, PoliteClient, PriceFetchError,
};

pub const BINANCE_SOURCE: &str = "binance";
pub const BINANCE_PUBLIC_URL: &str = "https://api.binance.com";
pub const KLINES_PAGE_LIMIT: usize = 1000;
pub const LISTING_PROBE_MAX_BODY_BYTES: usize = 4096;

const HOUR_MILLISECONDS: i64 = 3_600_000;
const INVALID_SYMBOL_CODE: i64 = -1121;

type RawKline = (
    i64,
    String,
    String,
    String,
    String,
    String,
    i64,
    String,
    u64,
    String,
    String,
    String,
);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BinanceError {
    code: i64,
    #[serde(rename = "msg")]
    _message: String,
}

pub fn binance_pair(asset: &str) -> Result<String, PriceFetchError> {
    validate_asset(asset)?;
    if asset == USD_CASH_ASSET || !is_exchange_symbol(asset) {
        return Err(PriceFetchError::InvalidAsset(asset.to_string()));
    }
    Ok(format!("{asset}{USD_CASH_ASSET}"))
}

fn malformed(reason: impl Into<String>) -> PriceFetchError {
    PriceFetchError::Malformed(reason.into())
}

fn positive_price(text: &str) -> Result<Decimal, PriceFetchError> {
    let shown = clip_untrusted(text);
    let price =
        Decimal::from_str(text).map_err(|_| malformed(format!("harga {shown:?} bukan desimal")))?;
    if price <= Decimal::ZERO {
        return Err(malformed(format!("harga {shown:?} tidak positif")));
    }
    Ok(price)
}

pub fn parse_klines(body: &[u8]) -> Result<Vec<HourlyClose>, PriceFetchError> {
    let rows: Vec<RawKline> =
        serde_json::from_slice(body).map_err(|error| malformed(json_error(&error)))?;
    let mut previous: Option<i64> = None;
    rows.into_iter()
        .map(|(open_time, _, _, _, close, _, close_time, ..)| {
            if open_time % HOUR_MILLISECONDS != 0
                || open_time.checked_add(HOUR_MILLISECONDS - 1) != Some(close_time)
            {
                return Err(malformed(format!("kline {open_time} bukan satu jam penuh")));
            }
            if previous.is_some_and(|previous| previous >= open_time) {
                return Err(malformed(format!(
                    "kline {open_time} duplikat atau tidak berurutan"
                )));
            }
            previous = Some(open_time);
            let hour_start = DateTime::<Utc>::from_timestamp_millis(open_time)
                .ok_or_else(|| malformed(format!("waktu {open_time} di luar jangkauan")))?;
            Ok(HourlyClose {
                hour_start,
                close: positive_price(&close)?,
            })
        })
        .collect()
}

fn is_invalid_symbol(body: &[u8]) -> bool {
    serde_json::from_slice::<BinanceError>(body)
        .is_ok_and(|error| error.code == INVALID_SYMBOL_CODE)
}

#[derive(Debug)]
pub struct BinanceClient {
    http: PoliteClient,
}

impl BinanceClient {
    pub fn public() -> Result<Self, PriceFetchError> {
        Self::new(BINANCE_PUBLIC_URL, HttpLimits::binance())
    }

    pub fn new(base_url: &str, limits: HttpLimits) -> Result<Self, PriceFetchError> {
        Ok(Self {
            http: PoliteClient::new(base_url, limits)?,
        })
    }

    pub async fn fetch_hourly_closes(
        &self,
        asset: &str,
        range: HourRange,
    ) -> Result<Option<Vec<HourlyClose>>, PriceFetchError> {
        validate_asset(asset)?;
        if !is_exchange_symbol(asset) {
            return Ok(None);
        }
        let pair = binance_pair(asset)?;
        let last_open = range.end() - Duration::milliseconds(1);
        let mut cursor = range.start();
        let mut closes = Vec::new();
        while cursor < range.end() {
            let url = self.http.url(
                "/api/v3/klines",
                &[
                    ("symbol", pair.clone()),
                    ("interval", "1h".to_string()),
                    ("startTime", cursor.timestamp_millis().to_string()),
                    ("endTime", last_open.timestamp_millis().to_string()),
                    ("limit", KLINES_PAGE_LIMIT.to_string()),
                ],
            );
            let fetched = self.http.get(url, HeaderMap::new()).await?;
            if fetched.status == StatusCode::BAD_REQUEST && is_invalid_symbol(&fetched.body) {
                return Ok(None);
            }
            if !fetched.status.is_success() {
                return Err(PriceFetchError::Status {
                    status: fetched.status.as_u16(),
                });
            }
            let page = parse_klines(&fetched.body)?;
            if page.len() > KLINES_PAGE_LIMIT {
                return Err(malformed("halaman kline melebihi batas"));
            }
            if let Some(outside) = page
                .iter()
                .find(|close| close.hour_start < cursor || !range.contains(close.hour_start))
            {
                return Err(malformed(format!(
                    "kline {} di luar rentang yang diminta",
                    outside.hour_start
                )));
            }
            let full_page = page.len() == KLINES_PAGE_LIMIT;
            if let Some(last) = page.last() {
                cursor = last.hour_start + Duration::hours(1);
            }
            closes.extend(page);
            if !full_page {
                break;
            }
        }
        if closes.is_empty() && !self.has_kline_since(&pair, range.start()).await? {
            return Ok(None);
        }
        Ok(Some(closes))
    }

    async fn has_kline_since(
        &self,
        pair: &str,
        since: DateTime<Utc>,
    ) -> Result<bool, PriceFetchError> {
        let url = self.http.url(
            "/api/v3/klines",
            &[
                ("symbol", pair.to_string()),
                ("interval", "1h".to_string()),
                ("limit", "1".to_string()),
            ],
        );
        let fetched = self
            .http
            .get_capped(url, HeaderMap::new(), LISTING_PROBE_MAX_BODY_BYTES)
            .await?;
        if fetched.status == StatusCode::BAD_REQUEST && is_invalid_symbol(&fetched.body) {
            return Ok(false);
        }
        if !fetched.status.is_success() {
            return Err(PriceFetchError::Status {
                status: fetched.status.as_u16(),
            });
        }
        let page = parse_klines(&fetched.body)?;
        if page.len() > 1 {
            return Err(malformed("probe kline melebihi satu baris"));
        }
        Ok(page.last().is_some_and(|latest| latest.hour_start >= since))
    }
}

impl PriceSource for BinanceClient {
    async fn hourly_closes(
        &self,
        asset: &str,
        _coin_id: Option<&str>,
        range: HourRange,
    ) -> Result<PriceLookup, AppError> {
        self.fetch_hourly_closes(asset, range)
            .await
            .map(|closes| {
                closes.map_or(PriceLookup::NotListed, |closes| {
                    PriceLookup::Found(SourcedCloses {
                        source: BINANCE_SOURCE.to_string(),
                        closes,
                    })
                })
            })
            .map_err(|error| price_source_error(BINANCE_SOURCE, &error))
    }
}
