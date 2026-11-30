use std::str::FromStr;

use chrono::{DateTime, Duration, Utc};
use ledger_app::{
    clip_untrusted, AppError, CategorySource, CoinCandidate, CoinDirectory, HourRange, HourlyClose,
    PriceLookup, PriceSource, SourcedCloses, MAX_COIN_CANDIDATES,
};
use reqwest::header::{HeaderMap, HeaderValue};
use reqwest::StatusCode;
use rust_decimal::Decimal;
use secrecy::{ExposeSecret, SecretString};
use serde::de::IgnoredAny;
use serde::Deserialize;
use serde_json::Number;
use tokio::sync::OnceCell;

use crate::http::{
    json_error, price_source_error, validate_asset, validate_coin_id, HttpLimits, PoliteClient,
    PriceFetchError,
};

pub const COINGECKO_SOURCE: &str = "coingecko";
pub const COINGECKO_PUBLIC_URL: &str = "https://api.coingecko.com/api/v3";
pub const DEMO_API_KEY_HEADER: &str = "x-cg-demo-api-key";
pub const MAX_CHUNK_DAYS: i64 = 90;
pub const CLOSE_TOLERANCE_MINUTES: i64 = 10;
pub const MAX_COIN_CATEGORIES: usize = 64;
pub const COIN_DETAIL_MAX_BODY_BYTES: usize = 1024 * 1024;
const LEAN_COIN_DETAIL_QUERY: [&str; 6] = [
    "localization",
    "tickers",
    "market_data",
    "community_data",
    "developer_data",
    "sparkline",
];

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CoinListing {
    pub id: String,
    pub symbol: String,
    pub name: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MarketChart {
    prices: Vec<(Number, Number)>,
    #[serde(rename = "market_caps")]
    _market_caps: IgnoredAny,
    #[serde(rename = "total_volumes")]
    _total_volumes: IgnoredAny,
}

fn malformed(reason: impl Into<String>) -> PriceFetchError {
    PriceFetchError::Malformed(reason.into())
}

pub fn parse_coins_list(body: &[u8]) -> Result<Vec<CoinListing>, PriceFetchError> {
    serde_json::from_slice(body).map_err(|error| malformed(json_error(&error)))
}

#[derive(Deserialize)]
struct CoinDetail {
    categories: Vec<Option<String>>,
}

pub fn parse_coin_categories(body: &[u8]) -> Result<Vec<String>, PriceFetchError> {
    let detail: CoinDetail =
        serde_json::from_slice(body).map_err(|error| malformed(json_error(&error)))?;
    Ok(detail
        .categories
        .into_iter()
        .flatten()
        .take(MAX_COIN_CATEGORIES)
        .map(|name| clip_untrusted(&name).to_string())
        .collect())
}

pub fn matching_candidates(listings: &[CoinListing], asset: &str) -> Vec<CoinCandidate> {
    let mut matches: Vec<&CoinListing> = listings
        .iter()
        .filter(|listing| listing.symbol.eq_ignore_ascii_case(asset))
        .filter(|listing| ledger_app::validate_coin_id(&listing.id).is_ok())
        .collect();
    matches.sort_by(|left, right| left.id.cmp(&right.id));
    matches
        .into_iter()
        .take(MAX_COIN_CANDIDATES)
        .map(|listing| CoinCandidate {
            id: listing.id.clone(),
            symbol: clip_untrusted(&listing.symbol).to_string(),
            name: clip_untrusted(&listing.name).to_string(),
        })
        .collect()
}

pub fn parse_market_chart(body: &[u8]) -> Result<Vec<(DateTime<Utc>, Decimal)>, PriceFetchError> {
    let chart: MarketChart =
        serde_json::from_slice(body).map_err(|error| malformed(json_error(&error)))?;
    let mut previous: Option<i64> = None;
    chart
        .prices
        .into_iter()
        .map(|(timestamp, price)| {
            let milliseconds = timestamp.as_i64().ok_or_else(|| {
                malformed(format!(
                    "waktu {} bukan bilangan bulat",
                    clip_untrusted(&timestamp.to_string())
                ))
            })?;
            if previous.is_some_and(|previous| previous >= milliseconds) {
                return Err(malformed(format!(
                    "titik {milliseconds} duplikat atau tidak berurutan"
                )));
            }
            previous = Some(milliseconds);
            let observed_at = DateTime::<Utc>::from_timestamp_millis(milliseconds)
                .ok_or_else(|| malformed(format!("waktu {milliseconds} di luar jangkauan")))?;
            let text = price.to_string();
            let shown = clip_untrusted(&text);
            let price = Decimal::from_str(&text)
                .or_else(|_| Decimal::from_scientific(&text))
                .map_err(|_| malformed(format!("harga {shown} di luar jangkauan desimal")))?;
            if price <= Decimal::ZERO {
                return Err(malformed(format!("harga {shown} tidak positif")));
            }
            Ok((observed_at, price))
        })
        .collect()
}

pub fn hourly_closes_from_points(
    points: &[(DateTime<Utc>, Decimal)],
    range: HourRange,
) -> Vec<HourlyClose> {
    let tolerance = Duration::minutes(CLOSE_TOLERANCE_MINUTES);
    (0..range.hour_count())
        .filter_map(|offset| {
            let hour_start = range.start() + Duration::hours(offset);
            let close_at = hour_start + Duration::hours(1);
            let first =
                points.partition_point(|(observed_at, _)| *observed_at < close_at - tolerance);
            points[first..]
                .iter()
                .take_while(|(observed_at, _)| *observed_at <= close_at + tolerance)
                .min_by_key(|(observed_at, _)| ((*observed_at - close_at).abs(), *observed_at))
                .map(|(_, close)| HourlyClose {
                    hour_start,
                    close: *close,
                })
        })
        .collect()
}

pub struct CoinGeckoClient {
    http: PoliteClient,
    api_key: Option<SecretString>,
    listings: OnceCell<Vec<CoinListing>>,
}

impl std::fmt::Debug for CoinGeckoClient {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CoinGeckoClient")
            .field("http", &self.http)
            .field("api_key", &self.api_key.as_ref().map(|_| "[REDACTED]"))
            .finish_non_exhaustive()
    }
}

impl CoinGeckoClient {
    pub fn public(api_key: Option<SecretString>) -> Result<Self, PriceFetchError> {
        Self::new(COINGECKO_PUBLIC_URL, HttpLimits::coingecko(), api_key)
    }

    pub fn new(
        base_url: &str,
        limits: HttpLimits,
        api_key: Option<SecretString>,
    ) -> Result<Self, PriceFetchError> {
        Ok(Self {
            http: PoliteClient::new(base_url, limits)?,
            api_key,
            listings: OnceCell::new(),
        })
    }

    fn headers(&self) -> Result<HeaderMap, PriceFetchError> {
        let mut headers = HeaderMap::new();
        if let Some(api_key) = &self.api_key {
            let mut value = HeaderValue::from_str(api_key.expose_secret()).map_err(|_| {
                PriceFetchError::Client("kunci API berisi karakter tidak sah".to_string())
            })?;
            value.set_sensitive(true);
            headers.insert(DEMO_API_KEY_HEADER, value);
        }
        Ok(headers)
    }

    async fn listings(&self) -> Result<&[CoinListing], PriceFetchError> {
        self.listings
            .get_or_try_init(|| async {
                let fetched = self
                    .http
                    .get(self.http.url("/coins/list", &[]), self.headers()?)
                    .await?;
                if !fetched.status.is_success() {
                    return Err(PriceFetchError::Status {
                        status: fetched.status.as_u16(),
                    });
                }
                parse_coins_list(&fetched.body)
            })
            .await
            .map(Vec::as_slice)
    }

    pub async fn coin_candidates(
        &self,
        asset: &str,
    ) -> Result<Vec<CoinCandidate>, PriceFetchError> {
        validate_asset(asset)?;
        Ok(matching_candidates(self.listings().await?, asset))
    }

    pub async fn fetch_coin_categories(&self, id: &str) -> Result<Vec<String>, PriceFetchError> {
        validate_coin_id(id)?;
        let query: Vec<(&str, String)> = LEAN_COIN_DETAIL_QUERY
            .iter()
            .map(|flag| (*flag, "false".to_string()))
            .collect();
        let fetched = self
            .http
            .get_capped(
                self.http.url(&format!("/coins/{id}"), &query),
                self.headers()?,
                COIN_DETAIL_MAX_BODY_BYTES,
            )
            .await?;
        if !fetched.status.is_success() {
            return Err(PriceFetchError::Status {
                status: fetched.status.as_u16(),
            });
        }
        parse_coin_categories(&fetched.body)
    }

    pub async fn fetch_hourly_closes(
        &self,
        id: &str,
        range: HourRange,
    ) -> Result<Option<Vec<HourlyClose>>, PriceFetchError> {
        validate_coin_id(id)?;
        let tolerance = Duration::minutes(CLOSE_TOLERANCE_MINUTES);
        let mut closes = Vec::new();
        let mut chunk_start = range.start();
        while chunk_start < range.end() {
            let chunk_end = (chunk_start + Duration::days(MAX_CHUNK_DAYS)).min(range.end());
            let chunk = HourRange::new(chunk_start, chunk_end)
                .map_err(|error| malformed(error.to_string()))?;
            let from = chunk_start + Duration::hours(1) - tolerance;
            let to = chunk_end + tolerance;
            let url = self.http.url(
                &format!("/coins/{id}/market_chart/range"),
                &[
                    ("vs_currency", "usd".to_string()),
                    ("from", from.timestamp().to_string()),
                    ("to", to.timestamp().to_string()),
                ],
            );
            let fetched = match self.http.get(url, self.headers()?).await {
                Err(PriceFetchError::RateLimited { .. }) if !closes.is_empty() => {
                    return Ok(Some(closes));
                }
                fetched => fetched?,
            };
            if fetched.status == StatusCode::NOT_FOUND {
                return Ok(None);
            }
            if !fetched.status.is_success() {
                return Err(PriceFetchError::Status {
                    status: fetched.status.as_u16(),
                });
            }
            let points = parse_market_chart(&fetched.body)?;
            closes.extend(hourly_closes_from_points(&points, chunk));
            chunk_start = chunk_end;
        }
        Ok(Some(closes))
    }
}

impl PriceSource for CoinGeckoClient {
    async fn hourly_closes(
        &self,
        asset: &str,
        coin_id: Option<&str>,
        range: HourRange,
    ) -> Result<PriceLookup, AppError> {
        let lookup = match coin_id {
            None => self
                .coin_candidates(asset)
                .await
                .map(PriceLookup::NeedsCoinId),
            Some(id) => self.fetch_hourly_closes(id, range).await.map(|closes| {
                closes.map_or(PriceLookup::NotListed, |closes| {
                    PriceLookup::Found(SourcedCloses {
                        source: COINGECKO_SOURCE.to_string(),
                        closes,
                    })
                })
            }),
        };
        lookup.map_err(|error| price_source_error(COINGECKO_SOURCE, &error))
    }
}

impl CoinDirectory for CoinGeckoClient {
    async fn coin_candidates(&self, asset: &str) -> Result<Vec<CoinCandidate>, AppError> {
        CoinGeckoClient::coin_candidates(self, asset)
            .await
            .map_err(|error| price_source_error(COINGECKO_SOURCE, &error))
    }
}

impl CategorySource for CoinGeckoClient {
    async fn coin_categories(&self, coin_id: &str) -> Result<Vec<String>, AppError> {
        self.fetch_coin_categories(coin_id)
            .await
            .map_err(|error| price_source_error(COINGECKO_SOURCE, &error))
    }
}
