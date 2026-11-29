use std::time::Duration;

use ledger_app::{AppError, PriceFailureKind};
use reqwest::header::{HeaderMap, RETRY_AFTER};
use reqwest::{redirect, Client, StatusCode, Url};
use thiserror::Error;
use tokio::sync::Mutex;
use tokio::time::Instant;

#[derive(Error, Debug, Clone, PartialEq, Eq)]
pub enum PriceFetchError {
    #[error("alamat dasar tidak aman atau tidak sah: {0}")]
    InsecureBaseUrl(String),

    #[error("simbol aset tidak sah: {0:?}")]
    InvalidAsset(String),

    #[error("id koin tidak sah: {0:?}")]
    InvalidCoinId(String),

    #[error("klien HTTP gagal dibuat: {0}")]
    Client(String),

    #[error("permintaan gagal: {0}")]
    Transport(String),

    #[error("batas waktu permintaan habis")]
    Timeout,

    #[error("dibatasi laju oleh sumber, coba lagi setelah {retry_after:?}")]
    RateLimited { retry_after: Duration },

    #[error("status HTTP {status}")]
    Status { status: u16 },

    #[error("respons melebihi {limit} byte")]
    TooLarge { limit: usize },

    #[error("respons tidak sah: {0}")]
    Malformed(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HttpLimits {
    pub timeout: Duration,
    pub max_body_bytes: usize,
    pub min_request_interval: Duration,
    pub default_cooldown: Duration,
    pub max_cooldown: Duration,
}

impl HttpLimits {
    pub const fn binance() -> Self {
        Self {
            timeout: Duration::from_secs(20),
            max_body_bytes: 1024 * 1024,
            min_request_interval: Duration::from_millis(250),
            default_cooldown: Duration::from_secs(60),
            max_cooldown: Duration::from_secs(3600),
        }
    }

    pub const fn coingecko() -> Self {
        Self {
            timeout: Duration::from_secs(30),
            max_body_bytes: 16 * 1024 * 1024,
            min_request_interval: Duration::from_millis(2500),
            default_cooldown: Duration::from_secs(60),
            max_cooldown: Duration::from_secs(3600),
        }
    }
}

pub(crate) struct Fetched {
    pub status: StatusCode,
    pub body: Vec<u8>,
}

#[derive(Debug)]
pub(crate) struct PoliteClient {
    client: Client,
    base_url: Url,
    limits: HttpLimits,
    next_slot: Mutex<Instant>,
    cooldown_until: Mutex<Option<Instant>>,
}

fn is_loopback(url: &Url) -> bool {
    matches!(
        url.host_str(),
        Some("127.0.0.1") | Some("localhost") | Some("[::1]")
    )
}

impl PoliteClient {
    pub fn new(base_url: &str, limits: HttpLimits) -> Result<Self, PriceFetchError> {
        let base_url = Url::parse(base_url.trim_end_matches('/'))
            .map_err(|error| PriceFetchError::InsecureBaseUrl(error.to_string()))?;
        let secure =
            base_url.scheme() == "https" || (base_url.scheme() == "http" && is_loopback(&base_url));
        if !base_url.username().is_empty() || base_url.password().is_some() {
            return Err(PriceFetchError::InsecureBaseUrl(
                "alamat dasar tidak boleh berisi kredensial".to_string(),
            ));
        }
        if !secure || base_url.query().is_some() {
            return Err(PriceFetchError::InsecureBaseUrl(base_url.to_string()));
        }
        let _ = rustls::crypto::ring::default_provider().install_default();
        let client = Client::builder()
            .user_agent(concat!("zenith-ledger/", env!("CARGO_PKG_VERSION")))
            .timeout(limits.timeout)
            .connect_timeout(limits.timeout)
            .redirect(redirect::Policy::none())
            .build()
            .map_err(|error| PriceFetchError::Client(error.without_url().to_string()))?;
        Ok(Self {
            client,
            base_url,
            limits,
            next_slot: Mutex::new(Instant::now()),
            cooldown_until: Mutex::new(None),
        })
    }

    pub fn url(&self, path: &str, query: &[(&str, String)]) -> Url {
        let mut url = self.base_url.clone();
        url.set_path(&format!(
            "{}{path}",
            self.base_url.path().trim_end_matches('/')
        ));
        if !query.is_empty() {
            url.query_pairs_mut()
                .extend_pairs(query.iter().map(|(key, value)| (*key, value.as_str())));
        }
        url
    }

    async fn check_cooldown(&self) -> Result<(), PriceFetchError> {
        if let Some(until) = *self.cooldown_until.lock().await {
            let now = Instant::now();
            if now < until {
                return Err(PriceFetchError::RateLimited {
                    retry_after: until - now,
                });
            }
        }
        Ok(())
    }

    async fn wait_politely(&self) -> Result<(), PriceFetchError> {
        self.check_cooldown().await?;
        let mut next_slot = self.next_slot.lock().await;
        tokio::time::sleep_until(*next_slot).await;
        self.check_cooldown().await?;
        *next_slot = Instant::now() + self.limits.min_request_interval;
        Ok(())
    }

    fn retry_after(&self, headers: &HeaderMap) -> Duration {
        headers
            .get(RETRY_AFTER)
            .and_then(|value| value.to_str().ok())
            .and_then(|text| text.trim().parse::<u64>().ok())
            .map_or(self.limits.default_cooldown, Duration::from_secs)
            .min(self.limits.max_cooldown)
    }

    pub async fn get(&self, url: Url, headers: HeaderMap) -> Result<Fetched, PriceFetchError> {
        self.get_capped(url, headers, self.limits.max_body_bytes)
            .await
    }

    pub async fn get_capped(
        &self,
        url: Url,
        headers: HeaderMap,
        max_body_bytes: usize,
    ) -> Result<Fetched, PriceFetchError> {
        self.wait_politely().await?;
        let mut response = self
            .client
            .get(url)
            .headers(headers)
            .send()
            .await
            .map_err(transport_error)?;
        let status = response.status();
        if status == StatusCode::TOO_MANY_REQUESTS || status.as_u16() == 418 {
            let retry_after = self.retry_after(response.headers());
            *self.cooldown_until.lock().await = Some(Instant::now() + retry_after);
            return Err(PriceFetchError::RateLimited { retry_after });
        }
        let limit = max_body_bytes.min(self.limits.max_body_bytes);
        if response
            .content_length()
            .is_some_and(|length| length > u64::try_from(limit).unwrap_or(u64::MAX))
        {
            return Err(PriceFetchError::TooLarge { limit });
        }
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(transport_error)? {
            if body.len() + chunk.len() > limit {
                return Err(PriceFetchError::TooLarge { limit });
            }
            body.extend_from_slice(&chunk);
        }
        Ok(Fetched { status, body })
    }
}

fn transport_error(error: reqwest::Error) -> PriceFetchError {
    if error.is_timeout() {
        PriceFetchError::Timeout
    } else {
        PriceFetchError::Transport(error.without_url().to_string())
    }
}

pub(crate) fn json_error(error: &serde_json::Error) -> String {
    ledger_app::clip_untrusted(&error.to_string()).to_string()
}

pub(crate) fn validate_asset(asset: &str) -> Result<(), PriceFetchError> {
    ledger_app::validate_asset_symbol(asset)
        .map_err(|_| PriceFetchError::InvalidAsset(ledger_app::clip_untrusted(asset).to_string()))
}

pub(crate) fn validate_coin_id(coin_id: &str) -> Result<(), PriceFetchError> {
    ledger_app::validate_coin_id(coin_id).map_err(|_| {
        PriceFetchError::InvalidCoinId(ledger_app::clip_untrusted(coin_id).to_string())
    })
}

pub(crate) fn price_source_error(source: &str, error: &PriceFetchError) -> AppError {
    let kind = match error {
        PriceFetchError::RateLimited { .. } => PriceFailureKind::RateLimited,
        PriceFetchError::Transport(_) | PriceFetchError::Timeout => PriceFailureKind::Network,
        PriceFetchError::Status { status } => PriceFailureKind::Status(*status),
        PriceFetchError::TooLarge { .. } | PriceFetchError::Malformed(_) => {
            PriceFailureKind::Malformed
        }
        PriceFetchError::InsecureBaseUrl(_)
        | PriceFetchError::InvalidAsset(_)
        | PriceFetchError::InvalidCoinId(_)
        | PriceFetchError::Client(_) => PriceFailureKind::Other,
    };
    AppError::PriceSource {
        kind,
        detail: format!("{source}: {error}"),
    }
}
