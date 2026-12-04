use std::time::Duration;

use ledger_app::{LlmClient, LlmClientError, LlmErrorKind, LlmRequest, LlmResponse};
use reqwest::header::{HeaderValue, CONTENT_TYPE, RETRY_AFTER};
use reqwest::{redirect, Client, Response, StatusCode, Url};
use secrecy::{ExposeSecret, SecretString};
use thiserror::Error;
use tokio::sync::Mutex;
use tokio::time::Instant;

use crate::protocol::{
    is_daily_quota, parse_response, request_body, retry_delay, status_error, validate_model_name,
};

pub const DEFAULT_GEMINI_MODEL: &str = "gemini-4-hydrogen";
pub const DEFAULT_GEMINI_FAST_MODEL: &str = "gemini-3.5-flash-lite";
pub const DEFAULT_GEMINI_BASE_URL: &str = "https://generativelanguage.googleapis.com";
pub const MAX_RESPONSE_BYTES: usize = 2 * 1024 * 1024;
pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
pub const QUOTA_COOLDOWN: Duration = Duration::from_secs(5 * 60);
pub const DEFAULT_RATE_LIMIT_COOLDOWN: Duration = Duration::from_secs(10);

const API_KEY_HEADER: &str = "x-goog-api-key";

#[derive(Error, Debug, Clone, PartialEq, Eq)]
pub enum GeminiClientError {
    #[error("alamat dasar Gemini tidak aman atau tidak sah: {0}")]
    InsecureBaseUrl(String),

    #[error("klien HTTP Gemini gagal dibuat: {0}")]
    Client(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CooldownKind {
    RateLimited,
    QuotaExhausted,
}

#[derive(Debug)]
pub struct GeminiClient {
    client: Client,
    base_url: Url,
    api_key: SecretString,
    cooldown_until: Mutex<Option<(Instant, CooldownKind)>>,
}

fn is_loopback(url: &Url) -> bool {
    matches!(
        url.host_str(),
        Some("127.0.0.1") | Some("localhost") | Some("[::1]")
    )
}

fn insecure(detail: &str) -> GeminiClientError {
    GeminiClientError::InsecureBaseUrl(detail.to_string())
}

fn network_error(error: reqwest::Error) -> LlmClientError {
    let error = error.without_url();
    let detail = if error.is_timeout() {
        "permintaan ke Gemini melewati batas waktu"
    } else {
        "Gemini tidak dapat dihubungi"
    };
    LlmClientError::new(LlmErrorKind::Network, detail)
}

fn too_large() -> LlmClientError {
    LlmClientError::new(
        LlmErrorKind::Malformed,
        format!("respons Gemini melebihi {MAX_RESPONSE_BYTES} byte"),
    )
}

async fn read_capped(mut response: Response) -> Result<Vec<u8>, LlmClientError> {
    let limit = u64::try_from(MAX_RESPONSE_BYTES).unwrap_or(u64::MAX);
    if response
        .content_length()
        .is_some_and(|length| length > limit)
    {
        return Err(too_large());
    }
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(network_error)? {
        if body.len() + chunk.len() > MAX_RESPONSE_BYTES {
            return Err(too_large());
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

impl GeminiClient {
    pub fn new(base_url: &str, api_key: SecretString) -> Result<Self, GeminiClientError> {
        let base_url = Url::parse(base_url.trim_end_matches('/'))
            .map_err(|_| insecure("alamat tidak dapat diurai"))?;
        if !base_url.username().is_empty() || base_url.password().is_some() {
            return Err(insecure("alamat tidak boleh berisi kredensial"));
        }
        if base_url.query().is_some() || base_url.fragment().is_some() {
            return Err(insecure("alamat tidak boleh berisi query"));
        }
        let secure =
            base_url.scheme() == "https" || (base_url.scheme() == "http" && is_loopback(&base_url));
        if !secure {
            return Err(insecure("hanya https yang diizinkan"));
        }
        let _ = rustls::crypto::ring::default_provider().install_default();
        let client = Client::builder()
            .user_agent(concat!("zenith-ledger/", env!("CARGO_PKG_VERSION")))
            .timeout(REQUEST_TIMEOUT)
            .connect_timeout(CONNECT_TIMEOUT)
            .redirect(redirect::Policy::none())
            .build()
            .map_err(|error| GeminiClientError::Client(error.without_url().to_string()))?;
        Ok(Self {
            client,
            base_url,
            api_key,
            cooldown_until: Mutex::new(None),
        })
    }

    fn endpoint(&self, model: &str) -> Url {
        let mut url = self.base_url.clone();
        url.set_path(&format!(
            "{}/v1beta/models/{model}:generateContent",
            self.base_url.path().trim_end_matches('/')
        ));
        url
    }

    fn api_key_header(&self) -> Result<HeaderValue, LlmClientError> {
        let secret = self.api_key.expose_secret();
        if secret.trim().is_empty() {
            return Err(LlmClientError::new(
                LlmErrorKind::Auth,
                "API key Gemini belum diatur",
            ));
        }
        let mut value = HeaderValue::from_str(secret).map_err(|_| {
            LlmClientError::new(
                LlmErrorKind::Auth,
                "API key Gemini berisi karakter tidak sah",
            )
        })?;
        value.set_sensitive(true);
        Ok(value)
    }

    async fn check_cooldown(&self) -> Result<(), LlmClientError> {
        let mut cooldown = self.cooldown_until.lock().await;
        if let Some((until, kind)) = *cooldown {
            let now = Instant::now();
            if now < until {
                return Err(match kind {
                    CooldownKind::QuotaExhausted => quota_exhausted(),
                    CooldownKind::RateLimited => rate_limited(Some(until - now)),
                });
            }
            *cooldown = None;
        }
        Ok(())
    }

    async fn rate_limit_error(&self, body: &[u8], retry_header: Option<&str>) -> LlmClientError {
        let (error, cooldown, kind) = if is_daily_quota(body) {
            (
                quota_exhausted(),
                QUOTA_COOLDOWN,
                CooldownKind::QuotaExhausted,
            )
        } else {
            let wait = retry_delay(body, retry_header)
                .unwrap_or(DEFAULT_RATE_LIMIT_COOLDOWN)
                .min(QUOTA_COOLDOWN);
            (rate_limited(Some(wait)), wait, CooldownKind::RateLimited)
        };
        *self.cooldown_until.lock().await = Some((Instant::now() + cooldown, kind));
        error
    }
}

fn quota_exhausted() -> LlmClientError {
    LlmClientError::new(LlmErrorKind::QuotaExhausted, "kuota harian Gemini habis")
}

fn rate_limited(retry_after: Option<Duration>) -> LlmClientError {
    LlmClientError::rate_limited(retry_after, "Gemini membatasi laju permintaan")
}

impl LlmClient for GeminiClient {
    fn provider_name(&self) -> &'static str {
        "gemini"
    }

    async fn generate(&self, request: &LlmRequest) -> Result<LlmResponse, LlmClientError> {
        validate_model_name(&request.model)?;
        let api_key = self.api_key_header()?;
        self.check_cooldown().await?;
        let body = serde_json::to_vec(&request_body(request)).map_err(|_| {
            LlmClientError::new(LlmErrorKind::Malformed, "permintaan Gemini gagal disusun")
        })?;
        let response = self
            .client
            .post(self.endpoint(&request.model))
            .header(API_KEY_HEADER, api_key)
            .header(CONTENT_TYPE, "application/json")
            .body(body)
            .send()
            .await
            .map_err(network_error)?;
        let status = response.status();
        let retry_header = response
            .headers()
            .get(RETRY_AFTER)
            .and_then(|value| value.to_str().ok())
            .map(str::to_string);
        let bytes = read_capped(response).await?;
        if status == StatusCode::TOO_MANY_REQUESTS {
            return Err(self.rate_limit_error(&bytes, retry_header.as_deref()).await);
        }
        if !status.is_success() {
            return Err(status_error(status.as_u16(), &bytes));
        }
        parse_response(&bytes, &request.model)
    }
}
