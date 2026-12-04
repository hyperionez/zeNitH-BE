use std::fmt;
use std::future::Future;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use ledger_hash::Hash;
use rust_decimal::{Decimal, RoundingStrategy};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::{AppError, Clock, Sleeper};

pub const MAX_RATE_LIMIT_RETRIES: u32 = 2;
pub const MAX_RETRY_WAIT: Duration = Duration::from_secs(15);
pub const MAX_INTERACTIVE_RETRY_AFTER: Duration = MAX_RETRY_WAIT;
pub const BASE_RETRY_WAIT: Duration = Duration::from_secs(2);
pub const MAX_TELEMETRY_DAYS: u32 = 365;

const MAX_ERROR_DETAIL_CHARS: usize = 200;
const CACHE_HIT_RATE_DECIMAL_PLACES: u32 = 4;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DatabaseClass {
    Demo,
    Real,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LlmBillingTier {
    Free,
    Paid,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PrivacyBlockReason {
    FreeTierOnRealDatabase,
}

impl fmt::Display for PrivacyBlockReason {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::FreeTierOnRealDatabase => {
                formatter.write_str("AI free tier tidak boleh dipakai pada ledger asli")
            }
        }
    }
}

pub fn check_llm_privacy(
    database_class: DatabaseClass,
    billing_tier: LlmBillingTier,
) -> Result<(), PrivacyBlockReason> {
    match (database_class, billing_tier) {
        (DatabaseClass::Real, LlmBillingTier::Free) => {
            Err(PrivacyBlockReason::FreeTierOnRealDatabase)
        }
        (DatabaseClass::Demo, LlmBillingTier::Free)
        | (DatabaseClass::Demo, LlmBillingTier::Paid)
        | (DatabaseClass::Real, LlmBillingTier::Paid) => Ok(()),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LlmAccess {
    pub database_class: DatabaseClass,
    pub billing_tier: LlmBillingTier,
}

impl LlmAccess {
    pub fn check(self) -> Result<(), AppError> {
        check_llm_privacy(self.database_class, self.billing_tier).map_err(AppError::PrivacyBlocked)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LlmErrorKind {
    RateLimited,
    QuotaExhausted,
    Auth,
    SafetyBlocked,
    ContextTooLarge,
    Malformed,
    Network,
    Status(u16),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LlmClientError {
    pub kind: LlmErrorKind,
    pub retry_after: Option<Duration>,
    pub detail: String,
}

impl LlmClientError {
    pub fn new(kind: LlmErrorKind, detail: impl Into<String>) -> Self {
        Self {
            kind,
            retry_after: None,
            detail: detail.into().chars().take(MAX_ERROR_DETAIL_CHARS).collect(),
        }
    }

    pub fn rate_limited(retry_after: Option<Duration>, detail: impl Into<String>) -> Self {
        Self {
            retry_after,
            ..Self::new(LlmErrorKind::RateLimited, detail)
        }
    }
}

impl fmt::Display for LlmClientError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{:?}: {}", self.kind, self.detail)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LlmUsage {
    pub input_tokens: u32,
    pub output_tokens: u32,
    pub cache_read_tokens: Option<u32>,
    pub cache_write_tokens: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum LlmPart {
    Text(String),
    Image {
        mime_type: String,
        bytes: Vec<u8>,
    },
    ToolCall {
        call_id: String,
        name: String,
        arguments: Value,
    },
    ToolResult {
        call_id: String,
        name: String,
        content: Value,
        is_error: bool,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LlmRole {
    User,
    Model,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LlmMessage {
    pub role: LlmRole,
    pub parts: Vec<LlmPart>,
}

impl LlmMessage {
    pub fn user_text(text: impl Into<String>) -> Self {
        Self {
            role: LlmRole::User,
            parts: vec![LlmPart::Text(text.into())],
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolDeclaration {
    pub name: String,
    pub description: String,
    pub parameters: Value,
}

#[derive(Debug, Clone, PartialEq)]
pub struct LlmRequest {
    pub model: String,
    pub system_instruction: String,
    pub messages: Vec<LlmMessage>,
    pub tools: Vec<ToolDeclaration>,
    pub response_schema: Option<Value>,
    pub max_output_tokens: u32,
    pub temperature: Option<f32>,
    pub effort: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum FinishReason {
    Stop,
    MaxTokens,
    Safety,
    Other(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LlmResponse {
    pub model: String,
    pub parts: Vec<LlmPart>,
    pub usage: LlmUsage,
    pub finish_reason: FinishReason,
}

impl LlmResponse {
    pub fn text(&self) -> String {
        self.parts
            .iter()
            .filter_map(|part| match part {
                LlmPart::Text(text) => Some(text.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("")
    }
}

pub trait LlmClient: Send + Sync {
    fn provider_name(&self) -> &'static str;

    fn generate(
        &self,
        request: &LlmRequest,
    ) -> impl Future<Output = Result<LlmResponse, LlmClientError>> + Send;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LlmOperation {
    Canonicalize,
    Chat,
    ImportCsv,
    ImportScreenshot,
    Categorize,
}

impl LlmOperation {
    pub fn as_code(self) -> &'static str {
        match self {
            Self::Canonicalize => "canonicalize",
            Self::Chat => "chat",
            Self::ImportCsv => "import_csv",
            Self::ImportScreenshot => "import_screenshot",
            Self::Categorize => "categorize",
        }
    }

    pub fn from_code(code: &str) -> Option<Self> {
        [
            Self::Canonicalize,
            Self::Chat,
            Self::ImportCsv,
            Self::ImportScreenshot,
            Self::Categorize,
        ]
        .into_iter()
        .find(|operation| operation.as_code() == code)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LlmCallStatus {
    Ok,
    RateLimited,
    Error,
}

impl LlmCallStatus {
    pub fn as_code(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::RateLimited => "rate_limited",
            Self::Error => "error",
        }
    }

    pub fn from_code(code: &str) -> Option<Self> {
        [Self::Ok, Self::RateLimited, Self::Error]
            .into_iter()
            .find(|status| status.as_code() == code)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LlmCall {
    pub id: Uuid,
    pub created_at: DateTime<Utc>,
    pub provider: String,
    pub model: String,
    pub operation: LlmOperation,
    pub effort: Option<String>,
    pub cache_hit: bool,
    pub input_tokens: Option<u32>,
    pub output_tokens: Option<u32>,
    pub cache_read_tokens: Option<u32>,
    pub cache_write_tokens: Option<u32>,
    pub latency_ms: Option<u32>,
    pub status: LlmCallStatus,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LlmTelemetry {
    pub total_calls: u64,
    pub cache_hits: u64,
    pub rate_limited_calls: u64,
    pub error_calls: u64,
    pub total_input_tokens: u64,
    pub total_output_tokens: u64,
    pub avg_latency_ms: Option<u32>,
}

impl LlmTelemetry {
    pub fn cache_hit_rate(&self) -> Option<Decimal> {
        Decimal::from(self.cache_hits)
            .checked_div(Decimal::from(self.total_calls))
            .map(|rate| {
                rate.round_dp_with_strategy(
                    CACHE_HIT_RATE_DECIMAL_PLACES,
                    RoundingStrategy::MidpointNearestEven,
                )
            })
    }
}

pub trait LlmCallStore: Send + Sync {
    fn insert_call(&self, call: &LlmCall) -> impl Future<Output = Result<(), AppError>> + Send;

    fn telemetry(
        &self,
        since: DateTime<Utc>,
    ) -> impl Future<Output = Result<LlmTelemetry, AppError>> + Send;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CachedAnswer {
    pub key: Hash,
    pub intent: String,
    pub params: Value,
    pub data_version: Hash,
    pub model: String,
    pub answer: Value,
    pub created_at: DateTime<Utc>,
}

pub trait LlmCacheStore: Send + Sync {
    fn get_cached(
        &self,
        key: &Hash,
    ) -> impl Future<Output = Result<Option<CachedAnswer>, AppError>> + Send;

    fn put_cached(
        &self,
        answer: &CachedAnswer,
    ) -> impl Future<Output = Result<(), AppError>> + Send;

    fn clear_cache(&self) -> impl Future<Output = Result<u64, AppError>> + Send;
}

pub async fn llm_telemetry(
    store: &impl LlmCallStore,
    clock: &impl Clock,
    days: u32,
) -> Result<LlmTelemetry, AppError> {
    if days == 0 || days > MAX_TELEMETRY_DAYS {
        return Err(AppError::InvalidQuery(format!(
            "rentang telemetri harus 1-{MAX_TELEMETRY_DAYS} hari"
        )));
    }
    store
        .telemetry(clock.now() - chrono::Duration::days(i64::from(days)))
        .await
}

pub async fn clear_llm_cache(store: &impl LlmCacheStore) -> Result<u64, AppError> {
    store.clear_cache().await
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LlmModels {
    pub model: String,
    pub fast_model: String,
    pub effort: Option<String>,
}

pub struct LlmRuntime<'a, C, S, K, L> {
    pub client: &'a C,
    pub sleeper: &'a S,
    pub clock: &'a K,
    pub calls: &'a L,
    pub access: LlmAccess,
    pub models: LlmModels,
}

fn retry_wait(attempt: u32, server_delay: Option<Duration>) -> Duration {
    let backoff = BASE_RETRY_WAIT.saturating_mul(2_u32.saturating_pow(attempt));
    server_delay
        .unwrap_or(Duration::ZERO)
        .max(backoff)
        .min(MAX_RETRY_WAIT)
}

fn elapsed_ms(started: Instant) -> u32 {
    u32::try_from(started.elapsed().as_millis()).unwrap_or(u32::MAX)
}

impl<C, S, K, L> LlmRuntime<'_, C, S, K, L>
where
    C: LlmClient,
    S: Sleeper,
    K: Clock,
    L: LlmCallStore,
{
    pub(crate) async fn record_cache_hit(
        &self,
        model: &str,
        operation: LlmOperation,
        latency_ms: u32,
    ) -> Result<(), AppError> {
        self.calls
            .insert_call(&LlmCall {
                id: Uuid::new_v4(),
                created_at: self.clock.now(),
                provider: self.client.provider_name().to_string(),
                model: model.to_string(),
                operation,
                effort: None,
                cache_hit: true,
                input_tokens: Some(0),
                output_tokens: Some(0),
                cache_read_tokens: None,
                cache_write_tokens: None,
                latency_ms: Some(latency_ms),
                status: LlmCallStatus::Ok,
            })
            .await
    }

    async fn record_call(
        &self,
        request: &LlmRequest,
        operation: LlmOperation,
        outcome: &Result<LlmResponse, LlmClientError>,
        latency_ms: u32,
    ) -> Result<(), AppError> {
        let usage = outcome.as_ref().ok().map(|response| &response.usage);
        let status = match outcome {
            Ok(_) => LlmCallStatus::Ok,
            Err(error) if error.kind == LlmErrorKind::RateLimited => LlmCallStatus::RateLimited,
            Err(error) if error.kind == LlmErrorKind::QuotaExhausted => LlmCallStatus::RateLimited,
            Err(_) => LlmCallStatus::Error,
        };
        self.calls
            .insert_call(&LlmCall {
                id: Uuid::new_v4(),
                created_at: self.clock.now(),
                provider: self.client.provider_name().to_string(),
                model: request.model.clone(),
                operation,
                effort: request.effort.clone(),
                cache_hit: false,
                input_tokens: usage.map(|usage| usage.input_tokens),
                output_tokens: usage.map(|usage| usage.output_tokens),
                cache_read_tokens: usage.and_then(|usage| usage.cache_read_tokens),
                cache_write_tokens: usage.and_then(|usage| usage.cache_write_tokens),
                latency_ms: Some(latency_ms),
                status,
            })
            .await
    }

    pub async fn generate(
        &self,
        request: &LlmRequest,
        operation: LlmOperation,
    ) -> Result<LlmResponse, AppError> {
        self.access.check()?;
        let mut attempt = 0;
        loop {
            let started = Instant::now();
            let outcome = self.client.generate(request).await;
            self.record_call(request, operation, &outcome, elapsed_ms(started))
                .await?;
            match outcome {
                Ok(response) => return Ok(response),
                Err(error)
                    if error.kind == LlmErrorKind::RateLimited
                        && attempt < MAX_RATE_LIMIT_RETRIES
                        && error
                            .retry_after
                            .is_none_or(|delay| delay <= MAX_INTERACTIVE_RETRY_AFTER) =>
                {
                    self.sleeper
                        .sleep(retry_wait(attempt, error.retry_after))
                        .await;
                    attempt += 1;
                }
                Err(error) => return Err(AppError::Llm(error)),
            }
        }
    }
}
