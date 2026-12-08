use std::time::Duration;

use chrono::{DateTime, Utc};
use ledger_app::{
    AccountScope, AppError, Clock, ExchangeApiKeyInfo, ExchangeClientError, ExchangeErrorKind,
    ExchangeFill, ExchangeId, ExchangeSource, ExchangeSyncBatch, ExchangeSyncCursor, Sleeper,
    SyncProgress, SyncProgressSink, SyncStream, WalletBalanceSnapshot, MAX_EXCHANGE_RETRY_WAIT,
};
use reqwest::header::HeaderValue;
use reqwest::{redirect, Client, Response, StatusCode, Url};
use secrecy::{ExposeSecret, SecretString};
use serde_json::Value;
use thiserror::Error;
use uuid::Uuid;

use crate::parse::{
    api_key_info, convert_page, deposit_page, execution_page, fund_balances, internal_deposit_page,
    malformed, parse_envelope, ret_code_error, transaction_page, unified_balances, withdraw_page,
    ParsedPage, RET_OK, RET_RATE_LIMITED,
};
use crate::sign::{encode_query, sign_payload, RECV_WINDOW, SIGN_TYPE};

pub const DEFAULT_BYBIT_BASE_URL: &str = "https://api.bybit.com";
pub const BYBIT_REQUEST_TIMEOUT: Duration = Duration::from_secs(20);
pub const BYBIT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
pub const MAX_BYBIT_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_BYBIT_RETRIES: u32 = 3;
pub const MAX_PAGES_PER_SLICE: u32 = 500;
pub const SHORT_SLICE_DAYS: i64 = 7;
pub const LONG_SLICE_DAYS: i64 = 29;

const EXECUTION_PAGE_LIMIT: &str = "100";
const TRANSACTION_PAGE_LIMIT: &str = "50";
const ASSET_PAGE_LIMIT: &str = "50";
const CONVERT_PAGE_LIMIT: usize = 50;
const LIMIT_STATUS_HEADER: &str = "X-Bapi-Limit-Status";
const LIMIT_RESET_HEADER: &str = "X-Bapi-Limit-Reset-Timestamp";

#[derive(Error, Debug, Clone, PartialEq, Eq)]
pub enum BybitClientError {
    #[error("alamat dasar Bybit tidak aman atau tidak sah: {0}")]
    InsecureBaseUrl(String),

    #[error("klien HTTP Bybit gagal dibuat: {0}")]
    Client(String),
}

#[derive(Debug, Clone)]
pub struct BybitCredentials {
    pub api_key: SecretString,
    pub api_secret: SecretString,
}

#[derive(Debug)]
pub struct BybitClient<C> {
    client: Client,
    base_url: Url,
    credentials: BybitCredentials,
    clock: C,
}

fn is_loopback(url: &Url) -> bool {
    matches!(
        url.host_str(),
        Some("127.0.0.1") | Some("localhost") | Some("[::1]")
    )
}

fn insecure(detail: &str) -> BybitClientError {
    BybitClientError::InsecureBaseUrl(detail.to_string())
}

fn client_error(kind: ExchangeErrorKind, detail: impl Into<String>) -> ExchangeClientError {
    ExchangeClientError::new(kind, detail)
}

fn network_error(error: reqwest::Error) -> ExchangeClientError {
    let error = error.without_url();
    let detail = if error.is_timeout() {
        "permintaan ke Bybit melewati batas waktu"
    } else {
        "Bybit tidak dapat dihubungi"
    };
    client_error(ExchangeErrorKind::Network, detail)
}

fn too_large() -> ExchangeClientError {
    client_error(
        ExchangeErrorKind::ResponseTooLarge,
        format!("respons Bybit melebihi {MAX_BYBIT_RESPONSE_BYTES} byte"),
    )
}

async fn read_capped(mut response: Response) -> Result<Vec<u8>, ExchangeClientError> {
    let limit = u64::try_from(MAX_BYBIT_RESPONSE_BYTES).unwrap_or(u64::MAX);
    if response
        .content_length()
        .is_some_and(|length| length > limit)
    {
        return Err(too_large());
    }
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(network_error)? {
        if body.len().saturating_add(chunk.len()) > MAX_BYBIT_RESPONSE_BYTES {
            return Err(too_large());
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

fn header_number(response: &Response, name: &str) -> Option<i64> {
    response
        .headers()
        .get(name)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.trim().parse().ok())
}

struct Slice {
    start: DateTime<Utc>,
    end: DateTime<Utc>,
}

fn slices(
    from: DateTime<Utc>,
    to: DateTime<Utc>,
    days: i64,
) -> Result<Vec<Slice>, ExchangeClientError> {
    let width = chrono::Duration::days(days);
    let mut found = Vec::new();
    let mut start = from;
    while start < to {
        let end = start
            .checked_add_signed(width)
            .map_or(to, |end| end.min(to));
        found.push(Slice { start, end });
        start = end;
    }
    if found.is_empty() {
        return Err(malformed("rentang sinkronisasi kosong"));
    }
    Ok(found)
}

fn backoff(attempt: u32) -> Duration {
    Duration::from_secs(1u64 << attempt.min(5)).min(MAX_EXCHANGE_RETRY_WAIT)
}

fn rate_limited(retry_after: Duration) -> ExchangeClientError {
    ExchangeClientError {
        kind: ExchangeErrorKind::RateLimited,
        retry_after: Some(retry_after),
        detail: "batas permintaan Bybit tercapai".to_string(),
    }
}

fn count(value: usize) -> u32 {
    u32::try_from(value).unwrap_or(u32::MAX)
}

type PageParser = fn(&Value, DateTime<Utc>) -> Result<ParsedPage, ExchangeClientError>;

struct PagedStream {
    stream: SyncStream,
    path: &'static str,
    slice_days: i64,
    params: &'static [(&'static str, &'static str)],
    parse: PageParser,
}

const PAGED_STREAMS: [PagedStream; 5] = [
    PagedStream {
        stream: SyncStream::SpotExecutions,
        path: "/v5/execution/list",
        slice_days: SHORT_SLICE_DAYS,
        params: &[("category", "spot"), ("limit", EXECUTION_PAGE_LIMIT)],
        parse: execution_page,
    },
    PagedStream {
        stream: SyncStream::UtaTxLog,
        path: "/v5/account/transaction-log",
        slice_days: SHORT_SLICE_DAYS,
        params: &[
            ("accountType", "UNIFIED"),
            ("limit", TRANSACTION_PAGE_LIMIT),
        ],
        parse: transaction_page,
    },
    PagedStream {
        stream: SyncStream::Deposits,
        path: "/v5/asset/deposit/query-record",
        slice_days: LONG_SLICE_DAYS,
        params: &[("limit", ASSET_PAGE_LIMIT)],
        parse: deposit_page,
    },
    PagedStream {
        stream: SyncStream::InternalDeposits,
        path: "/v5/asset/deposit/query-internal-record",
        slice_days: LONG_SLICE_DAYS,
        params: &[("limit", ASSET_PAGE_LIMIT)],
        parse: internal_deposit_page,
    },
    PagedStream {
        stream: SyncStream::Withdrawals,
        path: "/v5/asset/withdraw/query-record",
        slice_days: LONG_SLICE_DAYS,
        params: &[("withdrawType", "2"), ("limit", ASSET_PAGE_LIMIT)],
        parse: withdraw_page,
    },
];

impl<C: Clock> BybitClient<C> {
    pub fn new(
        base_url: &str,
        credentials: BybitCredentials,
        clock: C,
    ) -> Result<Self, BybitClientError> {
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
            .timeout(BYBIT_REQUEST_TIMEOUT)
            .connect_timeout(BYBIT_CONNECT_TIMEOUT)
            .redirect(redirect::Policy::none())
            .build()
            .map_err(|error| BybitClientError::Client(error.without_url().to_string()))?;
        Ok(Self {
            client,
            base_url,
            credentials,
            clock,
        })
    }

    fn endpoint(&self, path: &str, raw_query: &str) -> Url {
        let mut url = self.base_url.clone();
        url.set_path(&format!(
            "{}{path}",
            self.base_url.path().trim_end_matches('/')
        ));
        url.set_query((!raw_query.is_empty()).then_some(raw_query));
        url
    }

    fn header(value: &str, sensitive: bool) -> Result<HeaderValue, ExchangeClientError> {
        let mut header = HeaderValue::from_str(value).map_err(|_| {
            client_error(
                ExchangeErrorKind::Auth,
                "kredensial Bybit berisi karakter tidak sah",
            )
        })?;
        header.set_sensitive(sensitive);
        Ok(header)
    }

    async fn pace(&self, response: &Response, sleeper: &impl Sleeper) {
        let Some(remaining) = header_number(response, LIMIT_STATUS_HEADER) else {
            return;
        };
        if remaining > 1 {
            return;
        }
        let now = self.clock.now().timestamp_millis();
        let wait = header_number(response, LIMIT_RESET_HEADER)
            .map(|reset| reset.saturating_sub(now))
            .filter(|wait| *wait > 0)
            .and_then(|wait| u64::try_from(wait).ok())
            .map_or(Duration::from_secs(1), Duration::from_millis)
            .min(MAX_EXCHANGE_RETRY_WAIT);
        sleeper.sleep(wait).await;
    }

    async fn get(
        &self,
        path: &str,
        params: &[(&str, String)],
        sleeper: &impl Sleeper,
    ) -> Result<Value, ExchangeClientError> {
        let api_key = self.credentials.api_key.expose_secret();
        let api_secret = self.credentials.api_secret.expose_secret();
        if api_key.trim().is_empty() || api_secret.trim().is_empty() {
            return Err(client_error(
                ExchangeErrorKind::Auth,
                "kredensial Bybit belum diatur",
            ));
        }
        let raw_query = encode_query(params);
        let url = self.endpoint(path, &raw_query);
        let mut attempt = 0u32;
        loop {
            let timestamp = self.clock.now().timestamp_millis();
            let signature = sign_payload(api_secret, timestamp, api_key, RECV_WINDOW, &raw_query)
                .ok_or_else(|| {
                client_error(ExchangeErrorKind::Auth, "secret Bybit tidak sah")
            })?;
            let response = self
                .client
                .get(url.clone())
                .header("X-BAPI-API-KEY", Self::header(api_key, true)?)
                .header(
                    "X-BAPI-TIMESTAMP",
                    Self::header(&timestamp.to_string(), false)?,
                )
                .header("X-BAPI-RECV-WINDOW", Self::header(RECV_WINDOW, false)?)
                .header("X-BAPI-SIGN-TYPE", Self::header(SIGN_TYPE, false)?)
                .header("X-BAPI-SIGN", Self::header(&signature, true)?)
                .send()
                .await
                .map_err(network_error)?;
            match self.read_response(response, sleeper).await? {
                Some(result) => return Ok(result),
                None if attempt >= MAX_BYBIT_RETRIES => return Err(rate_limited(backoff(attempt))),
                None => {
                    sleeper.sleep(backoff(attempt)).await;
                    attempt += 1;
                }
            }
        }
    }

    async fn read_response(
        &self,
        response: Response,
        sleeper: &impl Sleeper,
    ) -> Result<Option<Value>, ExchangeClientError> {
        let status = response.status();
        if status == StatusCode::TOO_MANY_REQUESTS {
            return Ok(None);
        }
        if status == StatusCode::UNAUTHORIZED {
            return Err(client_error(
                ExchangeErrorKind::Auth,
                "Bybit menolak autentikasi",
            ));
        }
        if !status.is_success() {
            let detail = if status == StatusCode::FORBIDDEN {
                "akses Bybit diblokir sementara; coba lagi nanti"
            } else {
                "Bybit mengembalikan status gagal"
            };
            return Err(client_error(
                ExchangeErrorKind::Status(status.as_u16()),
                detail,
            ));
        }
        self.pace(&response, sleeper).await;
        let envelope = parse_envelope(&read_capped(response).await?)?;
        match envelope.ret_code {
            RET_OK => Ok(Some(envelope.result)),
            RET_RATE_LIMITED => Ok(None),
            code => Err(ret_code_error(code)),
        }
    }

    async fn fetch_paged(
        &self,
        stream: &PagedStream,
        slice: &Slice,
        sleeper: &impl Sleeper,
        imported_at: DateTime<Utc>,
        fills: &mut Vec<ExchangeFill>,
    ) -> Result<(), ExchangeClientError> {
        let mut cursor: Option<String> = None;
        let mut pages = 0u32;
        loop {
            let mut params: Vec<(&str, String)> = stream
                .params
                .iter()
                .map(|(key, value)| (*key, (*value).to_string()))
                .collect();
            params.push(("startTime", slice.start.timestamp_millis().to_string()));
            params.push(("endTime", slice.end.timestamp_millis().to_string()));
            if let Some(cursor) = &cursor {
                params.push(("cursor", cursor.clone()));
            }
            let result = self.get(stream.path, &params, sleeper).await?;
            let page = (stream.parse)(&result, imported_at)?;
            fills.extend(page.fills);
            pages += 1;
            match page.next_cursor {
                Some(next) if cursor.as_deref() != Some(next.as_str()) => {
                    if pages >= MAX_PAGES_PER_SLICE {
                        return Err(malformed("paginasi Bybit melebihi batas halaman"));
                    }
                    cursor = Some(next);
                }
                _ => return Ok(()),
            }
        }
    }

    async fn fetch_converts(
        &self,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        sleeper: &impl Sleeper,
        imported_at: DateTime<Utc>,
        fills: &mut Vec<ExchangeFill>,
    ) -> Result<(), ExchangeClientError> {
        let mut index = 1u32;
        loop {
            let params = [
                ("index", index.to_string()),
                ("limit", CONVERT_PAGE_LIMIT.to_string()),
            ];
            let result = self
                .get("/v5/asset/exchange/query-convert-history", &params, sleeper)
                .await?;
            let (page, row_count) = convert_page(&result, from, to, imported_at)?;
            fills.extend(page);
            if row_count < CONVERT_PAGE_LIMIT {
                return Ok(());
            }
            if index >= MAX_PAGES_PER_SLICE {
                return Err(malformed("riwayat convert Bybit melebihi batas halaman"));
            }
            index += 1;
        }
    }

    async fn snapshot(
        &self,
        path: &str,
        account_type: &str,
        account_scope: AccountScope,
        sleeper: &impl Sleeper,
    ) -> Result<WalletBalanceSnapshot, ExchangeClientError> {
        let params = [("accountType", account_type.to_string())];
        let result = self.get(path, &params, sleeper).await?;
        let balances = match account_scope {
            AccountScope::Fund => fund_balances(&result)?,
            _ => unified_balances(&result)?,
        };
        Ok(WalletBalanceSnapshot {
            id: Uuid::new_v4(),
            exchange: ExchangeId::Bybit,
            account_scope,
            captured_at: self.clock.now(),
            balances,
        })
    }
}

fn cursor(stream: SyncStream, from: DateTime<Utc>, to: DateTime<Utc>) -> ExchangeSyncCursor {
    ExchangeSyncCursor {
        exchange: ExchangeId::Bybit,
        stream,
        synced_from: from,
        synced_to: to,
        last_cursor: None,
    }
}

impl<C: Clock> ExchangeSource for BybitClient<C> {
    fn exchange(&self) -> ExchangeId {
        ExchangeId::Bybit
    }

    async fn verify_read_only_key(
        &self,
        now: DateTime<Utc>,
    ) -> Result<ExchangeApiKeyInfo, AppError> {
        let result = self
            .get("/v5/user/query-api", &[], &TokioSleeper)
            .await
            .map_err(AppError::Exchange)?;
        api_key_info(&result, now).map_err(AppError::Exchange)
    }

    async fn fetch_fills(
        &self,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        sleeper: &impl Sleeper,
        progress: &impl SyncProgressSink,
    ) -> Result<ExchangeSyncBatch, AppError> {
        let imported_at = self.clock.now();
        let mut fills = Vec::new();
        let mut coverage = Vec::new();
        for stream in &PAGED_STREAMS {
            let planned = slices(from, to, stream.slice_days).map_err(AppError::Exchange)?;
            let total = count(planned.len());
            let mut completed_to: Option<DateTime<Utc>> = None;
            for (position, slice) in planned.iter().enumerate() {
                progress.report(SyncProgress {
                    stream: stream.stream,
                    slice_index: count(position).saturating_add(1),
                    slice_total: total,
                });
                if let Err(failure) = self
                    .fetch_paged(stream, slice, sleeper, imported_at, &mut fills)
                    .await
                {
                    if let Some(end) = completed_to {
                        coverage.push(cursor(stream.stream, from, end));
                    }
                    return Ok(ExchangeSyncBatch {
                        fills,
                        coverage,
                        failure: Some(failure),
                    });
                }
                completed_to = Some(slice.end);
            }
            coverage.push(cursor(stream.stream, from, to));
        }
        progress.report(SyncProgress {
            stream: SyncStream::Convert,
            slice_index: 1,
            slice_total: 1,
        });
        let failure = match self
            .fetch_converts(from, to, sleeper, imported_at, &mut fills)
            .await
        {
            Ok(()) => {
                coverage.push(cursor(SyncStream::Convert, from, to));
                None
            }
            Err(failure) if failure.kind == ExchangeErrorKind::Auth => None,
            Err(failure) => Some(failure),
        };
        Ok(ExchangeSyncBatch {
            fills,
            coverage,
            failure,
        })
    }

    async fn fetch_wallet_balances(
        &self,
        _now: DateTime<Utc>,
        sleeper: &impl Sleeper,
        progress: &impl SyncProgressSink,
    ) -> Result<Vec<WalletBalanceSnapshot>, AppError> {
        let accounts = [
            (
                "/v5/account/wallet-balance",
                "UNIFIED",
                AccountScope::Unified,
            ),
            (
                "/v5/asset/transfer/query-account-coins-balance",
                "FUND",
                AccountScope::Fund,
            ),
        ];
        let mut snapshots = Vec::with_capacity(accounts.len());
        for (position, (path, account_type, scope)) in accounts.into_iter().enumerate() {
            progress.report(SyncProgress {
                stream: SyncStream::WalletBalances,
                slice_index: count(position).saturating_add(1),
                slice_total: count(accounts.len()),
            });
            let snapshot = self.snapshot(path, account_type, scope, sleeper).await;
            snapshots.push(snapshot.map_err(AppError::Exchange)?);
        }
        Ok(snapshots)
    }
}

struct TokioSleeper;

impl Sleeper for TokioSleeper {
    async fn sleep(&self, duration: Duration) {
        tokio::time::sleep(duration).await;
    }
}
