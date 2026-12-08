use std::collections::{BTreeMap, VecDeque};
use std::str::FromStr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use adapter_exchanges::{
    api_key_info, convert_page, deposit_page, encode_query, execution_page, fund_balances,
    internal_deposit_page, sign_payload, split_symbol, transaction_page, unified_balances,
    withdraw_page, BybitClient, BybitCredentials, LONG_SLICE_DAYS, MAX_BYBIT_RETRIES, RECV_WINDOW,
    SHORT_SLICE_DAYS, SIGN_TYPE,
};
use chrono::{DateTime, TimeZone, Utc};
use hmac::{Hmac, KeyInit, Mac};
use ledger_app::{
    sync_exchange, AccountScope, AppError, Clock, ExchangeErrorKind, ExchangeFillStore, ExchangeId,
    ExchangeSource, FillKind, InMemoryReconciliationStore, NoSyncProgress, Sleeper, SyncProgress,
    SyncProgressSink, SyncStream, TradeSide, MAX_EXCHANGE_RETRY_WAIT,
};
use rust_decimal::Decimal;
use secrecy::SecretString;
use serde_json::{json, Value};
use sha2::Sha256;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[derive(Clone)]
struct FixedClock(DateTime<Utc>);

impl Clock for FixedClock {
    fn now(&self) -> DateTime<Utc> {
        self.0
    }
}

#[derive(Default)]
struct FakeSleeper {
    waits: Mutex<Vec<Duration>>,
}

impl FakeSleeper {
    fn waits(&self) -> Vec<Duration> {
        self.waits
            .lock()
            .unwrap_or_else(|error| panic!("{error:?}"))
            .clone()
    }
}

impl Sleeper for FakeSleeper {
    async fn sleep(&self, duration: Duration) {
        self.waits
            .lock()
            .unwrap_or_else(|error| panic!("{error:?}"))
            .push(duration);
    }
}

#[derive(Default)]
struct RecordingProgress {
    events: Mutex<Vec<SyncProgress>>,
}

impl RecordingProgress {
    fn events(&self) -> Vec<SyncProgress> {
        self.events
            .lock()
            .unwrap_or_else(|error| panic!("{error:?}"))
            .clone()
    }
}

impl SyncProgressSink for RecordingProgress {
    fn report(&self, progress: SyncProgress) {
        self.events
            .lock()
            .unwrap_or_else(|error| panic!("{error:?}"))
            .push(progress);
    }
}

#[derive(Debug, Clone)]
struct RecordedRequest {
    path: String,
    raw_query: String,
    headers: BTreeMap<String, String>,
}

#[derive(Clone)]
struct MockReply {
    status: u16,
    headers: Vec<(String, String)>,
    body: String,
}

impl MockReply {
    fn ok(result: Value) -> Self {
        Self {
            status: 200,
            headers: Vec::new(),
            body: json!({ "retCode": 0, "retMsg": "OK", "result": result }).to_string(),
        }
    }

    fn ret_code(code: i64, msg: &str) -> Self {
        Self {
            status: 200,
            headers: Vec::new(),
            body: json!({ "retCode": code, "retMsg": msg, "result": {} }).to_string(),
        }
    }

    fn status(status: u16, body: &str) -> Self {
        Self {
            status,
            headers: Vec::new(),
            body: body.to_string(),
        }
    }

    fn with_header(mut self, name: &str, value: &str) -> Self {
        self.headers.push((name.to_string(), value.to_string()));
        self
    }
}

struct MockServer {
    base_url: String,
    recorded: Arc<Mutex<Vec<RecordedRequest>>>,
    handle: tokio::task::JoinHandle<()>,
}

impl MockServer {
    async fn start<F>(handler: F) -> Self
    where
        F: Fn(&RecordedRequest) -> MockReply + Send + Sync + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap_or_else(|error| panic!("{error:?}"));
        let addr = listener
            .local_addr()
            .unwrap_or_else(|error| panic!("{error:?}"));
        let recorded = Arc::new(Mutex::new(Vec::new()));
        let recorded_clone = Arc::clone(&recorded);
        let handler = Arc::new(handler);
        let handle = tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let recorded_req = Arc::clone(&recorded_clone);
                let handler = Arc::clone(&handler);
                tokio::spawn(async move {
                    let mut buffer = Vec::new();
                    let mut chunk = [0u8; 4096];
                    loop {
                        match stream.read(&mut chunk).await {
                            Ok(0) => return,
                            Ok(read) => {
                                buffer.extend_from_slice(&chunk[..read]);
                                if buffer.windows(4).any(|window| window == b"\r\n\r\n") {
                                    break;
                                }
                            }
                            Err(_) => return,
                        }
                    }
                    let text = String::from_utf8_lossy(&buffer);
                    let mut lines = text.lines();
                    let request_line = lines.next().unwrap_or_default();
                    let target = request_line.split_whitespace().nth(1).unwrap_or("/");
                    let (path, raw_query) = target
                        .split_once('?')
                        .map_or((target.to_string(), String::new()), |(p, q)| {
                            (p.to_string(), q.to_string())
                        });
                    let mut headers = BTreeMap::new();
                    for line in lines {
                        if line.trim().is_empty() {
                            break;
                        }
                        if let Some((name, value)) = line.split_once(':') {
                            headers
                                .insert(name.trim().to_ascii_lowercase(), value.trim().to_string());
                        }
                    }
                    let request = RecordedRequest {
                        path,
                        raw_query,
                        headers,
                    };
                    recorded_req
                        .lock()
                        .unwrap_or_else(|error| panic!("{error:?}"))
                        .push(request.clone());
                    let reply = handler(&request);
                    let mut response = format!(
                        "HTTP/1.1 {} TEST\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n",
                        reply.status,
                        reply.body.len()
                    );
                    for (name, value) in reply.headers {
                        response.push_str(&format!("{name}: {value}\r\n"));
                    }
                    response.push_str("\r\n");
                    response.push_str(&reply.body);
                    let _ = stream.write_all(response.as_bytes()).await;
                    let _ = stream.shutdown().await;
                });
            }
        });
        Self {
            base_url: format!("http://{addr}"),
            recorded,
            handle,
        }
    }

    fn requests(&self) -> Vec<RecordedRequest> {
        self.recorded
            .lock()
            .unwrap_or_else(|error| panic!("{error:?}"))
            .clone()
    }
}

impl Drop for MockServer {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

fn decimal(text: &str) -> Decimal {
    Decimal::from_str(text).unwrap_or_else(|error| panic!("{error}"))
}

fn utc(year: i32, month: u32, day: u32, hour: u32, minute: u32, second: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(year, month, day, hour, minute, second)
        .single()
        .unwrap_or_else(|| panic!("tanggal tidak sah"))
}

fn test_credentials() -> BybitCredentials {
    BybitCredentials {
        api_key: SecretString::from("test-bybit-key-001".to_string()),
        api_secret: SecretString::from("test-bybit-secret-xyz".to_string()),
    }
}

fn valid_api_key_result() -> Value {
    json!({
        "readOnly": 1,
        "uta": 1,
        "expiredAt": "2027-06-01T00:00:00Z",
        "ips": ["203.0.113.10"],
        "permissions": {
            "Spot": ["SpotTrade"],
            "Wallet": ["AccountTransfer"]
        }
    })
}

fn empty_page(key: &str) -> Value {
    json!({ key: [], "nextPageCursor": "" })
}

#[test]
fn hmac_v5_signature_and_query_encoding_are_deterministic() {
    let params = [
        ("startTime", "1750000000000".to_string()),
        ("category", "spot".to_string()),
        ("cursor", "abc+1/2=3".to_string()),
        ("endTime", "1750604800000".to_string()),
    ];
    let query = encode_query(&params);
    assert_eq!(
        query,
        "category=spot&cursor=abc%2B1%2F2%3D3&endTime=1750604800000&startTime=1750000000000"
    );

    let timestamp_ms = 1_750_000_000_123i64;
    let api_key = "test-bybit-key-001";
    let api_secret = "test-bybit-secret-xyz";
    let actual = sign_payload(api_secret, timestamp_ms, api_key, RECV_WINDOW, &query)
        .unwrap_or_else(|| panic!("signature gagal"));

    let mut mac = Hmac::<Sha256>::new_from_slice(api_secret.as_bytes())
        .unwrap_or_else(|error| panic!("{error:?}"));
    mac.update(format!("{timestamp_ms}{api_key}{RECV_WINDOW}{query}").as_bytes());
    let expected: String = mac
        .finalize()
        .into_bytes()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    assert_eq!(actual, expected);
    assert_eq!(actual.len(), 64);
}

#[tokio::test]
async fn wire_request_matches_signed_query_and_headers_byte_for_byte() {
    let now = utc(2026, 8, 15, 12, 0, 0);
    let server = MockServer::start(|request| match request.path.as_str() {
        "/v5/account/wallet-balance" => MockReply::ok(json!({
            "list": [{ "coin": [{ "coin": "USDT", "walletBalance": "250.5" }] }]
        })),
        "/v5/asset/transfer/query-account-coins-balance" => MockReply::ok(json!({ "balance": [] })),
        _ => MockReply::ok(json!({})),
    })
    .await;

    let client = BybitClient::new(&server.base_url, test_credentials(), FixedClock(now))
        .unwrap_or_else(|error| panic!("{error:?}"));
    let sleeper = FakeSleeper::default();
    let snapshots = client
        .fetch_wallet_balances(now, &sleeper, &NoSyncProgress)
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    assert_eq!(snapshots.len(), 2);

    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    let first = &requests[0];
    assert_eq!(first.path, "/v5/account/wallet-balance");
    assert_eq!(first.raw_query, "accountType=UNIFIED");
    assert_eq!(
        first.headers.get("x-bapi-api-key").map(String::as_str),
        Some("test-bybit-key-001")
    );
    assert_eq!(
        first.headers.get("x-bapi-timestamp").map(String::as_str),
        Some(now.timestamp_millis().to_string().as_str())
    );
    assert_eq!(
        first.headers.get("x-bapi-recv-window").map(String::as_str),
        Some(RECV_WINDOW)
    );
    assert_eq!(
        first.headers.get("x-bapi-sign-type").map(String::as_str),
        Some(SIGN_TYPE)
    );
    let expected_sign = sign_payload(
        "test-bybit-secret-xyz",
        now.timestamp_millis(),
        "test-bybit-key-001",
        RECV_WINDOW,
        &first.raw_query,
    )
    .unwrap_or_else(|| panic!("signature gagal"));
    assert_eq!(
        first.headers.get("x-bapi-sign").map(String::as_str),
        Some(expected_sign.as_str())
    );
}

#[tokio::test]
async fn chunking_pagination_progress_and_overlap_dedup_follow_slice_limits() {
    let from = utc(2026, 6, 1, 0, 0, 0);
    let to = from + chrono::Duration::days(65);
    let now = to + chrono::Duration::hours(1);

    let exec_ts_1 = (from + chrono::Duration::hours(1)).timestamp_millis();
    let exec_ts_2 = (from + chrono::Duration::hours(2)).timestamp_millis();
    let server = MockServer::start(move |request| match request.path.as_str() {
        "/v5/user/query-api" => MockReply::ok(valid_api_key_result()),
        "/v5/execution/list" => {
            let first_slice = format!("startTime={}", from.timestamp_millis());
            if request.raw_query.contains(&first_slice) && !request.raw_query.contains("cursor=") {
                MockReply::ok(json!({
                    "list": [
                        {
                            "execId": "exec-1",
                            "orderId": "ord-1",
                            "symbol": "BTCUSDT",
                            "side": "Buy",
                            "execQty": "0.1",
                            "execPrice": "50000",
                            "execValue": "5000",
                            "execFee": "0.0001",
                            "feeCurrency": "BTC",
                            "execTime": exec_ts_1.to_string(),
                            "execType": "Trade"
                        },
                        {
                            "execId": "exec-1",
                            "orderId": "ord-1",
                            "symbol": "BTCUSDT",
                            "side": "Buy",
                            "execQty": "0.1",
                            "execPrice": "50000",
                            "execValue": "5000",
                            "execFee": "0.0001",
                            "feeCurrency": "BTC",
                            "execTime": exec_ts_1.to_string(),
                            "execType": "Trade"
                        }
                    ],
                    "nextPageCursor": "page-2-token"
                }))
            } else if request.raw_query.contains("cursor=page-2-token") {
                MockReply::ok(json!({
                    "list": [
                        {
                            "execId": "exec-2",
                            "orderId": "ord-1",
                            "symbol": "BTCUSDT",
                            "side": "Buy",
                            "execQty": "0.2",
                            "execPrice": "51000",
                            "execValue": "10200",
                            "execFee": "0.0002",
                            "feeCurrency": "BTC",
                            "execTime": exec_ts_2.to_string(),
                            "execType": "Trade"
                        }
                    ],
                    "nextPageCursor": ""
                }))
            } else {
                MockReply::ok(empty_page("list"))
            }
        }
        "/v5/account/transaction-log" => MockReply::ok(empty_page("list")),
        "/v5/asset/deposit/query-record"
        | "/v5/asset/deposit/query-internal-record"
        | "/v5/asset/withdraw/query-record" => MockReply::ok(empty_page("rows")),
        "/v5/asset/exchange/query-convert-history" => MockReply::ok(json!({ "list": [] })),
        "/v5/account/wallet-balance" => MockReply::ok(json!({
            "list": [{
                "coin": [
                    { "coin": "USDT", "walletBalance": "1000.25" },
                    { "coin": "BTC", "walletBalance": "0.3" }
                ]
            }]
        })),
        "/v5/asset/transfer/query-account-coins-balance" => MockReply::ok(json!({
            "balance": [
                { "coin": "USDT", "walletBalance": "250.75" },
                { "coin": "SOL", "walletBalance": "5" },
                { "coin": "ETH", "walletBalance": "0" }
            ]
        })),
        _ => MockReply::status(404, "not found"),
    })
    .await;

    let client = BybitClient::new(&server.base_url, test_credentials(), FixedClock(now))
        .unwrap_or_else(|error| panic!("{error:?}"));
    let store = InMemoryReconciliationStore::default();
    let sleeper = FakeSleeper::default();
    let progress = RecordingProgress::default();

    let report = sync_exchange(
        &client,
        &store,
        &FixedClock(now),
        &sleeper,
        &progress,
        from,
        to,
    )
    .await
    .unwrap_or_else(|error| panic!("{error:?}"));

    assert_eq!(report.exchange, ExchangeId::Bybit);
    assert_eq!(report.fills_inserted, 2);
    assert_eq!(report.fills_skipped_duplicate, 0);
    assert_eq!(
        report.balance_accounts_synced,
        vec![AccountScope::Unified, AccountScope::Fund]
    );

    let requests = server.requests();
    let count_path = |path: &str| requests.iter().filter(|req| req.path == path).count();
    let expected_short = ((65 + SHORT_SLICE_DAYS - 1) / SHORT_SLICE_DAYS) as usize;
    let expected_long = ((65 + LONG_SLICE_DAYS - 1) / LONG_SLICE_DAYS) as usize;
    assert_eq!(expected_short, 10);
    assert_eq!(expected_long, 3);
    assert_eq!(count_path("/v5/execution/list"), expected_short + 1);
    assert_eq!(count_path("/v5/account/transaction-log"), expected_short);
    assert_eq!(count_path("/v5/asset/deposit/query-record"), expected_long);
    assert_eq!(
        count_path("/v5/asset/deposit/query-internal-record"),
        expected_long
    );
    assert_eq!(count_path("/v5/asset/withdraw/query-record"), expected_long);

    let events = progress.events();
    assert_eq!(
        events.first(),
        Some(&SyncProgress {
            stream: SyncStream::SpotExecutions,
            slice_index: 1,
            slice_total: 10,
        })
    );
    assert!(events.contains(&SyncProgress {
        stream: SyncStream::Deposits,
        slice_index: 3,
        slice_total: 3,
    }));
    assert!(events.contains(&SyncProgress {
        stream: SyncStream::WalletBalances,
        slice_index: 2,
        slice_total: 2,
    }));

    let snapshots = store
        .latest_balance_snapshots(Some(ExchangeId::Bybit))
        .await
        .unwrap();
    assert_eq!(snapshots.len(), 2);
    let unified = snapshots
        .iter()
        .find(|snap| snap.account_scope == AccountScope::Unified)
        .unwrap();
    let fund = snapshots
        .iter()
        .find(|snap| snap.account_scope == AccountScope::Fund)
        .unwrap();
    assert_eq!(unified.balances.get("USDT"), Some(&decimal("1000.25")));
    assert_eq!(unified.balances.get("BTC"), Some(&decimal("0.3")));
    assert_eq!(fund.balances.get("USDT"), Some(&decimal("250.75")));
    assert_eq!(fund.balances.get("SOL"), Some(&decimal("5")));
    assert!(!fund.balances.contains_key("ETH"));
}

#[tokio::test]
async fn twenty_day_range_uses_three_short_slices_and_one_long_slice() {
    let from = utc(2026, 7, 1, 0, 0, 0);
    let to = from + chrono::Duration::days(20);
    let now = to + chrono::Duration::hours(1);

    let server = MockServer::start(|request| match request.path.as_str() {
        "/v5/execution/list" | "/v5/account/transaction-log" => MockReply::ok(empty_page("list")),
        "/v5/asset/deposit/query-record"
        | "/v5/asset/deposit/query-internal-record"
        | "/v5/asset/withdraw/query-record" => MockReply::ok(empty_page("rows")),
        "/v5/asset/exchange/query-convert-history" => MockReply::ok(json!({ "list": [] })),
        _ => MockReply::status(404, "not found"),
    })
    .await;

    let client = BybitClient::new(&server.base_url, test_credentials(), FixedClock(now))
        .unwrap_or_else(|error| panic!("{error:?}"));
    let sleeper = FakeSleeper::default();
    let batch = client
        .fetch_fills(from, to, &sleeper, &NoSyncProgress)
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    assert!(batch.failure.is_none());

    let requests = server.requests();
    assert_eq!(
        requests
            .iter()
            .filter(|req| req.path == "/v5/execution/list")
            .count(),
        3
    );
    assert_eq!(
        requests
            .iter()
            .filter(|req| req.path == "/v5/account/transaction-log")
            .count(),
        3
    );
    assert_eq!(
        requests
            .iter()
            .filter(|req| req.path == "/v5/asset/deposit/query-record")
            .count(),
        1
    );
}

#[tokio::test]
async fn pacing_retries_and_error_mappings_work_with_fake_sleeper() {
    let now = utc(2026, 8, 20, 10, 0, 0);
    let reset_ms = now.timestamp_millis() + 2_500;
    let far_reset_ms = now.timestamp_millis() + 120_000;
    let script = Arc::new(Mutex::new(VecDeque::from(vec![
        MockReply::status(429, "too many"),
        MockReply::ret_code(10006, "rate limited"),
        MockReply::ok(json!({ "list": [] }))
            .with_header("X-Bapi-Limit-Status", "1")
            .with_header("X-Bapi-Limit-Reset-Timestamp", &reset_ms.to_string()),
        MockReply::ok(json!({ "balance": [] }))
            .with_header("X-Bapi-Limit-Status", "0")
            .with_header("X-Bapi-Limit-Reset-Timestamp", &far_reset_ms.to_string()),
    ])));
    let script_clone = Arc::clone(&script);
    let server = MockServer::start(move |_| {
        script_clone
            .lock()
            .unwrap_or_else(|error| panic!("{error:?}"))
            .pop_front()
            .unwrap_or_else(|| MockReply::status(500, "exhausted"))
    })
    .await;

    let client = BybitClient::new(&server.base_url, test_credentials(), FixedClock(now))
        .unwrap_or_else(|error| panic!("{error:?}"));
    let sleeper = FakeSleeper::default();
    let snapshots = client
        .fetch_wallet_balances(now, &sleeper, &NoSyncProgress)
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    assert_eq!(snapshots.len(), 2);
    assert_eq!(
        sleeper.waits(),
        vec![
            Duration::from_secs(1),
            Duration::from_secs(2),
            Duration::from_millis(2_500),
            MAX_EXCHANGE_RETRY_WAIT,
        ]
    );
}

#[tokio::test]
async fn rate_limit_exhaustion_403_401_clock_skew_and_key_expired_map_precisely() {
    let now = utc(2026, 8, 20, 10, 0, 0);

    let server_10006 = MockServer::start(|_| MockReply::ret_code(10006, "too many visits")).await;
    let client_10006 =
        BybitClient::new(&server_10006.base_url, test_credentials(), FixedClock(now)).unwrap();
    let sleeper_10006 = FakeSleeper::default();
    let err = client_10006
        .fetch_wallet_balances(now, &sleeper_10006, &NoSyncProgress)
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            AppError::Exchange(ref client_err)
                if client_err.kind == ExchangeErrorKind::RateLimited
                    && client_err.retry_after == Some(Duration::from_secs(8))
        ),
        "{err:?}"
    );
    assert_eq!(
        server_10006.requests().len(),
        usize::try_from(MAX_BYBIT_RETRIES + 1).unwrap()
    );
    assert_eq!(
        sleeper_10006.waits(),
        vec![
            Duration::from_secs(1),
            Duration::from_secs(2),
            Duration::from_secs(4),
        ]
    );

    let cases = [
        (
            MockReply::status(403, "forbidden"),
            ExchangeErrorKind::Status(403),
        ),
        (
            MockReply::status(401, "unauthorized"),
            ExchangeErrorKind::Auth,
        ),
        (
            MockReply::ret_code(10002, "timestamp invalid"),
            ExchangeErrorKind::ClockSkew,
        ),
        (
            MockReply::ret_code(33004, "api key expired"),
            ExchangeErrorKind::KeyExpired,
        ),
        (
            MockReply::ret_code(10004, "sign error"),
            ExchangeErrorKind::Auth,
        ),
    ];
    for (reply, expected_kind) in cases {
        let server = MockServer::start(move |_| reply.clone()).await;
        let client =
            BybitClient::new(&server.base_url, test_credentials(), FixedClock(now)).unwrap();
        let sleeper = FakeSleeper::default();
        let err = client
            .fetch_wallet_balances(now, &sleeper, &NoSyncProgress)
            .await
            .unwrap_err();
        assert!(
            matches!(err, AppError::Exchange(ref client_err) if client_err.kind == expected_kind),
            "expected {expected_kind:?}, got {err:?}"
        );
        assert_eq!(server.requests().len(), 1);
        assert!(sleeper.waits().is_empty());
    }
}

#[tokio::test]
async fn partial_sync_failure_persists_completed_slices_and_stops_advancing_cursor() {
    let from = utc(2026, 7, 1, 0, 0, 0);
    let to = from + chrono::Duration::days(20);
    let now = to + chrono::Duration::hours(1);
    let slice_2_start = from + chrono::Duration::days(SHORT_SLICE_DAYS);
    let slice_3_start = from + chrono::Duration::days(SHORT_SLICE_DAYS * 2);

    let server = MockServer::start(move |request| match request.path.as_str() {
        "/v5/user/query-api" => MockReply::ok(valid_api_key_result()),
        "/v5/execution/list" => {
            if request
                .raw_query
                .contains(&format!("startTime={}", from.timestamp_millis()))
            {
                MockReply::ok(json!({
                    "list": [{
                        "execId": "slice1-exec",
                        "orderId": "ord-s1",
                        "symbol": "ETHUSDT",
                        "side": "Buy",
                        "execQty": "1",
                        "execPrice": "2000",
                        "execValue": "2000",
                        "execFee": "0.001",
                        "feeCurrency": "ETH",
                        "execTime": (from + chrono::Duration::hours(2)).timestamp_millis().to_string(),
                        "execType": "Trade"
                    }],
                    "nextPageCursor": ""
                }))
            } else if request
                .raw_query
                .contains(&format!("startTime={}", slice_2_start.timestamp_millis()))
            {
                MockReply::ok(json!({
                    "list": [{
                        "execId": "slice2-exec",
                        "orderId": "ord-s2",
                        "symbol": "ETHUSDT",
                        "side": "Sell",
                        "execQty": "0.5",
                        "execPrice": "2200",
                        "execValue": "1100",
                        "execFee": "1.1",
                        "feeCurrency": "USDT",
                        "execTime": (slice_2_start + chrono::Duration::hours(2)).timestamp_millis().to_string(),
                        "execType": "Trade"
                    }],
                    "nextPageCursor": ""
                }))
            } else if request
                .raw_query
                .contains(&format!("startTime={}", slice_3_start.timestamp_millis()))
            {
                MockReply::status(503, "temporarily down")
            } else {
                MockReply::ok(empty_page("list"))
            }
        }
        _ => MockReply::status(500, "should not be reached"),
    })
    .await;

    let client = BybitClient::new(&server.base_url, test_credentials(), FixedClock(now)).unwrap();
    let store = InMemoryReconciliationStore::default();
    let sleeper = FakeSleeper::default();

    let err = sync_exchange(
        &client,
        &store,
        &FixedClock(now),
        &sleeper,
        &NoSyncProgress,
        from,
        to,
    )
    .await
    .unwrap_err();
    assert!(matches!(
        err,
        AppError::Exchange(ref client_err) if client_err.kind == ExchangeErrorKind::Status(503)
    ));

    let fills = store
        .load_fills(Some(ExchangeId::Bybit), None, None)
        .await
        .unwrap();
    assert_eq!(fills.len(), 2);
    assert_eq!(fills[0].id, "bybit:exec:slice1-exec");
    assert_eq!(fills[1].id, "bybit:exec:slice2-exec");

    let cursors = store
        .load_sync_cursors(Some(ExchangeId::Bybit))
        .await
        .unwrap();
    assert_eq!(cursors.len(), 1);
    assert_eq!(cursors[0].stream, SyncStream::SpotExecutions);
    assert_eq!(cursors[0].synced_from, from);
    assert_eq!(cursors[0].synced_to, slice_3_start);

    let requested_paths: Vec<String> = server.requests().into_iter().map(|req| req.path).collect();
    assert!(!requested_paths.contains(&"/v5/account/transaction-log".to_string()));
    assert!(!requested_paths.contains(&"/v5/account/wallet-balance".to_string()));
}

#[tokio::test]
async fn convert_history_auth_failure_is_skipped_as_optional_stream() {
    let from = utc(2026, 7, 1, 0, 0, 0);
    let to = from + chrono::Duration::days(2);
    let now = to + chrono::Duration::hours(1);

    let server = MockServer::start(|request| match request.path.as_str() {
        "/v5/user/query-api" => MockReply::ok(valid_api_key_result()),
        "/v5/execution/list" | "/v5/account/transaction-log" => MockReply::ok(empty_page("list")),
        "/v5/asset/deposit/query-record"
        | "/v5/asset/deposit/query-internal-record"
        | "/v5/asset/withdraw/query-record" => MockReply::ok(empty_page("rows")),
        "/v5/asset/exchange/query-convert-history" => {
            MockReply::ret_code(10005, "permission denied")
        }
        "/v5/account/wallet-balance" => MockReply::ok(json!({ "list": [] })),
        "/v5/asset/transfer/query-account-coins-balance" => MockReply::ok(json!({ "balance": [] })),
        _ => MockReply::status(404, "not found"),
    })
    .await;

    let client = BybitClient::new(&server.base_url, test_credentials(), FixedClock(now)).unwrap();
    let store = InMemoryReconciliationStore::default();
    let report = sync_exchange(
        &client,
        &store,
        &FixedClock(now),
        &FakeSleeper::default(),
        &NoSyncProgress,
        from,
        to,
    )
    .await
    .unwrap();
    assert!(!report.streams_synced.contains(&SyncStream::Convert));
    assert!(report.streams_synced.contains(&SyncStream::SpotExecutions));
    assert!(report.streams_synced.contains(&SyncStream::WalletBalances));
}

#[test]
fn parsers_handle_rebate_clamping_cross_pairs_tx_log_converts_and_balances() {
    let imported_at = utc(2026, 8, 10, 12, 0, 0);
    let ts_ms = utc(2026, 8, 5, 9, 0, 0).timestamp_millis();

    assert_eq!(
        split_symbol("ETHBTC"),
        Some(("ETH".to_string(), "BTC".to_string()))
    );
    assert_eq!(
        split_symbol("1000PEPEUSDT"),
        Some(("1000PEPE".to_string(), "USDT".to_string()))
    );

    let execs = execution_page(
        &json!({
            "list": [
                {
                    "execId": "rebate-1",
                    "orderId": "ord-r",
                    "symbol": "BTCUSDT",
                    "side": "Sell",
                    "execQty": "0.5",
                    "execPrice": "60000",
                    "execValue": "30000",
                    "execFee": "-2.5",
                    "feeCurrency": "USDT",
                    "execTime": ts_ms.to_string(),
                    "execType": "Trade"
                },
                {
                    "execId": "cross-1",
                    "orderId": "ord-c",
                    "symbol": "ETHBTC",
                    "side": "Buy",
                    "execQty": "2",
                    "execPrice": "0.05",
                    "execValue": "0.1",
                    "execFee": "0.002",
                    "feeCurrency": "ETH",
                    "execTime": ts_ms.to_string(),
                    "execType": "Trade"
                },
                {
                    "execId": "funding-skip",
                    "orderId": "ord-f",
                    "symbol": "BTCUSDT",
                    "side": "Buy",
                    "execQty": "1",
                    "execPrice": "1",
                    "execTime": ts_ms.to_string(),
                    "execType": "Funding"
                }
            ],
            "nextPageCursor": ""
        }),
        imported_at,
    )
    .unwrap();
    assert_eq!(execs.fills.len(), 3);
    assert_eq!(execs.fills[0].id, "bybit:exec:rebate-1");
    assert_eq!(execs.fills[0].fee, Decimal::ZERO);
    assert_eq!(execs.fills[0].raw["execFee"], "-2.5");
    assert_eq!(execs.fills[1].id, "bybit:exec:cross-1:out");
    assert_eq!(execs.fills[1].kind, FillKind::Convert);
    assert_eq!(execs.fills[1].asset, "BTC");
    assert_eq!(execs.fills[1].side, Some(TradeSide::Sell));
    assert_eq!(execs.fills[1].quantity, decimal("0.1"));
    assert_eq!(execs.fills[1].fee, Decimal::ZERO);
    assert_eq!(execs.fills[2].id, "bybit:exec:cross-1:in");
    assert_eq!(execs.fills[2].kind, FillKind::Convert);
    assert_eq!(execs.fills[2].asset, "ETH");
    assert_eq!(execs.fills[2].side, Some(TradeSide::Buy));
    assert_eq!(execs.fills[2].quantity, decimal("2"));
    assert_eq!(execs.fills[2].fee, decimal("0.002"));
    assert_eq!(execs.fills[2].fee_asset.as_deref(), Some("ETH"));

    let tx_log = transaction_page(
        &json!({
            "list": [
                { "id": "tx-trade", "type": "TRADE", "currency": "BTC", "change": "0.5", "transactionTime": ts_ms.to_string() },
                { "id": "tx-in", "type": "TRANSFER_IN", "currency": "USDT", "change": "500", "transactionTime": ts_ms.to_string() },
                { "id": "tx-out", "type": "TRANSFER_OUT", "currency": "USDT", "change": "-200", "transactionTime": ts_ms.to_string() },
                { "id": "tx-sell", "type": "CURRENCY_SELL", "currency": "SOL", "change": "-3", "orderId": "conv-1", "transactionTime": ts_ms.to_string() },
                { "id": "tx-buy", "type": "CURRENCY_BUY", "currency": "ETH", "change": "0.2", "orderId": "conv-1", "transactionTime": ts_ms.to_string() }
            ]
        }),
        imported_at,
    )
    .unwrap();
    assert_eq!(tx_log.fills.len(), 5);
    assert_eq!(tx_log.fills[0].kind, FillKind::Other);
    assert_eq!(tx_log.fills[1].kind, FillKind::InternalTransfer);
    assert_eq!(tx_log.fills[2].kind, FillKind::InternalTransfer);
    assert_eq!(tx_log.fills[3].kind, FillKind::Convert);
    assert_eq!(tx_log.fills[3].side, Some(TradeSide::Sell));
    assert_eq!(tx_log.fills[4].kind, FillKind::Convert);
    assert_eq!(tx_log.fills[4].side, Some(TradeSide::Buy));

    let from = utc(2026, 8, 1, 0, 0, 0);
    let to = utc(2026, 8, 10, 0, 0, 0);
    let (converts, raw_count) = convert_page(
        &json!({
            "list": [
                {
                    "exchangeTxId": "uta-skip",
                    "accountType": "eb_convert_uta",
                    "exchangeStatus": "success",
                    "fromCoin": "BTC",
                    "fromAmount": "0.1",
                    "toCoin": "ETH",
                    "toAmount": "2",
                    "createdAt": ts_ms.to_string()
                },
                {
                    "exchangeTxId": "fund-ok",
                    "accountType": "eb_convert_funding",
                    "exchangeStatus": "Success",
                    "fromCoin": "SOL",
                    "fromAmount": "4",
                    "toCoin": "ETH",
                    "toAmount": "0.25",
                    "createdAt": ts_ms.to_string()
                },
                {
                    "exchangeTxId": "out-of-range",
                    "accountType": "eb_convert_funding",
                    "exchangeStatus": "success",
                    "fromCoin": "SOL",
                    "fromAmount": "1",
                    "toCoin": "ETH",
                    "toAmount": "0.05",
                    "createdAt": utc(2026, 7, 1, 0, 0, 0).timestamp_millis().to_string()
                }
            ]
        }),
        from,
        to,
        imported_at,
    )
    .unwrap();
    assert_eq!(raw_count, 3);
    assert_eq!(converts.len(), 2);
    assert_eq!(converts[0].id, "bybit:convert:fund-ok:out");
    assert_eq!(converts[0].account_scope, AccountScope::Fund);
    assert_eq!(converts[0].asset, "SOL");
    assert_eq!(converts[1].id, "bybit:convert:fund-ok:in");
    assert_eq!(converts[1].asset, "ETH");

    let deposits = deposit_page(
        &json!({
            "rows": [
                { "id": "dep-1", "coin": "USDT", "amount": "1000", "status": 3, "successAt": ts_ms.to_string(), "txID": "0xabc" },
                { "id": "dep-pending", "coin": "USDT", "amount": "500", "status": 1, "successAt": ts_ms.to_string() }
            ]
        }),
        imported_at,
    )
    .unwrap();
    assert_eq!(deposits.fills.len(), 1);
    assert_eq!(deposits.fills[0].id, "bybit:deposit:dep-1");

    let internal_deposits = internal_deposit_page(
        &json!({
            "rows": [
                { "txID": "int-1", "coin": "USDT", "amount": "250", "status": 2, "createdTime": (ts_ms / 1000).to_string() },
                { "txID": "int-fail", "coin": "USDT", "amount": "100", "status": 3, "createdTime": (ts_ms / 1000).to_string() }
            ]
        }),
        imported_at,
    )
    .unwrap();
    assert_eq!(internal_deposits.fills.len(), 1);
    assert_eq!(
        internal_deposits.fills[0].id,
        "bybit:internal_deposit:int-1"
    );

    let withdrawals = withdraw_page(
        &json!({
            "rows": [
                { "withdrawId": "w-1", "coin": "USDT", "amount": "300", "withdrawFee": "1", "status": "Success", "updateTime": ts_ms.to_string() },
                { "withdrawId": "w-pending", "coin": "USDT", "amount": "100", "withdrawFee": "1", "status": "Pending", "updateTime": ts_ms.to_string() }
            ]
        }),
        imported_at,
    )
    .unwrap();
    assert_eq!(withdrawals.fills.len(), 1);
    assert_eq!(withdrawals.fills[0].id, "bybit:withdraw:w-1");
    assert_eq!(withdrawals.fills[0].fee, Decimal::ONE);

    let unified = unified_balances(&json!({
        "list": [{
            "coin": [
                { "coin": "usdt", "walletBalance": "400" },
                { "coin": "BTC", "walletBalance": "0" }
            ]
        }]
    }))
    .unwrap();
    assert_eq!(unified.len(), 1);
    assert_eq!(unified.get("USDT"), Some(&decimal("400")));

    let fund = fund_balances(&json!({
        "balance": [
            { "coin": "SOL", "walletBalance": "12.5" },
            { "coin": "ETH", "walletBalance": "0.0000" }
        ]
    }))
    .unwrap();
    assert_eq!(fund.len(), 1);
    assert_eq!(fund.get("SOL"), Some(&decimal("12.5")));

    let soon_info = api_key_info(
        &json!({
            "readOnly": 1,
            "uta": 1,
            "expiredAt": "2026-08-20T12:00:00Z",
            "ips": ["198.51.100.7"],
            "permissions": { "Spot": ["SpotTrade"], "Wallet": ["AccountTransfer"] }
        }),
        imported_at,
    )
    .unwrap();
    assert!(soon_info.read_only);
    assert!(soon_info.is_unified_account);
    assert!(soon_info.expires_soon);
    assert!(soon_info.has_ip_restriction);

    let open_ip_info = api_key_info(
        &json!({
            "readOnly": 1,
            "uta": 1,
            "expiredAt": "2027-01-01T00:00:00Z",
            "ips": ["*"],
            "permissions": { "Spot": ["SpotTrade"] }
        }),
        imported_at,
    )
    .unwrap();
    assert!(!open_ip_info.expires_soon);
    assert!(!open_ip_info.has_ip_restriction);
}
