use std::collections::BTreeMap;
use std::time::Duration as StdDuration;

use adapter_prices::{BinanceClient, CoinGeckoClient, HttpLimits};
use chrono::{DateTime, Duration, TimeZone, Utc};
use ledger_app::{
    hour_floor, refresh_prices, Clock, FallbackPriceSource, HourlyClose, InMemoryPriceStore,
    PriceFailureKind, PriceRefreshReport, PriceStore, RefreshOutcome, SystemSleeper, BACKFILL_DAYS,
};
use rust_decimal::Decimal;
use secrecy::SecretString;
use tokio::net::TcpListener;

mod support;

use support::{fast_limits, query_value, MockResponse, MockServer};

const HOUR_MS: i64 = 3_600_000;

struct FixedClock(DateTime<Utc>);

impl Clock for FixedClock {
    fn now(&self) -> DateTime<Utc> {
        self.0
    }
}

fn clock() -> FixedClock {
    FixedClock(
        Utc.with_ymd_and_hms(2026, 6, 15, 10, 37, 0)
            .single()
            .unwrap_or_else(|| panic!("nilai kosong")),
    )
}

fn last_complete_hour_kline(close: &str) -> Vec<u8> {
    let open_time = (hour_floor(clock().now()) - Duration::hours(1)).timestamp_millis();
    serde_json::to_vec(&serde_json::json!([[
        open_time,
        "1.0",
        "2.0",
        "0.5",
        close,
        "10.0",
        open_time + HOUR_MS - 1,
        "10.0",
        3,
        "5.0",
        "5.0",
        "0"
    ]]))
    .unwrap_or_else(|error| panic!("{error:?}"))
}

fn btc_outcome(report: &PriceRefreshReport) -> &RefreshOutcome {
    assert_eq!(report.assets.len(), 1, "{report:?}");
    assert_eq!(report.assets[0].asset, "BTC");
    &report.assets[0].outcome
}

async fn refresh_binance_at(base_url: &str, limits: HttpLimits) -> PriceRefreshReport {
    let binance = BinanceClient::new(base_url, limits).unwrap_or_else(|error| panic!("{error:?}"));
    refresh_prices(
        &InMemoryPriceStore::default(),
        &binance,
        &clock(),
        &SystemSleeper,
        &[],
        &BTreeMap::new(),
    )
    .await
    .unwrap_or_else(|error| panic!("{error:?}"))
}

fn assert_failed(outcome: &RefreshOutcome, expected_kind: PriceFailureKind, expected_retry: bool) {
    match outcome {
        RefreshOutcome::Failed {
            kind,
            retryable,
            detail,
        } => {
            assert_eq!(*kind, expected_kind, "{detail}");
            assert_eq!(*retryable, expected_retry, "{detail}");
            assert!(detail.len() < 300, "{} byte: {detail}", detail.len());
        }
        other => panic!("seharusnya gagal {expected_kind:?}: {other:?}"),
    }
}

#[tokio::test]
async fn http_failures_reach_the_report_with_their_kind_and_retry_hint() {
    let huge = "9".repeat(100_000);
    let cases = [
        (
            MockResponse::json(429, "{}").header("Retry-After", "5"),
            PriceFailureKind::RateLimited,
            true,
        ),
        (
            MockResponse::json(418, "{}"),
            PriceFailureKind::RateLimited,
            true,
        ),
        (
            MockResponse::json(500, "{}"),
            PriceFailureKind::Status(500),
            true,
        ),
        (
            MockResponse::json(502, "{}"),
            PriceFailureKind::Status(502),
            true,
        ),
        (
            MockResponse::json(404, "{}"),
            PriceFailureKind::Status(404),
            false,
        ),
        (
            MockResponse::json(400, "{\"code\":-1100,\"msg\":\"Illegal characters\"}"),
            PriceFailureKind::Status(400),
            false,
        ),
        (
            MockResponse::json(200, "bukan json"),
            PriceFailureKind::Malformed,
            false,
        ),
        (
            MockResponse::json(200, format!("[[{huge}]]")),
            PriceFailureKind::Malformed,
            false,
        ),
        (
            MockResponse::json(200, last_complete_hour_kline("10000000000")),
            PriceFailureKind::Rejected,
            false,
        ),
    ];
    for (response, kind, retryable) in cases {
        let server = MockServer::start(vec![response]).await;
        let report = refresh_binance_at(&server.base_url, fast_limits()).await;
        assert_failed(btc_outcome(&report), kind, retryable);
    }

    let server = MockServer::start(vec![MockResponse::json(
        200,
        last_complete_hour_kline("60000.5"),
    )])
    .await;
    let report = refresh_binance_at(&server.base_url, fast_limits()).await;
    assert!(
        matches!(
            btc_outcome(&report),
            RefreshOutcome::Stored { inserted: 1, .. }
        ),
        "{report:?}"
    );
}

#[tokio::test]
async fn timeouts_and_refused_connections_are_retryable_network_failures() {
    let mut slow = MockResponse::json(200, "[]");
    slow.delay = StdDuration::from_secs(3);
    let server = MockServer::start(vec![slow]).await;
    let short_timeout = HttpLimits {
        timeout: StdDuration::from_millis(300),
        ..fast_limits()
    };
    let report = refresh_binance_at(&server.base_url, short_timeout).await;
    assert_failed(btc_outcome(&report), PriceFailureKind::Network, true);

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    let closed = format!(
        "http://{}",
        listener
            .local_addr()
            .unwrap_or_else(|error| panic!("{error:?}"))
    );
    drop(listener);
    let report = refresh_binance_at(&closed, fast_limits()).await;
    assert_failed(btc_outcome(&report), PriceFailureKind::Network, true);
}

async fn store_with_btc_up_to_date() -> InMemoryPriceStore {
    let store = InMemoryPriceStore::default();
    store
        .insert_closes(
            "BTC",
            "binance",
            &[HourlyClose {
                hour_start: hour_floor(clock().now()) - Duration::hours(1),
                close: Decimal::ONE,
            }],
        )
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    store
}

#[tokio::test]
async fn coingecko_fallback_uses_only_mapped_ids_and_never_leaks_the_key() {
    let key = "demo-key-SECRET-555";
    let invalid_symbol = || MockResponse::json(400, "{\"code\":-1121,\"msg\":\"Invalid symbol.\"}");
    let binance_server = MockServer::start(vec![invalid_symbol(), invalid_symbol()]).await;
    let coingecko_server = MockServer::start(vec![
        MockResponse::json(
            200,
            "[{\"id\":\"beta-one\",\"symbol\":\"bbb\",\"name\":\"Beta One\"}]",
        ),
        MockResponse::json(500, key),
    ])
    .await;
    let source = FallbackPriceSource {
        primary: BinanceClient::new(&binance_server.base_url, fast_limits()).unwrap(),
        fallback: CoinGeckoClient::new(
            &coingecko_server.base_url,
            fast_limits(),
            Some(SecretString::from(key.to_string())),
        )
        .unwrap(),
    };
    let coin_ids: BTreeMap<String, String> = [("AAA".to_string(), "alpha-token".to_string())]
        .into_iter()
        .collect();
    let refresh_one = |asset: &str| {
        let names = vec![asset.to_string()];
        let source = &source;
        let coin_ids = &coin_ids;
        async move {
            refresh_prices(
                &store_with_btc_up_to_date().await,
                source,
                &clock(),
                &SystemSleeper,
                &names,
                coin_ids,
            )
            .await
            .unwrap_or_else(|error| panic!("{error:?}"))
        }
    };
    let outcome_of = |report: &PriceRefreshReport, asset: &str| {
        report
            .assets
            .iter()
            .find(|refresh| refresh.asset == asset)
            .map(|refresh| refresh.outcome.clone())
            .unwrap_or_else(|| panic!("{asset} tidak ada"))
    };

    let unmapped = refresh_one("BBB").await;
    assert_eq!(outcome_of(&unmapped, "BTC"), RefreshOutcome::UpToDate);
    assert!(
        matches!(
            outcome_of(&unmapped, "BBB"),
            RefreshOutcome::NeedsCoinId { candidates }
                if candidates.len() == 1 && candidates[0].id == "beta-one"
        ),
        "{unmapped:?}"
    );
    let mapped = refresh_one("AAA").await;
    assert_failed(
        &outcome_of(&mapped, "AAA"),
        PriceFailureKind::Status(500),
        true,
    );

    let requests = coingecko_server.requests();
    assert_eq!(requests.len(), 2);
    assert!(requests[0].starts_with("GET /coins/list "));
    assert!(requests[1].starts_with("GET /coins/alpha-token/market_chart/range?"));
    let binance_requests = binance_server.requests();
    assert_eq!(binance_requests.len(), 1);
    assert_eq!(
        query_value(&binance_requests[0], "symbol").as_deref(),
        Some("BBBUSDT")
    );
    for text in [format!("{unmapped:?}"), format!("{mapped:?}")] {
        assert!(!text.contains("SECRET"), "{text}");
    }
}

#[tokio::test]
async fn a_rate_limited_backfill_keeps_its_first_chunks_and_resumes_after_them() {
    let store = store_with_btc_up_to_date().await;
    let backfill_start = hour_floor(clock().now()) - Duration::days(BACKFILL_DAYS);
    let point_ms = (backfill_start + Duration::hours(2)).timestamp_millis();
    let first_chunk =
        format!("{{\"prices\":[[{point_ms},1.5]],\"market_caps\":[],\"total_volumes\":[]}}");
    let coin_ids: BTreeMap<String, String> = [("AAA".to_string(), "alpha-token".to_string())]
        .into_iter()
        .collect();
    let names = vec!["AAA".to_string()];
    let refresh_with = |server: &MockServer| {
        let source = CoinGeckoClient::new(&server.base_url, fast_limits(), None).unwrap();
        let (store, names, coin_ids) = (&store, &names, &coin_ids);
        async move {
            refresh_prices(store, &source, &clock(), &SystemSleeper, names, coin_ids)
                .await
                .unwrap_or_else(|error| panic!("{error:?}"))
        }
    };

    let limited = MockServer::start(vec![
        MockResponse::json(200, first_chunk),
        MockResponse::json(429, "{}"),
    ])
    .await;
    let report = refresh_with(&limited).await;
    let aaa = report
        .assets
        .iter()
        .find(|refresh| refresh.asset == "AAA")
        .unwrap();
    assert!(
        matches!(aaa.outcome, RefreshOutcome::Stored { inserted: 1, .. }),
        "{report:?}"
    );
    assert_eq!(limited.requests().len(), 2);
    let kept = store.latest_close("AAA").await.unwrap().unwrap();

    let resumed = MockServer::start(vec![MockResponse::json(429, "{}")]).await;
    refresh_with(&resumed).await;
    let requests = resumed.requests();
    assert_eq!(requests.len(), 1);
    let from = kept.hour_start + Duration::hours(2) - Duration::minutes(10);
    assert_eq!(
        query_value(&requests[0], "from"),
        Some(from.timestamp().to_string())
    );
}
