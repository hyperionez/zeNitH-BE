use std::str::FromStr;
use std::time::Duration as StdDuration;

use adapter_prices::{
    binance_pair, parse_klines, BinanceClient, HttpLimits, PriceFetchError, BINANCE_SOURCE,
    KLINES_PAGE_LIMIT, LISTING_PROBE_MAX_BODY_BYTES,
};
use chrono::{DateTime, Duration, TimeZone, Utc};
use ledger_app::{AppError, HourRange, PriceFailureKind, PriceLookup, PriceSource};
use rust_decimal::Decimal;

mod support;

use support::{fast_limits, fixture, query_value, MockResponse, MockServer};

const HOUR_MS: i64 = 3_600_000;

fn hour(day: u32, hour: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 6, day, hour, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("nilai kosong"))
}

fn kline(open_time: i64, close: &str) -> serde_json::Value {
    serde_json::json!([
        open_time,
        "1.0",
        "2.0",
        "0.5",
        close,
        "10.0",
        open_time.saturating_add(HOUR_MS - 1),
        "10.0",
        3,
        "5.0",
        "5.0",
        "0"
    ])
}

fn klines_body(rows: &[serde_json::Value]) -> Vec<u8> {
    serde_json::to_vec(rows).unwrap_or_else(|error| panic!("{error:?}"))
}

fn client(server: &MockServer) -> BinanceClient {
    BinanceClient::new(&server.base_url, fast_limits()).unwrap_or_else(|error| panic!("{error:?}"))
}

#[test]
fn recorded_fixture_parses_into_hourly_closes() {
    let closes = parse_klines(&fixture("binance_klines.json")).unwrap();
    assert_eq!(closes.len(), 3);
    assert_eq!(closes[0].hour_start, hour(1, 0));
    assert_eq!(closes[2].hour_start, hour(1, 2));
    assert_eq!(closes[1].close, Decimal::from_str("101.75").unwrap());
    assert_eq!(closes[2].close, Decimal::from_str("98.125").unwrap());
    assert!(parse_klines(b"[]").unwrap().is_empty());
}

#[test]
fn rows_with_the_wrong_shape_or_types_are_rejected() {
    let start = hour(1, 0).timestamp_millis();
    let mut too_short = kline(start, "1");
    too_short.as_array_mut().unwrap().pop();
    let mut too_long = kline(start, "1");
    too_long
        .as_array_mut()
        .unwrap()
        .push(serde_json::json!("extra"));
    let mut numeric_close = kline(start, "1");
    numeric_close[4] = serde_json::json!(1.5);
    let mut string_time = kline(start, "1");
    string_time[0] = serde_json::json!(start.to_string());
    let mut float_time = kline(start, "1");
    float_time[0] = serde_json::json!(1.5);
    for row in [too_short, too_long, numeric_close, string_time, float_time] {
        assert!(
            matches!(
                parse_klines(&klines_body(std::slice::from_ref(&row))),
                Err(PriceFetchError::Malformed(_))
            ),
            "{row}"
        );
    }
    for body in [
        b"{}".as_slice(),
        b"null",
        b"[[]]",
        b"[1,2,3]",
        b"{\"code\":0}",
        b"<html>",
        b"",
        b"[[1780272000000",
    ] {
        assert!(matches!(
            parse_klines(body),
            Err(PriceFetchError::Malformed(_))
        ));
    }
}

#[test]
fn non_positive_or_non_numeric_closes_are_rejected() {
    let start = hour(1, 0).timestamp_millis();
    for close in [
        "0",
        "0.00000000",
        "-1",
        "NaN",
        "inf",
        "",
        " 1",
        "1,5",
        "99999999999999999999999999999999",
    ] {
        assert!(
            matches!(
                parse_klines(&klines_body(&[kline(start, close)])),
                Err(PriceFetchError::Malformed(_))
            ),
            "{close}"
        );
    }
}

#[test]
fn timestamp_gaps_are_kept_but_misalignment_duplicates_and_disorder_are_rejected() {
    let start = hour(1, 0).timestamp_millis();
    let gapped = parse_klines(&klines_body(&[
        kline(start, "1"),
        kline(start + 5 * HOUR_MS, "2"),
    ]))
    .unwrap();
    assert_eq!(gapped.len(), 2);

    let mut wrong_close_time = kline(start, "1");
    wrong_close_time[6] = serde_json::json!(start + HOUR_MS);
    let cases = [
        vec![kline(start + 1000, "1")],
        vec![wrong_close_time],
        vec![kline(start, "1"), kline(start, "2")],
        vec![kline(start + HOUR_MS, "1"), kline(start, "2")],
        vec![kline(i64::MAX - (i64::MAX % HOUR_MS), "1")],
    ];
    for rows in cases {
        assert!(matches!(
            parse_klines(&klines_body(&rows)),
            Err(PriceFetchError::Malformed(_))
        ));
    }
}

#[test]
fn pairs_are_usdt_quoted_and_symbols_are_validated() {
    assert_eq!(binance_pair("BTC").unwrap(), "BTCUSDT");
    for asset in [
        "USDT",
        "btc",
        "",
        "BTC&symbol=ETH",
        "BTC/USDT",
        "ABCDEFGHIJKLMNOPQRSTUV",
    ] {
        assert!(
            matches!(binance_pair(asset), Err(PriceFetchError::InvalidAsset(_))),
            "{asset}"
        );
    }
}

#[test]
fn only_https_or_loopback_base_urls_are_accepted() {
    for base_url in [
        "http://api.binance.com",
        "ftp://127.0.0.1",
        "not a url",
        "https://user:pass@api.binance.com",
        "https://:rahasia-sandi@api.binance.com",
        "http://:rahasia-sandi@127.0.0.1:9",
        "https://api.binance.com/?x=1",
    ] {
        assert!(
            matches!(
                BinanceClient::new(base_url, HttpLimits::binance()),
                Err(PriceFetchError::InsecureBaseUrl(_))
            ),
            "{base_url}"
        );
    }
    BinanceClient::public().unwrap();
    BinanceClient::new("http://127.0.0.1:9", HttpLimits::binance()).unwrap();
    let password_only = BinanceClient::new(
        "https://:rahasia-sandi@api.binance.com",
        HttpLimits::binance(),
    )
    .unwrap_err()
    .to_string();
    assert!(!password_only.contains("rahasia-sandi"), "{password_only}");
}

#[test]
fn megabyte_hostile_text_is_clipped_in_error_messages() {
    let start = hour(1, 0).timestamp_millis();
    let huge = "9".repeat(1024 * 1024);
    let not_a_number = format!("1{}", "x".repeat(1024 * 1024));
    let mut wrong_type = kline(start, "1");
    wrong_type[1] = serde_json::Value::String(huge.clone());
    wrong_type[0] = serde_json::Value::String(huge.clone());
    for body in [
        klines_body(&[kline(start, &huge)]),
        klines_body(&[kline(start, &not_a_number)]),
        klines_body(&[wrong_type]),
    ] {
        let error = parse_klines(&body).unwrap_err();
        assert!(matches!(error, PriceFetchError::Malformed(_)), "{error:?}");
        let message = error.to_string();
        assert!(message.len() < 200, "{} byte", message.len());
    }
    let multibyte = "é".repeat(512 * 1024);
    let error = parse_klines(&klines_body(&[kline(start, &multibyte)]))
        .unwrap_err()
        .to_string();
    assert_eq!(
        error.matches('é').count(),
        ledger_app::MAX_UNTRUSTED_TEXT_CHARS
    );
}

#[tokio::test]
async fn full_pages_are_followed_until_the_range_is_covered() {
    let start = hour(1, 0);
    let range = HourRange::new(start, start + Duration::hours(1003)).unwrap();
    let first_page: Vec<_> = (0..i64::try_from(KLINES_PAGE_LIMIT).unwrap())
        .map(|offset| kline(start.timestamp_millis() + offset * HOUR_MS, "1.5"))
        .collect();
    let second_page: Vec<_> = (1000..1003)
        .map(|offset| kline(start.timestamp_millis() + offset * HOUR_MS, "2.5"))
        .collect();
    let server = MockServer::start(vec![
        MockResponse::json(200, klines_body(&first_page)),
        MockResponse::json(200, klines_body(&second_page)),
    ])
    .await;

    let closes = client(&server)
        .fetch_hourly_closes("BTC", range)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(closes.len(), 1003);
    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    assert!(requests[0].starts_with("GET /api/v3/klines?"));
    assert_eq!(
        query_value(&requests[0], "symbol").as_deref(),
        Some("BTCUSDT")
    );
    assert_eq!(query_value(&requests[0], "interval").as_deref(), Some("1h"));
    assert_eq!(
        query_value(&requests[0], "startTime"),
        Some(start.timestamp_millis().to_string())
    );
    assert_eq!(
        query_value(&requests[0], "endTime"),
        Some((range.end().timestamp_millis() - 1).to_string())
    );
    assert_eq!(
        query_value(&requests[1], "startTime"),
        Some((start.timestamp_millis() + 1000 * HOUR_MS).to_string())
    );
}

#[tokio::test]
async fn a_short_page_ends_the_fetch_and_rows_outside_the_range_are_rejected() {
    let start = hour(1, 0);
    let range = HourRange::new(start, start + Duration::hours(10)).unwrap();
    let server = MockServer::start(vec![
        MockResponse::json(
            200,
            klines_body(&[kline(start.timestamp_millis() + 2 * HOUR_MS, "3")]),
        ),
        MockResponse::json(
            200,
            klines_body(&[kline(range.end().timestamp_millis(), "3")]),
        ),
        MockResponse::json(
            200,
            klines_body(&[kline(start.timestamp_millis() - HOUR_MS, "3")]),
        ),
    ])
    .await;
    let binance = client(&server);

    let closes = binance
        .fetch_hourly_closes("BTC", range)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(closes.len(), 1);
    for _ in 0..2 {
        assert!(matches!(
            binance.fetch_hourly_closes("BTC", range).await,
            Err(PriceFetchError::Malformed(_))
        ));
    }
    assert_eq!(server.requests().len(), 3);
}

#[tokio::test]
async fn unknown_symbols_are_unavailable_but_other_errors_are_errors() {
    let range = HourRange::new(hour(1, 0), hour(1, 5)).unwrap();
    let server = MockServer::start(vec![
        MockResponse::json(400, fixture("binance_invalid_symbol.json")),
        MockResponse::json(400, "{\"code\":-1100,\"msg\":\"Illegal characters\"}"),
        MockResponse::json(500, "{}"),
        MockResponse::json(451, "{}"),
        MockResponse::json(302, "").header("Location", "https://example.invalid/"),
    ])
    .await;
    let binance = client(&server);

    assert_eq!(
        binance.fetch_hourly_closes("ZZZ", range).await.unwrap(),
        None
    );
    for status in [400, 500, 451, 302] {
        assert_eq!(
            binance.fetch_hourly_closes("BTC", range).await,
            Err(PriceFetchError::Status { status })
        );
    }
}

#[tokio::test]
async fn rate_limits_start_a_cooldown_that_sends_no_further_requests() {
    let range = HourRange::new(hour(1, 0), hour(1, 5)).unwrap();
    let server = MockServer::start(vec![
        MockResponse::json(429, "{}").header("Retry-After", "30"),
        MockResponse::json(200, "[]"),
    ])
    .await;
    let binance = client(&server);

    assert_eq!(
        binance.fetch_hourly_closes("BTC", range).await,
        Err(PriceFetchError::RateLimited {
            retry_after: StdDuration::from_secs(30)
        })
    );
    assert!(matches!(
        binance.fetch_hourly_closes("ETH", range).await,
        Err(PriceFetchError::RateLimited { retry_after }) if retry_after <= StdDuration::from_secs(30)
    ));
    assert_eq!(server.requests().len(), 1);
}

#[tokio::test]
async fn requests_queued_behind_a_rate_limited_one_never_reach_the_server() {
    let range = HourRange::new(hour(1, 0), hour(1, 5)).unwrap();
    let server = MockServer::start(vec![
        MockResponse::json(429, "{}").header("Retry-After", "30"),
        MockResponse::json(200, "[]"),
        MockResponse::json(200, "[]"),
    ])
    .await;
    let binance = BinanceClient::new(
        &server.base_url,
        HttpLimits {
            min_request_interval: StdDuration::from_millis(400),
            ..fast_limits()
        },
    )
    .unwrap();

    let (first, second, third) = tokio::join!(
        binance.fetch_hourly_closes("BTC", range),
        binance.fetch_hourly_closes("ETH", range),
        binance.fetch_hourly_closes("SOL", range),
    );

    assert_eq!(
        first,
        Err(PriceFetchError::RateLimited {
            retry_after: StdDuration::from_secs(30)
        })
    );
    for queued in [second, third] {
        assert!(
            matches!(queued, Err(PriceFetchError::RateLimited { retry_after }) if retry_after <= StdDuration::from_secs(30)),
            "{queued:?}"
        );
    }
    assert_eq!(server.requests().len(), 1);
}

#[tokio::test]
async fn ip_bans_and_absurd_retry_after_values_are_capped() {
    let range = HourRange::new(hour(1, 0), hour(1, 5)).unwrap();
    let server = MockServer::start(vec![
        MockResponse::json(418, "{}").header("Retry-After", "999999999")
    ])
    .await;

    assert_eq!(
        client(&server).fetch_hourly_closes("BTC", range).await,
        Err(PriceFetchError::RateLimited {
            retry_after: fast_limits().max_cooldown
        })
    );
    let server = MockServer::start(vec![
        MockResponse::json(429, "{}").header("Retry-After", "soon")
    ])
    .await;
    assert_eq!(
        client(&server).fetch_hourly_closes("BTC", range).await,
        Err(PriceFetchError::RateLimited {
            retry_after: fast_limits().default_cooldown
        })
    );
}

#[tokio::test]
async fn slow_responses_time_out() {
    let range = HourRange::new(hour(1, 0), hour(1, 5)).unwrap();
    let mut slow = MockResponse::json(200, "[]");
    slow.delay = StdDuration::from_secs(3);
    let server = MockServer::start(vec![slow]).await;
    let limits = HttpLimits {
        timeout: StdDuration::from_millis(300),
        ..fast_limits()
    };

    let outcome = BinanceClient::new(&server.base_url, limits)
        .unwrap()
        .fetch_hourly_closes("BTC", range)
        .await;

    assert_eq!(outcome, Err(PriceFetchError::Timeout));
}

#[tokio::test]
async fn oversized_bodies_are_refused_with_or_without_a_declared_length() {
    let range = HourRange::new(hour(1, 0), hour(1, 5)).unwrap();
    let huge = vec![b' '; fast_limits().max_body_bytes + 1];
    let mut streamed = MockResponse::json(200, huge.clone());
    streamed.declare_length = false;
    let server = MockServer::start(vec![MockResponse::json(200, huge), streamed]).await;
    let binance = client(&server);

    for _ in 0..2 {
        assert_eq!(
            binance.fetch_hourly_closes("BTC", range).await,
            Err(PriceFetchError::TooLarge {
                limit: fast_limits().max_body_bytes
            })
        );
    }
}

#[tokio::test]
async fn invalid_symbols_never_reach_the_network() {
    let server = MockServer::start(Vec::new()).await;
    let range = HourRange::new(hour(1, 0), hour(1, 5)).unwrap();
    let binance = client(&server);

    assert!(matches!(
        binance.fetch_hourly_closes("BTC&x=1", range).await,
        Err(PriceFetchError::InvalidAsset(_))
    ));
    assert!(server.requests().is_empty());
}

#[tokio::test]
async fn the_port_reports_the_source_and_maps_errors() {
    let range = HourRange::new(hour(1, 0), hour(1, 3)).unwrap();
    let server = MockServer::start(vec![
        MockResponse::json(200, fixture("binance_klines.json")),
        MockResponse::json(400, fixture("binance_invalid_symbol.json")),
        MockResponse::json(500, "{}"),
    ])
    .await;
    let binance = client(&server);

    let PriceLookup::Found(sourced) = binance
        .hourly_closes("BTC", Some("ignored-id"), range)
        .await
        .unwrap()
    else {
        panic!("harga BTC seharusnya ditemukan");
    };
    assert_eq!(sourced.source, BINANCE_SOURCE);
    assert_eq!(sourced.closes.len(), 3);
    assert_eq!(
        binance.hourly_closes("ZZZ", None, range).await.unwrap(),
        PriceLookup::NotListed
    );
    assert!(matches!(
        binance.hourly_closes("BTC", None, range).await,
        Err(AppError::PriceSource {
            kind: PriceFailureKind::Status(500),
            detail,
        }) if detail.contains("500") && detail.contains(BINANCE_SOURCE)
    ));
    assert!(query_value(&server.requests()[0], "symbol").is_some_and(|pair| pair == "BTCUSDT"));
}

#[tokio::test]
async fn a_pair_whose_last_kline_predates_the_range_is_not_listed() {
    let range = HourRange::new(hour(10, 0), hour(12, 0)).unwrap();
    let server = MockServer::start(vec![
        MockResponse::json(200, "[]"),
        MockResponse::json(
            200,
            klines_body(&[kline(hour(1, 5).timestamp_millis(), "0.743")]),
        ),
    ])
    .await;

    assert_eq!(
        client(&server).fetch_hourly_closes("LIT", range).await,
        Ok(None)
    );
    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(
        query_value(&requests[1], "symbol").as_deref(),
        Some("LITUSDT")
    );
    assert_eq!(query_value(&requests[1], "limit").as_deref(), Some("1"));
    assert_eq!(query_value(&requests[1], "startTime"), None);
    assert_eq!(query_value(&requests[1], "endTime"), None);
}

#[tokio::test]
async fn an_empty_range_of_a_trading_pair_is_a_gap_not_a_delisting() {
    let range = HourRange::new(hour(10, 0), hour(12, 0)).unwrap();
    let server = MockServer::start(vec![
        MockResponse::json(200, "[]"),
        MockResponse::json(
            200,
            klines_body(&[kline(hour(14, 3).timestamp_millis(), "1.5")]),
        ),
        MockResponse::json(200, "[]"),
        MockResponse::json(200, "[]"),
    ])
    .await;
    let binance = client(&server);

    assert_eq!(
        binance.fetch_hourly_closes("BTC", range).await,
        Ok(Some(Vec::new()))
    );
    assert_eq!(binance.fetch_hourly_closes("BTC", range).await, Ok(None));
    assert_eq!(server.requests().len(), 4);
}

#[tokio::test]
async fn a_dormant_pair_falls_through_the_port_as_not_listed() {
    let range = HourRange::new(hour(10, 0), hour(12, 0)).unwrap();
    let server = MockServer::start(vec![
        MockResponse::json(200, "[]"),
        MockResponse::json(
            200,
            klines_body(&[kline(hour(1, 5).timestamp_millis(), "0.743")]),
        ),
    ])
    .await;

    let lookup = client(&server).hourly_closes("LIT", None, range).await;

    assert_eq!(lookup.unwrap(), PriceLookup::NotListed);
}

#[tokio::test]
async fn a_failing_listing_probe_is_an_error_after_exactly_two_requests() {
    let range = HourRange::new(hour(10, 0), hour(12, 0)).unwrap();
    let server = MockServer::start(vec![
        MockResponse::json(200, "[]"),
        MockResponse::json(503, "{}"),
    ])
    .await;

    assert_eq!(
        client(&server).fetch_hourly_closes("BTC", range).await,
        Err(PriceFetchError::Status { status: 503 })
    );
    assert_eq!(server.requests().len(), 2);
}

#[tokio::test]
async fn a_listing_probe_with_more_than_one_row_or_a_bad_body_is_malformed() {
    let range = HourRange::new(hour(10, 0), hour(12, 0)).unwrap();
    let two_rows = klines_body(&[
        kline(hour(14, 3).timestamp_millis(), "1.5"),
        kline(hour(14, 4).timestamp_millis(), "1.6"),
    ]);
    let server = MockServer::start(vec![
        MockResponse::json(200, "[]"),
        MockResponse::json(200, two_rows),
        MockResponse::json(200, "[]"),
        MockResponse::json(200, "{\"rows\":1}"),
        MockResponse::json(200, "[]"),
        MockResponse::json(200, "[".repeat(LISTING_PROBE_MAX_BODY_BYTES + 1)),
    ])
    .await;
    let binance = client(&server);

    for _ in 0..2 {
        assert!(matches!(
            binance.fetch_hourly_closes("BTC", range).await,
            Err(PriceFetchError::Malformed(_))
        ));
    }
    assert_eq!(
        binance.fetch_hourly_closes("BTC", range).await,
        Err(PriceFetchError::TooLarge {
            limit: LISTING_PROBE_MAX_BODY_BYTES
        })
    );
    assert_eq!(server.requests().len(), 6);
}

#[tokio::test]
async fn an_invalid_symbol_answer_to_the_listing_probe_is_not_listed() {
    let range = HourRange::new(hour(10, 0), hour(12, 0)).unwrap();
    let server = MockServer::start(vec![
        MockResponse::json(200, "[]"),
        MockResponse::json(400, fixture("binance_invalid_symbol.json")),
    ])
    .await;

    assert_eq!(
        client(&server).fetch_hourly_closes("LIT", range).await,
        Ok(None)
    );
    assert_eq!(server.requests().len(), 2);
}

#[tokio::test]
async fn symbols_outside_ascii_are_never_sent_to_binance() {
    let server = MockServer::start(Vec::new()).await;
    let range = HourRange::new(hour(1, 0), hour(1, 5)).unwrap();
    let binance = client(&server);

    assert_eq!(
        binance.fetch_hourly_closes("\u{725b}\u{6765}", range).await,
        Ok(None)
    );
    assert_eq!(
        binance
            .hourly_closes("\u{725b}\u{6765}", Some("niulai-sintetis"), range)
            .await
            .unwrap(),
        PriceLookup::NotListed
    );
    assert!(matches!(
        binance_pair("\u{725b}\u{6765}"),
        Err(PriceFetchError::InvalidAsset(_))
    ));
    assert!(server.requests().is_empty());
}
