use std::str::FromStr;

use adapter_prices::{
    hourly_closes_from_points, parse_coins_list, parse_market_chart, reviewed_coin_id,
    unique_coin_id, CoinGeckoClient, PriceFetchError, COINGECKO_SOURCE, DEMO_API_KEY_HEADER,
    MAX_CHUNK_DAYS,
};
use chrono::{DateTime, Duration, TimeZone, Utc};
use ledger_app::{HourRange, HourlyClose, PriceSource};
use rust_decimal::Decimal;
use secrecy::SecretString;

mod support;

use support::{fast_limits, fixture, query_value, MockResponse, MockServer};

fn hour(day: u32, hour: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 6, day, hour, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("nilai kosong"))
}

fn decimal(text: &str) -> Decimal {
    Decimal::from_str(text).unwrap_or_else(|error| panic!("{error:?}"))
}

fn client(server: &MockServer, api_key: Option<&str>) -> CoinGeckoClient {
    CoinGeckoClient::new(
        &server.base_url,
        fast_limits(),
        api_key.map(|key| SecretString::from(key.to_string())),
    )
    .unwrap_or_else(|error| panic!("{error:?}"))
}

fn chart_body(points: &str) -> String {
    format!("{{\"prices\":[{points}],\"market_caps\":[],\"total_volumes\":[]}}")
}

#[test]
fn reviewed_ids_cover_the_common_assets() {
    assert_eq!(reviewed_coin_id("BTC"), Some("bitcoin"));
    assert_eq!(reviewed_coin_id("ETH"), Some("ethereum"));
    assert_eq!(reviewed_coin_id("HYPE"), Some("hyperliquid"));
    assert_eq!(reviewed_coin_id("btc"), None);
    assert_eq!(reviewed_coin_id("AAA"), None);
}

#[test]
fn symbol_lookup_accepts_only_a_single_safe_match() {
    let listings = parse_coins_list(&fixture("coingecko_coins_list.json")).unwrap();
    assert_eq!(
        unique_coin_id(&listings, "AAA").as_deref(),
        Some("alpha-token")
    );
    assert_eq!(unique_coin_id(&listings, "BBB"), None);
    assert_eq!(unique_coin_id(&listings, "CCC"), None);
    assert_eq!(unique_coin_id(&listings, "DDD"), None);
    for body in [
        b"{}".as_slice(),
        b"[{\"id\":\"x\",\"symbol\":\"x\"}]",
        b"[{\"id\":1,\"symbol\":\"x\",\"name\":\"x\"}]",
        b"[{\"id\":\"x\",\"symbol\":\"x\",\"name\":\"x\",\"platforms\":{}}]",
    ] {
        assert!(matches!(
            parse_coins_list(body),
            Err(PriceFetchError::Malformed(_))
        ));
    }
}

#[test]
fn recorded_chart_parses_and_buckets_to_the_nearest_hour_close() {
    let points = parse_market_chart(&fixture("coingecko_market_chart.json")).unwrap();
    assert_eq!(points.len(), 5);
    let range = HourRange::new(hour(1, 0), hour(1, 5)).unwrap();

    let closes = hourly_closes_from_points(&points, range);

    assert_eq!(
        closes,
        vec![
            HourlyClose {
                hour_start: hour(1, 0),
                close: decimal("2000.5")
            },
            HourlyClose {
                hour_start: hour(1, 1),
                close: decimal("2010.25")
            },
            HourlyClose {
                hour_start: hour(1, 4),
                close: decimal("2040.125")
            },
        ]
    );
}

#[test]
fn equidistant_points_prefer_the_earlier_observation() {
    let boundary = hour(1, 1);
    let points = vec![
        (boundary - Duration::minutes(5), decimal("1")),
        (boundary + Duration::minutes(5), decimal("2")),
    ];
    let range = HourRange::new(hour(1, 0), hour(1, 1)).unwrap();
    assert_eq!(
        hourly_closes_from_points(&points, range)[0].close,
        decimal("1")
    );
    assert!(hourly_closes_from_points(&[], range).is_empty());
}

#[test]
fn hostile_chart_values_are_rejected() {
    let cases = [
        chart_body("[1780275600000,0]"),
        chart_body("[1780275600000,-5.5]"),
        chart_body("[1780275600000,\"5.5\"]"),
        chart_body("[1780275600000,null]"),
        chart_body("[1780275600000.5,5]"),
        chart_body("[\"1780275600000\",5]"),
        chart_body("[1780275600000,5,6]"),
        chart_body("[1780275600000]"),
        chart_body("[1780275600000,5],[1780275600000,6]"),
        chart_body("[1780279200000,5],[1780275600000,6]"),
        chart_body("[1780275600000,1e400]"),
        chart_body("[1780275600000,1e30]"),
        chart_body("[99999999999999999,5]"),
        "{\"prices\":[]}".to_string(),
        "{\"prices\":[],\"market_caps\":[],\"total_volumes\":[],\"extra\":1}".to_string(),
        "[]".to_string(),
        "{\"error\":\"coin not found\"}".to_string(),
    ];
    for body in cases {
        assert!(
            matches!(
                parse_market_chart(body.as_bytes()),
                Err(PriceFetchError::Malformed(_))
            ),
            "{body}"
        );
    }
    let huge = "7".repeat(1024 * 1024);
    let chart_errors = [
        chart_body(&format!("[1780275600000,\"{huge}\"]")),
        chart_body(&format!("[1780275600000,{huge}]")),
        chart_body(&format!("[{huge},5]")),
    ]
    .map(|body| parse_market_chart(body.as_bytes()).unwrap_err());
    let list_error =
        parse_coins_list(format!("[{{\"id\":\"a\",\"symbol\":\"b\",\"name\":{huge}}}]").as_bytes())
            .unwrap_err();
    for error in chart_errors.iter().chain([&list_error]) {
        assert!(matches!(error, PriceFetchError::Malformed(_)), "{error:?}");
        let message = error.to_string();
        assert!(message.len() < 200, "{} byte", message.len());
    }
    let tiny = parse_market_chart(chart_body("[1780275600000,1.25e-7]").as_bytes()).unwrap();
    assert_eq!(tiny[0].1, decimal("0.000000125"));
}

#[tokio::test]
async fn reviewed_assets_skip_the_coin_list_and_send_the_key_header() {
    let server = MockServer::start(vec![MockResponse::json(
        200,
        fixture("coingecko_market_chart.json"),
    )])
    .await;
    let coingecko = client(&server, Some("demo-key-123"));
    let range = HourRange::new(hour(1, 0), hour(1, 5)).unwrap();

    let sourced = coingecko
        .hourly_closes("BTC", range)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(sourced.source, COINGECKO_SOURCE);
    assert_eq!(sourced.closes.len(), 3);
    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    assert!(requests[0].starts_with("GET /coins/bitcoin/market_chart/range?"));
    assert_eq!(
        query_value(&requests[0], "vs_currency").as_deref(),
        Some("usd")
    );
    assert_eq!(
        query_value(&requests[0], "from"),
        Some((hour(1, 1) - Duration::minutes(10)).timestamp().to_string())
    );
    assert_eq!(
        query_value(&requests[0], "to"),
        Some((hour(1, 5) + Duration::minutes(10)).timestamp().to_string())
    );
    assert!(requests[0]
        .to_lowercase()
        .contains(&format!("{DEMO_API_KEY_HEADER}: demo-key-123")));
    assert!(!format!("{coingecko:?}").contains("demo-key-123"));
}

#[tokio::test]
async fn requests_without_a_key_send_no_key_header() {
    let server = MockServer::start(vec![MockResponse::json(200, chart_body(""))]).await;
    let range = HourRange::new(hour(1, 0), hour(1, 5)).unwrap();

    let closes = client(&server, None)
        .fetch_hourly_closes("ETH", range)
        .await
        .unwrap();

    assert_eq!(closes, Some(Vec::new()));
    assert!(!server.requests()[0]
        .to_lowercase()
        .contains(DEMO_API_KEY_HEADER));
}

#[tokio::test]
async fn symbol_lookup_is_fetched_once_and_ambiguity_means_unavailable() {
    let server = MockServer::start(vec![
        MockResponse::json(200, fixture("coingecko_coins_list.json")),
        MockResponse::json(200, chart_body("[1780275612000,3.5]")),
    ])
    .await;
    let coingecko = client(&server, None);
    let range = HourRange::new(hour(1, 0), hour(1, 1)).unwrap();

    assert_eq!(
        coingecko.fetch_hourly_closes("BBB", range).await.unwrap(),
        None
    );
    assert_eq!(
        coingecko.fetch_hourly_closes("CCC", range).await.unwrap(),
        None
    );
    assert_eq!(
        coingecko.fetch_hourly_closes("DDD", range).await.unwrap(),
        None
    );
    let closes = coingecko
        .fetch_hourly_closes("AAA", range)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(
        closes,
        vec![HourlyClose {
            hour_start: hour(1, 0),
            close: decimal("3.5")
        }]
    );
    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    assert!(requests[0].starts_with("GET /coins/list "));
    assert!(requests[1].starts_with("GET /coins/alpha-token/market_chart/range?"));
}

#[tokio::test]
async fn a_year_is_split_into_chunks_of_at_most_ninety_days() {
    let empty = MockResponse::json(200, chart_body(""));
    let server = MockServer::start(vec![empty; 5]).await;
    let end = hour(1, 0);
    let range = HourRange::new(end - Duration::days(365), end).unwrap();

    client(&server, None)
        .fetch_hourly_closes("BTC", range)
        .await
        .unwrap();

    let requests = server.requests();
    assert_eq!(requests.len(), 5);
    let bounds: Vec<(i64, i64)> = requests
        .iter()
        .map(|request| {
            (
                query_value(request, "from").unwrap().parse().unwrap(),
                query_value(request, "to").unwrap().parse().unwrap(),
            )
        })
        .collect();
    for (from, to) in &bounds {
        assert!(to - from <= Duration::days(MAX_CHUNK_DAYS).num_seconds() + 1200);
    }
    assert_eq!(bounds[4].1, (end + Duration::minutes(10)).timestamp());
}

#[tokio::test]
async fn missing_coins_rate_limits_and_server_errors_are_distinguished() {
    let server = MockServer::start(vec![
        MockResponse::json(404, "{\"error\":\"coin not found\"}"),
        MockResponse::json(429, "{}").header("Retry-After", "5"),
    ])
    .await;
    let coingecko = client(&server, None);
    let range = HourRange::new(hour(1, 0), hour(1, 5)).unwrap();

    assert_eq!(
        coingecko.fetch_hourly_closes("SOL", range).await.unwrap(),
        None
    );
    assert!(matches!(
        coingecko.fetch_hourly_closes("SOL", range).await,
        Err(PriceFetchError::RateLimited { .. })
    ));
    assert!(matches!(
        coingecko.fetch_hourly_closes("AAA", range).await,
        Err(PriceFetchError::RateLimited { .. })
    ));
    assert_eq!(server.requests().len(), 2);

    let failing = MockServer::start(vec![MockResponse::json(500, "{}")]).await;
    assert_eq!(
        client(&failing, None)
            .fetch_hourly_closes("AAA", range)
            .await,
        Err(PriceFetchError::Status { status: 500 })
    );
}

#[tokio::test]
async fn keys_with_header_breaking_characters_are_refused_locally() {
    let server = MockServer::start(Vec::new()).await;
    let range = HourRange::new(hour(1, 0), hour(1, 5)).unwrap();

    let outcome = client(&server, Some("key\r\nX-Injected: 1"))
        .fetch_hourly_closes("BTC", range)
        .await;

    assert!(matches!(outcome, Err(PriceFetchError::Client(message)) if !message.contains("key")));
    assert!(server.requests().is_empty());
}
