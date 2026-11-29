use std::str::FromStr;

use adapter_prices::{
    hourly_closes_from_points, matching_candidates, parse_coin_categories, parse_coins_list,
    parse_market_chart, CoinGeckoClient, HttpLimits, PriceFetchError, COINGECKO_SOURCE,
    COIN_DETAIL_MAX_BODY_BYTES, DEMO_API_KEY_HEADER, MAX_CHUNK_DAYS, MAX_COIN_CATEGORIES,
};
use chrono::{DateTime, Duration, TimeZone, Utc};
use ledger_app::{
    coin_id_candidates, AppError, CategorySource, CoinCandidate, HourRange, HourlyClose,
    PriceFailureKind, PriceLookup, PriceSource, MAX_COIN_CANDIDATES, MAX_UNTRUSTED_TEXT_CHARS,
};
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

fn candidate_ids(candidates: &[CoinCandidate]) -> Vec<&str> {
    candidates
        .iter()
        .map(|candidate| candidate.id.as_str())
        .collect()
}

fn listing(id: &str, symbol: &str, name: &str) -> serde_json::Value {
    serde_json::json!({ "id": id, "symbol": symbol, "name": name })
}

#[test]
fn symbol_lookup_lists_every_safe_match_as_a_candidate() {
    let listings = parse_coins_list(&fixture("coingecko_coins_list.json")).unwrap();
    assert_eq!(
        matching_candidates(&listings, "AAA"),
        vec![CoinCandidate {
            id: "alpha-token".to_string(),
            symbol: "aaa".to_string(),
            name: "Alpha Token".to_string(),
        }]
    );
    assert_eq!(
        candidate_ids(&matching_candidates(&listings, "BBB")),
        vec!["beta-one", "beta-two"]
    );
    assert!(matching_candidates(&listings, "CCC").is_empty());
    assert!(matching_candidates(&listings, "DDD").is_empty());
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
async fn candidates_are_safe_sorted_clipped_and_capped() {
    let long_name = "N".repeat(10_000);
    let mut rows: Vec<serde_json::Value> = (0..15)
        .rev()
        .map(|index| listing(&format!("token-{index:02}"), "aaa", &long_name))
        .collect();
    rows.extend([
        listing("UPPER-CASE", "AAA", "Upper"),
        listing("../coins/list", "aaa", "Traversal"),
        listing("with space", "aaa", "Space"),
        listing("", "aaa", "Empty"),
        listing("a-slash/x", "aaa", "Slash"),
        listing(&"a".repeat(129), "aaa", "Too long"),
        listing("query?x=1", "aaa", "Query"),
        listing("other-asset", "zzz", "Other"),
    ]);
    let server = MockServer::start(vec![MockResponse::json(
        200,
        serde_json::to_vec(&rows).unwrap(),
    )])
    .await;
    let coingecko = client(&server, None);

    let candidates = coingecko.coin_candidates("AAA").await.unwrap();

    let expected: Vec<String> = (0..MAX_COIN_CANDIDATES)
        .map(|index| format!("token-{index:02}"))
        .collect();
    assert_eq!(candidate_ids(&candidates), expected);
    for candidate in &candidates {
        assert_eq!(candidate.symbol, "aaa");
        assert_eq!(candidate.name.chars().count(), MAX_UNTRUSTED_TEXT_CHARS);
    }
    let listings: Vec<adapter_prices::CoinListing> =
        serde_json::from_value(serde_json::Value::Array(rows)).unwrap();
    let all = matching_candidates(&listings, "AAA");
    assert!(all.iter().all(|candidate| {
        ledger_app::validate_coin_id(&candidate.id).is_ok()
            && candidate.symbol.chars().count() <= MAX_UNTRUSTED_TEXT_CHARS
    }));
    assert_eq!(
        candidate_ids(&matching_candidates(&listings, "ZZZ")),
        vec!["other-asset"]
    );
    assert_eq!(
        coin_id_candidates(&coingecko, "AAA").await.unwrap(),
        candidates
    );
    assert_eq!(server.requests().len(), 1);
    assert!(matches!(
        coin_id_candidates(&coingecko, "aaa").await,
        Err(AppError::InvalidQuery(_))
    ));
    assert!(matches!(
        coingecko.coin_candidates("AAA/../X").await,
        Err(PriceFetchError::InvalidAsset(_))
    ));
    assert_eq!(server.requests().len(), 1);
}

#[tokio::test]
async fn huge_asset_symbols_give_bounded_errors_without_a_request() {
    let server = MockServer::start(Vec::new()).await;
    let hostile = "A".repeat(1024 * 1024);

    let error = client(&server, None)
        .coin_candidates(&hostile)
        .await
        .unwrap_err();

    assert!(
        matches!(error, PriceFetchError::InvalidAsset(_)),
        "{error:?}"
    );
    for text in [error.to_string(), format!("{error:?}")] {
        assert!(text.len() < 300, "{} byte", text.len());
    }
    assert!(server.requests().is_empty());
}

#[tokio::test]
async fn mapped_ids_are_used_in_the_path_and_send_the_key_header() {
    let server = MockServer::start(vec![MockResponse::json(
        200,
        fixture("coingecko_market_chart.json"),
    )])
    .await;
    let coingecko = client(&server, Some("demo-key-123"));
    let range = HourRange::new(hour(1, 0), hour(1, 5)).unwrap();

    let PriceLookup::Found(sourced) = coingecko
        .hourly_closes("BTC", Some("bitcoin"), range)
        .await
        .unwrap()
    else {
        panic!("harga seharusnya ditemukan");
    };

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
    assert!(requests[0]
        .to_lowercase()
        .contains("user-agent: zenith-ledger/"));
    assert!(!format!("{coingecko:?}").contains("demo-key-123"));
}

#[tokio::test]
async fn requests_without_a_key_send_no_key_header() {
    let server = MockServer::start(vec![MockResponse::json(200, chart_body(""))]).await;
    let range = HourRange::new(hour(1, 0), hour(1, 5)).unwrap();

    let closes = client(&server, None)
        .fetch_hourly_closes("ethereum", range)
        .await
        .unwrap();

    assert_eq!(closes, Some(Vec::new()));
    assert!(!server.requests()[0]
        .to_lowercase()
        .contains(DEMO_API_KEY_HEADER));
}

#[tokio::test]
async fn unmapped_assets_need_a_coin_id_and_never_fetch_a_chart() {
    let server = MockServer::start(vec![
        MockResponse::json(200, fixture("coingecko_coins_list.json")),
        MockResponse::json(200, chart_body("[1780275612000,3.5]")),
    ])
    .await;
    let coingecko = client(&server, None);
    let range = HourRange::new(hour(1, 0), hour(1, 1)).unwrap();

    let lookup = |asset: &'static str| coingecko.hourly_closes(asset, None, range);
    let PriceLookup::NeedsCoinId(beta) = lookup("BBB").await.unwrap() else {
        panic!("BBB seharusnya butuh id koin");
    };
    assert_eq!(candidate_ids(&beta), vec!["beta-one", "beta-two"]);
    let PriceLookup::NeedsCoinId(alpha) = lookup("AAA").await.unwrap() else {
        panic!("AAA seharusnya butuh id koin walau hanya satu kandidat");
    };
    assert_eq!(candidate_ids(&alpha), vec!["alpha-token"]);
    assert_eq!(
        lookup("CCC").await.unwrap(),
        PriceLookup::NeedsCoinId(Vec::new())
    );
    assert_eq!(server.requests().len(), 1);
    assert!(server.requests()[0].starts_with("GET /coins/list "));

    let PriceLookup::Found(sourced) = coingecko
        .hourly_closes("AAA", Some("alpha-token"), range)
        .await
        .unwrap()
    else {
        panic!("harga AAA seharusnya ditemukan");
    };
    assert_eq!(
        sourced.closes,
        vec![HourlyClose {
            hour_start: hour(1, 0),
            close: decimal("3.5")
        }]
    );
    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    assert!(requests[1].starts_with("GET /coins/alpha-token/market_chart/range?"));
}

#[tokio::test]
async fn unsafe_mapped_ids_never_reach_the_network() {
    let server = MockServer::start(Vec::new()).await;
    let coingecko = client(&server, None);
    let range = HourRange::new(hour(1, 0), hour(1, 5)).unwrap();

    for id in ["../coins/list", "Bitcoin", "bit coin", "", "a/b", "x?y=1"] {
        assert!(
            matches!(
                coingecko.fetch_hourly_closes(id, range).await,
                Err(PriceFetchError::InvalidCoinId(_))
            ),
            "{id:?}"
        );
        assert!(
            matches!(
                coingecko.hourly_closes("AAA", Some(id), range).await,
                Err(AppError::PriceSource {
                    kind: PriceFailureKind::Other,
                    ..
                })
            ),
            "{id:?}"
        );
    }
    assert!(server.requests().is_empty());
}

#[tokio::test]
async fn a_year_is_split_into_chunks_of_at_most_ninety_days() {
    let empty = MockResponse::json(200, chart_body(""));
    let server = MockServer::start(vec![empty; 5]).await;
    let end = hour(1, 0);
    let range = HourRange::new(end - Duration::days(365), end).unwrap();

    client(&server, None)
        .fetch_hourly_closes("bitcoin", range)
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
        coingecko
            .hourly_closes("SOL", Some("solana"), range)
            .await
            .unwrap(),
        PriceLookup::NotListed
    );
    assert!(matches!(
        coingecko.hourly_closes("SOL", Some("solana"), range).await,
        Err(AppError::PriceSource {
            kind: PriceFailureKind::RateLimited,
            ..
        })
    ));
    assert!(matches!(
        coingecko.fetch_hourly_closes("alpha-token", range).await,
        Err(PriceFetchError::RateLimited { .. })
    ));
    assert!(matches!(
        coingecko.hourly_closes("AAA", None, range).await,
        Err(AppError::PriceSource {
            kind: PriceFailureKind::RateLimited,
            ..
        })
    ));
    assert_eq!(server.requests().len(), 2);

    let failing = MockServer::start(vec![MockResponse::json(500, "{}")]).await;
    assert_eq!(
        client(&failing, None)
            .fetch_hourly_closes("alpha-token", range)
            .await,
        Err(PriceFetchError::Status { status: 500 })
    );
}

#[tokio::test]
async fn the_api_key_never_appears_in_errors_or_debug_output() {
    let key = "demo-key-SECRET-987";
    let range = HourRange::new(hour(1, 0), hour(1, 5)).unwrap();
    let server = MockServer::start(vec![
        MockResponse::json(500, key),
        MockResponse::json(200, format!("{{\"leak\":\"{key}\"}}")),
        MockResponse::json(403, key),
        MockResponse::json(429, key),
    ])
    .await;
    let coingecko = client(&server, Some(key));

    let mut rendered = vec![format!("{coingecko:?}")];
    for _ in 0..4 {
        let error = coingecko
            .hourly_closes("AAA", Some("alpha-token"), range)
            .await
            .unwrap_err();
        rendered.push(error.to_string());
        rendered.push(format!("{error:?}"));
    }
    let candidates_error = coingecko.coin_candidates("AAA").await.unwrap_err();
    rendered.push(candidates_error.to_string());
    rendered.push(format!("{candidates_error:?}"));

    assert_eq!(server.requests().len(), 4);
    assert!(server
        .requests()
        .iter()
        .all(|request| request.contains(key)));
    for text in &rendered {
        assert!(!text.contains(key), "kunci bocor: {text}");
        assert!(!text.contains("SECRET"), "kunci bocor: {text}");
    }
}

#[tokio::test]
async fn keys_with_header_breaking_characters_are_refused_locally() {
    let server = MockServer::start(Vec::new()).await;
    let range = HourRange::new(hour(1, 0), hour(1, 5)).unwrap();

    let outcome = client(&server, Some("key\r\nX-Injected: 1"))
        .fetch_hourly_closes("bitcoin", range)
        .await;

    assert!(matches!(outcome, Err(PriceFetchError::Client(message)) if !message.contains("key")));
    assert!(server.requests().is_empty());
}

#[test]
fn coin_detail_categories_skip_nulls_and_keep_their_order() {
    assert_eq!(
        parse_coin_categories(&fixture("coingecko_coin_detail.json")).unwrap(),
        vec![
            "Real World Assets (RWA)".to_string(),
            "Decentralized Finance (DeFi)".to_string()
        ]
    );
    assert_eq!(
        parse_coin_categories(b"{\"categories\":[]}").unwrap(),
        Vec::<String>::new()
    );
    for body in [
        b"".as_slice(),
        b"[]",
        b"{}",
        b"{\"categories\":null}",
        b"{\"categories\":\"Meme\"}",
        b"{\"categories\":[1]}",
        b"{\"categories\":[{\"name\":\"Meme\"}]}",
        b"{\"categories\":[\"Meme\"]",
    ] {
        assert!(
            matches!(
                parse_coin_categories(body),
                Err(PriceFetchError::Malformed(_))
            ),
            "{}",
            String::from_utf8_lossy(body)
        );
    }
}

#[test]
fn coin_detail_categories_are_clipped_and_capped() {
    let long_name = "C".repeat(10_000);
    let names: Vec<serde_json::Value> = (0..MAX_COIN_CATEGORIES * 3)
        .map(|index| {
            if index % 2 == 0 {
                serde_json::Value::Null
            } else {
                serde_json::Value::String(format!("{index}{long_name}"))
            }
        })
        .collect();
    let body = serde_json::to_vec(&serde_json::json!({ "categories": names })).unwrap();

    let parsed = parse_coin_categories(&body).unwrap();

    assert_eq!(parsed.len(), MAX_COIN_CATEGORIES);
    assert!(parsed.starts_with(&["1".to_string() + &"C".repeat(MAX_UNTRUSTED_TEXT_CHARS - 1)]));
    assert!(parsed
        .iter()
        .all(|name| name.chars().count() == MAX_UNTRUSTED_TEXT_CHARS));
}

#[tokio::test]
async fn categories_use_the_mapped_id_the_lean_query_and_the_key_header() {
    let server = MockServer::start(vec![MockResponse::json(
        200,
        fixture("coingecko_coin_detail.json"),
    )])
    .await;
    let coingecko = client(&server, Some("demo-key-123"));

    let categories = CategorySource::coin_categories(&coingecko, "alpha-token")
        .await
        .unwrap();

    assert_eq!(categories.len(), 2);
    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    assert!(
        requests[0].starts_with("GET /coins/alpha-token?"),
        "{}",
        requests[0]
    );
    for flag in [
        "localization",
        "tickers",
        "market_data",
        "community_data",
        "developer_data",
        "sparkline",
    ] {
        assert_eq!(
            query_value(&requests[0], flag).as_deref(),
            Some("false"),
            "{flag}"
        );
    }
    assert!(requests[0]
        .to_lowercase()
        .contains(&format!("{DEMO_API_KEY_HEADER}: demo-key-123")));
}

#[tokio::test]
async fn coin_detail_bodies_have_their_own_smaller_cap() {
    let names = |bytes: usize| format!("{{\"categories\":[\"{}\"]}}", "M".repeat(bytes));
    let roomy = HttpLimits {
        max_body_bytes: 4 * COIN_DETAIL_MAX_BODY_BYTES,
        ..fast_limits()
    };
    let server = MockServer::start(vec![
        MockResponse::json(200, names(COIN_DETAIL_MAX_BODY_BYTES + 1)),
        MockResponse::json(200, names(COIN_DETAIL_MAX_BODY_BYTES - 64)),
    ])
    .await;
    let coingecko = CoinGeckoClient::new(&server.base_url, roomy, None).unwrap();

    assert_eq!(COIN_DETAIL_MAX_BODY_BYTES, 1024 * 1024);
    assert!(matches!(
        coingecko.fetch_coin_categories("alpha-token").await,
        Err(PriceFetchError::TooLarge {
            limit: COIN_DETAIL_MAX_BODY_BYTES
        })
    ));
    assert_eq!(
        coingecko
            .fetch_coin_categories("alpha-token")
            .await
            .unwrap()
            .len(),
        1
    );

    let undeclared = MockServer::start(vec![MockResponse {
        declare_length: false,
        ..MockResponse::json(200, names(COIN_DETAIL_MAX_BODY_BYTES + 1))
    }])
    .await;
    let outcome = CategorySource::coin_categories(
        &CoinGeckoClient::new(&undeclared.base_url, roomy, None).unwrap(),
        "alpha-token",
    )
    .await;
    assert!(
        matches!(
            outcome,
            Err(AppError::PriceSource {
                kind: PriceFailureKind::Malformed,
                ..
            })
        ),
        "{outcome:?}"
    );
}

#[tokio::test]
async fn category_failures_map_to_price_failure_kinds() {
    let oversized = format!("{{\"categories\":[\"{}\"]}}", "M".repeat(300 * 1024));
    let server = MockServer::start(vec![
        MockResponse::json(404, "{\"error\":\"coin not found\"}"),
        MockResponse::json(500, "{}"),
        MockResponse::json(200, "{\"categories\":7}"),
        MockResponse::json(200, oversized),
        MockResponse::json(429, "{}").header("Retry-After", "5"),
    ])
    .await;
    let coingecko = client(&server, None);
    let mut kinds = Vec::new();
    for _ in 0..6 {
        match CategorySource::coin_categories(&coingecko, "alpha-token").await {
            Err(AppError::PriceSource { kind, .. }) => kinds.push(kind),
            other => panic!("seharusnya gagal: {other:?}"),
        }
    }

    assert_eq!(
        kinds,
        vec![
            PriceFailureKind::Status(404),
            PriceFailureKind::Status(500),
            PriceFailureKind::Malformed,
            PriceFailureKind::Malformed,
            PriceFailureKind::RateLimited,
            PriceFailureKind::RateLimited,
        ]
    );
    assert_eq!(server.requests().len(), 5);
}

#[tokio::test]
async fn unsafe_category_ids_never_reach_the_network() {
    let server = MockServer::start(Vec::new()).await;
    let coingecko = client(&server, None);

    for id in ["../coins/list", "Bitcoin", "bit coin", "", "a/b", "x?y=1"] {
        assert!(
            matches!(
                coingecko.fetch_coin_categories(id).await,
                Err(PriceFetchError::InvalidCoinId(_))
            ),
            "{id:?}"
        );
        assert!(
            matches!(
                CategorySource::coin_categories(&coingecko, id).await,
                Err(AppError::PriceSource {
                    kind: PriceFailureKind::Other,
                    ..
                })
            ),
            "{id:?}"
        );
    }
    assert!(server.requests().is_empty());
}
