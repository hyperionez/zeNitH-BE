use std::fmt::Display;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;

use adapter_mlworker::{MlWorkerClient, MAX_RESPONSE_BYTES};
use chrono::{DateTime, Duration, TimeZone, Utc};
use ledger_app::{KnowledgeDocType, KnowledgeErrorKind, KnowledgeQuery, KnowledgeSearch};
use serde_json::{json, Value};
use uuid::Uuid;

fn must<T, E: Display>(result: Result<T, E>) -> T {
    result.unwrap_or_else(|error| panic!("{error}"))
}

fn fixed_time(year: i32, month: u32, day: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(year, month, day, 12, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("invalid timestamp"))
}

fn sample_query(text: &str, as_of: DateTime<Utc>, top_k: u8) -> KnowledgeQuery {
    KnowledgeQuery {
        query: text.to_string(),
        as_of,
        doc_types: vec![KnowledgeDocType::Thesis],
        asset: Some("BTC".to_string()),
        top_k,
    }
}

fn valid_chunk_json(written_at: DateTime<Utc>) -> Value {
    json!({
        "chunk_id": Uuid::new_v4().to_string(),
        "doc_id": Uuid::new_v4().to_string(),
        "title": "Synthetic BTC Thesis",
        "source_path": "thesis/btc.md",
        "doc_type": "thesis",
        "asset": "BTC",
        "written_at": written_at.to_rfc3339(),
        "section": "Halving",
        "content": "Synthetic note content about bitcoin halving.",
        "score": 0.875
    })
}

fn spawn_one_shot_http_server(raw_response: Vec<u8>) -> (String, Arc<AtomicUsize>) {
    let listener = must(TcpListener::bind("127.0.0.1:0"));
    let address = must(listener.local_addr());
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_clone = Arc::clone(&hits);
    thread::spawn(move || {
        if let Ok((mut stream, _peer)) = listener.accept() {
            hits_clone.fetch_add(1, Ordering::SeqCst);
            let mut buffer = [0u8; 4096];
            let _ = stream.read(&mut buffer);
            let _ = stream.write_all(&raw_response);
            let _ = stream.flush();
        }
    });
    (format!("http://{address}"), hits)
}

fn http_response(status_line: &str, extra_headers: &str, body: &[u8]) -> Vec<u8> {
    let mut response = format!(
        "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n{extra_headers}\r\n",
        body.len()
    )
    .into_bytes();
    response.extend_from_slice(body);
    response
}

#[test]
fn mlworker_url_validation_blocks_ssrf_non_loopback_decimal_ipv6_credentials_and_queries() {
    for allowed in [
        "http://127.0.0.1:8765",
        "http://127.0.0.1:8765/",
        "https://localhost:8765",
        "http://[::1]:8765",
    ] {
        let client = MlWorkerClient::new(allowed);
        assert!(client.is_ok(), "loopback URL should be accepted: {allowed}");
    }

    let forbidden = [
        "http://10.0.0.5:8765",
        "http://192.168.1.10:8765",
        "http://169.254.169.254/latest/meta-data/",
        "http://0.0.0.0:8765",
        "http://127.0.0.2:8765",
        "http://localhost.evil:8765",
        "http://evil.localhost:8765",
        "http://127.0.0.1.nip.io:8765",
        "http://2852039166:8765",
        "http://167772161:8765",
        "http://[::ffff:10.0.0.1]:8765",
        "http://[::ffff:127.0.0.1]:8765",
        "http://[fe80::1]:8765",
        "http://[::]:8765",
        "http://user:pass@127.0.0.1:8765",
        "http://localhost@evil.example:8765",
        "http://127.0.0.1:8765?redirect=http://evil.example",
        "http://127.0.0.1:8765#fragment",
        "file:///etc/passwd",
        "ftp://127.0.0.1:8765",
        "gopher://127.0.0.1:8765",
    ];
    for url in forbidden {
        let result = MlWorkerClient::new(url);
        assert!(result.is_err(), "SSRF/hostile URL must be rejected: {url}");
    }
}

#[tokio::test]
async fn mlworker_never_follows_3xx_redirects_and_ignores_proxy_environment() {
    let as_of = fixed_time(2026, 12, 11);
    let query = sample_query("CANARY_REDIRECT_QUERY_1122", as_of, 5);

    let ok_body = serde_json::to_vec(&json!({
        "status": "ok",
        "cached": false,
        "index_version": 1,
        "attempts": 1,
        "chunks": [valid_chunk_json(fixed_time(2026, 12, 1))],
        "best_score": 0.875,
        "suggestion": null
    }))
    .unwrap_or_else(|error| panic!("{error}"));

    let (trap_url, trap_hits) = spawn_one_shot_http_server(http_response("200 OK", "", &ok_body));
    let redirect_headers = format!("Location: {trap_url}/rag/search\r\n");
    let (redirect_url, redirect_hits) =
        spawn_one_shot_http_server(http_response("302 Found", &redirect_headers, b"{}"));

    let client = must(MlWorkerClient::new(&redirect_url));
    let outcome = client.search(&query).await;
    assert!(outcome.is_err());
    let error = outcome.unwrap_err();
    assert_eq!(error.kind, KnowledgeErrorKind::Unavailable);
    assert!(!error.message.contains("CANARY_REDIRECT_QUERY_1122"));
    assert_eq!(redirect_hits.load(Ordering::SeqCst), 1);
    assert_eq!(trap_hits.load(Ordering::SeqCst), 0);

    let (proxy_trap_url, proxy_trap_hits) =
        spawn_one_shot_http_server(http_response("500 Internal Server Error", "", b"{}"));
    let (direct_url, direct_hits) =
        spawn_one_shot_http_server(http_response("200 OK", "", &ok_body));

    std::env::set_var("HTTP_PROXY", &proxy_trap_url);
    std::env::set_var("http_proxy", &proxy_trap_url);
    let direct_client = must(MlWorkerClient::new(&direct_url));
    let direct_result = direct_client.search(&query).await;
    std::env::remove_var("HTTP_PROXY");
    std::env::remove_var("http_proxy");

    assert!(
        direct_result.is_ok(),
        "direct loopback call failed: {direct_result:?}"
    );
    assert_eq!(direct_hits.load(Ordering::SeqCst), 1);
    assert_eq!(proxy_trap_hits.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn mlworker_rejects_future_chunks_oversized_nested_overlong_and_malformed_responses() {
    let as_of = fixed_time(2026, 12, 11);
    let canary_query = "CANARY_MLWORKER_QUERY_7788";
    let query = sample_query(canary_query, as_of, 2);

    let future_chunk = valid_chunk_json(as_of + Duration::seconds(1));
    let valid_chunk = valid_chunk_json(as_of - Duration::days(5));

    let mut overlong_content = valid_chunk.clone();
    overlong_content["content"] = Value::String("x".repeat(8001));

    let mut overlong_title = valid_chunk.clone();
    overlong_title["title"] = Value::String("t".repeat(301));

    let mut overlong_path = valid_chunk.clone();
    overlong_path["source_path"] = Value::String("p".repeat(513));

    let mut overlong_section = valid_chunk.clone();
    overlong_section["section"] = Value::String("s".repeat(501));

    let mut overlong_asset = valid_chunk.clone();
    overlong_asset["asset"] = Value::String("A".repeat(33));

    let mut unknown_doc_type = valid_chunk.clone();
    unknown_doc_type["doc_type"] = Value::String("admin_secret".to_string());

    let mut out_of_range_score = valid_chunk.clone();
    out_of_range_score["score"] = json!(1.25);

    let deeply_nested = format!("{}1{}", "{\"a\":".repeat(250), "}".repeat(250));
    let oversized_stream = vec![b'a'; MAX_RESPONSE_BYTES + 64];

    let declared_oversized_raw = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{{}}",
        MAX_RESPONSE_BYTES + 100
    )
    .into_bytes();

    let cases: Vec<(&str, Vec<u8>, KnowledgeErrorKind)> = vec![
        (
            "future_written_at_anti_lookahead",
            http_response(
                "200 OK",
                "",
                &must(serde_json::to_vec(&json!({
                    "status": "ok",
                    "cached": false,
                    "index_version": 1,
                    "attempts": 1,
                    "chunks": [future_chunk],
                    "best_score": 0.9,
                    "suggestion": null
                }))),
            ),
            KnowledgeErrorKind::Malformed,
        ),
        (
            "declared_content_length_over_1mb",
            declared_oversized_raw,
            KnowledgeErrorKind::Malformed,
        ),
        (
            "streamed_body_over_1mb",
            http_response("200 OK", "", &oversized_stream),
            KnowledgeErrorKind::Malformed,
        ),
        (
            "deeply_nested_json",
            http_response("200 OK", "", deeply_nested.as_bytes()),
            KnowledgeErrorKind::Malformed,
        ),
        (
            "overlong_content",
            http_response(
                "200 OK",
                "",
                &must(serde_json::to_vec(&json!({
                    "status": "ok",
                    "cached": false,
                    "index_version": 1,
                    "attempts": 1,
                    "chunks": [overlong_content],
                    "best_score": 0.9,
                    "suggestion": null
                }))),
            ),
            KnowledgeErrorKind::Malformed,
        ),
        (
            "overlong_title",
            http_response(
                "200 OK",
                "",
                &must(serde_json::to_vec(&json!({
                    "status": "ok",
                    "cached": false,
                    "index_version": 1,
                    "attempts": 1,
                    "chunks": [overlong_title],
                    "best_score": 0.9,
                    "suggestion": null
                }))),
            ),
            KnowledgeErrorKind::Malformed,
        ),
        (
            "overlong_source_path",
            http_response(
                "200 OK",
                "",
                &must(serde_json::to_vec(&json!({
                    "status": "ok",
                    "cached": false,
                    "index_version": 1,
                    "attempts": 1,
                    "chunks": [overlong_path],
                    "best_score": 0.9,
                    "suggestion": null
                }))),
            ),
            KnowledgeErrorKind::Malformed,
        ),
        (
            "overlong_section",
            http_response(
                "200 OK",
                "",
                &must(serde_json::to_vec(&json!({
                    "status": "ok",
                    "cached": false,
                    "index_version": 1,
                    "attempts": 1,
                    "chunks": [overlong_section],
                    "best_score": 0.9,
                    "suggestion": null
                }))),
            ),
            KnowledgeErrorKind::Malformed,
        ),
        (
            "overlong_asset",
            http_response(
                "200 OK",
                "",
                &must(serde_json::to_vec(&json!({
                    "status": "ok",
                    "cached": false,
                    "index_version": 1,
                    "attempts": 1,
                    "chunks": [overlong_asset],
                    "best_score": 0.9,
                    "suggestion": null
                }))),
            ),
            KnowledgeErrorKind::Malformed,
        ),
        (
            "unknown_doc_type",
            http_response(
                "200 OK",
                "",
                &must(serde_json::to_vec(&json!({
                    "status": "ok",
                    "cached": false,
                    "index_version": 1,
                    "attempts": 1,
                    "chunks": [unknown_doc_type],
                    "best_score": 0.9,
                    "suggestion": null
                }))),
            ),
            KnowledgeErrorKind::Malformed,
        ),
        (
            "score_out_of_range",
            http_response(
                "200 OK",
                "",
                &must(serde_json::to_vec(&json!({
                    "status": "ok",
                    "cached": false,
                    "index_version": 1,
                    "attempts": 1,
                    "chunks": [out_of_range_score],
                    "best_score": 0.9,
                    "suggestion": null
                }))),
            ),
            KnowledgeErrorKind::Malformed,
        ),
        (
            "chunks_exceed_top_k",
            http_response(
                "200 OK",
                "",
                &must(serde_json::to_vec(&json!({
                    "status": "ok",
                    "cached": false,
                    "index_version": 1,
                    "attempts": 1,
                    "chunks": [valid_chunk.clone(), valid_chunk.clone(), valid_chunk.clone()],
                    "best_score": 0.9,
                    "suggestion": null
                }))),
            ),
            KnowledgeErrorKind::Malformed,
        ),
        (
            "insufficient_with_two_chunks",
            http_response(
                "200 OK",
                "",
                &must(serde_json::to_vec(&json!({
                    "status": "insufficient",
                    "cached": false,
                    "index_version": 1,
                    "attempts": 2,
                    "chunks": [valid_chunk.clone(), valid_chunk.clone()],
                    "best_score": 0.2,
                    "suggestion": null
                }))),
            ),
            KnowledgeErrorKind::Malformed,
        ),
        (
            "attempts_exceed_max",
            http_response(
                "200 OK",
                "",
                &must(serde_json::to_vec(&json!({
                    "status": "ok",
                    "cached": false,
                    "index_version": 1,
                    "attempts": 4,
                    "chunks": [valid_chunk],
                    "best_score": 0.9,
                    "suggestion": null
                }))),
            ),
            KnowledgeErrorKind::Malformed,
        ),
        (
            "http_422_never_leaks_query",
            http_response(
                "422 Unprocessable Entity",
                "",
                format!(r#"{{"detail":"bad input {canary_query}"}}"#).as_bytes(),
            ),
            KnowledgeErrorKind::Rejected,
        ),
        (
            "http_503_never_leaks_body",
            http_response(
                "503 Service Unavailable",
                "",
                format!(r#"{{"detail":"db down {canary_query}"}}"#).as_bytes(),
            ),
            KnowledgeErrorKind::Unavailable,
        ),
    ];

    for (label, raw_response, expected_kind) in cases {
        let (url, _hits) = spawn_one_shot_http_server(raw_response);
        let client = must(MlWorkerClient::new(&url));
        let result = client.search(&query).await;
        match result {
            Ok(_) => panic!("malicious case {label} unexpectedly succeeded"),
            Err(error) => {
                assert_eq!(error.kind, expected_kind, "case {label}: {error}");
                assert!(
                    !error.message.contains(canary_query),
                    "case {label} leaked query in error: {}",
                    error.message
                );
            }
        }
    }
}
