use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::mpsc;
use std::thread;

use adapter_mlworker::{MlWorkerClient, MlWorkerClientError, MAX_RESPONSE_BYTES};
use chrono::{DateTime, Duration, TimeZone, Utc};
use ledger_app::{
    KnowledgeDocType, KnowledgeErrorKind, KnowledgeQuery, KnowledgeSearch, KnowledgeStatus,
};
use serde_json::{json, Value};
use uuid::Uuid;

fn fixed_time() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 7, 10, 12, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("invalid fixed timestamp"))
}

fn sample_query() -> KnowledgeQuery {
    KnowledgeQuery {
        query: "bitcoin halving supply".to_string(),
        as_of: fixed_time(),
        doc_types: vec![KnowledgeDocType::Thesis],
        asset: Some("BTC".to_string()),
        top_k: 3,
    }
}

fn wire_chunk(written_at: DateTime<Utc>, score: f64) -> Value {
    json!({
        "chunk_id": Uuid::new_v4(),
        "doc_id": Uuid::new_v4(),
        "title": "Bitcoin Thesis",
        "source_path": "thesis/btc.md",
        "doc_type": "thesis",
        "asset": "BTC",
        "written_at": written_at.to_rfc3339(),
        "section": "Supply",
        "content": "Halving reduces issuance.",
        "score": score
    })
}

fn spawn_single_response_server(
    status_line: &str,
    body: Vec<u8>,
    declared_length: Option<usize>,
) -> (String, mpsc::Receiver<String>, thread::JoinHandle<()>) {
    let listener =
        TcpListener::bind("127.0.0.1:0").unwrap_or_else(|error| panic!("bind failed: {error:?}"));
    let address = listener
        .local_addr()
        .unwrap_or_else(|error| panic!("local_addr failed: {error:?}"));
    let (sender, receiver) = mpsc::channel();
    let status = status_line.to_string();

    let handle = thread::spawn(move || {
        let (mut stream, _) = listener
            .accept()
            .unwrap_or_else(|error| panic!("accept failed: {error:?}"));
        let mut buffer = Vec::new();
        let mut chunk = [0u8; 4096];
        let mut content_length = 0usize;
        let mut header_end = None;
        while let Ok(read) = stream.read(&mut chunk) {
            if read == 0 {
                break;
            }
            buffer.extend_from_slice(&chunk[..read]);
            if header_end.is_none() {
                if let Some(position) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
                    let end = position + 4;
                    header_end = Some(end);
                    let headers = String::from_utf8_lossy(&buffer[..end]);
                    for line in headers.lines() {
                        if let Some((name, value)) = line.split_once(':') {
                            if name.eq_ignore_ascii_case("content-length") {
                                content_length = value.trim().parse().unwrap_or(0);
                            }
                        }
                    }
                }
            }
            if let Some(end) = header_end {
                if buffer.len() >= end + content_length {
                    break;
                }
            }
        }
        let body_text = header_end
            .map(|end| String::from_utf8_lossy(&buffer[end..]).to_string())
            .unwrap_or_default();
        let _ = sender.send(body_text);

        let length = declared_length.unwrap_or(body.len());
        let response_head = format!(
            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {length}\r\nConnection: close\r\n\r\n"
        );
        let _ = stream.write_all(response_head.as_bytes());
        let _ = stream.write_all(&body);
        let _ = stream.flush();
    });

    (format!("http://{address}"), receiver, handle)
}

#[test]
fn ml_worker_client_validates_loopback_urls_and_normalizes_paths() {
    for (input, expected) in [
        ("http://127.0.0.1:8765", "http://127.0.0.1:8765/rag/search"),
        (
            "https://127.0.0.1:8765",
            "https://127.0.0.1:8765/rag/search",
        ),
        ("http://localhost:8765", "http://localhost:8765/rag/search"),
        ("http://[::1]:8765", "http://[::1]:8765/rag/search"),
        (
            "http://127.0.0.1:8765/prefix",
            "http://127.0.0.1:8765/prefix/rag/search",
        ),
        (
            "http://127.0.0.1:8765/prefix/",
            "http://127.0.0.1:8765/prefix/rag/search",
        ),
    ] {
        let client = MlWorkerClient::new(input)
            .unwrap_or_else(|error| panic!("expected valid url {input}: {error:?}"));
        assert_eq!(client.search_url().as_str(), expected);
    }

    for rejected in [
        "not-a-url",
        "ftp://127.0.0.1:8765",
        "http://10.0.0.5:8765",
        "http://example.com:8765",
        "http://localhost.evil:8765",
        "http://user:pass@127.0.0.1:8765",
        "http://127.0.0.1:8765?debug=1",
        "http://127.0.0.1:8765#section",
    ] {
        let outcome = MlWorkerClient::new(rejected);
        assert!(
            matches!(outcome, Err(MlWorkerClientError::InvalidUrl(_))),
            "{rejected}: {outcome:?}"
        );
    }
}

#[tokio::test]
async fn ml_worker_client_round_trips_ok_and_insufficient_zero_or_one_chunk() {
    let query = sample_query();
    let written_at = fixed_time() - Duration::days(1);
    let ok_payload = serde_json::to_vec(&json!({
        "status": "ok",
        "cached": true,
        "index_version": 5,
        "attempts": 1,
        "queries": ["bitcoin halving supply"],
        "chunks": [wire_chunk(written_at, 0.85)],
        "best_score": 0.85,
        "suggestion": null
    }))
    .unwrap_or_else(|error| panic!("{error:?}"));
    let (base_url, receiver, handle) = spawn_single_response_server("200 OK", ok_payload, None);
    let client = MlWorkerClient::new(&base_url).unwrap_or_else(|error| panic!("{error:?}"));

    let result = client
        .search(&query)
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    handle.join().unwrap_or_else(|error| panic!("{error:?}"));

    let sent_body: Value =
        serde_json::from_str(&receiver.recv().unwrap_or_else(|error| panic!("{error:?}")))
            .unwrap_or_else(|error| panic!("{error:?}"));
    assert_eq!(sent_body["query"], "bitcoin halving supply");
    assert_eq!(sent_body["doc_types"], json!(["thesis"]));
    assert_eq!(sent_body["asset"], "BTC");
    assert_eq!(sent_body["top_k"], 3);

    assert_eq!(result.status, KnowledgeStatus::Ok);
    assert!(result.cached);
    assert_eq!(result.index_version, 5);
    assert_eq!(result.attempts, 1);
    assert_eq!(result.chunks.len(), 1);
    assert_eq!(result.chunks[0].doc_type, KnowledgeDocType::Thesis);

    for chunk_list in [vec![], vec![wire_chunk(written_at, 0.21)]] {
        let expected_len = chunk_list.len();
        let payload = serde_json::to_vec(&json!({
            "status": "insufficient",
            "cached": false,
            "index_version": 5,
            "attempts": 2,
            "queries": ["bitcoin halving supply"],
            "chunks": chunk_list,
            "best_score": if expected_len == 0 { Value::Null } else { json!(0.21) },
            "suggestion": {
                "topic": "bitcoin halving supply",
                "doc_types": ["thesis"],
                "asset": "BTC",
                "written_before": fixed_time().to_rfc3339()
            }
        }))
        .unwrap_or_else(|error| panic!("{error:?}"));
        let (url, _, server_handle) = spawn_single_response_server("200 OK", payload, None);
        let insufficient_client =
            MlWorkerClient::new(&url).unwrap_or_else(|error| panic!("{error:?}"));
        let insufficient = insufficient_client
            .search(&query)
            .await
            .unwrap_or_else(|error| panic!("{error:?}"));
        server_handle
            .join()
            .unwrap_or_else(|error| panic!("{error:?}"));
        assert_eq!(insufficient.status, KnowledgeStatus::Insufficient);
        assert_eq!(insufficient.chunks.len(), expected_len);
        assert!(insufficient.suggestion.is_some());
    }
}

#[tokio::test]
async fn ml_worker_client_rejects_malformed_responses_and_anti_lookahead_violations() {
    let query = sample_query();
    let valid_time = fixed_time() - Duration::hours(1);
    let future_time = fixed_time() + Duration::seconds(1);

    let mut oversized_title_chunk = wire_chunk(valid_time, 0.7);
    oversized_title_chunk["title"] = json!("T".repeat(301));

    let mut unknown_type_chunk = wire_chunk(valid_time, 0.7);
    unknown_type_chunk["doc_type"] = json!("diary");

    let mut oversized_content_chunk = wire_chunk(valid_time, 0.7);
    oversized_content_chunk["content"] = json!("C".repeat(8001));

    let malformed_bodies = vec![
        b"not json".to_vec(),
        serde_json::to_vec(&json!({
            "status": "partial",
            "cached": false,
            "index_version": 1,
            "attempts": 1,
            "chunks": [],
            "best_score": null,
            "suggestion": null
        }))
        .unwrap_or_else(|error| panic!("{error:?}")),
        serde_json::to_vec(&json!({
            "status": "ok",
            "cached": false,
            "index_version": 1,
            "attempts": 4,
            "chunks": [wire_chunk(valid_time, 0.7)],
            "best_score": 0.7,
            "suggestion": null
        }))
        .unwrap_or_else(|error| panic!("{error:?}")),
        serde_json::to_vec(&json!({
            "status": "ok",
            "cached": false,
            "index_version": 1,
            "attempts": 1,
            "chunks": [
                wire_chunk(valid_time, 0.9),
                wire_chunk(valid_time, 0.8),
                wire_chunk(valid_time, 0.7),
                wire_chunk(valid_time, 0.6)
            ],
            "best_score": 0.9,
            "suggestion": null
        }))
        .unwrap_or_else(|error| panic!("{error:?}")),
        serde_json::to_vec(&json!({
            "status": "ok",
            "cached": false,
            "index_version": 1,
            "attempts": 1,
            "chunks": [wire_chunk(valid_time, 1.05)],
            "best_score": 0.7,
            "suggestion": null
        }))
        .unwrap_or_else(|error| panic!("{error:?}")),
        serde_json::to_vec(&json!({
            "status": "ok",
            "cached": false,
            "index_version": 1,
            "attempts": 1,
            "chunks": [wire_chunk(valid_time, 0.7)],
            "best_score": 1.2,
            "suggestion": null
        }))
        .unwrap_or_else(|error| panic!("{error:?}")),
        serde_json::to_vec(&json!({
            "status": "ok",
            "cached": false,
            "index_version": 1,
            "attempts": 1,
            "chunks": [unknown_type_chunk],
            "best_score": 0.7,
            "suggestion": null
        }))
        .unwrap_or_else(|error| panic!("{error:?}")),
        serde_json::to_vec(&json!({
            "status": "ok",
            "cached": false,
            "index_version": 1,
            "attempts": 1,
            "chunks": [wire_chunk(future_time, 0.7)],
            "best_score": 0.7,
            "suggestion": null
        }))
        .unwrap_or_else(|error| panic!("{error:?}")),
        serde_json::to_vec(&json!({
            "status": "insufficient",
            "cached": false,
            "index_version": 1,
            "attempts": 2,
            "chunks": [wire_chunk(future_time, 0.2)],
            "best_score": 0.2,
            "suggestion": null
        }))
        .unwrap_or_else(|error| panic!("{error:?}")),
        serde_json::to_vec(&json!({
            "status": "insufficient",
            "cached": false,
            "index_version": 1,
            "attempts": 2,
            "chunks": [wire_chunk(valid_time, 0.2), wire_chunk(valid_time, 0.1)],
            "best_score": 0.2,
            "suggestion": null
        }))
        .unwrap_or_else(|error| panic!("{error:?}")),
        serde_json::to_vec(&json!({
            "status": "ok",
            "cached": false,
            "index_version": 1,
            "attempts": 1,
            "chunks": [oversized_title_chunk],
            "best_score": 0.7,
            "suggestion": null
        }))
        .unwrap_or_else(|error| panic!("{error:?}")),
        serde_json::to_vec(&json!({
            "status": "ok",
            "cached": false,
            "index_version": 1,
            "attempts": 1,
            "chunks": [oversized_content_chunk],
            "best_score": 0.7,
            "suggestion": null
        }))
        .unwrap_or_else(|error| panic!("{error:?}")),
    ];

    for (index, body) in malformed_bodies.into_iter().enumerate() {
        let (url, _, handle) = spawn_single_response_server("200 OK", body, None);
        let client = MlWorkerClient::new(&url).unwrap_or_else(|error| panic!("{error:?}"));
        let error = match client.search(&query).await {
            Ok(result) => panic!("case {index} unexpectedly succeeded: {result:?}"),
            Err(error) => error,
        };
        handle.join().unwrap_or_else(|error| panic!("{error:?}"));
        assert_eq!(error.kind, KnowledgeErrorKind::Malformed, "case {index}");
    }

    let (oversized_url, _, oversized_handle) =
        spawn_single_response_server("200 OK", Vec::new(), Some(MAX_RESPONSE_BYTES + 1));
    let oversized_client =
        MlWorkerClient::new(&oversized_url).unwrap_or_else(|error| panic!("{error:?}"));
    let oversized_error = match oversized_client.search(&query).await {
        Ok(result) => panic!("oversized response unexpectedly succeeded: {result:?}"),
        Err(error) => error,
    };
    let _ = oversized_handle.join();
    assert_eq!(oversized_error.kind, KnowledgeErrorKind::Malformed);
}

#[tokio::test]
async fn ml_worker_client_maps_http_errors_and_connection_refused_without_leaking_query() {
    let query = KnowledgeQuery {
        query: "secret_personal_question_marker".to_string(),
        ..sample_query()
    };

    for (status_line, expected_kind) in [
        ("422 Unprocessable Entity", KnowledgeErrorKind::Rejected),
        ("400 Bad Request", KnowledgeErrorKind::Rejected),
        ("503 Service Unavailable", KnowledgeErrorKind::Unavailable),
        ("500 Internal Server Error", KnowledgeErrorKind::Unavailable),
    ] {
        let (url, _, handle) = spawn_single_response_server(status_line, b"{}".to_vec(), None);
        let client = MlWorkerClient::new(&url).unwrap_or_else(|error| panic!("{error:?}"));
        let error = match client.search(&query).await {
            Ok(result) => panic!("{status_line} unexpectedly succeeded: {result:?}"),
            Err(error) => error,
        };
        handle.join().unwrap_or_else(|error| panic!("{error:?}"));
        assert_eq!(error.kind, expected_kind, "{status_line}");
        assert!(!error.message.contains("secret_personal_question_marker"));
    }

    let closed_listener =
        TcpListener::bind("127.0.0.1:0").unwrap_or_else(|error| panic!("bind failed: {error:?}"));
    let closed_address = closed_listener
        .local_addr()
        .unwrap_or_else(|error| panic!("local_addr failed: {error:?}"));
    drop(closed_listener);

    let refused_client = MlWorkerClient::new(&format!("http://{closed_address}"))
        .unwrap_or_else(|error| panic!("{error:?}"));
    let refused_error = match refused_client.search(&query).await {
        Ok(result) => panic!("closed port unexpectedly succeeded: {result:?}"),
        Err(error) => error,
    };
    assert_eq!(refused_error.kind, KnowledgeErrorKind::Unavailable);
    assert!(!refused_error
        .message
        .contains("secret_personal_question_marker"));
}
