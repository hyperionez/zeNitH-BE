use std::fmt::Display;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use adapter_exchanges::{
    api_key_info, encode_query, sign_payload, BybitClient, BybitCredentials,
    MAX_BYBIT_RESPONSE_BYTES, RECV_WINDOW,
};
use chrono::{DateTime, TimeZone, Utc};
use ledger_app::{AppError, Clock, ExchangeErrorKind, ExchangeSource, NoSyncProgress, Sleeper};
use secrecy::SecretString;
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[derive(Debug)]
struct FixedClock(DateTime<Utc>);

impl Clock for FixedClock {
    fn now(&self) -> DateTime<Utc> {
        self.0
    }
}

#[derive(Default)]
struct NoopSleeper;

impl Sleeper for NoopSleeper {
    async fn sleep(&self, _duration: Duration) {}
}

fn must<T, E: Display>(result: Result<T, E>) -> T {
    result.unwrap_or_else(|error| panic!("{error}"))
}

fn fixed_now() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 8, 10, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("invalid timestamp"))
}

fn test_credentials(key: &str, secret: &str) -> BybitCredentials {
    BybitCredentials {
        api_key: SecretString::from(key.to_string()),
        api_secret: SecretString::from(secret.to_string()),
    }
}

fn extract_exchange_error(error: AppError) -> ledger_app::ExchangeClientError {
    match error {
        AppError::Exchange(exchange_error) => exchange_error,
        other => panic!("expected AppError::Exchange, got {other:?}"),
    }
}

async fn spawn_static_server(response_bytes: Vec<u8>) -> (String, tokio::task::JoinHandle<()>) {
    let listener = must(TcpListener::bind("127.0.0.1:0").await);
    let address = must(listener.local_addr());
    let handle = tokio::spawn(async move {
        if let Ok((mut socket, _)) = listener.accept().await {
            let mut buffer = [0u8; 4096];
            let _ = socket.read(&mut buffer).await;
            let _ = socket.write_all(&response_bytes).await;
            let _ = socket.shutdown().await;
        }
    });
    (format!("http://{address}"), handle)
}

async fn spawn_chunked_overflow_server() -> (String, tokio::task::JoinHandle<()>) {
    let listener = must(TcpListener::bind("127.0.0.1:0").await);
    let address = must(listener.local_addr());
    let handle = tokio::spawn(async move {
        if let Ok((mut socket, _)) = listener.accept().await {
            let mut buffer = [0u8; 4096];
            let _ = socket.read(&mut buffer).await;
            let header = b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n";
            if socket.write_all(header).await.is_err() {
                return;
            }
            let chunk = vec![b'a'; 64 * 1024];
            let chunk_header = format!("{:x}\r\n", chunk.len());
            let total_chunks = (MAX_BYBIT_RESPONSE_BYTES / chunk.len()) + 4;
            for _ in 0..total_chunks {
                if socket.write_all(chunk_header.as_bytes()).await.is_err() {
                    return;
                }
                if socket.write_all(&chunk).await.is_err() {
                    return;
                }
                if socket.write_all(b"\r\n").await.is_err() {
                    return;
                }
            }
            let _ = socket.write_all(b"0\r\n\r\n").await;
        }
    });
    (format!("http://{address}"), handle)
}

fn http_json_response(status: &str, body: &Value) -> Vec<u8> {
    let payload = body.to_string();
    format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
        payload.len()
    )
    .into_bytes()
}

#[tokio::test]
async fn verify_read_only_key_fails_closed_on_write_malformed_and_expired_keys() {
    let now = fixed_now();

    let valid_payload = json!({
        "readOnly": 1,
        "uta": 1,
        "expiredAt": "2027-03-01T00:00:00Z",
        "ips": ["203.0.113.10"],
        "permissions": {
            "Spot": ["SpotTrade"],
            "Wallet": ["AccountTransfer"],
            "Exchange": ["ExchangeHistory"]
        }
    });
    let valid_info = must(api_key_info(&valid_payload, now));
    assert!(valid_info.read_only);
    assert!(valid_info.is_unified_account);
    assert!(valid_info.has_ip_restriction);
    assert!(!valid_info.expires_soon);

    let expiring_soon = json!({
        "readOnly": 1,
        "uta": 1,
        "expiredAt": "2026-12-15T00:00:00Z",
        "ips": ["203.0.113.10"],
        "permissions": { "Spot": ["SpotTrade"] }
    });
    assert!(must(api_key_info(&expiring_soon, now)).expires_soon);

    for bad_ips in [
        json!([]),
        json!(["*"]),
        json!(["203.0.113.10", "*"]),
        json!([""]),
        json!(["   "]),
        json!(null),
    ] {
        let payload = json!({
            "readOnly": 1,
            "uta": 1,
            "expiredAt": "2027-03-01T00:00:00Z",
            "ips": bad_ips,
            "permissions": { "Spot": ["SpotTrade"] }
        });
        let info = must(api_key_info(&payload, now));
        assert!(
            !info.has_ip_restriction,
            "ips {bad_ips} must not report IP restriction"
        );
    }

    for not_readonly in [
        json!({ "readOnly": 0, "uta": 1, "permissions": { "Spot": ["SpotTrade"] } }),
        json!({ "readOnly": 2, "uta": 1, "permissions": { "Spot": ["SpotTrade"] } }),
        json!({ "readOnly": null, "uta": 1, "permissions": { "Spot": ["SpotTrade"] } }),
        json!({ "uta": 1, "permissions": { "Spot": ["SpotTrade"] } }),
        json!({ "readOnly": "0", "uta": 1, "permissions": { "Spot": ["SpotTrade"] } }),
        json!({ "readOnly": "true", "uta": 1, "permissions": { "Spot": ["SpotTrade"] } }),
    ] {
        let error = api_key_info(&not_readonly, now).unwrap_err();
        assert_eq!(
            error.kind,
            ExchangeErrorKind::KeyNotReadOnly,
            "{not_readonly}"
        );
    }

    for forbidden_wallet in [
        json!(["Withdraw"]),
        json!(["SubMemberTransfer"]),
        json!(["AccountTransfer", "Withdraw"]),
    ] {
        let payload = json!({
            "readOnly": 1,
            "uta": 1,
            "permissions": { "Wallet": forbidden_wallet }
        });
        let error = api_key_info(&payload, now).expect_err(&format!(
            "wallet permission {forbidden_wallet} must be rejected"
        ));
        assert_eq!(error.kind, ExchangeErrorKind::KeyWithdrawPermission);
    }

    for expired in [
        json!({ "readOnly": 1, "uta": 1, "expiredAt": "2026-12-08T10:00:00Z", "permissions": { "Spot": ["SpotTrade"] } }),
        json!({ "readOnly": 1, "uta": 1, "expiredAt": "2026-01-01T00:00:00Z", "permissions": { "Spot": ["SpotTrade"] } }),
    ] {
        let error = api_key_info(&expired, now).unwrap_err();
        assert_eq!(error.kind, ExchangeErrorKind::KeyExpired);
    }

    for non_unified in [
        json!({ "readOnly": 1, "uta": 0, "permissions": { "Spot": ["SpotTrade"] } }),
        json!({ "readOnly": 1, "uta": null, "permissions": { "Spot": ["SpotTrade"] } }),
        json!({ "readOnly": 1, "permissions": { "Spot": ["SpotTrade"] } }),
    ] {
        let error = api_key_info(&non_unified, now).unwrap_err();
        assert_eq!(error.kind, ExchangeErrorKind::AccountNotUnified);
    }

    let envelope = json!({
        "retCode": 0,
        "retMsg": "OK",
        "result": {
            "readOnly": 0,
            "uta": 1,
            "permissions": { "Spot": ["SpotTrade"] }
        }
    });
    let (base_url, handle) = spawn_static_server(http_json_response("200 OK", &envelope)).await;
    let client = must(BybitClient::new(
        &base_url,
        test_credentials("FAKE_KEY_READONLY_CHECK", "FAKE_SECRET_READONLY_CHECK"),
        FixedClock(now),
    ));
    let error = extract_exchange_error(client.verify_read_only_key(now).await.unwrap_err());
    let _ = handle.await;
    assert_eq!(error.kind, ExchangeErrorKind::KeyNotReadOnly);
}

#[test]
fn verify_read_only_key_fails_closed_on_missing_malformed_or_case_varied_permissions() {
    let now = fixed_now();

    for forbidden_wallet in [
        json!(["withdraw"]),
        json!([" Withdraw "]),
        json!(["submembertransfer"]),
    ] {
        let payload = json!({
            "readOnly": 1,
            "uta": 1,
            "permissions": { "Wallet": forbidden_wallet }
        });
        let error = api_key_info(&payload, now).expect_err(&format!(
            "wallet permission {forbidden_wallet} must be rejected"
        ));
        assert_eq!(error.kind, ExchangeErrorKind::KeyWithdrawPermission);
    }

    for malformed_permissions in [
        json!({ "readOnly": 1, "uta": 1 }),
        json!({ "readOnly": 1, "uta": 1, "permissions": null }),
        json!({ "readOnly": 1, "uta": 1, "permissions": [] }),
        json!({ "readOnly": 1, "uta": 1, "permissions": "Withdraw" }),
        json!({ "readOnly": 1, "uta": 1, "permissions": { "Wallet": "Withdraw" } }),
        json!({ "readOnly": 1, "uta": 1, "permissions": { "Wallet": [123] } }),
    ] {
        assert!(
            api_key_info(&malformed_permissions, now).is_err(),
            "malformed permissions must fail closed: {malformed_permissions}"
        );
    }
}

#[test]
fn verify_read_only_key_treats_non_string_ips_as_unrestricted() {
    let now = fixed_now();
    for bad_ips in [json!([null]), json!([123]), json!(["203.0.113.10", null])] {
        let payload = json!({
            "readOnly": 1,
            "uta": 1,
            "expiredAt": "2027-03-01T00:00:00Z",
            "ips": bad_ips,
            "permissions": { "Spot": ["SpotTrade"] }
        });
        let info = must(api_key_info(&payload, now));
        assert!(
            !info.has_ip_restriction,
            "non-string ips {bad_ips} must not report has_ip_restriction == true"
        );
    }
}

#[test]
fn bybit_client_rejects_non_https_non_loopback_userinfo_and_invalid_urls() {
    let now = fixed_now();
    let rejected_urls = [
        "http://api.bybit.com",
        "http://example.test",
        "http://127.0.0.2:8080",
        "http://127.0.0.1.evil.test",
        "http://localhost.evil.test",
        "http://169.254.169.254/latest/meta-data",
        "http://0.0.0.0:8080",
        "http://[::ffff:127.0.0.1]:8080",
        "ftp://api.bybit.com",
        "file:///etc/passwd",
        "gopher://127.0.0.1:8080",
        "javascript:alert(1)",
        "https://user:pass@api.bybit.com",
        "https://user@api.bybit.com",
        "https://api.bybit.com@evil.test",
        "http://user:pass@127.0.0.1:8080",
        "https://api.bybit.com?secret=1",
        "https://api.bybit.com#fragment",
        "",
        "not-a-url",
        "https://",
        "http://:8080",
    ];

    for bad_url in rejected_urls {
        let result = BybitClient::new(
            bad_url,
            test_credentials("FAKE_KEY_URL", "FAKE_SECRET_URL"),
            FixedClock(now),
        );
        assert!(result.is_err(), "base url must be rejected: {bad_url}");
    }

    for allowed_url in [
        "https://api.bybit.com",
        "http://127.0.0.1:18080",
        "http://localhost:18080",
        "http://[::1]:18080",
    ] {
        let result = BybitClient::new(
            allowed_url,
            test_credentials("FAKE_KEY_URL", "FAKE_SECRET_URL"),
            FixedClock(now),
        );
        assert!(result.is_ok(), "valid base url rejected: {allowed_url}");
    }
}

#[tokio::test]
async fn redirect_responses_are_rejected_and_never_forward_auth_headers() {
    let now = fixed_now();
    let fake_key = "FAKE_BYBIT_KEY_REDIRECT_CANARY";
    let fake_secret = "FAKE_BYBIT_SECRET_REDIRECT_CANARY";

    for (status_code, status_line) in [
        (301u16, "301 Moved Permanently"),
        (302u16, "302 Found"),
        (307u16, "307 Temporary Redirect"),
    ] {
        let trap_listener = must(TcpListener::bind("127.0.0.1:0").await);
        let trap_address = must(trap_listener.local_addr());
        let trap_hits = Arc::new(AtomicUsize::new(0));
        let trap_captured = Arc::new(Mutex::new(String::new()));
        let hits_clone = Arc::clone(&trap_hits);
        let captured_clone = Arc::clone(&trap_captured);
        let trap_handle = tokio::spawn(async move {
            if let Ok(Ok((mut socket, _))) =
                tokio::time::timeout(Duration::from_millis(250), trap_listener.accept()).await
            {
                hits_clone.fetch_add(1, Ordering::SeqCst);
                let mut buffer = [0u8; 4096];
                if let Ok(read_bytes) = socket.read(&mut buffer).await {
                    let received = String::from_utf8_lossy(&buffer[..read_bytes]).to_string();
                    *captured_clone
                        .lock()
                        .unwrap_or_else(|error| panic!("{error:?}")) = received;
                }
            }
        });

        let redirect_response = format!(
            "HTTP/1.1 {status_line}\r\nLocation: http://{trap_address}/steal\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        )
        .into_bytes();
        let (origin_url, origin_handle) = spawn_static_server(redirect_response).await;
        let client = must(BybitClient::new(
            &origin_url,
            test_credentials(fake_key, fake_secret),
            FixedClock(now),
        ));

        let error = extract_exchange_error(client.verify_read_only_key(now).await.unwrap_err());
        let _ = origin_handle.await;
        let _ = trap_handle.await;

        assert_eq!(error.kind, ExchangeErrorKind::Status(status_code));
        assert_eq!(trap_hits.load(Ordering::SeqCst), 0);
        let captured = trap_captured
            .lock()
            .unwrap_or_else(|error| panic!("{error:?}"))
            .clone();
        assert!(captured.is_empty());
        assert!(!error.to_string().contains(fake_key));
        assert!(!error.to_string().contains(fake_secret));
        assert!(!error.to_string().contains(&trap_address.to_string()));
    }
}

#[tokio::test]
async fn oversized_responses_are_rejected_before_unbounded_allocation() {
    let now = fixed_now();

    let header_only = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        MAX_BYBIT_RESPONSE_BYTES + 1
    )
    .into_bytes();
    let (content_length_url, cl_handle) = spawn_static_server(header_only).await;
    let client_cl = must(BybitClient::new(
        &content_length_url,
        test_credentials("FAKE_KEY_DOS", "FAKE_SECRET_DOS"),
        FixedClock(now),
    ));
    let cl_error = extract_exchange_error(client_cl.verify_read_only_key(now).await.unwrap_err());
    let _ = cl_handle.await;
    assert_eq!(cl_error.kind, ExchangeErrorKind::ResponseTooLarge);

    let (chunked_url, chunked_handle) = spawn_chunked_overflow_server().await;
    let client_chunked = must(BybitClient::new(
        &chunked_url,
        test_credentials("FAKE_KEY_DOS", "FAKE_SECRET_DOS"),
        FixedClock(now),
    ));
    let chunked_error =
        extract_exchange_error(client_chunked.verify_read_only_key(now).await.unwrap_err());
    let _ = chunked_handle.await;
    assert_eq!(chunked_error.kind, ExchangeErrorKind::ResponseTooLarge);
}

#[tokio::test]
async fn error_outputs_and_debug_never_leak_api_key_secret_signature_or_query() {
    let now = fixed_now();
    let fake_key = "CANARY_API_KEY_7F9E2B1A";
    let fake_secret = "CANARY_API_SECRET_4C8D0E6F";
    let query = encode_query(&[("accountType", "UNIFIED".to_string())]);
    let expected_signature = sign_payload(
        fake_secret,
        now.timestamp_millis(),
        fake_key,
        RECV_WINDOW,
        &query,
    )
    .unwrap_or_else(|| panic!("signature generation failed"));
    let empty_signature = sign_payload(
        fake_secret,
        now.timestamp_millis(),
        fake_key,
        RECV_WINDOW,
        "",
    )
    .unwrap_or_else(|| panic!("empty signature generation failed"));

    let credentials = test_credentials(fake_key, fake_secret);
    let credentials_debug = format!("{credentials:?}");
    assert!(!credentials_debug.contains(fake_key));
    assert!(!credentials_debug.contains(fake_secret));

    let assert_redacted = |label: &str, error: AppError| {
        let display_text = format!("{error}");
        let debug_text = format!("{error:?}");
        for text in [&display_text, &debug_text] {
            assert!(!text.contains(fake_key), "{label} leaked api_key: {text}");
            assert!(
                !text.contains(fake_secret),
                "{label} leaked api_secret: {text}"
            );
            assert!(
                !text.contains(&expected_signature),
                "{label} leaked signature: {text}"
            );
            assert!(
                !text.contains(&empty_signature),
                "{label} leaked empty signature: {text}"
            );
            assert!(
                !text.contains("accountType=UNIFIED"),
                "{label} leaked signed query: {text}"
            );
            assert!(
                !text.contains("X-BAPI-SIGN"),
                "{label} leaked header name: {text}"
            );
        }
    };

    let empty_client = must(BybitClient::new(
        "http://127.0.0.1:9",
        test_credentials("   ", fake_secret),
        FixedClock(now),
    ));
    let client_debug = format!("{empty_client:?}");
    assert!(!client_debug.contains(fake_secret));
    assert_redacted(
        "empty credentials",
        empty_client.verify_read_only_key(now).await.unwrap_err(),
    );

    let (http_401_url, handle_401) = spawn_static_server(http_json_response(
        "401 Unauthorized",
        &json!({ "retCode": 10003, "retMsg": format!("invalid key {fake_key}") }),
    ))
    .await;
    let client_401 = must(BybitClient::new(
        &http_401_url,
        test_credentials(fake_key, fake_secret),
        FixedClock(now),
    ));
    assert_redacted(
        "http 401",
        client_401
            .fetch_wallet_balances(now, &NoopSleeper, &NoSyncProgress)
            .await
            .unwrap_err(),
    );
    let _ = handle_401.await;

    let (ret_10004_url, handle_10004) = spawn_static_server(http_json_response(
        "200 OK",
        &json!({
            "retCode": 10004,
            "retMsg": format!("error sign! origin_string[{}{fake_key}{RECV_WINDOW}{query}] sign[{expected_signature}]", now.timestamp_millis())
        }),
    ))
    .await;
    let client_10004 = must(BybitClient::new(
        &ret_10004_url,
        test_credentials(fake_key, fake_secret),
        FixedClock(now),
    ));
    let err_10004 = client_10004
        .fetch_wallet_balances(now, &NoopSleeper, &NoSyncProgress)
        .await
        .unwrap_err();
    assert_redacted("retCode 10004", err_10004);
    let _ = handle_10004.await;

    let (ret_10001_url, handle_10001) = spawn_static_server(http_json_response(
        "200 OK",
        &json!({
            "retCode": 10001,
            "retMsg": format!("echoed {fake_key} {fake_secret} {expected_signature} accountType=UNIFIED")
        }),
    ))
    .await;
    let client_10001 = must(BybitClient::new(
        &ret_10001_url,
        test_credentials(fake_key, fake_secret),
        FixedClock(now),
    ));
    let err_10001 = client_10001
        .fetch_wallet_balances(now, &NoopSleeper, &NoSyncProgress)
        .await
        .unwrap_err();
    assert_redacted("retCode 10001 fallback", err_10001);
    let _ = handle_10001.await;

    let (malformed_url, handle_malformed) = spawn_static_server(
        b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 11\r\nConnection: close\r\n\r\nnot-a-json!".to_vec(),
    )
    .await;
    let client_malformed = must(BybitClient::new(
        &malformed_url,
        test_credentials(fake_key, fake_secret),
        FixedClock(now),
    ));
    assert_redacted(
        "malformed json",
        client_malformed
            .verify_read_only_key(now)
            .await
            .unwrap_err(),
    );
    let _ = handle_malformed.await;

    let unused_listener = must(TcpListener::bind("127.0.0.1:0").await);
    let dead_port = must(unused_listener.local_addr()).port();
    drop(unused_listener);
    let dead_client = must(BybitClient::new(
        &format!("http://127.0.0.1:{dead_port}"),
        test_credentials(fake_key, fake_secret),
        FixedClock(now),
    ));
    assert_redacted(
        "network error",
        dead_client
            .fetch_wallet_balances(now, &NoopSleeper, &NoSyncProgress)
            .await
            .unwrap_err(),
    );
}
