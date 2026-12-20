use std::fmt::Display;
use std::str::FromStr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use adapter_hyperevm::{signer_address, HyperEvmAnchor};
use ledger_app::{AnchorConfig, ChainErrorKind, ContractAddress};
use secrecy::SecretString;
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Notify;

const TEST_CHAIN_ID: u64 = 998;
const TEST_CONTRACT_HEX: &str = "0x1111111111111111111111111111111111111111";
const DUMMY_PRIVATE_KEY_HEX: &str =
    "0x0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const DUMMY_PRIVATE_KEY_RAW: &str =
    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const SECRET_PATH_TOKEN: &str = "SUPER_SECRET_BALANCE_PATH_TOKEN_777";
const SECRET_QUERY_TOKEN: &str = "SUPER_SECRET_BALANCE_QUERY_TOKEN_888";

fn must<T, E: Display>(result: Result<T, E>) -> T {
    result.unwrap_or_else(|error| panic!("{error}"))
}

fn test_contract() -> ContractAddress {
    must(ContractAddress::from_str(TEST_CONTRACT_HEX))
}

fn config_with_url(rpc_url: &str) -> AnchorConfig {
    AnchorConfig {
        rpc_url: rpc_url.to_string(),
        chain_id: TEST_CHAIN_ID,
        contract: test_contract(),
        perp_indices: vec![],
    }
}

struct MockHttpResponse {
    status_line: String,
    extra_headers: String,
    body: Vec<u8>,
}

impl MockHttpResponse {
    fn json_ok(payload: &Value) -> Self {
        Self {
            status_line: "200 OK".to_string(),
            extra_headers: "Content-Type: application/json\r\n".to_string(),
            body: must(serde_json::to_vec(payload)),
        }
    }

    fn status_text(status_line: &str, extra_headers: &str, body_text: &str) -> Self {
        Self {
            status_line: status_line.to_string(),
            extra_headers: format!("Content-Type: text/plain\r\n{extra_headers}"),
            body: body_text.as_bytes().to_vec(),
        }
    }
}

struct MockRpcServer {
    port: u16,
    shutdown: Arc<Notify>,
    handle: tokio::task::JoinHandle<()>,
}

impl MockRpcServer {
    async fn stop(self) {
        self.shutdown.notify_waiters();
        self.handle.abort();
        let _ = self.handle.await;
    }
}

async fn read_http_json_body(stream: &mut tokio::net::TcpStream) -> Option<Value> {
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 4096];
    let header_end = loop {
        let bytes_read = stream.read(&mut chunk).await.ok()?;
        if bytes_read == 0 {
            return None;
        }
        buffer.extend_from_slice(&chunk[..bytes_read]);
        if let Some(position) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            break position + 4;
        }
    };
    let header_text = String::from_utf8_lossy(&buffer[..header_end]);
    let content_length = header_text
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            if name.trim().eq_ignore_ascii_case("content-length") {
                value.trim().parse::<usize>().ok()
            } else {
                None
            }
        })
        .unwrap_or(0);
    while buffer.len() < header_end + content_length {
        let bytes_read = stream.read(&mut chunk).await.ok()?;
        if bytes_read == 0 {
            break;
        }
        buffer.extend_from_slice(&chunk[..bytes_read]);
    }
    let body_end = (header_end + content_length).min(buffer.len());
    serde_json::from_slice(&buffer[header_end..body_end]).ok()
}

async fn spawn_mock_rpc_server<Handler>(handler: Handler) -> MockRpcServer
where
    Handler: Fn(&str, &Value, &Value) -> MockHttpResponse + Send + Sync + 'static,
{
    let listener = must(TcpListener::bind("127.0.0.1:0").await);
    let port = must(listener.local_addr()).port();
    let shutdown = Arc::new(Notify::new());
    let shutdown_clone = Arc::clone(&shutdown);
    let shared_handler = Arc::new(handler);

    let handle = tokio::spawn(async move {
        loop {
            let accept_result = tokio::select! {
                _ = shutdown_clone.notified() => break,
                accepted = listener.accept() => accepted,
            };
            let Ok((mut stream, _peer)) = accept_result else {
                break;
            };
            let connection_handler = Arc::clone(&shared_handler);
            tokio::spawn(async move {
                let Some(request_json) = read_http_json_body(&mut stream).await else {
                    return;
                };
                let method = request_json
                    .get("method")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let params = request_json.get("params").unwrap_or(&Value::Null);
                let request_id = request_json.get("id").unwrap_or(&Value::Null);
                let response = connection_handler(method, params, request_id);
                let header = format!(
                    "HTTP/1.1 {}\r\nContent-Length: {}\r\nConnection: close\r\n{}\r\n",
                    response.status_line,
                    response.body.len(),
                    response.extra_headers
                );
                let _ = stream.write_all(header.as_bytes()).await;
                let _ = stream.write_all(&response.body).await;
                let _ = stream.flush().await;
            });
        }
    });

    MockRpcServer {
        port,
        shutdown,
        handle,
    }
}

#[test]
fn signer_address_derives_consistent_public_address_and_never_leaks_private_key() {
    let with_prefix = must(signer_address(&SecretString::from(
        DUMMY_PRIVATE_KEY_HEX.to_string(),
    )));
    let without_prefix = must(signer_address(&SecretString::from(format!(
        "  {DUMMY_PRIVATE_KEY_RAW}\r\n"
    ))));
    assert_eq!(with_prefix, without_prefix);
    let rendered = with_prefix.to_string();
    let debugged = format!("{with_prefix:?}");
    assert_eq!(rendered.len(), 42);
    assert!(rendered.starts_with("0x"));
    assert!(!rendered.contains(DUMMY_PRIVATE_KEY_RAW));
    assert!(!debugged.contains(DUMMY_PRIVATE_KEY_RAW));
}

#[test]
fn signer_address_parse_errors_never_leak_raw_key_material() {
    let sentinel = "PRIVATE_KEY_SENTINEL_NEVER_LEAK_4242";
    let invalid_keys = [
        "",
        "   ",
        "0x",
        "0x0000000000000000000000000000000000000000000000000000000000000000",
        "0xfffffffffffffffffffffffffffffffebaaedce6af48a03bbfd25e8cd0364141",
        "0x1234",
        sentinel,
        "0xZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZ",
    ];
    for bad_key in invalid_keys {
        let error = signer_address(&SecretString::from(bad_key.to_string()))
            .err()
            .unwrap_or_else(|| panic!("invalid key must fail: {bad_key:?}"));
        assert_eq!(error.kind, ChainErrorKind::MissingSigner);
        let display_text = error.to_string();
        let debug_text = format!("{error:?}");
        if bad_key.trim().len() >= 4 {
            assert!(!display_text.contains(bad_key.trim()), "{display_text}");
            assert!(!debug_text.contains(bad_key.trim()), "{debug_text}");
        }
        assert!(!display_text.contains(sentinel));
        assert!(!debug_text.contains(sentinel));
    }
}

#[tokio::test]
async fn balance_checks_chain_id_first_and_refuses_wrong_chain_without_calling_get_balance() {
    let balance_calls = Arc::new(AtomicUsize::new(0));
    let balance_calls_clone = Arc::clone(&balance_calls);
    let server = spawn_mock_rpc_server(move |method, _params, id| match method {
        "eth_chainId" => MockHttpResponse::json_ok(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": "0x1"
        })),
        "eth_getBalance" => {
            balance_calls_clone.fetch_add(1, Ordering::SeqCst);
            MockHttpResponse::json_ok(&json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": "0xde0b6b3a7640000"
            }))
        }
        _ => MockHttpResponse::status_text("404 Not Found", "", "unexpected"),
    })
    .await;

    let url = format!("http://127.0.0.1:{}/evm", server.port);
    let client = must(HyperEvmAnchor::read_only(&config_with_url(&url)));
    let account = must(signer_address(&SecretString::from(
        DUMMY_PRIVATE_KEY_HEX.to_string(),
    )));
    let error = client
        .balance(account)
        .await
        .err()
        .unwrap_or_else(|| panic!("balance must fail on wrong chain"));
    assert_eq!(error.kind, ChainErrorKind::WrongChain);
    assert_eq!(balance_calls.load(Ordering::SeqCst), 0);

    server.stop().await;
}

#[tokio::test]
async fn balance_redacts_rpc_secrets_from_error_payloads_and_blocks_redirects_and_oversized_bodies()
{
    let secret_url_port_server = spawn_mock_rpc_server(move |method, _params, id| match method {
        "eth_chainId" => MockHttpResponse::json_ok(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": format!("0x{TEST_CHAIN_ID:x}")
        })),
        "eth_getBalance" => MockHttpResponse::json_ok(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": {
                "code": -32000,
                "message": format!(
                    "upstream failed for /v2/{SECRET_PATH_TOKEN}?api_key={SECRET_QUERY_TOKEN}"
                )
            }
        })),
        _ => MockHttpResponse::status_text("404 Not Found", "", "unexpected"),
    })
    .await;

    let secret_url = format!(
        "http://127.0.0.1:{}/v2/{SECRET_PATH_TOKEN}?api_key={SECRET_QUERY_TOKEN}",
        secret_url_port_server.port
    );
    let client = must(HyperEvmAnchor::read_only(&config_with_url(&secret_url)));
    let account = must(signer_address(&SecretString::from(
        DUMMY_PRIVATE_KEY_HEX.to_string(),
    )));
    let error = client
        .balance(account)
        .await
        .err()
        .unwrap_or_else(|| panic!("RPC error must fail balance"));
    let display_text = error.to_string();
    let debug_text = format!("{error:?}");
    assert!(!display_text.contains(SECRET_PATH_TOKEN), "{display_text}");
    assert!(!display_text.contains(SECRET_QUERY_TOKEN), "{display_text}");
    assert!(!debug_text.contains(SECRET_PATH_TOKEN), "{debug_text}");
    assert!(!debug_text.contains(SECRET_QUERY_TOKEN), "{debug_text}");
    secret_url_port_server.stop().await;

    let redirect_server = spawn_mock_rpc_server(move |method, _params, id| match method {
        "eth_chainId" => MockHttpResponse::json_ok(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": format!("0x{TEST_CHAIN_ID:x}")
        })),
        "eth_getBalance" => MockHttpResponse::status_text(
            "302 Found",
            "Location: http://127.0.0.1:9/evil\r\n",
            "redirect",
        ),
        _ => MockHttpResponse::status_text("404 Not Found", "", "unexpected"),
    })
    .await;

    let redirect_url = format!("http://127.0.0.1:{}/evm", redirect_server.port);
    let redirect_client = must(HyperEvmAnchor::read_only(&config_with_url(&redirect_url)));
    let redirect_error = redirect_client
        .balance(account)
        .await
        .err()
        .unwrap_or_else(|| panic!("HTTP redirect on balance must be rejected"));
    assert_eq!(redirect_error.kind, ChainErrorKind::Network);
    redirect_server.stop().await;

    let oversized_server = spawn_mock_rpc_server(move |method, _params, id| match method {
        "eth_chainId" => MockHttpResponse::json_ok(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": format!("0x{TEST_CHAIN_ID:x}")
        })),
        "eth_getBalance" => MockHttpResponse {
            status_line: "200 OK".to_string(),
            extra_headers: "Content-Type: application/json\r\n".to_string(),
            body: vec![b' '; 3 * 1024 * 1024],
        },
        _ => MockHttpResponse::status_text("404 Not Found", "", "unexpected"),
    })
    .await;

    let oversized_url = format!("http://127.0.0.1:{}/evm", oversized_server.port);
    let oversized_client = must(HyperEvmAnchor::read_only(&config_with_url(&oversized_url)));
    assert!(
        oversized_client.balance(account).await.is_err(),
        "oversized balance response must be rejected"
    );
    oversized_server.stop().await;
}

#[tokio::test]
async fn balance_formats_ether_values_and_handles_rate_limit_and_null_responses() {
    let ok_server = spawn_mock_rpc_server(move |method, _params, id| match method {
        "eth_chainId" => MockHttpResponse::json_ok(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": format!("0x{TEST_CHAIN_ID:x}")
        })),
        "eth_getBalance" => MockHttpResponse::json_ok(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": "0x14d1120d7b160000"
        })),
        _ => MockHttpResponse::status_text("404 Not Found", "", "unexpected"),
    })
    .await;

    let account = must(signer_address(&SecretString::from(
        DUMMY_PRIVATE_KEY_HEX.to_string(),
    )));
    let ok_client = must(HyperEvmAnchor::read_only(&config_with_url(&format!(
        "http://127.0.0.1:{}/evm",
        ok_server.port
    ))));
    let formatted = must(ok_client.balance(account).await);
    assert_eq!(formatted, "1.500000000000000000");
    ok_server.stop().await;

    let rate_limited_server = spawn_mock_rpc_server(move |method, _params, id| match method {
        "eth_chainId" => MockHttpResponse::json_ok(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": format!("0x{TEST_CHAIN_ID:x}")
        })),
        "eth_getBalance" => MockHttpResponse::status_text(
            "429 Too Many Requests",
            "Retry-After: 5\r\n",
            "rate limited",
        ),
        _ => MockHttpResponse::status_text("404 Not Found", "", "unexpected"),
    })
    .await;

    let limited_client = must(HyperEvmAnchor::read_only(&config_with_url(&format!(
        "http://127.0.0.1:{}/evm",
        rate_limited_server.port
    ))));
    let limited_error = limited_client
        .balance(account)
        .await
        .err()
        .unwrap_or_else(|| panic!("429 must fail balance"));
    assert_eq!(limited_error.kind, ChainErrorKind::RateLimited);
    rate_limited_server.stop().await;

    let null_server = spawn_mock_rpc_server(move |method, _params, id| match method {
        "eth_chainId" => MockHttpResponse::json_ok(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": format!("0x{TEST_CHAIN_ID:x}")
        })),
        "eth_getBalance" => MockHttpResponse::json_ok(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": null
        })),
        _ => MockHttpResponse::status_text("404 Not Found", "", "unexpected"),
    })
    .await;

    let null_client = must(HyperEvmAnchor::read_only(&config_with_url(&format!(
        "http://127.0.0.1:{}/evm",
        null_server.port
    ))));
    let null_error = null_client
        .balance(account)
        .await
        .err()
        .unwrap_or_else(|| panic!("null balance response must fail"));
    assert_eq!(null_error.kind, ChainErrorKind::Malformed);
    null_server.stop().await;
}
