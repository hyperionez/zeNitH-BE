use std::fmt::Display;
use std::future::Future;
use std::pin::pin;
use std::str::FromStr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, RawWaker, RawWakerVTable, Waker};
use std::time::Duration;

use adapter_hyperevm::HyperEvmAnchor;
use alloy::primitives::keccak256;
use ledger_app::{
    AnchorConfig, AnchorSubmission, ChainAnchor, ChainErrorKind, ContractAddress, LEDGER_STREAM,
    MAX_PERP_INDICES, MAX_RPC_URL_BYTES,
};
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
const SECRET_PATH_TOKEN: &str = "SUPER_SECRET_RPC_API_TOKEN_987654";
const SECRET_QUERY_TOKEN: &str = "QUERY_API_KEY_SECRET_123456";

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
        perp_indices: vec![0, 3],
    }
}

fn noop_waker() -> Waker {
    fn clone_raw(pointer: *const ()) -> RawWaker {
        RawWaker::new(pointer, &VTABLE)
    }
    fn noop_raw(_pointer: *const ()) {}

    static VTABLE: RawWakerVTable = RawWakerVTable::new(clone_raw, noop_raw, noop_raw, noop_raw);
    let raw = RawWaker::new(std::ptr::null(), &VTABLE);
    unsafe { Waker::from_raw(raw) }
}

fn poll_ready_once<F: Future>(future: F) -> F::Output {
    let waker = noop_waker();
    let mut context = Context::from_waker(&waker);
    let pinned = pin!(future);
    match pinned.poll(&mut context) {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("expected future to resolve immediately without network I/O"),
    }
}

#[test]
fn debug_output_never_leaks_private_key_or_rpc_url() {
    let secret_url =
        format!("https://rpc.testnet.example/v2/{SECRET_PATH_TOKEN}?key={SECRET_QUERY_TOKEN}");
    let config = config_with_url(&secret_url);
    let read_only = must(HyperEvmAnchor::read_only(&config));
    let with_signer = must(HyperEvmAnchor::with_signer(
        &config,
        &SecretString::from(DUMMY_PRIVATE_KEY_HEX.to_string()),
    ));

    for (label, rendered) in [
        ("read_only", format!("{read_only:?}")),
        ("with_signer", format!("{with_signer:?}")),
    ] {
        assert!(
            !rendered.contains(SECRET_PATH_TOKEN),
            "{label} Debug leaked RPC path token: {rendered}"
        );
        assert!(
            !rendered.contains(SECRET_QUERY_TOKEN),
            "{label} Debug leaked RPC query token: {rendered}"
        );
        assert!(
            !rendered.contains("rpc.testnet.example"),
            "{label} Debug leaked RPC hostname: {rendered}"
        );
        assert!(
            !rendered.contains(DUMMY_PRIVATE_KEY_RAW),
            "{label} Debug leaked private key: {rendered}"
        );
        assert!(
            !rendered.contains(&DUMMY_PRIVATE_KEY_RAW.to_ascii_uppercase()),
            "{label} Debug leaked uppercase private key: {rendered}"
        );
    }
}

#[test]
fn with_signer_parse_error_never_leaks_raw_key_material() {
    let config = config_with_url("https://rpc.testnet.example/evm");
    let invalid_keys = [
        "",
        "   ",
        "0x",
        "0x0000000000000000000000000000000000000000000000000000000000000000",
        "0xfffffffffffffffffffffffffffffffebaaedce6af48a03bbfd25e8cd0364141",
        "0x1234",
        "0x0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef00",
        "NOT_A_VALID_PRIVATE_KEY_SENTINEL_XYZ_999",
        "0xGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGG",
    ];

    for bad_key in invalid_keys {
        let error = HyperEvmAnchor::with_signer(&config, &SecretString::from(bad_key.to_string()))
            .err()
            .unwrap_or_else(|| panic!("invalid signer key must be rejected"));
        assert_eq!(error.kind, ChainErrorKind::MissingSigner);
        let display_text = error.to_string();
        let debug_text = format!("{error:?}");
        if bad_key.trim().len() >= 4 {
            assert!(
                !display_text.contains(bad_key.trim()),
                "error Display leaked key material: {display_text}"
            );
            assert!(
                !debug_text.contains(bad_key.trim()),
                "error Debug leaked key material: {debug_text}"
            );
        }
        assert!(!display_text.contains("SENTINEL_XYZ_999"));
        assert!(!debug_text.contains("SENTINEL_XYZ_999"));
    }
}

#[test]
fn read_only_client_refuses_to_sign_without_network_call() {
    let config = config_with_url("https://rpc.testnet.example/evm");
    let client = must(HyperEvmAnchor::read_only(&config));
    assert_eq!(client.contract(), test_contract());

    let submission = AnchorSubmission {
        stream: LEDGER_STREAM,
        batch_id: 1,
        from_seq: 1,
        to_seq: 1,
        merkle_root: [0x11; 32],
        head_hash: [0x22; 32],
        perp_indices: vec![0],
    };
    let error = poll_ready_once(client.submit_anchor(&submission))
        .err()
        .unwrap_or_else(|| panic!("read_only client must reject submit_anchor"));
    assert_eq!(error.kind, ChainErrorKind::MissingSigner);
}

#[test]
fn constructors_reject_invalid_configs_and_urls_without_leaking_url_secrets() {
    let oversized_url = format!(
        "https://rpc.example/{SECRET_PATH_TOKEN}/{}",
        "x".repeat(MAX_RPC_URL_BYTES)
    );
    let invalid_urls = [
        String::new(),
        oversized_url,
        format!("file:///etc/{SECRET_PATH_TOKEN}"),
        format!("ftp://rpc.example/{SECRET_PATH_TOKEN}"),
        format!("ws://rpc.example/{SECRET_PATH_TOKEN}"),
        format!("wss://rpc.example/{SECRET_PATH_TOKEN}"),
        format!("javascript:alert('{SECRET_PATH_TOKEN}')"),
        format!("https://rpc.example/{SECRET_PATH_TOKEN} injected"),
        format!("https://rpc.example/{SECRET_PATH_TOKEN}\r\nX-Header: 1"),
        format!("https://rpc.example/{SECRET_PATH_TOKEN}\0"),
        "http://".to_string(),
        "https://".to_string(),
        "https:///".to_string(),
        format!("https://[invalid-host/{SECRET_PATH_TOKEN}"),
    ];

    let dummy_key = SecretString::from(DUMMY_PRIVATE_KEY_HEX.to_string());
    for bad_url in invalid_urls {
        let config = config_with_url(&bad_url);
        let read_only_error = HyperEvmAnchor::read_only(&config)
            .err()
            .unwrap_or_else(|| panic!("read_only must reject invalid URL: {bad_url:?}"));
        assert_eq!(read_only_error.kind, ChainErrorKind::Malformed);
        assert!(
            !read_only_error.to_string().contains(SECRET_PATH_TOKEN),
            "read_only error leaked URL secret: {read_only_error}"
        );

        let signer_error = HyperEvmAnchor::with_signer(&config, &dummy_key)
            .err()
            .unwrap_or_else(|| panic!("with_signer must reject invalid URL: {bad_url:?}"));
        assert_eq!(signer_error.kind, ChainErrorKind::Malformed);
        assert!(
            !signer_error.to_string().contains(SECRET_PATH_TOKEN),
            "with_signer error leaked URL secret: {signer_error}"
        );
    }

    let invalid_configs = [
        AnchorConfig {
            chain_id: 0,
            ..config_with_url("https://rpc.testnet.example/evm")
        },
        AnchorConfig {
            chain_id: u64::try_from(i64::MAX).unwrap_or(0) + 1,
            ..config_with_url("https://rpc.testnet.example/evm")
        },
        AnchorConfig {
            perp_indices: (0..=u32::try_from(MAX_PERP_INDICES).unwrap_or(16)).collect(),
            ..config_with_url("https://rpc.testnet.example/evm")
        },
        AnchorConfig {
            perp_indices: vec![1, 1],
            ..config_with_url("https://rpc.testnet.example/evm")
        },
    ];
    for bad_config in invalid_configs {
        assert_eq!(
            HyperEvmAnchor::read_only(&bad_config)
                .err()
                .unwrap_or_else(|| panic!("invalid config must be rejected"))
                .kind,
            ChainErrorKind::Malformed
        );
    }
}

#[test]
fn constructors_reject_zero_contract_address_from_bytes() {
    let dummy_key = SecretString::from(DUMMY_PRIVATE_KEY_HEX.to_string());
    let zero_contract_config = AnchorConfig {
        contract: ContractAddress::from_bytes([0u8; 20]),
        ..config_with_url("https://rpc.testnet.example/evm")
    };
    assert!(
        HyperEvmAnchor::read_only(&zero_contract_config).is_err(),
        "HyperEvmAnchor::read_only must reject zero ContractAddress"
    );
    assert!(
        HyperEvmAnchor::with_signer(&zero_contract_config, &dummy_key).is_err(),
        "HyperEvmAnchor::with_signer must reject zero ContractAddress"
    );
}

#[test]
fn constructors_reject_embedded_credentials_in_rpc_url() {
    let dummy_key = SecretString::from(DUMMY_PRIVATE_KEY_HEX.to_string());
    let credential_url = format!("https://rpc_user:{SECRET_PATH_TOKEN}@rpc.testnet.example/evm");
    let credential_config = config_with_url(&credential_url);
    assert!(
        HyperEvmAnchor::read_only(&credential_config).is_err(),
        "HyperEvmAnchor::read_only must reject RPC URL containing embedded credentials"
    );
    assert!(
        HyperEvmAnchor::with_signer(&credential_config, &dummy_key).is_err(),
        "HyperEvmAnchor::with_signer must reject RPC URL containing embedded credentials"
    );
}

struct MockHttpResponse {
    status_line: String,
    extra_headers: String,
    body: Vec<u8>,
}

enum MockAction {
    Respond(MockHttpResponse),
    DropConnection,
    HangForever,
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
    Handler: Fn(&str, &Value, &Value) -> MockAction + Send + Sync + 'static,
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
            let connection_shutdown = Arc::clone(&shutdown_clone);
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
                match connection_handler(method, params, request_id) {
                    MockAction::DropConnection => {}
                    MockAction::HangForever => {
                        connection_shutdown.notified().await;
                    }
                    MockAction::Respond(response) => {
                        let header = format!(
                            "HTTP/1.1 {}\r\nContent-Length: {}\r\nConnection: close\r\n{}\r\n",
                            response.status_line,
                            response.body.len(),
                            response.extra_headers
                        );
                        let _ = stream.write_all(header.as_bytes()).await;
                        let _ = stream.write_all(&response.body).await;
                        let _ = stream.flush().await;
                    }
                }
            });
        }
    });

    MockRpcServer {
        port,
        shutdown,
        handle,
    }
}

fn selector_hex(signature: &str) -> String {
    let digest = keccak256(signature.as_bytes());
    let mut output = String::from("0x");
    for byte in &digest.as_slice()[..4] {
        output.push_str(&format!("{byte:02x}"));
    }
    output
}

fn decode_hex_bytes(hex_text: &str) -> Vec<u8> {
    let digits = hex_text
        .strip_prefix("0x")
        .unwrap_or_else(|| panic!("expected 0x-prefixed hex, got {hex_text}"));
    assert_eq!(digits.len() % 2, 0, "odd-length hex: {hex_text}");
    (0..digits.len())
        .step_by(2)
        .map(|offset| must(u8::from_str_radix(&digits[offset..offset + 2], 16)))
        .collect()
}

fn read_rlp_item(input: &[u8]) -> (&[u8], &[u8]) {
    let prefix = *input
        .first()
        .unwrap_or_else(|| panic!("unexpected EOF in RLP item"));
    if prefix < 0x80 {
        (&input[..1], &input[1..])
    } else if prefix <= 0xb7 {
        let length = usize::from(prefix - 0x80);
        (&input[1..1 + length], &input[1 + length..])
    } else if prefix <= 0xbf {
        let length_bytes = usize::from(prefix - 0xb7);
        let mut length = 0usize;
        for byte in &input[1..1 + length_bytes] {
            length = (length << 8) | usize::from(*byte);
        }
        let start = 1 + length_bytes;
        (&input[start..start + length], &input[start + length..])
    } else if prefix <= 0xf7 {
        let length = usize::from(prefix - 0xc0);
        (&input[1..1 + length], &input[1 + length..])
    } else {
        let length_bytes = usize::from(prefix - 0xf7);
        let mut length = 0usize;
        for byte in &input[1..1 + length_bytes] {
            length = (length << 8) | usize::from(*byte);
        }
        let start = 1 + length_bytes;
        (&input[start..start + length], &input[start + length..])
    }
}

fn bytes_to_u64(bytes: &[u8]) -> u64 {
    assert!(
        bytes.len() <= 8,
        "RLP integer exceeds u64: {} bytes",
        bytes.len()
    );
    let mut value = 0u64;
    for byte in bytes {
        value = (value << 8) | u64::from(*byte);
    }
    value
}

fn extract_eip1559_chain_id_and_to(raw_tx_hex: &str) -> (u64, [u8; 20]) {
    let raw_bytes = decode_hex_bytes(raw_tx_hex);
    assert_eq!(
        raw_bytes.first().copied(),
        Some(0x02),
        "expected EIP-1559 typed transaction (0x02), got {:?}",
        raw_bytes.first()
    );
    let (list_payload, trailing) = read_rlp_item(&raw_bytes[1..]);
    assert!(trailing.is_empty(), "unexpected trailing bytes in raw tx");
    let (chain_id_bytes, remainder) = read_rlp_item(list_payload);
    let (_nonce, remainder) = read_rlp_item(remainder);
    let (_max_priority_fee, remainder) = read_rlp_item(remainder);
    let (_max_fee, remainder) = read_rlp_item(remainder);
    let (_gas_limit, remainder) = read_rlp_item(remainder);
    let (destination_bytes, _rest) = read_rlp_item(remainder);
    let destination: [u8; 20] = destination_bytes
        .try_into()
        .unwrap_or_else(|_| panic!("expected 20-byte destination address"));
    (bytes_to_u64(chain_id_bytes), destination)
}

#[tokio::test]
async fn live_transport_error_redacts_normalized_url_and_secrets() {
    let server =
        spawn_mock_rpc_server(|_method, _params, _request_id| MockAction::DropConnection).await;
    let url_with_normalization = format!(
        "http://LOCALHOST:{}/v1/../v2/{SECRET_PATH_TOKEN}?key={SECRET_QUERY_TOKEN}",
        server.port
    );
    let client = must(HyperEvmAnchor::read_only(&config_with_url(
        &url_with_normalization,
    )));
    let error = client
        .chain_id()
        .await
        .err()
        .unwrap_or_else(|| panic!("dropped connection must return transport error"));
    let port_text = server.port.to_string();
    server.stop().await;

    assert_eq!(error.kind, ChainErrorKind::Network);
    let display_text = error.to_string();
    let debug_text = format!("{error:?}");
    for forbidden in [
        SECRET_PATH_TOKEN,
        SECRET_QUERY_TOKEN,
        "LOCALHOST",
        "localhost",
        port_text.as_str(),
    ] {
        assert!(
            !display_text.contains(forbidden),
            "transport error Display leaked {forbidden}: {display_text}"
        );
        assert!(
            !debug_text.contains(forbidden),
            "transport error Debug leaked {forbidden}: {debug_text}"
        );
    }
}

#[tokio::test]
async fn live_rpc_error_redacts_raw_normalized_trimmed_and_full_path_query() {
    let echoed_message = Arc::new(Mutex::new(String::new()));
    let message_handle = Arc::clone(&echoed_message);
    let server = spawn_mock_rpc_server(move |_method, _params, request_id| {
        let current_message = message_handle
            .lock()
            .unwrap_or_else(|error| panic!("mutex poisoned: {error}"))
            .clone();
        MockAction::Respond(MockHttpResponse::json_ok(&json!({
            "jsonrpc": "2.0",
            "id": request_id,
            "error": {
                "code": -32000,
                "message": current_message
            }
        })))
    })
    .await;

    let raw_url_with_query = format!(
        "http://LOCALHOST:{}/v1/../v2/{SECRET_PATH_TOKEN}/?key={SECRET_QUERY_TOKEN}",
        server.port
    );
    let normalized_with_query = format!(
        "http://localhost:{}/v2/{SECRET_PATH_TOKEN}/?key={SECRET_QUERY_TOKEN}",
        server.port
    );
    let client_with_query = must(HyperEvmAnchor::read_only(&config_with_url(
        &raw_url_with_query,
    )));

    for (label, leaked_snippet) in [
        ("raw URL", raw_url_with_query.clone()),
        ("normalized URL", normalized_with_query),
        ("full path", format!("v2/{SECRET_PATH_TOKEN}")),
        ("full query", format!("key={SECRET_QUERY_TOKEN}")),
    ] {
        *echoed_message
            .lock()
            .unwrap_or_else(|error| panic!("mutex poisoned: {error}")) =
            format!("upstream rejected request for {leaked_snippet}");
        let error = client_with_query
            .chain_id()
            .await
            .err()
            .unwrap_or_else(|| panic!("RPC JSON error must fail for {label}"));
        let rendered = error.to_string();
        assert!(
            rendered.contains("<rpc>"),
            "expected <rpc> redaction marker for {label}, got {rendered}"
        );
        assert!(
            !rendered.contains(SECRET_PATH_TOKEN),
            "RPC error leaked path token for {label}: {rendered}"
        );
        assert!(
            !rendered.contains(SECRET_QUERY_TOKEN),
            "RPC error leaked query token for {label}: {rendered}"
        );
    }

    let raw_url_trailing_slash = format!(
        "http://LOCALHOST:{}/v1/../v2/{SECRET_PATH_TOKEN}/",
        server.port
    );
    let trimmed_url = format!("http://localhost:{}/v2/{SECRET_PATH_TOKEN}", server.port);
    let client_trailing_slash = must(HyperEvmAnchor::read_only(&config_with_url(
        &raw_url_trailing_slash,
    )));
    *echoed_message
        .lock()
        .unwrap_or_else(|error| panic!("mutex poisoned: {error}")) =
        format!("upstream timeout at {trimmed_url}");
    let trimmed_error = client_trailing_slash
        .chain_id()
        .await
        .err()
        .unwrap_or_else(|| panic!("RPC JSON error must fail for trimmed URL"));
    let trimmed_rendered = trimmed_error.to_string();
    server.stop().await;

    assert!(
        trimmed_rendered.contains("<rpc>"),
        "expected <rpc> redaction marker for trimmed URL, got {trimmed_rendered}"
    );
    assert!(
        !trimmed_rendered.contains(SECRET_PATH_TOKEN),
        "RPC error leaked path token for trimmed URL: {trimmed_rendered}"
    );
}

#[tokio::test]
async fn live_rpc_error_redacts_standalone_path_segment_and_query_value_secrets() {
    let echoed_message = Arc::new(Mutex::new(String::new()));
    let message_handle = Arc::clone(&echoed_message);
    let server = spawn_mock_rpc_server(move |_method, _params, request_id| {
        let current_message = message_handle
            .lock()
            .unwrap_or_else(|error| panic!("mutex poisoned: {error}"))
            .clone();
        MockAction::Respond(MockHttpResponse::json_ok(&json!({
            "jsonrpc": "2.0",
            "id": request_id,
            "error": {
                "code": -32001,
                "message": current_message
            }
        })))
    })
    .await;

    let rpc_url = format!(
        "http://127.0.0.1:{}/v2/{SECRET_PATH_TOKEN}?key={SECRET_QUERY_TOKEN}",
        server.port
    );
    let client = must(HyperEvmAnchor::read_only(&config_with_url(&rpc_url)));

    *echoed_message
        .lock()
        .unwrap_or_else(|error| panic!("mutex poisoned: {error}")) =
        format!("unauthorized api token: {SECRET_PATH_TOKEN}");
    let path_segment_error = client
        .chain_id()
        .await
        .err()
        .unwrap_or_else(|| panic!("expected RPC error for standalone path token"));
    let path_segment_rendered = path_segment_error.to_string();

    *echoed_message
        .lock()
        .unwrap_or_else(|error| panic!("mutex poisoned: {error}")) =
        format!("quota exceeded for api key {SECRET_QUERY_TOKEN}");
    let query_value_error = client
        .chain_id()
        .await
        .err()
        .unwrap_or_else(|| panic!("expected RPC error for standalone query value"));
    let query_value_rendered = query_value_error.to_string();

    let encoded_url = format!(
        "http://127.0.0.1:{}/v2/SECRET%2DENCODED%2DTOKEN?key=QUERY%2DENCODED%2DKEY",
        server.port
    );
    let encoded_client = must(HyperEvmAnchor::read_only(&config_with_url(&encoded_url)));
    *echoed_message
        .lock()
        .unwrap_or_else(|error| panic!("mutex poisoned: {error}")) =
        "invalid decoded token SECRET-ENCODED-TOKEN and QUERY-ENCODED-KEY".to_string();
    let decoded_error = encoded_client
        .chain_id()
        .await
        .err()
        .unwrap_or_else(|| panic!("expected RPC error for percent-decoded secret"));
    let decoded_rendered = decoded_error.to_string();
    server.stop().await;

    assert!(
        !path_segment_rendered.contains(SECRET_PATH_TOKEN),
        "RPC error leaked standalone path segment secret: {path_segment_rendered}"
    );
    assert!(
        !query_value_rendered.contains(SECRET_QUERY_TOKEN),
        "RPC error leaked standalone query value secret: {query_value_rendered}"
    );
    assert!(
        !decoded_rendered.contains("SECRET-ENCODED-TOKEN")
            && !decoded_rendered.contains("QUERY-ENCODED-KEY"),
        "RPC error leaked percent-decoded secret token: {decoded_rendered}"
    );
}

#[tokio::test]
async fn live_http_429_rate_limit_classified_without_leaking_url() {
    let include_retry_after = Arc::new(AtomicUsize::new(0));
    let mode_counter = Arc::clone(&include_retry_after);
    let secret_body_url = Arc::new(Mutex::new(String::new()));
    let body_url_handle = Arc::clone(&secret_body_url);

    let server = spawn_mock_rpc_server(move |_method, _params, _request_id| {
        let mode = mode_counter.fetch_add(1, Ordering::SeqCst);
        let url_text = body_url_handle
            .lock()
            .unwrap_or_else(|error| panic!("mutex poisoned: {error}"))
            .clone();
        let extra = if mode == 0 { "Retry-After: 5\r\n" } else { "" };
        MockAction::Respond(MockHttpResponse::status_text(
            "429 Too Many Requests",
            extra,
            &format!("rate limit hit for {url_text}"),
        ))
    })
    .await;

    let secret_url = format!(
        "http://127.0.0.1:{}/v2/{SECRET_PATH_TOKEN}?key={SECRET_QUERY_TOKEN}",
        server.port
    );
    *secret_body_url
        .lock()
        .unwrap_or_else(|error| panic!("mutex poisoned: {error}")) = secret_url.clone();
    let client = must(HyperEvmAnchor::read_only(&config_with_url(&secret_url)));

    for label in ["429 with Retry-After", "429 without Retry-After"] {
        let error = client
            .chain_id()
            .await
            .err()
            .unwrap_or_else(|| panic!("expected RateLimited error for {label}"));
        assert_eq!(
            error.kind,
            ChainErrorKind::RateLimited,
            "expected RateLimited for {label}, got {error:?}"
        );
        let rendered = error.to_string();
        assert!(
            !rendered.contains(SECRET_PATH_TOKEN) && !rendered.contains(SECRET_QUERY_TOKEN),
            "HTTP 429 error leaked RPC URL secret for {label}: {rendered}"
        );
    }
    server.stop().await;
}

#[tokio::test]
async fn live_http_timeout_aborts_hanging_rpc_without_hanging_forever() {
    let server =
        spawn_mock_rpc_server(|_method, _params, _request_id| MockAction::HangForever).await;
    let secret_url = format!(
        "http://127.0.0.1:{}/v2/{SECRET_PATH_TOKEN}?key={SECRET_QUERY_TOKEN}",
        server.port
    );
    let client = must(HyperEvmAnchor::read_only(&config_with_url(&secret_url)));

    let timed_result = tokio::time::timeout(Duration::from_secs(40), client.chain_id()).await;
    server.stop().await;

    let rpc_result = timed_result
        .unwrap_or_else(|_| panic!("HyperEvmAnchor request hung past 40s timeout guard"));
    let error = rpc_result
        .err()
        .unwrap_or_else(|| panic!("hanging RPC must return timeout error"));
    assert_eq!(error.kind, ChainErrorKind::Network);
    let rendered = error.to_string();
    assert!(
        !rendered.contains(SECRET_PATH_TOKEN) && !rendered.contains(SECRET_QUERY_TOKEN),
        "timeout error leaked RPC URL secret: {rendered}"
    );
}

#[tokio::test]
async fn live_oversized_response_body_above_2_mib_is_rejected() {
    let server = spawn_mock_rpc_server(|_method, _params, request_id| {
        let huge_padding = "A".repeat(2_300_000);
        let payload = json!({
            "jsonrpc": "2.0",
            "id": request_id,
            "result": "0x3e6",
            "padding": huge_padding
        });
        MockAction::Respond(MockHttpResponse::json_ok(&payload))
    })
    .await;

    let secret_url = format!(
        "http://127.0.0.1:{}/v2/{SECRET_PATH_TOKEN}?key={SECRET_QUERY_TOKEN}",
        server.port
    );
    let client = must(HyperEvmAnchor::read_only(&config_with_url(&secret_url)));
    let error = client
        .chain_id()
        .await
        .err()
        .unwrap_or_else(|| panic!("response body > 2 MiB must be rejected"));
    server.stop().await;

    let rendered = error.to_string();
    assert!(
        !rendered.contains(SECRET_PATH_TOKEN) && !rendered.contains(SECRET_QUERY_TOKEN),
        "oversized response error leaked RPC URL secret: {rendered}"
    );
}

#[tokio::test]
async fn live_contract_revert_decoding_and_malformed_revert_hex_safety() {
    let next_revert_data = Arc::new(Mutex::new(Value::Null));
    let data_handle = Arc::clone(&next_revert_data);
    let server = spawn_mock_rpc_server(move |_method, _params, request_id| {
        let data_value = data_handle
            .lock()
            .unwrap_or_else(|error| panic!("mutex poisoned: {error}"))
            .clone();
        MockAction::Respond(MockHttpResponse::json_ok(&json!({
            "jsonrpc": "2.0",
            "id": request_id,
            "error": {
                "code": 3,
                "message": "execution reverted",
                "data": data_value
            }
        })))
    })
    .await;

    let secret_url = format!(
        "http://127.0.0.1:{}/v2/{SECRET_PATH_TOKEN}?key={SECRET_QUERY_TOKEN}",
        server.port
    );
    let client = must(HyperEvmAnchor::read_only(&config_with_url(&secret_url)));

    for (signature, expected_name) in [
        ("NotOwner()", "NotOwner"),
        ("UnknownStream()", "UnknownStream"),
        ("BadBatchId()", "BadBatchId"),
        ("BadRange()", "BadRange"),
        ("TooManyAssets()", "TooManyAssets"),
        ("ProofTooLong()", "ProofTooLong"),
    ] {
        *next_revert_data
            .lock()
            .unwrap_or_else(|error| panic!("mutex poisoned: {error}")) =
            Value::String(selector_hex(signature));
        let error = client
            .stream_state(LEDGER_STREAM)
            .await
            .err()
            .unwrap_or_else(|| panic!("expected Reverted for {expected_name}"));
        assert_eq!(
            error.kind,
            ChainErrorKind::Reverted,
            "expected Reverted for {expected_name}, got {error:?}"
        );
        assert_eq!(
            error.detail, expected_name,
            "expected decoded revert name {expected_name}, got {}",
            error.detail
        );
    }

    for (label, malformed_data) in [
        ("unknown selector", json!("0xdeadbeef")),
        ("truncated selector", json!("0x1234")),
        ("odd hex", json!("0x123")),
        ("non-hex text", json!("not-hex-revert-data")),
        ("empty hex", json!("0x")),
        ("null data", Value::Null),
    ] {
        *next_revert_data
            .lock()
            .unwrap_or_else(|error| panic!("mutex poisoned: {error}")) = malformed_data;
        let error = client
            .stream_state(LEDGER_STREAM)
            .await
            .err()
            .unwrap_or_else(|| panic!("expected error for malformed revert {label}"));
        let rendered = error.to_string();
        assert!(
            !rendered.contains(SECRET_PATH_TOKEN) && !rendered.contains(SECRET_QUERY_TOKEN),
            "malformed revert ({label}) leaked RPC URL secret: {rendered}"
        );
    }

    server.stop().await;
}

#[tokio::test]
async fn live_submit_anchor_pins_configured_chain_id_against_toctou_rpc() {
    let chain_id_calls = Arc::new(AtomicUsize::new(0));
    let send_raw_calls = Arc::new(AtomicUsize::new(0));
    let captured_raw_tx = Arc::new(Mutex::new(None::<String>));

    let chain_id_counter = Arc::clone(&chain_id_calls);
    let send_raw_counter = Arc::clone(&send_raw_calls);
    let captured_tx_handle = Arc::clone(&captured_raw_tx);

    let toctou_server = spawn_mock_rpc_server(move |method, params, request_id| {
        let result = match method {
            "eth_chainId" => {
                let call_index = chain_id_counter.fetch_add(1, Ordering::SeqCst);
                if call_index == 0 {
                    json!("0x3e6")
                } else {
                    json!("0x3e7")
                }
            }
            "eth_getTransactionCount" => json!("0x7"),
            "eth_estimateGas" => json!("0x52080"),
            "eth_gasPrice" => json!("0x77359400"),
            "eth_maxPriorityFeePerGas" => json!("0x3b9aca00"),
            "eth_feeHistory" => json!({
                "oldestBlock": "0x1",
                "baseFeePerGas": ["0x3b9aca00", "0x3b9aca00"],
                "gasUsedRatio": [0.5],
                "reward": [["0x3b9aca00"]]
            }),
            "eth_getBlockByNumber" => json!({
                "number": "0x10",
                "hash": "0x1111111111111111111111111111111111111111111111111111111111111111",
                "parentHash": "0x0000000000000000000000000000000000000000000000000000000000000000",
                "nonce": "0x0000000000000000",
                "sha3Uncles": "0x1dcc4de8dec75d7aab85b567b6ccd41ad312451b948a7413f0a142fd40d49347",
                "logsBloom": format!("0x{}", "00".repeat(256)),
                "transactionsRoot": "0x56e81f171bcc55a6ff8345e692c0f86e5b48e01b996cadc001622fb5e363b421",
                "stateRoot": "0x56e81f171bcc55a6ff8345e692c0f86e5b48e01b996cadc001622fb5e363b421",
                "receiptsRoot": "0x56e81f171bcc55a6ff8345e692c0f86e5b48e01b996cadc001622fb5e363b421",
                "miner": "0x0000000000000000000000000000000000000000",
                "difficulty": "0x0",
                "extraData": "0x",
                "gasLimit": "0x1c9c380",
                "gasUsed": "0x0",
                "timestamp": "0x69500000",
                "baseFeePerGas": "0x3b9aca00",
                "transactions": [],
                "uncles": []
            }),
            "eth_sendRawTransaction" => {
                send_raw_counter.fetch_add(1, Ordering::SeqCst);
                let raw_hex = params
                    .as_array()
                    .and_then(|items| items.first())
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                *captured_tx_handle
                    .lock()
                    .unwrap_or_else(|error| panic!("mutex poisoned: {error}")) = Some(raw_hex);
                json!("0xabababababababababababababababababababababababababababababababab")
            }
            other => {
                return MockAction::Respond(MockHttpResponse::json_ok(&json!({
                    "jsonrpc": "2.0",
                    "id": request_id,
                    "error": {
                        "code": -32601,
                        "message": format!("unexpected RPC method: {other}")
                    }
                })));
            }
        };
        MockAction::Respond(MockHttpResponse::json_ok(&json!({
            "jsonrpc": "2.0",
            "id": request_id,
            "result": result
        })))
    })
    .await;

    let url = format!("http://127.0.0.1:{}/evm", toctou_server.port);
    let client = must(HyperEvmAnchor::with_signer(
        &config_with_url(&url),
        &SecretString::from(DUMMY_PRIVATE_KEY_HEX.to_string()),
    ));
    let submission = AnchorSubmission {
        stream: LEDGER_STREAM,
        batch_id: 1,
        from_seq: 1,
        to_seq: 2,
        merkle_root: [0x11; 32],
        head_hash: [0x22; 32],
        perp_indices: vec![0, 3],
    };

    let tx_hash = must(client.submit_anchor(&submission).await);
    toctou_server.stop().await;

    assert_eq!(tx_hash, [0xAB; 32]);
    assert_eq!(
        chain_id_calls.load(Ordering::SeqCst),
        1,
        "provider must not re-query eth_chainId during transaction filling/signing"
    );
    assert_eq!(send_raw_calls.load(Ordering::SeqCst), 1);

    let raw_tx_hex = captured_raw_tx
        .lock()
        .unwrap_or_else(|error| panic!("mutex poisoned: {error}"))
        .clone()
        .unwrap_or_else(|| panic!("expected eth_sendRawTransaction payload"));
    let (signed_chain_id, signed_destination) = extract_eip1559_chain_id_and_to(&raw_tx_hex);
    assert_eq!(
        signed_chain_id, TEST_CHAIN_ID,
        "signed transaction must be cryptographically pinned to configured chain_id"
    );
    assert_eq!(signed_destination, *test_contract().as_bytes());

    let wrong_chain_send_calls = Arc::new(AtomicUsize::new(0));
    let wrong_send_counter = Arc::clone(&wrong_chain_send_calls);
    let wrong_chain_server = spawn_mock_rpc_server(move |method, _params, request_id| {
        if method == "eth_sendRawTransaction" {
            wrong_send_counter.fetch_add(1, Ordering::SeqCst);
        }
        let result = match method {
            "eth_chainId" => json!("0x3e7"),
            _ => json!("0x0"),
        };
        MockAction::Respond(MockHttpResponse::json_ok(&json!({
            "jsonrpc": "2.0",
            "id": request_id,
            "result": result
        })))
    })
    .await;

    let wrong_url = format!("http://127.0.0.1:{}/evm", wrong_chain_server.port);
    let wrong_client = must(HyperEvmAnchor::with_signer(
        &config_with_url(&wrong_url),
        &SecretString::from(DUMMY_PRIVATE_KEY_HEX.to_string()),
    ));
    let wrong_error = wrong_client
        .submit_anchor(&submission)
        .await
        .err()
        .unwrap_or_else(|| panic!("submit_anchor must reject mismatched initial eth_chainId"));
    wrong_chain_server.stop().await;

    assert_eq!(wrong_error.kind, ChainErrorKind::WrongChain);
    assert_eq!(wrong_chain_send_calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn live_http_redirect_307_and_308_are_never_followed_and_never_leak_secrets() {
    let target_secret = "REDIRECT_TARGET_SECRET_445566";
    let target_listener = must(TcpListener::bind("127.0.0.1:0").await);
    let target_port = must(target_listener.local_addr()).port();
    let target_hits = Arc::new(AtomicUsize::new(0));
    let target_hits_worker = Arc::clone(&target_hits);
    let target_shutdown = Arc::new(Notify::new());
    let target_shutdown_worker = Arc::clone(&target_shutdown);

    let target_handle = tokio::spawn(async move {
        loop {
            let accept_result = tokio::select! {
                _ = target_shutdown_worker.notified() => break,
                accepted = target_listener.accept() => accepted,
            };
            let Ok((mut stream, _peer)) = accept_result else {
                break;
            };
            target_hits_worker.fetch_add(1, Ordering::SeqCst);
            let body = br#"{"jsonrpc":"2.0","id":1,"result":"0x3e6"}"#;
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            let _ = stream.write_all(response.as_bytes()).await;
            let _ = stream.write_all(body).await;
            let _ = stream.flush().await;
        }
    });

    let redirect_status = Arc::new(Mutex::new(String::from("307 Temporary Redirect")));
    let redirect_status_worker = Arc::clone(&redirect_status);
    let redirect_location = format!("http://127.0.0.1:{target_port}/internal/{target_secret}");
    let redirect_location_worker = redirect_location.clone();
    let redirect_server = spawn_mock_rpc_server(move |_method, _params, _request_id| {
        let status_line = redirect_status_worker
            .lock()
            .unwrap_or_else(|error| panic!("mutex poisoned: {error}"))
            .clone();
        MockAction::Respond(MockHttpResponse::status_text(
            &status_line,
            &format!("Location: {redirect_location_worker}\r\n"),
            &format!(
                "redirected from {SECRET_PATH_TOKEN} {SECRET_QUERY_TOKEN} to {redirect_location_worker}"
            ),
        ))
    })
    .await;

    let secret_url = format!(
        "http://127.0.0.1:{}/v2/{SECRET_PATH_TOKEN}?key={SECRET_QUERY_TOKEN}",
        redirect_server.port
    );
    let client = must(HyperEvmAnchor::read_only(&config_with_url(&secret_url)));
    let target_port_text = target_port.to_string();

    for (status_line, expected_code) in [
        ("307 Temporary Redirect", "307"),
        ("308 Permanent Redirect", "308"),
    ] {
        *redirect_status
            .lock()
            .unwrap_or_else(|error| panic!("mutex poisoned: {error}")) = status_line.to_string();
        let error = client
            .chain_id()
            .await
            .err()
            .unwrap_or_else(|| panic!("HTTP {status_line} must not be followed"));
        assert_eq!(
            error.kind,
            ChainErrorKind::Network,
            "expected Network error for {status_line}, got {error:?}"
        );
        let display_text = error.to_string();
        let debug_text = format!("{error:?}");
        assert!(
            display_text.contains(expected_code),
            "expected HTTP {expected_code} in error message, got {display_text}"
        );
        for forbidden in [
            SECRET_PATH_TOKEN,
            SECRET_QUERY_TOKEN,
            target_secret,
            target_port_text.as_str(),
        ] {
            assert!(
                !display_text.contains(forbidden),
                "redirect error Display leaked {forbidden}: {display_text}"
            );
            assert!(
                !debug_text.contains(forbidden),
                "redirect error Debug leaked {forbidden}: {debug_text}"
            );
        }
    }

    redirect_server.stop().await;
    target_shutdown.notify_waiters();
    target_handle.abort();
    let _ = target_handle.await;

    assert_eq!(
        target_hits.load(Ordering::SeqCst),
        0,
        "HyperEvmAnchor must never follow HTTP 307/308 redirects"
    );
}
