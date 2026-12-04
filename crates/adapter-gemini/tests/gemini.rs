mod support;

use std::time::Duration;

use adapter_gemini::{
    GeminiClient, GeminiClientError, DEFAULT_GEMINI_FAST_MODEL, DEFAULT_GEMINI_MODEL,
    DEFAULT_RATE_LIMIT_COOLDOWN, MAX_RESPONSE_BYTES, QUOTA_COOLDOWN,
};
use ledger_app::{
    FinishReason, LlmClient, LlmClientError, LlmErrorKind, LlmMessage, LlmPart, LlmRequest,
    LlmResponse, LlmRole, ToolDeclaration,
};
use secrecy::SecretString;
use serde_json::{json, Value};
use support::{MockResponse, MockServer};

const TEST_KEY: &str = "test-key-not-real-0123456789";

fn client(server: &MockServer) -> GeminiClient {
    GeminiClient::new(&server.base_url, SecretString::from(TEST_KEY.to_string()))
        .unwrap_or_else(|error| panic!("{error:?}"))
}

fn request(model: &str) -> LlmRequest {
    LlmRequest {
        model: model.to_string(),
        system_instruction: "Jawab singkat.".to_string(),
        messages: vec![LlmMessage::user_text("Ringkas portofolio")],
        tools: Vec::new(),
        response_schema: None,
        max_output_tokens: 512,
        temperature: None,
        effort: None,
    }
}

fn text_reply(text: &str) -> Value {
    json!({
        "candidates": [{
            "content": { "role": "model", "parts": [{ "text": text }] },
            "finishReason": "STOP"
        }],
        "usageMetadata": {
            "promptTokenCount": 120,
            "candidatesTokenCount": 30,
            "thoughtsTokenCount": 12,
            "cachedContentTokenCount": 40
        },
        "modelVersion": DEFAULT_GEMINI_MODEL
    })
}

async fn generate_one(
    responses: Vec<MockResponse>,
    request: &LlmRequest,
) -> (MockServer, Result<LlmResponse, LlmClientError>) {
    let server = MockServer::start(responses).await;
    let result = client(&server).generate(request).await;
    (server, result)
}

fn error_of(result: Result<LlmResponse, LlmClientError>) -> LlmClientError {
    match result {
        Ok(response) => panic!("diharapkan gagal, dapat {response:?}"),
        Err(error) => error,
    }
}

#[tokio::test]
async fn the_api_key_travels_only_in_the_header() {
    let (server, result) = generate_one(
        vec![MockResponse::json(200, &text_reply("Halo"))],
        &request(DEFAULT_GEMINI_MODEL),
    )
    .await;
    result.unwrap_or_else(|error| panic!("{error:?}"));

    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    let recorded = &requests[0];
    assert!(recorded.head.starts_with("POST "));
    assert_eq!(
        recorded.target(),
        format!("/v1beta/models/{DEFAULT_GEMINI_MODEL}:generateContent")
    );
    assert!(!recorded.target().contains('?'));
    assert!(!recorded.target().contains(TEST_KEY));
    assert_eq!(recorded.header("x-goog-api-key").as_deref(), Some(TEST_KEY));
    assert!(!String::from_utf8_lossy(&recorded.body).contains(TEST_KEY));
}

#[tokio::test]
async fn plain_text_replies_are_parsed_with_usage_and_thoughts_hidden() {
    let reply = json!({
        "candidates": [{
            "content": { "role": "model", "parts": [
                { "text": "rencana internal", "thought": true },
                { "text": "Portofolio " },
                { "text": "sehat." }
            ] },
            "finishReason": "STOP"
        }],
        "usageMetadata": {
            "promptTokenCount": 120,
            "candidatesTokenCount": 30,
            "thoughtsTokenCount": 12,
            "cachedContentTokenCount": 40
        },
        "modelVersion": "gemini-4-hydrogen-001"
    });
    let (_, result) = generate_one(
        vec![MockResponse::json(200, &reply)],
        &request(DEFAULT_GEMINI_MODEL),
    )
    .await;
    let response = result.unwrap_or_else(|error| panic!("{error:?}"));

    assert_eq!(response.text(), "Portofolio sehat.");
    assert_eq!(response.model, "gemini-4-hydrogen-001");
    assert_eq!(response.finish_reason, FinishReason::Stop);
    assert_eq!(response.usage.input_tokens, 120);
    assert_eq!(response.usage.output_tokens, 42);
    assert_eq!(response.usage.cache_read_tokens, Some(40));
    assert_eq!(response.usage.cache_write_tokens, None);
}

#[tokio::test]
async fn the_request_body_carries_system_effort_schema_and_tools() {
    let mut sent = request(DEFAULT_GEMINI_MODEL);
    sent.effort = Some("high".to_string());
    sent.temperature = Some(0.2);
    sent.response_schema = Some(json!({
        "type": "object",
        "additionalProperties": false,
        "properties": {
            "intent": { "type": "string", "enum": ["summary"] },
            "size": { "type": "integer", "enum": [10, 25], "description": "Page size." }
        },
        "required": ["intent"]
    }));
    sent.tools = vec![
        ToolDeclaration {
            name: "get_summary".to_string(),
            description: "Ringkasan".to_string(),
            parameters: json!({
                "type": "object",
                "$schema": "http://json-schema.org/draft-07/schema#",
                "properties": {
                    "asset": { "type": "string" },
                    "target_weights": { "type": "object", "description": "Symbol to weight." }
                }
            }),
        },
        ToolDeclaration {
            name: "get_holdings".to_string(),
            description: "Posisi".to_string(),
            parameters: json!({ "type": "object", "properties": {} }),
        },
    ];
    let (server, result) =
        generate_one(vec![MockResponse::json(200, &text_reply("ok"))], &sent).await;
    result.unwrap_or_else(|error| panic!("{error:?}"));

    let body = server.requests()[0].json();
    assert_eq!(
        body["systemInstruction"],
        json!({ "parts": [{ "text": "Jawab singkat." }] })
    );
    assert_eq!(
        body["contents"],
        json!([{ "role": "user", "parts": [{ "text": "Ringkas portofolio" }] }])
    );
    let generation = &body["generationConfig"];
    assert_eq!(generation["maxOutputTokens"], 512);
    assert_eq!(generation["thinkingConfig"]["thinkingLevel"], "high");
    assert_eq!(generation["responseMimeType"], "application/json");
    assert_eq!(generation["responseSchema"]["type"], "OBJECT");
    assert_eq!(
        generation["responseSchema"]["properties"]["intent"]["type"],
        "STRING"
    );
    assert!(generation["responseSchema"]
        .get("additionalProperties")
        .is_none());
    let size = &generation["responseSchema"]["properties"]["size"];
    assert_eq!(size["type"], "INTEGER");
    assert!(size.get("enum").is_none());
    assert_eq!(size["description"], "Page size. Allowed values: 10, 25.");
    assert_eq!(
        generation["responseSchema"]["properties"]["intent"]["enum"],
        json!(["summary"])
    );
    let temperature = generation["temperature"].as_f64().unwrap_or_default();
    assert!((temperature - 0.2).abs() < 1e-6);
    let declaration = &body["tools"][0]["functionDeclarations"][0];
    assert_eq!(declaration["name"], "get_summary");
    assert!(declaration.get("parameters").is_none());
    assert_eq!(
        declaration["parametersJsonSchema"],
        json!({
            "type": "object",
            "properties": {
                "asset": { "type": "string" },
                "target_weights": { "type": "object", "description": "Symbol to weight." }
            }
        })
    );
    let empty = &body["tools"][0]["functionDeclarations"][1];
    assert_eq!(empty["name"], "get_holdings");
    assert!(empty.get("parameters").is_none());
    assert!(empty.get("parametersJsonSchema").is_none());
}

#[tokio::test]
async fn optional_fields_are_left_out_when_unset() {
    let (server, result) = generate_one(
        vec![MockResponse::json(200, &text_reply("ok"))],
        &request(DEFAULT_GEMINI_FAST_MODEL),
    )
    .await;
    result.unwrap_or_else(|error| panic!("{error:?}"));

    let body = server.requests()[0].json();
    assert!(body.get("tools").is_none());
    let generation = &body["generationConfig"];
    assert!(generation.get("thinkingConfig").is_none());
    assert!(generation.get("responseSchema").is_none());
    assert!(generation.get("temperature").is_none());
}

#[tokio::test]
async fn images_are_sent_as_inline_base64_data() {
    let mut sent = request(DEFAULT_GEMINI_MODEL);
    sent.messages = vec![LlmMessage {
        role: LlmRole::User,
        parts: vec![
            LlmPart::Text("Baca transaksi".to_string()),
            LlmPart::Image {
                mime_type: "image/png".to_string(),
                bytes: b"\x89PNG\r\n\x1a\nabc".to_vec(),
            },
        ],
    }];
    let (server, result) =
        generate_one(vec![MockResponse::json(200, &text_reply("{}"))], &sent).await;
    result.unwrap_or_else(|error| panic!("{error:?}"));

    let body = server.requests()[0].json();
    assert_eq!(
        body["contents"][0]["parts"][1],
        json!({ "inlineData": { "mimeType": "image/png", "data": "iVBORw0KGgphYmM=" } })
    );
}

#[tokio::test]
async fn function_calls_round_trip_with_their_thought_signature() {
    let call_reply = json!({
        "candidates": [{
            "content": { "role": "model", "parts": [
                { "functionCall": { "name": "get_summary", "args": {} }, "thoughtSignature": "c2lnbmF0dXJl" },
                { "functionCall": { "name": "get_positions", "args": { "limit": 5 } } }
            ] },
            "finishReason": "STOP"
        }],
        "usageMetadata": { "promptTokenCount": 10, "candidatesTokenCount": 5 }
    });
    let server = MockServer::start(vec![
        MockResponse::json(200, &call_reply),
        MockResponse::json(200, &text_reply("Selesai")),
    ])
    .await;
    let gemini = client(&server);
    let first = gemini
        .generate(&request(DEFAULT_GEMINI_MODEL))
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));

    let calls: Vec<(String, String, Value)> = first
        .parts
        .iter()
        .filter_map(|part| match part {
            LlmPart::ToolCall {
                call_id,
                name,
                arguments,
            } => Some((call_id.clone(), name.clone(), arguments.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(calls.len(), 2);
    assert_ne!(calls[0].0, calls[1].0);
    assert_eq!(calls[0].1, "get_summary");
    assert_eq!(calls[1].2, json!({ "limit": 5 }));

    let mut follow_up = request(DEFAULT_GEMINI_MODEL);
    follow_up.messages.push(LlmMessage {
        role: LlmRole::Model,
        parts: first.parts.clone(),
    });
    follow_up.messages.push(LlmMessage {
        role: LlmRole::User,
        parts: vec![
            LlmPart::ToolResult {
                call_id: calls[0].0.clone(),
                name: "get_summary".to_string(),
                content: json!({ "cash_usd": "10" }),
                is_error: false,
            },
            LlmPart::ToolResult {
                call_id: calls[1].0.clone(),
                name: "get_positions".to_string(),
                content: json!("argumen tidak sah"),
                is_error: true,
            },
        ],
    });
    let second = gemini
        .generate(&follow_up)
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    assert_eq!(second.text(), "Selesai");

    let body = server.requests()[1].json();
    let model_parts = &body["contents"][1];
    assert_eq!(model_parts["role"], "model");
    assert_eq!(
        model_parts["parts"][0],
        json!({ "functionCall": { "name": "get_summary", "args": {} }, "thoughtSignature": "c2lnbmF0dXJl" })
    );
    assert!(model_parts["parts"][1].get("thoughtSignature").is_none());
    let results = &body["contents"][2];
    assert_eq!(results["role"], "user");
    assert_eq!(
        results["parts"][0],
        json!({ "functionResponse": { "name": "get_summary", "response": { "result": { "cash_usd": "10" } } } })
    );
    assert_eq!(
        results["parts"][1],
        json!({ "functionResponse": { "name": "get_positions", "response": { "error": "argumen tidak sah" } } })
    );
}

#[tokio::test]
async fn a_per_minute_429_uses_retry_after_and_cools_down() {
    let limited = json!({ "error": { "code": 429, "status": "RESOURCE_EXHAUSTED",
        "message": "Resource has been exhausted (e.g. check quota)." } });
    let server = MockServer::start(vec![
        MockResponse::json(429, &limited).header("Retry-After", "7"),
        MockResponse::json(200, &text_reply("tidak boleh tercapai")),
    ])
    .await;
    let gemini = client(&server);

    let first = error_of(gemini.generate(&request(DEFAULT_GEMINI_MODEL)).await);
    assert_eq!(first.kind, LlmErrorKind::RateLimited);
    assert_eq!(first.retry_after, Some(Duration::from_secs(7)));

    let second = error_of(gemini.generate(&request(DEFAULT_GEMINI_MODEL)).await);
    assert_eq!(second.kind, LlmErrorKind::RateLimited);
    assert!(second
        .retry_after
        .is_some_and(|wait| wait > Duration::ZERO && wait <= Duration::from_secs(7)));
    assert_eq!(server.requests().len(), 1);
}

#[tokio::test]
async fn a_per_minute_429_reads_the_retry_delay_detail() {
    let limited = json!({ "error": { "code": 429, "status": "RESOURCE_EXHAUSTED",
        "message": "Quota exceeded for metric generate_content_free_tier_requests, limit: 10",
        "details": [
            { "@type": "type.googleapis.com/google.rpc.QuotaFailure",
              "violations": [{ "quotaId": "GenerateRequestsPerMinutePerProjectPerModel-FreeTier" }] },
            { "@type": "type.googleapis.com/google.rpc.RetryInfo", "retryDelay": "12s" }
        ] } });
    let (_, result) = generate_one(
        vec![MockResponse::json(429, &limited)],
        &request(DEFAULT_GEMINI_MODEL),
    )
    .await;
    let error = error_of(result);

    assert_eq!(error.kind, LlmErrorKind::RateLimited);
    assert_eq!(error.retry_after, Some(Duration::from_secs(12)));
}

#[tokio::test]
async fn a_daily_quota_429_fails_fast_and_blocks_further_calls() {
    let exhausted = json!({ "error": { "code": 429, "status": "RESOURCE_EXHAUSTED",
        "message": "Quota exceeded for metric generate_content_free_tier_requests, limit: 0",
        "details": [
            { "@type": "type.googleapis.com/google.rpc.QuotaFailure",
              "violations": [{ "quotaId": "GenerateRequestsPerDayPerProjectPerModel-FreeTier" }] },
            { "@type": "type.googleapis.com/google.rpc.RetryInfo", "retryDelay": "3s" }
        ] } });
    let server = MockServer::start(vec![
        MockResponse::json(429, &exhausted),
        MockResponse::json(200, &text_reply("tidak boleh tercapai")),
    ])
    .await;
    let gemini = client(&server);

    let first = error_of(gemini.generate(&request(DEFAULT_GEMINI_MODEL)).await);
    assert_eq!(first.kind, LlmErrorKind::QuotaExhausted);
    assert_eq!(first.retry_after, None);

    let second = error_of(gemini.generate(&request(DEFAULT_GEMINI_MODEL)).await);
    assert_eq!(second.kind, LlmErrorKind::QuotaExhausted);
    assert_eq!(server.requests().len(), 1);
}

#[tokio::test]
async fn auth_safety_context_and_status_errors_are_classified() {
    let cases = [
        (
            401,
            json!({ "error": { "message": "Request had invalid authentication credentials." } }),
            LlmErrorKind::Auth,
        ),
        (
            403,
            json!({ "error": { "message": "Permission denied." } }),
            LlmErrorKind::Auth,
        ),
        (
            400,
            json!({ "error": { "message": "API key not valid. Please pass a valid API key." } }),
            LlmErrorKind::Auth,
        ),
        (
            400,
            json!({ "error": { "message": "The input token count (2000000) exceeds the maximum number of tokens allowed (1048576)." } }),
            LlmErrorKind::ContextTooLarge,
        ),
        (
            413,
            json!({ "error": { "message": "Payload too large" } }),
            LlmErrorKind::ContextTooLarge,
        ),
        (
            500,
            json!({ "error": { "message": "Internal error" } }),
            LlmErrorKind::Status(500),
        ),
        (
            200,
            json!({ "promptFeedback": { "blockReason": "SAFETY" } }),
            LlmErrorKind::SafetyBlocked,
        ),
        (
            200,
            json!({ "candidates": [{ "finishReason": "SAFETY" }] }),
            LlmErrorKind::SafetyBlocked,
        ),
        (
            200,
            json!({ "candidates": [{
                "content": { "parts": [{ "text": "menimbang", "thought": true }] },
                "finishReason": "SAFETY"
            }] }),
            LlmErrorKind::SafetyBlocked,
        ),
        (200, json!({ "candidates": [] }), LlmErrorKind::Malformed),
    ];
    for (status, body, expected) in cases {
        let (_, result) = generate_one(
            vec![MockResponse::json(status, &body)],
            &request(DEFAULT_GEMINI_MODEL),
        )
        .await;
        let error = error_of(result);
        assert_eq!(error.kind, expected, "{status} {body}");
        assert!(!error.detail.contains(TEST_KEY));
        assert!(!error.to_string().contains(TEST_KEY));
    }
}

#[tokio::test]
async fn a_non_json_body_is_malformed() {
    let (_, result) = generate_one(
        vec![MockResponse::raw(200, b"<html>bukan json</html>".to_vec())],
        &request(DEFAULT_GEMINI_MODEL),
    )
    .await;

    assert_eq!(error_of(result).kind, LlmErrorKind::Malformed);
}

#[tokio::test]
async fn redirects_are_never_followed() {
    let server = MockServer::start(vec![
        MockResponse::raw(302, Vec::new()).header("Location", "/stolen"),
        MockResponse::json(200, &text_reply("tidak boleh tercapai")),
    ])
    .await;

    let error = error_of(
        client(&server)
            .generate(&request(DEFAULT_GEMINI_MODEL))
            .await,
    );

    assert_eq!(error.kind, LlmErrorKind::Status(302));
    assert_eq!(server.requests().len(), 1);
}

#[tokio::test]
async fn oversized_bodies_are_refused_with_or_without_a_declared_length() {
    let oversized = vec![b' '; MAX_RESPONSE_BYTES + 1];
    for response in [
        MockResponse::raw(200, oversized.clone()),
        MockResponse::raw(200, oversized.clone()).undeclared_length(),
    ] {
        let (_, result) = generate_one(vec![response], &request(DEFAULT_GEMINI_MODEL)).await;
        assert_eq!(error_of(result).kind, LlmErrorKind::Malformed);
    }
}

#[tokio::test]
async fn invalid_model_names_never_reach_the_network() {
    let server = MockServer::start(vec![MockResponse::json(200, &text_reply("ok"))]).await;
    let gemini = client(&server);
    let too_long = "a".repeat(129);

    for model in [
        "",
        ".",
        "..",
        ".gemini",
        "-gemini",
        "../files",
        "gemini 4",
        "gemini/../x",
        "gemini:x",
        too_long.as_str(),
    ] {
        let error = error_of(gemini.generate(&request(model)).await);
        assert_eq!(error.kind, LlmErrorKind::Malformed, "{model:?}");
    }
    assert!(server.requests().is_empty());
}

#[tokio::test]
async fn an_empty_api_key_fails_as_auth_without_a_request() {
    let server = MockServer::start(vec![MockResponse::json(200, &text_reply("ok"))]).await;
    let gemini = GeminiClient::new(&server.base_url, SecretString::from(String::new()))
        .unwrap_or_else(|error| panic!("{error:?}"));

    let error = error_of(gemini.generate(&request(DEFAULT_GEMINI_MODEL)).await);

    assert_eq!(error.kind, LlmErrorKind::Auth);
    assert!(server.requests().is_empty());
}

#[tokio::test]
async fn an_unreachable_server_is_a_network_error_without_secrets() {
    let gemini = GeminiClient::new(
        "http://127.0.0.1:9",
        SecretString::from(TEST_KEY.to_string()),
    )
    .unwrap_or_else(|error| panic!("{error:?}"));

    let error = error_of(gemini.generate(&request(DEFAULT_GEMINI_MODEL)).await);

    assert_eq!(error.kind, LlmErrorKind::Network);
    assert!(!error.detail.contains(TEST_KEY));
    assert!(!error.detail.contains("127.0.0.1"));
}

#[test]
fn only_https_or_loopback_base_urls_are_accepted() {
    for base_url in [
        "http://generativelanguage.googleapis.com",
        "ftp://127.0.0.1",
        "https://user:secret@generativelanguage.googleapis.com",
        "https://generativelanguage.googleapis.com/?key=abc",
        "bukan url",
    ] {
        let created = GeminiClient::new(base_url, SecretString::from(TEST_KEY.to_string()));
        assert!(
            matches!(created, Err(GeminiClientError::InsecureBaseUrl(_))),
            "{base_url}"
        );
    }
    for base_url in [
        "https://generativelanguage.googleapis.com",
        "http://127.0.0.1:8080",
        "http://localhost:8080",
    ] {
        assert!(
            GeminiClient::new(base_url, SecretString::from(TEST_KEY.to_string())).is_ok(),
            "{base_url}"
        );
    }
}

#[test]
fn the_client_never_prints_its_key() {
    let gemini = GeminiClient::new(
        "https://generativelanguage.googleapis.com",
        SecretString::from(TEST_KEY.to_string()),
    )
    .unwrap_or_else(|error| panic!("{error:?}"));

    assert!(!format!("{gemini:?}").contains(TEST_KEY));
    assert_eq!(gemini.provider_name(), "gemini");
}

#[tokio::test]
async fn a_429_always_reports_the_cooldown_it_applies() {
    let limited = |delay: Option<&str>| {
        let details = delay
            .map(|delay| json!([{ "@type": "type.googleapis.com/google.rpc.RetryInfo", "retryDelay": delay }]))
            .unwrap_or_else(|| json!([]));
        json!({ "error": { "code": 429, "status": "RESOURCE_EXHAUSTED",
            "message": "Resource has been exhausted.", "details": details } })
    };
    let cases = [
        (
            MockResponse::json(429, &limited(None)),
            DEFAULT_RATE_LIMIT_COOLDOWN,
        ),
        (
            MockResponse::json(429, &limited(Some("1e30s"))),
            DEFAULT_RATE_LIMIT_COOLDOWN,
        ),
        (
            MockResponse::json(429, &limited(Some("-1s"))),
            DEFAULT_RATE_LIMIT_COOLDOWN,
        ),
        (
            MockResponse::json(429, &limited(Some("NaNs"))),
            DEFAULT_RATE_LIMIT_COOLDOWN,
        ),
        (
            MockResponse::json(429, &limited(None)).header("Retry-After", "999999"),
            QUOTA_COOLDOWN,
        ),
    ];
    for (response, expected) in cases {
        let (_, result) = generate_one(vec![response], &request(DEFAULT_GEMINI_MODEL)).await;
        let error = error_of(result);
        assert_eq!(error.kind, LlmErrorKind::RateLimited);
        assert_eq!(error.retry_after, Some(expected));
    }
}
