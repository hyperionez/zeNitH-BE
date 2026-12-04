use std::time::Duration;

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use ledger_app::{
    FinishReason, LlmClientError, LlmErrorKind, LlmMessage, LlmPart, LlmRequest, LlmResponse,
    LlmRole, LlmUsage, ToolDeclaration,
};
use serde_json::{json, Map, Value};

pub const MAX_MODEL_NAME_BYTES: usize = 128;

const CALL_ID_PREFIX: &str = "call-";
const SIGNATURE_SEPARATOR: char = '.';
const SCHEMA_KEYS: [&str; 11] = [
    "type",
    "format",
    "description",
    "nullable",
    "enum",
    "properties",
    "required",
    "items",
    "minItems",
    "maxItems",
    "propertyOrdering",
];
const DAILY_QUOTA_MARKERS: [&str; 3] = ["PerDay", "RequestsPerDay", "limit: 0"];
const CONTEXT_MARKERS: [&str; 2] = ["exceeds the maximum number of tokens", "input token count"];
const SAFETY_REASONS: [&str; 6] = [
    "SAFETY",
    "PROHIBITED_CONTENT",
    "BLOCKLIST",
    "SPII",
    "RECITATION",
    "IMAGE_SAFETY",
];

pub fn validate_model_name(model: &str) -> Result<(), LlmClientError> {
    let valid = model
        .bytes()
        .next()
        .is_some_and(|first| first.is_ascii_alphanumeric())
        && model.len() <= MAX_MODEL_NAME_BYTES
        && model
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'));
    if valid {
        Ok(())
    } else {
        Err(LlmClientError::new(
            LlmErrorKind::Malformed,
            "nama model Gemini tidak sah",
        ))
    }
}

fn enum_text(values: &[Value]) -> String {
    values
        .iter()
        .map(|value| match value {
            Value::String(text) => text.clone(),
            other => other.to_string(),
        })
        .collect::<Vec<_>>()
        .join(", ")
}

fn move_non_string_enum(converted: &mut Map<String, Value>) {
    let Some(Value::Array(values)) = converted.get("enum") else {
        return;
    };
    if values.iter().all(Value::is_string) {
        return;
    }
    let allowed = format!("Allowed values: {}.", enum_text(values));
    let description = match converted.get("description").and_then(Value::as_str) {
        Some(existing) if !existing.is_empty() => format!("{existing} {allowed}"),
        _ => allowed,
    };
    converted.remove("enum");
    converted.insert("description".to_string(), Value::String(description));
}

pub fn gemini_schema(schema: &Value) -> Value {
    match schema {
        Value::Object(object) => {
            let mut converted: Map<String, Value> = object
                .iter()
                .filter(|(key, _)| SCHEMA_KEYS.contains(&key.as_str()))
                .map(|(key, value)| {
                    let converted = match (key.as_str(), value) {
                        ("type", Value::String(kind)) => Value::String(kind.to_uppercase()),
                        ("properties", Value::Object(properties)) => Value::Object(
                            properties
                                .iter()
                                .map(|(name, property)| (name.clone(), gemini_schema(property)))
                                .collect(),
                        ),
                        ("items", items) => gemini_schema(items),
                        (_, other) => other.clone(),
                    };
                    (key.clone(), converted)
                })
                .collect();
            move_non_string_enum(&mut converted);
            Value::Object(converted)
        }
        other => other.clone(),
    }
}

pub fn encode_call_id(index: usize, signature: Option<&str>) -> String {
    match signature {
        Some(signature) => format!("{CALL_ID_PREFIX}{index}{SIGNATURE_SEPARATOR}{signature}"),
        None => format!("{CALL_ID_PREFIX}{index}"),
    }
}

fn call_signature(call_id: &str) -> Option<&str> {
    call_id
        .strip_prefix(CALL_ID_PREFIX)?
        .split_once(SIGNATURE_SEPARATOR)
        .map(|(_, signature)| signature)
        .filter(|signature| !signature.is_empty())
}

fn part_json(part: &LlmPart) -> Value {
    match part {
        LlmPart::Text(text) => json!({ "text": text }),
        LlmPart::Image { mime_type, bytes } => json!({
            "inlineData": { "mimeType": mime_type, "data": STANDARD.encode(bytes) }
        }),
        LlmPart::ToolCall {
            call_id,
            name,
            arguments,
        } => {
            let mut part = json!({ "functionCall": { "name": name, "args": arguments } });
            if let (Some(signature), Some(object)) = (call_signature(call_id), part.as_object_mut())
            {
                object.insert(
                    "thoughtSignature".to_string(),
                    Value::String(signature.to_string()),
                );
            }
            part
        }
        LlmPart::ToolResult {
            name,
            content,
            is_error,
            ..
        } => {
            let response = if *is_error {
                json!({ "error": content })
            } else {
                json!({ "result": content })
            };
            json!({ "functionResponse": { "name": name, "response": response } })
        }
    }
}

fn message_json(message: &LlmMessage) -> Value {
    let role = match message.role {
        LlmRole::User => "user",
        LlmRole::Model => "model",
    };
    json!({
        "role": role,
        "parts": message.parts.iter().map(part_json).collect::<Vec<_>>(),
    })
}

fn has_properties(schema: &Value) -> bool {
    schema
        .get("properties")
        .and_then(Value::as_object)
        .is_some_and(|properties| !properties.is_empty())
}

fn declaration_json(declaration: &ToolDeclaration) -> Value {
    let mut object = Map::new();
    object.insert("name".to_string(), json!(declaration.name));
    object.insert("description".to_string(), json!(declaration.description));
    if has_properties(&declaration.parameters) {
        let mut parameters = declaration.parameters.clone();
        if let Some(schema) = parameters.as_object_mut() {
            schema.remove("$schema");
        }
        object.insert("parametersJsonSchema".to_string(), parameters);
    }
    Value::Object(object)
}

pub fn request_body(request: &LlmRequest) -> Value {
    let mut generation = Map::new();
    generation.insert(
        "maxOutputTokens".to_string(),
        json!(request.max_output_tokens),
    );
    if let Some(temperature) = request.temperature {
        generation.insert("temperature".to_string(), json!(temperature));
    }
    if let Some(schema) = &request.response_schema {
        generation.insert("responseMimeType".to_string(), json!("application/json"));
        generation.insert("responseSchema".to_string(), gemini_schema(schema));
    }
    if let Some(effort) = &request.effort {
        generation.insert(
            "thinkingConfig".to_string(),
            json!({ "thinkingLevel": effort }),
        );
    }
    let mut body = Map::new();
    if !request.system_instruction.is_empty() {
        body.insert(
            "systemInstruction".to_string(),
            json!({ "parts": [{ "text": request.system_instruction }] }),
        );
    }
    body.insert(
        "contents".to_string(),
        Value::Array(request.messages.iter().map(message_json).collect()),
    );
    if !request.tools.is_empty() {
        body.insert(
            "tools".to_string(),
            json!([{ "functionDeclarations": request.tools.iter().map(declaration_json).collect::<Vec<_>>() }]),
        );
    }
    body.insert("generationConfig".to_string(), Value::Object(generation));
    Value::Object(body)
}

fn malformed(detail: &str) -> LlmClientError {
    LlmClientError::new(LlmErrorKind::Malformed, detail)
}

fn token_count(usage: &Value, field: &str) -> Option<u32> {
    usage
        .get(field)
        .and_then(Value::as_u64)
        .map(|count| u32::try_from(count).unwrap_or(u32::MAX))
}

fn finish_reason(reason: Option<&str>) -> FinishReason {
    match reason {
        None | Some("STOP") => FinishReason::Stop,
        Some("MAX_TOKENS") => FinishReason::MaxTokens,
        Some(reason) if SAFETY_REASONS.contains(&reason) => FinishReason::Safety,
        Some(other) => FinishReason::Other(other.chars().take(32).collect()),
    }
}

pub fn parse_response(body: &[u8], requested_model: &str) -> Result<LlmResponse, LlmClientError> {
    let value: Value =
        serde_json::from_slice(body).map_err(|_| malformed("respons Gemini bukan JSON"))?;
    let candidate = value
        .get("candidates")
        .and_then(Value::as_array)
        .and_then(|candidates| candidates.first());
    let Some(candidate) = candidate else {
        if value.pointer("/promptFeedback/blockReason").is_some() {
            return Err(LlmClientError::new(
                LlmErrorKind::SafetyBlocked,
                "permintaan diblokir filter keamanan Gemini",
            ));
        }
        return Err(malformed("respons Gemini tanpa kandidat"));
    };
    let reason = finish_reason(candidate.get("finishReason").and_then(Value::as_str));
    let raw_parts = candidate
        .pointer("/content/parts")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let mut parts = Vec::new();
    let mut call_index = 0;
    for raw in &raw_parts {
        if raw.get("thought").and_then(Value::as_bool) == Some(true) {
            continue;
        }
        if let Some(call) = raw.get("functionCall") {
            let name = call
                .get("name")
                .and_then(Value::as_str)
                .ok_or_else(|| malformed("functionCall tanpa nama"))?;
            let signature = raw.get("thoughtSignature").and_then(Value::as_str);
            parts.push(LlmPart::ToolCall {
                call_id: encode_call_id(call_index, signature),
                name: name.to_string(),
                arguments: call.get("args").cloned().unwrap_or_else(|| json!({})),
            });
            call_index += 1;
        } else if let Some(text) = raw.get("text").and_then(Value::as_str) {
            parts.push(LlmPart::Text(text.to_string()));
        }
    }
    if parts.is_empty() && reason == FinishReason::Safety {
        return Err(LlmClientError::new(
            LlmErrorKind::SafetyBlocked,
            "jawaban diblokir filter keamanan Gemini",
        ));
    }
    let usage = value.get("usageMetadata").cloned().unwrap_or(Value::Null);
    let output_tokens = token_count(&usage, "candidatesTokenCount")
        .unwrap_or(0)
        .saturating_add(token_count(&usage, "thoughtsTokenCount").unwrap_or(0));
    Ok(LlmResponse {
        model: value
            .get("modelVersion")
            .and_then(Value::as_str)
            .filter(|model| validate_model_name(model).is_ok())
            .unwrap_or(requested_model)
            .to_string(),
        parts,
        usage: LlmUsage {
            input_tokens: token_count(&usage, "promptTokenCount").unwrap_or(0),
            output_tokens,
            cache_read_tokens: token_count(&usage, "cachedContentTokenCount"),
            cache_write_tokens: None,
        },
        finish_reason: reason,
    })
}

fn parse_delay(text: &str) -> Option<Duration> {
    let seconds: f64 = text.trim().strip_suffix('s')?.parse().ok()?;
    Duration::try_from_secs_f64(seconds).ok()
}

pub fn retry_delay(body: &[u8], header: Option<&str>) -> Option<Duration> {
    if let Some(seconds) = header.and_then(|value| value.trim().parse::<u64>().ok()) {
        return Some(Duration::from_secs(seconds));
    }
    let value: Value = serde_json::from_slice(body).ok()?;
    value
        .pointer("/error/details")?
        .as_array()?
        .iter()
        .find_map(|detail| detail.get("retryDelay").and_then(Value::as_str))
        .and_then(parse_delay)
}

pub fn is_daily_quota(body: &[u8]) -> bool {
    let text = String::from_utf8_lossy(body);
    DAILY_QUOTA_MARKERS
        .iter()
        .any(|marker| text.contains(marker))
}

fn error_message(body: &[u8]) -> String {
    serde_json::from_slice::<Value>(body)
        .ok()
        .and_then(|value| {
            value
                .pointer("/error/message")
                .and_then(Value::as_str)
                .map(str::to_string)
        })
        .unwrap_or_default()
}

pub fn status_error(status: u16, body: &[u8]) -> LlmClientError {
    let message = error_message(body);
    let kind = match status {
        401 | 403 => LlmErrorKind::Auth,
        400 if message.contains("API key") => LlmErrorKind::Auth,
        400 if CONTEXT_MARKERS
            .iter()
            .any(|marker| message.contains(marker)) =>
        {
            LlmErrorKind::ContextTooLarge
        }
        413 => LlmErrorKind::ContextTooLarge,
        other => LlmErrorKind::Status(other),
    };
    let detail = match kind {
        LlmErrorKind::Auth => "Gemini menolak API key".to_string(),
        _ => format!("Gemini HTTP {status}"),
    };
    LlmClientError::new(kind, detail)
}
