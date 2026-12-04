use std::io;

use serde_json::{json, Value};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt};

pub const MAX_LINE_BYTES: usize = 1024 * 1024;
pub const PARSE_ERROR: i64 = -32700;
pub const INVALID_REQUEST: i64 = -32600;
pub const METHOD_NOT_FOUND: i64 = -32601;
pub const INVALID_PARAMS: i64 = -32602;

pub enum Frame {
    Line(Vec<u8>),
    TooLong,
    End,
}

pub enum Incoming {
    Request {
        id: Value,
        method: String,
        params: Value,
    },
    Notification,
}

pub async fn read_frame<R: AsyncBufRead + Unpin>(reader: &mut R) -> io::Result<Frame> {
    let mut line = Vec::new();
    let mut overflow = false;
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            return Ok(match (overflow, line.is_empty()) {
                (true, _) => Frame::TooLong,
                (false, true) => Frame::End,
                (false, false) => Frame::Line(line),
            });
        }
        let newline = available.iter().position(|byte| *byte == b'\n');
        let chunk = &available[..newline.unwrap_or(available.len())];
        if !overflow {
            if line.len() + chunk.len() > MAX_LINE_BYTES {
                overflow = true;
                line = Vec::new();
            } else {
                line.extend_from_slice(chunk);
            }
        }
        let consumed = newline.map_or(available.len(), |position| position + 1);
        reader.consume(consumed);
        if newline.is_some() {
            return Ok(if overflow {
                Frame::TooLong
            } else {
                Frame::Line(line)
            });
        }
    }
}

pub fn success(id: Value, result: Value) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "result": result })
}

pub fn failure(id: Value, code: i64, message: &str) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "error": { "code": code, "message": message } })
}

fn valid_id(id: &Value) -> bool {
    id.is_string() || id.is_i64() || id.is_u64()
}

pub fn parse_message(line: &[u8]) -> Result<Incoming, Value> {
    let value: Value = serde_json::from_slice(line)
        .map_err(|_| failure(Value::Null, PARSE_ERROR, "Parse error"))?;
    let Value::Object(mut message) = value else {
        return Err(failure(
            Value::Null,
            INVALID_REQUEST,
            "hanya satu objek JSON-RPC per baris",
        ));
    };
    let id = message.remove("id");
    let reply_id = match &id {
        Some(id) if valid_id(id) => id.clone(),
        _ => Value::Null,
    };
    let invalid = |message: &str| failure(reply_id.clone(), INVALID_REQUEST, message);
    if id.as_ref().is_some_and(|id| !valid_id(id)) {
        return Err(invalid("id harus string atau bilangan bulat"));
    }
    if message.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
        return Err(invalid("jsonrpc harus \"2.0\""));
    }
    let Some(Value::String(method)) = message.remove("method") else {
        return Err(invalid("method wajib diisi"));
    };
    match id {
        None => Ok(Incoming::Notification),
        Some(id) => Ok(Incoming::Request {
            id,
            method,
            params: message.remove("params").unwrap_or(Value::Null),
        }),
    }
}

pub async fn write_frame<W: AsyncWrite + Unpin>(writer: &mut W, frame: &Value) -> io::Result<()> {
    let mut bytes = serde_json::to_vec(frame).map_err(io::Error::other)?;
    bytes.push(b'\n');
    writer.write_all(&bytes).await?;
    writer.flush().await
}
