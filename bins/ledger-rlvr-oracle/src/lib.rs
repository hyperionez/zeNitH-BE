mod protocol;
mod reconciliation;
mod repair;
mod task_a;
mod task_b;

use std::io::{self, BufRead, Write};
use std::panic::{catch_unwind, AssertUnwindSafe};

use serde_json::{Map, Value};
use tokio::runtime::{Builder, Runtime};

use protocol::{Body, Failure, Response};
pub use protocol::{
    ErrorCode, MAX_CANDIDATE_BYTES, MAX_DETAIL_CHARS, MAX_EVENTS, MAX_FILLS, MAX_ID_CHARS,
    MAX_LINE_BYTES, MAX_WALLET_BALANCES, ORACLE_NAME, PROTOCOL_VERSION,
};

#[derive(Debug, PartialEq, Eq)]
pub enum InputLine {
    Complete(Vec<u8>),
    TooLarge,
}

pub fn read_input_line(
    reader: &mut impl BufRead,
    max_bytes: usize,
) -> io::Result<Option<InputLine>> {
    let mut line = Vec::new();
    let mut too_large = false;
    let mut received = false;
    loop {
        let buffer = match reader.fill_buf() {
            Ok(buffer) => buffer,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        };
        if buffer.is_empty() {
            break;
        }
        received = true;
        let newline = buffer.iter().position(|byte| *byte == b'\n');
        let content = &buffer[..newline.unwrap_or(buffer.len())];
        if !too_large {
            if line.len() + content.len() > max_bytes {
                too_large = true;
                line = Vec::new();
            } else {
                line.extend_from_slice(content);
            }
        }
        let consumed = newline.map_or(buffer.len(), |position| position + 1);
        reader.consume(consumed);
        if newline.is_some() {
            break;
        }
    }
    Ok(match (received, too_large) {
        (false, _) => None,
        (true, true) => Some(InputLine::TooLarge),
        (true, false) => Some(InputLine::Complete(line)),
    })
}

pub struct Oracle {
    runtime: Runtime,
}

impl Oracle {
    pub fn new() -> io::Result<Self> {
        Ok(Self {
            runtime: Builder::new_current_thread().build()?,
        })
    }

    pub fn serve(&self, mut reader: impl BufRead, mut writer: impl Write) -> io::Result<()> {
        while let Some(input) = read_input_line(&mut reader, MAX_LINE_BYTES)? {
            let response = match input {
                InputLine::Complete(line) => self.respond(&line),
                InputLine::TooLarge => too_large_response(),
            };
            writer.write_all(response.as_bytes())?;
            writer.write_all(b"\n")?;
            writer.flush()?;
        }
        Ok(())
    }

    pub fn respond(&self, line: &[u8]) -> String {
        if line.len() > MAX_LINE_BYTES {
            return too_large_response();
        }
        let mut fields = match protocol::parse_fields(line) {
            Ok(fields) => fields,
            Err(error) => {
                return render(
                    None,
                    Err(Failure::new(ErrorCode::InvalidJson, &error.to_string())),
                )
            }
        };
        let id = match fields.remove("id") {
            Some(Value::String(id)) if id.chars().count() <= MAX_ID_CHARS => id,
            _ => {
                return render(
                    None,
                    Err(Failure::invalid_input("id must be a short string")),
                )
            }
        };
        let outcome = catch_unwind(AssertUnwindSafe(|| self.dispatch(fields)))
            .unwrap_or_else(|_| Err(Failure::invalid_input("request could not be processed")));
        render(Some(id), outcome)
    }

    fn dispatch(&self, mut fields: Map<String, Value>) -> Result<Body, Failure> {
        let Some(Value::String(operation)) = fields.remove("op") else {
            return Err(Failure::invalid_input("op must be a string"));
        };
        match operation.as_str() {
            "ping" => protocol::ping(fields),
            "solve_task_a" => task_a::solve(protocol::parse_request(fields)?),
            "verify_task_a" => task_a::verify(protocol::parse_request(fields)?),
            "verify_task_b" => self
                .runtime
                .block_on(task_b::verify(protocol::parse_request(fields)?)),
            "check_clean_b" => self
                .runtime
                .block_on(task_b::check_clean(protocol::parse_request(fields)?)),
            _ => Err(Failure::new(ErrorCode::UnknownOp, "unknown op")),
        }
    }
}

fn too_large_response() -> String {
    render(
        None,
        Err(Failure::new(
            ErrorCode::LineTooLarge,
            "request line exceeds the byte limit",
        )),
    )
}

fn render(id: Option<String>, outcome: Result<Body, Failure>) -> String {
    let response = Response::new(id, outcome);
    serde_json::to_string(&response).unwrap_or_else(|_| {
        r#"{"id":null,"ok":false,"error_code":"invalid_input","detail":"response encoding failed"}"#
            .to_string()
    })
}
