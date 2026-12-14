use std::io;

use ledger_app::{
    CategoryStore, Clock, ExchangeFillStore, KnowledgeSearch, LedgerReader, LedgerStore,
    PriceStore, ProposalStore, ReconciliationResolutionStore, SettingsStore, ToolDeclaration,
    ToolDispatcher, ToolFailureKind, ToolName,
};
use serde_json::{json, Value};
use tokio::io::{AsyncBufRead, AsyncWrite};

use crate::protocol::{
    failure, parse_message, read_frame, success, write_frame, Frame, Incoming, INVALID_PARAMS,
    INVALID_REQUEST, METHOD_NOT_FOUND,
};

pub const SERVER_NAME: &str = "zenith-ledger-mcp";
pub const PROTOCOL_VERSION: &str = "2025-06-18";
pub const FORBIDDEN_TOOLS: [&str; 12] = [
    "approve_proposal_batch",
    "record_event",
    "reverse_event",
    "update_settings",
    "reset_demo_data",
    "restore_ledger",
    "sync_exchange",
    "save_exchange_credentials",
    "delete_exchange_credentials",
    "import_exchange_statement_csv",
    "resolve_reconciliation_finding",
    "unresolve_reconciliation_finding",
];

const SUPPORTED_VERSIONS: [&str; 3] = ["2025-06-18", "2025-03-26", "2024-11-05"];
const MAX_ECHOED_NAME_CHARS: usize = 64;

fn initialize_result(params: &Value) -> Value {
    let requested = params.get("protocolVersion").and_then(Value::as_str);
    let version = requested
        .filter(|version| SUPPORTED_VERSIONS.contains(version))
        .unwrap_or(PROTOCOL_VERSION);
    json!({
        "protocolVersion": version,
        "capabilities": { "tools": { "listChanged": false } },
        "serverInfo": { "name": SERVER_NAME, "version": env!("CARGO_PKG_VERSION") },
    })
}

fn tool_json(declaration: ToolDeclaration) -> Value {
    let read_only = ToolName::from_name(&declaration.name).is_some_and(ToolName::is_read_only);
    json!({
        "name": declaration.name,
        "description": declaration.description,
        "inputSchema": declaration.parameters,
        "annotations": {
            "readOnlyHint": read_only,
            "destructiveHint": false,
            "idempotentHint": read_only,
            "openWorldHint": false,
        },
    })
}

fn text_result(text: String, structured: Option<Value>, is_error: bool) -> Value {
    let mut result = json!({
        "content": [{ "type": "text", "text": text }],
        "isError": is_error,
    });
    if let (Some(structured), Some(object)) = (structured, result.as_object_mut()) {
        object.insert("structuredContent".to_string(), structured);
    }
    result
}

fn unavailable(id: Value, name: &str) -> Value {
    let shown: String = name.chars().take(MAX_ECHOED_NAME_CHARS).collect();
    failure(id, INVALID_PARAMS, &format!("tool tidak tersedia: {shown}"))
}

pub struct Server<'d, 'a, L, P, S, G, R, C, X, K> {
    dispatcher: &'d ToolDispatcher<'a, L, P, S, G, R, C, X, K>,
}

impl<L, P, S, G, R, C, X, K> Server<'_, '_, L, P, S, G, R, C, X, K>
where
    L: LedgerStore + LedgerReader,
    P: PriceStore,
    S: SettingsStore,
    G: CategoryStore,
    R: ProposalStore,
    C: Clock,
    X: ExchangeFillStore + ReconciliationResolutionStore,
    K: KnowledgeSearch,
{
    fn tools(&self) -> Value {
        let tools: Vec<Value> = self
            .dispatcher
            .declarations()
            .into_iter()
            .filter(|declaration| !FORBIDDEN_TOOLS.contains(&declaration.name.as_str()))
            .map(tool_json)
            .collect();
        json!({ "tools": tools })
    }

    async fn call_tool(&self, id: Value, params: &Value) -> Value {
        let Some(name) = params.get("name").and_then(Value::as_str) else {
            return failure(id, INVALID_PARAMS, "name wajib berupa string");
        };
        let arguments = match params.get("arguments") {
            None | Some(Value::Null) => json!({}),
            Some(arguments @ Value::Object(_)) => arguments.clone(),
            Some(_) => return failure(id, INVALID_PARAMS, "arguments wajib berupa objek"),
        };
        let allowed = !FORBIDDEN_TOOLS.contains(&name)
            && ToolName::from_name(name)
                .is_some_and(|tool| self.dispatcher.capabilities.allows(tool));
        if !allowed {
            return unavailable(id, name);
        }
        match self.dispatcher.dispatch(name, &arguments).await {
            Ok(outcome) => {
                let text = outcome.content.to_string();
                let structured = outcome.content.is_object().then_some(outcome.content);
                success(id, text_result(text, structured, false))
            }
            Err(error) => match error.kind {
                ToolFailureKind::UnknownTool | ToolFailureKind::Disabled => unavailable(id, name),
                ToolFailureKind::InvalidArguments | ToolFailureKind::Failed => {
                    success(id, text_result(error.message, None, true))
                }
            },
        }
    }

    async fn handle(&self, line: &[u8]) -> Option<Value> {
        let line = line.trim_ascii();
        if line.is_empty() {
            return None;
        }
        let (id, method, params) = match parse_message(line) {
            Err(error) => return Some(error),
            Ok(Incoming::Notification) => return None,
            Ok(Incoming::Request { id, method, params }) => (id, method, params),
        };
        if !(params.is_null() || params.is_object()) {
            return Some(failure(id, INVALID_PARAMS, "params wajib berupa objek"));
        }
        Some(match method.as_str() {
            "initialize" => success(id, initialize_result(&params)),
            "ping" => success(id, json!({})),
            "tools/list" => success(id, self.tools()),
            "tools/call" => self.call_tool(id, &params).await,
            _ => failure(id, METHOD_NOT_FOUND, "method tidak didukung"),
        })
    }
}

pub async fn serve<In, Out, L, P, S, G, R, C, X, K>(
    mut input: In,
    mut output: Out,
    dispatcher: &ToolDispatcher<'_, L, P, S, G, R, C, X, K>,
) -> io::Result<()>
where
    In: AsyncBufRead + Unpin,
    Out: AsyncWrite + Unpin,
    L: LedgerStore + LedgerReader,
    P: PriceStore,
    S: SettingsStore,
    G: CategoryStore,
    R: ProposalStore,
    C: Clock,
    X: ExchangeFillStore + ReconciliationResolutionStore,
    K: KnowledgeSearch,
{
    let server = Server { dispatcher };
    loop {
        let reply = match read_frame(&mut input).await? {
            Frame::End => return Ok(()),
            Frame::TooLong => Some(failure(
                Value::Null,
                INVALID_REQUEST,
                "baris permintaan melebihi 1 MiB",
            )),
            Frame::Line(line) => server.handle(&line).await,
        };
        if let Some(reply) = reply {
            write_frame(&mut output, &reply).await?;
        }
    }
}
