use std::collections::HashSet;
use std::fmt;

use ledger_core::Event;
use rust_decimal::{Decimal, RoundingStrategy};
use serde::de::{DeserializeOwned, DeserializeSeed, Error, MapAccess, SeqAccess, Visitor};
use serde::{Deserializer, Serialize};
use serde_json::{Map, Value};

pub const PROTOCOL_VERSION: u32 = 1;
pub const ORACLE_NAME: &str = "ledger-rlvr-oracle";
pub const MAX_LINE_BYTES: usize = 262_144;
pub const MAX_EVENTS: usize = 128;
pub const MAX_FILLS: usize = 128;
pub const MAX_WALLET_BALANCES: usize = 32;
pub const MAX_CANDIDATE_BYTES: usize = 16_384;
pub const MAX_DETAIL_CHARS: usize = 256;
pub const MAX_ID_CHARS: usize = 128;

const MAX_INTEGER_DIGITS: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    InvalidJson,
    LineTooLarge,
    UnknownOp,
    LimitExceeded,
    InvalidInput,
    ReplayError,
    ReconcileError,
}

#[derive(Debug, Serialize)]
pub(crate) struct Failure {
    error_code: ErrorCode,
    detail: String,
}

impl Failure {
    pub(crate) fn new(error_code: ErrorCode, detail: &str) -> Self {
        Self {
            error_code,
            detail: detail.chars().take(MAX_DETAIL_CHARS).collect(),
        }
    }

    pub(crate) fn invalid_input(detail: &str) -> Self {
        Self::new(ErrorCode::InvalidInput, detail)
    }
}

#[derive(Debug, Serialize)]
pub(crate) struct Answer {
    pub(crate) avg_entry: String,
    pub(crate) realized_pnl: String,
    pub(crate) usdt_balance: String,
}

#[derive(Debug, Serialize)]
#[serde(untagged)]
pub(crate) enum Body {
    Pong {
        protocol_version: u32,
        oracle: &'static str,
    },
    Solved {
        answer: Answer,
    },
    VerdictA {
        verified: bool,
        reward: f64,
        reason: &'static str,
    },
    VerdictB {
        verified: bool,
        reward: f64,
        reason: &'static str,
        open_findings_after_repair: Option<u32>,
    },
    Cleanliness {
        replay_ok: bool,
        finding_count: Option<u32>,
        wallet_delta_count: Option<u32>,
        usdt_balance: Option<String>,
    },
    Failed(Failure),
}

#[derive(Debug, Serialize)]
pub(crate) struct Response {
    id: Option<String>,
    ok: bool,
    #[serde(flatten)]
    body: Body,
}

impl Response {
    pub(crate) fn new(id: Option<String>, outcome: Result<Body, Failure>) -> Self {
        match outcome {
            Ok(body) => Self { id, ok: true, body },
            Err(failure) => Self {
                id,
                ok: false,
                body: Body::Failed(failure),
            },
        }
    }
}

#[derive(Clone, Copy)]
struct UniqueKeys;

impl<'de> DeserializeSeed<'de> for UniqueKeys {
    type Value = ();

    fn deserialize<Source: Deserializer<'de>>(self, source: Source) -> Result<(), Source::Error> {
        source.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for UniqueKeys {
    type Value = ();

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("JSON without repeated keys")
    }

    fn visit_bool<Failed: Error>(self, _: bool) -> Result<(), Failed> {
        Ok(())
    }

    fn visit_i64<Failed: Error>(self, _: i64) -> Result<(), Failed> {
        Ok(())
    }

    fn visit_u64<Failed: Error>(self, _: u64) -> Result<(), Failed> {
        Ok(())
    }

    fn visit_f64<Failed: Error>(self, _: f64) -> Result<(), Failed> {
        Ok(())
    }

    fn visit_str<Failed: Error>(self, _: &str) -> Result<(), Failed> {
        Ok(())
    }

    fn visit_unit<Failed: Error>(self) -> Result<(), Failed> {
        Ok(())
    }

    fn visit_seq<Items: SeqAccess<'de>>(self, mut items: Items) -> Result<(), Items::Error> {
        while items.next_element_seed(self)?.is_some() {}
        Ok(())
    }

    fn visit_map<Entries: MapAccess<'de>>(
        self,
        mut entries: Entries,
    ) -> Result<(), Entries::Error> {
        let mut keys = HashSet::new();
        while let Some(key) = entries.next_key::<String>()? {
            if !keys.insert(key) {
                return Err(Error::custom("repeated key"));
            }
            entries.next_value_seed(self)?;
        }
        Ok(())
    }
}

pub(crate) fn parse_fields(line: &[u8]) -> Result<Map<String, Value>, serde_json::Error> {
    let fields = serde_json::from_slice(line)?;
    UniqueKeys.deserialize(&mut serde_json::Deserializer::from_slice(line))?;
    Ok(fields)
}

pub(crate) fn ping(fields: Map<String, Value>) -> Result<Body, Failure> {
    if !fields.is_empty() {
        return Err(Failure::invalid_input("ping takes no fields"));
    }
    Ok(Body::Pong {
        protocol_version: PROTOCOL_VERSION,
        oracle: ORACLE_NAME,
    })
}

pub(crate) fn parse_request<Request: DeserializeOwned>(
    fields: Map<String, Value>,
) -> Result<Request, Failure> {
    serde_json::from_value(Value::Object(fields))
        .map_err(|error| Failure::invalid_input(&error.to_string()))
}

pub(crate) fn check_limit(length: usize, maximum: usize, name: &str) -> Result<(), Failure> {
    if length > maximum {
        return Err(Failure::new(
            ErrorCode::LimitExceeded,
            &format!("{name} exceeds the limit of {maximum}"),
        ));
    }
    Ok(())
}

pub(crate) fn check_events(events: &[Event]) -> Result<(), Failure> {
    check_limit(events.len(), MAX_EVENTS, "events")
}

pub(crate) fn check_candidate(candidate: &Value) -> Result<(), Failure> {
    check_limit(
        candidate.to_string().len(),
        MAX_CANDIDATE_BYTES,
        "candidate bytes",
    )
}

pub(crate) fn usd_text(value: Decimal) -> Result<String, Failure> {
    let mut rounded = value.round_dp_with_strategy(
        ledger_core::USD_DECIMAL_PLACES,
        RoundingStrategy::MidpointNearestEven,
    );
    rounded.rescale(ledger_core::USD_DECIMAL_PLACES);
    if rounded.scale() != ledger_core::USD_DECIMAL_PLACES {
        return Err(Failure::new(
            ErrorCode::LimitExceeded,
            "amount is too large for eight decimal places",
        ));
    }
    if rounded.is_zero() {
        rounded.set_sign_positive(true);
    }
    Ok(rounded.to_string())
}

pub(crate) fn is_canonical_usd(text: &str) -> bool {
    let unsigned = text.strip_prefix('-').unwrap_or(text);
    let Some((integer, fraction)) = unsigned.split_once('.') else {
        return false;
    };
    let digits_only = |part: &str| part.bytes().all(|byte| byte.is_ascii_digit());
    let integer_is_canonical = !integer.is_empty()
        && integer.len() <= MAX_INTEGER_DIGITS
        && (integer == "0" || !integer.starts_with('0'));
    integer_is_canonical
        && digits_only(integer)
        && fraction.len() == ledger_core::USD_DECIMAL_PLACES as usize
        && digits_only(fraction)
        && text != "-0.00000000"
}
