use ledger_core::{replay, Event, LedgerState};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::Value;

use crate::protocol::{
    check_candidate, check_events, is_canonical_usd, usd_text, Answer, Body, ErrorCode, Failure,
};

const ANSWER_KEYS: [&str; 3] = ["avg_entry", "realized_pnl", "usdt_balance"];

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SolveRequest {
    target_asset: String,
    events: Vec<Event>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct VerifyRequest {
    target_asset: String,
    events: Vec<Event>,
    candidate: Value,
}

fn average_entry(state: &LedgerState, asset: &str) -> Result<Decimal, Failure> {
    match state.positions.get(asset) {
        Some(position) if position.quantity > Decimal::ZERO => position
            .cost
            .checked_div(position.quantity)
            .ok_or_else(|| Failure::new(ErrorCode::ReplayError, "average entry overflows")),
        _ => Ok(Decimal::ZERO),
    }
}

fn ground_truth(target_asset: &str, events: &[Event]) -> Result<Answer, Failure> {
    check_events(events)?;
    if target_asset.is_empty() {
        return Err(Failure::invalid_input("target_asset must not be empty"));
    }
    let state =
        replay(events).map_err(|error| Failure::new(ErrorCode::ReplayError, &error.to_string()))?;
    Ok(Answer {
        avg_entry: usd_text(average_entry(&state, target_asset)?)?,
        realized_pnl: usd_text(state.realized_pnl)?,
        usdt_balance: usd_text(state.cash)?,
    })
}

fn parse_answer(candidate: &Value) -> Option<Answer> {
    let fields = candidate.as_object()?;
    if fields.len() != ANSWER_KEYS.len() {
        return None;
    }
    let text = |key: &str| {
        fields
            .get(key)
            .and_then(Value::as_str)
            .filter(|text| is_canonical_usd(text))
            .map(str::to_string)
    };
    let [avg_entry, realized_pnl, usdt_balance] = ANSWER_KEYS;
    Some(Answer {
        avg_entry: text(avg_entry)?,
        realized_pnl: text(realized_pnl)?,
        usdt_balance: text(usdt_balance)?,
    })
}

pub(crate) fn solve(request: SolveRequest) -> Result<Body, Failure> {
    Ok(Body::Solved {
        answer: ground_truth(&request.target_asset, &request.events)?,
    })
}

pub(crate) fn verify(request: VerifyRequest) -> Result<Body, Failure> {
    check_candidate(&request.candidate)?;
    let truth = ground_truth(&request.target_asset, &request.events)?;
    let reason = match parse_answer(&request.candidate) {
        None => "schema_invalid",
        Some(answer)
            if answer.avg_entry == truth.avg_entry
                && answer.realized_pnl == truth.realized_pnl
                && answer.usdt_balance == truth.usdt_balance =>
        {
            "exact_match"
        }
        Some(_) => "value_mismatch",
    };
    let verified = reason == "exact_match";
    Ok(Body::VerdictA {
        verified,
        reward: if verified { 1.0 } else { 0.0 },
        reason,
    })
}
