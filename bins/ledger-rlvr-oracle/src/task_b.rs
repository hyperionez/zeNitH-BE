use std::collections::{BTreeMap, HashSet};

use ledger_app::{validate_fill, ExchangeFill};
use ledger_core::{replay, Event};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::Value;

use crate::protocol::{
    check_candidate, check_events, check_limit, is_canonical_usd, usd_text, Body, Failure,
    MAX_FILLS, MAX_WALLET_BALANCES,
};
use crate::reconciliation::reconcile;
use crate::repair::{fill_fits, repair, same_economics};

const DIAGNOSIS_KEYS: usize = 4;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum FaultType {
    MissingUsdtLeg,
    UnrecordedSellProceeds,
    WrongLossAmount,
    DuplicateEvent,
    MissingFee,
    NoFault,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Diagnosis {
    pub(crate) fault_type: FaultType,
    pub(crate) event_seq: Option<u64>,
    pub(crate) exchange_fill_id: Option<String>,
    pub(crate) delta_usdt: String,
}

impl Diagnosis {
    fn parse(value: &Value) -> Option<Self> {
        let fields = value.as_object()?;
        if fields.len() != DIAGNOSIS_KEYS {
            return None;
        }
        let fault_type = FaultType::deserialize(fields.get("fault_type")?).ok()?;
        let event_seq = match fields.get("event_seq")? {
            Value::Null => None,
            number => Some(number.as_u64().filter(|seq| *seq >= 1)?),
        };
        let exchange_fill_id = match fields.get("exchange_fill_id")? {
            Value::Null => None,
            Value::String(id) if !id.is_empty() => Some(id.clone()),
            _ => return None,
        };
        let delta_usdt = fields
            .get("delta_usdt")?
            .as_str()
            .filter(|text| is_canonical_usd(text))?
            .to_string();
        let (needs_seq, needs_fill) = match fault_type {
            FaultType::MissingUsdtLeg | FaultType::DuplicateEvent | FaultType::MissingFee => {
                (true, true)
            }
            FaultType::UnrecordedSellProceeds => (false, true),
            FaultType::WrongLossAmount => (true, false),
            FaultType::NoFault => (false, false),
        };
        (event_seq.is_some() == needs_seq && exchange_fill_id.is_some() == needs_fill).then_some(
            Self {
                fault_type,
                event_seq,
                exchange_fill_id,
                delta_usdt,
            },
        )
    }
}

impl Diagnosis {
    pub(crate) fn delta(&self) -> Result<Decimal, Failure> {
        self.delta_usdt
            .parse()
            .map_err(|_| Failure::invalid_input("delta_usdt is out of range"))
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct VerifyRequest {
    events: Vec<Event>,
    exchange_fills: Vec<ExchangeFill>,
    wallet_balances: BTreeMap<String, Decimal>,
    expected: Value,
    candidate: Value,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CheckRequest {
    events: Vec<Event>,
    exchange_fills: Vec<ExchangeFill>,
    wallet_balances: BTreeMap<String, Decimal>,
}

fn check_inputs(
    events: &[Event],
    fills: &[ExchangeFill],
    wallet_balances: &BTreeMap<String, Decimal>,
) -> Result<(), Failure> {
    check_events(events)?;
    check_limit(fills.len(), MAX_FILLS, "exchange_fills")?;
    check_limit(
        wallet_balances.len(),
        MAX_WALLET_BALANCES,
        "wallet_balances",
    )?;
    if events.iter().any(|event| event.occurred_at.is_none()) {
        return Err(Failure::invalid_input("every event needs occurred_at"));
    }
    let mut ids = HashSet::new();
    for fill in fills {
        validate_fill(fill).map_err(|error| Failure::invalid_input(&error.to_string()))?;
        if !ids.insert(fill.id.as_str()) {
            return Err(Failure::invalid_input("exchange_fills ids must be unique"));
        }
    }
    Ok(())
}

fn expected_diagnosis(value: &Value) -> Result<Diagnosis, Failure> {
    let expected = Diagnosis::parse(value)
        .ok_or_else(|| Failure::invalid_input("expected is not a valid diagnosis"))?;
    if (expected.fault_type == FaultType::NoFault) != (expected.delta()?.is_zero()) {
        return Err(Failure::invalid_input(
            "expected delta_usdt must be zero exactly when there is no fault",
        ));
    }
    Ok(expected)
}

fn contradicted() -> Failure {
    Failure::invalid_input("expected does not describe this ledger")
}

fn rejected(reason: &'static str, open_findings_after_repair: Option<u32>) -> Body {
    Body::VerdictB {
        verified: false,
        reward: 0.0,
        reason,
        open_findings_after_repair,
    }
}

fn targets_match(events: &[Event], expected: &Diagnosis, candidate: &Diagnosis) -> bool {
    if candidate.exchange_fill_id != expected.exchange_fill_id {
        return false;
    }
    if candidate.event_seq == expected.event_seq {
        return true;
    }
    let event_at = |seq: Option<u64>| events.iter().find(|event| Some(event.seq) == seq);
    expected.fault_type == FaultType::DuplicateEvent
        && event_at(expected.event_seq)
            .zip(event_at(candidate.event_seq))
            .is_some_and(|(left, right)| same_economics(left, right))
}

pub(crate) async fn verify(request: VerifyRequest) -> Result<Body, Failure> {
    check_candidate(&request.candidate)?;
    check_inputs(
        &request.events,
        &request.exchange_fills,
        &request.wallet_balances,
    )?;
    let expected = expected_diagnosis(&request.expected)?;
    let Some(candidate) = Diagnosis::parse(&request.candidate) else {
        return Ok(rejected("schema_invalid", None));
    };
    if candidate.fault_type != expected.fault_type {
        return Ok(rejected("fault_type_mismatch", None));
    }
    if !targets_match(&request.events, &expected, &candidate) {
        return Ok(rejected("target_mismatch", None));
    }
    if candidate.delta_usdt != expected.delta_usdt {
        return Ok(rejected("delta_mismatch", None));
    }
    let Some(repaired) = repair(&request.events, &request.exchange_fills, &candidate) else {
        return Ok(rejected("repair_replay_failed", None));
    };
    let Ok(state) = replay(&repaired) else {
        return Ok(rejected("repair_replay_failed", None));
    };
    let repaired_cash = state.cash;
    let outcome = reconcile(
        repaired,
        state,
        &request.exchange_fills,
        request.wallet_balances,
    )
    .await?;
    if outcome.finding_count > 0 || outcome.wallet_delta_count > 0 {
        return Ok(rejected("repair_not_clean", Some(outcome.finding_count)));
    }
    let recorded = replay(&request.events).map_err(|_| contradicted())?;
    let cash_change = repaired_cash.checked_sub(recorded.cash);
    if cash_change != Some(candidate.delta()?)
        || !fill_fits(&request.events, &request.exchange_fills, &candidate)
    {
        return Err(contradicted());
    }
    Ok(Body::VerdictB {
        verified: true,
        reward: 1.0,
        reason: "verified_repair",
        open_findings_after_repair: Some(0),
    })
}

pub(crate) async fn check_clean(request: CheckRequest) -> Result<Body, Failure> {
    check_inputs(
        &request.events,
        &request.exchange_fills,
        &request.wallet_balances,
    )?;
    let Ok(state) = replay(&request.events) else {
        return Ok(Body::Cleanliness {
            replay_ok: false,
            finding_count: None,
            wallet_delta_count: None,
            usdt_balance: None,
        });
    };
    let usdt_balance = usd_text(state.cash)?;
    let outcome = reconcile(
        request.events,
        state,
        &request.exchange_fills,
        request.wallet_balances,
    )
    .await?;
    Ok(Body::Cleanliness {
        replay_ok: true,
        finding_count: Some(outcome.finding_count),
        wallet_delta_count: Some(outcome.wallet_delta_count),
        usdt_balance: Some(usdt_balance),
    })
}
