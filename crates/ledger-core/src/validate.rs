use rust_decimal::Decimal;

use crate::rounding::mul_usd;

use crate::{Event, EventType, LedgerError};

fn invalid(seq: u64, msg: &str) -> LedgerError{
    LedgerError::InvalidEvent { seq, msg: msg.to_string()}
}

fn positive(seq: u64, name: &str, v: Decimal, places: u32) -> Result<(), LedgerError>{
    if v.is_sign_negative() { return Err(invalid(seq, &format!("{name} harus positif, bukan {v}")))};
    if v != 
}

pub(crate) fn validate(e: &Event, earlier: &[Event]) -> Result<(), LedgerError>{
    if e.event_type == EventType.Loss
    Ok(())
}