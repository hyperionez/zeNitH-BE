use chrono::format::ParseErrorKind::Invalid;
use rust_decimal::Decimal;

use crate::rounding::{self, mul_usd};

use crate::{Event, EventType, LedgerError, QTY_PLACES, USD_PLACES};

fn invalid(seq: u64, msg: &str) -> LedgerError{
    LedgerError::InvalidEvent { seq, msg: msg.to_string()}
}

fn positive(seq: u64, name: &str, v: Decimal, places: u32) -> Result<(), LedgerError>{
    if v <= Decimal::ZERO { return Err(invalid(seq, &format!("{name} harus positif, bukan {v}")))};
    if v != v.round_dp(places) {
        return Err(invalid(seq, &format!("{name} harus melebih {places} desimal")));
    }
    Ok(())
}

pub(crate) fn validate(e: &Event, earlier: &[Event]) -> Result<(), LedgerError>{
    if matches!(e.event_type, EventType::Loss | EventType::Profit | EventType::Reversal ) 
    && e.note.as_deref().unwrap_or("").trim().is_empty() {
        return  Err(invalid(e.seq, &format!("LOSS/PROFIT/REVERSAL WAJIB PUNYA NOTE")));
    }

    if matches!(e.event_type, EventType::Reversal) != e.reverses_seq.is_some(){
        return Err(invalid(e.seq, &format!("reverses_seq hanya (dan wajib) untuk REVERSAL")));
    }

    //  if e.type == 'REVERSAL':
    //     target = by_seq.get(e.reverses_seq)
    //     if target is None:
    //         raise LedgerError(f'#{e.seq}: sasaran #{e.reverses_seq} tidak ada sebelum event ini')
    //     if target.type == 'REVERSAL':
    //         raise LedgerError(f'#{e.seq}: REVERSAL tidak bisa di-reverse')
    //     if e.reverses_seq in reversed_seqs:
    //         raise LedgerError(f'#{e.seq}: #{e.reverses_seq} sudah pernah di-reverse')
    //     return
    if let Some(target_seq) = e.reverses_seq{
        let target = earlier
        .iter()
        .find(|t| t.seq == target_seq)
        .ok_or(LedgerError::TargetNotFound { seq: e.seq, reverses_seq: target_seq})?;
        
        if target.event_type.eq(&EventType::Reversal){
            return Err(LedgerError::CannotReverseReversal { seq: e.seq });
        }

        if earlier.iter().any(|t| t.reverses_seq == Some(target_seq)){
            return Err(LedgerError::AlreadyReversed { seq: e.seq, reverses_seq: target_seq });
        }
    }
    // _positive(e, 'amount_usd', USD_PLACES)
    positive(e.seq, &format!("amount_usd"), e.amount_usd, USD_PLACES)?;

    // if e.type in ('BUY', 'SELL'):
    //     if not e.asset:
    //         raise LedgerError(f'#{e.seq}: {e.type} wajib punya asset')
    //     _positive(e, 'quantity', QTY_PLACES)
    //     _positive(e, 'price_usd', USD_PLACES)
    //     if e.fee_usd < 0 or e.fee_usd != round(e.fee_usd, USD_PLACES):
    //         raise LedgerError(f'#{e.seq}: fee_usd tidak sah {e.fee_usd!r}')
    //     if e.amount_usd != usd(Fraction(e.quantity) * Fraction(e.price_usd)):
    //         raise LedgerError(f'#{e.seq}: amount_usd tidak sama dengan qty x harga')

    if matches!(e.event_type, EventType::Buy | EventType::Loss){
        if e.asset.as_deref().unwrap_or("").is_empty(){
            return Err(invalid(e.seq, &format!("BUY/SELL wajib punya asset")));
        }
        let qty = e.quantity.ok_or_else(|| invalid(e.seq, &format!("quantity wajib ada")))?;
        let price = e.price_usd.ok_or_else(|| invalid(e.seq, &format!("price_usd wajib ada")))?;
        positive(e.seq, &format!("quantity"), qty, QTY_PLACES)?;
        positive(e.seq, &format!("price_usd"), price, USD_PLACES)?;
        if e.fee_usd < Decimal::ZERO || e.fee_usd != e.fee_usd.round_dp(USD_PLACES){
            return Err(LedgerError::NegativeCash { seq: e.seq, cash: e.fee_usd });
        }
        if mul_usd(qty, price) != Some(e.amount_usd){ return Err(invalid(e.seq, &format!("amount_usd tidak sama dengan qty harga")))};
    }

    Ok(())
}