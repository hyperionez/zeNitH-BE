use rust_decimal::Decimal;

use crate::rounding::multiply_usd;
use crate::{Event, EventType, LedgerError, QUANTITY_DECIMAL_PLACES, USD_DECIMAL_PLACES};

fn invalid_event(seq: u64, reason: &str) -> LedgerError {
    LedgerError::InvalidEvent {
        seq,
        reason: reason.to_string(),
    }
}

fn require_positive(
    seq: u64,
    field_name: &str,
    value: Decimal,
    max_decimal_places: u32,
) -> Result<(), LedgerError> {
    if value <= Decimal::ZERO {
        return Err(invalid_event(
            seq,
            &format!("{field_name} harus positif, bukan {value}"),
        ));
    }
    if value != value.round_dp(max_decimal_places) {
        return Err(invalid_event(
            seq,
            &format!("{field_name} melebihi {max_decimal_places} desimal"),
        ));
    }
    Ok(())
}

pub fn validate_draft_fields(event: &Event) -> Result<(), LedgerError> {
    let event_type = event.event_type;
    let has_position_fields =
        event.asset.is_some() || event.quantity.is_some() || event.price_usd.is_some();
    if !event_type.changes_position() && has_position_fields {
        return Err(invalid_event(
            event.seq,
            &format!("{event_type:?} tidak boleh punya asset, quantity, atau price_usd"),
        ));
    }
    let fee_counts = matches!(
        event_type,
        EventType::Buy | EventType::Sell | EventType::FiatBuy | EventType::FiatSell
    );
    if !fee_counts && !event.fee_usd.is_zero() {
        return Err(invalid_event(
            event.seq,
            &format!("{event_type:?} tidak boleh punya fee_usd"),
        ));
    }
    if event_type == EventType::Reversal && !event.amount_usd.is_zero() {
        return Err(invalid_event(
            event.seq,
            "Reversal wajib punya amount_usd 0",
        ));
    }
    Ok(())
}

pub(crate) fn validate_event(event: &Event, earlier_events: &[Event]) -> Result<(), LedgerError> {
    let event_type = event.event_type;
    if event_type.requires_note() && event.note.as_deref().unwrap_or("").trim().is_empty() {
        return Err(invalid_event(
            event.seq,
            &format!("{event_type:?} wajib punya note"),
        ));
    }
    if (event.event_type == EventType::Reversal) != event.reverses_seq.is_some() {
        return Err(invalid_event(
            event.seq,
            "reverses_seq hanya (dan wajib) untuk REVERSAL",
        ));
    }

    if let Some(target_seq) = event.reverses_seq {
        let target = earlier_events
            .iter()
            .find(|earlier| earlier.seq == target_seq)
            .ok_or(LedgerError::TargetNotFound {
                seq: event.seq,
                reverses_seq: target_seq,
            })?;
        if target.event_type == EventType::Reversal {
            return Err(LedgerError::CannotReverseReversal { seq: event.seq });
        }
        let already_reversed = earlier_events
            .iter()
            .any(|earlier| earlier.reverses_seq == Some(target_seq));
        if already_reversed {
            return Err(LedgerError::AlreadyReversed {
                seq: event.seq,
                reverses_seq: target_seq,
            });
        }
        return Ok(());
    }

    require_positive(
        event.seq,
        "amount_usd",
        event.amount_usd,
        USD_DECIMAL_PLACES,
    )?;
    if event_type.changes_position() {
        if event.asset.as_deref().unwrap_or("").is_empty() {
            return Err(invalid_event(
                event.seq,
                &format!("{event_type:?} wajib punya asset"),
            ));
        }
        let quantity = event
            .quantity
            .ok_or_else(|| invalid_event(event.seq, "quantity wajib ada"))?;
        let price = event
            .price_usd
            .ok_or_else(|| invalid_event(event.seq, "price_usd wajib ada"))?;
        require_positive(event.seq, "quantity", quantity, QUANTITY_DECIMAL_PLACES)?;
        require_positive(event.seq, "price_usd", price, USD_DECIMAL_PLACES)?;

        let fee = event.fee_usd;
        if fee < Decimal::ZERO || fee != fee.round_dp(USD_DECIMAL_PLACES) {
            return Err(invalid_event(
                event.seq,
                &format!("fee_usd tidak sah ({fee})"),
            ));
        }
        if multiply_usd(quantity, price) != Some(event.amount_usd) {
            return Err(invalid_event(
                event.seq,
                "amount_usd tidak sama dengan quantity x price_usd",
            ));
        }
        let is_free_transfer = matches!(event_type, EventType::Airdrop | EventType::CoinLoss);
        if is_free_transfer && !fee.is_zero() {
            return Err(invalid_event(
                event.seq,
                &format!("{event_type:?} tidak boleh punya fee"),
            ));
        }
        if event_type == EventType::FiatSell && fee > event.amount_usd {
            return Err(invalid_event(event.seq, "fee_usd melebihi amount_usd"));
        }
    }
    Ok(())
}
