//! Validasi bentuk event sebelum dihitung. Aturannya sama dengan `_validate` di oracle Python.

use rust_decimal::Decimal;

use crate::rounding::multiply_usd;
use crate::{Event, EventType, LedgerError, QUANTITY_DECIMAL_PLACES, USD_DECIMAL_PLACES};

fn invalid_event(seq: u64, reason: &str) -> LedgerError {
    LedgerError::InvalidEvent {
        seq,
        reason: reason.to_string(),
    }
}

/// Nilai harus > 0 dan tidak melebihi jumlah desimal yang muat di database.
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

/// Cek satu event terhadap event-event sebelumnya (`earlier_events`).
///
/// REVERSAL hanya boleh membatalkan event yang sudah ada, bukan REVERSAL lain,
/// dan setiap event hanya bisa dibatalkan sekali.
/// Batasan: sasaran REVERSAL dicari secara linear (O(n²) untuk satu replay penuh);
/// ganti dengan peta seq kalau riwayat mencapai puluhan ribu event.
pub(crate) fn validate_event(event: &Event, earlier_events: &[Event]) -> Result<(), LedgerError> {
    let requires_note = matches!(
        event.event_type,
        EventType::Loss | EventType::Profit | EventType::Reversal
    );
    if requires_note && event.note.as_deref().unwrap_or("").trim().is_empty() {
        return Err(invalid_event(
            event.seq,
            "LOSS/PROFIT/REVERSAL wajib punya note",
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
    if matches!(event.event_type, EventType::Buy | EventType::Sell) {
        if event.asset.as_deref().unwrap_or("").is_empty() {
            return Err(invalid_event(event.seq, "BUY/SELL wajib punya asset"));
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
    }
    Ok(())
}
