use rust_decimal::Decimal;

use crate::{
    trade_amount, Event, EventType, LedgerError, CASH_ASSET, QUANTITY_DECIMAL_PLACES,
    USD_DECIMAL_PLACES,
};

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

fn has_swap_fields(event: &Event) -> bool {
    event.to_asset.is_some() || event.to_quantity.is_some()
}

fn is_cash_asset(symbol: &str) -> bool {
    symbol.to_uppercase() == CASH_ASSET
}

fn same_symbol(left: &str, right: &str) -> bool {
    left.to_uppercase() == right.to_uppercase()
}

fn has_unsafe_character(symbol: &str) -> bool {
    symbol
        .chars()
        .any(|character| character.is_whitespace() || character.is_control())
}

pub fn validate_draft_fields(event: &Event) -> Result<(), LedgerError> {
    let event_type = event.event_type;
    let has_position_fields =
        event.asset.is_some() || event.quantity.is_some() || event.price_usd.is_some();
    if !event_type.changes_position() && (has_position_fields || has_swap_fields(event)) {
        return Err(invalid_event(
            event.seq,
            &format!(
                "{event_type:?} tidak boleh punya asset, quantity, price_usd, to_asset, atau to_quantity"
            ),
        ));
    }
    if event_type != EventType::Swap && has_swap_fields(event) {
        return Err(invalid_event(
            event.seq,
            "to_asset dan to_quantity hanya untuk SWAP",
        ));
    }
    if event_type == EventType::Swap && event.price_usd.is_some() {
        return Err(LedgerError::SwapPriceNotAllowed { seq: event.seq });
    }
    let fee_counts = matches!(
        event_type,
        EventType::Buy
            | EventType::Sell
            | EventType::FiatBuy
            | EventType::FiatSell
            | EventType::Swap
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

fn validate_swap_rules(event: &Event) -> Result<(), LedgerError> {
    let seq = event.seq;
    let asset = event.asset.as_deref();
    let to_asset = event.to_asset.as_deref();
    if asset.into_iter().chain(to_asset).any(is_cash_asset) {
        return Err(LedgerError::SwapCashAsset { seq });
    }
    if let (Some(asset), Some(to_asset)) = (asset, to_asset) {
        if same_symbol(asset, to_asset) {
            return Err(LedgerError::SwapSameAsset { seq });
        }
    }
    if event.price_usd.is_some() {
        return Err(LedgerError::SwapPriceNotAllowed { seq });
    }
    Ok(())
}

fn validate_swap_fields(event: &Event) -> Result<(), LedgerError> {
    let seq = event.seq;
    for (field_name, symbol) in [
        ("asset", event.asset.as_deref()),
        ("to_asset", event.to_asset.as_deref()),
    ] {
        let symbol = symbol
            .filter(|symbol| !symbol.is_empty())
            .ok_or_else(|| invalid_event(seq, &format!("SWAP wajib punya {field_name}")))?;
        if has_unsafe_character(symbol) {
            return Err(invalid_event(
                seq,
                &format!("{field_name} SWAP memuat spasi atau karakter kontrol"),
            ));
        }
    }
    let quantity = event
        .quantity
        .ok_or_else(|| invalid_event(seq, "quantity wajib ada"))?;
    let to_quantity = event
        .to_quantity
        .ok_or_else(|| invalid_event(seq, "to_quantity wajib ada"))?;
    require_positive(seq, "quantity", quantity, QUANTITY_DECIMAL_PLACES)?;
    require_positive(seq, "to_quantity", to_quantity, QUANTITY_DECIMAL_PLACES)?;
    let fee = event.fee_usd;
    if fee.is_sign_negative() || fee != fee.round_dp(USD_DECIMAL_PLACES) {
        return Err(invalid_event(seq, &format!("fee_usd tidak sah ({fee})")));
    }
    Ok(())
}

pub fn validate_swap_event(event: &Event) -> Result<(), LedgerError> {
    validate_swap_rules(event)?;
    require_positive(
        event.seq,
        "amount_usd",
        event.amount_usd,
        USD_DECIMAL_PLACES,
    )?;
    validate_swap_fields(event)?;
    if event.fee_usd >= event.amount_usd {
        return Err(LedgerError::SwapFeeNotBelowAmount { seq: event.seq });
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
    if event_type != EventType::Swap && has_swap_fields(event) {
        return Err(invalid_event(
            event.seq,
            "to_asset dan to_quantity hanya untuk SWAP",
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

    if event_type == EventType::Swap {
        return validate_swap_event(event);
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
        if trade_amount(quantity, price) != Some(event.amount_usd) {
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
