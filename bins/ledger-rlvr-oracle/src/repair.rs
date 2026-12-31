use std::collections::BTreeMap;

use ledger_app::{ExchangeFill, FillKind, TradeSide};
use ledger_core::{trade_amount, Event, EventType, CASH_ASSET};
use rust_decimal::Decimal;

use crate::task_b::{Diagnosis, FaultType};

pub(crate) fn same_economics(left: &Event, right: &Event) -> bool {
    left.event_type == right.event_type
        && left.asset == right.asset
        && left.quantity == right.quantity
        && left.price_usd == right.price_usd
        && left.amount_usd == right.amount_usd
        && left.fee_usd == right.fee_usd
        && left.occurred_at == right.occurred_at
        && left.to_asset == right.to_asset
        && left.to_quantity == right.to_quantity
}

fn position_of(events: &[Event], seq: Option<u64>) -> Option<usize> {
    events.iter().position(|event| Some(event.seq) == seq)
}

fn renumber(events: &mut [Event]) -> Option<()> {
    let mut renamed = BTreeMap::new();
    for (position, event) in events.iter().enumerate() {
        let new_seq = u64::try_from(position).ok()?.checked_add(1)?;
        if event.seq != 0 {
            renamed.insert(event.seq, new_seq);
        }
    }
    for (position, event) in events.iter_mut().enumerate() {
        event.seq = u64::try_from(position).ok()?.checked_add(1)?;
        if let Some(target) = event.reverses_seq {
            event.reverses_seq = Some(*renamed.get(&target)?);
        }
    }
    Some(())
}

pub(crate) fn fill_fits(events: &[Event], fills: &[ExchangeFill], diagnosis: &Diagnosis) -> bool {
    match diagnosis.fault_type {
        FaultType::NoFault | FaultType::WrongLossAmount | FaultType::UnrecordedSellProceeds => true,
        FaultType::MissingUsdtLeg | FaultType::DuplicateEvent | FaultType::MissingFee => {
            let event = position_of(events, diagnosis.event_seq).and_then(|at| events.get(at));
            let fill = fills
                .iter()
                .find(|fill| Some(&fill.id) == diagnosis.exchange_fill_id.as_ref());
            event.zip(fill).is_some_and(|(event, fill)| {
                let side = match event.event_type {
                    EventType::Buy | EventType::FiatBuy => TradeSide::Buy,
                    EventType::Sell | EventType::FiatSell => TradeSide::Sell,
                    _ => return false,
                };
                fill.kind == FillKind::Trade
                    && fill.side == Some(side)
                    && event.asset.as_ref() == Some(&fill.asset)
                    && event.quantity == Some(fill.quantity)
                    && event.price_usd == fill.price_usd
            })
        }
    }
}

fn sell_from_fill(fill: &ExchangeFill) -> Option<Event> {
    let is_cash_sale = fill.kind == FillKind::Trade
        && fill.side == Some(TradeSide::Sell)
        && fill.quote_asset.as_deref() == Some(CASH_ASSET);
    let fee_is_cash = fill.fee.is_zero() || fill.fee_asset.as_deref() == Some(CASH_ASSET);
    if !is_cash_sale || !fee_is_cash {
        return None;
    }
    let price = fill.price_usd?;
    Some(Event {
        seq: 0,
        event_type: EventType::Sell,
        asset: Some(fill.asset.clone()),
        quantity: Some(fill.quantity),
        price_usd: Some(price),
        amount_usd: trade_amount(fill.quantity, price)?,
        fee_usd: fill.fee,
        note: None,
        reverses_seq: None,
        event_id: None,
        occurred_at: Some(fill.occurred_at),
        recorded_at: None,
        source: None,
        to_asset: None,
        to_quantity: None,
    })
}

pub(crate) fn repair(
    events: &[Event],
    fills: &[ExchangeFill],
    diagnosis: &Diagnosis,
) -> Option<Vec<Event>> {
    let delta: Decimal = diagnosis.delta_usdt.parse().ok()?;
    let mut repaired = events.to_vec();
    match diagnosis.fault_type {
        FaultType::NoFault => {}
        FaultType::MissingUsdtLeg => {
            let position = position_of(events, diagnosis.event_seq)?;
            let event = repaired.get_mut(position)?;
            event.event_type = match event.event_type {
                EventType::FiatBuy => EventType::Buy,
                EventType::FiatSell => EventType::Sell,
                _ => return None,
            };
        }
        FaultType::UnrecordedSellProceeds => {
            let fill = fills
                .iter()
                .find(|fill| Some(&fill.id) == diagnosis.exchange_fill_id.as_ref())?;
            let sale = sell_from_fill(fill)?;
            let position = repaired
                .iter()
                .position(|event| event.occurred_at > sale.occurred_at)
                .unwrap_or(repaired.len());
            repaired.insert(position, sale);
            renumber(&mut repaired)?;
        }
        FaultType::WrongLossAmount => {
            let position = position_of(events, diagnosis.event_seq)?;
            let event = repaired.get_mut(position)?;
            if event.event_type != EventType::Loss {
                return None;
            }
            event.amount_usd = event.amount_usd.checked_sub(delta)?;
        }
        FaultType::DuplicateEvent => {
            let position = position_of(events, diagnosis.event_seq)?;
            repaired.remove(position);
            renumber(&mut repaired)?;
        }
        FaultType::MissingFee => {
            let position = position_of(events, diagnosis.event_seq)?;
            let event = repaired.get_mut(position)?;
            if !matches!(event.event_type, EventType::Buy | EventType::Sell) {
                return None;
            }
            event.fee_usd = Decimal::ZERO.checked_sub(delta)?;
        }
    }
    Some(repaired)
}
