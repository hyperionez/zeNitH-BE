use ledger_core::{replay, Event, EventType};
use proptest::prelude::*;
use rust_decimal::{Decimal, RoundingStrategy};

const EVENT_TYPES: [EventType; 11] = [
    EventType::Buy,
    EventType::Sell,
    EventType::Deposit,
    EventType::Withdraw,
    EventType::Loss,
    EventType::Profit,
    EventType::Reversal,
    EventType::FiatBuy,
    EventType::FiatSell,
    EventType::Airdrop,
    EventType::CoinLoss,
];

fn decimal_strategy() -> impl Strategy<Value = Decimal> {
    prop_oneof![
        6 => any::<i64>().prop_map(|mantissa| Decimal::new(mantissa, 8)),
        2 => (1i64..1_000_000).prop_map(|cents| Decimal::new(cents, 2)),
        1 => Just(Decimal::ZERO),
        1 => Just(Decimal::MAX),
        1 => Just(Decimal::MIN),
        1 => Just(Decimal::new(i64::MAX, 0)),
        1 => Just(Decimal::new(1, 28)),
        1 => (1u32..=28).prop_map(|scale| Decimal::new(-1, scale)),
    ]
}

#[derive(Debug, Clone)]
struct RawEvent {
    event_type: EventType,
    asset: Option<&'static str>,
    quantity: Option<Decimal>,
    price_usd: Option<Decimal>,
    amount_usd: Decimal,
    amount_from_quantity_and_price: bool,
    fee_usd: Decimal,
    note: Option<&'static str>,
    reverses_seq: Option<u64>,
    seq_offset: u64,
}

fn raw_event_strategy() -> impl Strategy<Value = RawEvent> {
    (
        (
            prop::sample::select(EVENT_TYPES.to_vec()),
            prop::option::of(prop::sample::select(vec!["BTC", "ETH", ""])),
            prop::option::of(decimal_strategy()),
            prop::option::of(decimal_strategy()),
            decimal_strategy(),
        ),
        (
            any::<bool>(),
            decimal_strategy(),
            prop::option::of(prop::sample::select(vec!["catatan", "", "  "])),
            prop::option::of(0u64..35),
            prop_oneof![9 => Just(0u64), 1 => 1u64..3],
        ),
    )
        .prop_map(
            |(
                (event_type, asset, quantity, price_usd, amount_usd),
                (amount_from_quantity_and_price, fee_usd, note, reverses_seq, seq_offset),
            )| RawEvent {
                event_type,
                asset,
                quantity,
                price_usd,
                amount_usd,
                amount_from_quantity_and_price,
                fee_usd,
                note,
                reverses_seq,
                seq_offset,
            },
        )
}

fn to_event(raw: &RawEvent, seq: u64) -> Event {
    let consistent_amount = match (raw.quantity, raw.price_usd) {
        (Some(quantity), Some(price_usd)) if raw.amount_from_quantity_and_price => quantity
            .checked_mul(price_usd)
            .map(|amount| amount.round_dp_with_strategy(8, RoundingStrategy::MidpointNearestEven)),
        _ => None,
    };
    Event {
        seq: seq + raw.seq_offset,
        event_type: raw.event_type,
        asset: raw.asset.map(str::to_string),
        quantity: raw.quantity,
        price_usd: raw.price_usd,
        amount_usd: consistent_amount.unwrap_or(raw.amount_usd),
        fee_usd: raw.fee_usd,
        note: raw.note.map(str::to_string),
        reverses_seq: raw.reverses_seq,
        event_id: None,
        occurred_at: None,
        recorded_at: None,
        source: None,
        to_asset: None,
        to_quantity: None,
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn replay_returns_ok_or_err_for_arbitrary_events(
        raw_events in prop::collection::vec(raw_event_strategy(), 0..30)
    ) {
        let events: Vec<Event> = raw_events
            .iter()
            .enumerate()
            .map(|(index, raw)| to_event(raw, index as u64 + 1))
            .collect();
        for prefix_length in 0..=events.len() {
            let _ = replay(&events[..prefix_length]);
        }
    }
}
