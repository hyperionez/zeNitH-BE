use ledger_core::{replay, Event, EventType, LedgerState};
use proptest::prelude::*;
use rust_decimal::{Decimal, RoundingStrategy};

const ASSETS: [&str; 3] = ["BTC", "ETH", "SOL"];

#[derive(Debug, Clone)]
enum Operation {
    Deposit { amount_cents: i64 },
    Withdraw { amount_cents: i64 },
    Loss { amount_cents: i64 },
    Profit { amount_cents: i64 },
    Buy(TradeInput),
    Sell(TradeInput),
    FiatBuy(TradeInput),
    FiatSell(TradeInput),
    Airdrop(TradeInput),
    CoinLoss(TradeInput),
    Swap(SwapInput),
    Reversal { target_pick: usize },
}

#[derive(Debug, Clone)]
struct SwapInput {
    from_index: usize,
    to_offset: usize,
    quantity_thousandths: i64,
    to_quantity_thousandths: i64,
    amount_cents: i64,
    fee_cents: i64,
}

#[derive(Debug, Clone)]
struct TradeInput {
    asset_index: usize,
    quantity_thousandths: i64,
    price_millionths: i64,
    fee_cents: i64,
}

fn operation_strategy() -> impl Strategy<Value = Operation> {
    let amount_cents = 1i64..1_000_000;
    let trade_input = (0..ASSETS.len(), 1i64..5_000, 1i64..100_000_000, 0i64..500).prop_map(
        |(asset_index, quantity_thousandths, price_millionths, fee_cents)| TradeInput {
            asset_index,
            quantity_thousandths,
            price_millionths,
            fee_cents,
        },
    );
    let swap_input = (
        0..ASSETS.len(),
        1..ASSETS.len(),
        1i64..5_000,
        1i64..5_000,
        2i64..1_000_000,
        0i64..500,
    )
        .prop_map(
            |(
                from_index,
                to_offset,
                quantity_thousandths,
                to_quantity_thousandths,
                amount_cents,
                fee_cents,
            )| SwapInput {
                from_index,
                to_offset,
                quantity_thousandths,
                to_quantity_thousandths,
                amount_cents,
                fee_cents,
            },
        );
    prop_oneof![
        3 => amount_cents.clone().prop_map(|amount_cents| Operation::Deposit { amount_cents }),
        1 => amount_cents.clone().prop_map(|amount_cents| Operation::Withdraw { amount_cents }),
        1 => amount_cents.clone().prop_map(|amount_cents| Operation::Loss { amount_cents }),
        1 => amount_cents.prop_map(|amount_cents| Operation::Profit { amount_cents }),
        3 => trade_input.clone().prop_map(Operation::Buy),
        2 => trade_input.clone().prop_map(Operation::Sell),
        1 => trade_input.clone().prop_map(Operation::FiatBuy),
        1 => trade_input.clone().prop_map(Operation::FiatSell),
        1 => trade_input.clone().prop_map(Operation::Airdrop),
        1 => trade_input.prop_map(Operation::CoinLoss),
        2 => swap_input.prop_map(Operation::Swap),
        1 => any::<usize>().prop_map(|target_pick| Operation::Reversal { target_pick }),
    ]
}

fn cash_event(seq: u64, event_type: EventType, amount_usd: Decimal) -> Event {
    Event {
        seq,
        event_type,
        asset: None,
        quantity: None,
        price_usd: None,
        amount_usd,
        fee_usd: Decimal::ZERO,
        note: None,
        reverses_seq: None,
        event_id: None,
        occurred_at: None,
        recorded_at: None,
        source: None,
        to_asset: None,
        to_quantity: None,
    }
}

fn trade_event(seq: u64, event_type: EventType, input: &TradeInput) -> Event {
    let quantity = Decimal::new(input.quantity_thousandths, 3);
    let price_usd = Decimal::new(input.price_millionths, 6);
    let amount_usd =
        (quantity * price_usd).round_dp_with_strategy(8, RoundingStrategy::MidpointNearestEven);
    Event {
        asset: Some(ASSETS[input.asset_index].to_string()),
        quantity: Some(quantity),
        price_usd: Some(price_usd),
        fee_usd: Decimal::new(input.fee_cents, 2),
        ..cash_event(seq, event_type, amount_usd)
    }
}

fn to_event(operation: &Operation, seq: u64) -> Event {
    let test_note = Some("catatan uji".to_string());
    let cents_to_usd = |cents: i64| Decimal::new(cents, 2);
    match operation {
        Operation::Deposit { amount_cents } => {
            cash_event(seq, EventType::Deposit, cents_to_usd(*amount_cents))
        }
        Operation::Withdraw { amount_cents } => {
            cash_event(seq, EventType::Withdraw, cents_to_usd(*amount_cents))
        }
        Operation::Loss { amount_cents } => Event {
            note: test_note,
            ..cash_event(seq, EventType::Loss, cents_to_usd(*amount_cents))
        },
        Operation::Profit { amount_cents } => Event {
            note: test_note,
            ..cash_event(seq, EventType::Profit, cents_to_usd(*amount_cents))
        },
        Operation::Buy(input) => trade_event(seq, EventType::Buy, input),
        Operation::Sell(input) => trade_event(seq, EventType::Sell, input),
        Operation::FiatBuy(input) => trade_event(seq, EventType::FiatBuy, input),
        Operation::FiatSell(input) => trade_event(seq, EventType::FiatSell, input),
        Operation::Airdrop(input) => Event {
            note: test_note,
            fee_usd: Decimal::ZERO,
            ..trade_event(seq, EventType::Airdrop, input)
        },
        Operation::CoinLoss(input) => Event {
            note: test_note,
            fee_usd: Decimal::ZERO,
            ..trade_event(seq, EventType::CoinLoss, input)
        },
        Operation::Swap(input) => {
            let to_index = (input.from_index + input.to_offset) % ASSETS.len();
            let fee_cents = input.fee_cents.min(input.amount_cents - 1);
            Event {
                asset: Some(ASSETS[input.from_index].to_string()),
                quantity: Some(Decimal::new(input.quantity_thousandths, 3)),
                fee_usd: cents_to_usd(fee_cents),
                to_asset: Some(ASSETS[to_index].to_string()),
                to_quantity: Some(Decimal::new(input.to_quantity_thousandths, 3)),
                ..cash_event(seq, EventType::Swap, cents_to_usd(input.amount_cents))
            }
        }
        Operation::Reversal { target_pick } => Event {
            note: test_note,
            reverses_seq: Some(*target_pick as u64 % seq + 1),
            ..cash_event(seq, EventType::Reversal, Decimal::ZERO)
        },
    }
}

fn bookkeeping_invariant_holds(state: &LedgerState) -> bool {
    let total_position_cost: Decimal = state.positions.values().map(|position| position.cost).sum();
    state.cash >= Decimal::ZERO
        && state.cash + total_position_cost == state.capital + state.realized_pnl
}

proptest! {
    #[test]
    fn bookkeeping_invariant_always_holds(
        operations in prop::collection::vec(operation_strategy(), 1..40)
    ) {
        let mut accepted_events: Vec<Event> = Vec::new();
        for operation in &operations {
            let next_seq = accepted_events.len() as u64 + 1;
            accepted_events.push(to_event(operation, next_seq));
            match replay(&accepted_events) {
                Ok(state) => prop_assert!(
                    bookkeeping_invariant_holds(&state),
                    "invariant gagal setelah {:?}: {:?}",
                    operation,
                    state
                ),
                Err(_) => {
                    accepted_events.pop();
                }
            }
        }
    }
}

fn accepted_history(operations: &[Operation]) -> Vec<(Event, LedgerState)> {
    let mut accepted: Vec<(Event, LedgerState)> = Vec::new();
    let mut events: Vec<Event> = Vec::new();
    for operation in operations {
        let event = to_event(operation, events.len() as u64 + 1);
        events.push(event.clone());
        match replay(&events) {
            Ok(state) => accepted.push((event, state)),
            Err(_) => {
                events.pop();
            }
        }
    }
    accepted
}

fn accepted_events(operations: &[Operation]) -> Vec<Event> {
    accepted_history(operations)
        .into_iter()
        .map(|(event, _)| event)
        .collect()
}

fn expected_cash_and_capital(events: &[Event]) -> (Decimal, Decimal) {
    let reversed_seqs: Vec<u64> = events
        .iter()
        .filter_map(|event| event.reverses_seq)
        .collect();
    let mut cash = Decimal::ZERO;
    let mut capital = Decimal::ZERO;
    for event in events
        .iter()
        .filter(|event| !reversed_seqs.contains(&event.seq))
    {
        let amount = event.amount_usd;
        let fee = event.fee_usd;
        match event.event_type {
            EventType::Deposit => {
                cash += amount;
                capital += amount;
            }
            EventType::Withdraw => {
                cash -= amount;
                capital -= amount;
            }
            EventType::Profit => cash += amount,
            EventType::Loss => cash -= amount,
            EventType::Buy => cash -= amount + fee,
            EventType::Sell => cash += amount - fee,
            EventType::FiatBuy => capital += amount + fee,
            EventType::FiatSell => capital -= amount - fee,
            EventType::Airdrop | EventType::CoinLoss | EventType::Reversal | EventType::Swap => {}
        }
    }
    (cash, capital)
}

fn without_seq(events: &[Event], removed_seq: u64) -> Vec<Event> {
    let shift = |seq: u64| if seq > removed_seq { seq - 1 } else { seq };
    events
        .iter()
        .filter(|event| event.seq != removed_seq)
        .map(|event| Event {
            seq: shift(event.seq),
            reverses_seq: event.reverses_seq.map(shift),
            ..event.clone()
        })
        .collect()
}

fn reversal_of(seq: u64, target_seq: u64) -> Event {
    Event {
        note: Some("koreksi uji".to_string()),
        reverses_seq: Some(target_seq),
        ..cash_event(seq, EventType::Reversal, Decimal::ZERO)
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    #[test]
    fn cash_and_capital_follow_the_event_sums(
        operations in prop::collection::vec(operation_strategy(), 1..40)
    ) {
        let events = accepted_events(&operations);
        let state = replay(&events);
        prop_assert!(state.is_ok(), "{:?}", state);
        if let Ok(state) = state {
            let (cash, capital) = expected_cash_and_capital(&events);
            prop_assert_eq!(state.cash, cash);
            prop_assert_eq!(state.capital, capital);
        }
    }

    #[test]
    fn positions_never_go_negative(
        operations in prop::collection::vec(operation_strategy(), 1..40)
    ) {
        for (event, state) in accepted_history(&operations) {
            for (asset, position) in &state.positions {
                prop_assert!(
                    position.quantity > Decimal::ZERO && position.cost >= Decimal::ZERO,
                    "{} setelah {:?}: {:?}",
                    asset,
                    event,
                    position
                );
            }
        }
    }

    #[test]
    fn reversal_equals_the_history_without_its_target(
        operations in prop::collection::vec(operation_strategy(), 1..30),
        target_pick in any::<prop::sample::Index>()
    ) {
        let events = accepted_events(&operations);
        let reversed_seqs: Vec<u64> = events
            .iter()
            .filter_map(|event| event.reverses_seq)
            .collect();
        let reversible_seqs: Vec<u64> = events
            .iter()
            .filter(|event| {
                event.event_type != EventType::Reversal && !reversed_seqs.contains(&event.seq)
            })
            .map(|event| event.seq)
            .collect();
        prop_assume!(!reversible_seqs.is_empty());
        let target_seq = *target_pick.get(&reversible_seqs);

        let mut with_reversal = events.clone();
        with_reversal.push(reversal_of(events.len() as u64 + 1, target_seq));
        let reversed = replay(&with_reversal);
        let removed = replay(&without_seq(&events, target_seq));

        prop_assert_eq!(reversed.is_ok(), removed.is_ok(), "{:?} vs {:?}", reversed, removed);
        if let (Ok(reversed_state), Ok(removed_state)) = (reversed, removed) {
            prop_assert_eq!(reversed_state, removed_state);
        }
    }
}
