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
    Reversal { target_pick: usize },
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
