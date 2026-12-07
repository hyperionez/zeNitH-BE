use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::atomic::{AtomicU8, Ordering};

use chrono::{DateTime, Duration, NaiveDate, TimeZone, Utc};
use ledger_app::{
    allocation_drift, covered_daily_returns, record_event, reverse_event, risk_report,
    update_settings, valuation, AllocationDrift, AnalyticsReturns, AppError, Clock, DailyCloses,
    EventDraft, ExcludedAsset, ExclusionReason, HourlyClose, InMemoryLedgerStore,
    InMemoryPriceStore, InMemorySettingsStore, LedgerStore, PriceStore, RiskWindow, SaltSource,
    Settings, Undefined, STALE_AFTER_HOURS,
};
use ledger_core::{Event, EventType};
use ledger_hash::Hash;
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;

struct FixedClock(DateTime<Utc>);

impl Clock for FixedClock {
    fn now(&self) -> DateTime<Utc> {
        self.0
    }
}

#[derive(Default)]
struct CounterSalt(AtomicU8);

impl SaltSource for CounterSalt {
    fn next_salt(&self) -> Result<Hash, AppError> {
        Ok([self.0.fetch_add(1, Ordering::SeqCst).wrapping_add(1); 32])
    }
}

fn decimal(text: &str) -> Decimal {
    Decimal::from_str(text).unwrap_or_else(|error| panic!("{error:?}"))
}

fn day(day_of_month: u32) -> NaiveDate {
    NaiveDate::from_ymd_opt(2026, 6, day_of_month).unwrap_or_else(|| panic!("nilai kosong"))
}

fn at(day_of_month: u32, hour: u32, minute: u32, second: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 6, day_of_month, hour, minute, second)
        .single()
        .unwrap_or_else(|| panic!("nilai kosong"))
}

fn noon(day_of_month: u32) -> DateTime<Utc> {
    at(day_of_month, 12, 0, 0)
}

fn valuation_clock() -> FixedClock {
    FixedClock(at(28, 0, 0, 0))
}

fn cash(event_type: EventType, amount: &str, occurred_at: DateTime<Utc>) -> EventDraft {
    EventDraft {
        event_type,
        asset: None,
        quantity: None,
        price_usd: None,
        amount_usd: decimal(amount),
        fee_usd: Decimal::ZERO,
        note: matches!(event_type, EventType::Profit | EventType::Loss)
            .then(|| "catatan uji".to_string()),
        reverses_seq: None,
        occurred_at,
        source: "manual".to_string(),
        to_asset: None,
        to_quantity: None,
    }
}

fn trade(
    event_type: EventType,
    asset: &str,
    quantity: &str,
    price: &str,
    fee: &str,
    occurred_at: DateTime<Utc>,
) -> EventDraft {
    let quantity = decimal(quantity);
    let price = decimal(price);
    EventDraft {
        event_type,
        asset: Some(asset.to_string()),
        quantity: Some(quantity),
        price_usd: Some(price),
        amount_usd: quantity * price,
        fee_usd: decimal(fee),
        note: matches!(event_type, EventType::Airdrop | EventType::CoinLoss)
            .then(|| "catatan uji".to_string()),
        reverses_seq: None,
        occurred_at,
        source: "manual".to_string(),
        to_asset: None,
        to_quantity: None,
    }
}

async fn ledger_with(drafts: Vec<EventDraft>) -> InMemoryLedgerStore {
    let store = InMemoryLedgerStore::default();
    let clock = FixedClock(at(28, 0, 0, 0));
    let salt = CounterSalt::default();
    for draft in drafts {
        record_event(&store, &clock, &salt, draft)
            .await
            .unwrap_or_else(|error| panic!("{error:?}"));
    }
    store
}

async fn events_of(store: &InMemoryLedgerStore) -> Vec<Event> {
    store
        .load_all()
        .await
        .unwrap_or_else(|error| panic!("{error:?}"))
        .into_iter()
        .map(|stored| stored.event)
        .collect()
}

fn closes(entries: &[(&str, &[(u32, &str)])]) -> DailyCloses {
    entries
        .iter()
        .map(|(asset, daily)| {
            (
                (*asset).to_string(),
                daily
                    .iter()
                    .map(|(day_of_month, close)| (day(*day_of_month), decimal(close)))
                    .collect(),
            )
        })
        .collect()
}

#[tokio::test]
async fn deposits_are_flows_and_price_moves_are_returns() {
    let store = ledger_with(vec![
        cash(EventType::Deposit, "1000", noon(1)),
        trade(EventType::Buy, "AAA", "10", "50", "0", noon(1)),
        cash(EventType::Deposit, "200", noon(3)),
    ])
    .await;
    let daily = closes(&[("AAA", &[(1, "50"), (2, "55"), (3, "60")])]);

    let series = covered_daily_returns(&events_of(&store).await, &daily, day(3)).unwrap();

    assert_eq!(series.len(), 3);
    assert_eq!(series[0].daily_return, Err(Undefined::FirstDay));
    assert_eq!(series[0].value, Ok(decimal("1000")));
    assert_eq!(series[0].flow, Ok(decimal("1000")));
    assert_eq!(series[1].daily_return, Ok(decimal("0.05")));
    assert_eq!(series[2].flow, Ok(decimal("200")));
    assert_eq!(series[2].value, Ok(decimal("1300")));
    assert_eq!(
        series[2].daily_return,
        Ok(decimal("1100") / decimal("1050") - Decimal::ONE)
    );
}

#[tokio::test]
async fn profit_loss_airdrop_and_coin_loss_are_performance_not_flows() {
    let store = ledger_with(vec![
        cash(EventType::Deposit, "1000", noon(1)),
        cash(EventType::Profit, "10", noon(2)),
        cash(EventType::Loss, "30", noon(3)),
        trade(EventType::Airdrop, "AAA", "2", "5", "0", noon(4)),
        trade(EventType::CoinLoss, "AAA", "1", "5", "0", noon(5)),
    ])
    .await;
    let daily = closes(&[("AAA", &[(4, "5"), (5, "5")])]);

    let series = covered_daily_returns(&events_of(&store).await, &daily, day(5)).unwrap();

    for daily_return in &series[1..] {
        assert_eq!(daily_return.flow, Ok(Decimal::ZERO), "{}", daily_return.day);
    }
    assert_eq!(series[1].daily_return, Ok(decimal("0.01")));
    assert_eq!(
        series[2].daily_return,
        Ok(decimal("980") / decimal("1010") - Decimal::ONE)
    );
    assert_eq!(
        series[3].daily_return,
        Ok(decimal("990") / decimal("980") - Decimal::ONE)
    );
    assert_eq!(
        series[4].daily_return,
        Ok(decimal("985") / decimal("990") - Decimal::ONE)
    );
}

#[tokio::test]
async fn withdraw_fiat_buy_and_fiat_sell_are_external_flows() {
    let store = ledger_with(vec![
        cash(EventType::Deposit, "1000", noon(1)),
        cash(EventType::Withdraw, "100", noon(2)),
        trade(EventType::FiatBuy, "AAA", "2", "60", "1", noon(3)),
        trade(EventType::FiatSell, "AAA", "1", "70", "2", noon(4)),
    ])
    .await;
    let daily = closes(&[("AAA", &[(3, "60"), (4, "70")])]);

    let series = covered_daily_returns(&events_of(&store).await, &daily, day(4)).unwrap();

    assert_eq!(series[1].flow, Ok(decimal("-100")));
    assert_eq!(series[1].daily_return, Ok(Decimal::ZERO));
    assert_eq!(series[2].flow, Ok(decimal("121")));
    assert_eq!(
        series[2].daily_return,
        Ok(decimal("899") / decimal("900") - Decimal::ONE)
    );
    assert_eq!(series[3].flow, Ok(decimal("-68")));
    assert_eq!(
        series[3].daily_return,
        Ok(decimal("1038") / decimal("1020") - Decimal::ONE)
    );
}

#[tokio::test]
async fn zero_prior_value_and_empty_history_are_undefined() {
    let store = ledger_with(vec![
        cash(EventType::Deposit, "100", noon(1)),
        cash(EventType::Withdraw, "100", noon(2)),
        cash(EventType::Deposit, "50", noon(3)),
    ])
    .await;

    let series =
        covered_daily_returns(&events_of(&store).await, &DailyCloses::new(), day(4)).unwrap();

    assert_eq!(series[1].daily_return, Ok(Decimal::ZERO));
    assert_eq!(series[2].daily_return, Err(Undefined::ZeroPriorValue));
    assert_eq!(series[3].daily_return, Ok(Decimal::ZERO));
    assert!(covered_daily_returns(&[], &DailyCloses::new(), day(4))
        .unwrap()
        .is_empty());
    assert!(covered_daily_returns(
        &events_of(&store).await,
        &DailyCloses::new(),
        day(1) - Duration::days(1)
    )
    .unwrap()
    .is_empty());
}

#[tokio::test]
async fn days_split_at_utc_midnight() {
    let store = ledger_with(vec![
        cash(EventType::Deposit, "100", noon(1)),
        cash(EventType::Deposit, "10", at(2, 23, 59, 59)),
        cash(EventType::Deposit, "20", at(4, 0, 0, 0)),
    ])
    .await;

    let series =
        covered_daily_returns(&events_of(&store).await, &DailyCloses::new(), day(4)).unwrap();

    let flows: Vec<_> = series.iter().map(|daily| daily.flow.clone()).collect();
    assert_eq!(
        flows,
        vec![
            Ok(decimal("100")),
            Ok(decimal("10")),
            Ok(Decimal::ZERO),
            Ok(decimal("20"))
        ]
    );
}

#[tokio::test]
async fn reversed_events_never_happened_on_any_day() {
    let store = ledger_with(vec![
        cash(EventType::Deposit, "1000", noon(1)),
        trade(EventType::Buy, "AAA", "10", "50", "0", noon(1)),
    ])
    .await;
    reverse_event(
        &store,
        &FixedClock(at(28, 0, 0, 0)),
        &CounterSalt::default(),
        2,
        "salah input".to_string(),
        noon(3),
        "manual".to_string(),
    )
    .await
    .unwrap();

    let series =
        covered_daily_returns(&events_of(&store).await, &DailyCloses::new(), day(3)).unwrap();

    assert!(series
        .iter()
        .all(|daily| daily.value == Ok(decimal("1000"))));
    assert_eq!(series[1].daily_return, Ok(Decimal::ZERO));
}

#[tokio::test]
async fn backdated_events_that_break_replay_make_days_undefined() {
    let store = ledger_with(vec![
        cash(EventType::Deposit, "1000", noon(3)),
        trade(EventType::Buy, "AAA", "1", "10", "0", noon(1)),
    ])
    .await;

    let series = covered_daily_returns(
        &events_of(&store).await,
        &closes(&[("AAA", &[(1, "10"), (2, "10"), (3, "10")])]),
        day(3),
    )
    .unwrap();

    assert!(matches!(series[0].value, Err(Undefined::ReplayFailed(_))));
    assert!(matches!(
        series[1].daily_return,
        Err(Undefined::ReplayFailed(_))
    ));
    assert_eq!(series[2].daily_return, Err(Undefined::PriorDayUndefined));
    assert_eq!(series[2].value, Ok(decimal("1000")));
}

async fn seed_daily(
    prices: &InMemoryPriceStore,
    asset: &str,
    first: NaiveDate,
    values: &[Decimal],
) {
    let closes: Vec<HourlyClose> = values
        .iter()
        .enumerate()
        .map(|(offset, close)| HourlyClose {
            hour_start: ledger_app::daily_close_hour(
                first
                    + Duration::days(
                        i64::try_from(offset).unwrap_or_else(|error| panic!("{error:?}")),
                    ),
            ),
            close: *close,
        })
        .collect();
    prices
        .insert_closes(asset, "binance", &closes)
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
}

fn price_index(today: NaiveDate, first_price_day: NaiveDate) -> usize {
    usize::try_from((today - first_price_day).num_days())
        .unwrap_or_else(|error| panic!("{error:?}"))
}

fn wave(count: usize, base: i64, step: i64) -> Vec<Decimal> {
    (0..count)
        .map(|index| {
            let index = i64::try_from(index).unwrap_or_else(|error| panic!("{error:?}"));
            Decimal::from(base + (index % 5) * step - (index % 3) * step / 2)
        })
        .collect()
}

#[tokio::test]
async fn valuation_weights_drift_and_unrealized_pnl() {
    let ledger = ledger_with(vec![
        cash(EventType::Deposit, "1000", noon(1)),
        trade(EventType::Buy, "AAA", "3", "100", "1", noon(1)),
        trade(EventType::Buy, "BBB", "0.5", "200", "0", noon(1)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    prices
        .insert_closes(
            "AAA",
            "binance",
            &[
                HourlyClose {
                    hour_start: at(2, 5, 0, 0),
                    close: decimal("90"),
                },
                HourlyClose {
                    hour_start: at(2, 6, 0, 0),
                    close: decimal("133.333333333"),
                },
            ],
        )
        .await
        .unwrap();
    prices
        .insert_closes(
            "BBB",
            "coingecko",
            &[HourlyClose {
                hour_start: at(2, 6, 0, 0),
                close: decimal("200"),
            }],
        )
        .await
        .unwrap();

    let valued = valuation(&ledger, &prices, &valuation_clock())
        .await
        .unwrap();

    assert_eq!(valued.cash, decimal("599"));
    let order: Vec<&str> = valued
        .holdings
        .iter()
        .map(|holding| holding.asset.as_str())
        .collect();
    assert_eq!(
        order,
        vec!["AAA", "BBB"],
        "holdings urut turun menurut bobot"
    );
    let aaa = &valued.holdings[0];
    assert_eq!(aaa.priced_at, Some(at(2, 6, 0, 0)));
    assert!(aaa.stale);
    assert_eq!(aaa.value, Some(decimal("400.00000000")));
    assert_eq!(aaa.unrealized_pnl, Some(decimal("100")));
    assert_eq!(valued.total_value, Some(decimal("1099")));
    assert!(!valued.is_partial);
    assert_eq!(aaa.weight, Some(decimal("400.00000000") / decimal("1099")));
    assert_eq!(valued.cash_weight, Some(decimal("599") / decimal("1099")));
    let weight_sum = valued.cash_weight.unwrap()
        + valued
            .holdings
            .iter()
            .map(|holding| holding.weight.unwrap())
            .sum::<Decimal>();
    assert!((weight_sum - Decimal::ONE).abs() < decimal("0.000000000001"));

    let targets: BTreeMap<String, Decimal> = [
        ("AAA".to_string(), decimal("0.5")),
        ("CCC".to_string(), decimal("0.1")),
        ("USDT".to_string(), decimal("0.4")),
    ]
    .into_iter()
    .collect();
    let drift = allocation_drift(&valued, &targets);
    let by_asset: BTreeMap<_, _> = drift.iter().map(|row| (row.asset.as_str(), row)).collect();
    assert_eq!(
        by_asset["AAA"].drift,
        Some(valued.holdings[0].weight.unwrap() - decimal("0.5"))
    );
    assert_eq!(by_asset["BBB"].target_weight, None);
    assert_eq!(by_asset["BBB"].drift, None);
    assert_eq!(by_asset["CCC"].current_weight, Some(Decimal::ZERO));
    assert_eq!(by_asset["CCC"].drift, Some(decimal("-0.1")));
    assert_eq!(by_asset["USDT"].current_weight, valued.cash_weight);
}

#[tokio::test]
async fn holdings_turn_stale_only_after_more_than_a_day_without_a_close() {
    let ledger = ledger_with(vec![
        cash(EventType::Deposit, "1000", noon(1)),
        trade(EventType::FiatBuy, "USDT", "50", "1", "0", noon(1)),
        trade(EventType::Buy, "AAA", "2", "10", "0", noon(1)),
        trade(EventType::Buy, "ZZZ", "1", "10", "0", noon(1)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    let priced_at = at(5, 7, 0, 0);
    prices
        .insert_closes(
            "AAA",
            "binance",
            &[HourlyClose {
                hour_start: priced_at,
                close: decimal("12"),
            }],
        )
        .await
        .unwrap();
    let stale_flags = |now: DateTime<Utc>| {
        let ledger = &ledger;
        let prices = &prices;
        async move {
            valuation(ledger, prices, &FixedClock(now))
                .await
                .unwrap()
                .holdings
                .into_iter()
                .map(|holding| (holding.asset, holding.stale))
                .collect::<BTreeMap<String, bool>>()
        }
    };

    for now in [
        priced_at,
        priced_at + Duration::hours(23),
        priced_at + Duration::hours(STALE_AFTER_HOURS),
    ] {
        assert!(stale_flags(now).await.values().all(|stale| !stale), "{now}");
    }
    for now in [
        priced_at + Duration::hours(STALE_AFTER_HOURS) + Duration::seconds(1),
        priced_at + Duration::days(400),
    ] {
        let flags = stale_flags(now).await;
        assert!(flags["AAA"], "{now}");
        assert!(!flags["USDT"], "{now}");
        assert!(!flags["ZZZ"], "{now}");
    }
}

#[tokio::test]
async fn unpriced_holdings_make_a_partial_valuation_weighted_by_the_priced_part() {
    let ledger = ledger_with(vec![
        cash(EventType::Deposit, "1000", noon(1)),
        trade(EventType::FiatBuy, "USDT", "50", "1", "0", noon(1)),
        trade(EventType::Buy, "AAA", "2", "100", "0", noon(1)),
        trade(EventType::Buy, "ZZZ", "1", "10", "0", noon(1)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    prices
        .insert_closes(
            "AAA",
            "binance",
            &[HourlyClose {
                hour_start: at(27, 23, 0, 0),
                close: decimal("120"),
            }],
        )
        .await
        .unwrap();

    let valued = valuation(&ledger, &prices, &valuation_clock())
        .await
        .unwrap();

    assert!(valued.is_partial);
    assert_eq!(valued.unpriced_assets, vec!["ZZZ".to_string()]);
    assert_eq!(valued.total_value, None);
    assert_eq!(valued.cash, decimal("790"));
    assert_eq!(valued.priced_value, decimal("1080"));
    let weight_of = |asset: &str| {
        valued
            .holdings
            .iter()
            .find(|holding| holding.asset == asset)
            .unwrap()
            .weight
    };
    assert_eq!(valued.cash_weight, Some(decimal("790") / decimal("1080")));
    assert_eq!(weight_of("AAA"), Some(decimal("240") / decimal("1080")));
    assert_eq!(weight_of("USDT"), Some(decimal("50") / decimal("1080")));
    assert_eq!(weight_of("ZZZ"), None);
    let weight_sum = valued.cash_weight.unwrap()
        + valued
            .holdings
            .iter()
            .filter_map(|holding| holding.weight)
            .sum::<Decimal>();
    assert!((weight_sum - Decimal::ONE).abs() < decimal("0.000000000001"));
    let usdt = valued
        .holdings
        .iter()
        .find(|holding| holding.asset == "USDT")
        .unwrap();
    assert_eq!(usdt.price, Some(Decimal::ONE));
    assert_eq!(usdt.value, Some(decimal("50")));

    let targets: BTreeMap<String, Decimal> = [
        ("AAA".to_string(), decimal("0.3")),
        ("CCC".to_string(), decimal("0.2")),
        ("ZZZ".to_string(), decimal("0.1")),
        ("USDT".to_string(), decimal("0.4")),
    ]
    .into_iter()
    .collect();
    let drift = allocation_drift(&valued, &targets);
    assert!(drift.iter().all(|row| row.drift.is_none()), "{drift:?}");
    let by_asset: BTreeMap<_, _> = drift.iter().map(|row| (row.asset.as_str(), row)).collect();
    assert_eq!(by_asset["AAA"].current_weight, weight_of("AAA"));
    assert_eq!(by_asset["CCC"].current_weight, Some(Decimal::ZERO));
    assert_eq!(by_asset["CCC"].target_weight, Some(decimal("0.2")));
    assert_eq!(by_asset["ZZZ"].current_weight, None);
    let usdt_row = by_asset["USDT"].current_weight.unwrap();
    assert!((usdt_row - decimal("840") / decimal("1080")).abs() < decimal("0.000000000001"));

    let empty = valuation(&InMemoryLedgerStore::default(), &prices, &valuation_clock())
        .await
        .unwrap();
    assert!(!empty.is_partial);
    assert_eq!(empty.total_value, Some(Decimal::ZERO));
    assert_eq!(empty.cash_weight, None);
}

#[tokio::test]
async fn a_partial_valuation_with_nothing_priced_above_zero_has_no_weights() {
    let ledger = ledger_with(vec![
        cash(EventType::Deposit, "20", noon(1)),
        trade(EventType::Buy, "AAA", "1", "10", "0", noon(1)),
        trade(EventType::Buy, "ZZZ", "1", "10", "0", noon(1)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    prices
        .insert_closes(
            "AAA",
            "binance",
            &[HourlyClose {
                hour_start: at(27, 23, 0, 0),
                close: Decimal::ZERO,
            }],
        )
        .await
        .unwrap();

    let valued = valuation(&ledger, &prices, &valuation_clock())
        .await
        .unwrap();

    assert!(valued.is_partial);
    assert_eq!(valued.cash, Decimal::ZERO);
    assert_eq!(valued.priced_value, Decimal::ZERO);
    assert_eq!(valued.total_value, None);
    assert_eq!(valued.cash_weight, None);
    assert!(valued
        .holdings
        .iter()
        .all(|holding| holding.weight.is_none()));
    let targets: BTreeMap<String, Decimal> = [
        ("AAA".to_string(), decimal("0.5")),
        ("CCC".to_string(), decimal("0.5")),
    ]
    .into_iter()
    .collect();
    assert!(allocation_drift(&valued, &targets)
        .iter()
        .all(|row| row.current_weight.is_none() && row.drift.is_none()));
}

#[tokio::test]
async fn an_unpriced_holding_is_excluded_forward_and_held_at_cost_historically() {
    let ledger = ledger_with(vec![
        cash(EventType::Deposit, "1000", noon(1)),
        trade(EventType::Buy, "AAA", "4", "100", "0", noon(1)),
        trade(EventType::Buy, "ZZZ", "1", "10", "0", noon(1)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    let first_price_day = day(1) - Duration::days(40);
    seed_daily(&prices, "AAA", first_price_day, &wave(49, 100, 4)).await;
    seed_daily(&prices, "BTC", first_price_day, &wave(49, 50_000, 900)).await;
    let clock = FixedClock(at(10, 15, 0, 0));

    let valued = valuation(&ledger, &prices, &clock).await.unwrap();
    assert!(valued.is_partial);
    assert!(valued.cash_weight.is_some());

    let report = risk_report(
        &ledger,
        &prices,
        &InMemorySettingsStore::default(),
        &clock,
        RiskWindow::ThirtyDays,
    )
    .await
    .unwrap();

    let forward = report.forward.as_ref().unwrap();
    assert_eq!(
        forward.excluded_assets,
        vec![ExcludedAsset {
            asset: "ZZZ".to_string(),
            reason: ExclusionReason::Unpriced,
        }]
    );
    let names: Vec<&str> = forward
        .assets
        .iter()
        .map(|asset| asset.asset.as_str())
        .collect();
    assert_eq!(names, vec!["USDT", "AAA"]);
    let aaa_value = valued
        .holdings
        .iter()
        .find(|holding| holding.asset == "AAA")
        .and_then(|holding| holding.value)
        .unwrap();
    assert_eq!(
        forward.assets[1].weight,
        aaa_value / (decimal("590") + aaa_value)
    );
    assert_eq!(forward.metrics.days, 30);
    let historical = &report.historical;
    let last = historical.daily_returns.last().unwrap();
    assert!(last.value.is_ok());
    assert_eq!(last.held_at_cost, vec!["ZZZ".to_string()]);
    assert_eq!(historical.partial_days, 8);
    assert_eq!(historical.metrics.as_ref().unwrap().days, 8);
}

async fn young_listing_prices() -> InMemoryPriceStore {
    let prices = InMemoryPriceStore::default();
    let first_price_day = day(9) - Duration::days(400);
    seed_daily(&prices, "AAA", first_price_day, &wave(401, 100, 4)).await;
    seed_daily(&prices, "BTC", first_price_day, &wave(401, 50_000, 900)).await;
    seed_daily(
        &prices,
        "NEW",
        day(9) - Duration::days(39),
        &wave(40, 20, 1),
    )
    .await;
    prices
}

fn kept_weights(valued: &ledger_app::Valuation, assets: &[&str]) -> Vec<Decimal> {
    let cash_weight = valued
        .cash_weight
        .unwrap_or_else(|| panic!("bobot kas kosong"));
    let held: Vec<Decimal> = assets
        .iter()
        .map(|asset| {
            valued
                .holdings
                .iter()
                .find(|holding| holding.asset == *asset)
                .and_then(|holding| holding.weight)
                .unwrap_or_else(|| panic!("bobot {asset} kosong"))
        })
        .collect();
    let total = held.iter().fold(cash_weight, |sum, weight| sum + weight);
    [cash_weight]
        .into_iter()
        .chain(held)
        .map(|weight| weight / total)
        .collect()
}

fn assert_weights_close(forward: &ledger_app::ForwardRisk, expected: &[Decimal]) {
    let actual: Vec<Decimal> = forward.assets.iter().map(|asset| asset.weight).collect();
    assert_eq!(actual.len(), expected.len());
    for (actual, expected) in actual.iter().zip(expected) {
        assert!((*actual - *expected).abs() < decimal("0.000000000000000001"));
    }
    let sum: Decimal = actual.iter().sum();
    assert!((sum - Decimal::ONE).abs() < decimal("0.000000000000000001"));
}

#[tokio::test]
async fn a_young_listing_is_excluded_forward_with_its_days_of_history() {
    let ledger = ledger_with(vec![
        cash(EventType::Deposit, "1000", noon(1)),
        trade(EventType::Buy, "AAA", "4", "100", "0", noon(1)),
        trade(EventType::Buy, "NEW", "10", "20", "0", noon(1)),
    ])
    .await;
    let prices = young_listing_prices().await;
    let clock = FixedClock(at(10, 15, 0, 0));
    let valued = valuation(&ledger, &prices, &clock).await.unwrap();
    assert!(!valued.is_partial);

    for (window, days) in [(RiskWindow::NinetyDays, 90), (RiskWindow::OneYear, 365)] {
        let report = risk_report(
            &ledger,
            &prices,
            &InMemorySettingsStore::default(),
            &clock,
            window,
        )
        .await
        .unwrap();

        let forward = report.forward.as_ref().unwrap();
        assert_eq!(
            forward.excluded_assets,
            vec![ExcludedAsset {
                asset: "NEW".to_string(),
                reason: ExclusionReason::ShortHistory { days: 40 },
            }],
            "{window:?}"
        );
        let names: Vec<&str> = forward
            .assets
            .iter()
            .map(|asset| asset.asset.as_str())
            .collect();
        assert_eq!(names, vec!["USDT", "AAA"], "{window:?}");
        assert_weights_close(forward, &kept_weights(&valued, &["AAA"]));
        assert_eq!(forward.metrics.days, days);
        assert!(forward.benchmark.is_ok());
    }

    let thirty = risk_report(
        &ledger,
        &prices,
        &InMemorySettingsStore::default(),
        &clock,
        RiskWindow::ThirtyDays,
    )
    .await
    .unwrap();
    let thirty = thirty.forward.as_ref().unwrap();
    assert!(thirty.excluded_assets.is_empty());
    let names: Vec<&str> = thirty
        .assets
        .iter()
        .map(|asset| asset.asset.as_str())
        .collect();
    assert_eq!(names, vec!["USDT", "AAA", "NEW"]);
}

#[tokio::test]
async fn unpriced_and_short_history_assets_are_both_listed_and_the_rest_is_renormalized() {
    let ledger = ledger_with(vec![
        cash(EventType::Deposit, "1000", noon(1)),
        trade(EventType::Buy, "AAA", "4", "100", "0", noon(1)),
        trade(EventType::Buy, "NEW", "10", "20", "0", noon(1)),
        trade(EventType::Buy, "ZZZ", "1", "10", "0", noon(1)),
    ])
    .await;
    let prices = young_listing_prices().await;
    let clock = FixedClock(at(10, 15, 0, 0));
    let valued = valuation(&ledger, &prices, &clock).await.unwrap();
    assert!(valued.is_partial);

    let report = risk_report(
        &ledger,
        &prices,
        &InMemorySettingsStore::default(),
        &clock,
        RiskWindow::NinetyDays,
    )
    .await
    .unwrap();

    let forward = report.forward.as_ref().unwrap();
    assert_eq!(
        forward.excluded_assets,
        vec![
            ExcludedAsset {
                asset: "ZZZ".to_string(),
                reason: ExclusionReason::Unpriced,
            },
            ExcludedAsset {
                asset: "NEW".to_string(),
                reason: ExclusionReason::ShortHistory { days: 40 },
            },
        ]
    );
    assert_weights_close(forward, &kept_weights(&valued, &["AAA"]));
    assert_eq!(forward.metrics.days, 90);
    let expected = kept_weights(&valued, &["AAA"]);
    let largest = expected.iter().max().copied().unwrap();
    assert!((forward.largest_weight.unwrap() - largest.to_f64().unwrap()).abs() < 1e-12);

    let nothing_left = ledger_with(vec![
        cash(EventType::Deposit, "210", noon(1)),
        trade(EventType::Buy, "NEW", "10", "20", "0", noon(1)),
        trade(EventType::Buy, "ZZZ", "1", "10", "0", noon(1)),
    ])
    .await;
    let empty = risk_report(
        &nothing_left,
        &prices,
        &InMemorySettingsStore::default(),
        &clock,
        RiskWindow::NinetyDays,
    )
    .await
    .unwrap();
    assert_eq!(empty.forward, Err(Undefined::EmptyPortfolio));
}

#[tokio::test]
async fn risk_report_combines_forward_and_historical_views() {
    let ledger = ledger_with(vec![
        cash(EventType::Deposit, "1000", noon(1)),
        trade(EventType::Buy, "AAA", "4", "100", "0", noon(1)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    let first_price_day = day(1) - Duration::days(40);
    let aaa = wave(49, 100, 4);
    let btc = wave(49, 50_000, 900);
    seed_daily(&prices, "AAA", first_price_day, &aaa).await;
    seed_daily(&prices, "BTC", first_price_day, &btc).await;
    let settings = InMemorySettingsStore::default();
    let clock = FixedClock(at(10, 15, 0, 0));

    let report = risk_report(&ledger, &prices, &settings, &clock, RiskWindow::ThirtyDays)
        .await
        .unwrap();

    assert_eq!(report.through_day, day(9));
    assert_eq!(report.benchmark_asset, "BTC");
    let historical = &report.historical;
    assert_eq!(historical.daily_returns.len(), 9);
    let metrics = historical.metrics.as_ref().unwrap();
    assert_eq!(metrics.days, 8);
    assert_eq!(historical.equity_curve.len(), 9);
    assert_eq!(historical.equity_curve[0].day, day(1));
    assert!((historical.equity_curve[0].equity - 1.0).abs() < 1e-12);
    assert_eq!(historical.equity_curve[1].day, day(2));
    assert!((historical.equity_curve[1].equity - 1000.0 / 992.0).abs() < 1e-12);
    assert_eq!(historical.equity_curve[8].day, day(9));
    assert!((historical.equity_curve[8].equity - 1048.0 / 992.0).abs() < 1e-12);
    assert!(historical.benchmark.is_ok());

    let forward = report.forward.as_ref().unwrap();
    assert_eq!(forward.first_day, day(9) - Duration::days(29));
    assert_eq!(forward.metrics.days, 30);
    let weights: Vec<&str> = forward
        .assets
        .iter()
        .map(|asset| asset.asset.as_str())
        .collect();
    assert_eq!(
        weights,
        vec!["USDT", "AAA"],
        "baris kas USDT selalu pertama"
    );
    assert_eq!(aaa[price_index(day(1), first_price_day)], decimal("98"));
    assert_eq!(aaa[price_index(day(2), first_price_day)], decimal("100"));
    assert_eq!(aaa[price_index(day(9), first_price_day)], decimal("112"));
    assert_eq!(forward.assets[0].weight, decimal("600") / decimal("1048"));
    assert_eq!(forward.assets[1].weight, decimal("448") / decimal("1048"));
    let aaa_weight = forward.assets[1].weight;
    let may_28 = NaiveDate::from_ymd_opt(2026, 5, 28).unwrap();
    assert_eq!(aaa[price_index(may_28, first_price_day) - 1], decimal("96"));
    assert_eq!(aaa[price_index(may_28, first_price_day)], decimal("104"));
    let cash_return = 0.0;
    let may_28_return = 448.0 / 1048.0 * (104.0 / 96.0 - 1.0) + 600.0 / 1048.0 * cash_return;
    assert!((forward.metrics.best_day.unwrap() - may_28_return).abs() < 1e-15);
    let worst_return = 448.0 / 1048.0 * (96.0 / 114.0 - 1.0);
    assert!((forward.metrics.worst_day.unwrap() - worst_return).abs() < 1e-15);
    let aaa_index = |day: NaiveDate| usize::try_from((day - first_price_day).num_days()).unwrap();
    let manual: Vec<f64> = (0..30)
        .map(|offset| {
            let today = forward.first_day + Duration::days(offset);
            let ratio = aaa[aaa_index(today)] / aaa[aaa_index(today) - 1] - Decimal::ONE;
            rust_decimal::prelude::ToPrimitive::to_f64(&ratio).unwrap()
                * rust_decimal::prelude::ToPrimitive::to_f64(&aaa_weight).unwrap()
        })
        .collect();
    assert!((forward.metrics.total_return - analytics::total_return(&manual)).abs() < 1e-12);
    assert_eq!(
        forward.metrics.annualized_volatility,
        analytics::annualized_volatility(&manual)
    );
    assert!(forward.benchmark.is_ok());
    assert_eq!(forward.assets[0].risk_contribution, Some(0.0));
}

#[tokio::test]
async fn risk_free_rate_and_benchmark_come_from_settings() {
    let ledger = ledger_with(vec![
        cash(EventType::Deposit, "1000", noon(1)),
        trade(EventType::Buy, "AAA", "4", "100", "0", noon(1)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    let first_price_day = day(1) - Duration::days(40);
    seed_daily(&prices, "AAA", first_price_day, &wave(50, 100, 4)).await;
    seed_daily(&prices, "BTC", first_price_day, &wave(50, 50_000, 900)).await;
    let settings = InMemorySettingsStore::default();
    let clock = FixedClock(at(10, 15, 0, 0));
    let zero_rate = risk_report(&ledger, &prices, &settings, &clock, RiskWindow::ThirtyDays)
        .await
        .unwrap();

    update_settings(
        &settings,
        &Settings {
            risk_free_rate: decimal("0.05"),
            benchmark_asset: "ETH".to_string(),
            ..Settings::default()
        },
    )
    .await
    .unwrap();
    let edited = risk_report(&ledger, &prices, &settings, &clock, RiskWindow::ThirtyDays)
        .await
        .unwrap();

    assert_eq!(edited.risk_free_rate, decimal("0.05"));
    let zero_forward = zero_rate.forward.as_ref().unwrap();
    let edited_forward = edited.forward.as_ref().unwrap();
    assert!(edited_forward.metrics.sharpe_ratio < zero_forward.metrics.sharpe_ratio);
    assert!(matches!(
        &edited_forward.benchmark,
        Err(Undefined::MissingPrice { asset, .. }) if asset == "ETH"
    ));
}

#[tokio::test]
async fn a_missing_daily_close_is_carried_historically_and_excludes_the_asset_forward() {
    let ledger = ledger_with(vec![
        cash(EventType::Deposit, "1000", noon(1)),
        trade(EventType::Buy, "AAA", "4", "100", "0", noon(1)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    let mut aaa = wave(9, 100, 4);
    aaa.remove(4);
    seed_daily(&prices, "AAA", day(1), &aaa[..4]).await;
    seed_daily(&prices, "AAA", day(6), &aaa[4..]).await;
    seed_daily(&prices, "BTC", day(1), &wave(9, 50_000, 900)).await;
    prices
        .insert_closes(
            "AAA",
            "binance",
            &[HourlyClose {
                hour_start: at(5, 22, 0, 0),
                close: decimal("100"),
            }],
        )
        .await
        .unwrap();
    let settings = InMemorySettingsStore::default();
    let clock = FixedClock(at(10, 1, 0, 0));

    let report = risk_report(
        &ledger,
        &prices,
        &settings,
        &clock,
        RiskWindow::SinceInception,
    )
    .await
    .unwrap();

    let carried = &report.historical.daily_returns[4];
    assert_eq!(carried.day, day(5));
    assert_eq!(carried.daily_return, Ok(Decimal::ZERO));
    assert_eq!(
        carried
            .carried_prices
            .iter()
            .map(|price| (price.asset.as_str(), price.close_day, price.age_days))
            .collect::<Vec<_>>(),
        vec![("AAA", day(4), 1)]
    );
    assert_eq!(report.historical.partial_days, 1);
    assert_eq!(report.historical.metrics.as_ref().unwrap().days, 8);
    assert_eq!(report.historical.equity_curve.len(), 9);
    let forward = report.forward.as_ref().unwrap();
    assert_eq!(
        forward.excluded_assets,
        vec![ExcludedAsset {
            asset: "AAA".to_string(),
            reason: ExclusionReason::ShortHistory { days: 8 },
        }]
    );
    assert_eq!(forward.assets.len(), 1);
    assert_eq!(forward.assets[0].asset, "USDT");
    assert_eq!(forward.assets[0].weight, Decimal::ONE);
    assert_eq!(forward.metrics.total_return, 0.0);

    let recent = risk_report(&ledger, &prices, &settings, &clock, RiskWindow::ThirtyDays)
        .await
        .unwrap();
    assert_eq!(recent.historical, report.historical);
}

#[tokio::test]
async fn empty_ledger_reports_no_history_and_empty_portfolio() {
    let report = risk_report(
        &InMemoryLedgerStore::default(),
        &InMemoryPriceStore::default(),
        &InMemorySettingsStore::default(),
        &FixedClock(at(10, 1, 0, 0)),
        RiskWindow::NinetyDays,
    )
    .await
    .unwrap();

    assert!(report.historical.daily_returns.is_empty());
    assert_eq!(report.historical.metrics, Err(Undefined::NoHistory));
    assert_eq!(report.forward, Err(Undefined::EmptyPortfolio));
}

#[tokio::test]
async fn a_held_usdt_position_merges_into_the_single_cash_row() {
    let ledger = ledger_with(vec![
        cash(EventType::Deposit, "1000", noon(1)),
        trade(EventType::FiatBuy, "USDT", "200", "1", "0", noon(1)),
        trade(EventType::Buy, "AAA", "4", "100", "0", noon(1)),
        trade(EventType::Buy, "ZZZ", "1", "10", "0", noon(1)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    let first_price_day = day(1) - Duration::days(40);
    seed_daily(&prices, "AAA", first_price_day, &wave(49, 100, 4)).await;
    seed_daily(&prices, "ZZZ", first_price_day, &[decimal("10"); 49]).await;
    seed_daily(&prices, "BTC", first_price_day, &wave(49, 50_000, 900)).await;

    let report = risk_report(
        &ledger,
        &prices,
        &InMemorySettingsStore::default(),
        &FixedClock(at(10, 15, 0, 0)),
        RiskWindow::ThirtyDays,
    )
    .await
    .unwrap();

    let forward = report.forward.as_ref().unwrap();
    let names: Vec<&str> = forward
        .assets
        .iter()
        .map(|asset| asset.asset.as_str())
        .collect();
    assert_eq!(names, vec!["USDT", "AAA", "ZZZ"]);
    assert_eq!(
        forward.assets[0].weight,
        decimal("590") / decimal("1248") + decimal("200") / decimal("1248")
    );
    assert_eq!(forward.assets[1].weight, decimal("448") / decimal("1248"));
    assert_eq!(forward.assets[2].weight, decimal("10") / decimal("1248"));
    let herfindahl =
        (790.0_f64.powi(2) + 448.0_f64.powi(2) + 10.0_f64.powi(2)) / 1248.0_f64.powi(2);
    assert!((forward.herfindahl_index.unwrap() - herfindahl).abs() < 1e-12);
    assert!((forward.effective_position_count.unwrap() - 1.0 / herfindahl).abs() < 1e-9);
    assert!((forward.largest_weight.unwrap() - 790.0 / 1248.0).abs() < 1e-12);
    assert_eq!(forward.assets[0].risk_contribution, Some(0.0));
    assert_eq!(forward.assets[2].risk_contribution, Some(0.0));
}

#[tokio::test]
async fn partial_sells_keep_the_average_cost_and_a_full_sell_removes_the_holding() {
    let partial = vec![
        cash(EventType::Deposit, "2000", noon(1)),
        trade(EventType::Buy, "AAA", "10", "100", "1", noon(1)),
        trade(EventType::Sell, "AAA", "4", "150", "2", noon(2)),
    ];
    let prices = InMemoryPriceStore::default();
    prices
        .insert_closes(
            "AAA",
            "binance",
            &[HourlyClose {
                hour_start: at(3, 0, 0, 0),
                close: decimal("120"),
            }],
        )
        .await
        .unwrap();

    let valued = valuation(
        &ledger_with(partial.clone()).await,
        &prices,
        &valuation_clock(),
    )
    .await
    .unwrap();

    assert_eq!(valued.cash, decimal("1597"));
    assert_eq!(valued.holdings.len(), 1);
    let aaa = &valued.holdings[0];
    assert_eq!(aaa.asset, "AAA");
    assert_eq!(aaa.quantity, decimal("6"));
    assert_eq!(aaa.cost, decimal("600"));
    assert_eq!(aaa.value, Some(decimal("720")));
    assert_eq!(aaa.unrealized_pnl, Some(decimal("120")));
    assert_eq!(valued.total_value, Some(decimal("2317")));

    let mut closed = partial;
    closed.push(trade(EventType::Sell, "AAA", "6", "110", "0", noon(3)));
    let valued = valuation(&ledger_with(closed).await, &prices, &valuation_clock())
        .await
        .unwrap();

    assert!(valued.holdings.is_empty());
    assert!(valued.unpriced_assets.is_empty());
    assert_eq!(valued.cash, decimal("2257"));
    assert_eq!(valued.total_value, Some(decimal("2257")));
    assert_eq!(valued.cash_weight, Some(Decimal::ONE));
}

#[tokio::test]
async fn targets_summing_below_one_leave_untargeted_assets_without_a_target() {
    let ledger = ledger_with(vec![
        cash(EventType::Deposit, "1000", noon(1)),
        trade(EventType::Buy, "AAA", "4", "100", "0", noon(1)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    prices
        .insert_closes(
            "AAA",
            "binance",
            &[HourlyClose {
                hour_start: at(2, 0, 0, 0),
                close: decimal("150"),
            }],
        )
        .await
        .unwrap();
    let valued = valuation(&ledger, &prices, &valuation_clock())
        .await
        .unwrap();
    let targets: BTreeMap<String, Decimal> =
        [("AAA".to_string(), decimal("0.3"))].into_iter().collect();

    assert_eq!(
        allocation_drift(&valued, &targets),
        vec![
            AllocationDrift {
                asset: "AAA".to_string(),
                current_weight: Some(decimal("0.5")),
                target_weight: Some(decimal("0.3")),
                drift: Some(decimal("0.2")),
            },
            AllocationDrift {
                asset: "USDT".to_string(),
                current_weight: Some(decimal("0.5")),
                target_weight: None,
                drift: None,
            },
        ]
    );
}

#[test]
fn decimal_returns_cross_into_f64_within_one_part_in_ten_to_the_fifteen() {
    let texts = [
        "0.0123456789012345678901234567",
        "-0.1578947368421052631578947368",
        "0.0000000000000000000000000001",
        "3.25",
    ];
    let returns: Vec<Decimal> = texts.iter().map(|text| decimal(text)).collect();

    let converted = AnalyticsReturns::from_decimal_returns(&returns).unwrap();

    for (text, float) in texts.iter().zip(converted.as_slice()) {
        let reference: f64 = text.parse().unwrap();
        assert!(
            ((float - reference) / reference).abs() < 1e-15,
            "{text}: {float} vs {reference}"
        );
    }
    let extremes = AnalyticsReturns::from_decimal_returns(&[Decimal::MAX, Decimal::MIN]).unwrap();
    assert!(extremes.as_slice().iter().all(|value| value.is_finite()));
}

async fn three_day_ledger_and_prices() -> (InMemoryLedgerStore, InMemoryPriceStore) {
    let ledger = ledger_with(vec![
        cash(EventType::Deposit, "1000", noon(1)),
        trade(EventType::Buy, "AAA", "10", "100", "0", noon(1)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    seed_daily(
        &prices,
        "AAA",
        day(1),
        &[
            decimal("100"),
            decimal("110"),
            decimal("99"),
            decimal("108.9"),
        ],
    )
    .await;
    (ledger, prices)
}

#[tokio::test]
async fn through_day_is_the_previous_utc_day_from_midnight_to_the_last_millisecond() {
    let (ledger, prices) = three_day_ledger_and_prices().await;
    let settings = InMemorySettingsStore::default();
    let midnight = at(5, 0, 0, 0);
    let last_millisecond = at(5, 23, 59, 59) + Duration::milliseconds(999);

    let at_midnight = risk_report(
        &ledger,
        &prices,
        &settings,
        &FixedClock(midnight),
        RiskWindow::ThirtyDays,
    )
    .await
    .unwrap();
    let at_last_millisecond = risk_report(
        &ledger,
        &prices,
        &settings,
        &FixedClock(last_millisecond),
        RiskWindow::ThirtyDays,
    )
    .await
    .unwrap();

    assert_eq!(at_midnight.through_day, day(4));
    assert_eq!(at_last_millisecond.through_day, day(4));
    assert_eq!(
        at_midnight
            .historical
            .daily_returns
            .last()
            .map(|daily| daily.day),
        Some(day(4))
    );
    assert_eq!(at_midnight, at_last_millisecond);
}

#[tokio::test]
async fn windows_cross_a_month_boundary_without_gaps() {
    let ledger = ledger_with(vec![cash(EventType::Deposit, "1000", noon(1))]).await;
    let prices = InMemoryPriceStore::default();
    let settings = InMemorySettingsStore::default();
    let july_first = NaiveDate::from_ymd_opt(2026, 7, 1).unwrap();
    let july_first_midnight = Utc.with_ymd_and_hms(2026, 7, 1, 0, 0, 0).single().unwrap();

    let june_end = risk_report(
        &ledger,
        &prices,
        &settings,
        &FixedClock(july_first_midnight),
        RiskWindow::ThirtyDays,
    )
    .await
    .unwrap();
    let crossing = risk_report(
        &ledger,
        &prices,
        &settings,
        &FixedClock(july_first_midnight + Duration::hours(36)),
        RiskWindow::ThirtyDays,
    )
    .await
    .unwrap();

    assert_eq!(june_end.through_day, day(30));
    assert_eq!(june_end.forward.as_ref().unwrap().first_day, day(1));
    assert_eq!(crossing.through_day, july_first);
    assert_eq!(crossing.forward.as_ref().unwrap().first_day, day(2));
    let days: Vec<NaiveDate> = crossing
        .historical
        .daily_returns
        .iter()
        .map(|daily| daily.day)
        .collect();
    let expected: Vec<NaiveDate> = (0..31)
        .map(|offset| day(1) + Duration::days(offset))
        .collect();
    assert_eq!(days, expected);
    assert_eq!(days[29], day(30));
    assert_eq!(days[30], july_first);
    assert_eq!(crossing.historical.metrics.as_ref().unwrap().days, 30);
}

#[tokio::test]
async fn sharpe_uses_an_annual_risk_free_rate_divided_into_daily_steps() {
    let (ledger, prices) = three_day_ledger_and_prices().await;
    let settings = InMemorySettingsStore::default();
    update_settings(
        &settings,
        &Settings {
            risk_free_rate: decimal("0.0365"),
            ..Settings::default()
        },
    )
    .await
    .unwrap();

    let report = risk_report(
        &ledger,
        &prices,
        &settings,
        &FixedClock(at(5, 0, 0, 0)),
        RiskWindow::ThirtyDays,
    )
    .await
    .unwrap();

    let returns: Vec<_> = report
        .historical
        .daily_returns
        .iter()
        .map(|daily| daily.daily_return.clone())
        .collect();
    assert_eq!(
        returns,
        vec![
            Err(Undefined::FirstDay),
            Ok(decimal("0.1")),
            Ok(decimal("-0.1")),
            Ok(decimal("0.1"))
        ]
    );
    let mean = 1.0 / 30.0;
    let sample_deviation = (1.0_f64 / 75.0).sqrt();
    let daily_risk_free = 0.0365 / 365.0;
    let expected = (mean - daily_risk_free) / sample_deviation * 365.0_f64.sqrt();
    let sharpe = report
        .historical
        .metrics
        .as_ref()
        .unwrap()
        .sharpe_ratio
        .unwrap();
    assert!(
        ((sharpe - expected) / expected).abs() < 1e-12,
        "{sharpe} vs {expected}"
    );
}

async fn dust_ledger(extra: Vec<EventDraft>) -> (InMemoryLedgerStore, InMemoryPriceStore) {
    let mut drafts = vec![
        cash(EventType::Deposit, "1000", noon(1)),
        trade(EventType::Buy, "CCC", "2", "50", "0", noon(1)),
        trade(EventType::Buy, "AAA", "1", "100", "0", noon(1)),
        trade(EventType::Buy, "DST", "1", "0.5", "0", noon(1)),
        trade(EventType::Buy, "ONE", "1", "1", "0", noon(1)),
        trade(EventType::Buy, "BBB", "1", "100", "0", noon(1)),
    ];
    drafts.extend(extra);
    let prices = InMemoryPriceStore::default();
    for (asset, close) in [
        ("AAA", "300"),
        ("BBB", "100"),
        ("CCC", "50"),
        ("DST", "0.99999999"),
        ("ONE", "1"),
    ] {
        prices
            .insert_closes(
                asset,
                "binance",
                &[HourlyClose {
                    hour_start: at(27, 23, 0, 0),
                    close: decimal(close),
                }],
            )
            .await
            .unwrap_or_else(|error| panic!("{error:?}"));
    }
    (ledger_with(drafts).await, prices)
}

fn listed_assets(valued: &ledger_app::Valuation) -> Vec<&str> {
    valued
        .holdings
        .iter()
        .map(|holding| holding.asset.as_str())
        .collect()
}

#[tokio::test]
async fn dust_holdings_leave_the_list_but_still_count_in_the_totals() {
    let (ledger, prices) = dust_ledger(Vec::new()).await;

    let valued = valuation(&ledger, &prices, &valuation_clock())
        .await
        .unwrap();

    assert_eq!(ledger_app::DUST_VALUE_USD, Decimal::ONE);
    assert_eq!(listed_assets(&valued), vec!["AAA", "BBB", "CCC", "ONE"]);
    assert_eq!(valued.cash, decimal("698.5"));
    let total = decimal("698.5")
        + decimal("300")
        + decimal("100")
        + decimal("100")
        + decimal("0.99999999")
        + decimal("1");
    assert_eq!(valued.priced_value, total);
    assert_eq!(valued.total_value, Some(total));
    assert!(!valued.is_partial);
    assert_eq!(valued.cash_weight, Some(decimal("698.5") / total));
    assert_eq!(valued.holdings[0].weight, Some(decimal("300") / total));
    let one = valued.holdings.last().unwrap();
    assert_eq!(one.value, Some(Decimal::ONE));
    assert_eq!(one.weight, Some(Decimal::ONE / total));
    let listed_weight = valued.cash_weight.unwrap()
        + valued
            .holdings
            .iter()
            .map(|holding| holding.weight.unwrap())
            .sum::<Decimal>();
    assert!(
        (Decimal::ONE - listed_weight - decimal("0.99999999") / total).abs() < decimal("1e-20")
    );
    assert_eq!(valued.dust_count, 1);
    assert_eq!(valued.dust_value, decimal("0.99999999"));
    assert_eq!(
        valued.cash + listed_value(&valued) + valued.dust_value,
        valued.total_value.unwrap()
    );
}

fn listed_value(valued: &ledger_app::Valuation) -> Decimal {
    valued
        .holdings
        .iter()
        .filter_map(|holding| holding.value)
        .sum()
}

#[tokio::test]
async fn dust_count_and_value_reconcile_a_partial_valuation() {
    let (ledger, prices) = dust_ledger(vec![
        trade(EventType::Buy, "DS2", "3", "0.1", "0", noon(1)),
        trade(EventType::Buy, "ZZZ", "1", "1", "0", noon(1)),
    ])
    .await;
    prices
        .insert_closes(
            "DS2",
            "binance",
            &[HourlyClose {
                hour_start: at(27, 23, 0, 0),
                close: decimal("0.123456789"),
            }],
        )
        .await
        .unwrap();

    let valued = valuation(&ledger, &prices, &valuation_clock())
        .await
        .unwrap();

    assert!(valued.is_partial);
    assert_eq!(valued.total_value, None);
    assert_eq!(valued.dust_count, 2);
    assert_eq!(
        valued.dust_value,
        decimal("0.99999999") + decimal("0.37037037")
    );
    assert_eq!(
        valued.cash + listed_value(&valued) + valued.dust_value,
        valued.priced_value
    );
    assert!(listed_assets(&valued).contains(&"ZZZ"));
}

#[tokio::test]
async fn holdings_sort_by_weight_then_symbol_with_unpriced_assets_last() {
    let (ledger, prices) = dust_ledger(vec![
        trade(EventType::Buy, "ZZZ", "0.00000001", "1", "0", noon(1)),
        trade(EventType::Buy, "YYY", "5", "1", "0", noon(1)),
        trade(EventType::FiatBuy, "USDT", "100", "1", "0", noon(1)),
    ])
    .await;

    let valued = valuation(&ledger, &prices, &valuation_clock())
        .await
        .unwrap();

    assert_eq!(
        listed_assets(&valued),
        vec!["AAA", "BBB", "CCC", "USDT", "ONE", "YYY", "ZZZ"]
    );
    assert_eq!(
        valued.unpriced_assets,
        vec!["YYY".to_string(), "ZZZ".to_string()]
    );
    let zzz = valued.holdings.last().unwrap();
    assert_eq!(zzz.quantity, decimal("0.00000001"));
    assert_eq!(zzz.value, None);
    assert_eq!(zzz.weight, None);
    assert_eq!(valued.holdings[1].weight, valued.holdings[2].weight);
    assert_eq!(valued.holdings[2].weight, valued.holdings[3].weight);
}

#[tokio::test]
async fn dust_assets_only_show_in_drift_when_they_are_targets() {
    let (ledger, prices) = dust_ledger(Vec::new()).await;
    let valued = valuation(&ledger, &prices, &valuation_clock())
        .await
        .unwrap();

    let untargeted = allocation_drift(&valued, &BTreeMap::new());
    assert!(
        untargeted.iter().all(|row| row.asset != "DST"),
        "{untargeted:?}"
    );

    let targets: BTreeMap<String, Decimal> = [
        ("AAA".to_string(), decimal("0.3")),
        ("DST".to_string(), decimal("0.1")),
    ]
    .into_iter()
    .collect();
    let drift = allocation_drift(&valued, &targets);
    let dust_row = drift.iter().find(|row| row.asset == "DST").unwrap();
    assert_eq!(
        dust_row,
        &AllocationDrift {
            asset: "DST".to_string(),
            current_weight: Some(Decimal::ZERO),
            target_weight: Some(decimal("0.1")),
            drift: Some(decimal("-0.1")),
        }
    );
}

#[tokio::test]
async fn thirty_one_closes_cover_a_thirty_day_window_and_thirty_do_not() {
    let ledger = ledger_with(vec![
        cash(EventType::Deposit, "1000", noon(1)),
        trade(EventType::Buy, "AAA", "4", "100", "0", noon(1)),
        trade(EventType::Buy, "NEW", "10", "20", "0", noon(1)),
    ])
    .await;
    let clock = FixedClock(at(10, 15, 0, 0));
    for (closes, expected) in [
        (31_usize, Vec::new()),
        (
            30,
            vec![ExcludedAsset {
                asset: "NEW".to_string(),
                reason: ExclusionReason::ShortHistory { days: 30 },
            }],
        ),
    ] {
        let prices = InMemoryPriceStore::default();
        let first_price_day = day(9) - Duration::days(400);
        seed_daily(&prices, "AAA", first_price_day, &wave(401, 100, 4)).await;
        seed_daily(&prices, "BTC", first_price_day, &wave(401, 50_000, 900)).await;
        let first_new_day = day(9) - Duration::days(i64::try_from(closes).unwrap_or(0) - 1);
        seed_daily(&prices, "NEW", first_new_day, &wave(closes, 20, 1)).await;

        let report = risk_report(
            &ledger,
            &prices,
            &InMemorySettingsStore::default(),
            &clock,
            RiskWindow::ThirtyDays,
        )
        .await
        .unwrap();

        let forward = report.forward.as_ref().unwrap();
        assert_eq!(forward.excluded_assets, expected, "{closes}");
        assert_eq!(
            forward.assets.iter().any(|asset| asset.asset == "NEW"),
            expected.is_empty(),
            "{closes}"
        );
    }
}

#[tokio::test]
async fn risk_report_loads_prices_for_asset_acquired_only_via_swap() {
    let swap_into_swp = EventDraft {
        event_type: EventType::Swap,
        asset: Some("AAA".to_string()),
        quantity: Some(decimal("5")),
        price_usd: None,
        amount_usd: decimal("500"),
        fee_usd: Decimal::ZERO,
        note: None,
        reverses_seq: None,
        occurred_at: noon(2),
        source: "manual".to_string(),
        to_asset: Some("SWP".to_string()),
        to_quantity: Some(decimal("10")),
    };
    let ledger = ledger_with(vec![
        cash(EventType::Deposit, "1000", noon(1)),
        trade(EventType::Buy, "AAA", "5", "100", "0", noon(1)),
        swap_into_swp,
    ])
    .await;
    let clock = FixedClock(at(10, 15, 0, 0));
    let prices = InMemoryPriceStore::default();
    let first_price_day = day(9) - Duration::days(400);
    seed_daily(&prices, "AAA", first_price_day, &wave(401, 100, 4)).await;
    seed_daily(&prices, "SWP", first_price_day, &wave(401, 50, 3)).await;
    seed_daily(&prices, "BTC", first_price_day, &wave(401, 50_000, 900)).await;

    let report = risk_report(
        &ledger,
        &prices,
        &InMemorySettingsStore::default(),
        &clock,
        RiskWindow::ThirtyDays,
    )
    .await
    .unwrap();

    let forward = report.forward.as_ref().unwrap();
    assert!(forward.excluded_assets.is_empty(), "{forward:?}");
    assert!(forward.assets.iter().any(|asset| asset.asset == "SWP"));
    assert!(forward.assets.iter().all(|asset| asset.asset != "AAA"));
    assert_eq!(report.historical.partial_days, 0);
    assert!(
        report.historical.metrics.is_ok(),
        "{:?}",
        report.historical.metrics
    );
}
