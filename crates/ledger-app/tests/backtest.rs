use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::atomic::{AtomicU8, Ordering};

use chrono::{DateTime, Datelike, Duration, NaiveDate, TimeZone, Utc};
use ledger_app::{
    allocation_backtest, daily_close_hour, record_event, AllocationBacktest, AppError,
    BacktestPoint, BacktestWindow, Clock, EventDraft, HourlyClose, InMemoryLedgerStore,
    InMemoryPriceStore, PriceStore, SaltSource, BACKTEST_INDEX_DECIMAL_PLACES,
    MAX_TARGET_ALLOCATION_ENTRIES,
};
use ledger_core::EventType;
use ledger_hash::Hash;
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

fn june(day_of_month: u32) -> NaiveDate {
    NaiveDate::from_ymd_opt(2026, 6, day_of_month).unwrap_or_else(|| panic!("nilai kosong"))
}

fn noon_of(day: NaiveDate) -> DateTime<Utc> {
    Utc.from_utc_datetime(
        &day.and_hms_opt(12, 0, 0)
            .unwrap_or_else(|| panic!("nilai kosong")),
    )
}

fn clock() -> FixedClock {
    FixedClock(noon_of(june(28)))
}

fn through_day() -> NaiveDate {
    june(27)
}

fn window_start(window: BacktestWindow) -> NaiveDate {
    through_day() - Duration::days(window.days() - 1)
}

fn tail(backtest: &AllocationBacktest, days: usize) -> &[BacktestPoint] {
    &backtest.points[tail_start(backtest, days)..]
}

fn tail_start(backtest: &AllocationBacktest, days: usize) -> usize {
    backtest.points.len() - days
}

fn targets(entries: &[(&str, &str)]) -> BTreeMap<String, Decimal> {
    entries
        .iter()
        .map(|(asset, weight)| ((*asset).to_string(), decimal(weight)))
        .collect()
}

fn cash_event(event_type: EventType, amount: &str, day: NaiveDate) -> EventDraft {
    EventDraft {
        event_type,
        asset: None,
        quantity: None,
        price_usd: None,
        amount_usd: decimal(amount),
        fee_usd: Decimal::ZERO,
        note: None,
        reverses_seq: None,
        occurred_at: noon_of(day),
        source: "manual".to_string(),
        to_asset: None,
        to_quantity: None,
    }
}

fn deposit(amount: &str, day: NaiveDate) -> EventDraft {
    cash_event(EventType::Deposit, amount, day)
}

fn withdraw(amount: &str, day: NaiveDate) -> EventDraft {
    cash_event(EventType::Withdraw, amount, day)
}

fn trade(
    event_type: EventType,
    asset: &str,
    quantity: &str,
    price: &str,
    day: NaiveDate,
) -> EventDraft {
    EventDraft {
        event_type,
        asset: Some(asset.to_string()),
        quantity: Some(decimal(quantity)),
        price_usd: Some(decimal(price)),
        amount_usd: decimal(quantity) * decimal(price),
        ..deposit("0", day)
    }
}

fn buy(asset: &str, quantity: &str, price: &str, day: NaiveDate) -> EventDraft {
    trade(EventType::Buy, asset, quantity, price, day)
}

async fn ledger_with(drafts: Vec<EventDraft>) -> InMemoryLedgerStore {
    let store = InMemoryLedgerStore::default();
    let salt = CounterSalt::default();
    for draft in drafts {
        record_event(&store, &clock(), &salt, draft)
            .await
            .unwrap_or_else(|error| panic!("{error:?}"));
    }
    store
}

async fn seed_with(
    prices: &InMemoryPriceStore,
    asset: &str,
    close_on: impl Fn(NaiveDate) -> Option<Decimal>,
) {
    let closes: Vec<HourlyClose> = (through_day() - Duration::days(800))
        .iter_days()
        .take_while(|day| *day <= through_day())
        .filter_map(|day| {
            close_on(day).map(|close| HourlyClose {
                hour_start: daily_close_hour(day),
                close,
            })
        })
        .collect();
    prices
        .insert_closes(asset, "binance", &closes)
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
}

async fn seed(
    prices: &InMemoryPriceStore,
    asset: &str,
    base: &str,
    overrides: &[(u32, Option<&str>)],
) {
    seed_with(prices, asset, |day| {
        overrides
            .iter()
            .find(|(day_of_month, _)| june(*day_of_month) == day)
            .map_or(Some(base), |(_, close)| *close)
            .map(decimal)
    })
    .await;
}

fn point(day: NaiveDate, actual: Option<&str>, target: Option<&str>) -> BacktestPoint {
    BacktestPoint {
        day,
        actual_index: actual.map(decimal),
        target_index: target.map(decimal),
    }
}

fn hundred() -> Option<Decimal> {
    Some(decimal("100"))
}

async fn run(
    ledger: &InMemoryLedgerStore,
    prices: &InMemoryPriceStore,
    target: &BTreeMap<String, Decimal>,
    window: BacktestWindow,
) -> AllocationBacktest {
    allocation_backtest(ledger, prices, target, window, &clock())
        .await
        .unwrap_or_else(|error| panic!("{error:?}"))
}

fn assert_blank_before(backtest: &AllocationBacktest, base: NaiveDate) {
    let base_index = backtest
        .points
        .iter()
        .position(|point| point.day == base)
        .unwrap_or_else(|| panic!("hari dasar {base} tidak ada"));
    assert!(backtest.points[..base_index]
        .iter()
        .all(|point| point.actual_index.is_none() && point.target_index.is_none()));
    assert_eq!(backtest.points[base_index].actual_index, hundred());
    assert_eq!(backtest.points[base_index].target_index, hundred());
}

#[tokio::test]
async fn a_ledger_older_than_the_window_is_rebased_on_the_window_start() {
    let start = window_start(BacktestWindow::Days90);
    let ledger = ledger_with(vec![
        deposit("1000", start - Duration::days(200)),
        buy("AAA", "5", "100", start - Duration::days(200)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    seed_with(&prices, "AAA", |day| {
        Some(decimal(if day < start {
            "50"
        } else if day == june(25) {
            "110"
        } else if day >= june(26) {
            "99"
        } else {
            "100"
        }))
    })
    .await;
    let target = targets(&[("AAA", "0.5")]);

    let backtest = run(&ledger, &prices, &target, BacktestWindow::Days90).await;

    assert_eq!(backtest.points.len(), 90);
    assert_eq!(backtest.points[0], point(start, Some("100"), Some("100")));
    assert!(backtest.points[..tail_start(&backtest, 3)]
        .iter()
        .all(|point| point.actual_index == hundred() && point.target_index == hundred()));
    assert_eq!(
        tail(&backtest, 3),
        &[
            point(june(25), Some("105"), Some("105")),
            point(june(26), Some("99.5"), Some("99.75")),
            point(june(27), Some("99.5"), Some("99.75")),
        ]
    );
    assert_eq!(backtest.partial_days, 0);
}

#[tokio::test]
async fn the_base_day_is_the_first_event_day_inside_the_window() {
    let prices = InMemoryPriceStore::default();
    seed(&prices, "AAA", "100", &[(27, Some("120"))]).await;
    let target = targets(&[("AAA", "1")]);
    let start = window_start(BacktestWindow::Days90);
    for event_day in [june(1), start, through_day()] {
        let ledger = ledger_with(vec![
            deposit("1000", event_day),
            buy("AAA", "10", "100", event_day),
        ])
        .await;

        let backtest = run(&ledger, &prices, &target, BacktestWindow::Days90).await;

        assert_blank_before(&backtest, event_day);
        assert_eq!(backtest.partial_days, 0, "{event_day}");
        let last = tail(&backtest, 1)[0].clone();
        if event_day == through_day() {
            assert_eq!(last, point(june(27), Some("100"), Some("100")));
            assert_eq!(
                backtest
                    .points
                    .iter()
                    .filter(|point| point.actual_index.is_some())
                    .count(),
                1
            );
        } else {
            assert_eq!(
                last,
                point(june(27), Some("120"), Some("120")),
                "{event_day}"
            );
        }
    }
}

#[tokio::test]
async fn without_a_base_day_every_point_is_empty_and_nothing_is_partial() {
    let prices = InMemoryPriceStore::default();
    seed(&prices, "AAA", "100", &[]).await;
    let target = targets(&[("AAA", "0.5")]);
    let after_through = ledger_with(vec![deposit("1000", june(28))]).await;
    let ledger_without_prices = ledger_with(vec![deposit("1000", june(1))]).await;

    for (ledger, prices) in [
        (&InMemoryLedgerStore::default(), &prices),
        (&after_through, &prices),
        (&ledger_without_prices, &InMemoryPriceStore::default()),
    ] {
        let backtest = run(ledger, prices, &target, BacktestWindow::Days90).await;
        assert_eq!(backtest.points.len(), 90);
        assert!(backtest
            .points
            .iter()
            .all(|point| point.actual_index.is_none() && point.target_index.is_none()));
        assert_eq!(backtest.partial_days, 0);
    }
}

#[tokio::test]
async fn both_series_start_together_when_a_target_asset_lists_after_the_first_event() {
    let ledger = ledger_with(vec![
        deposit("1000", june(10)),
        buy("AAA", "10", "100", june(10)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    seed(&prices, "AAA", "100", &[(27, Some("150"))]).await;
    seed_with(&prices, "NEW", |day| {
        (day >= june(12)).then(|| decimal(if day == june(27) { "20" } else { "10" }))
    })
    .await;

    let backtest = run(
        &ledger,
        &prices,
        &targets(&[("AAA", "0.5"), ("NEW", "0.5"), ("ZERO", "0")]),
        BacktestWindow::Days90,
    )
    .await;

    assert_blank_before(&backtest, june(12));
    assert_eq!(backtest.partial_days, 0);
    assert_eq!(
        tail(&backtest, 1),
        &[point(june(27), Some("150"), Some("175"))]
    );
}

#[tokio::test]
async fn target_rebalances_daily_and_actual_ignores_a_deposit() {
    let ledger = ledger_with(vec![
        deposit("1000", june(1)),
        buy("AAA", "5", "100", june(1)),
        buy("BBB", "6", "50", june(1)),
        deposit("500", june(26)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    seed(
        &prices,
        "AAA",
        "100",
        &[(25, Some("110")), (26, Some("99")), (27, Some("108.9"))],
    )
    .await;
    seed(
        &prices,
        "BBB",
        "50",
        &[(25, Some("45")), (26, Some("54")), (27, Some("48.6"))],
    )
    .await;
    let target = targets(&[("AAA", "0.5"), ("BBB", "0.3"), ("USDT", "0.2")]);

    let backtest = run(&ledger, &prices, &target, BacktestWindow::Days90).await;

    assert_eq!(backtest.partial_days, 0);
    assert_blank_before(&backtest, june(1));
    assert_eq!(
        &tail(&backtest, 3)[..2],
        &[
            point(june(25), Some("102"), Some("102")),
            point(june(26), Some("101.9"), Some("103.02")),
        ]
    );
    let last = &tail(&backtest, 1)[0];
    assert_eq!(last.target_index, Some(decimal("105.0804")));
    let expected_actual = decimal("101.9") * decimal("1536.1") / decimal("1519");
    let actual = last.actual_index.unwrap();
    assert_eq!(actual, actual.round_dp(BACKTEST_INDEX_DECIMAL_PLACES));
    assert!(
        (actual - expected_actual).abs() < decimal("0.00000001"),
        "{actual}"
    );
}

#[tokio::test]
async fn deposits_and_withdrawals_with_flat_prices_keep_the_actual_index_flat() {
    let ledger = ledger_with(vec![
        deposit("1000", june(10)),
        buy("AAA", "2", "100", june(10)),
        deposit("5000", june(15)),
        buy("AAA", "10", "100", june(16)),
        withdraw("700", june(20)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    seed(&prices, "AAA", "100", &[]).await;

    let backtest = run(
        &ledger,
        &prices,
        &targets(&[("AAA", "1")]),
        BacktestWindow::Days90,
    )
    .await;

    assert!(tail(&backtest, 18)
        .iter()
        .all(|point| point.actual_index == hundred() && point.target_index == hundred()));
    assert_eq!(backtest.partial_days, 0);
}

#[tokio::test]
async fn an_emptied_and_refunded_portfolio_holds_its_index_then_continues() {
    let ledger = ledger_with(vec![
        deposit("1000", june(1)),
        buy("AAA", "10", "100", june(1)),
        trade(EventType::Sell, "AAA", "10", "110", june(12)),
        withdraw("1100", june(12)),
        deposit("220", june(20)),
        buy("AAA", "2", "110", june(20)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    seed_with(&prices, "AAA", |day| {
        Some(decimal(if day >= june(25) {
            "121"
        } else if day >= june(10) {
            "110"
        } else {
            "100"
        }))
    })
    .await;

    let backtest = run(
        &ledger,
        &prices,
        &targets(&[("AAA", "1")]),
        BacktestWindow::Days90,
    )
    .await;

    let by_day: BTreeMap<NaiveDate, &BacktestPoint> = backtest
        .points
        .iter()
        .map(|point| (point.day, point))
        .collect();
    for day in [june(10), june(12), june(15), june(20), june(24)] {
        assert_eq!(by_day[&day].actual_index, Some(decimal("110")), "{day}");
    }
    assert_eq!(by_day[&june(25)].actual_index, Some(decimal("121")));
    assert_eq!(by_day[&june(27)].target_index, Some(decimal("121")));
    assert_eq!(backtest.partial_days, 0);
}

#[tokio::test]
async fn a_missing_close_carries_the_previous_close_and_counts_as_a_partial_day() {
    let ledger = ledger_with(vec![
        deposit("1000", june(1)),
        buy("BBB", "10", "50", june(1)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    seed(
        &prices,
        "AAA",
        "100",
        &[(25, Some("110")), (26, Some("121")), (27, Some("121"))],
    )
    .await;
    seed(
        &prices,
        "BBB",
        "50",
        &[(25, None), (26, Some("60")), (27, Some("60"))],
    )
    .await;
    let target = targets(&[("AAA", "0.5"), ("BBB", "0.5")]);

    let backtest = run(&ledger, &prices, &target, BacktestWindow::Days90).await;

    assert_eq!(
        tail(&backtest, 4),
        &[
            point(june(24), Some("100"), Some("100")),
            point(june(25), Some("100"), Some("105")),
            point(june(26), Some("110"), Some("120.75")),
            point(june(27), Some("110"), Some("120.75")),
        ]
    );
    assert_eq!(backtest.partial_days, 1);
    assert!(backtest.held_at_cost.is_empty());
    assert!(backtest.unpriced_targets.is_empty());
}

#[tokio::test]
async fn a_zero_close_is_ignored_and_the_previous_close_carries() {
    let ledger = ledger_with(vec![
        deposit("1000", june(1)),
        buy("AAA", "10", "50", june(1)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    seed(
        &prices,
        "AAA",
        "50",
        &[(25, Some("0")), (26, Some("-5")), (27, Some("60"))],
    )
    .await;

    let backtest = run(
        &ledger,
        &prices,
        &targets(&[("AAA", "1")]),
        BacktestWindow::Days90,
    )
    .await;

    assert_eq!(
        tail(&backtest, 4),
        &[
            point(june(24), Some("100"), Some("100")),
            point(june(25), Some("100"), Some("100")),
            point(june(26), Some("100"), Some("100")),
            point(june(27), Some("110"), Some("120")),
        ]
    );
    assert_eq!(backtest.partial_days, 2);
}

#[tokio::test]
async fn held_assets_without_any_close_are_valued_at_cost_instead_of_blanking_the_chart() {
    let ledger = ledger_with(vec![
        deposit("1000", june(1)),
        buy("AAA", "5", "100", june(1)),
        buy("NOPE", "2", "50", june(1)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    seed(&prices, "AAA", "100", &[(27, Some("120"))]).await;

    let backtest = run(
        &ledger,
        &prices,
        &targets(&[("AAA", "0.5")]),
        BacktestWindow::Days90,
    )
    .await;

    assert_blank_before(&backtest, june(1));
    assert_eq!(
        tail(&backtest, 1),
        &[point(june(27), Some("110"), Some("110"))]
    );
    assert_eq!(backtest.held_at_cost, vec!["NOPE".to_string()]);
    assert_eq!(backtest.partial_days, 27);
}

#[tokio::test]
async fn targets_without_any_close_are_held_flat_and_reported() {
    let ledger = ledger_with(vec![
        deposit("1000", june(1)),
        buy("AAA", "5", "100", june(1)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    seed(&prices, "AAA", "100", &[(27, Some("120"))]).await;

    let backtest = run(
        &ledger,
        &prices,
        &targets(&[("AAA", "0.5"), ("LIT", "0.3")]),
        BacktestWindow::Days90,
    )
    .await;

    assert_blank_before(&backtest, june(1));
    assert_eq!(
        tail(&backtest, 1),
        &[point(june(27), Some("110"), Some("110"))]
    );
    assert_eq!(backtest.unpriced_targets, vec!["LIT".to_string()]);
    assert_eq!(backtest.partial_days, 27);

    let only_unpriced = run(
        &ledger,
        &prices,
        &targets(&[("LIT", "1")]),
        BacktestWindow::Days90,
    )
    .await;
    assert!(only_unpriced
        .points
        .iter()
        .all(|point| point.actual_index.is_none() && point.target_index.is_none()));
    assert_eq!(only_unpriced.unpriced_targets, vec!["LIT".to_string()]);
}

#[tokio::test]
async fn a_holding_that_lists_mid_window_moves_from_cost_to_market_without_a_jump() {
    let ledger = ledger_with(vec![
        deposit("1000", june(1)),
        buy("NEW", "10", "10", june(1)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    seed_with(&prices, "NEW", |day| {
        (day >= june(20)).then(|| decimal(if day >= june(21) { "33" } else { "30" }))
    })
    .await;

    let backtest = run(&ledger, &prices, &BTreeMap::new(), BacktestWindow::Days90).await;

    let by_day: BTreeMap<NaiveDate, &BacktestPoint> = backtest
        .points
        .iter()
        .map(|point| (point.day, point))
        .collect();
    assert_eq!(by_day[&june(19)].actual_index, hundred());
    assert_eq!(by_day[&june(20)].actual_index, hundred());
    assert_eq!(by_day[&june(21)].actual_index, Some(decimal("102.5")));
    assert_eq!(by_day[&june(27)].actual_index, Some(decimal("102.5")));
    assert_eq!(backtest.held_at_cost, vec!["NEW".to_string()]);
    assert_eq!(backtest.partial_days, 20);
}

#[tokio::test]
async fn the_ratio_between_two_days_does_not_depend_on_the_window() {
    let ledger = ledger_with(vec![
        deposit("1000", june(27) - Duration::days(500)),
        buy("AAA", "3", "100", june(27) - Duration::days(500)),
        buy("BBB", "4", "50", june(27) - Duration::days(500)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    seed_with(&prices, "AAA", |day| {
        Some(Decimal::from(100 + day.ordinal() % 7 * 3))
    })
    .await;
    seed_with(&prices, "BBB", |day| {
        Some(Decimal::from(50 + day.ordinal() % 5 * 2))
    })
    .await;
    let target = targets(&[("AAA", "0.4"), ("BBB", "0.4")]);

    let short = run(&ledger, &prices, &target, BacktestWindow::Days90).await;
    let long = run(&ledger, &prices, &target, BacktestWindow::Days365).await;

    let index_on = |backtest: &AllocationBacktest, day: NaiveDate| {
        let point = backtest
            .points
            .iter()
            .find(|point| point.day == day)
            .unwrap_or_else(|| panic!("{day} tidak ada"));
        (point.actual_index.unwrap(), point.target_index.unwrap())
    };
    let ratios = |backtest: &AllocationBacktest| {
        let (actual_first, target_first) = index_on(backtest, june(1));
        let (actual_last, target_last) = index_on(backtest, june(20));
        (actual_last / actual_first, target_last / target_first)
    };
    let (short_actual, short_target) = ratios(&short);
    let (long_actual, long_target) = ratios(&long);
    assert!((short_actual - long_actual).abs() < decimal("0.0000001"));
    assert!((short_target - long_target).abs() < decimal("0.0000001"));
    assert_ne!(index_on(&short, june(1)), index_on(&long, june(1)));
}

#[tokio::test]
async fn overflowing_indexes_are_errors_not_panics() {
    let tiny = "0.0000000000000000000000000001";
    let huge = "79228162514264337593543950335";
    let prices = InMemoryPriceStore::default();
    seed(&prices, "AAA", tiny, &[(27, Some(huge))]).await;
    let cash_only = ledger_with(vec![deposit("1000", june(1))]).await;

    let target_overflow = allocation_backtest(
        &cash_only,
        &prices,
        &targets(&[("AAA", "1")]),
        BacktestWindow::Days90,
        &clock(),
    )
    .await;
    assert!(
        matches!(target_overflow, Err(AppError::InvalidQuery(_))),
        "{target_overflow:?}"
    );

    let prices = InMemoryPriceStore::default();
    seed(
        &prices,
        "AAA",
        "1",
        &[(27, Some("1000000000000000000000000000"))],
    )
    .await;
    let holder = ledger_with(vec![
        deposit("1000", june(1)),
        buy("AAA", "1", "1", june(1)),
    ])
    .await;
    let actual_overflow = allocation_backtest(
        &holder,
        &prices,
        &BTreeMap::new(),
        BacktestWindow::Days90,
        &clock(),
    )
    .await;
    assert!(
        matches!(actual_overflow, Err(AppError::InvalidQuery(_))),
        "{actual_overflow:?}"
    );
}

#[tokio::test]
async fn windows_cover_complete_days_through_yesterday() {
    let ledger = InMemoryLedgerStore::default();
    let prices = InMemoryPriceStore::default();
    for (window, days) in [(BacktestWindow::Days90, 90), (BacktestWindow::Days365, 365)] {
        assert_eq!(window.days(), days);
        for now in [
            Utc.with_ymd_and_hms(2026, 6, 28, 0, 0, 0).single().unwrap(),
            Utc.with_ymd_and_hms(2026, 6, 28, 23, 59, 59)
                .single()
                .unwrap(),
        ] {
            let backtest =
                allocation_backtest(&ledger, &prices, &BTreeMap::new(), window, &FixedClock(now))
                    .await
                    .unwrap();
            let days_listed: Vec<NaiveDate> =
                backtest.points.iter().map(|point| point.day).collect();
            assert_eq!(days_listed.len(), usize::try_from(days).unwrap());
            assert_eq!(days_listed.last(), Some(&june(27)));
            assert_eq!(days_listed[0], june(27) - Duration::days(days - 1));
            assert!(days_listed
                .windows(2)
                .all(|pair| pair[1] - pair[0] == Duration::days(1)));
        }
    }
}

#[tokio::test]
async fn invalid_targets_are_rejected_like_settings() {
    let ledger = InMemoryLedgerStore::default();
    let prices = InMemoryPriceStore::default();
    let too_many: BTreeMap<String, Decimal> = (0..=MAX_TARGET_ALLOCATION_ENTRIES)
        .map(|index| (format!("A{index}"), Decimal::ZERO))
        .collect();
    for target in [
        targets(&[("AAA", "1.1")]),
        targets(&[("AAA", "-0.1")]),
        targets(&[("AAA", "0.6"), ("BBB", "0.5")]),
        targets(&[("btc", "0.5")]),
        targets(&[("", "0.5")]),
        too_many,
    ] {
        let outcome =
            allocation_backtest(&ledger, &prices, &target, BacktestWindow::Days90, &clock()).await;
        assert!(
            matches!(outcome, Err(AppError::InvalidSettings(_))),
            "{target:?}: {outcome:?}"
        );
    }
}

#[tokio::test]
async fn backtest_loads_prices_for_asset_acquired_only_via_swap() {
    let swap_into_swp = EventDraft {
        event_type: EventType::Swap,
        asset: Some("AAA".to_string()),
        quantity: Some(decimal("10")),
        price_usd: None,
        amount_usd: decimal("1000"),
        fee_usd: Decimal::ZERO,
        note: None,
        reverses_seq: None,
        occurred_at: Utc.from_utc_datetime(&june(10).and_hms_opt(12, 0, 0).unwrap()),
        source: "manual".to_string(),
        to_asset: Some("SWP".to_string()),
        to_quantity: Some(decimal("20")),
    };
    let ledger = ledger_with(vec![
        deposit("1000", june(1)),
        buy("AAA", "10", "100", june(1)),
        swap_into_swp,
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    seed(&prices, "AAA", "100", &[]).await;
    seed(&prices, "SWP", "50", &[(27, Some("60"))]).await;

    let backtest = run(
        &ledger,
        &prices,
        &targets(&[("AAA", "1")]),
        BacktestWindow::Days90,
    )
    .await;

    assert_eq!(backtest.partial_days, 0);
    assert_eq!(
        tail(&backtest, 1),
        &[point(june(27), Some("120"), Some("100"))]
    );
}
