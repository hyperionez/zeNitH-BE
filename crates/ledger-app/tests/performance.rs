use chrono::{Datelike, Duration, NaiveDate, TimeZone, Utc};
use ledger_app::{
    covered_daily_returns, performance_history, performance_overview, return_attribution,
    risk_report, CarriedPrice, CoveredDailyReturn, DailyCloses, EventDraft, InMemoryLedgerStore,
    InMemoryPriceStore, InMemorySettingsStore, LedgerStore, PerformanceOverview, PerformancePeriod,
    PeriodPerformance, RiskWindow, Undefined,
};
use ledger_core::{Event, EventType};
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;

mod dashboard_support;

use dashboard_support::{
    assert_decimal_near, assert_near, at_hour, buy, clock, date, decimal, deposit, june,
    ledger_with, seed_daily_range, seed_hourly, settings_with, trade, withdraw, FixedClock,
};

async fn events_of(store: &InMemoryLedgerStore) -> Vec<Event> {
    store
        .load_all()
        .await
        .unwrap_or_else(|error| panic!("{error:?}"))
        .into_iter()
        .map(|stored| stored.event)
        .collect()
}

fn closes(entries: &[(&str, &[(NaiveDate, &str)])]) -> DailyCloses {
    entries
        .iter()
        .map(|(asset, daily)| {
            (
                (*asset).to_string(),
                daily
                    .iter()
                    .map(|(day, close)| (*day, decimal(close)))
                    .collect(),
            )
        })
        .collect()
}

fn on(series: &[CoveredDailyReturn], day: NaiveDate) -> &CoveredDailyReturn {
    series
        .iter()
        .find(|daily| daily.day == day)
        .unwrap_or_else(|| panic!("{day} tidak ada"))
}

async fn overview_fixture() -> (
    InMemoryLedgerStore,
    InMemoryPriceStore,
    InMemorySettingsStore,
) {
    let ledger = ledger_with(vec![
        deposit("1000", june(1)),
        buy("AAA", "10", "50", june(1)),
        deposit("500", june(25)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    for (asset, before, after, day_ago, latest) in [
        ("AAA", "50", "55", "54", "60.5"),
        ("BTC", "100", "110", "120", "121"),
    ] {
        seed_daily_range(&prices, asset, date(5, 20), june(27), |day| {
            Some(if day <= june(20) { before } else { after }.to_string())
        })
        .await;
        seed_hourly(
            &prices,
            asset,
            &[
                (at_hour(june(27), 11), day_ago),
                (at_hour(june(28), 11), latest),
            ],
        )
        .await;
    }
    let settings = settings_with("BTC", &[], &[]).await;
    (ledger, prices, settings)
}

#[tokio::test]
async fn period_returns_exclude_flows_while_value_change_includes_them() {
    let (ledger, prices, settings) = overview_fixture().await;

    let overview = performance_overview(&ledger, &prices, &settings, &clock())
        .await
        .unwrap();

    assert_eq!(overview.value_now, decimal("1605"));
    assert!(overview.held_at_cost.is_empty());
    assert_eq!(overview.benchmark_asset, "BTC");
    assert_eq!(overview.periods.len(), PerformancePeriod::ALL.len());
    let week = overview
        .periods
        .iter()
        .find(|period| period.period == PerformancePeriod::Week)
        .unwrap();
    assert!(!week.starts_at_inception);
    assert_eq!(week.start, at_hour(june(21), 0));
    assert_eq!(week.start_value, Ok(decimal("1000")));
    assert_eq!(week.change_usd, Ok(decimal("605")));
    assert_eq!(week.change_ratio, Ok(decimal("0.605")));
    assert_eq!(week.net_flow_usd, Ok(decimal("500")));
    let expected_week = decimal("1.05") * decimal("1605") / decimal("1550") - Decimal::ONE;
    assert_decimal_near(week.time_weighted_return.clone().unwrap(), expected_week);
    assert_eq!(week.benchmark_return, Ok(decimal("0.21")));
    assert!(week.held_at_cost.is_empty());
    assert!(week.carried_prices.is_empty());
    assert!(!week.is_partial());
    assert_decimal_near(
        week.excess_return.clone().unwrap(),
        expected_week - decimal("0.21"),
    );
}

#[tokio::test]
async fn the_day_period_uses_hourly_closes_and_the_state_at_that_hour() {
    let (ledger, prices, settings) = overview_fixture().await;

    let overview = performance_overview(&ledger, &prices, &settings, &clock())
        .await
        .unwrap();

    let day = &overview.periods[0];
    assert_eq!(day.period, PerformancePeriod::Day);
    assert_eq!(day.start, at_hour(june(27), 12));
    assert_eq!(day.start_value, Ok(decimal("1540")));
    assert_eq!(day.change_usd, Ok(decimal("65")));
    assert_eq!(day.net_flow_usd, Ok(Decimal::ZERO));
    assert_decimal_near(
        day.time_weighted_return.clone().unwrap(),
        decimal("1605") / decimal("1540") - Decimal::ONE,
    );
    assert_decimal_near(
        day.benchmark_return.clone().unwrap(),
        decimal("121") / decimal("120") - Decimal::ONE,
    );
}

#[tokio::test]
async fn windows_older_than_the_ledger_start_at_inception_with_an_undefined_ratio() {
    let (ledger, prices, settings) = overview_fixture().await;

    let overview = performance_overview(&ledger, &prices, &settings, &clock())
        .await
        .unwrap();

    let expected = decimal("1.05") * decimal("1605") / decimal("1550") - Decimal::ONE;
    for period in [
        PerformancePeriod::Month,
        PerformancePeriod::Quarter,
        PerformancePeriod::YearToDate,
        PerformancePeriod::Year,
        PerformancePeriod::SinceInception,
    ] {
        let found = overview
            .periods
            .iter()
            .find(|candidate| candidate.period == period)
            .unwrap();
        assert!(found.starts_at_inception, "{period:?}");
        assert_eq!(found.start, at_hour(june(1), 0), "{period:?}");
        assert_eq!(found.start_value, Ok(Decimal::ZERO), "{period:?}");
        assert_eq!(found.change_usd, Ok(decimal("1605")), "{period:?}");
        assert_eq!(found.net_flow_usd, Ok(decimal("1500")), "{period:?}");
        assert_eq!(
            found.change_ratio,
            Err(Undefined::ZeroPriorValue),
            "{period:?}"
        );
        assert_decimal_near(found.time_weighted_return.clone().unwrap(), expected);
        assert_eq!(found.benchmark_return, Ok(decimal("0.21")), "{period:?}");
    }
    assert_eq!(overview.daily.first().map(|daily| daily.day), Some(june(1)));
    assert_eq!(overview.daily.last().map(|daily| daily.day), Some(june(27)));
    assert_eq!(on(&overview.daily, june(21)).value, Ok(decimal("1050")));
    assert_eq!(on(&overview.daily, june(25)).value, Ok(decimal("1550")));
    assert_eq!(on(&overview.daily, june(25)).flow, Ok(decimal("500")));
}

#[tokio::test]
async fn an_empty_ledger_has_no_history_for_any_period() {
    let settings = settings_with("BTC", &[], &[]).await;

    let overview = performance_overview(
        &InMemoryLedgerStore::default(),
        &InMemoryPriceStore::default(),
        &settings,
        &clock(),
    )
    .await
    .unwrap();

    assert_eq!(overview.value_now, Decimal::ZERO);
    assert!(overview.daily.is_empty());
    for period in &overview.periods {
        assert_eq!(period.time_weighted_return, Err(Undefined::NoHistory));
        assert_eq!(period.start_value, Err(Undefined::NoHistory));
    }
}

#[tokio::test]
async fn an_unpriced_holding_is_held_at_cost_and_its_listing_day_is_not_a_return() {
    let ledger = ledger_with(vec![
        deposit("1000", june(1)),
        buy("NEW", "10", "10", june(1)),
    ])
    .await;
    let prices = closes(&[("NEW", &[(june(20), "30"), (june(21), "33")])]);

    let series = covered_daily_returns(&events_of(&ledger).await, &prices, june(22)).unwrap();

    assert_eq!(on(&series, june(1)).daily_return, Err(Undefined::FirstDay));
    assert_eq!(on(&series, june(19)).value, Ok(decimal("1000")));
    assert_eq!(on(&series, june(19)).held_at_cost, vec!["NEW".to_string()]);
    let listing = on(&series, june(20));
    assert_eq!(listing.daily_return, Ok(Decimal::ZERO));
    assert_eq!(listing.held_at_cost, vec!["NEW".to_string()]);
    assert_eq!(listing.value, Ok(decimal("1200")));
    let next = on(&series, june(21));
    assert_eq!(next.daily_return, Ok(decimal("0.025")));
    assert!(next.held_at_cost.is_empty());
    assert!(next.carried_prices.is_empty());
    let carried = on(&series, june(22));
    assert_eq!(carried.daily_return, Ok(Decimal::ZERO));
    assert_eq!(
        carried.carried_prices,
        vec![CarriedPrice {
            asset: "NEW".to_string(),
            close_day: june(21),
            age_days: 1,
        }]
    );
    assert_eq!(carried.value, Ok(decimal("1230")));
}

#[tokio::test]
async fn a_missing_close_carries_the_previous_one_so_the_move_is_not_lost() {
    let ledger = ledger_with(vec![
        deposit("1000", june(1)),
        buy("AAA", "10", "50", june(1)),
    ])
    .await;
    let prices = closes(&[("AAA", &[(june(1), "50"), (june(2), "50"), (june(4), "60")])]);

    let series = covered_daily_returns(&events_of(&ledger).await, &prices, june(4)).unwrap();

    assert_eq!(on(&series, june(3)).daily_return, Ok(Decimal::ZERO));
    assert_eq!(
        on(&series, june(3)).carried_prices,
        vec![CarriedPrice {
            asset: "AAA".to_string(),
            close_day: june(2),
            age_days: 1,
        }]
    );
    assert_eq!(on(&series, june(4)).daily_return, Ok(decimal("0.1")));
}

#[tokio::test]
async fn an_emptied_portfolio_has_undefined_returns_until_it_is_funded_again() {
    let ledger = ledger_with(vec![
        deposit("100", june(1)),
        withdraw("100", june(5)),
        deposit("50", june(10)),
    ])
    .await;

    let series =
        covered_daily_returns(&events_of(&ledger).await, &DailyCloses::new(), june(11)).unwrap();

    assert_eq!(on(&series, june(5)).daily_return, Ok(Decimal::ZERO));
    for day in 6..=10 {
        assert_eq!(
            on(&series, june(day)).daily_return,
            Err(Undefined::ZeroPriorValue)
        );
    }
    assert_eq!(on(&series, june(11)).daily_return, Ok(Decimal::ZERO));
    assert!(covered_daily_returns(&[], &DailyCloses::new(), june(11))
        .unwrap()
        .is_empty());
}

fn wave_close(day: NaiveDate, base: u32, modulus: u32) -> String {
    (base + day.ordinal() % modulus).to_string()
}

#[tokio::test]
async fn history_matches_the_analytics_of_the_window_returns() {
    let ledger = ledger_with(vec![
        deposit("1000", date(4, 1)),
        buy("AAA", "10", "50", date(4, 1)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    seed_daily_range(&prices, "AAA", date(3, 1), june(27), |day| {
        Some(wave_close(day, 50, 5))
    })
    .await;
    seed_daily_range(&prices, "BTC", date(3, 1), june(27), |day| {
        Some(wave_close(day, 100, 3))
    })
    .await;
    let settings = settings_with("BTC", &[], &[]).await;

    let history = performance_history(
        &ledger,
        &prices,
        &settings,
        &clock(),
        RiskWindow::ThirtyDays,
    )
    .await
    .unwrap();

    let first = june(27) - Duration::days(29);
    let window: Vec<NaiveDate> = first.iter_days().take(30).collect();
    let close = |day: NaiveDate, base: u32, modulus: u32| {
        wave_close(day, base, modulus).parse::<f64>().unwrap()
    };
    let portfolio_return = |day: NaiveDate| {
        let before = close(day - Duration::days(1), 50, 5);
        let after = close(day, 50, 5);
        10.0 * (after - before) / (500.0 + 10.0 * before)
    };
    let returns: Vec<f64> = window.iter().map(|day| portfolio_return(*day)).collect();
    assert_eq!(history.defined_days, 30);
    assert_eq!(history.partial_days, 0);
    assert_eq!(
        history
            .rolling
            .iter()
            .map(|point| point.day)
            .collect::<Vec<_>>(),
        window
    );
    assert_near(
        history.rolling[29].annualized_volatility.unwrap(),
        analytics::annualized_volatility(&returns).unwrap(),
    );
    assert_near(
        history.rolling[29].sharpe_ratio.unwrap(),
        analytics::sharpe_ratio(&returns, 0.0).unwrap(),
    );
    assert!(history.rolling[0].annualized_volatility.is_some());
    assert_eq!(history.drawdown.len(), 31);
    assert_eq!(history.drawdown[0].day, first - Duration::days(1));
    assert_near(
        history
            .drawdown
            .iter()
            .map(|point| point.drawdown)
            .reduce(f64::min)
            .unwrap(),
        analytics::max_drawdown(&returns),
    );
    assert_eq!(history.monthly.len(), 2);
    assert_eq!(
        (history.monthly[0].year, history.monthly[0].month),
        (2026, 5)
    );
    assert_eq!(history.monthly[0].days, 3);
    assert_eq!(history.monthly[1].days, 27);
    assert_near(
        history.monthly[0].portfolio,
        analytics::total_return(&returns[..3]),
    );
    let benchmark_may: Vec<f64> = window[..3]
        .iter()
        .map(|day| close(*day, 100, 3) / close(*day - Duration::days(1), 100, 3) - 1.0)
        .collect();
    assert_near(
        history.monthly[0].benchmark.unwrap(),
        analytics::total_return(&benchmark_may),
    );
    let distribution = &history.distribution;
    assert_eq!(
        distribution.bins.iter().map(|bin| bin.count).sum::<usize>(),
        30
    );
    let value_at_risk = distribution.value_at_risk.unwrap();
    assert_near(value_at_risk, analytics::value_at_risk(&returns).unwrap());
    let marked = &distribution.bins[distribution.value_at_risk_bin.unwrap()];
    assert!(marked.lower <= -value_at_risk && -value_at_risk <= marked.upper);
}

#[tokio::test]
async fn history_of_an_empty_ledger_is_empty() {
    let settings = settings_with("BTC", &[], &[]).await;

    let history = performance_history(
        &InMemoryLedgerStore::default(),
        &InMemoryPriceStore::default(),
        &settings,
        &clock(),
        RiskWindow::SinceInception,
    )
    .await
    .unwrap();

    assert_eq!(history.defined_days, 0);
    assert!(history.rolling.is_empty());
    assert!(history.monthly.is_empty());
    assert!(history.distribution.bins.is_empty());
    assert_eq!(history.distribution.value_at_risk, None);
}

async fn attribution_prices() -> InMemoryPriceStore {
    let prices = InMemoryPriceStore::default();
    seed_daily_range(&prices, "AAA", date(4, 1), june(27), |day| {
        Some(
            if day == june(27) {
                "132"
            } else if day >= june(20) {
                "120"
            } else {
                "100"
            }
            .to_string(),
        )
    })
    .await;
    seed_daily_range(&prices, "BBB", date(4, 1), june(27), |day| {
        Some(if day == june(27) { "20" } else { "25" }.to_string())
    })
    .await;
    prices
}

#[tokio::test]
async fn attribution_contributions_plus_residuals_reconcile_to_the_time_weighted_return() {
    let ledger = ledger_with(vec![
        deposit("1000", date(5, 1)),
        buy("AAA", "5", "100", date(5, 1)),
        buy("BBB", "10", "25", date(5, 1)),
    ])
    .await;
    let prices = attribution_prices().await;

    let attribution = return_attribution(&ledger, &prices, &clock(), RiskWindow::ThirtyDays)
        .await
        .unwrap();

    let contribution = |asset: &str| {
        attribution
            .assets
            .iter()
            .find(|row| row.asset == asset)
            .unwrap()
            .contribution
    };
    assert_near(contribution("AAA"), 0.1 + 600.0 / 1100.0 * 0.1);
    assert_near(contribution("BBB"), -250.0 / 1100.0 * 0.2);
    assert_near(attribution.time_weighted_return, 0.11);
    assert_near(attribution.residual_trading_and_events, 0.0);
    assert_near(
        attribution.residual_compounding,
        0.11 - (0.1 + 10.0 / 1100.0),
    );
    let reconciled = attribution
        .assets
        .iter()
        .map(|row| row.contribution)
        .sum::<f64>()
        + attribution.residual_trading_and_events
        + attribution.residual_compounding;
    assert!((reconciled - attribution.time_weighted_return).abs() < 1e-12);
    assert_eq!(attribution.defined_days, 30);
}

#[tokio::test]
async fn fees_on_a_trade_day_land_in_the_trading_residual_not_in_an_asset() {
    let ledger = ledger_with(vec![
        deposit("1000", date(5, 1)),
        trade(EventType::Buy, "AAA", "5", "100", "10", june(20)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    seed_daily_range(&prices, "AAA", date(4, 1), june(27), |_| {
        Some("100".to_string())
    })
    .await;

    let attribution = return_attribution(&ledger, &prices, &clock(), RiskWindow::ThirtyDays)
        .await
        .unwrap();

    assert_near(attribution.time_weighted_return, -0.01);
    assert_near(attribution.residual_trading_and_events, -0.01);
    assert_near(attribution.residual_compounding, 0.0);
    assert!(attribution
        .assets
        .iter()
        .all(|row| row.contribution.abs() < 1e-15));
}

#[tokio::test]
async fn overview_daily_returns_are_the_inputs_of_the_history_analytics() {
    let (ledger, prices, settings) = overview_fixture().await;

    let overview = performance_overview(&ledger, &prices, &settings, &clock())
        .await
        .unwrap();
    let history = performance_history(
        &ledger,
        &prices,
        &settings,
        &clock(),
        RiskWindow::SinceInception,
    )
    .await
    .unwrap();

    let returns: Vec<(NaiveDate, f64)> = overview
        .daily
        .iter()
        .filter_map(|daily| Some((daily.day, daily.daily_return.clone().ok()?.to_f64()?)))
        .collect();
    let values: Vec<f64> = returns.iter().map(|(_, value)| *value).collect();
    assert_eq!(history.defined_days, returns.len());
    assert_eq!(
        history
            .rolling
            .iter()
            .map(|point| point.day)
            .collect::<Vec<_>>(),
        returns.iter().map(|(day, _)| *day).collect::<Vec<_>>()
    );
    assert_near(
        history.monthly[0].portfolio,
        analytics::total_return(&values),
    );
    assert_near(
        history
            .drawdown
            .iter()
            .map(|point| point.drawdown)
            .reduce(f64::min)
            .unwrap(),
        analytics::max_drawdown(&values),
    );
    assert_eq!(
        history.distribution.value_at_risk,
        analytics::value_at_risk(&values)
    );
    assert_eq!(returns[19].0, june(21));
    assert_near(returns[19].1, 0.05);
}

fn period_of(overview: &PerformanceOverview, period: PerformancePeriod) -> &PeriodPerformance {
    overview
        .periods
        .iter()
        .find(|candidate| candidate.period == period)
        .unwrap_or_else(|| panic!("{period:?} tidak ada"))
}

fn last_year(month: u32, day_of_month: u32) -> NaiveDate {
    NaiveDate::from_ymd_opt(2025, month, day_of_month).unwrap_or_else(|| panic!("nilai kosong"))
}

fn stepped_close(day: NaiveDate) -> &'static str {
    if day <= last_year(9, 30) {
        "40"
    } else if day <= last_year(12, 31) {
        "50"
    } else if day <= date(3, 29) {
        "60"
    } else if day <= date(5, 28) {
        "80"
    } else {
        "100"
    }
}

async fn year_old_ledger() -> InMemoryLedgerStore {
    ledger_with(vec![
        deposit("900", last_year(6, 1)),
        buy("AAA", "10", "40", last_year(6, 1)),
    ])
    .await
}

#[tokio::test]
async fn calendar_and_rolling_periods_start_inside_a_ledger_older_than_last_january() {
    let ledger = year_old_ledger().await;
    let prices = InMemoryPriceStore::default();
    seed_daily_range(&prices, "AAA", last_year(5, 1), june(27), |day| {
        Some(stepped_close(day).to_string())
    })
    .await;
    seed_hourly(&prices, "AAA", &[(at_hour(june(28), 11), "110")]).await;
    let settings = settings_with("BTC", &[], &[]).await;

    let overview = performance_overview(&ledger, &prices, &settings, &clock())
        .await
        .unwrap();

    assert_eq!(overview.value_now, decimal("1600"));
    for (period, start, start_value) in [
        (PerformancePeriod::Month, at_hour(date(5, 29), 0), "1300"),
        (PerformancePeriod::Quarter, at_hour(date(3, 30), 0), "1100"),
        (
            PerformancePeriod::YearToDate,
            at_hour(date(1, 1), 0),
            "1000",
        ),
        (PerformancePeriod::Year, at_hour(last_year(6, 28), 0), "900"),
    ] {
        let found = period_of(&overview, period);
        assert!(!found.starts_at_inception, "{period:?}");
        assert_eq!(found.start, start, "{period:?}");
        assert_eq!(found.start_value, Ok(decimal(start_value)), "{period:?}");
        assert_eq!(found.net_flow_usd, Ok(Decimal::ZERO), "{period:?}");
        assert_decimal_near(
            found.time_weighted_return.clone().unwrap(),
            decimal("1600") / decimal(start_value) - Decimal::ONE,
        );
    }
    let inception = period_of(&overview, PerformancePeriod::SinceInception);
    assert!(inception.starts_at_inception);
    assert_eq!(inception.start, at_hour(last_year(6, 1), 0));
}

#[tokio::test]
async fn year_to_date_on_january_first_starts_at_midnight_from_the_last_close_of_the_old_year() {
    let ledger = year_old_ledger().await;
    let prices = InMemoryPriceStore::default();
    seed_daily_range(&prices, "AAA", last_year(5, 1), last_year(12, 31), |day| {
        Some(stepped_close(day).to_string())
    })
    .await;
    seed_hourly(&prices, "AAA", &[(at_hour(date(1, 1), 11), "55")]).await;
    let settings = settings_with("BTC", &[], &[]).await;
    let new_year = FixedClock(
        Utc.with_ymd_and_hms(2026, 1, 1, 12, 30, 0)
            .single()
            .unwrap_or_else(|| panic!("nilai kosong")),
    );

    let overview = performance_overview(&ledger, &prices, &settings, &new_year)
        .await
        .unwrap();

    let year_to_date = period_of(&overview, PerformancePeriod::YearToDate);
    assert!(!year_to_date.starts_at_inception);
    assert_eq!(year_to_date.start, at_hour(date(1, 1), 0));
    assert_eq!(year_to_date.start_value, Ok(decimal("1000")));
    assert_decimal_near(
        year_to_date.time_weighted_return.clone().unwrap(),
        decimal("0.05"),
    );
}

fn at(draft: EventDraft, occurred_at: chrono::DateTime<Utc>) -> EventDraft {
    EventDraft {
        occurred_at,
        ..draft
    }
}

async fn day_prices() -> InMemoryPriceStore {
    let prices = InMemoryPriceStore::default();
    seed_hourly(
        &prices,
        "AAA",
        &[
            (at_hour(june(27), 11), "100"),
            (at_hour(june(28), 11), "110"),
        ],
    )
    .await;
    prices
}

#[tokio::test]
async fn a_deposit_inside_the_last_day_or_exactly_at_its_start_is_a_flow_of_the_day() {
    let settings = settings_with("BTC", &[], &[]).await;
    let prices = day_prices().await;
    for deposit_at in [at_hour(june(28), 10), at_hour(june(27), 12)] {
        let ledger = ledger_with(vec![
            deposit("1000", june(1)),
            buy("AAA", "10", "100", june(1)),
            at(deposit("500", june(27)), deposit_at),
        ])
        .await;

        let overview = performance_overview(&ledger, &prices, &settings, &clock())
            .await
            .unwrap();

        let day = period_of(&overview, PerformancePeriod::Day);
        assert_eq!(day.start, at_hour(june(27), 12), "{deposit_at}");
        assert!(!day.starts_at_inception, "{deposit_at}");
        assert_eq!(day.start_value, Ok(decimal("1000")), "{deposit_at}");
        assert_eq!(day.change_usd, Ok(decimal("600")), "{deposit_at}");
        assert_eq!(day.net_flow_usd, Ok(decimal("500")), "{deposit_at}");
        assert_decimal_near(day.time_weighted_return.clone().unwrap(), decimal("0.1"));
    }
}

#[tokio::test]
async fn a_day_start_price_older_than_two_hours_is_not_used() {
    let ledger = ledger_with(vec![
        deposit("1000", june(1)),
        buy("AAA", "10", "80", june(1)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    seed_hourly(
        &prices,
        "AAA",
        &[
            (at_hour(june(25), 11), "100"),
            (at_hour(june(28), 11), "110"),
        ],
    )
    .await;
    seed_hourly(
        &prices,
        "BTC",
        &[
            (at_hour(june(27), 8), "100"),
            (at_hour(june(28), 11), "110"),
        ],
    )
    .await;
    let settings = settings_with("BTC", &[], &[]).await;

    let overview = performance_overview(&ledger, &prices, &settings, &clock())
        .await
        .unwrap();

    let day = period_of(&overview, PerformancePeriod::Day);
    assert_eq!(day.start_value, Ok(decimal("1000")));
    assert_eq!(day.time_weighted_return, Ok(Decimal::ZERO));
    assert!(matches!(
        day.benchmark_return,
        Err(Undefined::MissingPrice { ref asset, .. }) if asset == "BTC"
    ));
}

#[tokio::test]
async fn a_ledger_whose_first_event_is_today_has_defined_errors_everywhere() {
    let ledger = ledger_with(vec![
        deposit("1000", june(28)),
        buy("AAA", "10", "100", june(28)),
    ])
    .await;
    let prices = day_prices().await;
    let settings = settings_with("BTC", &[], &[]).await;

    let overview = performance_overview(&ledger, &prices, &settings, &clock())
        .await
        .unwrap();
    let history = performance_history(
        &ledger,
        &prices,
        &settings,
        &clock(),
        RiskWindow::SinceInception,
    )
    .await
    .unwrap();
    let attribution = return_attribution(&ledger, &prices, &clock(), RiskWindow::SinceInception)
        .await
        .unwrap();
    let risk = risk_report(
        &ledger,
        &prices,
        &settings,
        &clock(),
        RiskWindow::SinceInception,
    )
    .await
    .unwrap();

    assert!(overview.daily.is_empty());
    assert_eq!(overview.value_now, decimal("1100"));
    let day = period_of(&overview, PerformancePeriod::Day);
    assert!(day.starts_at_inception);
    assert_eq!(day.start_value, Ok(Decimal::ZERO));
    assert_eq!(day.time_weighted_return, Err(Undefined::ZeroPriorValue));
    for period in &PerformancePeriod::ALL[1..] {
        let found = period_of(&overview, *period);
        assert!(found.starts_at_inception, "{period:?}");
        assert_eq!(found.start, at_hour(june(28), 0), "{period:?}");
        assert_eq!(found.start_value, Ok(Decimal::ZERO), "{period:?}");
        assert_eq!(found.change_ratio, Err(Undefined::ZeroPriorValue));
        assert_eq!(found.time_weighted_return, Err(Undefined::NotComputable));
    }
    assert_eq!(history.defined_days, 0);
    assert!(history.drawdown.is_empty());
    assert_eq!(attribution.defined_days, 0);
    assert!(attribution.assets.is_empty());
    assert!(risk.historical.daily_returns.is_empty());
    assert_eq!(risk.historical.metrics, Err(Undefined::NoHistory));
}

async fn partly_priced_ledger() -> (InMemoryLedgerStore, InMemoryPriceStore) {
    let ledger = ledger_with(vec![
        deposit("1000", date(4, 1)),
        buy("AAA", "10", "50", date(4, 1)),
        buy("NEW", "10", "10", date(4, 1)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    seed_daily_range(&prices, "AAA", date(3, 1), june(27), |day| {
        Some(wave_close(day, 50, 5))
    })
    .await;
    (ledger, prices)
}

#[tokio::test]
async fn history_counts_days_with_a_holding_at_cost_as_partial() {
    let (ledger, prices) = partly_priced_ledger().await;
    let settings = settings_with("BTC", &[], &[]).await;

    let history = performance_history(
        &ledger,
        &prices,
        &settings,
        &clock(),
        RiskWindow::ThirtyDays,
    )
    .await
    .unwrap();

    assert_eq!(history.defined_days, 30);
    assert_eq!(history.partial_days, 30);
}

#[tokio::test]
async fn an_asset_held_at_cost_gets_an_attribution_row_with_no_contribution() {
    let (ledger, prices) = partly_priced_ledger().await;

    let attribution = return_attribution(&ledger, &prices, &clock(), RiskWindow::ThirtyDays)
        .await
        .unwrap();

    let held_at_cost = attribution
        .assets
        .iter()
        .find(|row| row.asset == "NEW")
        .unwrap();
    assert_eq!(held_at_cost.contribution, 0.0);
    assert!(attribution.assets.iter().any(|row| row.asset == "AAA"));
}

#[tokio::test]
async fn a_close_sixty_days_old_stays_carried_and_reports_its_age() {
    let ledger = ledger_with(vec![
        deposit("1000", date(4, 1)),
        buy("AAA", "10", "50", date(4, 1)),
    ])
    .await;
    let last_close = june(27) - Duration::days(60);
    let prices = closes(&[("AAA", &[(date(4, 1), "50"), (last_close, "70")])]);

    let series = covered_daily_returns(&events_of(&ledger).await, &prices, june(27)).unwrap();

    let last = on(&series, june(27));
    assert_eq!(last.value, Ok(decimal("1200")));
    assert_eq!(last.daily_return, Ok(Decimal::ZERO));
    assert!(last.held_at_cost.is_empty());
    assert_eq!(
        last.carried_prices,
        vec![CarriedPrice {
            asset: "AAA".to_string(),
            close_day: last_close,
            age_days: 60,
        }]
    );
}

#[tokio::test]
async fn a_period_start_on_a_twenty_day_old_close_is_carried_flagged_and_partial() {
    let ledger = ledger_with(vec![
        deposit("1000", date(4, 1)),
        buy("AAA", "10", "50", date(4, 1)),
        buy("NEW", "10", "10", date(4, 1)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    let last_old_close = june(20) - Duration::days(20);
    for (asset, old, latest) in [("AAA", "50", "66"), ("BTC", "100", "130")] {
        seed_daily_range(&prices, asset, date(4, 1), last_old_close, |_| {
            Some(old.to_string())
        })
        .await;
        seed_hourly(&prices, asset, &[(at_hour(june(28), 11), latest)]).await;
    }
    let settings = settings_with("BTC", &[], &[]).await;

    let overview = performance_overview(&ledger, &prices, &settings, &clock())
        .await
        .unwrap();

    let week = period_of(&overview, PerformancePeriod::Week);
    assert_eq!(week.start, at_hour(june(21), 0));
    assert_eq!(week.start_value, Ok(decimal("1000")));
    assert_eq!(week.benchmark_return, Ok(decimal("0.3")));
    assert_eq!(week.held_at_cost, vec!["NEW".to_string()]);
    assert_eq!(
        week.carried_prices,
        ["AAA", "BTC"]
            .map(|asset| CarriedPrice {
                asset: asset.to_string(),
                close_day: last_old_close,
                age_days: 20,
            })
            .to_vec()
    );
    assert!(week.is_partial());
    let day = period_of(&overview, PerformancePeriod::Day);
    assert_eq!(day.held_at_cost, vec!["AAA".to_string(), "NEW".to_string()]);
    assert!(day.carried_prices.is_empty());
    assert!(day.is_partial());
    let inception = period_of(&overview, PerformancePeriod::SinceInception);
    assert!(inception.held_at_cost.is_empty());
    assert!(inception.carried_prices.is_empty());
    assert!(!inception.is_partial());
}

#[tokio::test]
async fn a_day_start_price_exactly_two_hours_old_is_used_and_three_hours_old_is_not() {
    let ledger = ledger_with(vec![
        deposit("1000", june(1)),
        buy("AAA", "10", "80", june(1)),
    ])
    .await;
    let settings = settings_with("BTC", &[], &[]).await;
    for (reference_hour, start_value, held_at_cost) in [
        (9, "1200", Vec::new()),
        (8, "1000", vec!["AAA".to_string()]),
    ] {
        let prices = InMemoryPriceStore::default();
        seed_hourly(
            &prices,
            "AAA",
            &[
                (at_hour(june(27), reference_hour), "100"),
                (at_hour(june(28), 11), "110"),
            ],
        )
        .await;

        let overview = performance_overview(&ledger, &prices, &settings, &clock())
            .await
            .unwrap();

        let day = period_of(&overview, PerformancePeriod::Day);
        assert_eq!(
            day.start_value,
            Ok(decimal(start_value)),
            "{reference_hour}"
        );
        assert_eq!(day.held_at_cost, held_at_cost, "{reference_hour}");
    }
}
