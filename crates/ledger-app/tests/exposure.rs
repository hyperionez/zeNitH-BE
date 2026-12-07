use chrono::{DateTime, Datelike, Duration, NaiveDate, Utc};
use ledger_app::{
    asset_correlations, asset_market_stats, performance_overview, stress_test, AppError,
    AssetCategory, AssetMarketStats, CategoryStore, EventDraft, InMemoryCategoryStore,
    InMemoryPriceStore, PerformancePeriod, RiskWindow, ShockMethod, StressResult, StressScenario,
    Undefined, MAX_CORRELATION_ASSETS, MAX_STRESS_GAIN,
};
use ledger_core::EventType;
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;

mod dashboard_support;

use dashboard_support::{
    assert_near, at_hour, buy, clock, date, decimal, deposit, draft, june, ledger_with, now,
    seed_daily, seed_hourly, settings_with, trade,
};

#[tokio::test]
async fn market_stats_cover_held_target_and_benchmark_assets_with_24h_contribution() {
    let ledger = ledger_with(vec![
        deposit("1000", june(1)),
        buy("AAA", "10", "100", june(1)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    seed_hourly(
        &prices,
        "AAA",
        &[
            (at_hour(date(5, 29), 11), "55"),
            (at_hour(june(21), 11), "88"),
            (at_hour(june(27), 11), "100"),
            (at_hour(june(28), 11), "110"),
        ],
    )
    .await;
    seed_hourly(&prices, "BTC", &[(at_hour(june(28), 11), "50000")]).await;
    let settings = settings_with("BTC", &[("BBB", "0.5")], &[]).await;

    let stats = asset_market_stats(&ledger, &prices, &settings, &clock())
        .await
        .unwrap();

    let assets: Vec<&str> = stats.iter().map(|row| row.asset.as_str()).collect();
    assert_eq!(assets, vec!["AAA", "BBB", "BTC"]);
    let held = &stats[0];
    assert!(held.held && !held.targeted && !held.is_benchmark);
    assert_eq!(held.last_price, Some(decimal("110")));
    assert_eq!(held.priced_at, Some(at_hour(june(28), 11)));
    assert_eq!(held.change_24h, Some(decimal("0.1")));
    assert_eq!(held.change_7d, Some(decimal("0.25")));
    assert_eq!(held.change_30d, Some(decimal("1")));
    assert_eq!(held.pnl_24h_usd, Some(decimal("100")));
    assert_eq!(held.pnl_24h_bps, Some(decimal("1000")));
    let target = &stats[1];
    assert!(target.targeted && !target.held);
    assert_eq!(target.last_price, None);
    assert_eq!(target.change_24h, None);
    assert_eq!(target.pnl_24h_usd, None);
    let benchmark = &stats[2];
    assert!(benchmark.is_benchmark);
    assert_eq!(benchmark.last_price, Some(decimal("50000")));
    assert_eq!(benchmark.change_24h, None);
    assert_eq!(benchmark.pnl_24h_usd, None);
}

#[tokio::test]
async fn a_live_close_in_the_current_hour_measures_the_change_from_the_same_start_as_the_pnl() {
    let ledger = ledger_with(vec![
        deposit("1000", june(1)),
        buy("AAA", "10", "100", june(1)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    seed_hourly(
        &prices,
        "AAA",
        &[
            (at_hour(june(27), 11), "100"),
            (at_hour(june(27), 12), "120"),
            (at_hour(june(28), 12), "105"),
        ],
    )
    .await;
    let settings = settings_with("BTC", &[], &[]).await;

    let stats = asset_market_stats(&ledger, &prices, &settings, &clock())
        .await
        .unwrap();

    let held = stats_of(&stats, "AAA");
    assert_eq!(held.priced_at, Some(at_hour(june(28), 12)));
    assert_eq!(held.pnl_24h_usd, Some(decimal("50")));
    assert_eq!(held.change_24h, Some(decimal("0.05")));
}

fn stats_of<'stats>(stats: &'stats [AssetMarketStats], asset: &str) -> &'stats AssetMarketStats {
    stats
        .iter()
        .find(|row| row.asset == asset)
        .unwrap_or_else(|| panic!("{asset} tidak ada"))
}

fn at(draft: EventDraft, occurred_at: DateTime<Utc>) -> EventDraft {
    EventDraft {
        occurred_at,
        ..draft
    }
}

#[tokio::test]
async fn a_halving_over_the_last_day_is_minus_five_thousand_basis_points() {
    let ledger = ledger_with(vec![
        deposit("1000", june(1)),
        buy("AAA", "10", "100", june(1)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    seed_hourly(
        &prices,
        "AAA",
        &[
            (at_hour(june(27), 11), "100"),
            (at_hour(june(28), 11), "50"),
        ],
    )
    .await;
    let settings = settings_with("BTC", &[], &[]).await;

    let stats = asset_market_stats(&ledger, &prices, &settings, &clock())
        .await
        .unwrap();

    let held = stats_of(&stats, "AAA");
    assert_eq!(held.change_24h, Some(decimal("-0.5")));
    assert_eq!(held.pnl_24h_usd, Some(decimal("-500")));
    assert_eq!(held.pnl_24h_bps, Some(decimal("-5000")));
}

#[tokio::test]
async fn trades_inside_the_last_day_count_from_their_price_and_fees_and_basis_points_add_up() {
    let ledger = ledger_with(vec![
        deposit("2000", june(1)),
        buy("AAA", "10", "100", june(1)),
        buy("CCC", "3", "50", june(1)),
        at(
            trade(EventType::Buy, "BBB", "5", "20", "1", june(28)),
            at_hour(june(28), 9),
        ),
        at(
            trade(EventType::Sell, "AAA", "4", "105", "2", june(28)),
            at_hour(june(28), 10),
        ),
        at(
            trade(EventType::Sell, "CCC", "3", "60", "0.5", june(28)),
            at_hour(june(28), 10),
        ),
        at(
            draft(EventType::Profit, None, None, None, "7", "0", june(28)),
            at_hour(june(28), 10),
        ),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    for (asset, day_ago, latest) in [("AAA", "100", "110"), ("CCC", "50", "62")] {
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
    seed_hourly(&prices, "BBB", &[(at_hour(june(28), 11), "24")]).await;
    let settings = settings_with("BTC", &[], &[]).await;

    let stats = asset_market_stats(&ledger, &prices, &settings, &clock())
        .await
        .unwrap();
    let overview = performance_overview(&ledger, &prices, &settings, &clock())
        .await
        .unwrap();

    let aaa = stats_of(&stats, "AAA");
    assert_eq!(aaa.pnl_24h_usd, Some(decimal("78")));
    assert_eq!(aaa.pnl_24h_bps, Some(decimal("390")));
    let bbb = stats_of(&stats, "BBB");
    assert_eq!(bbb.pnl_24h_usd, Some(decimal("19")));
    assert_eq!(bbb.pnl_24h_bps, Some(decimal("95")));
    let ccc = stats_of(&stats, "CCC");
    assert!(!ccc.held);
    assert_eq!(ccc.pnl_24h_usd, Some(decimal("29.5")));
    assert_eq!(ccc.pnl_24h_bps, Some(decimal("147.5")));
    let day = overview
        .periods
        .iter()
        .find(|period| period.period == PerformancePeriod::Day)
        .unwrap();
    let start_value = day.start_value.clone().unwrap();
    let price_pnl = day.change_usd.clone().unwrap() - day.net_flow_usd.clone().unwrap();
    let profit = decimal("7");
    let pnl_sum: Decimal = stats.iter().filter_map(|row| row.pnl_24h_usd).sum();
    let bps_sum: Decimal = stats.iter().filter_map(|row| row.pnl_24h_bps).sum();
    assert_eq!(start_value, decimal("2000"));
    assert_eq!(price_pnl, decimal("133.5"));
    assert_eq!(pnl_sum, price_pnl - profit);
    assert_eq!(
        bps_sum,
        (price_pnl - profit) * Decimal::from(10_000) / start_value
    );
}

#[tokio::test]
async fn a_reference_close_too_far_from_its_target_leaves_the_change_undefined() {
    let ledger = ledger_with(vec![
        deposit("1000", june(1)),
        buy("AAA", "10", "100", june(1)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    seed_hourly(
        &prices,
        "AAA",
        &[
            (at_hour(date(5, 27), 12), "55"),
            (at_hour(june(20), 13), "88"),
            (at_hour(june(25), 11), "100"),
            (at_hour(june(28), 11), "110"),
        ],
    )
    .await;
    seed_hourly(
        &prices,
        "BBB",
        &[
            (at_hour(date(5, 27), 10), "1"),
            (at_hour(june(20), 10), "1"),
            (at_hour(june(28), 11), "2"),
        ],
    )
    .await;
    seed_hourly(
        &prices,
        "DDD",
        &[
            (at_hour(date(5, 27), 11), "50"),
            (at_hour(june(20), 11), "100"),
            (at_hour(june(28), 11), "200"),
        ],
    )
    .await;
    let settings = settings_with("BTC", &[("BBB", "0.5"), ("DDD", "0.1")], &[]).await;

    let stats = asset_market_stats(&ledger, &prices, &settings, &clock())
        .await
        .unwrap();

    let held = stats_of(&stats, "AAA");
    assert_eq!(held.change_24h, None);
    assert_eq!(held.pnl_24h_usd, None);
    assert_eq!(held.pnl_24h_bps, None);
    assert_eq!(held.change_7d, Some(decimal("0.25")));
    assert_eq!(held.change_30d, Some(decimal("1")));
    let target = stats_of(&stats, "BBB");
    assert_eq!(target.change_7d, None);
    assert_eq!(target.change_30d, None);
    let at_the_limit = stats_of(&stats, "DDD");
    assert_eq!(at_the_limit.change_7d, Some(decimal("1")));
    assert_eq!(at_the_limit.change_30d, Some(decimal("3")));
}

fn pattern_return(day: NaiveDate) -> Decimal {
    if (june(10)..=june(16)).contains(&day) {
        return decimal("-0.05");
    }
    Decimal::from(day.ordinal() % 4) / Decimal::ONE_HUNDRED - decimal("0.015")
}

async fn seed_compounded(
    prices: &InMemoryPriceStore,
    asset: &str,
    first: NaiveDate,
    base: &str,
    scale: Decimal,
) {
    let mut close = decimal(base);
    let mut closes = vec![(first, close.to_string())];
    for day in (first + Duration::days(1))
        .iter_days()
        .take_while(|day| *day <= june(27))
    {
        close *= Decimal::ONE + scale * pattern_return(day);
        closes.push((day, close.to_string()));
    }
    seed_daily(prices, asset, &closes).await;
}

#[tokio::test]
async fn correlations_are_symmetric_use_overlapping_days_and_append_the_benchmark() {
    let ledger = ledger_with(vec![
        deposit("20000", date(4, 1)),
        buy("AAA", "100", "100", date(4, 1)),
        buy("BBB", "30", "100", date(4, 1)),
        buy("CCC", "1", "100", date(4, 1)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    seed_compounded(&prices, "BTC", date(4, 1), "1000", Decimal::ONE).await;
    seed_compounded(&prices, "AAA", date(4, 1), "100", Decimal::TWO).await;
    seed_compounded(&prices, "BBB", june(17), "100", Decimal::NEGATIVE_ONE).await;
    seed_compounded(&prices, "CCC", date(4, 1), "100", Decimal::ZERO).await;
    let settings = settings_with("BTC", &[], &[]).await;

    let report = asset_correlations(
        &ledger,
        &prices,
        &settings,
        &clock(),
        RiskWindow::ThirtyDays,
        2,
    )
    .await
    .unwrap();

    assert_eq!(report.assets, vec!["AAA", "BBB", "BTC"]);
    assert_eq!(report.through_day, june(27));
    assert_eq!(report.effective_days, 30);
    for row in 0..3 {
        assert_eq!(report.values[row][row], Some(1.0));
        for column in 0..3 {
            assert_eq!(report.values[row][column], report.values[column][row]);
            assert_eq!(
                report.observations[row][column],
                report.observations[column][row]
            );
        }
    }
    assert_near(report.values[0][2].unwrap(), 1.0);
    assert_near(report.values[0][1].unwrap(), -1.0);
    assert_near(report.values[1][2].unwrap(), -1.0);
    assert_eq!(report.observations[0][0], 30);
    assert_eq!(report.observations[0][1], 10);
    assert_eq!(report.observations[1][1], 10);

    let only_benchmark = asset_correlations(
        &ledger,
        &prices,
        &settings,
        &clock(),
        RiskWindow::ThirtyDays,
        0,
    )
    .await
    .unwrap();
    assert_eq!(only_benchmark.assets, vec!["BTC"]);
    let all_allowed = asset_correlations(
        &ledger,
        &prices,
        &settings,
        &clock(),
        RiskWindow::SinceInception,
        MAX_CORRELATION_ASSETS,
    )
    .await
    .unwrap();
    assert_eq!(all_allowed.assets, vec!["AAA", "BBB", "CCC", "BTC"]);
    assert_eq!(all_allowed.effective_days, 365);
    let too_many = asset_correlations(
        &ledger,
        &prices,
        &settings,
        &clock(),
        RiskWindow::ThirtyDays,
        MAX_CORRELATION_ASSETS + 1,
    )
    .await;
    assert!(
        matches!(too_many, Err(AppError::InvalidQuery(_))),
        "{too_many:?}"
    );
}

#[tokio::test]
async fn a_held_benchmark_is_listed_once_among_the_top_weighted_assets() {
    let ledger = ledger_with(vec![
        deposit("10000", date(4, 1)),
        buy("BTC", "1", "1000", date(4, 1)),
        buy("BBB", "10", "100", date(4, 1)),
        buy("AAA", "10", "100", date(4, 1)),
        buy("CCC", "1", "100", date(4, 1)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    seed_compounded(&prices, "BTC", date(4, 1), "1000", Decimal::ONE).await;
    seed_compounded(&prices, "AAA", date(4, 1), "100", Decimal::ZERO).await;
    seed_compounded(&prices, "BBB", date(4, 1), "100", Decimal::ZERO).await;
    seed_compounded(&prices, "CCC", date(4, 1), "100", Decimal::ZERO).await;
    let settings = settings_with("BTC", &[], &[]).await;

    let top_two = asset_correlations(
        &ledger,
        &prices,
        &settings,
        &clock(),
        RiskWindow::ThirtyDays,
        2,
    )
    .await
    .unwrap();
    let top_three = asset_correlations(
        &ledger,
        &prices,
        &settings,
        &clock(),
        RiskWindow::ThirtyDays,
        3,
    )
    .await
    .unwrap();

    assert_eq!(top_two.assets, vec!["AAA", "BBB", "BTC"]);
    assert_eq!(top_three.assets, vec!["AAA", "BBB", "BTC"]);
}

async fn stress_fixture() -> (
    ledger_app::InMemoryLedgerStore,
    InMemoryPriceStore,
    InMemoryCategoryStore,
) {
    let ledger = ledger_with(vec![
        deposit("100000", date(4, 1)),
        buy("BTC", "1", "1000", date(4, 1)),
        buy("AAA", "10", "100", date(4, 1)),
        buy("STB", "100", "1", date(4, 1)),
        buy("CCC", "10", "100", june(21)),
        buy("ZZZ", "5", "10", june(21)),
        buy("NOPE", "3", "10", june(21)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    seed_compounded(&prices, "BTC", date(4, 1), "1000", Decimal::ONE).await;
    seed_compounded(&prices, "AAA", date(4, 1), "100", Decimal::from(4)).await;
    seed_compounded(&prices, "STB", date(4, 1), "1", Decimal::ZERO).await;
    seed_compounded(&prices, "CCC", june(19), "100", Decimal::TWO).await;
    seed_hourly(&prices, "ZZZ", &[(at_hour(june(28), 11), "10")]).await;
    let categories = InMemoryCategoryStore::default();
    categories
        .upsert_category("STB", AssetCategory::Stablecoin, now())
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    (ledger, prices, categories)
}

fn shock_of(result: &StressResult, asset: &str) -> (f64, ShockMethod) {
    let row = result
        .assets
        .iter()
        .find(|row| row.asset == asset)
        .unwrap_or_else(|| panic!("{asset} tidak ada"));
    (row.shock, row.method)
}

fn assert_reconciles(result: &StressResult, priced_value: Decimal) {
    let mut total = Decimal::ZERO;
    for row in &result.assets {
        let expected =
            row.value * Decimal::try_from(row.shock).unwrap_or_else(|error| panic!("{error:?}"));
        assert!(
            (row.impact_usd - expected).abs() <= decimal("0.01"),
            "{row:?}"
        );
        assert!((-1.0..=MAX_STRESS_GAIN).contains(&row.shock), "{row:?}");
        total += row.impact_usd;
    }
    assert_eq!(
        result.assets.iter().map(|row| row.value).sum::<Decimal>(),
        priced_value
    );
    assert_eq!(result.impact_usd, total);
    assert_eq!(result.impact_ratio, Some(total / priced_value));
}

#[tokio::test]
async fn benchmark_shocks_scale_by_beta_floor_at_a_total_loss_and_spare_stablecoins() {
    let (ledger, prices, categories) = stress_fixture().await;
    let settings = settings_with("BTC", &[], &[]).await;

    let report = stress_test(&ledger, &prices, &settings, &categories, &clock())
        .await
        .unwrap();

    assert_eq!(report.unpriced_assets, vec!["NOPE".to_string()]);
    assert_eq!(report.scenarios.len(), 4);
    let expected_shocks = [-0.1, -0.2, -0.3];
    for (result, shock) in report.scenarios[..3].iter().zip(expected_shocks) {
        assert_eq!(
            result.scenario,
            StressScenario::BenchmarkShock {
                benchmark_shock: shock
            }
        );
        assert_eq!(shock_of(result, "BTC"), (shock, ShockMethod::Benchmark));
        let (aaa, method) = shock_of(result, "AAA");
        assert_eq!(method, ShockMethod::Beta);
        assert_near(aaa, (4.0 * shock).max(-1.0));
        let (ccc, method) = shock_of(result, "CCC");
        assert_eq!(method, ShockMethod::Beta);
        assert_near(ccc, 2.0 * shock);
        assert_eq!(
            shock_of(result, "ZZZ"),
            (shock, ShockMethod::AssumedBetaOne)
        );
        assert_eq!(shock_of(result, "STB"), (0.0, ShockMethod::Stable));
        assert_eq!(shock_of(result, "USDT"), (0.0, ShockMethod::Stable));
        assert!(result.assets.iter().all(|row| row.asset != "NOPE"));
        assert_reconciles(result, report.priced_value);
    }
    assert_eq!(shock_of(&report.scenarios[2], "AAA").0, -1.0);
    let combined = &report.scenarios[3];
    assert_eq!(
        combined.scenario,
        StressScenario::BenchmarkAndAltcoinShock {
            benchmark_shock: -0.2,
            altcoin_shock: -0.4
        }
    );
    assert_eq!(shock_of(combined, "BTC"), (-0.2, ShockMethod::Benchmark));
    for asset in ["AAA", "CCC", "ZZZ"] {
        assert_eq!(shock_of(combined, asset), (-0.4, ShockMethod::Fixed));
    }
    assert_eq!(shock_of(combined, "STB"), (0.0, ShockMethod::Stable));
    assert_reconciles(combined, report.priced_value);
    assert!(report.scenarios[1].impact_usd < Decimal::ZERO);
}

#[tokio::test]
async fn historical_replay_uses_actual_returns_over_the_worst_benchmark_week_or_a_beta_proxy() {
    let (ledger, prices, categories) = stress_fixture().await;
    let settings = settings_with("BTC", &[], &[]).await;

    let report = stress_test(&ledger, &prices, &settings, &categories, &clock())
        .await
        .unwrap();

    let replay = report.historical_replay.as_ref().unwrap();
    let benchmark_return = 0.95_f64.powi(7) - 1.0;
    match replay.scenario {
        StressScenario::HistoricalReplay {
            first_day,
            last_day,
            benchmark_return: found,
        } => {
            assert_eq!((first_day, last_day), (june(9), june(16)));
            assert_near(found, benchmark_return);
        }
        ref other => panic!("{other:?}"),
    }
    let (btc, method) = shock_of(replay, "BTC");
    assert_eq!(method, ShockMethod::Historical);
    assert_near(btc, benchmark_return);
    let (aaa, method) = shock_of(replay, "AAA");
    assert_eq!(method, ShockMethod::Historical);
    assert_near(aaa, 0.8_f64.powi(7) - 1.0);
    let (ccc, method) = shock_of(replay, "CCC");
    assert_eq!(method, ShockMethod::BetaProxy);
    assert_near(ccc, 2.0 * benchmark_return);
    let (zzz, method) = shock_of(replay, "ZZZ");
    assert_eq!(method, ShockMethod::AssumedBetaOne);
    assert_near(zzz, benchmark_return);
    assert_eq!(shock_of(replay, "STB"), (0.0, ShockMethod::Stable));
    assert_reconciles(replay, report.priced_value);
}

#[tokio::test]
async fn without_benchmark_history_the_replay_is_unavailable_and_betas_are_assumed() {
    let ledger = ledger_with(vec![
        deposit("1000", june(1)),
        buy("AAA", "10", "10", june(1)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    seed_hourly(&prices, "AAA", &[(at_hour(june(28), 11), "10")]).await;
    let settings = settings_with("BTC", &[], &[]).await;

    let report = stress_test(
        &ledger,
        &prices,
        &settings,
        &InMemoryCategoryStore::default(),
        &clock(),
    )
    .await
    .unwrap();

    assert_eq!(report.historical_replay, Err(Undefined::NoHistory));
    let first = &report.scenarios[0];
    assert_eq!(shock_of(first, "AAA"), (-0.1, ShockMethod::AssumedBetaOne));
    assert_eq!(first.impact_usd, decimal("-10"));
    assert_eq!(
        first.impact_ratio.and_then(|ratio| ratio.to_f64()),
        Some(-0.01)
    );
}

#[tokio::test]
async fn an_extreme_beta_falls_back_to_one_and_every_shock_stays_bounded() {
    let ledger = ledger_with(vec![
        deposit("100000", date(4, 1)),
        buy("BTC", "1", "1000", date(4, 1)),
        buy("AAA", "10", "100", date(4, 1)),
        buy("MOON", "10", "1", date(4, 1)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    for (asset, even, odd) in [
        ("BTC", "1000.00001", "1000"),
        ("AAA", "100", "110"),
        ("MOON", "1", "1000"),
    ] {
        let closes: Vec<(NaiveDate, String)> = date(4, 1)
            .iter_days()
            .take_while(|day| *day <= june(27))
            .map(|day| {
                let close = if day.ordinal() % 2 == 0 { even } else { odd };
                (day, close.to_string())
            })
            .collect();
        seed_daily(&prices, asset, &closes).await;
    }
    let settings = settings_with("BTC", &[], &[]).await;

    let report = stress_test(
        &ledger,
        &prices,
        &settings,
        &InMemoryCategoryStore::default(),
        &clock(),
    )
    .await
    .unwrap();

    assert_eq!(report.scenarios.len(), 4);
    for result in &report.scenarios[..3] {
        let StressScenario::BenchmarkShock { benchmark_shock } = result.scenario else {
            panic!("{:?}", result.scenario);
        };
        for asset in ["AAA", "MOON"] {
            assert_eq!(
                shock_of(result, asset),
                (benchmark_shock, ShockMethod::AssumedBetaOne)
            );
        }
        assert!(result.assets.iter().all(|row| row.beta.is_none()));
        assert_reconciles(result, report.priced_value);
    }
    assert_reconciles(&report.scenarios[3], report.priced_value);
    let replay = report.historical_replay.as_ref().unwrap();
    assert_eq!(
        shock_of(replay, "MOON"),
        (MAX_STRESS_GAIN, ShockMethod::Historical)
    );
    let (aaa, method) = shock_of(replay, "AAA");
    assert_eq!(method, ShockMethod::Historical);
    assert_near(aaa, 0.1);
    assert_reconciles(replay, report.priced_value);
}

#[tokio::test]
async fn intraday_swap_cash_flows_cancel_without_creating_false_24h_pnl() {
    let intraday_swap = EventDraft {
        event_type: EventType::Swap,
        asset: Some("AAA".to_string()),
        quantity: Some(decimal("5")),
        price_usd: None,
        amount_usd: decimal("550"),
        fee_usd: decimal("5"),
        note: None,
        reverses_seq: None,
        occurred_at: at_hour(june(28), 9),
        source: "manual".to_string(),
        to_asset: Some("BBB".to_string()),
        to_quantity: Some(decimal("10")),
    };
    let ledger = ledger_with(vec![
        deposit("2000", june(1)),
        buy("AAA", "10", "100", june(1)),
        intraday_swap,
    ])
    .await;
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
    seed_hourly(
        &prices,
        "BBB",
        &[
            (at_hour(june(27), 11), "54.5"),
            (at_hour(june(28), 11), "54.5"),
        ],
    )
    .await;
    let settings = settings_with("BTC", &[], &[]).await;

    let stats = asset_market_stats(&ledger, &prices, &settings, &clock())
        .await
        .unwrap();
    let overview = performance_overview(&ledger, &prices, &settings, &clock())
        .await
        .unwrap();

    let aaa = stats_of(&stats, "AAA");
    assert_eq!(aaa.pnl_24h_usd, Some(decimal("95")));
    let bbb = stats_of(&stats, "BBB");
    assert_eq!(bbb.pnl_24h_usd, Some(Decimal::ZERO));
    let day = overview
        .periods
        .iter()
        .find(|period| period.period == PerformancePeriod::Day)
        .unwrap();
    let price_pnl = day.change_usd.clone().unwrap() - day.net_flow_usd.clone().unwrap();
    let pnl_sum: Decimal = stats.iter().filter_map(|row| row.pnl_24h_usd).sum();
    assert_eq!(price_pnl, decimal("95"));
    assert_eq!(pnl_sum, price_pnl);
}
