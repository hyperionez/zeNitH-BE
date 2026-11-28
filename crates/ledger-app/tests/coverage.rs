use ledger_app::{price_coverage, valuation, InMemoryPriceStore};
use rust_decimal::Decimal;

mod dashboard_support;

use dashboard_support::{
    at_hour, buy, clock, decimal, deposit, june, ledger_with, seed_daily_range, seed_hourly, sell,
    settings_with,
};

#[tokio::test]
async fn coverage_reports_prices_stored_history_gaps_and_coin_ids_per_asset() {
    let ledger = ledger_with(vec![
        deposit("1000", june(1)),
        buy("AAA", "1", "10", june(1)),
        buy("LIT", "1", "10", june(1)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    seed_daily_range(&prices, "AAA", june(1), june(27), |_| {
        Some("10".to_string())
    })
    .await;
    seed_daily_range(&prices, "BBB", june(1), june(27), |day| {
        (day != june(10) && day != june(11)).then(|| "5".to_string())
    })
    .await;
    seed_daily_range(&prices, "BTC", june(20), june(27), |_| {
        Some("100".to_string())
    })
    .await;
    let settings = settings_with("BTC", &[("BBB", "0.5")], &[("BBB", "bbb-coin")]).await;

    let coverage = price_coverage(&ledger, &prices, &settings, &clock())
        .await
        .unwrap();

    let assets: Vec<&str> = coverage.iter().map(|row| row.asset.as_str()).collect();
    assert_eq!(assets, vec!["AAA", "BBB", "BTC", "LIT"]);
    let aaa = &coverage[0];
    assert!(aaa.held && !aaa.targeted && !aaa.is_benchmark && aaa.symbol_valid);
    assert!(aaa.has_stored_closes);
    assert_eq!(
        aaa.latest_close.map(|close| close.close),
        Some(decimal("10"))
    );
    assert_eq!(aaa.first_close_day, Some(june(1)));
    assert_eq!(aaa.last_close_day, Some(june(27)));
    assert_eq!(aaa.missing_days, 0);
    assert_eq!(aaa.coin_id, None);
    let bbb = &coverage[1];
    assert!(bbb.targeted && !bbb.held);
    assert_eq!(bbb.missing_days, 2);
    assert_eq!(bbb.coin_id.as_deref(), Some("bbb-coin"));
    let btc = &coverage[2];
    assert!(btc.is_benchmark);
    assert_eq!(btc.first_close_day, Some(june(20)));
    let lit = &coverage[3];
    assert!(lit.held);
    assert!(!lit.has_stored_closes);
    assert_eq!(lit.latest_close, None);
    assert_eq!(lit.first_close_day, None);
    assert_eq!(lit.missing_days, 0);
}

#[tokio::test]
async fn valuation_totals_unrealized_pnl_over_priced_cost_beside_realized_pnl() {
    let ledger = ledger_with(vec![
        deposit("1000", june(1)),
        buy("AAA", "5", "100", june(1)),
        sell("AAA", "1", "120", june(2)),
        buy("NOPE", "10", "5", june(2)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    seed_hourly(&prices, "AAA", &[(at_hour(june(28), 11), "130")]).await;

    let valued = valuation(&ledger, &prices, &clock()).await.unwrap();

    assert_eq!(valued.realized_pnl, decimal("20"));
    assert_eq!(valued.unrealized_pnl, decimal("120"));
    assert_eq!(valued.priced_cost, decimal("400"));
    assert_eq!(valued.unpriced_cost, decimal("50"));
    assert_eq!(valued.unrealized_pnl_ratio, Some(decimal("0.3")));

    let empty = valuation(&ledger_with(vec![]).await, &prices, &clock())
        .await
        .unwrap();
    assert_eq!(empty.unrealized_pnl, Decimal::ZERO);
    assert_eq!(empty.unrealized_pnl_ratio, None);
}

#[tokio::test]
async fn days_after_the_last_stored_close_count_as_missing_through_yesterday() {
    let ledger = ledger_with(vec![
        deposit("1000", june(1)),
        buy("AAA", "1", "10", june(1)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    seed_daily_range(&prices, "AAA", june(1), june(20), |day| {
        (day != june(5)).then(|| "10".to_string())
    })
    .await;
    let settings = settings_with("BTC", &[], &[]).await;

    let coverage = price_coverage(&ledger, &prices, &settings, &clock())
        .await
        .unwrap();

    let aaa = coverage.iter().find(|row| row.asset == "AAA").unwrap();
    assert_eq!(aaa.last_close_day, Some(june(20)));
    assert_eq!(aaa.missing_days, 8);
}

#[tokio::test]
async fn a_non_latin_symbol_is_valid_and_priced_once_its_closes_are_stored() {
    let symbol = "\u{725b}\u{6765}";
    let ledger = ledger_with(vec![
        deposit("1000", june(1)),
        buy(symbol, "100", "1", june(1)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    seed_hourly(&prices, symbol, &[(at_hour(june(28), 11), "2")]).await;
    let settings = settings_with("BTC", &[], &[(symbol, "niulai-sintetis")]).await;

    let coverage = price_coverage(&ledger, &prices, &settings, &clock())
        .await
        .unwrap();
    let valued = valuation(&ledger, &prices, &clock()).await.unwrap();

    let row = coverage.iter().find(|row| row.asset == symbol).unwrap();
    assert!(row.symbol_valid && row.held && row.has_stored_closes);
    assert_eq!(row.coin_id.as_deref(), Some("niulai-sintetis"));
    assert!(valued.unpriced_assets.is_empty());
    assert_eq!(valued.priced_value, decimal("1100"));
}

#[tokio::test]
async fn only_unpriced_holdings_leave_the_unrealized_ratio_undefined() {
    let ledger = ledger_with(vec![
        deposit("1000", june(1)),
        buy("NOPE", "10", "5", june(1)),
    ])
    .await;

    let valued = valuation(&ledger, &InMemoryPriceStore::default(), &clock())
        .await
        .unwrap();

    assert_eq!(valued.priced_cost, Decimal::ZERO);
    assert_eq!(valued.unpriced_cost, decimal("50"));
    assert_eq!(valued.unrealized_pnl, Decimal::ZERO);
    assert_eq!(valued.unrealized_pnl_ratio, None);
}
