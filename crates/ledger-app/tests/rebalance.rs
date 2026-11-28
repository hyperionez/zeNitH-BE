use ledger_app::{
    rebalance_plan, AppError, InMemoryLedgerStore, InMemoryPriceStore, RebalanceLeg, RebalancePlan,
    RebalanceSkip, USD_CASH_ASSET,
};
use rust_decimal::Decimal;

mod dashboard_support;

use dashboard_support::{
    at_hour, buy, clock, decimal, deposit, june, ledger_with, seed_hourly, settings_with,
};

async fn priced_ledger() -> (InMemoryLedgerStore, InMemoryPriceStore) {
    let ledger = ledger_with(vec![
        deposit("1000", june(1)),
        buy("AAA", "3", "100", june(1)),
        buy("BBB", "30", "10", june(1)),
        buy("CCC", "1", "50", june(1)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    for (asset, close) in [("AAA", "100"), ("BBB", "10"), ("CCC", "50")] {
        seed_hourly(&prices, asset, &[(at_hour(june(28), 11), close)]).await;
    }
    (ledger, prices)
}

fn leg<'plan>(plan: &'plan RebalancePlan, asset: &str) -> &'plan RebalanceLeg {
    plan.legs
        .iter()
        .find(|leg| leg.asset == asset)
        .unwrap_or_else(|| panic!("{asset} tidak ada"))
}

#[tokio::test]
async fn executing_every_trade_brings_each_weight_to_its_target() {
    let (ledger, prices) = priced_ledger().await;
    let settings = settings_with(
        "BTC",
        &[("AAA", "0.5"), ("BBB", "0.2"), ("USDT", "0.1")],
        &[],
    )
    .await;

    let plan = rebalance_plan(&ledger, &prices, &settings, &clock(), Decimal::ZERO)
        .await
        .unwrap();

    assert_eq!(plan.priced_value, decimal("1000"));
    assert_eq!(
        plan.legs
            .iter()
            .map(|leg| leg.asset.as_str())
            .collect::<Vec<_>>(),
        vec!["AAA", "BBB", "CCC", USD_CASH_ASSET]
    );
    let aaa = leg(&plan, "AAA");
    assert_eq!(aaa.value_delta, Some(decimal("200")));
    assert_eq!(aaa.quantity_delta, Some(decimal("2")));
    assert_eq!(leg(&plan, "BBB").quantity_delta, Some(decimal("-10")));
    let ccc = leg(&plan, "CCC");
    assert_eq!(ccc.target_weight, Decimal::ZERO);
    assert_eq!(ccc.quantity_delta, Some(decimal("-1")));
    let cash = leg(&plan, USD_CASH_ASSET);
    assert_eq!(cash.target_weight, decimal("0.3"));
    assert_eq!(cash.value_delta, Some(decimal("-50")));
    assert_eq!(plan.cash_after, decimal("300"));
    for leg in &plan.legs {
        assert_eq!(leg.skipped, None, "{leg:?}");
        let after = leg.current_value.unwrap() + leg.value_delta.unwrap();
        assert_eq!(after / plan.priced_value, leg.target_weight, "{leg:?}");
        if let (Some(price), Some(quantity_delta)) = (leg.price, leg.quantity_delta) {
            assert_eq!(quantity_delta * price, leg.value_delta.unwrap());
        }
    }
}

#[tokio::test]
async fn trades_below_the_threshold_are_skipped_and_stay_in_cash() {
    let (ledger, prices) = priced_ledger().await;
    let settings = settings_with(
        "BTC",
        &[("AAA", "0.5"), ("BBB", "0.2"), ("USDT", "0.1")],
        &[],
    )
    .await;

    let plan = rebalance_plan(&ledger, &prices, &settings, &clock(), decimal("75"))
        .await
        .unwrap();

    let ccc = leg(&plan, "CCC");
    assert_eq!(ccc.skipped, Some(RebalanceSkip::BelowThreshold));
    assert_eq!(ccc.value_delta, Some(decimal("-50")));
    assert_eq!(leg(&plan, "BBB").skipped, None);
    assert_eq!(
        leg(&plan, USD_CASH_ASSET).value_delta,
        Some(decimal("-100"))
    );
    assert_eq!(plan.cash_after, decimal("250"));
}

#[tokio::test]
async fn unpriced_assets_are_skipped_and_their_target_share_stays_in_cash() {
    let ledger = ledger_with(vec![
        deposit("1000", june(1)),
        buy("AAA", "5", "100", june(1)),
        buy("NOPE", "10", "10", june(1)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    seed_hourly(&prices, "AAA", &[(at_hour(june(28), 11), "100")]).await;
    let settings = settings_with("BTC", &[("AAA", "0.5"), ("LIT", "0.1")], &[]).await;

    let plan = rebalance_plan(&ledger, &prices, &settings, &clock(), Decimal::ZERO)
        .await
        .unwrap();

    assert_eq!(plan.priced_value, decimal("900"));
    assert_eq!(plan.unpriced_assets, vec!["NOPE".to_string()]);
    assert_eq!(leg(&plan, "AAA").quantity_delta, Some(decimal("-0.5")));
    for asset in ["LIT", "NOPE"] {
        let unpriced = leg(&plan, asset);
        assert_eq!(unpriced.skipped, Some(RebalanceSkip::Unpriced));
        assert_eq!(unpriced.value_delta, None);
        assert_eq!(unpriced.quantity_delta, None);
    }
    assert_eq!(plan.cash_after, decimal("450"));
}

#[tokio::test]
async fn invalid_thresholds_and_an_empty_portfolio_are_handled() {
    let (ledger, prices) = priced_ledger().await;
    let settings = settings_with("BTC", &[("AAA", "1")], &[]).await;

    let negative = rebalance_plan(&ledger, &prices, &settings, &clock(), decimal("-1")).await;
    assert!(
        matches!(negative, Err(AppError::InvalidQuery(_))),
        "{negative:?}"
    );

    let empty = rebalance_plan(
        &InMemoryLedgerStore::default(),
        &prices,
        &settings,
        &clock(),
        Decimal::ZERO,
    )
    .await
    .unwrap();
    assert_eq!(empty.priced_value, Decimal::ZERO);
    let aaa = leg(&empty, "AAA");
    assert_eq!(aaa.current_weight, None);
    assert_eq!(aaa.value_delta, Some(Decimal::ZERO));
    assert_eq!(empty.cash_after, Decimal::ZERO);
}

#[tokio::test]
async fn buys_beyond_the_cash_freed_by_executed_sells_are_scaled_down_and_marked() {
    let ledger = ledger_with(vec![
        deposit("1000", june(1)),
        buy("AAA", "4", "100", june(1)),
        buy("BBB", "3", "100", june(1)),
        buy("CCC", "3", "100", june(1)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    for asset in ["AAA", "BBB", "CCC"] {
        seed_hourly(&prices, asset, &[(at_hour(june(28), 11), "100")]).await;
    }
    let settings = settings_with(
        "BTC",
        &[("AAA", "0.6"), ("BBB", "0.2"), ("CCC", "0.2")],
        &[],
    )
    .await;

    let plan = rebalance_plan(&ledger, &prices, &settings, &clock(), decimal("150"))
        .await
        .unwrap();

    for asset in ["BBB", "CCC"] {
        assert_eq!(
            leg(&plan, asset).skipped,
            Some(RebalanceSkip::BelowThreshold)
        );
    }
    let aaa = leg(&plan, "AAA");
    assert!(aaa.scaled_to_cash);
    assert_eq!(aaa.skipped, Some(RebalanceSkip::BelowThreshold));
    assert_eq!(aaa.value_delta, Some(Decimal::ZERO));
    assert_eq!(aaa.quantity_delta, Some(Decimal::ZERO));
    assert_eq!(plan.cash_after, Decimal::ZERO);
}

#[tokio::test]
async fn a_partial_cash_shortfall_scales_every_buy_by_the_same_share() {
    let ledger = ledger_with(vec![
        deposit("1000", june(1)),
        buy("AAA", "1", "100", june(1)),
        buy("BBB", "4", "100", june(1)),
        buy("CCC", "1", "100", june(1)),
        buy("EEE", "4", "100", june(1)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    for asset in ["AAA", "BBB", "CCC", "EEE"] {
        seed_hourly(&prices, asset, &[(at_hour(june(28), 11), "100")]).await;
    }
    let settings = settings_with(
        "BTC",
        &[
            ("AAA", "0.3"),
            ("BBB", "0.3"),
            ("CCC", "0.3"),
            ("EEE", "0.1"),
        ],
        &[],
    )
    .await;

    let plan = rebalance_plan(&ledger, &prices, &settings, &clock(), decimal("150"))
        .await
        .unwrap();

    assert_eq!(
        leg(&plan, "BBB").skipped,
        Some(RebalanceSkip::BelowThreshold)
    );
    let eee = leg(&plan, "EEE");
    assert_eq!(eee.value_delta, Some(decimal("-300")));
    assert!(!eee.scaled_to_cash);
    for asset in ["AAA", "CCC"] {
        let scaled = leg(&plan, asset);
        assert!(scaled.scaled_to_cash, "{asset}");
        assert_eq!(scaled.value_delta, Some(decimal("150")), "{asset}");
        assert_eq!(scaled.quantity_delta, Some(decimal("1.5")), "{asset}");
    }
    assert_eq!(plan.cash_after, Decimal::ZERO);
    assert!(!leg(&plan, USD_CASH_ASSET).scaled_to_cash);
}

#[tokio::test]
async fn a_trade_exactly_at_the_threshold_is_executed() {
    let (ledger, prices) = priced_ledger().await;
    let settings = settings_with("BTC", &[("AAA", "0.5"), ("BBB", "0.3")], &[]).await;

    let plan = rebalance_plan(&ledger, &prices, &settings, &clock(), decimal("200"))
        .await
        .unwrap();

    let aaa = leg(&plan, "AAA");
    assert_eq!(aaa.value_delta, Some(decimal("200")));
    assert_eq!(aaa.skipped, None);
    assert!(!aaa.scaled_to_cash);
    assert_eq!(
        leg(&plan, "CCC").skipped,
        Some(RebalanceSkip::BelowThreshold)
    );
    assert_eq!(plan.cash_after, decimal("150"));
}

#[tokio::test]
async fn a_priced_target_not_yet_held_is_bought_and_every_leg_shows_its_price_age() {
    let (ledger, prices) = priced_ledger().await;
    seed_hourly(&prices, "DDD", &[(at_hour(june(28), 11), "25")]).await;
    seed_hourly(&prices, "EEE", &[(at_hour(june(26), 11), "10")]).await;
    let settings = settings_with(
        "BTC",
        &[
            ("AAA", "0.3"),
            ("BBB", "0.3"),
            ("DDD", "0.1"),
            ("EEE", "0.1"),
        ],
        &[],
    )
    .await;

    let plan = rebalance_plan(&ledger, &prices, &settings, &clock(), Decimal::ZERO)
        .await
        .unwrap();

    let ddd = leg(&plan, "DDD");
    assert_eq!(ddd.current_value, Some(Decimal::ZERO));
    assert_eq!(ddd.value_delta, Some(decimal("100")));
    assert_eq!(ddd.quantity_delta, Some(decimal("4")));
    assert_eq!(ddd.skipped, None);
    assert_eq!(ddd.priced_at, Some(at_hour(june(28), 11)));
    assert!(!ddd.stale);
    let eee = leg(&plan, "EEE");
    assert_eq!(eee.priced_at, Some(at_hour(june(26), 11)));
    assert!(eee.stale);
    assert_eq!(leg(&plan, "AAA").priced_at, Some(at_hour(june(28), 11)));
    let cash = leg(&plan, USD_CASH_ASSET);
    assert_eq!((cash.priced_at, cash.stale), (None, false));
    assert!(plan.legs.iter().all(|leg| !leg.scaled_to_cash));
    assert_eq!(plan.cash_after, decimal("200"));
}

async fn hundred_priced(
    holdings: &[(&str, &str)],
    unheld: &[&str],
) -> (InMemoryLedgerStore, InMemoryPriceStore) {
    let mut drafts = vec![deposit("1000", june(1))];
    drafts.extend(
        holdings
            .iter()
            .map(|(asset, quantity)| buy(asset, quantity, "100", june(1))),
    );
    let ledger = ledger_with(drafts).await;
    let prices = InMemoryPriceStore::default();
    for asset in holdings
        .iter()
        .map(|(asset, _)| *asset)
        .chain(unheld.iter().copied())
    {
        seed_hourly(&prices, asset, &[(at_hour(june(28), 11), "100")]).await;
    }
    (ledger, prices)
}

fn executed_buys(plan: &RebalancePlan) -> Vec<Decimal> {
    plan.legs
        .iter()
        .filter(|leg| leg.asset != USD_CASH_ASSET && leg.skipped.is_none())
        .filter_map(|leg| leg.value_delta)
        .filter(|delta| *delta > Decimal::ZERO)
        .collect()
}

#[tokio::test]
async fn a_buy_scaled_below_the_threshold_is_skipped_and_the_rest_go_back_to_full_size() {
    let (ledger, prices) = hundred_priced(
        &[("AAA", "1"), ("BBB", "1"), ("EEE", "6"), ("KKK", "2")],
        &["CCC"],
    )
    .await;
    let settings = settings_with(
        "BTC",
        &[
            ("AAA", "0.4"),
            ("BBB", "0.25"),
            ("CCC", "0.1"),
            ("EEE", "0.14"),
            ("KKK", "0.11"),
        ],
        &[],
    )
    .await;

    let plan = rebalance_plan(&ledger, &prices, &settings, &clock(), decimal("100"))
        .await
        .unwrap();

    assert_eq!(
        leg(&plan, "KKK").skipped,
        Some(RebalanceSkip::BelowThreshold)
    );
    assert_eq!(leg(&plan, "EEE").value_delta, Some(decimal("-460")));
    let ccc = leg(&plan, "CCC");
    assert_eq!(ccc.skipped, Some(RebalanceSkip::BelowThreshold));
    assert!(ccc.scaled_to_cash);
    assert_eq!(ccc.value_delta, Some(decimal("83.63636363")));
    assert_eq!(ccc.quantity_delta, Some(decimal("0.83636364")));
    for (asset, delta) in [("AAA", "300"), ("BBB", "150")] {
        let full = leg(&plan, asset);
        assert_eq!(full.skipped, None, "{asset}");
        assert!(!full.scaled_to_cash, "{asset}");
        assert_eq!(full.value_delta, Some(decimal(delta)), "{asset}");
    }
    assert_eq!(leg(&plan, USD_CASH_ASSET).value_delta, Some(decimal("10")));
    assert_eq!(plan.cash_after, decimal("10"));
}

#[tokio::test]
async fn skipping_a_scaled_buy_rescales_the_rest_until_every_buy_clears_the_threshold() {
    let (ledger, prices) = hundred_priced(
        &[
            ("AAA", "1"),
            ("EEE", "3"),
            ("KK1", "2"),
            ("KK2", "2"),
            ("KK3", "2"),
        ],
        &["BBB", "CCC"],
    )
    .await;
    let settings = settings_with(
        "BTC",
        &[
            ("AAA", "0.5"),
            ("BBB", "0.12"),
            ("CCC", "0.05"),
            ("KK1", "0.11"),
            ("KK2", "0.11"),
            ("KK3", "0.11"),
        ],
        &[],
    )
    .await;

    let plan = rebalance_plan(&ledger, &prices, &settings, &clock(), decimal("100"))
        .await
        .unwrap();

    for asset in ["CCC", "KK1", "KK2", "KK3"] {
        let skipped = leg(&plan, asset);
        assert_eq!(
            skipped.skipped,
            Some(RebalanceSkip::BelowThreshold),
            "{asset}"
        );
        assert!(!skipped.scaled_to_cash, "{asset}");
    }
    let bbb = leg(&plan, "BBB");
    assert_eq!(bbb.skipped, Some(RebalanceSkip::BelowThreshold));
    assert!(bbb.scaled_to_cash);
    assert!(bbb.value_delta.unwrap() < decimal("100"));
    let aaa = leg(&plan, "AAA");
    assert_eq!(aaa.skipped, None);
    assert!(aaa.scaled_to_cash);
    assert_eq!(aaa.value_delta, Some(decimal("300")));
    assert_eq!(aaa.quantity_delta, Some(decimal("3")));
    assert_eq!(leg(&plan, "EEE").value_delta, Some(decimal("-300")));
    assert_eq!(plan.cash_after, Decimal::ZERO);
    assert!(executed_buys(&plan)
        .iter()
        .all(|delta| *delta >= decimal("100")));
}

#[tokio::test]
async fn a_full_exit_sells_exactly_the_held_quantity_even_when_value_rounding_would_oversell() {
    let ledger = ledger_with(vec![
        deposit("100", june(1)),
        buy("AAA", "0.12345678", "100", june(1)),
        buy("BBB", "0.12345678", "1", june(1)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    for (asset, close) in [("AAA", "100"), ("BBB", "0.7")] {
        seed_hourly(&prices, asset, &[(at_hour(june(28), 11), close)]).await;
    }
    let settings = settings_with("BTC", &[], &[]).await;

    let plan = rebalance_plan(&ledger, &prices, &settings, &clock(), Decimal::ZERO)
        .await
        .unwrap();

    for asset in ["AAA", "BBB"] {
        let exit = leg(&plan, asset);
        assert_eq!(exit.target_weight, Decimal::ZERO);
        assert_eq!(
            exit.quantity_delta,
            Some(decimal("-0.12345678")),
            "{exit:?}"
        );
    }
    assert_eq!(leg(&plan, "BBB").value_delta, Some(decimal("-0.08641975")));
}

#[tokio::test]
async fn a_partial_sell_never_sells_more_than_is_held() {
    let ledger = ledger_with(vec![
        deposit("100", june(1)),
        buy("BBB", "0.12345678", "1", june(1)),
    ])
    .await;
    let prices = InMemoryPriceStore::default();
    seed_hourly(&prices, "BBB", &[(at_hour(june(28), 11), "0.7")]).await;
    let settings = settings_with("BTC", &[("BBB", "0.00000000001")], &[]).await;

    let plan = rebalance_plan(&ledger, &prices, &settings, &clock(), Decimal::ZERO)
        .await
        .unwrap();

    let bbb = leg(&plan, "BBB");
    assert_eq!(bbb.value_delta, Some(decimal("-0.08641975")));
    assert_eq!(bbb.quantity_delta, Some(decimal("-0.12345678")));
}
