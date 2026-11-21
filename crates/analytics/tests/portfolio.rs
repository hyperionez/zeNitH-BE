use analytics::{
    diversification_ratio, effective_position_count, herfindahl_index, largest_weight,
    portfolio_returns, risk_contributions,
};

const BTC_RETURNS: [f64; 4] = [0.05, -0.02, 0.01, -0.02];
const ETH_RETURNS: [f64; 4] = [0.08, -0.04, 0.03, -0.05];
const USDT_RETURNS: [f64; 4] = [0.0; 4];
const MAIN_WEIGHTS: [f64; 3] = [0.5, 0.3, 0.2];
const HEDGE_LONG_RETURNS: [f64; 4] = [0.02, -0.02, 0.02, -0.02];
const HEDGE_SHORT_RETURNS: [f64; 4] = [-0.02, 0.02, -0.02, 0.02];
const NEAR_ZERO_VARIANCE_FIRST_RETURNS: [f64; 2] = [0.02, -0.04];
const NEAR_ZERO_VARIANCE_SECOND_RETURNS: [f64; 2] = [0.02, 0.16];

fn main_asset_returns() -> Vec<Vec<f64>> {
    vec![
        BTC_RETURNS.to_vec(),
        ETH_RETURNS.to_vec(),
        USDT_RETURNS.to_vec(),
    ]
}

fn assert_close(actual: Option<f64>, expected: f64) {
    let Some(actual) = actual else {
        panic!("expected {expected}, got None");
    };
    let tolerance = 1e-9 * expected.abs().max(1.0);
    assert!(
        (actual - expected).abs() <= tolerance,
        "actual {actual} differs from expected {expected}"
    );
}

fn assert_all_close(actual: Option<Vec<f64>>, expected: &[f64]) {
    let Some(actual) = actual else {
        panic!("expected {expected:?}, got None");
    };
    assert_eq!(actual.len(), expected.len(), "length differs: {actual:?}");
    for (actual_value, expected_value) in actual.into_iter().zip(expected) {
        assert_close(Some(actual_value), *expected_value);
    }
}

fn assert_all_asset_metrics_undefined(asset_returns: &[Vec<f64>], weights: &[f64]) {
    assert_eq!(portfolio_returns(asset_returns, weights), None);
    assert_eq!(risk_contributions(asset_returns, weights), None);
    assert_eq!(diversification_ratio(asset_returns, weights), None);
}

#[test]
fn portfolio_returns_are_the_daily_weighted_sum_of_asset_returns() {
    assert_all_close(
        portfolio_returns(&main_asset_returns(), &MAIN_WEIGHTS),
        &[0.049, -0.022, 0.014, -0.025],
    );
}

#[test]
fn risk_contributions_split_portfolio_variance_by_position() {
    assert_all_close(
        risk_contributions(&main_asset_returns(), &MAIN_WEIGHTS),
        &[0.4736408566721582, 0.5263591433278418, 0.0],
    );
}

#[test]
fn risk_contributions_sum_to_one() {
    let contributions = risk_contributions(&main_asset_returns(), &MAIN_WEIGHTS);
    assert_close(contributions.map(|values| values.iter().sum()), 1.0);
}

#[test]
fn diversification_ratio_divides_weighted_asset_volatility_by_portfolio_volatility() {
    assert_close(
        diversification_ratio(&main_asset_returns(), &MAIN_WEIGHTS),
        1.0043789566981463,
    );
}

#[test]
fn concentration_measures_the_weight_distribution() {
    assert_close(herfindahl_index(&MAIN_WEIGHTS), 0.38);
    assert_close(effective_position_count(&MAIN_WEIGHTS), 2.6315789473684212);
    assert_close(largest_weight(&MAIN_WEIGHTS), 0.5);
}

#[test]
fn single_asset_portfolio_carries_all_risk_without_diversification() {
    let asset_returns = vec![BTC_RETURNS.to_vec()];
    let weights = [1.0];
    assert_all_close(portfolio_returns(&asset_returns, &weights), &BTC_RETURNS);
    assert_all_close(risk_contributions(&asset_returns, &weights), &[1.0]);
    assert_close(diversification_ratio(&asset_returns, &weights), 1.0);
    assert_close(herfindahl_index(&weights), 1.0);
    assert_close(effective_position_count(&weights), 1.0);
    assert_close(largest_weight(&weights), 1.0);
}

#[test]
fn perfectly_hedged_portfolio_has_undefined_risk_split_and_diversification() {
    let asset_returns = vec![HEDGE_LONG_RETURNS.to_vec(), HEDGE_SHORT_RETURNS.to_vec()];
    let weights = [0.5, 0.5];
    assert_eq!(
        portfolio_returns(&asset_returns, &weights),
        Some(vec![0.0; 4])
    );
    assert_eq!(risk_contributions(&asset_returns, &weights), None);
    assert_eq!(diversification_ratio(&asset_returns, &weights), None);
}

#[test]
fn near_zero_portfolio_variance_counts_as_zero() {
    let asset_returns = vec![
        NEAR_ZERO_VARIANCE_FIRST_RETURNS.to_vec(),
        NEAR_ZERO_VARIANCE_SECOND_RETURNS.to_vec(),
    ];
    let weights = [0.7, 0.3];
    let portfolio = portfolio_returns(&asset_returns, &weights).unwrap();
    assert_ne!(portfolio[0], portfolio[1]);
    assert!((portfolio[0] - portfolio[1]).abs() < 1e-15);
    assert_eq!(risk_contributions(&asset_returns, &weights), None);
    assert_eq!(diversification_ratio(&asset_returns, &weights), None);
}

#[test]
fn concentration_ignores_zero_and_negative_weights() {
    let with_zero = [0.6, 0.4, 0.0];
    assert_close(herfindahl_index(&with_zero), 0.52);
    assert_close(effective_position_count(&with_zero), 1.923076923076923);
    assert_close(largest_weight(&with_zero), 0.6);

    let with_negative = [0.7, 0.5, -0.2];
    assert_close(herfindahl_index(&with_negative), 37.0 / 72.0);
    assert_close(effective_position_count(&with_negative), 72.0 / 37.0);
    assert_close(largest_weight(&with_negative), 7.0 / 12.0);
}

#[test]
fn concentration_normalizes_weights_that_do_not_sum_to_one() {
    assert_close(herfindahl_index(&[3.0, 1.0]), 0.625);
    assert_close(effective_position_count(&[3.0, 1.0]), 1.6);
    assert_close(largest_weight(&[3.0, 1.0]), 0.75);

    assert_close(herfindahl_index(&[2.0]), 1.0);
    assert_close(effective_position_count(&[2.0]), 1.0);
    assert_close(largest_weight(&[2.0]), 1.0);

    assert_close(herfindahl_index(&[0.2, 0.2]), 0.5);
    assert_close(effective_position_count(&[0.2, 0.2]), 2.0);
    assert_close(largest_weight(&[0.2, 0.2]), 0.5);
}

#[test]
fn concentration_without_positive_weights_is_undefined() {
    for weights in [&[0.0, -0.5][..], &[][..]] {
        assert_eq!(herfindahl_index(weights), None);
        assert_eq!(effective_position_count(weights), None);
        assert_eq!(largest_weight(weights), None);
    }
}

#[test]
fn asset_metrics_are_undefined_when_weight_count_differs_from_asset_count() {
    assert_all_asset_metrics_undefined(&main_asset_returns(), &[0.5, 0.5]);
}

#[test]
fn asset_metrics_are_undefined_when_asset_series_lengths_differ() {
    let asset_returns = vec![BTC_RETURNS.to_vec(), ETH_RETURNS[..3].to_vec()];
    assert_all_asset_metrics_undefined(&asset_returns, &[0.5, 0.5]);
}

#[test]
fn asset_metrics_are_undefined_without_assets() {
    assert_all_asset_metrics_undefined(&[], &[]);
}

#[test]
fn risk_metrics_are_undefined_with_fewer_than_two_days() {
    let asset_returns = vec![vec![0.05], vec![0.08]];
    let weights = [0.5, 0.5];
    assert_eq!(risk_contributions(&asset_returns, &weights), None);
    assert_eq!(diversification_ratio(&asset_returns, &weights), None);
}
