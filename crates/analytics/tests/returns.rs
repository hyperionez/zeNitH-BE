use analytics::{
    annualized_return, annualized_volatility, equity_curve, max_drawdown, total_return,
};

const SAMPLE_RETURNS: [f64; 4] = [0.10, -0.05, 0.02, -0.03];

fn assert_close(actual: f64, expected: f64) {
    let tolerance = 1e-9 * expected.abs().max(1.0);
    assert!(
        (actual - expected).abs() <= tolerance,
        "actual {actual} differs from expected {expected}"
    );
}

#[test]
fn equity_curve_starts_at_one_and_compounds() {
    let curve = equity_curve(&SAMPLE_RETURNS);
    let expected = [1.0, 1.10, 1.045, 1.0659, 1.033923];
    assert_eq!(curve.len(), expected.len());
    for (actual, expected) in curve.iter().zip(expected) {
        assert_close(*actual, expected);
    }
}

#[test]
fn equity_curve_of_no_returns_is_only_the_start() {
    assert_eq!(equity_curve(&[]), vec![1.0]);
}

#[test]
fn total_return_compounds_instead_of_summing() {
    assert_close(total_return(&SAMPLE_RETURNS), 0.033923);
    assert_close(total_return(&[0.10, -0.10]), -0.01);
    assert_close(total_return(&[]), 0.0);
}

#[test]
fn annualized_return_scales_to_a_year_of_days() {
    assert!(annualized_return(&[-0.10]).is_some());
    let expected = 1.033923_f64.powf(365.0 / 4.0) - 1.0;
    assert_close(annualized_return(&SAMPLE_RETURNS).unwrap(), expected);
}

#[test]
fn annualized_return_is_undefined_without_data_or_after_total_loss() {
    assert_eq!(annualized_return(&[]), None);
    assert_eq!(annualized_return(&[-1.0]), None);
    assert_eq!(annualized_return(&[0.5, -1.5]), None);
}

#[test]
fn annualized_volatility_uses_sample_standard_deviation() {
    let expected = (0.0134_f64 / 3.0).sqrt() * 365.0_f64.sqrt();
    assert_close(annualized_volatility(&SAMPLE_RETURNS).unwrap(), expected);

    let your_variant = (0.0118_f64 / 3.0).sqrt() * 365.0_f64.sqrt();
    assert_close(
        annualized_volatility(&[0.10, -0.05, 0.02, 0.05]).unwrap(),
        your_variant,
    );
}

#[test]
fn annualized_volatility_needs_at_least_two_days() {
    assert_eq!(annualized_volatility(&[]), None);
    assert_eq!(annualized_volatility(&[0.03]), None);
}

#[test]
fn constant_returns_have_zero_volatility() {
    assert_close(annualized_volatility(&[0.01, 0.01, 0.01]).unwrap(), 0.0);
}

#[test]
fn max_drawdown_measures_the_deepest_fall_from_a_peak() {
    assert_close(max_drawdown(&SAMPLE_RETURNS), 1.033923 / 1.10 - 1.0);
    assert_close(max_drawdown(&[0.10, -0.05, 0.02, 0.05]), -0.05);
}

#[test]
fn max_drawdown_counts_a_loss_on_the_first_day() {
    assert_close(max_drawdown(&[-0.20, 0.10]), -0.20);
}

#[test]
fn max_drawdown_is_zero_when_equity_never_falls() {
    assert_close(max_drawdown(&[0.01, 0.02]), 0.0);
    assert_close(max_drawdown(&[]), 0.0);
}
