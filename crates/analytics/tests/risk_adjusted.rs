use analytics::{calmar_ratio, sharpe_ratio, sortino_ratio};

const SAMPLE_RETURNS: [f64; 4] = [0.10, -0.05, 0.02, -0.03];
const TREASURY_BILL_RATE: f64 = 0.0365;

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

#[test]
fn sharpe_ratio_divides_mean_return_by_volatility() {
    assert_close(sharpe_ratio(&SAMPLE_RETURNS, 0.0), 2.858608366153848);
}

#[test]
fn sharpe_ratio_subtracts_the_daily_risk_free_rate() {
    assert_close(
        sharpe_ratio(&SAMPLE_RETURNS, TREASURY_BILL_RATE),
        2.8300222824923087,
    );
}

#[test]
fn sharpe_ratio_is_undefined_without_volatility() {
    assert_eq!(sharpe_ratio(&[], 0.0), None);
    assert_eq!(sharpe_ratio(&[0.03], 0.0), None);
    assert_eq!(sharpe_ratio(&[0.25, 0.25, 0.25], 0.0), None);
}

#[test]
fn sortino_ratio_penalizes_only_losing_days() {
    assert_close(sortino_ratio(&SAMPLE_RETURNS, 0.0), 6.5529517372393515);
}

#[test]
fn sortino_ratio_measures_shortfall_against_the_risk_free_rate() {
    assert_close(
        sortino_ratio(&SAMPLE_RETURNS, TREASURY_BILL_RATE),
        6.472192414704517,
    );
    assert_close(
        sortino_ratio(&[0.00005, 0.02], TREASURY_BILL_RATE),
        5363.1746661842,
    );
}

#[test]
fn sortino_ratio_is_defined_for_a_single_losing_day() {
    assert_close(sortino_ratio(&[-0.05], 0.0), -19.1049731745428);
}

#[test]
fn sortino_ratio_is_undefined_without_days_below_target() {
    assert_eq!(sortino_ratio(&[], 0.0), None);
    assert_eq!(sortino_ratio(&[0.02, 0.03, 0.01], 0.0), None);
}

#[test]
fn calmar_ratio_divides_annualized_return_by_max_drawdown() {
    assert_close(calmar_ratio(&SAMPLE_RETURNS), 332.8069807898383);
}

#[test]
fn calmar_ratio_is_zero_when_annualized_return_is_zero() {
    assert_close(calmar_ratio(&[1.0, -0.5]), 0.0);
}

#[test]
fn calmar_ratio_is_undefined_without_drawdown_or_annualized_return() {
    assert_eq!(calmar_ratio(&[]), None);
    assert_eq!(calmar_ratio(&[0.01, 0.02]), None);
    assert_eq!(calmar_ratio(&[-1.0]), None);
}
