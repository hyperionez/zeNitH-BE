use analytics::{
    annualized_volatility, beta, correlation, information_ratio, jensen_alpha, tracking_error,
    treynor_ratio, PERIODS_PER_YEAR,
};

const PORTFOLIO_RETURNS: [f64; 4] = [0.10, -0.05, 0.02, -0.03];
const BENCHMARK_RETURNS: [f64; 4] = [0.05, -0.02, 0.01, -0.02];
const FLAT_BENCHMARK_RETURNS: [f64; 3] = [0.25, 0.25, 0.25];
const THREE_DAY_PORTFOLIO_RETURNS: [f64; 3] = [0.10, -0.05, 0.02];
const MIRRORED_PORTFOLIO_RETURNS: [f64; 4] = [-0.05, 0.05, -0.02, 0.02];
const MIRRORED_BENCHMARK_RETURNS: [f64; 4] = [0.05, -0.05, 0.02, -0.02];
const WIPED_OUT_PORTFOLIO_RETURNS: [f64; 4] = [0.10, -1.0, 0.02, -0.03];
const RISK_FREE_RATE: f64 = 0.0365;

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

fn assert_all_benchmark_metrics_undefined(daily_returns: &[f64], benchmark_returns: &[f64]) {
    assert_eq!(beta(daily_returns, benchmark_returns), None);
    assert_eq!(correlation(daily_returns, benchmark_returns), None);
    assert_eq!(jensen_alpha(daily_returns, benchmark_returns, 0.0), None);
    assert_eq!(tracking_error(daily_returns, benchmark_returns), None);
    assert_eq!(information_ratio(daily_returns, benchmark_returns), None);
    assert_eq!(treynor_ratio(daily_returns, benchmark_returns, 0.0), None);
}

#[test]
fn beta_is_covariance_over_benchmark_variance() {
    assert_close(beta(&PORTFOLIO_RETURNS, &BENCHMARK_RETURNS), 2.0);
}

#[test]
fn correlation_is_pearson_correlation_of_daily_returns() {
    assert_close(
        correlation(&PORTFOLIO_RETURNS, &BENCHMARK_RETURNS),
        0.9925092578236597,
    );
}

#[test]
fn jensen_alpha_is_annualized_excess_return_beyond_beta_exposure() {
    assert_close(
        jensen_alpha(&PORTFOLIO_RETURNS, &BENCHMARK_RETURNS, 0.0),
        0.0,
    );
    assert_close(
        jensen_alpha(&PORTFOLIO_RETURNS, &BENCHMARK_RETURNS, RISK_FREE_RATE),
        0.0365,
    );
}

#[test]
fn tracking_error_annualizes_the_volatility_of_active_returns() {
    assert_close(
        tracking_error(&PORTFOLIO_RETURNS, &BENCHMARK_RETURNS),
        0.6525590650150631,
    );
}

#[test]
fn information_ratio_divides_annual_active_return_by_tracking_error() {
    assert_close(
        information_ratio(&PORTFOLIO_RETURNS, &BENCHMARK_RETURNS),
        2.796681707207413,
    );
}

#[test]
fn treynor_ratio_divides_annual_excess_return_by_beta() {
    assert_close(
        treynor_ratio(&PORTFOLIO_RETURNS, &BENCHMARK_RETURNS, 0.0),
        9.995857668022818,
    );
    assert_close(
        treynor_ratio(&PORTFOLIO_RETURNS, &BENCHMARK_RETURNS, RISK_FREE_RATE),
        9.977607668022818,
    );
}

#[test]
fn portfolio_identical_to_benchmark_has_unit_beta_and_no_active_risk() {
    assert_close(beta(&BENCHMARK_RETURNS, &BENCHMARK_RETURNS), 1.0);
    assert_close(correlation(&BENCHMARK_RETURNS, &BENCHMARK_RETURNS), 1.0);
    assert_close(
        jensen_alpha(&BENCHMARK_RETURNS, &BENCHMARK_RETURNS, 0.0),
        0.0,
    );
    assert_close(tracking_error(&BENCHMARK_RETURNS, &BENCHMARK_RETURNS), 0.0);
    assert_eq!(
        information_ratio(&BENCHMARK_RETURNS, &BENCHMARK_RETURNS),
        None
    );
}

#[test]
fn benchmark_metrics_are_undefined_when_lengths_differ() {
    assert_all_benchmark_metrics_undefined(&PORTFOLIO_RETURNS, &FLAT_BENCHMARK_RETURNS);
}

#[test]
fn benchmark_metrics_are_undefined_with_fewer_than_two_days() {
    assert_all_benchmark_metrics_undefined(&[0.10], &[0.05]);
    assert_all_benchmark_metrics_undefined(&[], &[]);
}

#[test]
fn flat_benchmark_leaves_beta_based_metrics_undefined() {
    let portfolio = &THREE_DAY_PORTFOLIO_RETURNS;
    let benchmark = &FLAT_BENCHMARK_RETURNS;
    assert_eq!(beta(portfolio, benchmark), None);
    assert_eq!(correlation(portfolio, benchmark), None);
    assert_eq!(jensen_alpha(portfolio, benchmark, 0.0), None);
    assert_eq!(treynor_ratio(portfolio, benchmark, 0.0), None);
    assert_close(tracking_error(portfolio, benchmark), 1.4339339826737725);
    assert_close(information_ratio(portfolio, benchmark), -57.696751965571906);
}

#[test]
fn treynor_ratio_is_undefined_for_negative_beta() {
    assert_close(
        beta(&MIRRORED_PORTFOLIO_RETURNS, &MIRRORED_BENCHMARK_RETURNS),
        -1.0,
    );
    assert_eq!(
        treynor_ratio(
            &MIRRORED_PORTFOLIO_RETURNS,
            &MIRRORED_BENCHMARK_RETURNS,
            0.0
        ),
        None
    );
}

#[test]
fn treynor_ratio_is_undefined_when_portfolio_is_wiped_out() {
    assert_close(
        beta(&WIPED_OUT_PORTFOLIO_RETURNS, &BENCHMARK_RETURNS),
        9.196969696969697,
    );
    assert_eq!(
        treynor_ratio(&WIPED_OUT_PORTFOLIO_RETURNS, &BENCHMARK_RETURNS, 0.0),
        None
    );
}

#[test]
fn covariance_of_a_series_with_itself_is_its_variance() {
    let benchmark_variance = 0.0011;
    assert_close(
        annualized_volatility(&BENCHMARK_RETURNS),
        (benchmark_variance * PERIODS_PER_YEAR).sqrt(),
    );
    assert_close(correlation(&BENCHMARK_RETURNS, &BENCHMARK_RETURNS), 1.0);
}

#[test]
fn flat_portfolio_has_zero_beta_and_undefined_correlation() {
    let portfolio = &FLAT_BENCHMARK_RETURNS;
    let benchmark = &THREE_DAY_PORTFOLIO_RETURNS;
    assert_close(beta(portfolio, benchmark), 0.0);
    assert_eq!(correlation(portfolio, benchmark), None);
    assert_eq!(treynor_ratio(portfolio, benchmark, 0.0), None);
    assert_close(jensen_alpha(portfolio, benchmark, 0.0), 91.25);
}
