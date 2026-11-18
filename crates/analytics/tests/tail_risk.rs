use analytics::{
    best_day, conditional_value_at_risk, positive_day_ratio, value_at_risk, worst_day,
};

const SAMPLE_RETURNS: [f64; 10] = [
    0.03, -0.04, 0.01, -0.01, 0.02, -0.06, 0.00, 0.05, -0.02, 0.01,
];
const CRASH_RETURNS: [f64; 10] = [
    0.03, -0.04, 0.01, -0.01, 0.02, -0.30, 0.00, 0.05, -0.02, 0.01,
];
const RISING_RETURNS: [f64; 3] = [0.01, 0.02, 0.03];
const FLAT_DAY_RETURNS: [f64; 4] = [0.02, 0.0, -0.01, 0.0];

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
fn value_at_risk_interpolates_between_the_two_worst_days() {
    assert_close(value_at_risk(&SAMPLE_RETURNS), 0.051);
}

#[test]
fn value_at_risk_moves_with_a_single_extreme_day() {
    assert_close(value_at_risk(&CRASH_RETURNS), 0.183);
}

#[test]
fn value_at_risk_of_a_single_day_is_its_loss() {
    assert_close(value_at_risk(&[-0.05]), 0.05);
}

#[test]
fn value_at_risk_is_negative_when_every_day_gains() {
    assert_close(value_at_risk(&RISING_RETURNS), -0.011);
}

#[test]
fn conditional_value_at_risk_averages_days_beyond_the_cutoff() {
    assert_close(conditional_value_at_risk(&SAMPLE_RETURNS), 0.06);
    assert_close(conditional_value_at_risk(&CRASH_RETURNS), 0.30);
    assert_close(conditional_value_at_risk(&RISING_RETURNS), -0.01);
}

#[test]
fn conditional_value_at_risk_includes_days_equal_to_the_cutoff() {
    assert_close(conditional_value_at_risk(&[-0.05, -0.05, 0.01, 0.02]), 0.05);
    assert_close(conditional_value_at_risk(&FLAT_DAY_RETURNS), 0.01);
}

#[test]
fn conditional_value_at_risk_of_a_single_day_is_its_loss() {
    assert_close(conditional_value_at_risk(&[-0.05]), 0.05);
}

#[test]
fn best_and_worst_day_keep_their_sign() {
    assert_close(best_day(&SAMPLE_RETURNS), 0.05);
    assert_close(worst_day(&SAMPLE_RETURNS), -0.06);
    assert_close(worst_day(&RISING_RETURNS), 0.01);
}

#[test]
fn positive_day_ratio_excludes_flat_days() {
    assert_close(positive_day_ratio(&SAMPLE_RETURNS), 0.5);
    assert_close(positive_day_ratio(&FLAT_DAY_RETURNS), 0.25);
    assert_close(positive_day_ratio(&RISING_RETURNS), 1.0);
}

#[test]
fn tail_metrics_are_undefined_without_data() {
    assert_eq!(value_at_risk(&[]), None);
    assert_eq!(conditional_value_at_risk(&[]), None);
    assert_eq!(best_day(&[]), None);
    assert_eq!(worst_day(&[]), None);
    assert_eq!(positive_day_ratio(&[]), None);
}

#[test]
fn conditional_value_at_risk_averages_every_day_beyond_the_cutoff() {
    let mut returns = vec![-0.08, -0.04, -0.03];
    returns.extend([0.01; 27]);
    assert_close(value_at_risk(&returns), 0.0355);
    assert_close(conditional_value_at_risk(&returns), 0.06);
}
