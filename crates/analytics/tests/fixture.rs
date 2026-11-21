use analytics::{
    annualized_return, annualized_volatility, best_day, beta, calmar_ratio,
    conditional_value_at_risk, correlation, diversification_ratio, effective_position_count,
    equity_curve, herfindahl_index, information_ratio, jensen_alpha, largest_weight, max_drawdown,
    portfolio_returns, positive_day_ratio, risk_contributions, sharpe_ratio, sortino_ratio,
    total_return, tracking_error, treynor_ratio, value_at_risk, worst_day, PERIODS_PER_YEAR,
};
use serde_json::Value;
use std::collections::HashMap;

fn number(value: &Value, context: &str) -> f64 {
    let Some(number) = value.as_f64() else {
        panic!("{context}: expected a number, got {value}");
    };
    number
}

fn series(value: &Value, context: &str) -> Vec<f64> {
    let Some(values) = value.as_array() else {
        panic!("{context}: expected an array, got {value}");
    };
    values.iter().map(|value| number(value, context)).collect()
}

fn matrix(value: &Value, context: &str) -> Vec<Vec<f64>> {
    let Some(rows) = value.as_array() else {
        panic!("{context}: expected an array of arrays, got {value}");
    };
    rows.iter().map(|row| series(row, context)).collect()
}

fn assert_close(name: &str, actual: f64, expected: f64) {
    let tolerance = 1e-9 * expected.abs().max(1.0);
    assert!(
        (actual - expected).abs() <= tolerance,
        "{name}: Rust {actual} differs from oracle {expected}"
    );
}

fn assert_scalar(name: &str, actual: Option<f64>, expected: &Value) {
    match (actual, expected) {
        (None, Value::Null) => {}
        (Some(actual), Value::Number(_)) => assert_close(name, actual, number(expected, name)),
        (actual, expected) => panic!("{name}: Rust {actual:?}, oracle {expected}"),
    }
}

fn assert_series(name: &str, actual: Option<Vec<f64>>, expected: &Value) {
    match (actual, expected) {
        (None, Value::Null) => {}
        (Some(actual), Value::Array(_)) => {
            let expected = series(expected, name);
            assert_eq!(actual.len(), expected.len(), "{name}: length");
            for (actual, expected) in actual.into_iter().zip(expected) {
                assert_close(name, actual, expected);
            }
        }
        (actual, expected) => panic!("{name}: Rust {actual:?}, oracle {expected}"),
    }
}

fn check_case(case: &Value) {
    let Some(name) = case["name"].as_str() else {
        panic!("case without a name: {case}");
    };
    let Some(function) = case["function"].as_str() else {
        panic!("{name}: case without a function");
    };
    let inputs = &case["inputs"];
    let expected = &case["expected"];
    let returns = || series(&inputs["daily_returns"], name);
    let benchmark = || series(&inputs["benchmark_returns"], name);
    let rate = || number(&inputs["annual_risk_free_rate"], name);
    let assets = || matrix(&inputs["asset_returns"], name);
    let weights = || series(&inputs["weights"], name);

    match function {
        "equity_curve" => assert_series(name, Some(equity_curve(&returns())), expected),
        "total_return" => assert_scalar(name, Some(total_return(&returns())), expected),
        "annualized_return" => assert_scalar(name, annualized_return(&returns()), expected),
        "annualized_volatility" => assert_scalar(name, annualized_volatility(&returns()), expected),
        "max_drawdown" => assert_scalar(name, Some(max_drawdown(&returns())), expected),
        "sharpe_ratio" => assert_scalar(name, sharpe_ratio(&returns(), rate()), expected),
        "sortino_ratio" => assert_scalar(name, sortino_ratio(&returns(), rate()), expected),
        "calmar_ratio" => assert_scalar(name, calmar_ratio(&returns()), expected),
        "value_at_risk" => assert_scalar(name, value_at_risk(&returns()), expected),
        "conditional_value_at_risk" => {
            assert_scalar(name, conditional_value_at_risk(&returns()), expected)
        }
        "best_day" => assert_scalar(name, best_day(&returns()), expected),
        "worst_day" => assert_scalar(name, worst_day(&returns()), expected),
        "positive_day_ratio" => assert_scalar(name, positive_day_ratio(&returns()), expected),
        "beta" => assert_scalar(name, beta(&returns(), &benchmark()), expected),
        "correlation" => assert_scalar(name, correlation(&returns(), &benchmark()), expected),
        "jensen_alpha" => assert_scalar(
            name,
            jensen_alpha(&returns(), &benchmark(), rate()),
            expected,
        ),
        "tracking_error" => assert_scalar(name, tracking_error(&returns(), &benchmark()), expected),
        "information_ratio" => {
            assert_scalar(name, information_ratio(&returns(), &benchmark()), expected)
        }
        "treynor_ratio" => assert_scalar(
            name,
            treynor_ratio(&returns(), &benchmark(), rate()),
            expected,
        ),
        "portfolio_returns" => {
            assert_series(name, portfolio_returns(&assets(), &weights()), expected)
        }
        "risk_contributions" => {
            assert_series(name, risk_contributions(&assets(), &weights()), expected)
        }
        "diversification_ratio" => {
            assert_scalar(name, diversification_ratio(&assets(), &weights()), expected)
        }
        "herfindahl_index" => assert_scalar(name, herfindahl_index(&weights()), expected),
        "effective_position_count" => {
            assert_scalar(name, effective_position_count(&weights()), expected)
        }
        "largest_weight" => assert_scalar(name, largest_weight(&weights()), expected),
        unknown => panic!("{name}: unknown function {unknown}"),
    }
}

const V1_FIXTURE: &str = include_str!("../../../spec/fixtures/analytics-v1.json");
const V2_FIXTURE: &str = include_str!("../../../spec/fixtures/analytics-v2.json");
const IDS_CHANGED_IN_V2: [&str; 6] = [
    "all-negative/herfindahl_index",
    "all-zero/herfindahl_index",
    "empty/herfindahl_index",
    "short-position/effective_position_count",
    "short-position/herfindahl_index",
    "short-position/largest_weight",
];

fn fixture_cases(fixture_json: &str, version: u64, case_count: usize) -> Vec<Value> {
    let fixture: Value = match serde_json::from_str(fixture_json) {
        Ok(fixture) => fixture,
        Err(error) => panic!("fixture v{version} is not valid JSON: {error}"),
    };
    assert_eq!(fixture["version"].as_u64(), Some(version));
    assert_eq!(fixture["periods_per_year"].as_f64(), Some(PERIODS_PER_YEAR));
    let Some(cases) = fixture["cases"].as_array() else {
        panic!("fixture v{version} has no case list");
    };
    let cases = cases.clone();
    assert_eq!(cases.len(), case_count);
    cases
}

fn case_name(case: &Value) -> &str {
    let Some(name) = case["name"].as_str() else {
        panic!("case without a name: {case}");
    };
    name
}

#[test]
fn analytics_match_python_oracle_v2() {
    for case in &fixture_cases(V2_FIXTURE, 2, 226) {
        check_case(case);
    }
}

#[test]
fn analytics_match_python_oracle_v1_where_v2_agrees() {
    let v1_cases = fixture_cases(V1_FIXTURE, 1, 214);
    let v2_cases = fixture_cases(V2_FIXTURE, 2, 226);
    let v2_expected: HashMap<&str, &Value> = v2_cases
        .iter()
        .map(|case| (case_name(case), &case["expected"]))
        .collect();
    let (changed, agreed): (Vec<&Value>, Vec<&Value>) = v1_cases.iter().partition(|case| {
        v2_expected
            .get(case_name(case))
            .is_some_and(|expected| **expected != case["expected"])
    });
    let mut changed_ids: Vec<&str> = changed.into_iter().map(case_name).collect();
    changed_ids.sort_unstable();
    assert_eq!(changed_ids, IDS_CHANGED_IN_V2);

    for case in agreed {
        check_case(case);
    }
}
