use analytics::forecast_risk::{
    chi_square_survival, correlation_matrix, coverage_test, empirical_quantile,
    ewma_standardized_residuals, filtered_value_at_risk, portfolio_forecast_variance, EWMA_LAMBDA,
    EWMA_WARMUP_DAYS, MIN_RESIDUALS,
};

fn assert_close(actual: f64, expected: f64, tolerance: f64) {
    assert!(
        (actual - expected).abs() <= tolerance,
        "actual {actual} differs from expected {expected} by {} (tolerance {tolerance})",
        (actual - expected).abs()
    );
}

fn deterministic_returns(length: usize) -> Vec<f64> {
    (0..length)
        .map(|index| (((index * 7) % 11) as f64 - 5.0) * 0.004)
        .collect()
}

#[test]
fn correlation_matrix_is_symmetric_unit_diagonal_and_matches_known_pearson_values() {
    let base = vec![-0.02, -0.01, 0.0, 0.01, 0.02, 0.03];
    let positive_linear: Vec<f64> = base.iter().map(|value| 2.5 * value + 0.01).collect();
    let negative_linear: Vec<f64> = base.iter().map(|value| -3.0 * value + 0.02).collect();
    let centered_base = vec![-2.0, -1.0, 0.0, 0.0, 1.0, 2.0];
    let tilted = vec![-1.0, 0.0, -1.0, 1.0, 0.0, 1.0];

    let matrix = correlation_matrix(&[base.clone(), positive_linear, negative_linear])
        .expect("valid asset returns should produce a correlation matrix");
    assert_eq!(matrix.len(), 3);
    for (row, entries) in matrix.iter().enumerate() {
        assert_eq!(entries.len(), 3);
        assert_close(entries[row], 1.0, 1e-12);
        for (column, value) in entries.iter().enumerate() {
            assert_close(*value, matrix[column][row], 1e-12);
            assert!((*value >= -1.0) && (*value <= 1.0));
        }
    }
    assert_close(matrix[0][1], 1.0, 1e-12);
    assert_close(matrix[0][2], -1.0, 1e-12);
    assert_close(matrix[1][2], -1.0, 1e-12);

    let pair = correlation_matrix(&[centered_base.clone(), tilted.clone()])
        .expect("non-trivial pair should produce a correlation matrix");
    let numerator: f64 = centered_base
        .iter()
        .zip(&tilted)
        .map(|(left, right)| left * right)
        .sum();
    let denom_left = centered_base
        .iter()
        .map(|value| value * value)
        .sum::<f64>()
        .sqrt();
    let denom_right = tilted.iter().map(|value| value * value).sum::<f64>().sqrt();
    let expected = numerator / (denom_left * denom_right);
    assert_close(pair[0][1], expected, 1e-12);
    assert_close(pair[1][0], expected, 1e-12);

    let zero_corr_left = vec![1.0, 1.0, -1.0, -1.0];
    let zero_corr_right = vec![1.0, -1.0, 1.0, -1.0];
    let zero_matrix = correlation_matrix(&[zero_corr_left, zero_corr_right])
        .expect("orthogonal series should produce zero correlation");
    assert_close(zero_matrix[0][1], 0.0, 1e-12);

    assert_eq!(correlation_matrix(&[]), None);
    assert_eq!(correlation_matrix(&[vec![0.01]]), None);
    assert_eq!(correlation_matrix(&[vec![0.01, 0.02], vec![0.01]]), None);
    assert_eq!(correlation_matrix(&[vec![0.05, 0.05, 0.05]]), None);
    assert_eq!(
        correlation_matrix(&[vec![0.01, f64::NAN, 0.02], vec![0.01, 0.02, 0.03]]),
        None
    );
    assert_eq!(correlation_matrix(&[vec![0.01, f64::INFINITY, 0.02]]), None);
}

#[test]
fn portfolio_forecast_variance_matches_manual_double_sum_and_validates_inputs() {
    let single = portfolio_forecast_variance(&[0.8], &[0.04], &[vec![1.0]])
        .expect("single asset variance should succeed");
    assert_close(single, 0.8 * 0.8 * 0.04, 1e-12);

    let weights = [0.6, 0.5, -0.1];
    let variances = [0.0009, 0.0016, 0.0025];
    let correlations = vec![
        vec![1.0, 0.4, -0.25],
        vec![0.4, 1.0, 0.3],
        vec![-0.25, 0.3, 1.0],
    ];
    let actual = portfolio_forecast_variance(&weights, &variances, &correlations)
        .expect("valid three-asset inputs should succeed");

    let mut manual = 0.0;
    for row in 0..weights.len() {
        for column in 0..weights.len() {
            manual += weights[row]
                * weights[column]
                * variances[row].sqrt()
                * variances[column].sqrt()
                * correlations[row][column];
        }
    }
    assert_close(actual, manual, 1e-12);

    let hedged = portfolio_forecast_variance(
        &[0.5, 0.5],
        &[0.04, 0.04],
        &[vec![1.0, -1.0], vec![-1.0, 1.0]],
    )
    .expect("perfectly negatively correlated equal weights should yield zero variance");
    assert_close(hedged, 0.0, 1e-12);

    assert_eq!(portfolio_forecast_variance(&[], &[], &[]), None);
    assert_eq!(
        portfolio_forecast_variance(&[0.5, 0.5], &[0.01], &[vec![1.0, 0.0], vec![0.0, 1.0]]),
        None
    );
    assert_eq!(
        portfolio_forecast_variance(
            &[0.5, 0.5],
            &[0.01, -0.01],
            &[vec![1.0, 0.0], vec![0.0, 1.0]]
        ),
        None
    );
    assert_eq!(
        portfolio_forecast_variance(
            &[0.5, 0.5],
            &[0.01, 0.02],
            &[vec![0.9, 0.0], vec![0.0, 1.0]]
        ),
        None
    );
    assert_eq!(
        portfolio_forecast_variance(
            &[0.5, 0.5],
            &[0.01, 0.02],
            &[vec![1.0, 0.2], vec![0.3, 1.0]]
        ),
        None
    );
    assert_eq!(
        portfolio_forecast_variance(
            &[0.5, 0.5],
            &[0.01, 0.02],
            &[vec![1.0, 1.2], vec![1.2, 1.0]]
        ),
        None
    );
    assert_eq!(
        portfolio_forecast_variance(
            &[0.5, f64::NAN],
            &[0.01, 0.02],
            &[vec![1.0, 0.0], vec![0.0, 1.0]]
        ),
        None
    );
    assert_eq!(
        portfolio_forecast_variance(&[0.5, 0.5], &[0.01, 0.02], &[vec![1.0], vec![0.0, 1.0]]),
        None
    );
    assert_eq!(
        portfolio_forecast_variance(
            &[1.0, 1.0, 1.0],
            &[1.0, 1.0, 1.0],
            &[
                vec![1.0, -0.9, -0.9],
                vec![-0.9, 1.0, -0.9],
                vec![-0.9, -0.9, 1.0],
            ]
        ),
        None
    );
}

#[test]
fn ewma_standardized_residuals_matches_manual_recursion_and_python_reference() {
    assert_eq!(ewma_standardized_residuals(&[]), None);
    assert_eq!(
        ewma_standardized_residuals(&vec![0.01; EWMA_WARMUP_DAYS]),
        None
    );

    let mut non_finite = vec![0.01; EWMA_WARMUP_DAYS + 5];
    non_finite[10] = f64::NAN;
    assert_eq!(ewma_standardized_residuals(&non_finite), None);

    let returns = deterministic_returns(300);
    let residuals = ewma_standardized_residuals(&returns)
        .expect("300 finite daily returns should produce standardized residuals");
    assert_eq!(residuals.len(), 270);
    assert_close(residuals[0], -1.256_561_724_875_086_4, 1e-12);
    assert_close(residuals[269], -0.632_339_033_402_701_3, 1e-12);

    let mut variance = returns[..EWMA_WARMUP_DAYS]
        .iter()
        .map(|value| value * value)
        .sum::<f64>()
        / EWMA_WARMUP_DAYS as f64;
    for (step, value) in returns[EWMA_WARMUP_DAYS..].iter().enumerate() {
        assert_close(residuals[step], value / variance.sqrt(), 1e-12);
        variance = EWMA_LAMBDA * variance + (1.0 - EWMA_LAMBDA) * value * value;
    }

    let mut zero_warmup = vec![0.0; EWMA_WARMUP_DAYS];
    zero_warmup.extend_from_slice(&[0.01, -0.02, 0.03]);
    let shifted = ewma_standardized_residuals(&zero_warmup)
        .expect("zero warmup followed by non-zero returns should emit post-zero residuals");
    let first_variance = (1.0 - EWMA_LAMBDA) * 0.01 * 0.01;
    let second_variance = EWMA_LAMBDA * first_variance + (1.0 - EWMA_LAMBDA) * 0.02 * 0.02;
    assert_eq!(shifted.len(), 2);
    assert_close(shifted[0], -0.02 / first_variance.sqrt(), 1e-12);
    assert_close(shifted[1], 0.03 / second_variance.sqrt(), 1e-12);
}

#[test]
fn empirical_quantile_matches_linear_interpolation_and_validates_inputs() {
    let unsorted = [40.0, 10.0, 50.0, 20.0, 30.0];
    assert_close(empirical_quantile(&unsorted, 0.0).unwrap(), 10.0, 1e-12);
    assert_close(empirical_quantile(&unsorted, 0.25).unwrap(), 20.0, 1e-12);
    assert_close(empirical_quantile(&unsorted, 0.30).unwrap(), 22.0, 1e-12);
    assert_close(empirical_quantile(&unsorted, 0.50).unwrap(), 30.0, 1e-12);
    assert_close(empirical_quantile(&unsorted, 0.75).unwrap(), 40.0, 1e-12);
    assert_close(empirical_quantile(&unsorted, 1.0).unwrap(), 50.0, 1e-12);
    assert_close(empirical_quantile(&[7.5], 0.37).unwrap(), 7.5, 1e-12);

    assert_eq!(empirical_quantile(&[], 0.5), None);
    assert_eq!(empirical_quantile(&unsorted, -0.01), None);
    assert_eq!(empirical_quantile(&unsorted, 1.01), None);
    assert_eq!(empirical_quantile(&unsorted, f64::NAN), None);
    assert_eq!(empirical_quantile(&[1.0, f64::NAN, 2.0], 0.5), None);
}

#[test]
fn filtered_value_at_risk_matches_python_reference_and_validates_inputs() {
    let returns = deterministic_returns(300);
    let residuals = ewma_standardized_residuals(&returns).unwrap();
    assert!(residuals.len() >= MIN_RESIDUALS);

    let var_95 = filtered_value_at_risk(&residuals, 0.0004, 0.95)
        .expect("95% VaR should succeed on 270 residuals");
    assert_close(var_95.value_at_risk, 0.032_522_341_130_124_75, 1e-12);
    assert_close(var_95.expected_shortfall, 0.032_522_812_977_863_12, 1e-12);
    assert!(var_95.expected_shortfall >= var_95.value_at_risk);

    let var_99 = filtered_value_at_risk(&residuals, 0.0004, 0.99)
        .expect("99% VaR should succeed on 270 residuals");
    assert_close(var_99.value_at_risk, 0.032_522_865_384_017_21, 1e-12);
    assert_close(var_99.expected_shortfall, 0.032_522_865_605_760_21, 1e-12);
    assert!(var_99.value_at_risk >= var_95.value_at_risk);
    assert!(var_99.expected_shortfall >= var_99.value_at_risk);

    let positive_residuals = vec![1.5; MIN_RESIDUALS];
    let floored = filtered_value_at_risk(&positive_residuals, 0.0004, 0.95).unwrap();
    assert_close(floored.value_at_risk, 0.0, 1e-12);
    assert_close(floored.expected_shortfall, 0.0, 1e-12);

    assert_eq!(
        filtered_value_at_risk(&residuals[..MIN_RESIDUALS - 1], 0.0004, 0.95),
        None
    );
    assert_eq!(filtered_value_at_risk(&residuals, 0.0, 0.95), None);
    assert_eq!(filtered_value_at_risk(&residuals, -0.0001, 0.95), None);
    assert_eq!(filtered_value_at_risk(&residuals, f64::NAN, 0.95), None);
    assert_eq!(filtered_value_at_risk(&residuals, 0.0004, 0.49), None);
    assert_eq!(filtered_value_at_risk(&residuals, 0.0004, 1.0), None);
    assert_eq!(filtered_value_at_risk(&residuals, 0.0004, f64::NAN), None);
}

struct CoverageCase<'a> {
    label: &'a str,
    violations: &'a [bool],
    kupiec_statistic: f64,
    kupiec_p_value: f64,
    independence_statistic: f64,
    independence_p_value: f64,
    conditional_p_value: f64,
}

#[test]
fn coverage_test_matches_python_reference_and_respects_probability_bounds() {
    assert_eq!(coverage_test(&[], 0.95), None);
    assert_eq!(coverage_test(&[false], 0.95), None);
    assert_eq!(coverage_test(&[false, true], 0.49), None);
    assert_eq!(coverage_test(&[false, true], 1.0), None);
    assert_eq!(coverage_test(&[false, true], f64::NAN), None);

    let mixed: Vec<bool> = (0..100)
        .map(|index| matches!(index, 5 | 19 | 41 | 63 | 88))
        .collect();
    let clustered: Vec<bool> = (0..100).map(|index| (20..=24).contains(&index)).collect();
    let high_rate: Vec<bool> = (0..100).map(|index| index % 5 == 0).collect();
    let zero_hits = vec![false; 50];
    let all_hits = vec![true; 10];

    let cases = [
        CoverageCase {
            label: "mixed_100",
            violations: &mixed,
            kupiec_statistic: 0.0,
            kupiec_p_value: 1.0,
            independence_statistic: 0.532_166_005_448_239_3,
            independence_p_value: 0.465_697_646_711_933_14,
            conditional_p_value: 0.766_375_513_605_664_5,
        },
        CoverageCase {
            label: "clustered_100",
            violations: &clustered,
            kupiec_statistic: 0.0,
            kupiec_p_value: 1.0,
            independence_statistic: 23.519_994_559_910_067,
            independence_p_value: 1.236_223_499_333_307_2e-6,
            conditional_p_value: 7.810_845_979_386_16e-6,
        },
        CoverageCase {
            label: "high_rate_100",
            violations: &high_rate,
            kupiec_statistic: 27.955_733_336_530_13,
            kupiec_p_value: 1.241_226_455_307_211_6e-7,
            independence_statistic: 9.658_055_555_690_439,
            independence_p_value: 0.001_885_230_583_880_816_2,
            conditional_p_value: 6.796_252_727_730_761e-9,
        },
        CoverageCase {
            label: "zero_50",
            violations: &zero_hits,
            kupiec_statistic: 5.129_329_438_755_057,
            kupiec_p_value: 0.023_524_814_497_812_255,
            independence_statistic: 0.0,
            independence_p_value: 1.0,
            conditional_p_value: 0.076_944_975_276_713_19,
        },
        CoverageCase {
            label: "all_10",
            violations: &all_hits,
            kupiec_statistic: 59.914_645_471_079_8,
            kupiec_p_value: 9.906_156_631_635_081e-15,
            independence_statistic: 0.0,
            independence_p_value: 1.0,
            conditional_p_value: 9.765_625_000_000_077e-14,
        },
    ];

    for case in cases {
        let result = coverage_test(case.violations, 0.95).expect("valid coverage test case");
        assert_eq!(result.observations, case.violations.len(), "{}", case.label);
        assert_eq!(
            result.violations,
            case.violations.iter().filter(|hit| **hit).count(),
            "{}",
            case.label
        );
        assert_close(result.kupiec_statistic, case.kupiec_statistic, 1e-11);
        assert_close(result.kupiec_p_value, case.kupiec_p_value, 1e-6);
        assert_close(
            result.independence_statistic,
            case.independence_statistic,
            1e-11,
        );
        assert_close(result.independence_p_value, case.independence_p_value, 1e-6);
        assert_close(result.conditional_p_value, case.conditional_p_value, 1e-11);
        assert!(
            (0.0..=1.0).contains(&result.kupiec_p_value),
            "{}: kupiec_p_value {} outside [0, 1]",
            case.label,
            result.kupiec_p_value
        );
        assert!(
            (0.0..=1.0).contains(&result.independence_p_value),
            "{}: independence_p_value {} outside [0, 1]",
            case.label,
            result.independence_p_value
        );
        assert!(
            (0.0..=1.0).contains(&result.conditional_p_value),
            "{}: conditional_p_value {} outside [0, 1]",
            case.label,
            result.conditional_p_value
        );
    }
}

#[test]
fn chi_square_survival_matches_df1_df2_references_and_probability_bounds() {
    assert_eq!(chi_square_survival(-0.001, 1), None);
    assert_eq!(chi_square_survival(f64::NAN, 1), None);
    assert_eq!(chi_square_survival(f64::INFINITY, 2), None);
    assert_eq!(chi_square_survival(1.0, 0), None);
    assert_eq!(chi_square_survival(1.0, 3), None);

    assert_close(chi_square_survival(0.0, 2).unwrap(), 1.0, 1e-12);
    assert_close(
        chi_square_survival(2.0, 2).unwrap(),
        (-1.0_f64).exp(),
        1e-12,
    );
    assert_close(
        chi_square_survival(5.991_464_547_107_979, 2).unwrap(),
        0.05,
        1e-12,
    );
    assert_close(
        chi_square_survival(9.210_340_371_976_18, 2).unwrap(),
        0.01,
        1e-12,
    );

    let zero_df1 = chi_square_survival(0.0, 1).unwrap();
    assert!(
        (0.0..=1.0).contains(&zero_df1),
        "chi_square_survival(0.0, 1) returned {zero_df1}, outside [0, 1]"
    );
    assert_close(zero_df1, 1.0, 1e-12);
    assert_close(
        chi_square_survival(1.0, 1).unwrap(),
        0.317_310_507_862_914_15,
        1e-6,
    );
    assert_close(
        chi_square_survival(3.841_458_820_694_124, 1).unwrap(),
        0.05,
        1e-6,
    );
    assert_close(
        chi_square_survival(6.634_896_601_021_214_5, 1).unwrap(),
        0.01,
        1e-6,
    );

    for degrees in [1_u8, 2_u8] {
        let mut previous = 1.0_f64;
        for statistic in [0.0, 0.01, 0.5, 1.0, 4.0, 20.0, 100.0] {
            let probability = chi_square_survival(statistic, degrees).unwrap();
            assert!(
                (0.0..=1.0).contains(&probability),
                "df={degrees} stat={statistic} produced {probability}"
            );
            assert!(probability <= previous + 1e-12);
            previous = probability;
        }
    }
}
