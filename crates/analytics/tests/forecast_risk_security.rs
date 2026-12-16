use analytics::forecast_risk::{
    chi_square_survival, correlation_matrix, coverage_test, empirical_quantile,
    ewma_standardized_residuals, filtered_value_at_risk, portfolio_forecast_variance,
    EWMA_WARMUP_DAYS, MIN_RESIDUALS,
};

#[test]
fn correlation_matrix_rejects_empty_mismatched_non_finite_constant_and_overflow_inputs() {
    assert!(correlation_matrix(&[]).is_none());
    assert!(correlation_matrix(&[vec![]]).is_none());
    assert!(correlation_matrix(&[vec![0.01]]).is_none());
    assert!(correlation_matrix(&[vec![0.01, 0.02], vec![0.01]]).is_none());
    assert!(correlation_matrix(&[vec![0.01, f64::NAN]]).is_none());
    assert!(correlation_matrix(&[vec![0.01, f64::INFINITY]]).is_none());
    assert!(correlation_matrix(&[vec![0.01, f64::NEG_INFINITY]]).is_none());
    assert!(correlation_matrix(&[vec![0.05, 0.05, 0.05]]).is_none());

    let overflow_case = correlation_matrix(&[vec![1e200, -1e200], vec![1e200, -1e200]]);
    if let Some(matrix) = overflow_case {
        for row in matrix {
            for value in row {
                assert!(
                    value.is_finite() && (-1.0..=1.0).contains(&value),
                    "correlation_matrix must never emit NaN/Inf on large finite inputs: {value}"
                );
            }
        }
    }

    let max_case = correlation_matrix(&[vec![f64::MAX, f64::MAX], vec![1.0, -1.0]]);
    assert!(
        max_case.is_none(),
        "overflowing mean/deviation on f64::MAX must return None, got: {max_case:?}"
    );
}

#[test]
fn portfolio_forecast_variance_rejects_invalid_and_non_psd_correlation_matrices_and_extreme_inputs()
{
    let id2 = vec![vec![1.0, 0.0], vec![0.0, 1.0]];
    assert!(portfolio_forecast_variance(&[], &[], &[]).is_none());
    assert!(portfolio_forecast_variance(&[0.5], &[0.01, 0.02], &id2).is_none());
    assert!(portfolio_forecast_variance(&[0.5, f64::NAN], &[0.01, 0.02], &id2).is_none());
    assert!(portfolio_forecast_variance(&[0.5, f64::INFINITY], &[0.01, 0.02], &id2).is_none());
    assert!(portfolio_forecast_variance(&[0.5, 0.5], &[-0.01, 0.02], &id2).is_none());
    assert!(portfolio_forecast_variance(&[0.5, 0.5], &[f64::NAN, 0.02], &id2).is_none());
    assert!(portfolio_forecast_variance(&[1e200, 1e200], &[1e200, 1e200], &id2).is_none());

    let bad_matrices = [
        vec![vec![1.0, 0.5], vec![0.2, 1.0]],
        vec![vec![0.9, 0.0], vec![0.0, 1.0]],
        vec![vec![1.0, 1.01], vec![1.01, 1.0]],
        vec![vec![1.0, -1.01], vec![-1.01, 1.0]],
        vec![vec![1.0, f64::NAN], vec![f64::NAN, 1.0]],
        vec![vec![1.0, f64::INFINITY], vec![f64::INFINITY, 1.0]],
        vec![vec![1.0]],
    ];
    for bad in bad_matrices {
        assert!(
            portfolio_forecast_variance(&[0.5, 0.5], &[0.04, 0.04], &bad).is_none(),
            "must reject invalid correlation matrix: {bad:?}"
        );
    }

    let non_psd = vec![
        vec![1.0, -0.9, -0.9],
        vec![-0.9, 1.0, -0.9],
        vec![-0.9, -0.9, 1.0],
    ];
    assert!(
        portfolio_forecast_variance(
            &[1.0 / 3.0, 1.0 / 3.0, 1.0 / 3.0],
            &[0.04, 0.04, 0.04],
            &non_psd
        )
        .is_none(),
        "non-PSD correlation matrix yielding negative quadratic form must return None instead of clamping to 0.0"
    );
}

#[test]
fn ewma_residuals_and_quantile_and_filtered_var_never_emit_nan_or_inf() {
    assert!(ewma_standardized_residuals(&[]).is_none());
    assert!(ewma_standardized_residuals(&vec![0.01; EWMA_WARMUP_DAYS]).is_none());
    let mut nan_returns = vec![0.01; EWMA_WARMUP_DAYS + 5];
    nan_returns[3] = f64::NAN;
    assert!(ewma_standardized_residuals(&nan_returns).is_none());

    let mut huge_spike = vec![1e-150; EWMA_WARMUP_DAYS + 5];
    huge_spike[EWMA_WARMUP_DAYS] = 1e200;
    if let Some(residuals) = ewma_standardized_residuals(&huge_spike) {
        assert!(
            residuals.iter().all(|value| value.is_finite()),
            "ewma_standardized_residuals must never emit Inf/NaN: {residuals:?}"
        );
    }

    assert!(empirical_quantile(&[], 0.05).is_none());
    assert!(empirical_quantile(&[1.0, f64::NAN], 0.05).is_none());
    assert!(empirical_quantile(&[1.0, 2.0], -0.01).is_none());
    assert!(empirical_quantile(&[1.0, 2.0], 1.01).is_none());
    assert!(empirical_quantile(&[1.0, 2.0], f64::NAN).is_none());
    let extreme_q = empirical_quantile(&[-f64::MAX, f64::MAX], 0.5);
    if let Some(q) = extreme_q {
        assert!(
            q.is_finite(),
            "empirical_quantile must not overflow to Inf/NaN on extreme finite values: {q}"
        );
    }

    let valid_residuals: Vec<f64> = (0..MIN_RESIDUALS)
        .map(|index| -3.0 + (index as f64 / MIN_RESIDUALS as f64) * 6.0)
        .collect();
    assert!(filtered_value_at_risk(&valid_residuals[..MIN_RESIDUALS - 1], 0.0004, 0.95).is_none());
    assert!(filtered_value_at_risk(&valid_residuals, 0.0, 0.95).is_none());
    assert!(filtered_value_at_risk(&valid_residuals, -0.001, 0.95).is_none());
    assert!(filtered_value_at_risk(&valid_residuals, f64::NAN, 0.95).is_none());
    assert!(filtered_value_at_risk(&valid_residuals, f64::INFINITY, 0.95).is_none());
    assert!(filtered_value_at_risk(&valid_residuals, 0.0004, 0.49).is_none());
    assert!(filtered_value_at_risk(&valid_residuals, 0.0004, 1.0).is_none());
    assert!(filtered_value_at_risk(&valid_residuals, 0.0004, f64::NAN).is_none());

    let overflow_residuals = vec![-1e307; MIN_RESIDUALS];
    if let Some(var) = filtered_value_at_risk(&overflow_residuals, 1e100, 0.95) {
        assert!(
            var.value_at_risk.is_finite() && var.expected_shortfall.is_finite(),
            "filtered_value_at_risk must never return Inf/NaN: {var:?}"
        );
    }

    let var95 = filtered_value_at_risk(&valid_residuals, 0.0004, 0.95)
        .unwrap_or_else(|| panic!("valid VaR 95 must succeed"));
    let var99 = filtered_value_at_risk(&valid_residuals, 0.0004, 0.99)
        .unwrap_or_else(|| panic!("valid VaR 99 must succeed"));
    assert!(var95.expected_shortfall >= var95.value_at_risk);
    assert!(var99.expected_shortfall >= var99.value_at_risk);
    assert!(var99.value_at_risk >= var95.value_at_risk);
}

#[test]
fn coverage_test_and_chi_square_survival_always_bound_p_values_within_unit_interval() {
    assert!(coverage_test(&[], 0.95).is_none());
    assert!(coverage_test(&[false], 0.95).is_none());
    assert!(coverage_test(&[false, true], 0.49).is_none());
    assert!(coverage_test(&[false, true], 1.0).is_none());
    assert!(coverage_test(&[false, true], f64::NAN).is_none());

    assert!(chi_square_survival(-1.0, 1).is_none());
    assert!(chi_square_survival(f64::NAN, 1).is_none());
    assert!(chi_square_survival(f64::INFINITY, 1).is_none());
    assert!(chi_square_survival(1.0, 0).is_none());
    assert!(chi_square_survival(1.0, 3).is_none());

    for df in [1u8, 2u8] {
        for stat in [0.0, 1e-12, 1.0, 10.0, 1000.0, 1e12] {
            let p_value = chi_square_survival(stat, df)
                .unwrap_or_else(|| panic!("chi_square_survival({stat}, {df}) must be Some"));
            assert!(
                p_value.is_finite() && (0.0..=1.0).contains(&p_value),
                "chi_square_survival({stat}, {df}) returned out-of-range probability: {p_value}"
            );
        }
    }

    for pattern in [
        vec![false; 50],
        vec![true; 50],
        (0..100).map(|index| index % 10 == 0).collect::<Vec<bool>>(),
    ] {
        let result = coverage_test(&pattern, 0.95)
            .unwrap_or_else(|| panic!("coverage_test must succeed on valid pattern"));
        for p_value in [
            result.kupiec_p_value,
            result.independence_p_value,
            result.conditional_p_value,
        ] {
            assert!(
                p_value.is_finite() && (0.0..=1.0).contains(&p_value),
                "coverage_test p-value out of [0, 1]: {p_value}"
            );
        }
    }
}
