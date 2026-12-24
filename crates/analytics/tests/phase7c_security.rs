use analytics::ecod::{ecod_scores, EcodThresholdKind, ECOD_MIN_OBSERVATIONS};
use analytics::forecast_risk::{
    aligned_ewma_standardized_residuals, average_fz0_loss, fz0_loss, unpack_correlation_matrix,
    upper_triangle_len, MIN_RESIDUALS,
};
use analytics::risk_attribution::{
    btc_factor_decomposition, cholesky_lower, effective_number_of_bets,
    is_valid_correlation_matrix, multivariate_filtered_var_es, symmetric_eigen,
    volatility_attribution, MultivariateFhsMode, MIN_FACTOR_DAYS,
};

#[test]
fn unpack_correlation_matrix_rejects_overflow_wrong_length_and_out_of_range_values() {
    assert!(upper_triangle_len(0).is_none());
    assert!(upper_triangle_len(usize::MAX).is_none());
    assert!(unpack_correlation_matrix(0, &[]).is_none());
    assert!(unpack_correlation_matrix(1, &[]).is_none());
    assert!(unpack_correlation_matrix(2, &[]).is_none());
    assert!(unpack_correlation_matrix(2, &[0.1, 0.2]).is_none());
    assert!(unpack_correlation_matrix(2, &[f64::NAN]).is_none());
    assert!(unpack_correlation_matrix(2, &[f64::INFINITY]).is_none());
    assert!(unpack_correlation_matrix(2, &[f64::NEG_INFINITY]).is_none());
    assert!(unpack_correlation_matrix(2, &[1.0001]).is_none());
    assert!(unpack_correlation_matrix(2, &[-1.0001]).is_none());
    assert!(unpack_correlation_matrix(usize::MAX, &[]).is_none());
}

#[test]
fn risk_attribution_rejects_nan_inf_asymmetric_non_psd_negative_weights_and_overflows() {
    let identity = vec![vec![1.0, 0.0], vec![0.0, 1.0]];
    let asymmetric = vec![vec![1.0, 0.8], vec![0.1, 1.0]];
    let bad_diagonal = vec![vec![0.95, 0.0], vec![0.0, 1.0]];
    let non_psd = vec![
        vec![1.0, -0.9, -0.9],
        vec![-0.9, 1.0, -0.9],
        vec![-0.9, -0.9, 1.0],
    ];

    assert!(!is_valid_correlation_matrix(&asymmetric));
    assert!(!is_valid_correlation_matrix(&bad_diagonal));
    assert!(!is_valid_correlation_matrix(&non_psd));

    assert!(
        symmetric_eigen(&asymmetric).is_none(),
        "symmetric_eigen must reject asymmetric matrices"
    );
    assert!(
        cholesky_lower(&asymmetric).is_none(),
        "cholesky_lower must reject asymmetric matrices"
    );
    assert!(symmetric_eigen(&[]).is_none());
    assert!(symmetric_eigen(&[vec![f64::NAN]]).is_none());
    assert!(cholesky_lower(&[]).is_none());
    assert!(cholesky_lower(&non_psd).is_none());

    assert!(volatility_attribution(&[-0.2, 1.2], &[0.04, 0.04], &identity).is_none());
    assert!(volatility_attribution(&[f64::NAN, 0.5], &[0.04, 0.04], &identity).is_none());
    assert!(volatility_attribution(&[0.5, 0.5], &[-0.01, 0.04], &identity).is_none());
    assert!(volatility_attribution(&[0.5], &[0.04, 0.04], &identity).is_none());
    assert!(volatility_attribution(&[0.5, 0.5], &[0.04, 0.04], &asymmetric).is_none());
    assert!(volatility_attribution(&[0.5, 0.5], &[0.04, 0.04], &bad_diagonal).is_none());
    assert!(volatility_attribution(&[0.3, 0.3, 0.4], &[0.04, 0.04, 0.04], &non_psd).is_none());
    assert!(volatility_attribution(&[1e200, 1e200], &[1e200, 1e200], &identity).is_none());

    assert!(effective_number_of_bets(&[-0.5, 1.5], &[0.04, 0.04], &identity).is_none());
    assert!(effective_number_of_bets(&[0.0, 0.0], &[0.04, 0.04], &identity).is_none());
    assert!(effective_number_of_bets(&[0.5, 0.5], &[0.04, 0.04], &asymmetric).is_none());
    assert!(effective_number_of_bets(&[0.3, 0.3, 0.4], &[0.04, 0.04, 0.04], &non_psd).is_none());
    if let Some(bets) = effective_number_of_bets(&[1e200, 1e200], &[1e300, 1e300], &identity) {
        assert!(bets.effective_bets.is_finite());
        assert!(bets.efficiency_ratio.is_finite());
        assert!(bets.factor_shares.iter().all(|share| share.is_finite()));
    }

    let valid_returns: Vec<f64> = (0..MIN_FACTOR_DAYS)
        .map(|day| if day % 2 == 0 { 0.02 } else { -0.015 })
        .collect();
    assert!(btc_factor_decomposition(
        &[-0.5, 1.5],
        &[valid_returns.clone(), valid_returns.clone()],
        &valid_returns
    )
    .is_none());
    assert!(
        btc_factor_decomposition(&[1.0], &[vec![0.01; MIN_FACTOR_DAYS - 1]], &valid_returns)
            .is_none()
    );
    assert!(btc_factor_decomposition(
        &[1.0],
        std::slice::from_ref(&valid_returns),
        &vec![0.01; MIN_FACTOR_DAYS]
    )
    .is_none());
    let mut nan_btc = valid_returns.clone();
    nan_btc[0] = f64::NAN;
    assert!(
        btc_factor_decomposition(&[1.0], std::slice::from_ref(&valid_returns), &nan_btc).is_none()
    );

    assert!(aligned_ewma_standardized_residuals(&[]).is_none());
    assert!(
        aligned_ewma_standardized_residuals(&[vec![0.01, f64::NAN], vec![0.01, 0.02]]).is_none()
    );
}

#[test]
fn multivariate_filtered_var_es_never_emits_non_finite_component_es_share_or_panics() {
    let id3 = vec![
        vec![1.0, 0.0, 0.0],
        vec![0.0, 1.0, 0.0],
        vec![0.0, 0.0, 1.0],
    ];
    let first = vec![-1e10; MIN_RESIDUALS];
    let second = vec![1e10; MIN_RESIDUALS];
    let third = vec![-1.0; MIN_RESIDUALS];
    let residuals = vec![first, second, third];

    let cancellation = multivariate_filtered_var_es(
        &[1.0, 1.0, 1.0],
        &[1e304, 1e304, 1e-308],
        &id3,
        &residuals,
        0.95,
        MultivariateFhsMode::Direct,
    );
    if let Some(result) = cancellation {
        assert!(result.value_at_risk.is_finite());
        assert!(result.expected_shortfall.is_finite());
        assert!(
            result.component_es.iter().all(|value| value.is_finite()),
            "component_es must be finite: {:?}",
            result.component_es
        );
        assert!(
            result
                .component_es_share
                .iter()
                .all(|value| value.is_finite()),
            "component_es_share must never overflow to Inf/NaN: {:?}",
            result.component_es_share
        );
    }

    let mut bad_residuals = residuals.clone();
    bad_residuals[0][0] = f64::NAN;
    assert!(multivariate_filtered_var_es(
        &[0.3, 0.3, 0.4],
        &[0.01, 0.01, 0.01],
        &id3,
        &bad_residuals,
        0.95,
        MultivariateFhsMode::CholeskyRecolored,
    )
    .is_none());
    assert!(multivariate_filtered_var_es(
        &[-0.1, 0.5, 0.6],
        &[0.01, 0.01, 0.01],
        &id3,
        &residuals,
        0.95,
        MultivariateFhsMode::Direct,
    )
    .is_none());
    assert!(multivariate_filtered_var_es(
        &[0.3, 0.3, 0.4],
        &[0.01, 0.01, 0.01],
        &id3,
        &residuals,
        1.0,
        MultivariateFhsMode::Direct,
    )
    .is_none());
}

#[test]
fn ecod_scores_handles_nan_inf_empty_degenerate_and_10k_rows_without_panic_or_overflow() {
    assert!(ecod_scores(&[]).is_none());
    assert!(ecod_scores(&vec![vec![]; ECOD_MIN_OBSERVATIONS]).is_none());
    assert!(ecod_scores(&vec![vec![Some(1.0)]; ECOD_MIN_OBSERVATIONS - 1]).is_none());
    assert!(ecod_scores(&vec![
        vec![None, Some(f64::NAN), Some(f64::INFINITY)];
        ECOD_MIN_OBSERVATIONS
    ])
    .is_none());

    let mut ragged = vec![vec![Some(1.0), Some(2.0)]; ECOD_MIN_OBSERVATIONS];
    ragged[5].push(Some(3.0));
    assert!(ecod_scores(&ragged).is_none());

    let identical = vec![vec![Some(42.0), Some(0.01)]; ECOD_MIN_OBSERVATIONS];
    let degenerate = ecod_scores(&identical)
        .unwrap_or_else(|| panic!("identical matrix should return DegenerateNone result"));
    assert_eq!(degenerate.threshold_kind, EcodThresholdKind::DegenerateNone);
    assert!(degenerate.items.iter().all(|item| !item.is_anomaly));

    let mut hostile: Vec<Vec<Option<f64>>> = (0..ECOD_MIN_OBSERVATIONS + 5)
        .map(|row| {
            vec![
                Some(100.0 + row as f64),
                Some(0.005 + (row % 5) as f64 * 0.001),
                if row % 3 == 0 {
                    None
                } else {
                    Some(0.01 * (row % 7) as f64)
                },
                Some(300.0 + row as f64 * 10.0),
            ]
        })
        .collect();
    hostile[0] = vec![
        Some(f64::NAN),
        Some(f64::INFINITY),
        Some(f64::NEG_INFINITY),
        None,
    ];
    hostile[1] = vec![Some(f64::MAX), Some(-f64::MAX), Some(1e250), Some(-1e250)];
    let hostile_result = ecod_scores(&hostile)
        .unwrap_or_else(|| panic!("hostile mixed NaN/Inf/MAX matrix must not fail or panic"));
    assert!(hostile_result.threshold.is_finite());
    for item in &hostile_result.items {
        assert!(item.score.is_finite());
        assert!(item.top_feature_index < 4);
        assert!(
            item.top_feature_tail_percentile.is_finite()
                && (0.0..=1.0).contains(&item.top_feature_tail_percentile)
        );
    }

    let ten_thousand: Vec<Vec<Option<f64>>> = (0..10_000)
        .map(|row| {
            let step = (row % 97) as f64;
            vec![
                Some(50.0 + step * 3.5),
                Some(0.001 + (row % 13) as f64 * 0.0005),
                Some(0.002 + (row % 19) as f64 * 0.001),
                Some(60.0 + (row % 59) as f64 * 15.0),
            ]
        })
        .collect();
    let large_result = ecod_scores(&ten_thousand)
        .unwrap_or_else(|| panic!("10,000-row ECOD matrix must succeed without overflow"));
    assert_eq!(large_result.items.len(), 10_000);
    assert!(large_result.threshold.is_finite());
    assert!(large_result.items.iter().all(|item| item.score.is_finite()));
}

#[test]
fn fz0_loss_and_average_reject_invalid_var_es_level_nan_inf_and_overflow() {
    assert!(fz0_loss(-0.02, 0.0, 0.05, 0.95).is_none());
    assert!(fz0_loss(-0.02, -0.03, 0.05, 0.95).is_none());
    assert!(fz0_loss(-0.02, 0.05, 0.0, 0.95).is_none());
    assert!(fz0_loss(-0.02, 0.05, -0.05, 0.95).is_none());
    assert!(fz0_loss(-0.02, 0.05, 0.04, 0.95).is_none());
    assert!(fz0_loss(f64::NAN, 0.05, 0.07, 0.95).is_none());
    assert!(fz0_loss(f64::INFINITY, 0.05, 0.07, 0.95).is_none());
    assert!(fz0_loss(-0.02, f64::NAN, 0.07, 0.95).is_none());
    assert!(fz0_loss(-0.02, 0.05, f64::INFINITY, 0.95).is_none());
    assert!(fz0_loss(-0.02, 0.05, 0.07, 0.0).is_none());
    assert!(fz0_loss(-0.02, 0.05, 0.07, 1.0).is_none());
    assert!(fz0_loss(-0.02, 0.05, 0.07, -0.5).is_none());
    assert!(fz0_loss(-0.02, 0.05, 0.07, f64::NAN).is_none());
    assert!(fz0_loss(-f64::MAX, 1e-300, 1e-300, 0.99).is_none());

    assert!(average_fz0_loss(&[], 0.95).is_none());
    assert!(average_fz0_loss(&[(-0.01, 0.04, 0.06), (-0.01, 0.06, 0.04)], 0.95).is_none());
    assert!(average_fz0_loss(&[(-0.01, 0.04, 0.06)], 1.0).is_none());

    let valid = average_fz0_loss(&[(-0.01, 0.04, 0.06), (-0.08, 0.04, 0.06)], 0.95)
        .unwrap_or_else(|| panic!("valid average_fz0_loss must succeed"));
    assert!(valid.is_finite());
}
