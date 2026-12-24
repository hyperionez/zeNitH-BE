use analytics::forecast_risk::{
    aligned_ewma_standardized_residuals, average_fz0_loss, fz0_loss, unpack_correlation_matrix,
    upper_triangle_len,
};
use analytics::risk_attribution::{
    btc_factor_decomposition, effective_number_of_bets, is_valid_correlation_matrix,
    multivariate_filtered_var_es, volatility_attribution, MultivariateFhsMode,
};

#[test]
fn unpack_correlation_matrix_matches_python_row_major_upper_triangle() {
    assert_eq!(upper_triangle_len(4), Some(6));
    assert_eq!(upper_triangle_len(2), Some(1));

    let upper = [0.25, -0.1, 0.4, 0.35, -0.2, 0.55];
    let matrix = unpack_correlation_matrix(4, &upper).unwrap_or_else(|| panic!("unpack failed"));
    let expected = vec![
        vec![1.0, 0.25, -0.1, 0.4],
        vec![0.25, 1.0, 0.35, -0.2],
        vec![-0.1, 0.35, 1.0, 0.55],
        vec![0.4, -0.2, 0.55, 1.0],
    ];
    assert_eq!(matrix, expected);
    assert!(is_valid_correlation_matrix(&matrix));

    assert!(unpack_correlation_matrix(1, &[]).is_none());
    assert!(unpack_correlation_matrix(4, &[0.1, 0.2]).is_none());
    assert!(unpack_correlation_matrix(2, &[1.0001]).is_none());
    assert!(unpack_correlation_matrix(2, &[f64::NAN]).is_none());
}

#[test]
fn volatility_attribution_satisfies_euler_invariants_and_matches_manual() {
    let weights = [0.5, 0.3, 0.2];
    let sigmas = [0.04_f64, 0.06, 0.05];
    let variances = [sigmas[0].powi(2), sigmas[1].powi(2), sigmas[2].powi(2)];
    let corr = vec![
        vec![1.0, 0.6, -0.2],
        vec![0.6, 1.0, 0.3],
        vec![-0.2, 0.3, 1.0],
    ];

    let contributions = volatility_attribution(&weights, &variances, &corr)
        .unwrap_or_else(|| panic!("volatility_attribution failed"));
    assert_eq!(contributions.len(), 3);

    let mut manual_exposure = [0.0; 3];
    for i in 0..3 {
        for j in 0..3 {
            manual_exposure[i] += sigmas[i] * sigmas[j] * corr[i][j] * weights[j];
        }
    }
    let portfolio_vol = (0..3)
        .map(|i| weights[i] * manual_exposure[i])
        .sum::<f64>()
        .sqrt();

    let component_sum: f64 = contributions.iter().map(|item| item.component).sum();
    let share_sum: f64 = contributions.iter().map(|item| item.share).sum();
    assert!((component_sum - portfolio_vol).abs() < 1e-12);
    assert!((share_sum - 1.0).abs() < 1e-12);
    for (index, item) in contributions.iter().enumerate() {
        let expected_mctr = manual_exposure[index] / portfolio_vol;
        assert!((item.marginal - expected_mctr).abs() < 1e-12);
        assert!((item.component - weights[index] * expected_mctr).abs() < 1e-12);
        assert!((item.share - item.component / portfolio_vol).abs() < 1e-12);
    }
}

#[test]
fn multivariate_filtered_var_es_preserves_euler_sum_hedge_sign_recoloring_and_fallback() {
    let days = 320usize;
    let mut main_returns = Vec::with_capacity(days);
    let mut hedge_returns = Vec::with_capacity(days);
    for step in 0..days {
        let angle = (step + 1) as f64 * 0.41;
        let base = 0.025 * angle.sin() + 0.012 * (angle * 2.1).cos();
        let noise = 0.004 * (angle * 3.7).sin();
        main_returns.push(base);
        hedge_returns.push(-0.85 * base + noise);
    }
    let residuals = aligned_ewma_standardized_residuals(&[main_returns, hedge_returns])
        .unwrap_or_else(|| panic!("aligned residuals failed"));
    assert_eq!(residuals.len(), 2);
    assert_eq!(residuals[0].len(), days - 30);

    let weights = [0.75, 0.25];
    let variances = [0.04_f64.powi(2), 0.03_f64.powi(2)];
    let forecast_corr = vec![vec![1.0, -0.3], vec![-0.3, 1.0]];

    let direct = multivariate_filtered_var_es(
        &weights,
        &variances,
        &forecast_corr,
        &residuals,
        0.95,
        MultivariateFhsMode::Direct,
    )
    .unwrap_or_else(|| panic!("direct fhs failed"));
    assert_eq!(direct.mode_used, MultivariateFhsMode::Direct);
    assert_eq!(direct.sample_count, days - 30);
    assert!(direct.expected_shortfall >= direct.value_at_risk);
    assert!(direct.component_es[1] < 0.0);
    assert!(direct.component_es_share[1] < 0.0);
    let direct_ces_sum: f64 = direct.component_es.iter().sum();
    let direct_share_sum: f64 = direct.component_es_share.iter().sum();
    assert!((direct_ces_sum - direct.expected_shortfall).abs() < 1e-12);
    assert!((direct_share_sum - 1.0).abs() < 1e-12);

    let recolored = multivariate_filtered_var_es(
        &weights,
        &variances,
        &forecast_corr,
        &residuals,
        0.95,
        MultivariateFhsMode::CholeskyRecolored,
    )
    .unwrap_or_else(|| panic!("recolored fhs failed"));
    assert_eq!(recolored.mode_used, MultivariateFhsMode::CholeskyRecolored);
    let recolored_ces_sum: f64 = recolored.component_es.iter().sum();
    let recolored_share_sum: f64 = recolored.component_es_share.iter().sum();
    assert!((recolored_ces_sum - recolored.expected_shortfall).abs() < 1e-12);
    assert!((recolored_share_sum - 1.0).abs() < 1e-12);
    assert!((recolored.expected_shortfall - direct.expected_shortfall).abs() > 1e-4);

    let constant_second = vec![residuals[0].clone(), vec![0.0; residuals[0].len()]];
    let fallback = multivariate_filtered_var_es(
        &weights,
        &variances,
        &forecast_corr,
        &constant_second,
        0.95,
        MultivariateFhsMode::CholeskyRecolored,
    )
    .unwrap_or_else(|| panic!("fallback fhs failed"));
    assert_eq!(fallback.mode_used, MultivariateFhsMode::Direct);
}

#[test]
fn effective_number_of_bets_handles_single_perfectly_correlated_and_independent_assets() {
    let single = effective_number_of_bets(&[1.0], &[0.0016], &[vec![1.0]])
        .unwrap_or_else(|| panic!("single enb failed"));
    assert!((single.effective_bets - 1.0).abs() < 1e-12);
    assert_eq!(single.risky_asset_count, 1);
    assert!((single.efficiency_ratio - 1.0).abs() < 1e-12);

    let identity_4 = vec![
        vec![1.0, 0.0, 0.0, 0.0],
        vec![0.0, 1.0, 0.0, 0.0],
        vec![0.0, 0.0, 1.0, 0.0],
        vec![0.0, 0.0, 0.0, 1.0],
    ];
    let indep = effective_number_of_bets(
        &[0.25, 0.25, 0.25, 0.25],
        &[0.0009, 0.0009, 0.0009, 0.0009],
        &identity_4,
    )
    .unwrap_or_else(|| panic!("indep enb failed"));
    assert!((indep.effective_bets - 4.0).abs() < 1e-10);
    assert_eq!(indep.risky_asset_count, 4);
    assert!((indep.efficiency_ratio - 1.0).abs() < 1e-10);

    let ones_4 = vec![vec![1.0; 4]; 4];
    let correlated = effective_number_of_bets(
        &[0.25, 0.25, 0.25, 0.25],
        &[0.0009, 0.0009, 0.0009, 0.0009],
        &ones_4,
    )
    .unwrap_or_else(|| panic!("correlated enb failed"));
    assert!((correlated.effective_bets - 1.0).abs() < 1e-10);
    assert!((correlated.efficiency_ratio - 0.25).abs() < 1e-10);
}

#[test]
fn btc_factor_decomposition_satisfies_beta_and_variance_identities() {
    let days = 120usize;
    let mut btc = Vec::with_capacity(days);
    let mut asset_a = Vec::with_capacity(days);
    let mut asset_b = Vec::with_capacity(days);
    for step in 0..days {
        let angle = (step + 1) as f64 * 0.31;
        let market = 0.02 * angle.sin() + 0.01 * (angle * 1.9).cos();
        let idio_a = 0.008 * (angle * 3.1).cos();
        let idio_b = 0.012 * (angle * 4.3).sin();
        btc.push(market);
        asset_a.push(1.2 * market + idio_a);
        asset_b.push(0.5 * market + idio_b);
    }

    let weights = [0.6, 0.4];
    let factor = btc_factor_decomposition(&weights, &[asset_a.clone(), asset_b.clone()], &btc)
        .unwrap_or_else(|| panic!("btc factor failed"));

    let weighted_beta_sum: f64 = factor
        .asset_betas
        .iter()
        .map(|item| item.weighted_beta)
        .sum();
    assert!((weighted_beta_sum - factor.portfolio_beta).abs() < 1e-12);
    assert!((0.0..=1.0).contains(&factor.r_squared));

    let portfolio_returns: Vec<f64> = (0..days)
        .map(|day| weights[0] * asset_a[day] + weights[1] * asset_b[day])
        .collect();
    let mean = portfolio_returns.iter().sum::<f64>() / days as f64;
    let portfolio_var = portfolio_returns
        .iter()
        .map(|value| (value - mean).powi(2))
        .sum::<f64>()
        / (days as f64 - 1.0);
    let reconstructed_var =
        factor.systematic_volatility.powi(2) + factor.idiosyncratic_volatility.powi(2);
    assert!((reconstructed_var - portfolio_var).abs() < 1e-12);

    let pure_btc = btc_factor_decomposition(&[1.0], &[btc.clone()], &btc)
        .unwrap_or_else(|| panic!("pure btc failed"));
    assert!((pure_btc.portfolio_beta - 1.0).abs() < 1e-12);
    assert!((pure_btc.r_squared - 1.0).abs() < 1e-12);
    assert!(pure_btc.idiosyncratic_volatility < 1e-12);
}

#[test]
fn fz0_loss_matches_patton_ziegel_chen_and_scaling_homogeneity() {
    let alpha = 0.05_f64;
    let level = 0.95_f64;
    let var = 0.05_f64;
    let es = 0.07_f64;

    let hit_return = -0.08_f64;
    let hit = fz0_loss(hit_return, var, es, level).unwrap_or_else(|| panic!("hit failed"));
    let expected_hit = -((-var - hit_return) / (alpha * (-es))) + (-var) / (-es) + es.ln() - 1.0;
    assert!((hit - expected_hit).abs() < 1e-12);

    let miss_return = -0.02_f64;
    let miss = fz0_loss(miss_return, var, es, level).unwrap_or_else(|| panic!("miss failed"));
    let expected_miss = (-var) / (-es) + es.ln() - 1.0;
    assert!((miss - expected_miss).abs() < 1e-12);

    let scale = 3.25_f64;
    let scaled_hit = fz0_loss(hit_return * scale, var * scale, es * scale, level)
        .unwrap_or_else(|| panic!("scaled hit failed"));
    let scaled_miss = fz0_loss(miss_return * scale, var * scale, es * scale, level)
        .unwrap_or_else(|| panic!("scaled miss failed"));
    assert!(((scaled_hit - hit) - scale.ln()).abs() < 1e-12);
    assert!(((scaled_miss - miss) - scale.ln()).abs() < 1e-12);

    let alt_hit = fz0_loss(hit_return, 0.04, 0.06, level).unwrap_or_else(|| panic!("alt failed"));
    let scaled_alt_hit = fz0_loss(hit_return * scale, 0.04 * scale, 0.06 * scale, level)
        .unwrap_or_else(|| panic!("scaled alt failed"));
    assert!(((scaled_hit - scaled_alt_hit) - (hit - alt_hit)).abs() < 1e-12);

    let mean = average_fz0_loss(&[(hit_return, var, es), (miss_return, var, es)], level)
        .unwrap_or_else(|| panic!("average failed"));
    assert!((mean - 0.5 * (hit + miss)).abs() < 1e-12);
    assert!(average_fz0_loss(&[], level).is_none());
    assert!(fz0_loss(hit_return, 0.0, es, level).is_none());
    assert!(fz0_loss(hit_return, 0.07, 0.05, level).is_none());
    assert!(fz0_loss(f64::NAN, var, es, level).is_none());
}
