use analytics::{
    annualized_volatility, bin_index, correlation, correlation_matrix, drawdown_series, histogram,
    max_drawdown, paired_observations, pairwise_beta, pairwise_correlation,
    rolling_annualized_volatility, rolling_sharpe_ratio, sharpe_ratio, HistogramBin,
};

const RETURNS: [f64; 6] = [0.02, -0.01, 0.03, -0.04, 0.01, 0.02];

fn assert_close(actual: f64, expected: f64) {
    assert!(
        (actual - expected).abs() <= 1e-12 * expected.abs().max(1.0),
        "actual {actual} differs from expected {expected}"
    );
}

#[test]
fn rolling_metrics_start_once_the_window_is_full_and_match_the_plain_metric() {
    let volatility = rolling_annualized_volatility(&RETURNS, 3);
    let sharpe = rolling_sharpe_ratio(&RETURNS, 3, 0.05);

    assert_eq!(volatility.len(), RETURNS.len());
    assert_eq!(sharpe.len(), RETURNS.len());
    assert_eq!(&volatility[..2], &[None, None]);
    assert_eq!(&sharpe[..2], &[None, None]);
    for end in 2..RETURNS.len() {
        let slice = &RETURNS[end - 2..=end];
        assert_close(
            volatility[end].unwrap(),
            annualized_volatility(slice).unwrap(),
        );
        assert_close(sharpe[end].unwrap(), sharpe_ratio(slice, 0.05).unwrap());
    }
}

#[test]
fn rolling_metrics_are_empty_or_undefined_for_degenerate_windows() {
    assert!(rolling_annualized_volatility(&[], 30).is_empty());
    assert_eq!(rolling_annualized_volatility(&RETURNS, 0), vec![None; 6]);
    assert_eq!(rolling_annualized_volatility(&RETURNS, 7), vec![None; 6]);
    assert_eq!(rolling_sharpe_ratio(&[0.01, 0.01, 0.01], 3, 0.0)[2], None);
}

#[test]
fn drawdown_series_is_underwater_from_the_running_peak_and_its_minimum_is_max_drawdown() {
    let series = drawdown_series(&[0.1, -0.5, 0.2, 1.0]);

    assert_eq!(series.len(), 5);
    assert_close(series[0], 0.0);
    assert_close(series[1], 0.0);
    assert_close(series[2], -0.5);
    assert_close(series[3], -0.4);
    assert_close(series[4], 0.0);
    let deepest = drawdown_series(&RETURNS)
        .into_iter()
        .reduce(f64::min)
        .unwrap();
    assert_close(deepest, max_drawdown(&RETURNS));
    assert_eq!(drawdown_series(&[]), vec![0.0]);
    assert!(drawdown_series(&[0.05, 0.02])
        .iter()
        .all(|value| *value == 0.0));
}

#[test]
fn pairwise_statistics_use_only_days_where_both_series_are_known() {
    let left = [Some(0.01), None, Some(-0.02), Some(0.03), Some(0.0)];
    let right = [Some(0.02), Some(0.5), None, Some(0.05), Some(-0.01)];

    let (kept_left, kept_right) = paired_observations(&left, &right);
    assert_eq!(kept_left, vec![0.01, 0.03, 0.0]);
    assert_eq!(kept_right, vec![0.02, 0.05, -0.01]);
    assert_eq!(
        pairwise_correlation(&left, &right),
        correlation(&kept_left, &kept_right)
    );
    assert_eq!(
        pairwise_beta(&left, &right),
        analytics::beta(&kept_left, &kept_right)
    );
    assert_eq!(
        pairwise_correlation(&[Some(0.1), None], &[None, Some(0.1)]),
        None
    );
}

#[test]
fn correlation_matrices_are_symmetric_with_a_unit_diagonal_and_none_where_undefined() {
    let series = vec![
        vec![Some(0.01), Some(-0.02), Some(0.03), Some(0.01)],
        vec![Some(0.02), Some(-0.01), Some(0.05), None],
        vec![Some(0.0), Some(0.0), Some(0.0), Some(0.0)],
        vec![None, None, None, Some(0.04)],
        vec![Some(-0.01), Some(0.02), Some(-0.03), Some(-0.01)],
    ];

    let matrix = correlation_matrix(&series);

    assert_eq!(matrix.len(), 5);
    for row in 0..5 {
        assert_eq!(matrix[row].len(), 5);
        for column in 0..5 {
            assert_eq!(matrix[row][column], matrix[column][row]);
            if let Some(value) = matrix[row][column] {
                assert!((-1.0..=1.0).contains(&value), "{value}");
            }
        }
    }
    assert_eq!(matrix[0][0], Some(1.0));
    assert_eq!(matrix[1][1], Some(1.0));
    assert_eq!(matrix[4][4], Some(1.0));
    assert_eq!(matrix[2][2], None);
    assert_eq!(matrix[3][3], None);
    assert_eq!(matrix[0][2], None);
    assert_eq!(matrix[0][3], None);
    assert!((matrix[0][4].unwrap() + 1.0).abs() < 1e-12);
    assert!(matrix[0][1].unwrap() > 0.9);
    assert!(correlation_matrix(&[]).is_empty());
}

#[test]
fn histogram_bins_cover_the_range_and_count_every_finite_value() {
    let values = [-0.04, -0.01, 0.005, 0.01, 0.03, 0.04, f64::NAN];

    let bins = histogram(&values, 4);

    assert_eq!(bins.len(), 4);
    assert_close(bins[0].lower, -0.04);
    assert_close(bins[3].upper, 0.04);
    for pair in bins.windows(2) {
        assert_close(pair[0].upper, pair[1].lower);
    }
    assert_eq!(
        bins.iter().map(|bin| bin.count).collect::<Vec<_>>(),
        vec![1, 1, 2, 2]
    );
    assert_eq!(bin_index(&bins, -0.04), Some(0));
    assert_eq!(bin_index(&bins, 0.04), Some(3));
    assert_eq!(bin_index(&bins, -0.015), Some(1));
    assert_eq!(bin_index(&bins, 0.05), None);
    assert_eq!(bin_index(&bins, f64::NAN), None);
}

#[test]
fn histograms_of_empty_or_constant_values_are_empty_or_a_single_bin() {
    assert!(histogram(&[], 10).is_empty());
    assert!(histogram(&[0.01], 0).is_empty());
    assert_eq!(
        histogram(&[0.01, 0.01], 10),
        vec![HistogramBin {
            lower: 0.01,
            upper: 0.01,
            count: 2
        }]
    );
}
