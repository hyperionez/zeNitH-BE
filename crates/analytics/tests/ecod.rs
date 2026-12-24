use analytics::ecod::{ecod_scores, EcodThresholdKind, ECOD_MIN_OBSERVATIONS};

#[test]
fn ecod_clean_data_keeps_fpr_under_five_percent_and_flags_injected_outlier() {
    let count = 200usize;
    let mut matrix = Vec::with_capacity(count);
    for index in 0..count {
        let angle = (index + 1) as f64;
        let f0 = 100.0 + 10.0 * (angle * 0.23).sin() + 4.0 * (angle * 0.71).cos();
        let f1 = 0.002 + 0.0005 * (angle * 0.37).cos();
        let f2 = 0.005 + 0.002 * (angle * 0.53).sin().abs();
        let f3 = 3600.0 + 600.0 * (angle * 0.19).sin();
        matrix.push(vec![Some(f0), Some(f1), Some(f2), Some(f3)]);
    }

    let clean = ecod_scores(&matrix).unwrap_or_else(|| panic!("clean ecod failed"));
    assert_eq!(clean.threshold_kind, EcodThresholdKind::RobustMad);
    let false_positives = clean.items.iter().filter(|item| item.is_anomaly).count();
    let fpr = false_positives as f64 / count as f64;
    assert!(fpr <= 0.05, "expected FPR <= 5%, got {:.2}%", fpr * 100.0);

    matrix.push(vec![
        Some(100_000.0),
        Some(0.002),
        Some(0.005),
        Some(3600.0),
    ]);
    let with_outlier = ecod_scores(&matrix).unwrap_or_else(|| panic!("outlier ecod failed"));
    let last = with_outlier
        .items
        .last()
        .unwrap_or_else(|| panic!("missing last item"));
    assert!(last.is_anomaly);
    assert_eq!(last.top_feature_index, 0);
    assert!(last.top_feature_tail_percentile < 0.02);
}

#[test]
fn ecod_falls_back_from_zero_mad_to_iqr_then_degenerate_none() {
    let mut iqr_matrix = vec![vec![Some(10.0), Some(1.0), Some(2.0), Some(3.0)]; 45];
    for step in 1..=20 {
        iqr_matrix.push(vec![
            Some(10.0 + step as f64 * 0.5),
            Some(1.0),
            Some(2.0),
            Some(3.0),
        ]);
    }
    iqr_matrix.push(vec![Some(500.0), Some(50.0), Some(50.0), Some(50.0)]);
    let iqr_result = ecod_scores(&iqr_matrix).unwrap_or_else(|| panic!("iqr ecod failed"));
    assert_eq!(iqr_result.threshold_kind, EcodThresholdKind::IqrFallback);
    assert!(
        iqr_result
            .items
            .last()
            .unwrap_or_else(|| panic!("missing last"))
            .is_anomaly
    );

    let identical = vec![vec![Some(42.0), Some(0.001)]; 40];
    let degenerate = ecod_scores(&identical).unwrap_or_else(|| panic!("degenerate ecod failed"));
    assert_eq!(degenerate.threshold_kind, EcodThresholdKind::DegenerateNone);
    assert!(degenerate.items.iter().all(|item| !item.is_anomaly));
}

#[test]
fn ecod_handles_missing_features_and_enforces_minimum_observations() {
    let too_small = vec![vec![Some(1.0), Some(2.0)]; ECOD_MIN_OBSERVATIONS - 1];
    assert!(ecod_scores(&too_small).is_none());

    let all_none = vec![vec![None, None]; ECOD_MIN_OBSERVATIONS];
    assert!(ecod_scores(&all_none).is_none());

    let mut matrix = Vec::with_capacity(40);
    for index in 0..40 {
        let base = 100.0 + (index as f64) * 2.0;
        let second = if index % 3 == 0 {
            None
        } else {
            Some(0.01 + (index as f64) * 0.0002)
        };
        matrix.push(vec![Some(base), second, None]);
    }
    matrix[0] = vec![None, None, None];
    let result = ecod_scores(&matrix).unwrap_or_else(|| panic!("missing-feature ecod failed"));
    assert_eq!(result.items.len(), 40);
    assert_eq!(result.items[0].score, 0.0);
    assert!(!result.items[0].is_anomaly);
    assert!(result.items.iter().all(|item| item.score.is_finite()));
}
