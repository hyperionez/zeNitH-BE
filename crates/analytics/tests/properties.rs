use analytics::{
    annualized_return, annualized_volatility, best_day, beta, conditional_value_at_risk,
    correlation, effective_position_count, equity_curve, herfindahl_index, largest_weight,
    max_drawdown, positive_day_ratio, risk_contributions, total_return, tracking_error,
    value_at_risk, worst_day,
};
use proptest::prelude::*;

const TOLERANCE: f64 = 1e-9;

fn close(actual: f64, expected: f64) -> bool {
    (actual - expected).abs() <= TOLERANCE * expected.abs().max(1.0)
}

fn returns_strategy() -> impl Strategy<Value = Vec<f64>> {
    prop_oneof![
        4 => prop::collection::vec(-0.5f64..0.5, 0..60),
        1 => (-0.2f64..0.2, 0usize..20).prop_map(|(value, length)| vec![value; length]),
    ]
}

fn paired_returns_strategy() -> impl Strategy<Value = (Vec<f64>, Vec<f64>)> {
    (2usize..60).prop_flat_map(|length| {
        (
            prop::collection::vec(-0.5f64..0.5, length),
            prop::collection::vec(-0.5f64..0.5, length),
        )
    })
}

fn normalized(weights: &[f64]) -> Vec<f64> {
    let sum: f64 = weights.iter().sum();
    weights.iter().map(|weight| weight / sum).collect()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn drawdown_is_never_positive_and_never_below_minus_one_without_wipeouts(
        daily_returns in prop::collection::vec(-1.0f64..=2.0, 0..60)
    ) {
        let drawdown = max_drawdown(&daily_returns);
        prop_assert!(drawdown <= 0.0, "{}", drawdown);
        prop_assert!(drawdown >= -1.0, "{}", drawdown);
    }

    #[test]
    fn equity_curve_and_total_return_agree(daily_returns in returns_strategy()) {
        let curve = equity_curve(&daily_returns);
        prop_assert_eq!(curve.len(), daily_returns.len() + 1);
        prop_assert_eq!(curve[0], 1.0);
        let last_equity = curve[curve.len() - 1];
        prop_assert!(close(total_return(&daily_returns), last_equity - 1.0));
    }

    #[test]
    fn annualized_return_is_none_exactly_when_undefined(daily_returns in returns_strategy()) {
        let ending_equity = total_return(&daily_returns) + 1.0;
        match annualized_return(&daily_returns) {
            None => prop_assert!(daily_returns.is_empty() || ending_equity <= 0.0),
            Some(annualized) => prop_assert!(annualized >= -1.0, "{}", annualized),
        }
    }

    #[test]
    fn volatility_is_non_negative_and_none_below_two_days(daily_returns in returns_strategy()) {
        match annualized_volatility(&daily_returns) {
            None => prop_assert!(daily_returns.len() < 2),
            Some(volatility) => {
                prop_assert!(daily_returns.len() >= 2);
                prop_assert!(volatility >= 0.0, "{}", volatility);
            }
        }
    }

    #[test]
    fn volatility_scales_linearly_with_returns(
        daily_returns in prop::collection::vec(-0.5f64..0.5, 2..60),
        scale in 0.01f64..100.0,
    ) {
        let scaled: Vec<f64> = daily_returns.iter().map(|value| value * scale).collect();
        let volatility = annualized_volatility(&daily_returns);
        let scaled_volatility = annualized_volatility(&scaled);
        prop_assert!(volatility.is_some() && scaled_volatility.is_some());
        if let (Some(volatility), Some(scaled_volatility)) = (volatility, scaled_volatility) {
            prop_assert!(
                close(scaled_volatility, volatility * scale),
                "{} vs {}",
                scaled_volatility,
                volatility * scale
            );
        }
    }

    #[test]
    fn correlation_stays_within_minus_one_and_one(
        (daily_returns, benchmark_returns) in paired_returns_strategy()
    ) {
        if let Some(value) = correlation(&daily_returns, &benchmark_returns) {
            prop_assert!((-1.0 - TOLERANCE..=1.0 + TOLERANCE).contains(&value), "{}", value);
        }
        if let Some(self_correlation) = correlation(&daily_returns, &daily_returns) {
            prop_assert!(close(self_correlation, 1.0), "{}", self_correlation);
        }
    }

    #[test]
    fn correlation_is_none_for_mismatched_or_too_short_series(
        daily_returns in returns_strategy(),
        benchmark_returns in returns_strategy(),
    ) {
        if daily_returns.len() != benchmark_returns.len() || daily_returns.len() < 2 {
            prop_assert_eq!(correlation(&daily_returns, &benchmark_returns), None);
            prop_assert_eq!(beta(&daily_returns, &benchmark_returns), None);
        }
    }

    #[test]
    fn series_against_itself_has_beta_one_and_no_tracking_error(
        daily_returns in prop::collection::vec(-0.5f64..0.5, 2..60)
    ) {
        if let Some(self_beta) = beta(&daily_returns, &daily_returns) {
            prop_assert!(close(self_beta, 1.0), "{}", self_beta);
        }
        prop_assert_eq!(tracking_error(&daily_returns, &daily_returns), Some(0.0));
    }

    #[test]
    fn tail_risk_orders_and_is_none_only_for_no_days(daily_returns in returns_strategy()) {
        let value_at_risk = value_at_risk(&daily_returns);
        let conditional = conditional_value_at_risk(&daily_returns);
        let best = best_day(&daily_returns);
        let worst = worst_day(&daily_returns);
        let positive_ratio = positive_day_ratio(&daily_returns);
        if daily_returns.is_empty() {
            prop_assert!(value_at_risk.is_none() && conditional.is_none());
            prop_assert!(best.is_none() && worst.is_none() && positive_ratio.is_none());
        } else {
            let (Some(value_at_risk), Some(conditional), Some(best), Some(worst), Some(ratio)) =
                (value_at_risk, conditional, best, worst, positive_ratio)
            else {
                return Err(TestCaseError::fail("metrik kosong untuk data tidak kosong"));
            };
            prop_assert!(conditional >= value_at_risk - TOLERANCE, "{} < {}", conditional, value_at_risk);
            prop_assert!(worst <= best);
            prop_assert!(-value_at_risk >= worst - TOLERANCE && -value_at_risk <= best + TOLERANCE);
            prop_assert!((0.0..=1.0).contains(&ratio));
        }
    }

    #[test]
    fn concentration_of_any_positive_weights_is_bounded_and_consistent(
        weights in prop::collection::vec(0.001f64..10.0, 1..20)
    ) {
        let Some(index) = herfindahl_index(&weights) else {
            return Err(TestCaseError::fail("herfindahl index missing for positive weights"));
        };
        let count = weights.len() as f64;
        prop_assert!(index > 0.0 && index <= 1.0 + TOLERANCE, "{}", index);
        prop_assert!(index >= 1.0 / count - TOLERANCE, "{}", index);
        let Some(largest) = largest_weight(&weights) else {
            return Err(TestCaseError::fail("largest weight missing for positive weights"));
        };
        prop_assert!(largest > 0.0 && largest <= 1.0 + TOLERANCE, "{}", largest);
        prop_assert!(index <= largest + TOLERANCE, "{} > {}", index, largest);
        let effective = effective_position_count(&weights);
        prop_assert!(effective.is_some_and(|effective| close(effective, 1.0 / index)));
        prop_assert!(effective.is_some_and(|effective| effective <= count + TOLERANCE));
    }

    #[test]
    fn concentration_is_scale_invariant(
        weights in prop::collection::vec(-1.0f64..10.0, 0..20),
        scale in 0.001f64..1000.0,
    ) {
        let scaled: Vec<f64> = weights.iter().map(|weight| weight * scale).collect();
        let same = |left: Option<f64>, right: Option<f64>| match (left, right) {
            (None, None) => true,
            (Some(left), Some(right)) => close(left, right),
            _ => false,
        };
        prop_assert!(same(herfindahl_index(&scaled), herfindahl_index(&weights)));
        prop_assert!(same(effective_position_count(&scaled), effective_position_count(&weights)));
        prop_assert!(same(largest_weight(&scaled), largest_weight(&weights)));
    }

    #[test]
    fn concentration_ignores_non_positive_weights(
        weights in prop::collection::vec(-1.0f64..1.0, 0..20)
    ) {
        let positive: Vec<f64> = weights.iter().copied().filter(|weight| *weight > 0.0).collect();
        prop_assert_eq!(herfindahl_index(&weights), herfindahl_index(&positive));
        prop_assert_eq!(herfindahl_index(&weights).is_none(), positive.is_empty());
        prop_assert_eq!(effective_position_count(&weights).is_none(), positive.is_empty());
        prop_assert_eq!(largest_weight(&weights).is_none(), positive.is_empty());
    }

    #[test]
    fn risk_contributions_sum_to_one(
        (asset_returns, raw_weights) in (2usize..5, 3usize..40).prop_flat_map(|(assets, days)| (
            prop::collection::vec(prop::collection::vec(-0.3f64..0.3, days), assets),
            prop::collection::vec(0.01f64..1.0, assets),
        ))
    ) {
        let weights = normalized(&raw_weights);
        if let Some(contributions) = risk_contributions(&asset_returns, &weights) {
            prop_assert_eq!(contributions.len(), weights.len());
            let sum: f64 = contributions.iter().sum();
            prop_assert!((sum - 1.0).abs() <= 1e-6, "{}", sum);
        }
    }
}
