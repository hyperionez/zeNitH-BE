pub const EWMA_LAMBDA: f64 = 0.94;
pub const EWMA_WARMUP_DAYS: usize = 30;
pub const MIN_RESIDUALS: usize = 250;

const CORRELATION_TOLERANCE: f64 = 1e-9;
const CONSTANT_SERIES_TOLERANCE: f64 = 1e-12;

fn finite(values: &[f64]) -> bool {
    values.iter().all(|value| value.is_finite())
}

pub fn correlation_matrix(asset_returns: &[Vec<f64>]) -> Option<Vec<Vec<f64>>> {
    let day_count = asset_returns.first()?.len();
    if day_count < 2
        || asset_returns
            .iter()
            .any(|asset| asset.len() != day_count || !finite(asset))
    {
        return None;
    }
    let means: Vec<f64> = asset_returns
        .iter()
        .map(|asset| asset.iter().sum::<f64>() / day_count as f64)
        .collect();
    let deviations: Vec<f64> = asset_returns
        .iter()
        .zip(&means)
        .map(|(asset, mean)| {
            asset
                .iter()
                .map(|value| (value - mean).powi(2))
                .sum::<f64>()
                .sqrt()
        })
        .collect();
    let near_constant = asset_returns
        .iter()
        .zip(&deviations)
        .any(|(asset, deviation)| {
            let scale = asset
                .iter()
                .fold(0.0_f64, |largest, value| largest.max(value.abs()));
            !deviation.is_finite()
                || *deviation <= scale * (day_count as f64).sqrt() * CONSTANT_SERIES_TOLERANCE
        });
    if near_constant || !finite(&means) {
        return None;
    }
    let mut matrix = vec![vec![1.0; asset_returns.len()]; asset_returns.len()];
    for row in 0..asset_returns.len() {
        for column in 0..asset_returns.len() {
            if row == column {
                continue;
            }
            let products: f64 = asset_returns[row]
                .iter()
                .zip(&asset_returns[column])
                .map(|(left, right)| (left - means[row]) * (right - means[column]))
                .sum();
            let correlation = products / (deviations[row] * deviations[column]);
            if !correlation.is_finite() {
                return None;
            }
            matrix[row][column] = correlation.clamp(-1.0, 1.0);
        }
    }
    Some(matrix)
}

pub fn portfolio_forecast_variance(
    weights: &[f64],
    variances: &[f64],
    correlations: &[Vec<f64>],
) -> Option<f64> {
    let count = weights.len();
    if count == 0
        || variances.len() != count
        || correlations.len() != count
        || !finite(weights)
        || !finite(variances)
        || variances.iter().any(|variance| *variance < 0.0)
    {
        return None;
    }
    for (row, values) in correlations.iter().enumerate() {
        if values.len() != count
            || !finite(values)
            || (values[row] - 1.0).abs() > CORRELATION_TOLERANCE
            || values
                .iter()
                .any(|value| value.abs() > 1.0 + CORRELATION_TOLERANCE)
        {
            return None;
        }
        for (column, value) in values.iter().enumerate() {
            if (value - correlations[column][row]).abs() > CORRELATION_TOLERANCE {
                return None;
            }
        }
    }
    let sigmas: Vec<f64> = variances.iter().map(|variance| variance.sqrt()).collect();
    let scale: f64 = weights
        .iter()
        .zip(&sigmas)
        .map(|(weight, sigma)| (weight * sigma).abs())
        .sum::<f64>()
        .powi(2);
    let mut total = 0.0;
    for row in 0..count {
        for column in 0..count {
            total += weights[row]
                * weights[column]
                * sigmas[row]
                * sigmas[column]
                * correlations[row][column];
        }
    }
    if !total.is_finite() || !scale.is_finite() || total < -CORRELATION_TOLERANCE * scale {
        return None;
    }
    Some(total.max(0.0))
}

pub fn ewma_standardized_residuals(daily_returns: &[f64]) -> Option<Vec<f64>> {
    if daily_returns.len() <= EWMA_WARMUP_DAYS || !finite(daily_returns) {
        return None;
    }
    let warmup = &daily_returns[..EWMA_WARMUP_DAYS];
    let mut variance = warmup.iter().map(|value| value * value).sum::<f64>() / warmup.len() as f64;
    let mut residuals = Vec::with_capacity(daily_returns.len() - EWMA_WARMUP_DAYS);
    for value in &daily_returns[EWMA_WARMUP_DAYS..] {
        if !variance.is_finite() {
            return None;
        }
        if variance > 0.0 {
            let residual = value / variance.sqrt();
            if !residual.is_finite() {
                return None;
            }
            residuals.push(residual);
        }
        variance = EWMA_LAMBDA * variance + (1.0 - EWMA_LAMBDA) * value * value;
    }
    Some(residuals)
}

pub fn aligned_ewma_standardized_residuals(asset_returns: &[Vec<f64>]) -> Option<Vec<Vec<f64>>> {
    let day_count = asset_returns.first()?.len();
    if day_count <= EWMA_WARMUP_DAYS
        || asset_returns
            .iter()
            .any(|asset| asset.len() != day_count || !finite(asset))
    {
        return None;
    }
    let mut variances: Vec<f64> = asset_returns
        .iter()
        .map(|asset| {
            asset[..EWMA_WARMUP_DAYS]
                .iter()
                .map(|value| value * value)
                .sum::<f64>()
                / EWMA_WARMUP_DAYS as f64
        })
        .collect();
    let mut residuals = vec![Vec::with_capacity(day_count - EWMA_WARMUP_DAYS); asset_returns.len()];
    for day in EWMA_WARMUP_DAYS..day_count {
        if variances.iter().any(|variance| !variance.is_finite()) {
            return None;
        }
        if variances.iter().all(|variance| *variance > 0.0) {
            for (asset, series) in asset_returns.iter().enumerate() {
                let residual = series[day] / variances[asset].sqrt();
                if !residual.is_finite() {
                    return None;
                }
                residuals[asset].push(residual);
            }
        }
        for (asset, series) in asset_returns.iter().enumerate() {
            let value = series[day];
            variances[asset] = EWMA_LAMBDA * variances[asset] + (1.0 - EWMA_LAMBDA) * value * value;
        }
    }
    Some(residuals)
}

pub fn upper_triangle_len(asset_count: usize) -> Option<usize> {
    asset_count
        .checked_mul(asset_count.checked_sub(1)?)?
        .checked_div(2)
}

pub fn unpack_correlation_matrix(
    asset_count: usize,
    upper_triangle: &[f64],
) -> Option<Vec<Vec<f64>>> {
    if asset_count < 2
        || upper_triangle.len() != upper_triangle_len(asset_count)?
        || upper_triangle
            .iter()
            .any(|value| !value.is_finite() || value.abs() > 1.0)
    {
        return None;
    }
    let mut matrix = vec![vec![1.0; asset_count]; asset_count];
    let mut index = 0;
    for row in 0..asset_count {
        for column in row + 1..asset_count {
            matrix[row][column] = upper_triangle[index];
            matrix[column][row] = upper_triangle[index];
            index += 1;
        }
    }
    Some(matrix)
}

pub fn empirical_quantile(values: &[f64], probability: f64) -> Option<f64> {
    if values.is_empty() || !finite(values) || !(0.0..=1.0).contains(&probability) {
        return None;
    }
    let mut sorted = values.to_vec();
    sorted.sort_by(f64::total_cmp);
    let position = probability * (sorted.len() - 1) as f64;
    let lower = position.floor() as usize;
    let upper = position.ceil() as usize;
    let fraction = position - lower as f64;
    let quantile = sorted[lower] * (1.0 - fraction) + sorted[upper] * fraction;
    quantile.is_finite().then_some(quantile)
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ForecastVar {
    pub value_at_risk: f64,
    pub expected_shortfall: f64,
}

pub fn filtered_value_at_risk(
    standardized_residuals: &[f64],
    forecast_variance: f64,
    level: f64,
) -> Option<ForecastVar> {
    if standardized_residuals.len() < MIN_RESIDUALS
        || !forecast_variance.is_finite()
        || forecast_variance <= 0.0
        || !(0.5..1.0).contains(&level)
    {
        return None;
    }
    let quantile = empirical_quantile(standardized_residuals, 1.0 - level)?;
    let tail: Vec<f64> = standardized_residuals
        .iter()
        .copied()
        .filter(|value| *value <= quantile)
        .collect();
    let shortfall = if tail.is_empty() {
        quantile
    } else {
        tail.iter()
            .map(|value| value / tail.len() as f64)
            .sum::<f64>()
    };
    let sigma = forecast_variance.sqrt();
    let value_at_risk = (-quantile * sigma).max(0.0);
    let expected_shortfall = (-shortfall * sigma).max(0.0);
    (value_at_risk.is_finite() && expected_shortfall.is_finite()).then_some(ForecastVar {
        value_at_risk,
        expected_shortfall,
    })
}

fn log_likelihood(probability: f64, hits: usize, misses: usize) -> f64 {
    let mut total = 0.0;
    if hits > 0 {
        total += hits as f64 * probability.ln();
    }
    if misses > 0 {
        total += misses as f64 * (1.0 - probability).ln();
    }
    total
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CoverageTest {
    pub observations: usize,
    pub violations: usize,
    pub kupiec_statistic: f64,
    pub kupiec_p_value: f64,
    pub independence_statistic: f64,
    pub independence_p_value: f64,
    pub conditional_p_value: f64,
}

pub fn coverage_test(violations: &[bool], level: f64) -> Option<CoverageTest> {
    let count = violations.len();
    if count < 2 || !(0.5..1.0).contains(&level) {
        return None;
    }
    let expected = 1.0 - level;
    let violated = violations.iter().filter(|hit| **hit).count();
    let observed = violated as f64 / count as f64;
    let kupiec = (-2.0
        * (log_likelihood(expected, violated, count - violated)
            - log_likelihood(observed, violated, count - violated)))
    .max(0.0);
    let mut transitions = [[0usize; 2]; 2];
    for pair in violations.windows(2) {
        transitions[usize::from(pair[0])][usize::from(pair[1])] += 1;
    }
    let [[n00, n01], [n10, n11]] = transitions;
    let rate = |hits: usize, misses: usize| {
        if hits + misses == 0 {
            0.0
        } else {
            hits as f64 / (hits + misses) as f64
        }
    };
    let pooled = rate(n01 + n11, n00 + n10);
    let independence = (-2.0
        * (log_likelihood(pooled, n01 + n11, n00 + n10)
            - log_likelihood(rate(n01, n00), n01, n00)
            - log_likelihood(rate(n11, n10), n11, n10)))
    .max(0.0);
    Some(CoverageTest {
        observations: count,
        violations: violated,
        kupiec_statistic: kupiec,
        kupiec_p_value: chi_square_survival(kupiec, 1)?,
        independence_statistic: independence,
        independence_p_value: chi_square_survival(independence, 1)?,
        conditional_p_value: chi_square_survival(kupiec + independence, 2)?,
    })
}

pub fn chi_square_survival(statistic: f64, degrees_of_freedom: u8) -> Option<f64> {
    if !statistic.is_finite() || statistic < 0.0 {
        return None;
    }
    let survival = match degrees_of_freedom {
        1 => complementary_error_function((statistic / 2.0).sqrt()),
        2 => (-statistic / 2.0).exp(),
        _ => return None,
    };
    Some(survival.clamp(0.0, 1.0))
}

fn complementary_error_function(value: f64) -> f64 {
    let magnitude = value.abs();
    let t = 1.0 / (1.0 + 0.5 * magnitude);
    let polynomial = -magnitude * magnitude - 1.265_512_23
        + t * (1.000_023_68
            + t * (0.374_091_96
                + t * (0.096_784_18
                    + t * (-0.186_288_06
                        + t * (0.278_868_07
                            + t * (-1.135_203_98
                                + t * (1.488_515_87 + t * (-0.822_152_23 + t * 0.170_872_77))))))));
    let result = t * polynomial.exp();
    if value >= 0.0 {
        result
    } else {
        2.0 - result
    }
}

pub fn fz0_loss(
    realized_return: f64,
    value_at_risk: f64,
    expected_shortfall: f64,
    level: f64,
) -> Option<f64> {
    let valid = [realized_return, value_at_risk, expected_shortfall, level]
        .iter()
        .all(|value| value.is_finite())
        && value_at_risk > 0.0
        && expected_shortfall >= value_at_risk
        && level > 0.0
        && level < 1.0;
    if !valid {
        return None;
    }
    let alpha = 1.0 - level;
    let var_quantile = -value_at_risk;
    let es_quantile = -expected_shortfall;
    let shortfall = if realized_return <= var_quantile {
        var_quantile - realized_return
    } else {
        0.0
    };
    let loss =
        -shortfall / (alpha * es_quantile) + var_quantile / es_quantile + (-es_quantile).ln() - 1.0;
    loss.is_finite().then_some(loss)
}

pub fn average_fz0_loss(observations: &[(f64, f64, f64)], level: f64) -> Option<f64> {
    if observations.is_empty() {
        return None;
    }
    let total = observations
        .iter()
        .map(|(realized, var, es)| fz0_loss(*realized, *var, *es, level))
        .sum::<Option<f64>>()?;
    let mean = total / observations.len() as f64;
    mean.is_finite().then_some(mean)
}
