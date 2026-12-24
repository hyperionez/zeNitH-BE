use crate::forecast_risk::{correlation_matrix, empirical_quantile, MIN_RESIDUALS};

pub const MAX_JACOBI_SWEEPS: usize = 100;
pub const JACOBI_TOLERANCE: f64 = 1e-12;
pub const CHOLESKY_JITTER: f64 = 1e-6;
pub const CORRELATION_TOLERANCE: f64 = 1e-9;
pub const PSD_TOLERANCE: f64 = 1e-9;
pub const MIN_FACTOR_DAYS: usize = 30;

const VARIANCE_FLOOR: f64 = 1e-24;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MultivariateFhsMode {
    Direct,
    CholeskyRecolored,
}

impl MultivariateFhsMode {
    pub fn from_label(label: &str) -> Self {
        match label {
            "cholesky_recolored" => Self::CholeskyRecolored,
            _ => Self::Direct,
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Direct => "direct",
            Self::CholeskyRecolored => "cholesky_recolored",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct VolatilityContribution {
    pub marginal: f64,
    pub component: f64,
    pub share: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct MultivariateVarResult {
    pub value_at_risk: f64,
    pub expected_shortfall: f64,
    pub tail_count: usize,
    pub sample_count: usize,
    pub component_es: Vec<f64>,
    pub component_es_share: Vec<f64>,
    pub mode_used: MultivariateFhsMode,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DiversificationBets {
    pub effective_bets: f64,
    pub risky_asset_count: usize,
    pub efficiency_ratio: f64,
    pub factor_shares: Vec<f64>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct BtcAssetBeta {
    pub beta: f64,
    pub weighted_beta: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BtcFactorDecomposition {
    pub portfolio_beta: f64,
    pub systematic_volatility: f64,
    pub idiosyncratic_volatility: f64,
    pub r_squared: f64,
    pub asset_betas: Vec<BtcAssetBeta>,
}

fn finite(values: &[f64]) -> bool {
    values.iter().all(|value| value.is_finite())
}

fn valid_weights(weights: &[f64]) -> bool {
    !weights.is_empty()
        && weights
            .iter()
            .all(|weight| weight.is_finite() && *weight >= 0.0)
}

fn valid_variances(variances: &[f64], count: usize) -> bool {
    variances.len() == count
        && variances
            .iter()
            .all(|variance| variance.is_finite() && *variance >= 0.0)
}

fn normalized(weights: &[f64]) -> Option<Vec<f64>> {
    if !valid_weights(weights) {
        return None;
    }
    let total: f64 = weights.iter().sum();
    if !total.is_finite() || total <= 0.0 {
        return None;
    }
    Some(weights.iter().map(|weight| weight / total).collect())
}

fn has_correlation_shape(matrix: &[Vec<f64>]) -> bool {
    let count = matrix.len();
    count > 0
        && matrix.iter().enumerate().all(|(row, values)| {
            values.len() == count
                && finite(values)
                && (values[row] - 1.0).abs() <= CORRELATION_TOLERANCE
                && values
                    .iter()
                    .all(|value| value.abs() <= 1.0 + CORRELATION_TOLERANCE)
                && values.iter().enumerate().all(|(column, value)| {
                    (value - matrix[column][row]).abs() <= CORRELATION_TOLERANCE
                })
        })
}

fn is_square_symmetric(matrix: &[Vec<f64>]) -> bool {
    let count = matrix.len();
    count > 0
        && matrix
            .iter()
            .all(|values| values.len() == count && finite(values))
        && (0..count).all(|row| {
            (0..row).all(|column| {
                let (upper, lower) = (matrix[row][column], matrix[column][row]);
                let scale = upper.abs().max(lower.abs()).max(1.0);
                (upper - lower).abs() <= CORRELATION_TOLERANCE * scale
            })
        })
}

pub fn symmetric_eigen(matrix: &[Vec<f64>]) -> Option<(Vec<f64>, Vec<Vec<f64>>)> {
    let count = matrix.len();
    if !is_square_symmetric(matrix) {
        return None;
    }
    let mut values: Vec<Vec<f64>> = matrix.to_vec();
    let mut vectors: Vec<Vec<f64>> = (0..count)
        .map(|row| {
            (0..count)
                .map(|column| f64::from(u8::from(row == column)))
                .collect()
        })
        .collect();
    let frobenius: f64 = values
        .iter()
        .flatten()
        .map(|value| value * value)
        .sum::<f64>()
        .sqrt();
    if frobenius == 0.0 {
        return Some((vec![0.0; count], vectors));
    }
    for _ in 0..MAX_JACOBI_SWEEPS {
        let off_diagonal: f64 = (0..count)
            .flat_map(|row| (row + 1..count).map(move |column| (row, column)))
            .map(|(row, column)| values[row][column] * values[row][column])
            .sum::<f64>()
            .sqrt();
        if !off_diagonal.is_finite() {
            return None;
        }
        if off_diagonal <= JACOBI_TOLERANCE * frobenius {
            let eigenvalues: Vec<f64> = (0..count).map(|index| values[index][index]).collect();
            return finite(&eigenvalues).then_some((eigenvalues, vectors));
        }
        for first in 0..count {
            for second in first + 1..count {
                let pivot = values[first][second];
                if pivot == 0.0 {
                    continue;
                }
                let theta = (values[second][second] - values[first][first]) / (2.0 * pivot);
                let tangent = theta.signum() / (theta.abs() + (theta * theta + 1.0).sqrt());
                let cosine = 1.0 / (tangent * tangent + 1.0).sqrt();
                let sine = tangent * cosine;
                for row in values.iter_mut() {
                    let left = row[first];
                    let right = row[second];
                    row[first] = cosine * left - sine * right;
                    row[second] = sine * left + cosine * right;
                }
                for column in 0..count {
                    let upper = values[first][column];
                    let lower = values[second][column];
                    values[first][column] = cosine * upper - sine * lower;
                    values[second][column] = sine * upper + cosine * lower;
                }
                for row in vectors.iter_mut() {
                    let left = row[first];
                    let right = row[second];
                    row[first] = cosine * left - sine * right;
                    row[second] = sine * left + cosine * right;
                }
            }
        }
    }
    None
}

pub fn minimum_eigenvalue(matrix: &[Vec<f64>]) -> Option<f64> {
    symmetric_eigen(matrix)?.0.into_iter().reduce(f64::min)
}

pub fn is_valid_correlation_matrix(matrix: &[Vec<f64>]) -> bool {
    has_correlation_shape(matrix)
        && minimum_eigenvalue(matrix)
            .is_some_and(|smallest| smallest >= -PSD_TOLERANCE * matrix.len() as f64)
}

pub fn cholesky_lower(matrix: &[Vec<f64>]) -> Option<Vec<Vec<f64>>> {
    let count = matrix.len();
    if !is_square_symmetric(matrix) {
        return None;
    }
    let mut lower = vec![vec![0.0; count]; count];
    for row in 0..count {
        for column in 0..=row {
            let partial: f64 = (0..column)
                .map(|index| lower[row][index] * lower[column][index])
                .sum();
            if row == column {
                let diagonal = matrix[row][row] - partial;
                if !diagonal.is_finite() || diagonal <= 0.0 {
                    return None;
                }
                lower[row][column] = diagonal.sqrt();
            } else {
                let value = (matrix[row][column] - partial) / lower[column][column];
                if !value.is_finite() {
                    return None;
                }
                lower[row][column] = value;
            }
        }
    }
    Some(lower)
}

fn cholesky_with_jitter(matrix: &[Vec<f64>]) -> Option<Vec<Vec<f64>>> {
    cholesky_lower(matrix).or_else(|| {
        let jittered: Vec<Vec<f64>> = matrix
            .iter()
            .enumerate()
            .map(|(row, values)| {
                values
                    .iter()
                    .enumerate()
                    .map(|(column, value)| {
                        if row == column {
                            value + CHOLESKY_JITTER
                        } else {
                            *value
                        }
                    })
                    .collect()
            })
            .collect();
        cholesky_lower(&jittered)
    })
}

fn covariance_times(weights: &[f64], sigmas: &[f64], correlations: &[Vec<f64>]) -> Vec<f64> {
    (0..weights.len())
        .map(|row| {
            (0..weights.len())
                .map(|column| {
                    sigmas[row] * sigmas[column] * correlations[row][column] * weights[column]
                })
                .sum()
        })
        .collect()
}

pub fn volatility_attribution(
    weights: &[f64],
    variances: &[f64],
    correlations: &[Vec<f64>],
) -> Option<Vec<VolatilityContribution>> {
    let count = weights.len();
    if !valid_weights(weights)
        || !valid_variances(variances, count)
        || correlations.len() != count
        || !is_valid_correlation_matrix(correlations)
    {
        return None;
    }
    let sigmas: Vec<f64> = variances.iter().map(|variance| variance.sqrt()).collect();
    let exposure = covariance_times(weights, &sigmas, correlations);
    let portfolio_variance: f64 = weights
        .iter()
        .zip(&exposure)
        .map(|(weight, value)| weight * value)
        .sum();
    if !portfolio_variance.is_finite() || portfolio_variance <= VARIANCE_FLOOR {
        return None;
    }
    let portfolio_volatility = portfolio_variance.sqrt();
    let contributions: Vec<VolatilityContribution> = weights
        .iter()
        .zip(&exposure)
        .map(|(weight, value)| {
            let marginal = value / portfolio_volatility;
            let component = weight * marginal;
            VolatilityContribution {
                marginal,
                component,
                share: component / portfolio_volatility,
            }
        })
        .collect();
    contributions
        .iter()
        .all(|item| {
            item.marginal.is_finite() && item.component.is_finite() && item.share.is_finite()
        })
        .then_some(contributions)
}

fn recolored_scenarios(
    residuals: &[Vec<f64>],
    forecast_correlations: &[Vec<f64>],
) -> Option<Vec<Vec<f64>>> {
    let historical = correlation_matrix(residuals)?;
    let historical_lower = cholesky_with_jitter(&historical)?;
    let forecast_lower = cholesky_with_jitter(forecast_correlations)?;
    let count = residuals.len();
    let samples = residuals.first()?.len();
    let mut recolored = vec![vec![0.0; samples]; count];
    let mut whitened = vec![0.0; count];
    for sample in 0..samples {
        for row in 0..count {
            let partial: f64 = (0..row)
                .map(|column| historical_lower[row][column] * whitened[column])
                .sum();
            whitened[row] = (residuals[row][sample] - partial) / historical_lower[row][row];
        }
        for row in 0..count {
            let value: f64 = (0..=row)
                .map(|column| forecast_lower[row][column] * whitened[column])
                .sum();
            if !value.is_finite() {
                return None;
            }
            recolored[row][sample] = value;
        }
    }
    Some(recolored)
}

pub fn multivariate_filtered_var_es(
    weights: &[f64],
    forecast_variances: &[f64],
    forecast_correlations: &[Vec<f64>],
    asset_standardized_residuals: &[Vec<f64>],
    level: f64,
    mode: MultivariateFhsMode,
) -> Option<MultivariateVarResult> {
    let count = weights.len();
    let samples = asset_standardized_residuals.first()?.len();
    if !valid_weights(weights)
        || !valid_variances(forecast_variances, count)
        || forecast_correlations.len() != count
        || !is_valid_correlation_matrix(forecast_correlations)
        || asset_standardized_residuals.len() != count
        || samples < MIN_RESIDUALS
        || asset_standardized_residuals
            .iter()
            .any(|series| series.len() != samples || !finite(series))
        || !level.is_finite()
        || !(0.5..1.0).contains(&level)
    {
        return None;
    }
    let (scenarios, mode_used) = match mode {
        MultivariateFhsMode::CholeskyRecolored => {
            match recolored_scenarios(asset_standardized_residuals, forecast_correlations) {
                Some(recolored) => (recolored, MultivariateFhsMode::CholeskyRecolored),
                None => (
                    asset_standardized_residuals.to_vec(),
                    MultivariateFhsMode::Direct,
                ),
            }
        }
        MultivariateFhsMode::Direct => (
            asset_standardized_residuals.to_vec(),
            MultivariateFhsMode::Direct,
        ),
    };
    let sigmas: Vec<f64> = forecast_variances
        .iter()
        .map(|variance| variance.sqrt())
        .collect();
    let asset_losses: Vec<Vec<f64>> = scenarios
        .iter()
        .zip(weights.iter().zip(&sigmas))
        .map(|(series, (weight, sigma))| {
            series.iter().map(|value| -weight * sigma * value).collect()
        })
        .collect();
    let losses: Vec<f64> = (0..samples)
        .map(|sample| asset_losses.iter().map(|series| series[sample]).sum())
        .collect();
    if !finite(&losses) {
        return None;
    }
    let value_at_risk = empirical_quantile(&losses, level)?;
    let tail: Vec<usize> = (0..samples)
        .filter(|sample| losses[*sample] >= value_at_risk)
        .collect();
    if tail.is_empty() {
        return None;
    }
    let component_es: Vec<f64> = asset_losses
        .iter()
        .map(|series| tail.iter().map(|sample| series[*sample]).sum::<f64>() / tail.len() as f64)
        .collect();
    let expected_shortfall: f64 = component_es.iter().sum();
    if !expected_shortfall.is_finite() || !finite(&component_es) {
        return None;
    }
    let component_es_share: Vec<f64> = component_es
        .iter()
        .map(|value| {
            if expected_shortfall == 0.0 {
                0.0
            } else {
                value / expected_shortfall
            }
        })
        .collect();
    if !finite(&component_es_share) {
        return None;
    }
    Some(MultivariateVarResult {
        value_at_risk,
        expected_shortfall,
        tail_count: tail.len(),
        sample_count: samples,
        component_es,
        component_es_share,
        mode_used,
    })
}

pub fn effective_number_of_bets(
    risky_weights: &[f64],
    variances: &[f64],
    correlations: &[Vec<f64>],
) -> Option<DiversificationBets> {
    let count = risky_weights.len();
    let weights = normalized(risky_weights)?;
    if !valid_variances(variances, count)
        || correlations.len() != count
        || !is_valid_correlation_matrix(correlations)
    {
        return None;
    }
    let risky_asset_count = weights.iter().filter(|weight| **weight > 0.0).count();
    if risky_asset_count == 1 {
        return Some(DiversificationBets {
            effective_bets: 1.0,
            risky_asset_count,
            efficiency_ratio: 1.0,
            factor_shares: vec![1.0],
        });
    }
    let sigmas: Vec<f64> = variances.iter().map(|variance| variance.sqrt()).collect();
    let covariance: Vec<Vec<f64>> = (0..count)
        .map(|row| {
            (0..count)
                .map(|column| sigmas[row] * sigmas[column] * correlations[row][column])
                .collect()
        })
        .collect();
    let (eigenvalues, eigenvectors) = symmetric_eigen(&covariance)?;
    let contributions: Vec<f64> = (0..count)
        .map(|factor| {
            let exposure: f64 = (0..count)
                .map(|asset| eigenvectors[asset][factor] * weights[asset])
                .sum();
            exposure * exposure * eigenvalues[factor].max(0.0)
        })
        .collect();
    let total: f64 = contributions.iter().sum();
    if !total.is_finite() || total <= VARIANCE_FLOOR {
        return None;
    }
    let mut factor_shares: Vec<f64> = contributions.iter().map(|value| value / total).collect();
    factor_shares.sort_by(|left, right| right.total_cmp(left));
    let entropy: f64 = factor_shares
        .iter()
        .filter(|share| **share > 0.0)
        .map(|share| -share * share.ln())
        .sum();
    let effective_bets = entropy.exp();
    if !effective_bets.is_finite() {
        return None;
    }
    Some(DiversificationBets {
        effective_bets,
        risky_asset_count,
        efficiency_ratio: effective_bets / risky_asset_count as f64,
        factor_shares,
    })
}

fn sample_mean(values: &[f64]) -> f64 {
    values.iter().sum::<f64>() / values.len() as f64
}

fn sample_covariance(left: &[f64], right: &[f64]) -> f64 {
    let left_mean = sample_mean(left);
    let right_mean = sample_mean(right);
    left.iter()
        .zip(right)
        .map(|(first, second)| (first - left_mean) * (second - right_mean))
        .sum::<f64>()
        / (left.len() as f64 - 1.0)
}

pub fn btc_factor_decomposition(
    risky_weights: &[f64],
    asset_returns: &[Vec<f64>],
    btc_returns: &[f64],
) -> Option<BtcFactorDecomposition> {
    let weights = normalized(risky_weights)?;
    let days = btc_returns.len();
    if asset_returns.len() != weights.len()
        || days < MIN_FACTOR_DAYS
        || !finite(btc_returns)
        || asset_returns
            .iter()
            .any(|series| series.len() != days || !finite(series))
    {
        return None;
    }
    let btc_variance = sample_covariance(btc_returns, btc_returns);
    if !btc_variance.is_finite() || btc_variance <= VARIANCE_FLOOR {
        return None;
    }
    let betas: Vec<f64> = asset_returns
        .iter()
        .map(|series| sample_covariance(series, btc_returns) / btc_variance)
        .collect();
    let portfolio: Vec<f64> = (0..days)
        .map(|day| {
            weights
                .iter()
                .zip(asset_returns)
                .map(|(weight, series)| weight * series[day])
                .sum()
        })
        .collect();
    let portfolio_variance = sample_covariance(&portfolio, &portfolio);
    if !portfolio_variance.is_finite() || portfolio_variance <= VARIANCE_FLOOR || !finite(&betas) {
        return None;
    }
    let portfolio_beta: f64 = weights
        .iter()
        .zip(&betas)
        .map(|(weight, beta)| weight * beta)
        .sum();
    let systematic_variance =
        (portfolio_beta * portfolio_beta * btc_variance).min(portfolio_variance);
    let idiosyncratic_variance = (portfolio_variance - systematic_variance).max(0.0);
    Some(BtcFactorDecomposition {
        portfolio_beta,
        systematic_volatility: systematic_variance.sqrt(),
        idiosyncratic_volatility: idiosyncratic_variance.sqrt(),
        r_squared: (systematic_variance / portfolio_variance).clamp(0.0, 1.0),
        asset_betas: weights
            .iter()
            .zip(&betas)
            .map(|(weight, beta)| BtcAssetBeta {
                beta: *beta,
                weighted_beta: weight * beta,
            })
            .collect(),
    })
}
