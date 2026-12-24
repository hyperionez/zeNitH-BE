pub mod ecod;
pub mod forecast_risk;
pub mod risk_attribution;

pub const PERIODS_PER_YEAR: f64 = 365.0;

const TAIL_PROBABILITY: f64 = 0.05;
const VARIANCE_FLOOR_RATIO: f64 = 1e-12;

pub fn equity_curve(daily_returns: &[f64]) -> Vec<f64> {
    let mut curve = Vec::new();
    let mut equity = 1.0;
    curve.push(equity);
    for daily_return in daily_returns {
        equity *= 1.0 + daily_return;
        curve.push(equity);
    }
    curve
}

pub fn total_return(daily_returns: &[f64]) -> f64 {
    let final_equity = equity_curve(daily_returns).last().copied().unwrap_or(0.0);
    final_equity - 1.0
}

pub fn annualized_return(daily_returns: &[f64]) -> Option<f64> {
    if daily_returns.is_empty() {
        return None;
    }
    let ending_equity = total_return(daily_returns) + 1.0;
    if ending_equity <= 0.0 {
        return None;
    }
    let days = daily_returns.len() as f64;
    Some(ending_equity.powf(PERIODS_PER_YEAR / days) - 1.0)
}

pub fn annualized_volatility(daily_returns: &[f64]) -> Option<f64> {
    let daily_volatility = sample_standard_deviation(daily_returns)?;
    Some(daily_volatility * PERIODS_PER_YEAR.sqrt())
}

pub fn max_drawdown(daily_returns: &[f64]) -> f64 {
    let curve = equity_curve(daily_returns);
    let mut peak = 1.0;
    let mut deepest_drawdown = 0.0;
    for equity in curve {
        if equity > peak {
            peak = equity;
        }
        let drawdown = (equity - peak) / peak;
        if drawdown < deepest_drawdown {
            deepest_drawdown = drawdown;
        }
    }
    deepest_drawdown
}

pub fn sharpe_ratio(daily_returns: &[f64], annual_risk_free_rate: f64) -> Option<f64> {
    let daily_risk_free_rate = annual_risk_free_rate / PERIODS_PER_YEAR;
    let mean_daily_return = mean(daily_returns)?;
    let daily_volatility = sample_standard_deviation(daily_returns)?;
    if daily_volatility == 0.0 {
        return None;
    }
    let daily_sharpe = (mean_daily_return - daily_risk_free_rate) / daily_volatility;
    Some(daily_sharpe * PERIODS_PER_YEAR.sqrt())
}

pub fn sortino_ratio(daily_returns: &[f64], annual_risk_free_rate: f64) -> Option<f64> {
    if daily_returns.is_empty() {
        return None;
    }
    let daily_risk_free_rate = annual_risk_free_rate / PERIODS_PER_YEAR;
    let shortfalls = downside_excess_returns(daily_returns, daily_risk_free_rate);
    let mean_daily_return = mean(daily_returns)?;
    let daily_downside_deviation = downside_deviation(&shortfalls)?;
    if daily_downside_deviation == 0.0 {
        return None;
    }
    let daily_sortino = (mean_daily_return - daily_risk_free_rate) / daily_downside_deviation;
    Some(daily_sortino * PERIODS_PER_YEAR.sqrt())
}

pub fn calmar_ratio(daily_returns: &[f64]) -> Option<f64> {
    let annualized_return = annualized_return(daily_returns)?;
    let drawdown_magnitude = max_drawdown(daily_returns).abs();
    if drawdown_magnitude == 0.0 {
        return None;
    }
    Some(annualized_return / drawdown_magnitude)
}

pub fn value_at_risk(daily_returns: &[f64]) -> Option<f64> {
    Some(-quantile(daily_returns, TAIL_PROBABILITY)?)
}

pub fn conditional_value_at_risk(daily_returns: &[f64]) -> Option<f64> {
    let cutoff = quantile(daily_returns, TAIL_PROBABILITY)?;
    let tail_returns: Vec<f64> = daily_returns
        .iter()
        .copied()
        .filter(|&daily_return| daily_return <= cutoff)
        .collect();
    Some(-mean(&tail_returns)?)
}

pub fn best_day(daily_returns: &[f64]) -> Option<f64> {
    daily_returns.iter().copied().reduce(f64::max)
}

pub fn worst_day(daily_returns: &[f64]) -> Option<f64> {
    daily_returns.iter().copied().reduce(f64::min)
}

pub fn positive_day_ratio(daily_returns: &[f64]) -> Option<f64> {
    if daily_returns.is_empty() {
        return None;
    }
    let positive_days = daily_returns
        .iter()
        .copied()
        .filter(|&daily_return| daily_return > 0.0)
        .count();
    Some(positive_days as f64 / daily_returns.len() as f64)
}

pub fn beta(daily_returns: &[f64], benchmark_returns: &[f64]) -> Option<f64> {
    let benchmark_variance = sample_covariance(benchmark_returns, benchmark_returns)?;
    if benchmark_variance <= 0.0 {
        return None;
    }
    Some(sample_covariance(daily_returns, benchmark_returns)? / benchmark_variance)
}

pub fn correlation(daily_returns: &[f64], benchmark_returns: &[f64]) -> Option<f64> {
    let covariance = sample_covariance(daily_returns, benchmark_returns)?;
    let portfolio_volatility = sample_standard_deviation(daily_returns)?;
    let benchmark_volatility = sample_standard_deviation(benchmark_returns)?;
    if portfolio_volatility == 0.0 || benchmark_volatility == 0.0 {
        return None;
    }
    Some(covariance / (portfolio_volatility * benchmark_volatility))
}

pub fn jensen_alpha(
    daily_returns: &[f64],
    benchmark_returns: &[f64],
    annual_risk_free_rate: f64,
) -> Option<f64> {
    let beta = beta(daily_returns, benchmark_returns)?;
    let daily_risk_free_rate = annual_risk_free_rate / PERIODS_PER_YEAR;
    let mean_excess_return = mean(daily_returns)? - daily_risk_free_rate;
    let mean_benchmark_excess_return = mean(benchmark_returns)? - daily_risk_free_rate;
    Some((mean_excess_return - beta * mean_benchmark_excess_return) * PERIODS_PER_YEAR)
}

pub fn tracking_error(daily_returns: &[f64], benchmark_returns: &[f64]) -> Option<f64> {
    annualized_volatility(&active_returns(daily_returns, benchmark_returns)?)
}

pub fn information_ratio(daily_returns: &[f64], benchmark_returns: &[f64]) -> Option<f64> {
    let active_returns = active_returns(daily_returns, benchmark_returns)?;
    let tracking_error = annualized_volatility(&active_returns)?;
    if tracking_error <= 0.0 {
        return None;
    }
    Some(mean(&active_returns)? * PERIODS_PER_YEAR / tracking_error)
}

pub fn treynor_ratio(
    daily_returns: &[f64],
    benchmark_returns: &[f64],
    annual_risk_free_rate: f64,
) -> Option<f64> {
    let beta = beta(daily_returns, benchmark_returns)?;
    if beta <= 0.0 {
        return None;
    }
    Some((annualized_return(daily_returns)? - annual_risk_free_rate) / beta)
}

pub fn portfolio_returns(asset_returns: &[Vec<f64>], weights: &[f64]) -> Option<Vec<f64>> {
    let day_count = common_day_count(asset_returns, weights)?;
    Some(
        (0..day_count)
            .map(|day| {
                asset_returns
                    .iter()
                    .zip(weights)
                    .map(|(asset, weight)| weight * asset[day])
                    .sum()
            })
            .collect(),
    )
}

pub fn risk_contributions(asset_returns: &[Vec<f64>], weights: &[f64]) -> Option<Vec<f64>> {
    let portfolio = portfolio_returns(asset_returns, weights)?;
    let portfolio_variance = sample_covariance(&portfolio, &portfolio)?;
    if portfolio_variance_is_negligible(asset_returns, weights, portfolio_variance)? {
        return None;
    }
    asset_returns
        .iter()
        .zip(weights)
        .map(|(asset, weight)| {
            Some(weight * sample_covariance(asset, &portfolio)? / portfolio_variance)
        })
        .collect()
}

pub fn diversification_ratio(asset_returns: &[Vec<f64>], weights: &[f64]) -> Option<f64> {
    let portfolio = portfolio_returns(asset_returns, weights)?;
    let portfolio_volatility = sample_standard_deviation(&portfolio)?;
    if portfolio_variance_is_negligible(asset_returns, weights, portfolio_volatility.powi(2))? {
        return None;
    }
    let weighted_asset_volatility = asset_returns
        .iter()
        .zip(weights)
        .map(|(asset, weight)| Some(weight * sample_standard_deviation(asset)?))
        .sum::<Option<f64>>()?;
    Some(weighted_asset_volatility / portfolio_volatility)
}

pub fn herfindahl_index(weights: &[f64]) -> Option<f64> {
    let total = positive_weight_total(weights);
    if total <= 0.0 {
        return None;
    }
    Some(
        positive_weights(weights)
            .map(|weight| (weight / total) * (weight / total))
            .sum(),
    )
}

pub fn effective_position_count(weights: &[f64]) -> Option<f64> {
    let herfindahl_index = herfindahl_index(weights)?;
    if herfindahl_index <= 0.0 {
        return None;
    }
    Some(1.0 / herfindahl_index)
}

pub fn largest_weight(weights: &[f64]) -> Option<f64> {
    let total = positive_weight_total(weights);
    positive_weights(weights)
        .reduce(f64::max)
        .map(|largest| largest / total)
}

fn common_day_count(asset_returns: &[Vec<f64>], weights: &[f64]) -> Option<usize> {
    if asset_returns.len() != weights.len() {
        return None;
    }
    let day_count = asset_returns.first()?.len();
    if asset_returns.iter().any(|asset| asset.len() != day_count) {
        return None;
    }
    Some(day_count)
}

fn portfolio_variance_is_negligible(
    asset_returns: &[Vec<f64>],
    weights: &[f64],
    portfolio_variance: f64,
) -> Option<bool> {
    let undiversified_volatility = asset_returns
        .iter()
        .zip(weights)
        .map(|(asset, weight)| Some(weight.abs() * sample_standard_deviation(asset)?))
        .sum::<Option<f64>>()?;
    Some(portfolio_variance <= VARIANCE_FLOOR_RATIO * undiversified_volatility.powi(2))
}

fn positive_weights(weights: &[f64]) -> impl Iterator<Item = f64> + '_ {
    weights.iter().copied().filter(|&weight| weight > 0.0)
}

fn positive_weight_total(weights: &[f64]) -> f64 {
    positive_weights(weights).sum()
}

fn active_returns(daily_returns: &[f64], benchmark_returns: &[f64]) -> Option<Vec<f64>> {
    if daily_returns.len() != benchmark_returns.len() {
        return None;
    }
    Some(
        daily_returns
            .iter()
            .zip(benchmark_returns)
            .map(|(daily_return, benchmark_return)| daily_return - benchmark_return)
            .collect(),
    )
}

fn sample_covariance(left: &[f64], right: &[f64]) -> Option<f64> {
    if left.len() != right.len() || left.len() < 2 {
        return None;
    }
    let left_mean = mean(left)?;
    let right_mean = mean(right)?;
    let sum_of_products: f64 = left
        .iter()
        .zip(right)
        .map(|(left_value, right_value)| (left_value - left_mean) * (right_value - right_mean))
        .sum();
    Some(sum_of_products / (left.len() as f64 - 1.0))
}

fn downside_excess_returns(daily_returns: &[f64], target_return: f64) -> Vec<f64> {
    daily_returns
        .iter()
        .map(|daily_return| {
            let excess_return = daily_return - target_return;
            if excess_return < 0.0 {
                excess_return
            } else {
                0.0
            }
        })
        .collect()
}

fn mean(values: &[f64]) -> Option<f64> {
    if values.is_empty() {
        return None;
    }
    Some(values.iter().sum::<f64>() / values.len() as f64)
}

fn sample_standard_deviation(values: &[f64]) -> Option<f64> {
    let n = values.len() as f64;
    if n <= 1.0 {
        return None;
    }
    let mean_value = mean(values)?;
    let sum_of_squared_deviations: f64 = values
        .iter()
        .map(|value| (value - mean_value).powf(2.0))
        .sum();
    let sample_variance = sum_of_squared_deviations / (n - 1.0);
    Some(sample_variance.sqrt())
}

fn downside_deviation(shortfalls: &[f64]) -> Option<f64> {
    if shortfalls.is_empty() {
        return None;
    }
    let sum_of_squares: f64 = shortfalls.iter().map(|shortfall| shortfall.powf(2.0)).sum();
    let mean_squared_shortfall = sum_of_squares / shortfalls.len() as f64;
    Some(mean_squared_shortfall.sqrt())
}

fn quantile(values: &[f64], probability: f64) -> Option<f64> {
    let mut sorted_values = values.to_vec();
    sorted_values.sort_by(f64::total_cmp);
    let last_index = sorted_values.len().checked_sub(1)?;
    let position = last_index as f64 * probability;
    let lower_index = position.floor() as usize;
    let upper_index = (lower_index + 1).min(last_index);
    let lower_value = sorted_values[lower_index];
    let upper_value = sorted_values[upper_index];
    Some(lower_value + position.fract() * (upper_value - lower_value))
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct HistogramBin {
    pub lower: f64,
    pub upper: f64,
    pub count: usize,
}

pub fn rolling_annualized_volatility(daily_returns: &[f64], window: usize) -> Vec<Option<f64>> {
    rolling(daily_returns, window, annualized_volatility)
}

pub fn rolling_sharpe_ratio(
    daily_returns: &[f64],
    window: usize,
    annual_risk_free_rate: f64,
) -> Vec<Option<f64>> {
    rolling(daily_returns, window, |slice| {
        sharpe_ratio(slice, annual_risk_free_rate)
    })
}

pub fn drawdown_series(daily_returns: &[f64]) -> Vec<f64> {
    let mut peak = 1.0;
    equity_curve(daily_returns)
        .into_iter()
        .map(|equity| {
            if equity > peak {
                peak = equity;
            }
            (equity - peak) / peak
        })
        .collect()
}

pub fn paired_observations(left: &[Option<f64>], right: &[Option<f64>]) -> (Vec<f64>, Vec<f64>) {
    left.iter()
        .zip(right)
        .filter_map(|(left_value, right_value)| left_value.zip(*right_value))
        .unzip()
}

pub fn pairwise_correlation(left: &[Option<f64>], right: &[Option<f64>]) -> Option<f64> {
    let (left, right) = paired_observations(left, right);
    correlation(&left, &right).map(|value| value.clamp(-1.0, 1.0))
}

pub fn pairwise_beta(
    asset_returns: &[Option<f64>],
    benchmark_returns: &[Option<f64>],
) -> Option<f64> {
    let (asset_returns, benchmark_returns) = paired_observations(asset_returns, benchmark_returns);
    beta(&asset_returns, &benchmark_returns)
}

pub fn correlation_matrix(series: &[Vec<Option<f64>>]) -> Vec<Vec<Option<f64>>> {
    (0..series.len())
        .map(|row| {
            (0..series.len())
                .map(|column| {
                    let value =
                        pairwise_correlation(&series[row.min(column)], &series[row.max(column)]);
                    if row == column {
                        value.map(|_| 1.0)
                    } else {
                        value
                    }
                })
                .collect()
        })
        .collect()
}

pub fn histogram(values: &[f64], bin_count: usize) -> Vec<HistogramBin> {
    let finite: Vec<f64> = values
        .iter()
        .copied()
        .filter(|value| value.is_finite())
        .collect();
    let (Some(lowest), Some(highest)) = (
        finite.iter().copied().reduce(f64::min),
        finite.iter().copied().reduce(f64::max),
    ) else {
        return Vec::new();
    };
    if bin_count == 0 {
        return Vec::new();
    }
    let width = (highest - lowest) / bin_count as f64;
    if width <= 0.0 {
        return vec![HistogramBin {
            lower: lowest,
            upper: highest,
            count: finite.len(),
        }];
    }
    let mut bins: Vec<HistogramBin> = (0..bin_count)
        .map(|index| HistogramBin {
            lower: lowest + width * index as f64,
            upper: if index + 1 == bin_count {
                highest
            } else {
                lowest + width * (index + 1) as f64
            },
            count: 0,
        })
        .collect();
    for value in finite {
        if let Some(index) = bin_index(&bins, value) {
            bins[index].count += 1;
        }
    }
    bins
}

pub fn bin_index(bins: &[HistogramBin], value: f64) -> Option<usize> {
    let first = bins.first()?;
    let last = bins.last()?;
    if !(first.lower <= value && value <= last.upper) {
        return None;
    }
    bins.iter()
        .position(|bin| value < bin.upper)
        .or(Some(bins.len() - 1))
}

fn rolling(
    values: &[f64],
    window: usize,
    metric: impl Fn(&[f64]) -> Option<f64>,
) -> Vec<Option<f64>> {
    (0..values.len())
        .map(|end| {
            if window == 0 || end + 1 < window {
                None
            } else {
                metric(&values[end + 1 - window..=end])
            }
        })
        .collect()
}
