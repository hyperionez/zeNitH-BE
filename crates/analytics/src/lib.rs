use std::ops::{Mul, Sub};

pub const PERIODS_PER_YEAR: f64 = 365.0;

pub fn equity_curve(daily_returns: &[f64]) -> Vec<f64> {
    let mut arr = Vec::new();
    let mut curr = 1.0;
    arr.push(curr);
    for d_return in daily_returns {
        curr *= 1.0 + d_return;
        arr.push(curr);
    }
    arr
}

pub fn summarize_return(daily_returns: &[f64]) -> f64 {
    daily_returns
        .iter()
        .copied()
        .reduce(|prev, next| prev + next)
        .unwrap_or(0.0)
}

pub fn total_return(daily_returns: &[f64]) -> f64 {
    let final_equity = equity_curve(daily_returns)
        .iter()
        .copied()
        .last()
        .unwrap_or(0.0);
    final_equity - 1.0
}

pub fn annualized_return(daily_returns: &[f64]) -> Option<f64> {
    if daily_returns.is_empty() {
        return None;
    };
    let total = total_return(daily_returns);
    let ending_equity = total + 1.0;
    if ending_equity <= 0.0 {
        return None;
    };

    let days = daily_returns.len();

    Some(ending_equity.powf(PERIODS_PER_YEAR / days as f64) - 1.0)
}
pub fn annualized_volatility(daily_return: &[f64]) -> Option<f64> {
    let std_dev_daily = sample_standard_deviation(daily_return)?;
    Some(std_dev_daily.mul(PERIODS_PER_YEAR.sqrt()))
}

pub fn max_drawdown(daily_return: &[f64]) -> f64 {
    let daily = equity_curve(daily_return);
    let mut top = 1.0;
    let mut max_dd = 0.0;
    for d in daily {
        if d > top {
            top = d
        };
        let dd = (d - top) / top;
        if dd < max_dd {
            max_dd = dd
        };
    }
    max_dd
}

pub fn sharpe_ratio(daily_returns: &[f64], annual_risk_free: f64) -> Option<f64> {
    if daily_returns.len() < 2 {
        return None;
    }
    let daily_risk_free = annual_risk_free / PERIODS_PER_YEAR;
    let mean_return_daily = mean(daily_returns)?;
    let std_dev_daily = sample_standard_deviation(daily_returns)?;
    if std_dev_daily == 0.0 {
        return None;
    }
    let sharpe_daily = (mean_return_daily - daily_risk_free) / std_dev_daily;
    Some(sharpe_daily * PERIODS_PER_YEAR.sqrt())
}

pub fn sortino_ratio(daily_returns: &[f64], annual_risk_free: f64) -> Option<f64> {
    if daily_returns.is_empty() {
        return None;
    }
    let daily_risk_free = annual_risk_free / PERIODS_PER_YEAR;
    let loss_record = drawdown_excess_return(daily_returns, daily_risk_free);
    let mean_return_daily = mean(daily_returns)?;
    let std_dev_sortino = sortino_deviation(&loss_record)?;
    if std_dev_sortino == 0.0 {
        return None;
    }
    let sortino_daily = (mean_return_daily - daily_risk_free) / std_dev_sortino;
    Some(sortino_daily * PERIODS_PER_YEAR.sqrt())
}

pub fn calmar_ratio(daily_returns: &[f64]) -> Option<f64> {
    let annualized_return = annualized_return(daily_returns)?;
    let max_dd_abs = max_drawdown(daily_returns).abs();
    if max_dd_abs == 0.0 {
        return None;
    }
    Some(annualized_return / max_dd_abs)
}

pub fn drawdown_excess_return(daily_returns: &[f64], daily_risk_free: f64) -> Vec<f64> {
    let mut loss_record: Vec<f64> = Vec::new();
    for record in daily_returns.iter().copied() {
        if (record - daily_risk_free) < 0.0 {
            loss_record.push(record - daily_risk_free);
        } else {
            loss_record.push(0.0);
        }
    }
    loss_record
}

pub fn value_at_risk(daily_returns: &[f64]) -> Option<f64> {
    Some(quantile(daily_returns, 0.05)?.mul(-1.0))
}

pub fn conditional_value_at_risk(daily_returns: &[f64]) -> Option<f64> {
    let value_at_risk = quantile(daily_returns, 0.05)?;
    let tail_returns: Vec<f64> = daily_returns
        .iter()
        .copied()
        .filter(|&daily_return| daily_return <= value_at_risk)
        .collect();
    Some(-mean(&tail_returns)?)
}

pub fn best_day(daily_returns: &[f64]) -> Option<f64> {
    if daily_returns.is_empty() {
        return None;
    }
    let mut sorted_daily_returns = daily_returns.to_vec();
    sorted_daily_returns.sort_by(f64::total_cmp);
    sorted_daily_returns.last().copied()
}

pub fn worst_day(daily_returns: &[f64]) -> Option<f64> {
    if daily_returns.is_empty() {
        return None;
    }
    let mut sorted_daily_returns = daily_returns.to_vec();
    sorted_daily_returns.sort_by(f64::total_cmp);
    sorted_daily_returns.first().copied()
}

pub fn positive_day_ratio(daily_returns: &[f64]) -> Option<f64> {
    if daily_returns.is_empty() {
        return None;
    }
    let positive = daily_returns.iter().copied().filter(|&x| x > 0.0).count();
    Some(positive as f64 / daily_returns.len() as f64)
}

fn mean(values: &[f64]) -> Option<f64> {
    if values.is_empty() {
        return None;
    }
    let total = summarize_return(values);
    Some(total / values.len() as f64)
}

fn sample_standard_deviation(values: &[f64]) -> Option<f64> {
    let n = values.len() as f64;
    if n <= 1.0 {
        return None;
    }
    let mean_value = mean(values)?;
    let arr: Vec<f64> = values.iter().copied().map(|v| v - mean_value).collect();
    let mut sum_quad = 0.0;
    for val in arr {
        sum_quad += val.powf(2.0);
    }
    let varians_sample = sum_quad / (n - 1.0);
    let std_dev_daily = varians_sample.sqrt();
    Some(std_dev_daily)
}

fn sortino_deviation(values: &[f64]) -> Option<f64> {
    let n = values.len() as f64;
    if n < 1.0 {
        return None;
    }
    let mut sum_quad = 0.0;
    for val in values.iter().copied() {
        sum_quad += val.powf(2.0);
    }
    let varians_sample = sum_quad / n;
    let std_dev_daily = varians_sample.sqrt();
    Some(std_dev_daily)
}

fn quantile(values: &[f64], probability: f64) -> Option<f64> {
    if values.is_empty() {
        return None;
    }
    let n = values.len();
    let mut values = values.to_vec();
    values.sort_by(f64::total_cmp);
    let position = (&n - 1) as f64 * &probability;
    let lower_bound_index = position.floor() as usize;
    let upper_bound_index = if (&n - 1) <= lower_bound_index + 1 {
        n - 1 as usize
    } else {
        lower_bound_index + 1
    };
    let decimal = position.fract();
    let bound = values.get(lower_bound_index).copied()?
        + (decimal
            * (values.get(upper_bound_index).copied()?
                - values.get(lower_bound_index).copied()?));
    Some(bound)
}
