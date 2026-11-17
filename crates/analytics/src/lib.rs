use std::ops::Mul;

pub const PERIODS_PER_YEAR : f64 = 365.0;

pub fn equity_curve(daily_returns : &[f64]) -> Vec<f64>{
    let mut arr = Vec::new();
    let mut curr = 1.0;
    arr.push(curr);
    for d_return in daily_returns{
        curr *= 1.0 + d_return;
        arr.push(curr);
    }
    arr
}

pub fn total_return(daily_returns : &[f64]) -> f64{
    let total = equity_curve(daily_returns).iter().copied().last().unwrap_or(0.0);
    total - 1.0
}

pub fn annualized_return(daily_return : &[f64]) -> Option<f64>{
    if daily_return.is_empty(){ return  None};
    let total =  if total_return(daily_return) <= 0.0{
        return None;
    } else {
        total_return(daily_return) + 1.0
    };
    let days = daily_return.len();
    
    Some(total.powf(PERIODS_PER_YEAR/days as f64)-1.0)
}
pub fn annualized_volatility(daily_return : &[f64]) -> Option<f64>{
    let std_dev_daily = sample_standard_deviation(daily_return)?;
    Some(std_dev_daily.mul(PERIODS_PER_YEAR.sqrt()))
}
pub fn max_drawdown(daily_return : &[f64]) -> f64{
    let daily = equity_curve(daily_return);
    let mut top = 1.0;
    let mut max_dd = 0.0;
    for d in daily{
        if d > top { 
            top = d
        };
        let dd = (d - top) / top;
        if dd < max_dd { max_dd = dd };
    }
    max_dd
}   

fn mean(values : &[f64]) -> Option<f64>{
   let total = values.iter().copied().reduce(|prev, next| prev + next)?;
   Some(total / values.len() as f64)
}

fn sample_standard_deviation(values : &[f64]) -> Option<f64>{
    let n = values.len() as f64;
    if n == 0.0 {return None}
    if n == 1.0 {return None}
    let mean_value = mean(values)?;
    let arr : Vec<f64> = values.iter().copied().map(|v| v - mean_value).collect();
    // let sum_quad = arr.iter().copied().reduce(|prev, next| prev.powf(2.0) + next.powf(2.0))?;
    let mut sum_quad = 0.0;
    for val in arr{
        sum_quad += val.powf(2.0);
    }
    let varians_sample =  sum_quad/(&n - 1.0);
    let std_dev_daily = varians_sample.sqrt();
    Some(std_dev_daily)
}