pub const PERIODS_PER_YEAR : f64 = 365.0;

pub fn equity_curve(daily_returns : &[f64]) -> Vec<f64>{
    let mut arr = Vec::new();
    let mut curr = 1.0;
    for d_return in daily_returns{
        curr = curr * (1.0 + d_return);
        arr.push(curr);
    }
    arr
}

pub fn total_return(daily_returns : &[f64]) -> f64{
    equity_curve(daily_returns).pop().unwrap() - 1.0
}

pub fn annualized_return(daily_return : &[f64]) -> Option<f64>{
    if daily_return.is_empty(){ return  None};
    let total =  if total_return(daily_return) <= 0.0{
        return None;
    } else {
        total_return(daily_return)
    };
    let days = daily_return.iter().count();
    
    Some(total.powf(PERIODS_PER_YEAR/days as f64)-1.0)
}
pub fn annualized_volatilty(daily_return : &[f64]) -> Option<f64>{
    todo!()
}
pub fn max_drawdown(daily_return : &[f64]) -> f64{
    todo!()
}

fn mean(values : &[f64]) -> Option<f64>{
    
   let total = values.iter().copied().reduce(|prev, next| prev + next)?;
   Some(total / values.iter().count() as f64)
}
fn sample_standard_deviation(values : &[f64]) -> Option<f64>{
    todo!()
}