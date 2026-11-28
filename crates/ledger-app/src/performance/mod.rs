mod attribution;
mod covered;
mod history;
mod overview;
mod prices;

pub use attribution::{return_attribution, AssetAttribution, ReturnAttribution};
pub use covered::{covered_daily_returns, CarriedPrice, CoveredDailyReturn};
pub use history::{
    performance_history, DrawdownPoint, MonthlyReturn, PerformanceHistory, ReturnDistribution,
    RollingPoint,
};
pub use overview::{
    performance_overview, PerformanceOverview, PerformancePeriod, PeriodPerformance,
};

pub(crate) use covered::{close_as_of, covered_steps, CoveredStep};
pub(crate) use history::daily_return_on;
pub(crate) use overview::{day_start_snapshot, occurred_before};
pub(crate) use prices::{first_needed_day, hourly_close_as_of, load_daily_closes};

pub const PRICE_LOAD_DAYS_BEFORE_FIRST_EVENT: i64 = 30;
pub const ROLLING_WINDOW_DAYS: usize = 30;
pub const RETURN_HISTOGRAM_BINS: usize = 20;
pub const DAY_REFERENCE_MAX_AGE_HOURS: i64 = 2;
pub const WEEK_REFERENCE_MAX_AGE_HOURS: i64 = 24;
pub const MONTH_REFERENCE_MAX_AGE_HOURS: i64 = 48;
