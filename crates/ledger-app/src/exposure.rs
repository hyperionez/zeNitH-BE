use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Duration, NaiveDate, Utc};
use ledger_core::{Event, EventType, LedgerState};
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;

use crate::categories::{asset_categories, AssetCategory, CategoryStore};
use crate::market::{validate_asset_symbol, PriceStore, SettingsStore, USD_CASH_ASSET};
use crate::performance::{
    daily_return_on, day_start_snapshot, hourly_close_as_of, load_daily_closes, occurred_before,
    DAY_REFERENCE_MAX_AGE_HOURS, MONTH_REFERENCE_MAX_AGE_HOURS, WEEK_REFERENCE_MAX_AGE_HOURS,
};
use crate::risk::{effective_events, window_days, DailyCloses, RiskWindow, Undefined};
use crate::valuation::{held_assets, holding_value, latest_closes, round_usd, value_state};
use crate::{AppError, Clock, LedgerStore, Valuation};

pub const MAX_CORRELATION_ASSETS: usize = 20;
pub const BETA_WINDOW_DAYS: i64 = 365;
pub const STRESS_BENCHMARK_SHOCKS: [f64; 3] = [-0.1, -0.2, -0.3];
pub const STRESS_COMBINED_BENCHMARK_SHOCK: f64 = -0.2;
pub const STRESS_COMBINED_ALTCOIN_SHOCK: f64 = -0.4;
pub const HISTORICAL_REPLAY_DAYS: i64 = 7;
pub const BASIS_POINT_DECIMAL_PLACES: u32 = 2;
pub const MAX_STRESS_BETA: f64 = 10.0;
pub const MAX_STRESS_GAIN: f64 = 10.0;

const BASIS_POINTS_PER_UNIT: Decimal = Decimal::from_parts(10_000, 0, 0, false, 0);
const CHANGE_REFERENCES: [(i64, i64); 3] = [
    (1, DAY_REFERENCE_MAX_AGE_HOURS),
    (7, WEEK_REFERENCE_MAX_AGE_HOURS),
    (30, MONTH_REFERENCE_MAX_AGE_HOURS),
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AssetMarketStats {
    pub asset: String,
    pub held: bool,
    pub targeted: bool,
    pub is_benchmark: bool,
    pub last_price: Option<Decimal>,
    pub priced_at: Option<DateTime<Utc>>,
    pub change_24h: Option<Decimal>,
    pub change_7d: Option<Decimal>,
    pub change_30d: Option<Decimal>,
    pub pnl_24h_usd: Option<Decimal>,
    pub pnl_24h_bps: Option<Decimal>,
}

fn price_change(current: Decimal, previous: Decimal) -> Option<Decimal> {
    current
        .checked_div(previous)
        .and_then(|ratio| ratio.checked_sub(Decimal::ONE))
}

async fn current_valuation(
    ledger: &impl LedgerStore,
    prices: &impl PriceStore,
    clock: &impl Clock,
) -> Result<Valuation, AppError> {
    let projection = ledger.projection().await?;
    let latest = latest_closes(prices, &projection.state).await?;
    value_state(&projection.state, &latest, clock.now())
}

fn overflow() -> AppError {
    AppError::InvalidQuery("nilai pasar melampaui batas desimal".to_string())
}

fn trade_cash_flows(event: &Event) -> Vec<(&String, Decimal)> {
    let Some(asset) = event.asset.as_ref() else {
        return Vec::new();
    };
    let flows = match event.event_type {
        EventType::Buy | EventType::FiatBuy => event
            .amount_usd
            .checked_add(event.fee_usd)
            .map(|cash| vec![(asset, -cash)]),
        EventType::Sell | EventType::FiatSell => event
            .amount_usd
            .checked_sub(event.fee_usd)
            .map(|cash| vec![(asset, cash)]),
        EventType::Swap => event.to_asset.as_ref().and_then(|to_asset| {
            event
                .amount_usd
                .checked_sub(event.fee_usd)
                .map(|net_value| vec![(asset, net_value), (to_asset, -net_value)])
        }),
        _ => None,
    };
    flows.unwrap_or_default()
}

fn quantity_of(state: &LedgerState, asset: &str) -> Decimal {
    state
        .positions
        .get(asset)
        .map_or(Decimal::ZERO, |position| position.quantity)
}

fn position_value(quantity: Decimal, price: Option<Decimal>) -> Option<Decimal> {
    if quantity.is_zero() {
        return Some(Decimal::ZERO);
    }
    holding_value(quantity, price?).ok()
}

fn day_pnl(
    start_quantity: Decimal,
    end_quantity: Decimal,
    start_price: Option<Decimal>,
    latest_price: Option<Decimal>,
    trade_cash: Decimal,
) -> Option<Decimal> {
    position_value(end_quantity, latest_price)?
        .checked_sub(position_value(start_quantity, start_price)?)?
        .checked_add(trade_cash)
        .map(round_usd)
}

pub async fn asset_market_stats(
    ledger: &impl LedgerStore,
    prices: &impl PriceStore,
    settings_store: &impl SettingsStore,
    clock: &impl Clock,
) -> Result<Vec<AssetMarketStats>, AppError> {
    let settings = settings_store.load_settings().await?;
    let projection = ledger.projection().await?;
    let state = &projection.state;
    let dated_events = effective_events(&projection.events)?;
    let day = day_start_snapshot(prices, &dated_events, state, &[], clock.now()).await?;
    let mut window_trades: BTreeMap<&String, Decimal> = BTreeMap::new();
    for (_, event) in &dated_events {
        if occurred_before(event, day.start) {
            continue;
        }
        for (asset, cash) in trade_cash_flows(event) {
            let total = window_trades.entry(asset).or_insert(Decimal::ZERO);
            *total = total.checked_add(cash).ok_or_else(overflow)?;
        }
    }
    let start_state = day.state.as_ref().ok();
    let start_value = day
        .value
        .clone()
        .ok()
        .filter(|value| *value > Decimal::ZERO);
    let assets: BTreeSet<String> = held_assets(state)
        .map(|(asset, _)| asset.clone())
        .chain(
            start_state
                .into_iter()
                .flat_map(|start_state| held_assets(start_state).map(|(asset, _)| asset.clone())),
        )
        .chain(window_trades.keys().map(|asset| (*asset).clone()))
        .chain(settings.target_allocation.keys().cloned())
        .chain([settings.benchmark_asset.clone()])
        .filter(|asset| asset != USD_CASH_ASSET)
        .collect();
    let mut stats = Vec::with_capacity(assets.len());
    for asset in assets {
        let end_quantity = quantity_of(state, &asset);
        let latest = if validate_asset_symbol(&asset).is_ok() {
            prices.latest_close(&asset).await?
        } else {
            None
        };
        let mut changes = [None; 3];
        if let Some(latest) = latest {
            for (change, (days, max_age_hours)) in changes.iter_mut().zip(CHANGE_REFERENCES) {
                let reference = day.price_hour - Duration::days(days - 1);
                *change = hourly_close_as_of(prices, &asset, reference, max_age_hours)
                    .await?
                    .and_then(|previous| price_change(latest.close, previous));
            }
        }
        let traded = window_trades.get(&asset).copied();
        let pnl_24h_usd = start_state.and_then(|start_state| {
            let start_quantity = quantity_of(start_state, &asset);
            if start_quantity.is_zero() && end_quantity.is_zero() && traded.is_none() {
                return None;
            }
            day_pnl(
                start_quantity,
                end_quantity,
                day.price(&asset),
                latest.map(|close| close.close),
                traded.unwrap_or(Decimal::ZERO),
            )
        });
        let pnl_24h_bps = pnl_24h_usd
            .zip(start_value)
            .and_then(|(pnl, value)| pnl.checked_mul(BASIS_POINTS_PER_UNIT)?.checked_div(value))
            .map(|bps| bps.round_dp(BASIS_POINT_DECIMAL_PLACES));
        stats.push(AssetMarketStats {
            held: end_quantity > Decimal::ZERO,
            targeted: settings.target_allocation.contains_key(&asset),
            is_benchmark: asset == settings.benchmark_asset,
            last_price: latest.map(|close| close.close),
            priced_at: latest.map(|close| close.hour_start),
            change_24h: changes[0],
            change_7d: changes[1],
            change_30d: changes[2],
            pnl_24h_usd,
            pnl_24h_bps,
            asset,
        });
    }
    Ok(stats)
}

#[derive(Debug, Clone, PartialEq)]
pub struct CorrelationReport {
    pub window: RiskWindow,
    pub effective_days: i64,
    pub through_day: NaiveDate,
    pub assets: Vec<String>,
    pub values: Vec<Vec<Option<f64>>>,
    pub observations: Vec<Vec<usize>>,
}

fn return_series(closes: &DailyCloses, asset: &str, days: &[NaiveDate]) -> Vec<Option<f64>> {
    days.iter()
        .map(|day| daily_return_on(closes, asset, *day))
        .collect()
}

pub async fn asset_correlations(
    ledger: &impl LedgerStore,
    prices: &impl PriceStore,
    settings_store: &impl SettingsStore,
    clock: &impl Clock,
    window: RiskWindow,
    top_n: usize,
) -> Result<CorrelationReport, AppError> {
    if top_n > MAX_CORRELATION_ASSETS {
        return Err(AppError::InvalidQuery(format!(
            "korelasi maksimal {MAX_CORRELATION_ASSETS} aset"
        )));
    }
    let settings = settings_store.load_settings().await?;
    let valued = current_valuation(ledger, prices, clock).await?;
    let mut ranked: Vec<(&String, Decimal)> = valued
        .holdings
        .iter()
        .filter(|holding| holding.asset != USD_CASH_ASSET)
        .filter_map(|holding| Some((&holding.asset, holding.weight?)))
        .collect();
    ranked.sort_by(|left, right| right.1.cmp(&left.1).then_with(|| left.0.cmp(right.0)));
    let mut assets: Vec<String> = ranked
        .into_iter()
        .take(top_n)
        .map(|(asset, _)| asset.clone())
        .collect();
    if !assets.contains(&settings.benchmark_asset) {
        assets.push(settings.benchmark_asset.clone());
    }
    let through_day = clock.now().date_naive() - Duration::days(1);
    let effective_days = window.days().unwrap_or(RiskWindow::FORWARD_FALLBACK_DAYS);
    let days = window_days(through_day, effective_days);
    let first_day = days.first().copied().unwrap_or(through_day) - Duration::days(1);
    let closes = load_daily_closes(prices, assets.clone(), first_day, through_day).await?;
    let series: Vec<Vec<Option<f64>>> = assets
        .iter()
        .map(|asset| return_series(&closes, asset, &days))
        .collect();
    let observations = series
        .iter()
        .map(|row| {
            series
                .iter()
                .map(|column| analytics::paired_observations(row, column).0.len())
                .collect()
        })
        .collect();
    Ok(CorrelationReport {
        window,
        effective_days,
        through_day,
        values: analytics::correlation_matrix(&series),
        observations,
        assets,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShockMethod {
    Benchmark,
    Beta,
    AssumedBetaOne,
    Fixed,
    Historical,
    BetaProxy,
    Stable,
}

#[derive(Debug, Clone, PartialEq)]
pub enum StressScenario {
    BenchmarkShock {
        benchmark_shock: f64,
    },
    BenchmarkAndAltcoinShock {
        benchmark_shock: f64,
        altcoin_shock: f64,
    },
    HistoricalReplay {
        first_day: NaiveDate,
        last_day: NaiveDate,
        benchmark_return: f64,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub struct AssetShock {
    pub asset: String,
    pub value: Decimal,
    pub weight: Option<Decimal>,
    pub beta: Option<f64>,
    pub shock: f64,
    pub impact_usd: Decimal,
    pub method: ShockMethod,
}

#[derive(Debug, Clone, PartialEq)]
pub struct StressResult {
    pub scenario: StressScenario,
    pub impact_usd: Decimal,
    pub impact_ratio: Option<Decimal>,
    pub assets: Vec<AssetShock>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct StressReport {
    pub through_day: NaiveDate,
    pub benchmark_asset: String,
    pub priced_value: Decimal,
    pub unpriced_assets: Vec<String>,
    pub scenarios: Vec<StressResult>,
    pub historical_replay: Result<StressResult, Undefined>,
}

struct Exposure {
    asset: String,
    value: Decimal,
    weight: Option<Decimal>,
    beta: Option<f64>,
    stable: bool,
    is_benchmark: bool,
}

fn exposures(
    valued: &Valuation,
    categories: &BTreeMap<String, AssetCategory>,
    benchmark_asset: &str,
) -> Result<Vec<Exposure>, AppError> {
    let mut cash_value = valued.cash;
    let mut rows = Vec::new();
    for holding in &valued.holdings {
        let Some(value) = holding.value else {
            continue;
        };
        if holding.asset == USD_CASH_ASSET {
            cash_value = cash_value.checked_add(value).ok_or_else(overflow)?;
            continue;
        }
        rows.push(Exposure {
            asset: holding.asset.clone(),
            value,
            weight: holding.weight,
            beta: None,
            stable: categories.get(&holding.asset) == Some(&AssetCategory::Stablecoin),
            is_benchmark: holding.asset == benchmark_asset,
        });
    }
    rows.push(Exposure {
        asset: USD_CASH_ASSET.to_string(),
        value: cash_value,
        weight: (valued.priced_value > Decimal::ZERO)
            .then(|| cash_value.checked_div(valued.priced_value))
            .flatten(),
        beta: None,
        stable: true,
        is_benchmark: false,
    });
    Ok(rows)
}

fn beta_shock(exposure: &Exposure, benchmark_shock: f64) -> (f64, ShockMethod) {
    if exposure.is_benchmark {
        (benchmark_shock, ShockMethod::Benchmark)
    } else if exposure.stable {
        (0.0, ShockMethod::Stable)
    } else if let Some(beta) = exposure.beta {
        (beta * benchmark_shock, ShockMethod::Beta)
    } else {
        (benchmark_shock, ShockMethod::AssumedBetaOne)
    }
}

fn stress_result(
    scenario: StressScenario,
    rows: &[Exposure],
    priced_value: Decimal,
    shock_of: impl Fn(&Exposure) -> (f64, ShockMethod),
) -> Result<StressResult, AppError> {
    let mut impact_usd = Decimal::ZERO;
    let mut assets = Vec::with_capacity(rows.len());
    for row in rows {
        let (shock, method) = shock_of(row);
        let shock = shock.clamp(-1.0, MAX_STRESS_GAIN);
        let impact = Decimal::try_from(shock)
            .ok()
            .and_then(|shock| row.value.checked_mul(shock))
            .map(round_usd)
            .ok_or_else(|| AppError::InvalidQuery(format!("guncangan {shock} tidak sah")))?;
        impact_usd = impact_usd
            .checked_add(impact)
            .ok_or_else(|| AppError::InvalidQuery("dampak melampaui batas".to_string()))?;
        assets.push(AssetShock {
            asset: row.asset.clone(),
            value: row.value,
            weight: row.weight,
            beta: row.beta,
            shock,
            impact_usd: impact,
            method,
        });
    }
    Ok(StressResult {
        scenario,
        impact_usd,
        impact_ratio: (priced_value > Decimal::ZERO)
            .then(|| impact_usd.checked_div(priced_value))
            .flatten(),
        assets,
    })
}

fn window_return(
    closes: &DailyCloses,
    asset: &str,
    first_day: NaiveDate,
    last_day: NaiveDate,
) -> Option<f64> {
    let daily = closes.get(asset)?;
    price_change(*daily.get(&last_day)?, *daily.get(&first_day)?)?.to_f64()
}

fn worst_benchmark_window(
    closes: &DailyCloses,
    benchmark_asset: &str,
) -> Option<(NaiveDate, NaiveDate, f64)> {
    closes
        .get(benchmark_asset)?
        .keys()
        .filter_map(|first_day| {
            let last_day = *first_day + Duration::days(HISTORICAL_REPLAY_DAYS);
            window_return(closes, benchmark_asset, *first_day, last_day)
                .map(|found| (*first_day, last_day, found))
        })
        .min_by(|left, right| left.2.total_cmp(&right.2))
}

pub async fn stress_test(
    ledger: &impl LedgerStore,
    prices: &impl PriceStore,
    settings_store: &impl SettingsStore,
    category_store: &impl CategoryStore,
    clock: &impl Clock,
) -> Result<StressReport, AppError> {
    let settings = settings_store.load_settings().await?;
    let benchmark_asset = settings.benchmark_asset;
    let valued = current_valuation(ledger, prices, clock).await?;
    let categories = asset_categories(category_store).await?;
    let mut rows = exposures(&valued, &categories, &benchmark_asset)?;
    let through_day = clock.now().date_naive() - Duration::days(1);
    let days = window_days(through_day, BETA_WINDOW_DAYS);
    let first_day = days.first().copied().unwrap_or(through_day) - Duration::days(1);
    let closes = load_daily_closes(
        prices,
        rows.iter()
            .map(|row| row.asset.clone())
            .chain([benchmark_asset.clone()]),
        first_day,
        through_day,
    )
    .await?;
    let benchmark_series = return_series(&closes, &benchmark_asset, &days);
    for row in rows
        .iter_mut()
        .filter(|row| !row.is_benchmark && !row.stable)
    {
        row.beta = analytics::pairwise_beta(
            &return_series(&closes, &row.asset, &days),
            &benchmark_series,
        )
        .filter(|beta| beta.abs() <= MAX_STRESS_BETA);
    }
    let priced_value = valued.priced_value;
    let mut scenarios = Vec::new();
    for benchmark_shock in STRESS_BENCHMARK_SHOCKS {
        scenarios.push(stress_result(
            StressScenario::BenchmarkShock { benchmark_shock },
            &rows,
            priced_value,
            |row| beta_shock(row, benchmark_shock),
        )?);
    }
    scenarios.push(stress_result(
        StressScenario::BenchmarkAndAltcoinShock {
            benchmark_shock: STRESS_COMBINED_BENCHMARK_SHOCK,
            altcoin_shock: STRESS_COMBINED_ALTCOIN_SHOCK,
        },
        &rows,
        priced_value,
        |row| {
            if row.is_benchmark {
                (STRESS_COMBINED_BENCHMARK_SHOCK, ShockMethod::Benchmark)
            } else if row.stable {
                (0.0, ShockMethod::Stable)
            } else {
                (STRESS_COMBINED_ALTCOIN_SHOCK, ShockMethod::Fixed)
            }
        },
    )?);
    let historical_replay = match worst_benchmark_window(&closes, &benchmark_asset) {
        None => Err(Undefined::NoHistory),
        Some((first_day, last_day, benchmark_return)) => Ok(stress_result(
            StressScenario::HistoricalReplay {
                first_day,
                last_day,
                benchmark_return,
            },
            &rows,
            priced_value,
            |row| {
                if row.is_benchmark {
                    (benchmark_return, ShockMethod::Historical)
                } else if row.stable {
                    (0.0, ShockMethod::Stable)
                } else if let Some(actual) = window_return(&closes, &row.asset, first_day, last_day)
                {
                    (actual, ShockMethod::Historical)
                } else if let Some(beta) = row.beta {
                    (beta * benchmark_return, ShockMethod::BetaProxy)
                } else {
                    (benchmark_return, ShockMethod::AssumedBetaOne)
                }
            },
        )?),
    };
    Ok(StressReport {
        through_day,
        benchmark_asset,
        priced_value,
        unpriced_assets: valued.unpriced_assets,
        scenarios,
        historical_replay,
    })
}
