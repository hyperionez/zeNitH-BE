use std::future::Future;

use analytics::risk_attribution::MultivariateFhsMode;
use chrono::{DateTime, Duration, NaiveDate, Utc};
use tokio::sync::Mutex;

use crate::{AppError, Clock};

pub const MAX_SNAPSHOT_ASSETS: usize = 64;
pub const MAX_SNAPSHOT_AGE_DAYS: i64 = 1;
pub const REGIME_ASSET: &str = "BTC";
pub const REGIME_HISTORY_DAYS: i64 = 90;
pub const MAX_MARKET_ANOMALY_ROWS: usize = 2000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SnapshotAssetTier {
    Core,
    ShortHistory,
}

impl SnapshotAssetTier {
    pub fn from_label(label: &str) -> Option<Self> {
        match label {
            "core" => Some(Self::Core),
            "short_history" => Some(Self::ShortHistory),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct CorrelationSnapshot {
    pub as_of_date: NaiveDate,
    pub method: String,
    pub assets: Vec<String>,
    pub asset_tiers: Vec<SnapshotAssetTier>,
    pub matrix_upper: Vec<f64>,
    pub fhs_mode: MultivariateFhsMode,
    pub fallback_reason: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RegimeLabel {
    Calm,
    Bull,
    Stress,
}

impl RegimeLabel {
    pub fn from_label(label: &str) -> Option<Self> {
        match label {
            "calm" => Some(Self::Calm),
            "bull" => Some(Self::Bull),
            "stress" => Some(Self::Stress),
            _ => None,
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Calm => "calm",
            Self::Bull => "bull",
            Self::Stress => "stress",
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct RegimeSnapshot {
    pub as_of_date: NaiveDate,
    pub asset: String,
    pub method: String,
    pub state_count: u8,
    pub state_label: RegimeLabel,
    pub stress_prob: f64,
    pub jump_penalty: Option<f64>,
}

impl RegimeSnapshot {
    pub fn is_valid(&self) -> bool {
        matches!(self.state_count, 2 | 3)
            && (self.state_count == 3 || self.state_label != RegimeLabel::Bull)
            && self.stress_prob.is_finite()
            && (0.0..=1.0).contains(&self.stress_prob)
            && self
                .jump_penalty
                .is_none_or(|penalty| penalty.is_finite() && penalty >= 0.0)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MarketAnomalySignal {
    AbsReturn,
    VarianceSurprise,
}

impl MarketAnomalySignal {
    pub fn from_label(label: &str) -> Option<Self> {
        match label {
            "abs_return" => Some(Self::AbsReturn),
            "variance_surprise" => Some(Self::VarianceSurprise),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MarketAnomalyDirection {
    Up,
    Down,
}

impl MarketAnomalyDirection {
    pub fn from_label(label: &str) -> Option<Self> {
        match label {
            "up" => Some(Self::Up),
            "down" => Some(Self::Down),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct MarketAnomaly {
    pub asset: String,
    pub day: NaiveDate,
    pub signal: MarketAnomalySignal,
    pub method: String,
    pub observed_value: f64,
    pub threshold_zq: f64,
    pub target_q: f64,
    pub excess_ratio: f64,
    pub direction: Option<MarketAnomalyDirection>,
}

impl MarketAnomaly {
    pub fn is_valid(&self) -> bool {
        let finite = [
            self.observed_value,
            self.threshold_zq,
            self.target_q,
            self.excess_ratio,
        ]
        .iter()
        .all(|value| value.is_finite());
        finite
            && matches!(self.method.as_str(), "spot" | "dspot")
            && self.observed_value >= 0.0
            && self.threshold_zq > 0.0
            && self.target_q > 0.0
            && self.target_q < 0.5
            && self.excess_ratio >= 1.0
            && (self.signal == MarketAnomalySignal::AbsReturn) == self.direction.is_some()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct MarketRegimeSummary {
    pub generated_at: DateTime<Utc>,
    pub current: RegimeSnapshot,
    pub history: Vec<RegimeSnapshot>,
}

pub trait RiskSnapshotStore: Send + Sync {
    fn latest_correlation_snapshot(
        &self,
        as_of: NaiveDate,
    ) -> impl Future<Output = Result<Option<CorrelationSnapshot>, AppError>> + Send;

    fn regime_history(
        &self,
        asset: &str,
        since: NaiveDate,
        until: NaiveDate,
    ) -> impl Future<Output = Result<Vec<RegimeSnapshot>, AppError>> + Send;

    fn market_anomalies(
        &self,
        since: NaiveDate,
        until: NaiveDate,
    ) -> impl Future<Output = Result<Vec<MarketAnomaly>, AppError>> + Send;
}

#[derive(Debug, Default)]
pub struct InMemoryRiskSnapshotStore {
    correlations: Mutex<Vec<CorrelationSnapshot>>,
    regimes: Mutex<Vec<RegimeSnapshot>>,
    anomalies: Mutex<Vec<MarketAnomaly>>,
}

impl InMemoryRiskSnapshotStore {
    pub fn with_correlations(correlations: Vec<CorrelationSnapshot>) -> Self {
        Self {
            correlations: Mutex::new(correlations),
            ..Self::default()
        }
    }

    pub fn with_regimes(regimes: Vec<RegimeSnapshot>) -> Self {
        Self {
            regimes: Mutex::new(regimes),
            ..Self::default()
        }
    }

    pub fn with_market_anomalies(anomalies: Vec<MarketAnomaly>) -> Self {
        Self {
            anomalies: Mutex::new(anomalies),
            ..Self::default()
        }
    }
}

impl RiskSnapshotStore for InMemoryRiskSnapshotStore {
    async fn latest_correlation_snapshot(
        &self,
        as_of: NaiveDate,
    ) -> Result<Option<CorrelationSnapshot>, AppError> {
        Ok(self
            .correlations
            .lock()
            .await
            .iter()
            .filter(|snapshot| snapshot.as_of_date <= as_of)
            .max_by_key(|snapshot| snapshot.as_of_date)
            .cloned())
    }

    async fn regime_history(
        &self,
        asset: &str,
        since: NaiveDate,
        until: NaiveDate,
    ) -> Result<Vec<RegimeSnapshot>, AppError> {
        let mut history: Vec<RegimeSnapshot> = self
            .regimes
            .lock()
            .await
            .iter()
            .filter(|snapshot| {
                snapshot.asset == asset
                    && snapshot.as_of_date >= since
                    && snapshot.as_of_date <= until
            })
            .cloned()
            .collect();
        history.sort_by_key(|snapshot| snapshot.as_of_date);
        Ok(history)
    }

    async fn market_anomalies(
        &self,
        since: NaiveDate,
        until: NaiveDate,
    ) -> Result<Vec<MarketAnomaly>, AppError> {
        Ok(self
            .anomalies
            .lock()
            .await
            .iter()
            .filter(|anomaly| anomaly.day >= since && anomaly.day <= until)
            .cloned()
            .collect())
    }
}

pub async fn market_regime(
    snapshots: &impl RiskSnapshotStore,
    clock: &impl Clock,
) -> Result<Option<MarketRegimeSummary>, AppError> {
    let generated_at = clock.now();
    let today = generated_at.date_naive();
    let since = today - Duration::days(REGIME_HISTORY_DAYS - 1);
    let mut history: Vec<RegimeSnapshot> = snapshots
        .regime_history(REGIME_ASSET, since, today)
        .await?
        .into_iter()
        .filter(|snapshot| {
            snapshot.asset == REGIME_ASSET
                && snapshot.as_of_date >= since
                && snapshot.as_of_date <= today
                && snapshot.is_valid()
        })
        .collect();
    history.sort_by_key(|snapshot| snapshot.as_of_date);
    history.dedup_by_key(|snapshot| snapshot.as_of_date);
    let Some(current) = history.last().cloned() else {
        return Ok(None);
    };
    Ok(Some(MarketRegimeSummary {
        generated_at,
        current,
        history,
    }))
}
