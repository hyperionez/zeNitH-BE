use chrono::NaiveDate;
use ledger_app::{
    AppError, CorrelationSnapshot, MarketAnomaly, MarketAnomalyDirection, MarketAnomalySignal,
    MultivariateFhsMode, RegimeLabel, RegimeSnapshot, RiskSnapshotStore, SnapshotAssetTier,
    MAX_MARKET_ANOMALY_ROWS, MAX_SNAPSHOT_ASSETS,
};
use sqlx::postgres::PgRow;
use sqlx::Row;

use crate::{store_error, PostgresLedgerStore};

const SELECT_LATEST_CORRELATION: &str = "SELECT as_of_date, method, assets, asset_tiers, \
     matrix_upper, fallback_reason, metadata->>'fhs_mode' AS fhs_mode \
     FROM correlation_snapshots WHERE as_of_date <= $1 \
     ORDER BY as_of_date DESC LIMIT 1";

const SELECT_REGIME_HISTORY: &str = "SELECT as_of_date, asset, method, state_count, \
     state_label, stress_prob, jump_penalty FROM regime_snapshots \
     WHERE asset = $1 AND as_of_date >= $2 AND as_of_date <= $3 \
     ORDER BY as_of_date LIMIT $4";

const MAX_REGIME_ROWS: i64 = 400;

const SELECT_MARKET_ANOMALIES: &str = "SELECT asset, day, signal, method, observed_value, \
     threshold_zq, target_q, excess_ratio, direction FROM market_anomalies \
     WHERE day >= $1 AND day <= $2 ORDER BY day DESC, asset, signal LIMIT $3";

fn anomaly_from_row(row: &PgRow) -> Result<Option<MarketAnomaly>, AppError> {
    let signal: String = row.try_get("signal").map_err(store_error)?;
    let direction: Option<String> = row.try_get("direction").map_err(store_error)?;
    let Some(signal) = MarketAnomalySignal::from_label(&signal) else {
        return Ok(None);
    };
    let direction = match direction.as_deref() {
        None => None,
        Some(label) => match MarketAnomalyDirection::from_label(label) {
            Some(direction) => Some(direction),
            None => return Ok(None),
        },
    };
    let anomaly = MarketAnomaly {
        asset: row.try_get("asset").map_err(store_error)?,
        day: row.try_get("day").map_err(store_error)?,
        signal,
        method: row.try_get("method").map_err(store_error)?,
        observed_value: row.try_get("observed_value").map_err(store_error)?,
        threshold_zq: row.try_get("threshold_zq").map_err(store_error)?,
        target_q: row.try_get("target_q").map_err(store_error)?,
        excess_ratio: row.try_get("excess_ratio").map_err(store_error)?,
        direction,
    };
    Ok(anomaly.is_valid().then_some(anomaly))
}

fn regime_from_row(row: &PgRow) -> Result<Option<RegimeSnapshot>, AppError> {
    let label: String = row.try_get("state_label").map_err(store_error)?;
    let state_count: i16 = row.try_get("state_count").map_err(store_error)?;
    let (Some(state_label), Ok(state_count)) =
        (RegimeLabel::from_label(&label), u8::try_from(state_count))
    else {
        return Ok(None);
    };
    let snapshot = RegimeSnapshot {
        as_of_date: row.try_get("as_of_date").map_err(store_error)?,
        asset: row.try_get("asset").map_err(store_error)?,
        method: row.try_get("method").map_err(store_error)?,
        state_count,
        state_label,
        stress_prob: row.try_get("stress_prob").map_err(store_error)?,
        jump_penalty: row.try_get("jump_penalty").map_err(store_error)?,
    };
    Ok(snapshot.is_valid().then_some(snapshot))
}

fn invalid(reason: &str) -> AppError {
    AppError::Store(format!("snapshot korelasi tidak sah: {reason}"))
}

fn correlation_from_row(row: &PgRow) -> Result<CorrelationSnapshot, AppError> {
    let assets: Vec<String> = row.try_get("assets").map_err(store_error)?;
    let tiers: Vec<String> = row.try_get("asset_tiers").map_err(store_error)?;
    let matrix_upper: Vec<f64> = row.try_get("matrix_upper").map_err(store_error)?;
    let fhs_mode: Option<String> = row.try_get("fhs_mode").map_err(store_error)?;
    if assets.len() < 2 || assets.len() > MAX_SNAPSHOT_ASSETS || tiers.len() != assets.len() {
        return Err(invalid("jumlah aset"));
    }
    let asset_tiers = tiers
        .iter()
        .map(|tier| SnapshotAssetTier::from_label(tier).ok_or_else(|| invalid("tier aset")))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(CorrelationSnapshot {
        as_of_date: row.try_get("as_of_date").map_err(store_error)?,
        method: row.try_get("method").map_err(store_error)?,
        assets,
        asset_tiers,
        matrix_upper,
        fhs_mode: fhs_mode
            .as_deref()
            .map_or(MultivariateFhsMode::Direct, MultivariateFhsMode::from_label),
        fallback_reason: row.try_get("fallback_reason").map_err(store_error)?,
    })
}

impl RiskSnapshotStore for PostgresLedgerStore {
    async fn latest_correlation_snapshot(
        &self,
        as_of: NaiveDate,
    ) -> Result<Option<CorrelationSnapshot>, AppError> {
        let row = sqlx::query(SELECT_LATEST_CORRELATION)
            .bind(as_of)
            .fetch_optional(&self.pool)
            .await
            .map_err(store_error)?;
        row.as_ref().map(correlation_from_row).transpose()
    }

    async fn regime_history(
        &self,
        asset: &str,
        since: NaiveDate,
        until: NaiveDate,
    ) -> Result<Vec<RegimeSnapshot>, AppError> {
        let rows = sqlx::query(SELECT_REGIME_HISTORY)
            .bind(asset)
            .bind(since)
            .bind(until)
            .bind(MAX_REGIME_ROWS)
            .fetch_all(&self.pool)
            .await
            .map_err(store_error)?;
        let mut history = Vec::with_capacity(rows.len());
        for row in &rows {
            if let Some(snapshot) = regime_from_row(row)? {
                history.push(snapshot);
            }
        }
        Ok(history)
    }

    async fn market_anomalies(
        &self,
        since: NaiveDate,
        until: NaiveDate,
    ) -> Result<Vec<MarketAnomaly>, AppError> {
        let rows = sqlx::query(SELECT_MARKET_ANOMALIES)
            .bind(since)
            .bind(until)
            .bind(MAX_MARKET_ANOMALY_ROWS as i64)
            .fetch_all(&self.pool)
            .await
            .map_err(store_error)?;
        let mut anomalies = Vec::with_capacity(rows.len());
        for row in &rows {
            if let Some(anomaly) = anomaly_from_row(row)? {
                anomalies.push(anomaly);
            }
        }
        Ok(anomalies)
    }
}
