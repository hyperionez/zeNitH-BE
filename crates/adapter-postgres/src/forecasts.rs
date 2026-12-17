use std::str::FromStr;

use chrono::{DateTime, Utc};
use ledger_app::{
    is_forecastable_asset, AppError, ForecastStore, StoredForecast, MAX_FORECAST_ASSETS,
    MAX_FORECAST_MODEL_CHARS,
};
use ledger_hash::{ForecastRecord, ForecastValue, Hash};
use rust_decimal::Decimal;
use sqlx::postgres::PgRow;
use sqlx::Row;
use uuid::Uuid;

use crate::{database_error, from_database_seq, store_error, PostgresLedgerStore};

const SELECT_FORECASTS: &str = "SELECT f.seq, f.forecast_id, f.created_at, f.model_run_id, \
     f.asset, f.target, f.value, f.valid_from, f.valid_to, f.hash_version, f.salt, \
     f.leaf_hash, f.chain_hash, m.model FROM forecasts f \
     JOIN model_runs m ON m.run_id = f.model_run_id ORDER BY f.seq";

const SELECT_FORECAST_ASSETS: &str = "SELECT asset FROM forecast_assets ORDER BY asset";

const DELETE_FORECAST_ASSETS: &str = "DELETE FROM forecast_assets";

const INSERT_FORECAST_ASSETS: &str =
    "INSERT INTO forecast_assets (asset) SELECT unnest($1::text[])";

fn hash_column(row: &PgRow, column: &str) -> Result<Hash, AppError> {
    let bytes: Vec<u8> = row.try_get(column).map_err(store_error)?;
    bytes
        .try_into()
        .map_err(|_| AppError::Store(format!("{column} ramalan di database bukan 32 byte")))
}

fn forecast_value(text: &str) -> Result<ForecastValue, AppError> {
    if text.contains('.') {
        Decimal::from_str(text)
            .map(ForecastValue::Decimal)
            .map_err(|_| AppError::Store("nilai ramalan desimal tidak sah".to_string()))
    } else {
        Ok(ForecastValue::Label(text.to_string()))
    }
}

fn forecast_from_row(row: &PgRow) -> Result<StoredForecast, AppError> {
    let value: String = row.try_get("value").map_err(store_error)?;
    let hash_version: i16 = row.try_get("hash_version").map_err(store_error)?;
    let model: String = row.try_get("model").map_err(store_error)?;
    let created_at: DateTime<Utc> = row.try_get("created_at").map_err(store_error)?;
    Ok(StoredForecast {
        record: ForecastRecord {
            seq: from_database_seq(row.try_get("seq").map_err(store_error)?)?,
            forecast_id: row.try_get::<Uuid, _>("forecast_id").map_err(store_error)?,
            created_at,
            model_run_id: row
                .try_get::<Uuid, _>("model_run_id")
                .map_err(store_error)?,
            asset: row.try_get("asset").map_err(store_error)?,
            target: row.try_get("target").map_err(store_error)?,
            value: forecast_value(&value)?,
            valid_from: row.try_get("valid_from").map_err(store_error)?,
            valid_to: row.try_get("valid_to").map_err(store_error)?,
        },
        hash_version: u32::try_from(hash_version).map_err(store_error)?,
        salt: hash_column(row, "salt")?,
        leaf_hash: hash_column(row, "leaf_hash")?,
        chain_hash: hash_column(row, "chain_hash")?,
        model: model.chars().take(MAX_FORECAST_MODEL_CHARS).collect(),
    })
}

impl ForecastStore for PostgresLedgerStore {
    async fn load_forecasts(&self) -> Result<Vec<StoredForecast>, AppError> {
        let rows = sqlx::query(SELECT_FORECASTS)
            .fetch_all(&self.pool)
            .await
            .map_err(store_error)?;
        rows.iter().map(forecast_from_row).collect()
    }

    async fn forecast_assets(&self) -> Result<Vec<String>, AppError> {
        sqlx::query_scalar(SELECT_FORECAST_ASSETS)
            .fetch_all(&self.pool)
            .await
            .map_err(store_error)
    }

    async fn replace_forecast_assets(&self, assets: &[String]) -> Result<(), AppError> {
        if assets.len() > MAX_FORECAST_ASSETS {
            return Err(AppError::InvalidQuery(format!(
                "maksimal {MAX_FORECAST_ASSETS} aset untuk diramal"
            )));
        }
        if let Some(asset) = assets.iter().find(|asset| !is_forecastable_asset(asset)) {
            return Err(AppError::InvalidQuery(format!(
                "aset {asset} tidak bisa diramal"
            )));
        }
        let mut transaction = self.pool.begin().await.map_err(database_error)?;
        sqlx::query(DELETE_FORECAST_ASSETS)
            .execute(&mut *transaction)
            .await
            .map_err(database_error)?;
        sqlx::query(INSERT_FORECAST_ASSETS)
            .bind(assets)
            .execute(&mut *transaction)
            .await
            .map_err(database_error)?;
        transaction.commit().await.map_err(database_error)
    }
}
