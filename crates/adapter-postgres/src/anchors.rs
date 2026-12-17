use chrono::{DateTime, Utc};
use ledger_app::{
    clip_error, hex_text, parse_hash, AnchorConfig, AnchorKey, AnchorRecord, AnchorStatus,
    AnchorStore, AppError, ChainConfirmation, ContractAddress, PriceSnapshot,
};
use ledger_hash::Hash;
use rust_decimal::Decimal;
use sqlx::pool::PoolConnection;
use sqlx::postgres::PgRow;
use sqlx::{Postgres, Row};

use crate::{database_error, from_database_seq, store_error, to_database_seq, PostgresLedgerStore};

const ANCHOR_LOCK_CLASS: i32 = i32::from_be_bytes(*b"anch");

const SELECT_ANCHOR_SETTINGS: &str =
    "SELECT rpc_url, chain_id, contract, perp_indices FROM anchor_settings WHERE singleton";

const UPSERT_ANCHOR_SETTINGS: &str = "INSERT INTO anchor_settings \
     (singleton, rpc_url, chain_id, contract, perp_indices) VALUES (TRUE, $1, $2, $3, $4) \
     ON CONFLICT (singleton) DO UPDATE SET rpc_url = EXCLUDED.rpc_url, \
     chain_id = EXCLUDED.chain_id, contract = EXCLUDED.contract, \
     perp_indices = EXCLUDED.perp_indices, updated_at = now()";

const SELECT_ANCHORS: &str = "SELECT chain_id, contract, stream, batch_id, from_seq, to_seq, \
     merkle_root, head_hash, tx_hash, block_number, block_time, status::text AS status, error, \
     created_at FROM anchors WHERE chain_id = $1 AND contract = $2 AND stream = $3 \
     ORDER BY batch_id";

const UPSERT_PENDING: &str = "INSERT INTO anchors (chain_id, contract, stream, batch_id, \
     from_seq, to_seq, merkle_root, head_hash, status, created_at) \
     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'PENDING', $9) \
     ON CONFLICT (chain_id, contract, stream, batch_id) DO UPDATE SET \
     from_seq = EXCLUDED.from_seq, to_seq = EXCLUDED.to_seq, \
     merkle_root = EXCLUDED.merkle_root, head_hash = EXCLUDED.head_hash, tx_hash = NULL, \
     block_number = NULL, block_time = NULL, status = 'PENDING', error = NULL, \
     created_at = EXCLUDED.created_at WHERE anchors.status IN ('FAILED', 'PENDING')";

const MARK_SUBMITTED: &str = "UPDATE anchors SET status = 'SUBMITTED', tx_hash = $5 \
     WHERE chain_id = $1 AND contract = $2 AND stream = $3 AND batch_id = $4 \
     AND status = 'PENDING'";

const MARK_CONFIRMED: &str = "UPDATE anchors SET status = 'CONFIRMED', from_seq = $5, \
     to_seq = $6, merkle_root = $7, head_hash = $8, block_number = $9, block_time = $10, \
     error = NULL, tx_hash = CASE WHEN status = 'SUBMITTED' THEN tx_hash ELSE NULL END \
     WHERE chain_id = $1 AND contract = $2 AND stream = $3 AND batch_id = $4 \
     AND status <> 'CONFIRMED'";

const MARK_FAILED: &str = "UPDATE anchors SET status = 'FAILED', error = $5 \
     WHERE chain_id = $1 AND contract = $2 AND stream = $3 AND batch_id = $4 \
     AND status IN ('PENDING', 'SUBMITTED')";

const INSERT_PRICES: &str = "INSERT INTO anchor_prices (chain_id, contract, stream, batch_id, \
     perp_index, raw_oracle_px) SELECT $1, $2, $3, $4, price.perp_index, price.raw_oracle_px \
     FROM unnest($5::bigint[], $6::numeric[]) AS price(perp_index, raw_oracle_px) \
     ON CONFLICT DO NOTHING";

#[derive(Debug)]
pub struct PostgresStreamLock {
    _connection: PoolConnection<Postgres>,
}

struct KeyParams {
    chain_id: i64,
    contract: String,
    stream: i16,
    batch_id: i64,
}

fn key_params(key: AnchorKey) -> Result<KeyParams, AppError> {
    Ok(KeyParams {
        chain_id: chain_id_param(key.chain_id)?,
        contract: key.contract.to_string(),
        stream: i16::from(key.stream),
        batch_id: to_database_seq(key.batch_id)?,
    })
}

fn chain_id_param(chain_id: u64) -> Result<i64, AppError> {
    i64::try_from(chain_id)
        .map_err(|_| AppError::Store(format!("chain id {chain_id} di luar BIGINT")))
}

fn illegal_transition(key: AnchorKey, target: AnchorStatus) -> AppError {
    AppError::Store(format!(
        "transisi status anchor batch {} ke {} tidak sah",
        key.batch_id,
        target.as_str()
    ))
}

fn hash_from_bytes(bytes: Vec<u8>, field: &str) -> Result<Hash, AppError> {
    bytes
        .try_into()
        .map_err(|_| AppError::Store(format!("{field} di database bukan 32 byte")))
}

fn anchor_from_row(row: &PgRow) -> Result<AnchorRecord, AppError> {
    let chain_id: i64 = row.try_get("chain_id").map_err(store_error)?;
    let contract: String = row.try_get("contract").map_err(store_error)?;
    let stream: i16 = row.try_get("stream").map_err(store_error)?;
    let tx_hash: Option<String> = row.try_get("tx_hash").map_err(store_error)?;
    let block_number: Option<i64> = row.try_get("block_number").map_err(store_error)?;
    let status: String = row.try_get("status").map_err(store_error)?;
    Ok(AnchorRecord {
        key: AnchorKey {
            chain_id: from_database_seq(chain_id)?,
            contract: contract.parse()?,
            stream: u8::try_from(stream).map_err(store_error)?,
            batch_id: from_database_seq(row.try_get("batch_id").map_err(store_error)?)?,
        },
        from_seq: from_database_seq(row.try_get("from_seq").map_err(store_error)?)?,
        to_seq: from_database_seq(row.try_get("to_seq").map_err(store_error)?)?,
        merkle_root: hash_from_bytes(
            row.try_get("merkle_root").map_err(store_error)?,
            "merkle_root",
        )?,
        head_hash: hash_from_bytes(row.try_get("head_hash").map_err(store_error)?, "head_hash")?,
        tx_hash: tx_hash
            .map(|text| {
                parse_hash(&text)
                    .ok_or_else(|| AppError::Store("tx_hash di database tidak sah".to_string()))
            })
            .transpose()?,
        block_number: block_number.map(from_database_seq).transpose()?,
        block_time: row.try_get("block_time").map_err(store_error)?,
        status: AnchorStatus::parse(&status)?,
        error: row.try_get("error").map_err(store_error)?,
        created_at: row.try_get("created_at").map_err(store_error)?,
    })
}

impl PostgresLedgerStore {
    async fn update_anchor(
        &self,
        query: sqlx::query::Query<'_, Postgres, sqlx::postgres::PgArguments>,
        key: AnchorKey,
        target: AnchorStatus,
    ) -> Result<(), AppError> {
        let result = query.execute(&self.pool).await.map_err(database_error)?;
        if result.rows_affected() != 1 {
            return Err(illegal_transition(key, target));
        }
        Ok(())
    }
}

impl AnchorStore for PostgresLedgerStore {
    type StreamLock = PostgresStreamLock;

    async fn load_anchor_config(&self) -> Result<Option<AnchorConfig>, AppError> {
        let row: Option<(String, i64, String, Vec<i64>)> = sqlx::query_as(SELECT_ANCHOR_SETTINGS)
            .fetch_optional(&self.pool)
            .await
            .map_err(store_error)?;
        row.map(|(rpc_url, chain_id, contract, perp_indices)| {
            Ok(AnchorConfig {
                rpc_url,
                chain_id: from_database_seq(chain_id)?,
                contract: contract.parse()?,
                perp_indices: perp_indices
                    .into_iter()
                    .map(|perp_index| u32::try_from(perp_index).map_err(store_error))
                    .collect::<Result<_, _>>()?,
            })
        })
        .transpose()
    }

    async fn save_anchor_config(&self, config: &AnchorConfig) -> Result<(), AppError> {
        config.validate()?;
        let perp_indices: Vec<i64> = config
            .perp_indices
            .iter()
            .map(|index| i64::from(*index))
            .collect();
        sqlx::query(UPSERT_ANCHOR_SETTINGS)
            .bind(&config.rpc_url)
            .bind(chain_id_param(config.chain_id)?)
            .bind(config.contract.to_string())
            .bind(perp_indices)
            .execute(&self.pool)
            .await
            .map_err(database_error)?;
        Ok(())
    }

    async fn try_lock_stream(&self, stream: u8) -> Result<Option<PostgresStreamLock>, AppError> {
        let mut connection = self.pool.acquire().await.map_err(store_error)?;
        let locked: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock($1, $2)")
            .bind(ANCHOR_LOCK_CLASS)
            .bind(i32::from(stream))
            .fetch_one(&mut *connection)
            .await
            .map_err(database_error)?;
        if !locked {
            return Ok(None);
        }
        connection.close_on_drop();
        Ok(Some(PostgresStreamLock {
            _connection: connection,
        }))
    }

    async fn anchors(
        &self,
        chain_id: u64,
        contract: ContractAddress,
        stream: u8,
    ) -> Result<Vec<AnchorRecord>, AppError> {
        let rows = sqlx::query(SELECT_ANCHORS)
            .bind(chain_id_param(chain_id)?)
            .bind(contract.to_string())
            .bind(i16::from(stream))
            .fetch_all(&self.pool)
            .await
            .map_err(store_error)?;
        rows.iter().map(anchor_from_row).collect()
    }

    async fn upsert_pending(&self, record: &AnchorRecord) -> Result<(), AppError> {
        let params = key_params(record.key)?;
        let query = sqlx::query(UPSERT_PENDING)
            .bind(params.chain_id)
            .bind(params.contract)
            .bind(params.stream)
            .bind(params.batch_id)
            .bind(to_database_seq(record.from_seq)?)
            .bind(to_database_seq(record.to_seq)?)
            .bind(record.merkle_root.as_slice())
            .bind(record.head_hash.as_slice())
            .bind(record.created_at);
        self.update_anchor(query, record.key, AnchorStatus::Pending)
            .await
    }

    async fn mark_submitted(&self, key: AnchorKey, tx_hash: Hash) -> Result<(), AppError> {
        let params = key_params(key)?;
        let query = sqlx::query(MARK_SUBMITTED)
            .bind(params.chain_id)
            .bind(params.contract)
            .bind(params.stream)
            .bind(params.batch_id)
            .bind(hex_text(&tx_hash));
        self.update_anchor(query, key, AnchorStatus::Submitted)
            .await
    }

    async fn mark_confirmed(
        &self,
        key: AnchorKey,
        confirmation: ChainConfirmation,
    ) -> Result<(), AppError> {
        let params = key_params(key)?;
        let block_time: Option<DateTime<Utc>> = confirmation.block_time;
        let query = sqlx::query(MARK_CONFIRMED)
            .bind(params.chain_id)
            .bind(params.contract)
            .bind(params.stream)
            .bind(params.batch_id)
            .bind(to_database_seq(confirmation.from_seq)?)
            .bind(to_database_seq(confirmation.to_seq)?)
            .bind(confirmation.merkle_root.as_slice())
            .bind(confirmation.head_hash.as_slice())
            .bind(to_database_seq(confirmation.block_number)?)
            .bind(block_time);
        self.update_anchor(query, key, AnchorStatus::Confirmed)
            .await
    }

    async fn mark_failed(&self, key: AnchorKey, error: &str) -> Result<(), AppError> {
        let params = key_params(key)?;
        let query = sqlx::query(MARK_FAILED)
            .bind(params.chain_id)
            .bind(params.contract)
            .bind(params.stream)
            .bind(params.batch_id)
            .bind(clip_error(error));
        self.update_anchor(query, key, AnchorStatus::Failed).await
    }

    async fn save_prices(&self, key: AnchorKey, prices: &[PriceSnapshot]) -> Result<(), AppError> {
        if prices.is_empty() {
            return Ok(());
        }
        let params = key_params(key)?;
        let perp_indices: Vec<i64> = prices
            .iter()
            .map(|price| i64::from(price.perp_index))
            .collect();
        let raw_prices: Vec<Option<Decimal>> = prices
            .iter()
            .map(|price| price.raw_oracle_px.map(Decimal::from))
            .collect();
        sqlx::query(INSERT_PRICES)
            .bind(params.chain_id)
            .bind(params.contract)
            .bind(params.stream)
            .bind(params.batch_id)
            .bind(perp_indices)
            .bind(raw_prices)
            .execute(&self.pool)
            .await
            .map_err(database_error)?;
        Ok(())
    }
}
