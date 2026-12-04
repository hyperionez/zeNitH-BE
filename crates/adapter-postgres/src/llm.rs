use chrono::{DateTime, Utc};
use ledger_app::{AppError, CachedAnswer, LlmCacheStore, LlmCall, LlmCallStore, LlmTelemetry};
use ledger_hash::Hash;
use serde_json::Value;

use crate::{database_error, store_error, PostgresLedgerStore};

const SELECT_CACHED: &str = "SELECT key, intent, params::text, data_version, model, \
     answer::text, created_at FROM llm_cache WHERE key = $1";

const UPSERT_CACHED: &str = "INSERT INTO llm_cache (key, intent, params, data_version, model, \
     answer, created_at) VALUES ($1, $2, $3::jsonb, $4, $5, $6::jsonb, $7) \
     ON CONFLICT (key) DO UPDATE SET intent = EXCLUDED.intent, params = EXCLUDED.params, \
     data_version = EXCLUDED.data_version, model = EXCLUDED.model, answer = EXCLUDED.answer, \
     created_at = EXCLUDED.created_at";

const INSERT_CALL: &str = "INSERT INTO llm_calls (id, created_at, provider, model, operation, \
     effort, cache_hit, input_tokens, output_tokens, cache_read_tokens, cache_write_tokens, \
     latency_ms, status) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)";

const SELECT_TELEMETRY: &str = "SELECT count(*), \
     count(*) FILTER (WHERE cache_hit), \
     count(*) FILTER (WHERE status = 'rate_limited'), \
     count(*) FILTER (WHERE status = 'error'), \
     coalesce(sum(input_tokens), 0)::bigint, \
     coalesce(sum(output_tokens), 0)::bigint, \
     sum(latency_ms)::bigint / nullif(count(latency_ms), 0) \
     FROM llm_calls WHERE created_at >= $1";

type CachedRow = (
    Vec<u8>,
    String,
    String,
    Vec<u8>,
    String,
    String,
    DateTime<Utc>,
);

type TelemetryRow = (i64, i64, i64, i64, i64, i64, Option<i64>);

fn hash_from(bytes: Vec<u8>) -> Result<Hash, AppError> {
    Hash::try_from(bytes.as_slice()).map_err(store_error)
}

fn json_from(text: &str) -> Result<Value, AppError> {
    serde_json::from_str(text).map_err(store_error)
}

fn optional_integer(value: Option<u32>) -> Result<Option<i32>, AppError> {
    value.map(i32::try_from).transpose().map_err(store_error)
}

fn count(value: i64) -> Result<u64, AppError> {
    u64::try_from(value).map_err(store_error)
}

impl LlmCacheStore for PostgresLedgerStore {
    async fn get_cached(&self, key: &Hash) -> Result<Option<CachedAnswer>, AppError> {
        let row: Option<CachedRow> = sqlx::query_as(SELECT_CACHED)
            .bind(key.as_slice())
            .fetch_optional(&self.pool)
            .await
            .map_err(database_error)?;
        row.map(
            |(key, intent, params, data_version, model, answer, created_at)| {
                Ok(CachedAnswer {
                    key: hash_from(key)?,
                    intent,
                    params: json_from(&params)?,
                    data_version: hash_from(data_version)?,
                    model,
                    answer: json_from(&answer)?,
                    created_at,
                })
            },
        )
        .transpose()
    }

    async fn put_cached(&self, answer: &CachedAnswer) -> Result<(), AppError> {
        sqlx::query(UPSERT_CACHED)
            .bind(answer.key.as_slice())
            .bind(&answer.intent)
            .bind(answer.params.to_string())
            .bind(answer.data_version.as_slice())
            .bind(&answer.model)
            .bind(answer.answer.to_string())
            .bind(answer.created_at)
            .execute(&self.pool)
            .await
            .map_err(database_error)?;
        Ok(())
    }

    async fn clear_cache(&self) -> Result<u64, AppError> {
        let deleted = sqlx::query("DELETE FROM llm_cache")
            .execute(&self.pool)
            .await
            .map_err(database_error)?;
        Ok(deleted.rows_affected())
    }
}

impl LlmCallStore for PostgresLedgerStore {
    async fn insert_call(&self, call: &LlmCall) -> Result<(), AppError> {
        sqlx::query(INSERT_CALL)
            .bind(call.id)
            .bind(call.created_at)
            .bind(&call.provider)
            .bind(&call.model)
            .bind(call.operation.as_code())
            .bind(call.effort.as_deref())
            .bind(call.cache_hit)
            .bind(optional_integer(call.input_tokens)?)
            .bind(optional_integer(call.output_tokens)?)
            .bind(optional_integer(call.cache_read_tokens)?)
            .bind(optional_integer(call.cache_write_tokens)?)
            .bind(optional_integer(call.latency_ms)?)
            .bind(call.status.as_code())
            .execute(&self.pool)
            .await
            .map_err(database_error)?;
        Ok(())
    }

    async fn telemetry(&self, since: DateTime<Utc>) -> Result<LlmTelemetry, AppError> {
        let (total, hits, rate_limited, errors, input_tokens, output_tokens, latency): TelemetryRow =
            sqlx::query_as(SELECT_TELEMETRY)
                .bind(since)
                .fetch_one(&self.pool)
                .await
                .map_err(database_error)?;
        Ok(LlmTelemetry {
            total_calls: count(total)?,
            cache_hits: count(hits)?,
            rate_limited_calls: count(rate_limited)?,
            error_calls: count(errors)?,
            total_input_tokens: count(input_tokens)?,
            total_output_tokens: count(output_tokens)?,
            avg_latency_ms: latency.and_then(|average| u32::try_from(average).ok()),
        })
    }
}
