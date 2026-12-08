use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use ledger_app::{
    AccountScope, AppError, ExchangeFill, ExchangeFillStore, ExchangeId, ExchangeSyncCursor,
    FillKind, IngestChannel, ReconciliationResolution, ReconciliationResolutionStore,
    ReconciliationRevision, ResolutionStatus, SyncStream, TradeSide, WalletBalanceSnapshot,
};
use rust_decimal::Decimal;
use sqlx::postgres::PgRow;
use sqlx::Row;

use crate::{database_error, store_error, PostgresLedgerStore};

const INSERT_FILL: &str = "INSERT INTO exchange_fills (id, exchange, ingest_channel, \
     account_scope, kind, external_order_id, external_exec_id, occurred_at, asset, quote_asset, \
     side, quantity, price_usd, amount_usd, fee, fee_asset, raw, imported_at) \
     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, \
     $17::jsonb, $18) ON CONFLICT (id) DO NOTHING";

const SELECT_FILLS: &str = "SELECT id, exchange, ingest_channel, account_scope, kind, \
     external_order_id, external_exec_id, occurred_at, asset, quote_asset, side, quantity, \
     price_usd, amount_usd, fee, fee_asset, raw::text AS raw, imported_at FROM exchange_fills \
     WHERE ($1::text IS NULL OR exchange = $1::text) \
     AND ($2::timestamptz IS NULL OR occurred_at >= $2::timestamptz) \
     AND ($3::timestamptz IS NULL OR occurred_at <= $3::timestamptz) \
     ORDER BY occurred_at, id";

const UPSERT_CURSOR: &str = "INSERT INTO exchange_sync_cursors (exchange, stream, synced_from, \
     synced_to, last_cursor, updated_at) VALUES ($1, $2, $3, $4, $5, now()) \
     ON CONFLICT (exchange, stream) DO UPDATE SET \
     synced_from = LEAST(exchange_sync_cursors.synced_from, EXCLUDED.synced_from), \
     synced_to = GREATEST(exchange_sync_cursors.synced_to, EXCLUDED.synced_to), \
     last_cursor = COALESCE(EXCLUDED.last_cursor, exchange_sync_cursors.last_cursor), \
     updated_at = now()";

const SELECT_CURSORS: &str = "SELECT exchange, stream, synced_from, synced_to, last_cursor \
     FROM exchange_sync_cursors WHERE $1::text IS NULL OR exchange = $1::text \
     ORDER BY exchange, stream";

const INSERT_SNAPSHOT: &str = "INSERT INTO exchange_balance_snapshots (id, exchange, \
     account_scope, captured_at, balances) VALUES ($1, $2, $3, $4, $5::jsonb)";

const SELECT_LATEST_SNAPSHOTS: &str = "SELECT DISTINCT ON (exchange, account_scope) id, \
     exchange, account_scope, captured_at, balances::text AS balances \
     FROM exchange_balance_snapshots WHERE $1::text IS NULL OR exchange = $1::text \
     ORDER BY exchange, account_scope, captured_at DESC, id DESC";

const SELECT_REVISION: &str = "SELECT \
     (SELECT COUNT(*) FROM exchange_fills) AS fill_count, \
     (SELECT max(imported_at) FROM exchange_fills) AS latest_fill_imported_at, \
     (SELECT max(captured_at) FROM exchange_balance_snapshots) AS latest_snapshot_at, \
     (SELECT COUNT(*) FROM reconciliation_resolutions) AS resolution_count, \
     (SELECT max(updated_at) FROM reconciliation_resolutions) AS latest_resolution_updated_at";

const SELECT_RESOLUTIONS: &str = "SELECT finding_fingerprint, status, note, proposal_batch_id, \
     created_at, updated_at FROM reconciliation_resolutions ORDER BY finding_fingerprint";

const UPSERT_RESOLUTION: &str = "INSERT INTO reconciliation_resolutions (finding_fingerprint, \
     status, note, proposal_batch_id, created_at, updated_at) VALUES ($1, $2, $3, $4, $5, $6) \
     ON CONFLICT (finding_fingerprint) DO UPDATE SET status = EXCLUDED.status, \
     note = EXCLUDED.note, proposal_batch_id = EXCLUDED.proposal_batch_id, \
     updated_at = EXCLUDED.updated_at";

const DELETE_RESOLUTION: &str =
    "DELETE FROM reconciliation_resolutions WHERE finding_fingerprint = $1";

fn unknown_code(column: &str, code: &str) -> AppError {
    let clipped: String = code.chars().take(32).collect();
    AppError::Store(format!("kode {column} tidak dikenal: {clipped}"))
}

fn decode<T>(row: &PgRow, column: &str, parse: impl Fn(&str) -> Option<T>) -> Result<T, AppError> {
    let code: String = row.try_get(column).map_err(store_error)?;
    parse(&code).ok_or_else(|| unknown_code(column, &code))
}

fn decode_optional<T>(
    row: &PgRow,
    column: &str,
    parse: impl Fn(&str) -> Option<T>,
) -> Result<Option<T>, AppError> {
    let code: Option<String> = row.try_get(column).map_err(store_error)?;
    code.map(|code| parse(&code).ok_or_else(|| unknown_code(column, &code)))
        .transpose()
}

fn fill_from_row(row: &PgRow) -> Result<ExchangeFill, AppError> {
    let raw: String = row.try_get("raw").map_err(store_error)?;
    Ok(ExchangeFill {
        id: row.try_get("id").map_err(store_error)?,
        exchange: decode(row, "exchange", ExchangeId::from_code)?,
        ingest_channel: decode(row, "ingest_channel", IngestChannel::from_code)?,
        account_scope: decode(row, "account_scope", AccountScope::from_code)?,
        kind: decode(row, "kind", FillKind::from_code)?,
        external_order_id: row.try_get("external_order_id").map_err(store_error)?,
        external_exec_id: row.try_get("external_exec_id").map_err(store_error)?,
        occurred_at: row.try_get("occurred_at").map_err(store_error)?,
        asset: row.try_get("asset").map_err(store_error)?,
        quote_asset: row.try_get("quote_asset").map_err(store_error)?,
        side: decode_optional(row, "side", TradeSide::from_code)?,
        quantity: row.try_get("quantity").map_err(store_error)?,
        price_usd: row.try_get("price_usd").map_err(store_error)?,
        amount_usd: row.try_get("amount_usd").map_err(store_error)?,
        fee: row.try_get("fee").map_err(store_error)?,
        fee_asset: row.try_get("fee_asset").map_err(store_error)?,
        raw: serde_json::from_str(&raw).map_err(store_error)?,
        imported_at: row.try_get("imported_at").map_err(store_error)?,
    })
}

fn cursor_from_row(row: &PgRow) -> Result<ExchangeSyncCursor, AppError> {
    Ok(ExchangeSyncCursor {
        exchange: decode(row, "exchange", ExchangeId::from_code)?,
        stream: decode(row, "stream", SyncStream::from_code)?,
        synced_from: row.try_get("synced_from").map_err(store_error)?,
        synced_to: row.try_get("synced_to").map_err(store_error)?,
        last_cursor: row.try_get("last_cursor").map_err(store_error)?,
    })
}

fn snapshot_from_row(row: &PgRow) -> Result<WalletBalanceSnapshot, AppError> {
    let balances: String = row.try_get("balances").map_err(store_error)?;
    Ok(WalletBalanceSnapshot {
        id: row.try_get("id").map_err(store_error)?,
        exchange: decode(row, "exchange", ExchangeId::from_code)?,
        account_scope: decode(row, "account_scope", AccountScope::from_code)?,
        captured_at: row.try_get("captured_at").map_err(store_error)?,
        balances: serde_json::from_str::<BTreeMap<String, Decimal>>(&balances)
            .map_err(store_error)?,
    })
}

fn resolution_from_row(row: &PgRow) -> Result<ReconciliationResolution, AppError> {
    Ok(ReconciliationResolution {
        finding_fingerprint: row.try_get("finding_fingerprint").map_err(store_error)?,
        status: decode(row, "status", ResolutionStatus::from_code)?,
        note: row.try_get("note").map_err(store_error)?,
        proposal_batch_id: row.try_get("proposal_batch_id").map_err(store_error)?,
        created_at: row.try_get("created_at").map_err(store_error)?,
        updated_at: row.try_get("updated_at").map_err(store_error)?,
    })
}

fn count_from_row(row: &PgRow, column: &str) -> Result<u64, AppError> {
    let count: i64 = row.try_get(column).map_err(store_error)?;
    u64::try_from(count).map_err(store_error)
}

impl ExchangeFillStore for PostgresLedgerStore {
    async fn insert_fills(&self, fills: &[ExchangeFill]) -> Result<u64, AppError> {
        let mut transaction = self.pool.begin().await.map_err(database_error)?;
        let mut inserted = 0u64;
        for fill in fills {
            let raw = serde_json::to_string(&fill.raw).map_err(store_error)?;
            let result = sqlx::query(INSERT_FILL)
                .bind(&fill.id)
                .bind(fill.exchange.as_code())
                .bind(fill.ingest_channel.as_code())
                .bind(fill.account_scope.as_code())
                .bind(fill.kind.as_code())
                .bind(fill.external_order_id.as_deref())
                .bind(fill.external_exec_id.as_deref())
                .bind(fill.occurred_at)
                .bind(&fill.asset)
                .bind(fill.quote_asset.as_deref())
                .bind(fill.side.map(TradeSide::as_code))
                .bind(fill.quantity)
                .bind(fill.price_usd)
                .bind(fill.amount_usd)
                .bind(fill.fee)
                .bind(fill.fee_asset.as_deref())
                .bind(raw)
                .bind(fill.imported_at)
                .execute(&mut *transaction)
                .await
                .map_err(database_error)?;
            inserted = inserted.saturating_add(result.rows_affected());
        }
        transaction.commit().await.map_err(database_error)?;
        Ok(inserted)
    }

    async fn load_fills(
        &self,
        exchange: Option<ExchangeId>,
        from: Option<DateTime<Utc>>,
        to: Option<DateTime<Utc>>,
    ) -> Result<Vec<ExchangeFill>, AppError> {
        let rows = sqlx::query(SELECT_FILLS)
            .bind(exchange.map(ExchangeId::as_code))
            .bind(from)
            .bind(to)
            .fetch_all(&self.pool)
            .await
            .map_err(database_error)?;
        rows.iter().map(fill_from_row).collect()
    }

    async fn upsert_sync_cursor(&self, cursor: &ExchangeSyncCursor) -> Result<(), AppError> {
        sqlx::query(UPSERT_CURSOR)
            .bind(cursor.exchange.as_code())
            .bind(cursor.stream.as_code())
            .bind(cursor.synced_from)
            .bind(cursor.synced_to)
            .bind(cursor.last_cursor.as_deref())
            .execute(&self.pool)
            .await
            .map_err(database_error)?;
        Ok(())
    }

    async fn load_sync_cursors(
        &self,
        exchange: Option<ExchangeId>,
    ) -> Result<Vec<ExchangeSyncCursor>, AppError> {
        let rows = sqlx::query(SELECT_CURSORS)
            .bind(exchange.map(ExchangeId::as_code))
            .fetch_all(&self.pool)
            .await
            .map_err(database_error)?;
        rows.iter().map(cursor_from_row).collect()
    }

    async fn save_balance_snapshot(
        &self,
        snapshot: &WalletBalanceSnapshot,
    ) -> Result<(), AppError> {
        let balances = serde_json::to_string(&snapshot.balances).map_err(store_error)?;
        sqlx::query(INSERT_SNAPSHOT)
            .bind(snapshot.id)
            .bind(snapshot.exchange.as_code())
            .bind(snapshot.account_scope.as_code())
            .bind(snapshot.captured_at)
            .bind(balances)
            .execute(&self.pool)
            .await
            .map_err(database_error)?;
        Ok(())
    }

    async fn latest_balance_snapshots(
        &self,
        exchange: Option<ExchangeId>,
    ) -> Result<Vec<WalletBalanceSnapshot>, AppError> {
        let rows = sqlx::query(SELECT_LATEST_SNAPSHOTS)
            .bind(exchange.map(ExchangeId::as_code))
            .fetch_all(&self.pool)
            .await
            .map_err(database_error)?;
        rows.iter().map(snapshot_from_row).collect()
    }

    async fn reconciliation_revision(&self) -> Result<ReconciliationRevision, AppError> {
        let row = sqlx::query(SELECT_REVISION)
            .fetch_one(&self.pool)
            .await
            .map_err(database_error)?;
        Ok(ReconciliationRevision {
            fill_count: count_from_row(&row, "fill_count")?,
            latest_fill_imported_at: row
                .try_get("latest_fill_imported_at")
                .map_err(store_error)?,
            latest_snapshot_at: row.try_get("latest_snapshot_at").map_err(store_error)?,
            resolution_count: count_from_row(&row, "resolution_count")?,
            latest_resolution_updated_at: row
                .try_get("latest_resolution_updated_at")
                .map_err(store_error)?,
        })
    }
}

impl ReconciliationResolutionStore for PostgresLedgerStore {
    async fn load_resolutions(
        &self,
    ) -> Result<BTreeMap<String, ReconciliationResolution>, AppError> {
        let rows = sqlx::query(SELECT_RESOLUTIONS)
            .fetch_all(&self.pool)
            .await
            .map_err(database_error)?;
        rows.iter()
            .map(|row| {
                resolution_from_row(row)
                    .map(|resolution| (resolution.finding_fingerprint.clone(), resolution))
            })
            .collect()
    }

    async fn upsert_resolution(
        &self,
        resolution: &ReconciliationResolution,
    ) -> Result<(), AppError> {
        sqlx::query(UPSERT_RESOLUTION)
            .bind(&resolution.finding_fingerprint)
            .bind(resolution.status.as_code())
            .bind(&resolution.note)
            .bind(resolution.proposal_batch_id)
            .bind(resolution.created_at)
            .bind(resolution.updated_at)
            .execute(&self.pool)
            .await
            .map_err(database_error)?;
        Ok(())
    }

    async fn delete_resolution(&self, finding_fingerprint: &str) -> Result<bool, AppError> {
        let result = sqlx::query(DELETE_RESOLUTION)
            .bind(finding_fingerprint)
            .execute(&self.pool)
            .await
            .map_err(database_error)?;
        Ok(result.rows_affected() > 0)
    }
}
