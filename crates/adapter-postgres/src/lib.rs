use std::collections::BTreeMap;
use std::fmt::Display;

use chrono::{DateTime, Duration, NaiveDate, Utc};
use ledger_app::{
    day_start, AppError, AssetCategory, CategoryOrigin, CategoryStore, EventFilter, EventPage,
    EventView, ExportedEvent, FetchedCategory, HourRange, HourlyClose, LedgerExport, LedgerHead,
    LedgerReader, LedgerStore, PageRequest, PriceInterval, PricePoint, PriceStore, Settings,
    SettingsStore, StoredCategory, StoredEvent, DAILY_CLOSE_HOUR,
};
use ledger_core::{Event, EventType};
use rust_decimal::Decimal;
use sqlx::migrate::Migrator;
use sqlx::postgres::{PgPool, PgRow};
use sqlx::{PgConnection, Row};

mod anchors;
mod anomalies;
mod demo;
mod experiments;
mod forecasts;
mod knowledge;
mod llm;
mod proposals;
mod reconciliation;
mod risk_snapshots;

pub use anchors::PostgresStreamLock;

static MIGRATOR: Migrator = sqlx::migrate!();

const SELECT_APPLIED_MIGRATIONS: &str =
    "SELECT version, checksum FROM _sqlx_migrations WHERE success ORDER BY version";

pub const RESTORE_TARGET_NOT_EMPTY: &str = "database tujuan restore harus kosong";

const SQLSTATE_OPEN: &str = " [SQLSTATE ";
const SQLSTATE_CLOSE: char = ']';
const SQLSTATE_CHARS: usize = 5;

const LEDGER_LOCK_CLASS: i32 = i32::from_be_bytes(*b"ldgr");
const LEDGER_STREAM_LOCK: i32 = i32::from_be_bytes(*b"evts");

macro_rules! select_event_views {
    () => {
        "SELECT e.seq, e.event_id, e.type::text AS event_type, e.occurred_at, e.recorded_at, \
         e.asset, e.quantity, e.price_usd, e.amount_usd, e.fee_usd, e.source, e.note, \
         e.reverses_seq, e.to_asset, e.to_quantity, e.hash_version, \
         e.salt, e.leaf_hash, e.chain_hash, r.seq AS reversed_by \
         FROM events e LEFT JOIN events r ON r.reverses_seq = e.seq "
    };
}

macro_rules! event_filter {
    () => {
        "WHERE (cardinality($1::text[]) = 0 OR e.type::text = ANY($1::text[])) \
         AND ($2::text IS NULL OR lower(e.asset) = lower($2::text) \
              OR lower(e.to_asset) = lower($2::text)) \
         AND ($3::timestamptz IS NULL OR e.occurred_at >= $3::timestamptz) \
         AND ($4::timestamptz IS NULL OR e.occurred_at <= $4::timestamptz) \
         AND ($5::text IS NULL OR strpos(lower(e.note), lower($5::text)) > 0) "
    };
}

const SELECT_EVENT_VIEW_BY_SEQ: &str = concat!(select_event_views!(), "WHERE e.seq = $1");

const SELECT_EVENT_VIEW_PAGE: &str = concat!(
    select_event_views!(),
    event_filter!(),
    "ORDER BY e.seq DESC LIMIT $6 OFFSET $7"
);

const COUNT_FILTERED_EVENTS: &str = concat!("SELECT COUNT(*) FROM events e ", event_filter!());

const SELECT_ALL_EVENTS: &str =
    "SELECT seq, event_id, type::text AS event_type, occurred_at, recorded_at, \
     asset, quantity, price_usd, amount_usd, fee_usd, source, note, reverses_seq, \
     to_asset, to_quantity, hash_version, salt, leaf_hash, chain_hash FROM events ORDER BY seq";

const SELECT_HEAD: &str = "SELECT seq, chain_hash FROM events ORDER BY seq DESC LIMIT 1";

const SELECT_EXPORTED_EVENTS: &str =
    "SELECT seq, event_id, type::text AS event_type, occurred_at, recorded_at,      asset, quantity, price_usd, amount_usd, fee_usd, source, note, reverses_seq,      to_asset, to_quantity, hash_version, salt, leaf_hash, chain_hash      FROM events ORDER BY seq";

const INSERT_EVENT: &str = "INSERT INTO events (seq, event_id, type, occurred_at, recorded_at, \
     asset, quantity, price_usd, amount_usd, fee_usd, source, note, reverses_seq, \
     hash_version, salt, leaf_hash, chain_hash, to_asset, to_quantity) \
     VALUES ($1, $2, $3::text::event_type, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, \
     $16, $17, $18, $19)";

const INSERT_CLOSES: &str = "INSERT INTO prices_1h (asset, hour_start, close, source)      SELECT $1, batch.hour_start, batch.close, $4      FROM unnest($2::timestamptz[], $3::numeric[]) AS batch(hour_start, close)      ON CONFLICT DO NOTHING";

const SELECT_DAILY_CLOSES: &str = "SELECT (hour_start AT TIME ZONE 'UTC')::date AS day, close      FROM prices_1h WHERE asset = $1 AND hour_start >= $2 AND hour_start < $3      AND extract(hour FROM hour_start AT TIME ZONE 'UTC') = $4 ORDER BY hour_start";

const SELECT_PRICE_SERIES: &str = "SELECT date_bin($2::text::interval, hour_start, $5) AS bucket_start,      (array_agg(close ORDER BY hour_start DESC))[1] AS close      FROM prices_1h WHERE asset = $1 AND hour_start >= $3 AND hour_start < $4      GROUP BY bucket_start ORDER BY bucket_start";

const SELECT_SETTINGS: &str = "SELECT risk_free_rate, benchmark_asset, target_allocation::text,      backup_target, backup_interval_hours, coin_ids::text FROM settings WHERE singleton";

const UPSERT_SETTINGS: &str = "INSERT INTO settings (singleton, risk_free_rate, benchmark_asset,      target_allocation, backup_target, backup_interval_hours, coin_ids)      VALUES (TRUE, $1, $2, $3::jsonb, $4, $5, $6::jsonb)      ON CONFLICT (singleton) DO UPDATE SET risk_free_rate = EXCLUDED.risk_free_rate,      benchmark_asset = EXCLUDED.benchmark_asset, target_allocation = EXCLUDED.target_allocation,      backup_target = EXCLUDED.backup_target,      backup_interval_hours = EXCLUDED.backup_interval_hours,      coin_ids = EXCLUDED.coin_ids, updated_at = now()";

const SELECT_CATEGORIES: &str = "SELECT asset, category, fetched_at, attempted_at, source \
     FROM asset_categories ORDER BY asset";

const UPSERT_CATEGORY: &str =
    "INSERT INTO asset_categories (asset, category, fetched_at, attempted_at, source) \
     VALUES ($1, $2, $3, $3, $4) ON CONFLICT (asset) DO UPDATE \
     SET category = EXCLUDED.category, fetched_at = EXCLUDED.fetched_at, \
     attempted_at = EXCLUDED.attempted_at, source = EXCLUDED.source";

const RECORD_CATEGORY_ATTEMPT: &str = "INSERT INTO asset_categories (asset, attempted_at) \
     VALUES ($1, $2) ON CONFLICT (asset) DO UPDATE SET attempted_at = EXCLUDED.attempted_at";

type CategoryRow = (
    String,
    Option<String>,
    Option<DateTime<Utc>>,
    DateTime<Utc>,
    String,
);

#[derive(Debug, Clone)]
pub struct PostgresLedgerStore {
    pool: PgPool,
}

impl PostgresLedgerStore {
    pub async fn connect(database_url: &str) -> Result<Self, AppError> {
        let pool = PgPool::connect(database_url)
            .await
            .map_err(connection_error)?;
        Ok(Self::from_pool(pool))
    }

    pub fn from_pool(pool: PgPool) -> Self {
        Self { pool }
    }

    pub async fn migrate(&self) -> Result<(), AppError> {
        MIGRATOR.run(&self.pool).await.map_err(store_error)
    }

    pub async fn applied_versions(&self) -> Result<Vec<i64>, AppError> {
        Ok(self
            .applied_migrations()
            .await?
            .into_iter()
            .map(|(version, _)| version)
            .collect())
    }

    pub async fn ensure_schema_current(&self) -> Result<(), AppError> {
        let applied = self.applied_migrations().await?;
        let required = MIGRATOR.iter().map(|migration| migration.version).max();
        for migration in MIGRATOR.iter() {
            match applied
                .iter()
                .find(|(version, _)| *version == migration.version)
            {
                None => {
                    return Err(AppError::SchemaOutdated {
                        applied: applied.last().map_or(0, |(version, _)| *version),
                        required: required.unwrap_or(migration.version),
                    })
                }
                Some((version, checksum)) if *checksum != *migration.checksum => {
                    return Err(AppError::Store(format!(
                        "checksum migrasi {version} tidak cocok dengan aplikasi"
                    )))
                }
                Some(_) => {}
            }
        }
        Ok(())
    }

    pub async fn restore_ledger(
        &self,
        events: &[ExportedEvent],
        settings: &Settings,
    ) -> Result<(), AppError> {
        settings.validate()?;
        let mut transaction = self.pool.begin().await.map_err(database_error)?;
        lock_ledger(&mut transaction).await?;
        let existing: i64 = sqlx::query_scalar("SELECT count(*) FROM events")
            .fetch_one(&mut *transaction)
            .await
            .map_err(database_error)?;
        if existing != 0 {
            return Err(AppError::Store(RESTORE_TARGET_NOT_EMPTY.to_string()));
        }
        for exported in events {
            if exported.hash_version != exported.stored_event.hash_version {
                return Err(AppError::Store(format!(
                    "event #{}: hash_version ekspor tidak sama dengan event",
                    exported.stored_event.event.seq
                )));
            }
            insert_event(&mut transaction, &exported.stored_event).await?;
        }
        upsert_settings(&mut transaction, settings).await?;
        transaction.commit().await.map_err(database_error)
    }

    async fn applied_migrations(&self) -> Result<Vec<(i64, Vec<u8>)>, AppError> {
        let table_exists: bool =
            sqlx::query_scalar("SELECT to_regclass('_sqlx_migrations') IS NOT NULL")
                .fetch_one(&self.pool)
                .await
                .map_err(store_error)?;
        if !table_exists {
            return Ok(Vec::new());
        }
        sqlx::query_as(SELECT_APPLIED_MIGRATIONS)
            .fetch_all(&self.pool)
            .await
            .map_err(store_error)
    }
}

impl LedgerStore for PostgresLedgerStore {
    async fn load_all(&self) -> Result<Vec<StoredEvent>, AppError> {
        let mut connection = self.pool.acquire().await.map_err(store_error)?;
        load_events(&mut connection).await
    }

    async fn head(&self) -> Result<Option<LedgerHead>, AppError> {
        let row = sqlx::query(SELECT_HEAD)
            .fetch_optional(&self.pool)
            .await
            .map_err(store_error)?;
        row.map(|row| {
            Ok(LedgerHead {
                seq: from_database_seq(row.try_get("seq").map_err(store_error)?)?,
                chain_hash: row.try_get("chain_hash").map_err(store_error)?,
            })
        })
        .transpose()
    }

    async fn append_with<F>(&self, build_next: F) -> Result<StoredEvent, AppError>
    where
        F: FnOnce(&[StoredEvent]) -> Result<StoredEvent, AppError> + Send,
    {
        let mut transaction = self.pool.begin().await.map_err(store_error)?;
        lock_ledger(&mut transaction).await?;
        let stored_events = load_events(&mut transaction).await?;
        let next = build_next(&stored_events)?;
        insert_event(&mut transaction, &next).await?;
        transaction.commit().await.map_err(store_error)?;
        Ok(next)
    }

    async fn append_batch_with<F>(&self, build_batch: F) -> Result<Vec<StoredEvent>, AppError>
    where
        F: FnOnce(&[StoredEvent]) -> Result<Vec<StoredEvent>, AppError> + Send,
    {
        let mut transaction = self.pool.begin().await.map_err(store_error)?;
        lock_ledger(&mut transaction).await?;
        let stored_events = load_events(&mut transaction).await?;
        let batch = build_batch(&stored_events)?;
        for stored_event in &batch {
            insert_event(&mut transaction, stored_event).await?;
        }
        transaction.commit().await.map_err(store_error)?;
        Ok(batch)
    }
}

impl LedgerExport for PostgresLedgerStore {
    async fn export_events(&self) -> Result<Vec<ExportedEvent>, AppError> {
        let rows = sqlx::query(SELECT_EXPORTED_EVENTS)
            .fetch_all(&self.pool)
            .await
            .map_err(store_error)?;
        rows.iter()
            .map(|row| {
                let stored_event = stored_event_from_row(row)?;
                Ok(ExportedEvent {
                    hash_version: stored_event.hash_version,
                    stored_event,
                })
            })
            .collect()
    }
}

impl LedgerReader for PostgresLedgerStore {
    async fn ping(&self) -> Result<(), AppError> {
        sqlx::query("SELECT 1")
            .execute(&self.pool)
            .await
            .map_err(store_error)?;
        Ok(())
    }

    async fn find_event(&self, seq: u64) -> Result<Option<EventView>, AppError> {
        let Ok(database_seq) = i64::try_from(seq) else {
            return Ok(None);
        };
        let row = sqlx::query(SELECT_EVENT_VIEW_BY_SEQ)
            .bind(database_seq)
            .fetch_optional(&self.pool)
            .await
            .map_err(store_error)?;
        row.as_ref().map(event_view_from_row).transpose()
    }

    async fn query_events(
        &self,
        filter: &EventFilter,
        page: PageRequest,
    ) -> Result<EventPage, AppError> {
        filter.validate()?;
        let offset = i64::try_from(page.offset()?).map_err(store_error)?;
        let event_types: Vec<&str> = filter
            .event_types
            .iter()
            .map(|event_type| event_type_name(*event_type))
            .collect();
        let mut snapshot = self
            .pool
            .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .await
            .map_err(store_error)?;

        let total: i64 = sqlx::query_scalar(COUNT_FILTERED_EVENTS)
            .bind(&event_types)
            .bind(filter.asset.as_deref())
            .bind(filter.occurred_from)
            .bind(filter.occurred_to)
            .bind(filter.note_contains.as_deref())
            .fetch_one(&mut *snapshot)
            .await
            .map_err(store_error)?;
        let rows = sqlx::query(SELECT_EVENT_VIEW_PAGE)
            .bind(&event_types)
            .bind(filter.asset.as_deref())
            .bind(filter.occurred_from)
            .bind(filter.occurred_to)
            .bind(filter.note_contains.as_deref())
            .bind(i64::from(page.size.rows()))
            .bind(offset)
            .fetch_all(&mut *snapshot)
            .await
            .map_err(store_error)?;
        snapshot.commit().await.map_err(store_error)?;

        Ok(EventPage {
            items: rows
                .iter()
                .map(event_view_from_row)
                .collect::<Result<_, _>>()?,
            total: u64::try_from(total).map_err(store_error)?,
        })
    }
}

impl PriceStore for PostgresLedgerStore {
    async fn last_stored_hour(&self, asset: &str) -> Result<Option<DateTime<Utc>>, AppError> {
        sqlx::query_scalar("SELECT max(hour_start) FROM prices_1h WHERE asset = $1")
            .bind(asset)
            .fetch_one(&self.pool)
            .await
            .map_err(store_error)
    }

    async fn insert_closes(
        &self,
        asset: &str,
        source: &str,
        closes: &[HourlyClose],
    ) -> Result<u64, AppError> {
        let hours: Vec<DateTime<Utc>> = closes.iter().map(|close| close.hour_start).collect();
        let values: Vec<Decimal> = closes.iter().map(|close| close.close).collect();
        let result = sqlx::query(INSERT_CLOSES)
            .bind(asset)
            .bind(hours)
            .bind(values)
            .bind(source)
            .execute(&self.pool)
            .await
            .map_err(store_error)?;
        Ok(result.rows_affected())
    }

    async fn latest_close(&self, asset: &str) -> Result<Option<HourlyClose>, AppError> {
        let row: Option<(DateTime<Utc>, Decimal)> = sqlx::query_as(
            "SELECT hour_start, close FROM prices_1h WHERE asset = $1              ORDER BY hour_start DESC LIMIT 1",
        )
        .bind(asset)
        .fetch_optional(&self.pool)
        .await
        .map_err(store_error)?;
        Ok(row.map(|(hour_start, close)| HourlyClose { hour_start, close }))
    }

    async fn daily_closes(
        &self,
        asset: &str,
        first_day: NaiveDate,
        last_day: NaiveDate,
    ) -> Result<BTreeMap<NaiveDate, Decimal>, AppError> {
        let rows: Vec<(NaiveDate, Decimal)> = sqlx::query_as(SELECT_DAILY_CLOSES)
            .bind(asset)
            .bind(day_start(first_day))
            .bind(day_start(last_day) + Duration::days(1))
            .bind(f64::from(DAILY_CLOSE_HOUR))
            .fetch_all(&self.pool)
            .await
            .map_err(store_error)?;
        Ok(rows.into_iter().collect())
    }

    async fn price_series(
        &self,
        asset: &str,
        interval: PriceInterval,
        range: HourRange,
    ) -> Result<Vec<PricePoint>, AppError> {
        let rows: Vec<(DateTime<Utc>, Decimal)> = sqlx::query_as(SELECT_PRICE_SERIES)
            .bind(asset)
            .bind(interval.postgres_interval())
            .bind(range.start())
            .bind(range.end())
            .bind(PriceInterval::bucket_origin())
            .fetch_all(&self.pool)
            .await
            .map_err(store_error)?;
        Ok(rows
            .into_iter()
            .map(|(bucket_start, close)| PricePoint {
                bucket_start,
                close,
            })
            .collect())
    }
}

impl CategoryStore for PostgresLedgerStore {
    async fn load_categories(&self) -> Result<BTreeMap<String, StoredCategory>, AppError> {
        let rows: Vec<CategoryRow> = sqlx::query_as(SELECT_CATEGORIES)
            .fetch_all(&self.pool)
            .await
            .map_err(store_error)?;
        rows.into_iter()
            .map(|(asset, code, fetched_at, attempted_at, source)| {
                let fetched = match (code, fetched_at) {
                    (Some(code), Some(fetched_at)) => Some(FetchedCategory {
                        category: AssetCategory::from_code(&code).ok_or_else(|| {
                            AppError::Store(format!("kategori aset tidak dikenal: {code}"))
                        })?,
                        fetched_at,
                        origin: CategoryOrigin::from_code(&source).ok_or_else(|| {
                            AppError::Store(format!("sumber kategori tidak dikenal: {source}"))
                        })?,
                    }),
                    (None, None) => None,
                    _ => {
                        return Err(AppError::Store(format!(
                            "kategori {asset} tanpa waktu ambil"
                        )))
                    }
                };
                Ok((
                    asset,
                    StoredCategory {
                        fetched,
                        attempted_at,
                    },
                ))
            })
            .collect()
    }

    async fn record_failed_attempt(
        &self,
        asset: &str,
        attempted_at: DateTime<Utc>,
    ) -> Result<(), AppError> {
        sqlx::query(RECORD_CATEGORY_ATTEMPT)
            .bind(asset)
            .bind(attempted_at)
            .execute(&self.pool)
            .await
            .map_err(database_error)?;
        Ok(())
    }

    async fn save_category(
        &self,
        asset: &str,
        category: AssetCategory,
        origin: CategoryOrigin,
        fetched_at: DateTime<Utc>,
    ) -> Result<(), AppError> {
        sqlx::query(UPSERT_CATEGORY)
            .bind(asset)
            .bind(category.as_code())
            .bind(fetched_at)
            .bind(origin.as_code())
            .execute(&self.pool)
            .await
            .map_err(database_error)?;
        Ok(())
    }
}

type SettingsRow = (Decimal, String, String, Option<String>, Option<i32>, String);

impl SettingsStore for PostgresLedgerStore {
    async fn load_settings(&self) -> Result<Settings, AppError> {
        let row: Option<SettingsRow> = sqlx::query_as(SELECT_SETTINGS)
            .fetch_optional(&self.pool)
            .await
            .map_err(store_error)?;
        let Some((risk_free_rate, benchmark_asset, targets, backup_target, interval, coin_ids)) =
            row
        else {
            return Ok(Settings::default());
        };
        let settings = Settings {
            risk_free_rate,
            benchmark_asset,
            target_allocation: serde_json::from_str(&targets).map_err(store_error)?,
            backup_target,
            backup_interval_hours: interval
                .map(u32::try_from)
                .transpose()
                .map_err(store_error)?,
            coin_ids: serde_json::from_str(&coin_ids).map_err(store_error)?,
        };
        settings.validate()?;
        Ok(settings)
    }

    async fn save_settings(&self, settings: &Settings) -> Result<(), AppError> {
        settings.validate()?;
        let mut connection = self.pool.acquire().await.map_err(store_error)?;
        upsert_settings(&mut connection, settings).await
    }
}

async fn upsert_settings(
    connection: &mut PgConnection,
    settings: &Settings,
) -> Result<(), AppError> {
    let targets = serde_json::to_string(&settings.target_allocation).map_err(store_error)?;
    let coin_ids = serde_json::to_string(&settings.coin_ids).map_err(store_error)?;
    let interval = settings
        .backup_interval_hours
        .map(i32::try_from)
        .transpose()
        .map_err(store_error)?;
    sqlx::query(UPSERT_SETTINGS)
        .bind(settings.risk_free_rate)
        .bind(&settings.benchmark_asset)
        .bind(targets)
        .bind(settings.backup_target.as_deref())
        .bind(interval)
        .bind(coin_ids)
        .execute(&mut *connection)
        .await
        .map_err(database_error)?;
    Ok(())
}

async fn lock_ledger(connection: &mut PgConnection) -> Result<(), AppError> {
    sqlx::query("SELECT pg_advisory_xact_lock($1, $2)")
        .bind(LEDGER_LOCK_CLASS)
        .bind(LEDGER_STREAM_LOCK)
        .execute(&mut *connection)
        .await
        .map_err(database_error)?;
    Ok(())
}

fn event_view_from_row(row: &PgRow) -> Result<EventView, AppError> {
    let reversed_by: Option<i64> = row.try_get("reversed_by").map_err(store_error)?;
    Ok(EventView {
        stored_event: stored_event_from_row(row)?,
        reversed_by: reversed_by.map(from_database_seq).transpose()?,
    })
}

async fn load_events(connection: &mut PgConnection) -> Result<Vec<StoredEvent>, AppError> {
    let rows = sqlx::query(SELECT_ALL_EVENTS)
        .fetch_all(&mut *connection)
        .await
        .map_err(store_error)?;
    rows.iter().map(stored_event_from_row).collect()
}

async fn insert_event(
    connection: &mut PgConnection,
    stored_event: &StoredEvent,
) -> Result<(), AppError> {
    let event = &stored_event.event;
    let seq = event.seq;
    let missing = |field: &str| AppError::Store(format!("event #{seq}: kolom {field} wajib diisi"));
    let event_id = event.event_id.ok_or_else(|| missing("event_id"))?;
    let occurred_at = event.occurred_at.ok_or_else(|| missing("occurred_at"))?;
    let recorded_at = event.recorded_at.ok_or_else(|| missing("recorded_at"))?;
    let source = event.source.as_deref().ok_or_else(|| missing("source"))?;
    let reverses_seq = event.reverses_seq.map(to_database_seq).transpose()?;
    let hash_version = i16::try_from(stored_event.hash_version).map_err(store_error)?;

    sqlx::query(INSERT_EVENT)
        .bind(to_database_seq(seq)?)
        .bind(event_id)
        .bind(event_type_name(event.event_type))
        .bind(occurred_at)
        .bind(recorded_at)
        .bind(event.asset.as_deref())
        .bind(event.quantity)
        .bind(event.price_usd)
        .bind(event.amount_usd)
        .bind(event.fee_usd)
        .bind(source)
        .bind(event.note.as_deref())
        .bind(reverses_seq)
        .bind(hash_version)
        .bind(stored_event.salt.as_slice())
        .bind(stored_event.leaf_hash.as_slice())
        .bind(stored_event.chain_hash.as_slice())
        .bind(event.to_asset.as_deref())
        .bind(event.to_quantity)
        .execute(&mut *connection)
        .await
        .map_err(database_error)?;
    Ok(())
}

fn stored_event_from_row(row: &PgRow) -> Result<StoredEvent, AppError> {
    let event_type_text: String = row.try_get("event_type").map_err(store_error)?;
    let reverses_seq: Option<i64> = row.try_get("reverses_seq").map_err(store_error)?;
    let event = Event {
        seq: from_database_seq(row.try_get("seq").map_err(store_error)?)?,
        event_type: parse_event_type(&event_type_text)?,
        asset: row.try_get("asset").map_err(store_error)?,
        quantity: row.try_get("quantity").map_err(store_error)?,
        price_usd: row.try_get("price_usd").map_err(store_error)?,
        amount_usd: row.try_get("amount_usd").map_err(store_error)?,
        fee_usd: row.try_get("fee_usd").map_err(store_error)?,
        note: row.try_get("note").map_err(store_error)?,
        reverses_seq: reverses_seq.map(from_database_seq).transpose()?,
        event_id: Some(row.try_get("event_id").map_err(store_error)?),
        occurred_at: Some(row.try_get("occurred_at").map_err(store_error)?),
        recorded_at: Some(row.try_get("recorded_at").map_err(store_error)?),
        source: Some(row.try_get("source").map_err(store_error)?),
        to_asset: row.try_get("to_asset").map_err(store_error)?,
        to_quantity: row.try_get("to_quantity").map_err(store_error)?,
    };
    let hash_version: i16 = row.try_get("hash_version").map_err(store_error)?;
    Ok(StoredEvent {
        event,
        salt: row.try_get("salt").map_err(store_error)?,
        leaf_hash: row.try_get("leaf_hash").map_err(store_error)?,
        chain_hash: row.try_get("chain_hash").map_err(store_error)?,
        hash_version: u32::try_from(hash_version).map_err(store_error)?,
    })
}

fn to_database_seq(seq: u64) -> Result<i64, AppError> {
    i64::try_from(seq).map_err(|_| AppError::Store(format!("seq {seq} di luar jangkauan BIGINT")))
}

fn from_database_seq(seq: i64) -> Result<u64, AppError> {
    u64::try_from(seq).map_err(|_| AppError::Store(format!("seq {seq} negatif di database")))
}

fn event_type_name(event_type: EventType) -> &'static str {
    match event_type {
        EventType::Buy => "BUY",
        EventType::Sell => "SELL",
        EventType::Deposit => "DEPOSIT",
        EventType::Withdraw => "WITHDRAW",
        EventType::Loss => "LOSS",
        EventType::Profit => "PROFIT",
        EventType::Reversal => "REVERSAL",
        EventType::FiatBuy => "FIAT_BUY",
        EventType::FiatSell => "FIAT_SELL",
        EventType::Airdrop => "AIRDROP",
        EventType::CoinLoss => "COIN_LOSS",
        EventType::Swap => "SWAP",
    }
}

fn parse_event_type(name: &str) -> Result<EventType, AppError> {
    match name {
        "BUY" => Ok(EventType::Buy),
        "SELL" => Ok(EventType::Sell),
        "DEPOSIT" => Ok(EventType::Deposit),
        "WITHDRAW" => Ok(EventType::Withdraw),
        "LOSS" => Ok(EventType::Loss),
        "PROFIT" => Ok(EventType::Profit),
        "REVERSAL" => Ok(EventType::Reversal),
        "FIAT_BUY" => Ok(EventType::FiatBuy),
        "FIAT_SELL" => Ok(EventType::FiatSell),
        "AIRDROP" => Ok(EventType::Airdrop),
        "COIN_LOSS" => Ok(EventType::CoinLoss),
        "SWAP" => Ok(EventType::Swap),
        unknown => Err(AppError::Store(format!(
            "tipe event tidak dikenal: {unknown}"
        ))),
    }
}

fn store_error(error: impl Display) -> AppError {
    AppError::Store(error.to_string())
}

fn connection_error(error: sqlx::Error) -> AppError {
    let reason = match &error {
        sqlx::Error::Configuration(_) => "pengaturan koneksi database tidak sah",
        sqlx::Error::PoolTimedOut => "koneksi database melewati batas waktu",
        sqlx::Error::Io(_) => "server database tidak terjangkau",
        sqlx::Error::Tls(_) => "TLS ke database gagal",
        _ => "koneksi database gagal",
    };
    match error
        .as_database_error()
        .and_then(|database| database.code())
    {
        Some(code) => AppError::Store(format!("{reason}{SQLSTATE_OPEN}{code}{SQLSTATE_CLOSE}")),
        None => store_error(reason),
    }
}

fn database_error(error: sqlx::Error) -> AppError {
    match error
        .as_database_error()
        .and_then(|database| database.code())
    {
        Some(code) => AppError::Store(format!("{error}{SQLSTATE_OPEN}{code}{SQLSTATE_CLOSE}")),
        None => store_error(error),
    }
}

pub fn sqlstate(error: &AppError) -> Option<&str> {
    let AppError::Store(message) = error else {
        return None;
    };
    message
        .strip_suffix(SQLSTATE_CLOSE)?
        .rsplit_once(SQLSTATE_OPEN)
        .map(|(_, code)| code)
        .filter(|code| {
            code.len() == SQLSTATE_CHARS && code.bytes().all(|byte| byte.is_ascii_alphanumeric())
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    const ALL_EVENT_TYPES: [EventType; 12] = [
        EventType::Buy,
        EventType::Sell,
        EventType::Deposit,
        EventType::Withdraw,
        EventType::Loss,
        EventType::Profit,
        EventType::Reversal,
        EventType::FiatBuy,
        EventType::FiatSell,
        EventType::Airdrop,
        EventType::CoinLoss,
        EventType::Swap,
    ];

    #[test]
    fn event_type_names_round_trip() {
        for event_type in ALL_EVENT_TYPES {
            let name = event_type_name(event_type);
            assert_eq!(parse_event_type(name).unwrap(), event_type);
        }
        assert!(parse_event_type("BURN").is_err());
    }

    #[test]
    fn sqlstate_is_read_only_from_the_trailing_marker() {
        let tagged = AppError::Store("ditolak [SQLSTATE 23505]".to_string());
        assert_eq!(sqlstate(&tagged), Some("23505"));
        for message in [
            "ditolak",
            "ditolak [SQLSTATE 2350]",
            "ditolak [SQLSTATE 23505] lagi",
            "ditolak [SQLSTATE 23-05]",
        ] {
            assert_eq!(sqlstate(&AppError::Store(message.to_string())), None);
        }
        assert_eq!(
            sqlstate(&AppError::InvalidSettings("[SQLSTATE 23505]".to_string())),
            None
        );
    }
}
