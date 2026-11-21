use std::fmt::Display;

use ledger_app::{
    AppError, EventFilter, EventPage, EventView, LedgerReader, LedgerStore, PageRequest,
    StoredEvent,
};
use ledger_core::{Event, EventType};
use ledger_hash::HASH_VERSION;
use sqlx::migrate::Migrator;
use sqlx::postgres::{PgPool, PgRow};
use sqlx::{PgConnection, Row};

static MIGRATOR: Migrator = sqlx::migrate!();

const SELECT_APPLIED_MIGRATIONS: &str =
    "SELECT version, checksum FROM _sqlx_migrations WHERE success ORDER BY version";

const LEDGER_LOCK_CLASS: i32 = i32::from_be_bytes(*b"ldgr");
const LEDGER_STREAM_LOCK: i32 = i32::from_be_bytes(*b"evts");

macro_rules! select_event_views {
    () => {
        "SELECT e.seq, e.event_id, e.type::text AS event_type, e.occurred_at, e.recorded_at, \
         e.asset, e.quantity, e.price_usd, e.amount_usd, e.fee_usd, e.source, e.note, \
         e.reverses_seq, e.salt, e.leaf_hash, e.chain_hash, r.seq AS reversed_by \
         FROM events e LEFT JOIN events r ON r.reverses_seq = e.seq "
    };
}

macro_rules! event_filter {
    () => {
        "WHERE (cardinality($1::text[]) = 0 OR e.type::text = ANY($1::text[])) \
         AND ($2::text IS NULL OR lower(e.asset) = lower($2::text)) \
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
     salt, leaf_hash, chain_hash FROM events ORDER BY seq";

const INSERT_EVENT: &str = "INSERT INTO events (seq, event_id, type, occurred_at, recorded_at, \
     asset, quantity, price_usd, amount_usd, fee_usd, source, note, reverses_seq, \
     hash_version, salt, leaf_hash, chain_hash) \
     VALUES ($1, $2, $3::text::event_type, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)";

#[derive(Debug, Clone)]
pub struct PostgresLedgerStore {
    pool: PgPool,
}

impl PostgresLedgerStore {
    pub async fn connect(database_url: &str) -> Result<Self, AppError> {
        let pool = PgPool::connect(database_url).await.map_err(store_error)?;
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

    async fn append_with<F>(&self, build_next: F) -> Result<StoredEvent, AppError>
    where
        F: FnOnce(&[StoredEvent]) -> Result<StoredEvent, AppError> + Send,
    {
        let mut transaction = self.pool.begin().await.map_err(store_error)?;
        sqlx::query("SELECT pg_advisory_xact_lock($1, $2)")
            .bind(LEDGER_LOCK_CLASS)
            .bind(LEDGER_STREAM_LOCK)
            .execute(&mut *transaction)
            .await
            .map_err(store_error)?;
        let stored_events = load_events(&mut transaction).await?;
        let next = build_next(&stored_events)?;
        insert_event(&mut transaction, &next).await?;
        transaction.commit().await.map_err(store_error)?;
        Ok(next)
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
    let hash_version = i16::try_from(HASH_VERSION).map_err(store_error)?;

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
        .execute(&mut *connection)
        .await
        .map_err(store_error)?;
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
    };
    Ok(StoredEvent {
        event,
        salt: row.try_get("salt").map_err(store_error)?,
        leaf_hash: row.try_get("leaf_hash").map_err(store_error)?,
        chain_hash: row.try_get("chain_hash").map_err(store_error)?,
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
        unknown => Err(AppError::Store(format!(
            "tipe event tidak dikenal: {unknown}"
        ))),
    }
}

fn store_error(error: impl Display) -> AppError {
    AppError::Store(error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    const ALL_EVENT_TYPES: [EventType; 11] = [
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
    ];

    #[test]
    fn event_type_names_round_trip() {
        for event_type in ALL_EVENT_TYPES {
            let name = event_type_name(event_type);
            assert_eq!(parse_event_type(name).unwrap(), event_type);
        }
        assert!(parse_event_type("BURN").is_err());
    }
}
