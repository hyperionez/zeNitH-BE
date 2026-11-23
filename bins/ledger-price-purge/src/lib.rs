use std::str::FromStr;

use chrono::{DateTime, Utc};
use ledger_app::{
    day_start, validate_asset_symbol, HourRange, BACKFILL_DAYS, MAX_GAP_RANGES_PER_REFRESH,
};
use sqlx::postgres::{PgConnectOptions, PgPool};

pub const USAGE: &str =
    "pemakaian: ledger-price-purge --asset SIMBOL --from <RFC3339> --to <RFC3339> [--yes]";
pub const DATABASE_FAILED: &str = "operasi database gagal";

const COUNT_CLOSES_IN: &str = "SELECT count(*) FROM prices_1h \
     WHERE asset = $1 AND hour_start >= $2 AND hour_start < $3";

const DELETE_CLOSES_IN: &str =
    "DELETE FROM prices_1h WHERE asset = $1 AND hour_start >= $2 AND hour_start < $3";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PurgeArgs {
    pub asset: String,
    pub range: HourRange,
    pub confirmed: bool,
}

fn parse_hour(text: &str, flag: &str) -> Result<DateTime<Utc>, String> {
    DateTime::parse_from_rfc3339(text)
        .map(|timestamp| timestamp.with_timezone(&Utc))
        .map_err(|_| format!("{flag} harus waktu RFC3339"))
}

pub fn parse_args(args: &[String]) -> Result<PurgeArgs, String> {
    let mut asset = None;
    let mut from = None;
    let mut to = None;
    let mut confirmed = false;
    let mut remaining = args.iter();
    while let Some(arg) = remaining.next() {
        match arg.as_str() {
            "--asset" if asset.is_none() => {
                asset = Some(remaining.next().ok_or(USAGE)?.clone());
            }
            "--from" if from.is_none() => {
                from = Some(parse_hour(remaining.next().ok_or(USAGE)?, "--from")?);
            }
            "--to" if to.is_none() => {
                to = Some(parse_hour(remaining.next().ok_or(USAGE)?, "--to")?);
            }
            "--yes" if !confirmed => confirmed = true,
            _ => return Err(USAGE.to_string()),
        }
    }
    let asset = asset.ok_or(USAGE)?;
    validate_asset_symbol(&asset).map_err(|error| error.to_string())?;
    let (from, to) = (from.ok_or(USAGE)?, to.ok_or(USAGE)?);
    let is_midnight = |timestamp: DateTime<Utc>| timestamp == day_start(timestamp.date_naive());
    if !is_midnight(from) || !is_midnight(to) {
        return Err("--from dan --to harus tepat pukul 00:00:00 UTC".to_string());
    }
    let range = HourRange::new(from, to).map_err(|error| error.to_string())?;
    Ok(PurgeArgs {
        asset,
        range,
        confirmed,
    })
}

pub fn database_failure(context: &str, error: &sqlx::Error) -> String {
    match error
        .as_database_error()
        .and_then(|database| database.code())
    {
        Some(code) => format!("{context}: {DATABASE_FAILED} (SQLSTATE {code})"),
        None => format!("{context}: {DATABASE_FAILED}"),
    }
}

fn row_count(count: i64) -> Result<u64, String> {
    u64::try_from(count).map_err(|_| format!("jumlah baris: {DATABASE_FAILED}"))
}

pub async fn count_closes_in(pool: &PgPool, asset: &str, range: HourRange) -> Result<u64, String> {
    let count: i64 = sqlx::query_scalar(COUNT_CLOSES_IN)
        .bind(asset)
        .bind(range.start())
        .bind(range.end())
        .fetch_one(pool)
        .await
        .map_err(|error| database_failure("menghitung harga", &error))?;
    row_count(count)
}

pub async fn delete_closes_in(pool: &PgPool, asset: &str, range: HourRange) -> Result<u64, String> {
    let mut transaction = pool
        .begin()
        .await
        .map_err(|error| database_failure("memulai transaksi", &error))?;
    let deleted = sqlx::query(DELETE_CLOSES_IN)
        .bind(asset)
        .bind(range.start())
        .bind(range.end())
        .execute(&mut *transaction)
        .await
        .map_err(|error| database_failure("menghapus harga", &error))?
        .rows_affected();
    transaction
        .commit()
        .await
        .map_err(|error| database_failure("menyimpan transaksi", &error))?;
    Ok(deleted)
}

pub async fn purge_with(pool: &PgPool, args: &PurgeArgs) -> Result<String, String> {
    let range = args.range;
    let header = format!(
        "aset: {}\nrentang: {} sampai sebelum {}\n",
        args.asset,
        range.start().to_rfc3339(),
        range.end().to_rfc3339()
    );
    if args.confirmed {
        let deleted = delete_closes_in(pool, &args.asset, range).await?;
        Ok(format!(
            "penghapusan harga selesai\n{header}baris prices_1h dihapus: {deleted}\n\
             refresh berikutnya mengisi ulang hari yang dihapus hanya bila masih dalam \
             {BACKFILL_DAYS} hari terakhir dan sesudah hari pertama yang masih tersimpan, \
             maksimal {MAX_GAP_RANGES_PER_REFRESH} rentang per refresh, \
             atau lewat refresh ekor bila penghapusan mencapai data terbaru\n"
        ))
    } else {
        let count = count_closes_in(pool, &args.asset, range).await?;
        Ok(format!(
            "pratinjau, belum ada yang dihapus\n{header}baris prices_1h: {count}\n\
             jalankan ulang dengan --yes untuk menghapus\n"
        ))
    }
}

pub async fn purge(database_url: &str, args: &PurgeArgs) -> Result<String, String> {
    let options = PgConnectOptions::from_str(database_url)
        .map_err(|_| "DATABASE_URL tidak sah".to_string())?;
    let pool = PgPool::connect_with(options)
        .await
        .map_err(|error| database_failure("koneksi ke DATABASE_URL", &error))?;
    let outcome = purge_with(&pool, args).await;
    pool.close().await;
    outcome
}
