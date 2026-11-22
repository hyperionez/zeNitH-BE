use std::path::PathBuf;
use std::str::FromStr;

use adapter_postgres::{sqlstate, PostgresLedgerStore};
use backup::{verify_exported_events, BackupPayload};
use chrono::{DateTime, Utc};
use ledger_app::{AppError, LedgerExport, SettingsStore};
use sqlx::postgres::{PgConnectOptions, PgPool};
use sqlx::AssertSqlSafe;

pub const TARGET_PREFIX: &str = "ledger_restore_";
pub const MAX_TARGET_SUFFIX_CHARS: usize = 40;
pub const USAGE: &str =
    "pemakaian: ledger-restore <file-backup> [--target-db ledger_restore_<akhiran>]";
pub const DATABASE_FAILED: &str = "operasi database gagal";
pub const TARGET_EXISTS: &str = "sudah ada, restore dibatalkan";
pub const TARGET_DROPPED: &str = "sudah dihapus";
pub const SAME_AS_SOURCE: &str = "sama dengan database sumber di DATABASE_URL";
pub const INVALID_BACKUP_SETTINGS: &str = "pengaturan di backup tidak sah";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoreArgs {
    pub backup_path: PathBuf,
    pub target: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoreReport {
    pub target: String,
    pub event_count: u64,
    pub head: Option<(u64, [u8; 32])>,
}

pub fn validate_target_name(name: &str) -> Result<(), String> {
    let suffix_ok = name.strip_prefix(TARGET_PREFIX).is_some_and(|suffix| {
        (1..=MAX_TARGET_SUFFIX_CHARS).contains(&suffix.len())
            && suffix
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
    });
    if suffix_ok {
        Ok(())
    } else {
        Err(format!(
            "nama database tujuan harus {TARGET_PREFIX} diikuti 1-{MAX_TARGET_SUFFIX_CHARS} huruf kecil, angka, atau _"
        ))
    }
}

pub fn default_target_name(now: DateTime<Utc>) -> String {
    format!("{TARGET_PREFIX}{}", now.format("%Y%m%d_%H%M%S"))
}

pub fn parse_args(args: &[String], now: DateTime<Utc>) -> Result<RestoreArgs, String> {
    let mut backup_path = None;
    let mut target = None;
    let mut remaining = args.iter();
    while let Some(arg) = remaining.next() {
        match arg.as_str() {
            "--target-db" if target.is_none() => {
                target = Some(remaining.next().ok_or(USAGE)?.clone());
            }
            flag if flag.starts_with("--") => return Err(USAGE.to_string()),
            path if backup_path.is_none() => backup_path = Some(PathBuf::from(path)),
            _ => return Err(USAGE.to_string()),
        }
    }
    let target = target.unwrap_or_else(|| default_target_name(now));
    validate_target_name(&target)?;
    Ok(RestoreArgs {
        backup_path: backup_path.ok_or(USAGE)?,
        target,
    })
}

pub fn check_target(database_url: &str, target: &str) -> Result<PgConnectOptions, String> {
    validate_target_name(target)?;
    let options = PgConnectOptions::from_str(database_url)
        .map_err(|_| "DATABASE_URL tidak sah".to_string())?;
    let source = options
        .get_database()
        .unwrap_or_else(|| options.get_username());
    if source == target {
        return Err(format!("database tujuan {target} {SAME_AS_SOURCE}"));
    }
    Ok(options)
}

pub async fn restore(
    database_url: &str,
    target: &str,
    payload: &BackupPayload,
) -> Result<RestoreReport, String> {
    let options = check_target(database_url, target)?;
    let admin = PgPool::connect_with(options.clone())
        .await
        .map_err(|error| sqlx_failure("koneksi ke DATABASE_URL", &error))?;
    let outcome = create_and_fill(&admin, options.database(target), target, payload).await;
    admin.close().await;
    outcome
}

async fn create_and_fill(
    admin: &PgPool,
    target_options: PgConnectOptions,
    target: &str,
    payload: &BackupPayload,
) -> Result<RestoreReport, String> {
    let exists: bool =
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)")
            .bind(target)
            .fetch_one(admin)
            .await
            .map_err(|error| sqlx_failure("memeriksa database tujuan", &error))?;
    if exists {
        return Err(format!("database {target} {TARGET_EXISTS}"));
    }
    sqlx::query(AssertSqlSafe(format!("CREATE DATABASE \"{target}\"")))
        .execute(admin)
        .await
        .map_err(|error| sqlx_failure(&format!("CREATE DATABASE {target}"), &error))?;

    let filled = fill(target_options, target, payload).await;
    let Err(error) = filled else {
        return filled;
    };
    match sqlx::query(AssertSqlSafe(format!(
        "DROP DATABASE \"{target}\" WITH (FORCE)"
    )))
    .execute(admin)
    .await
    {
        Ok(_) => Err(format!("{error}; database {target} {TARGET_DROPPED}")),
        Err(drop_error) => Err(format!(
            "{error}; GAGAL menghapus database {target}, hapus manual: {}",
            sqlx_failure("DROP DATABASE", &drop_error)
        )),
    }
}

async fn fill(
    target_options: PgConnectOptions,
    target: &str,
    payload: &BackupPayload,
) -> Result<RestoreReport, String> {
    let pool = PgPool::connect_with(target_options)
        .await
        .map_err(|error| sqlx_failure(&format!("koneksi ke {target}"), &error))?;
    let outcome = fill_with(
        PostgresLedgerStore::from_pool(pool.clone()),
        target,
        payload,
    )
    .await;
    pool.close().await;
    outcome
}

pub fn database_failure(context: &str, sqlstate: Option<&str>) -> String {
    match sqlstate {
        Some(code) => format!("{context}: {DATABASE_FAILED} (SQLSTATE {code})"),
        None => format!("{context}: {DATABASE_FAILED}"),
    }
}

pub fn sqlx_failure(context: &str, error: &sqlx::Error) -> String {
    database_failure(
        context,
        error
            .as_database_error()
            .and_then(|database| database.code())
            .as_deref(),
    )
}

pub fn quiet(error: AppError) -> String {
    match error {
        AppError::InvalidSettings(_) => INVALID_BACKUP_SETTINGS.to_string(),
        AppError::Store(_) => database_failure("penyimpanan", sqlstate(&error)),
        other => other.to_string(),
    }
}

async fn fill_with(
    store: PostgresLedgerStore,
    target: &str,
    payload: &BackupPayload,
) -> Result<RestoreReport, String> {
    let expected_events = payload.exported_events();
    let expected_settings = payload.settings();
    store.migrate().await.map_err(quiet)?;
    store
        .restore_ledger(&expected_events, &expected_settings)
        .await
        .map_err(quiet)?;

    let restored_events = store.export_events().await.map_err(quiet)?;
    let head = verify_exported_events(&restored_events).map_err(|error| error.to_string())?;
    if restored_events != expected_events {
        return Err("event hasil restore berbeda dengan isi backup".to_string());
    }
    let event_count = u64::try_from(restored_events.len()).map_err(|error| error.to_string())?;
    if event_count != payload.event_count || head != payload.head() {
        return Err("jumlah event atau head hasil restore tidak cocok dengan backup".to_string());
    }
    if store.load_settings().await.map_err(quiet)? != expected_settings {
        return Err("pengaturan hasil restore berbeda dengan backup".to_string());
    }
    Ok(RestoreReport {
        target: target.to_string(),
        event_count,
        head,
    })
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

pub fn render_report(report: &RestoreReport) -> String {
    let (head_seq, head_hash) = report.head.map_or_else(
        || ("-".to_string(), "-".to_string()),
        |(seq, hash)| (seq.to_string(), hex(&hash)),
    );
    let target = &report.target;
    format!(
        "restore selesai\n\
         database tujuan: {target}\n\
         jumlah event: {}\n\
         head seq: {head_seq}\n\
         head hash: {head_hash}\n\
         verifikasi: OK\n\
         langkah berikutnya:\n\
         1. arahkan DATABASE_URL aplikasi ke {target}, atau ganti nama manual dengan ALTER DATABASE \"{target}\" RENAME TO ... saat aplikasi tertutup\n\
         2. jalankan ulang infra/roles.sql bila role runtime belum ada, lalu infra/grants.sql terhadap {target}\n\
         3. database aktif tidak disentuh; hapus {target} bila tidak dipakai\n",
        report.event_count
    )
}
