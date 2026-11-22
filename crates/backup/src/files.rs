use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Read, Write};
use std::path::{Path, PathBuf};

use chrono::{DateTime, Duration, NaiveDateTime, Utc};

use crate::{BackupError, MAX_BACKUP_BYTES};

pub const BACKUP_FILE_PREFIX: &str = "zenith-backup-";
pub const BACKUP_FILE_SUFFIX: &str = ".zbk";
pub const KEEP_BACKUPS: usize = 30;
pub const BACKUP_MAX_AGE_HOURS: i64 = 24;
pub const FUTURE_TOLERANCE_MINUTES: i64 = 5;
pub const ORPHAN_TEMP_MAX_AGE_HOURS: i64 = 1;

const TEMP_PREFIX: &str = ".";
const TEMP_SUFFIX: &str = ".tmp";
const TEMP_RANDOM_HEX_CHARS: usize = 16;

const NAME_TIMESTAMP_FORMAT: &str = "%Y%m%dT%H%M%SZ";
const NAME_TIMESTAMP_PATTERN: &[u8; 16] = b"ddddddddTddddddZ";

fn io_error(context: &str, path: &Path, error: impl std::fmt::Display) -> BackupError {
    BackupError::Io(format!("{context} {}: {error}", path.display()))
}

pub fn backup_file_name(now: DateTime<Utc>) -> String {
    format!(
        "{BACKUP_FILE_PREFIX}{}{BACKUP_FILE_SUFFIX}",
        now.format(NAME_TIMESTAMP_FORMAT)
    )
}

pub fn parse_backup_file_name(name: &str) -> Option<DateTime<Utc>> {
    let timestamp = name
        .strip_prefix(BACKUP_FILE_PREFIX)?
        .strip_suffix(BACKUP_FILE_SUFFIX)?;
    let shaped = timestamp.len() == NAME_TIMESTAMP_PATTERN.len()
        && timestamp
            .bytes()
            .zip(NAME_TIMESTAMP_PATTERN.iter().copied())
            .all(|(byte, expected)| match expected {
                b'd' => byte.is_ascii_digit(),
                literal => byte == literal,
            });
    if !shaped {
        return None;
    }
    NaiveDateTime::parse_from_str(timestamp, NAME_TIMESTAMP_FORMAT)
        .ok()
        .map(|naive| naive.and_utc())
}

fn require_dir(dir: &Path) -> Result<(), BackupError> {
    let metadata = fs::metadata(dir).map_err(|error| io_error("folder backup", dir, error))?;
    if !metadata.is_dir() {
        return Err(BackupError::Io(format!("{} bukan folder", dir.display())));
    }
    Ok(())
}

fn temp_suffix() -> Result<String, BackupError> {
    let mut random = [0u8; 8];
    getrandom::fill(&mut random).map_err(|error| BackupError::Randomness(error.to_string()))?;
    Ok(random.iter().map(|byte| format!("{byte:02x}")).collect())
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PruneSummary {
    pub deleted: Vec<PathBuf>,
    pub future_dated: Vec<PathBuf>,
    pub orphan_temps_deleted: Vec<PathBuf>,
}

fn is_orphan_temp_name(name: &str) -> bool {
    name.strip_prefix(TEMP_PREFIX)
        .and_then(|rest| rest.strip_suffix(TEMP_SUFFIX))
        .and_then(|rest| rest.rsplit_once('.'))
        .is_some_and(|(backup_name, random)| {
            random.len() == TEMP_RANDOM_HEX_CHARS
                && random
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
                && parse_backup_file_name(backup_name).is_some()
        })
}

fn write_synced(path: &Path, bytes: &[u8]) -> Result<(), BackupError> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut file = options
        .open(path)
        .map_err(|error| io_error("membuat", path, error))?;
    file.write_all(bytes)
        .and_then(|()| file.sync_all())
        .map_err(|error| io_error("menulis", path, error))
}

fn publish_without_overwrite(temp_path: &Path, target: &Path) -> Result<(), BackupError> {
    match fs::hard_link(temp_path, target) {
        Ok(()) => {
            fs::remove_file(temp_path).map_err(|error| io_error("menghapus", temp_path, error))
        }
        Err(error) if error.kind() == ErrorKind::AlreadyExists => {
            Err(io_error("sudah ada", target, error))
        }
        Err(_) => match fs::symlink_metadata(target) {
            Err(error) if error.kind() == ErrorKind::NotFound => fs::rename(temp_path, target)
                .map_err(|error| io_error("memindahkan ke", target, error)),
            Ok(_) => Err(BackupError::Io(format!("{} sudah ada", target.display()))),
            Err(error) => Err(io_error("memeriksa", target, error)),
        },
    }
}

pub fn write_backup(dir: &Path, bytes: &[u8], now: DateTime<Utc>) -> Result<PathBuf, BackupError> {
    require_dir(dir)?;
    let name = backup_file_name(now);
    let target = dir.join(&name);
    let temp_path = dir.join(format!(
        "{TEMP_PREFIX}{name}.{}{TEMP_SUFFIX}",
        temp_suffix()?
    ));
    let outcome = write_synced(&temp_path, bytes)
        .and_then(|()| publish_without_overwrite(&temp_path, &target));
    if outcome.is_err() && fs::symlink_metadata(&temp_path).is_ok() {
        let _ = fs::remove_file(&temp_path);
    }
    outcome.map(|()| target)
}

fn owned_backups(dir: &Path) -> Result<Vec<(DateTime<Utc>, PathBuf)>, BackupError> {
    require_dir(dir)?;
    let entries = fs::read_dir(dir).map_err(|error| io_error("membaca", dir, error))?;
    let mut backups = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|error| io_error("membaca", dir, error))?;
        let Some(created_at) = entry.file_name().to_str().and_then(parse_backup_file_name) else {
            continue;
        };
        let is_regular_file = entry
            .file_type()
            .map_err(|error| io_error("memeriksa", &entry.path(), error))?
            .is_file();
        if is_regular_file {
            backups.push((created_at, entry.path()));
        }
    }
    backups.sort_by_key(|(created_at, _)| std::cmp::Reverse(*created_at));
    Ok(backups)
}

pub fn newest_backup_time(dir: &Path) -> Result<Option<DateTime<Utc>>, BackupError> {
    Ok(owned_backups(dir)?
        .first()
        .map(|(created_at, _)| *created_at))
}

pub fn is_backup_due(dir: &Path, now: DateTime<Utc>) -> Result<bool, BackupError> {
    let fresh_since = now - Duration::hours(BACKUP_MAX_AGE_HOURS);
    Ok(newest_backup_time(dir)?.is_none_or(|newest| newest < fresh_since || newest > now))
}

fn orphan_temps(dir: &Path, now: DateTime<Utc>) -> Result<Vec<PathBuf>, BackupError> {
    let stale_before = now - Duration::hours(ORPHAN_TEMP_MAX_AGE_HOURS);
    let entries = fs::read_dir(dir).map_err(|error| io_error("membaca", dir, error))?;
    let mut stale = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|error| io_error("membaca", dir, error))?;
        if !entry.file_name().to_str().is_some_and(is_orphan_temp_name) {
            continue;
        }
        let path = entry.path();
        let metadata =
            fs::symlink_metadata(&path).map_err(|error| io_error("memeriksa", &path, error))?;
        let modified = metadata
            .modified()
            .map_err(|error| io_error("memeriksa", &path, error))?;
        if metadata.file_type().is_file() && DateTime::<Utc>::from(modified) < stale_before {
            stale.push(path);
        }
    }
    stale.sort();
    Ok(stale)
}

fn remove_all(paths: Vec<PathBuf>) -> Result<Vec<PathBuf>, BackupError> {
    for path in &paths {
        fs::remove_file(path).map_err(|error| io_error("menghapus", path, error))?;
    }
    Ok(paths)
}

pub fn prune_backups(
    dir: &Path,
    keep: usize,
    keep_path: &Path,
    now: DateTime<Utc>,
) -> Result<PruneSummary, BackupError> {
    let latest_allowed = now + Duration::minutes(FUTURE_TOLERANCE_MINUTES);
    let (future_dated, current): (Vec<_>, Vec<_>) = owned_backups(dir)?
        .into_iter()
        .partition(|(created_at, _)| *created_at > latest_allowed);
    let excess = current
        .into_iter()
        .skip(keep)
        .map(|(_, path)| path)
        .filter(|path| path.file_name() != keep_path.file_name())
        .collect();
    let orphans = orphan_temps(dir, now)?;
    Ok(PruneSummary {
        deleted: remove_all(excess)?,
        future_dated: future_dated.into_iter().map(|(_, path)| path).collect(),
        orphan_temps_deleted: remove_all(orphans)?,
    })
}

pub fn read_backup_file(path: &Path) -> Result<Vec<u8>, BackupError> {
    let file = File::open(path).map_err(|error| io_error("membuka", path, error))?;
    let metadata = file
        .metadata()
        .map_err(|error| io_error("memeriksa", path, error))?;
    if !metadata.is_file() {
        return Err(BackupError::Io(format!("{} bukan file", path.display())));
    }
    if metadata.len() > u64::try_from(MAX_BACKUP_BYTES).unwrap_or(u64::MAX) {
        return Err(BackupError::TooLarge);
    }
    let mut bytes = Vec::new();
    file.take(u64::try_from(MAX_BACKUP_BYTES).unwrap_or(u64::MAX) + 1)
        .read_to_end(&mut bytes)
        .map_err(|error| io_error("membaca", path, error))?;
    if bytes.len() > MAX_BACKUP_BYTES {
        return Err(BackupError::TooLarge);
    }
    Ok(bytes)
}
