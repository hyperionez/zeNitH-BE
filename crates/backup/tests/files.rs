use std::fs;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use backup::files::{
    backup_file_name, is_backup_due, newest_backup_time, parse_backup_file_name, prune_backups,
    read_backup_file, write_backup, PruneSummary, KEEP_BACKUPS,
};
use backup::{BackupError, MAX_BACKUP_BYTES};
use chrono::{DateTime, Duration, TimeZone, Utc};
use tempfile::TempDir;

fn moment(day: u32, hour: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 1, day, hour, 4, 5)
        .single()
        .unwrap_or_else(|| panic!("waktu tidak sah"))
        + Duration::milliseconds(678)
}

fn file_names(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(dir)
        .unwrap_or_else(|error| panic!("{error}"))
        .map(|entry| {
            entry
                .unwrap_or_else(|error| panic!("{error}"))
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .collect();
    names.sort();
    names
}

fn touch(dir: &Path, name: &str) {
    fs::write(dir.join(name), b"x").unwrap_or_else(|error| panic!("{error}"));
}

fn set_modified(path: &Path, time: SystemTime) {
    fs::OpenOptions::new()
        .write(true)
        .open(path)
        .and_then(|file| file.set_modified(time))
        .unwrap_or_else(|error| panic!("{error}"));
}

fn no_keep() -> &'static Path {
    Path::new("tidak-ada.zbk")
}

fn prune(dir: &Path, keep: usize) -> PruneSummary {
    prune_backups(dir, keep, no_keep(), Utc::now()).unwrap_or_else(|error| panic!("{error}"))
}

fn backups_at(dir: &Path, start: DateTime<Utc>, count: i64) -> Vec<PathBuf> {
    (0..count)
        .map(|offset| {
            let path = dir.join(backup_file_name(start + Duration::hours(offset)));
            fs::write(&path, b"x").unwrap_or_else(|error| panic!("{error}"));
            path
        })
        .collect()
}

#[test]
fn file_name_uses_utc_seconds() {
    assert_eq!(
        backup_file_name(moment(2, 3)),
        "zenith-backup-20260102T030405Z.zbk"
    );
    assert_eq!(
        parse_backup_file_name("zenith-backup-20260102T030405Z.zbk"),
        Some(Utc.with_ymd_and_hms(2026, 1, 2, 3, 4, 5).unwrap())
    );
}

#[test]
fn lookalike_names_are_not_ours() {
    for name in [
        "zenith-backup-20260102T030405Z.zbk.tmp",
        ".zenith-backup-20260102T030405Z.zbk",
        "zenith-backup-20260102T030405Z.ZBK",
        "Zenith-backup-20260102T030405Z.zbk",
        "zenith-backup-20260102T030405.zbk",
        "zenith-backup-20260102t030405Z.zbk",
        "zenith-backup-2026010T0304051Z.zbk",
        "zenith-backup-20261302T030405Z.zbk",
        "zenith-backup-20260230T030405Z.zbk",
        "zenith-backup-20260102T250405Z.zbk",
        "zenith-backup-+0260102T030405Z.zbk",
        "zenith-backup-20260102T030405Z.zbk ",
        "zenith-backup-٢0260102T030405Z.zbk",
        "zenith-backup-20260102T030405Z.zbkzenith-backup-20260102T030405Z.zbk",
        "zenith-backup-.zbk",
        "",
    ] {
        assert_eq!(parse_backup_file_name(name), None, "{name:?}");
    }
}

#[test]
fn write_creates_the_named_file_and_leaves_no_temp_files() {
    let dir = TempDir::new().unwrap();
    let path = write_backup(dir.path(), b"isi backup", moment(2, 3)).unwrap();
    assert_eq!(path, dir.path().join("zenith-backup-20260102T030405Z.zbk"));
    assert_eq!(fs::read(&path).unwrap(), b"isi backup");
    assert_eq!(
        file_names(dir.path()),
        vec!["zenith-backup-20260102T030405Z.zbk"]
    );
}

#[test]
fn write_never_overwrites_an_existing_file() {
    let dir = TempDir::new().unwrap();
    write_backup(dir.path(), b"pertama", moment(2, 3)).unwrap();
    let error = write_backup(dir.path(), b"kedua", moment(2, 3)).unwrap_err();
    assert!(matches!(error, BackupError::Io(_)), "{error:?}");
    let path = dir.path().join(backup_file_name(moment(2, 3)));
    assert_eq!(fs::read(path).unwrap(), b"pertama");
    assert_eq!(file_names(dir.path()).len(), 1);
}

#[test]
fn write_refuses_a_missing_dir_or_a_file() {
    let dir = TempDir::new().unwrap();
    let missing = dir.path().join("tidak-ada");
    assert!(matches!(
        write_backup(&missing, b"x", moment(2, 3)).unwrap_err(),
        BackupError::Io(_)
    ));
    assert!(!missing.exists());
    touch(dir.path(), "berkas");
    assert!(matches!(
        write_backup(&dir.path().join("berkas"), b"x", moment(2, 3)).unwrap_err(),
        BackupError::Io(_)
    ));
}

#[cfg(unix)]
fn create_symlink(target: &Path, link: &Path) -> std::io::Result<()> {
    std::os::unix::fs::symlink(target, link)
}

#[cfg(windows)]
fn create_symlink(target: &Path, link: &Path) -> std::io::Result<()> {
    std::os::windows::fs::symlink_file(target, link)
}

fn try_symlink_file(target: &Path, link: &Path) -> bool {
    let Err(error) = create_symlink(target, link) else {
        return true;
    };
    let required = std::env::var_os("CI").is_some()
        || std::env::var("REQUIRE_DB").is_ok_and(|value| value == "1");
    assert!(
        !required,
        "symlink wajib bisa dibuat saat CI atau REQUIRE_DB=1: {error}"
    );
    eprintln!("PERINGATAN: symlink tidak diizinkan OS ({error}), test symlink DILEWATI");
    false
}

#[cfg(unix)]
#[test]
fn published_backup_is_private_to_the_owner() {
    use std::os::unix::fs::PermissionsExt;
    let dir = TempDir::new().unwrap();
    let path = write_backup(dir.path(), b"isi backup", moment(2, 3)).unwrap();
    let mode = fs::metadata(&path).unwrap().permissions().mode();
    assert_eq!(mode & 0o077, 0, "mode {mode:o}");
}

#[test]
fn write_does_not_follow_a_symlink_at_the_target() {
    let dir = TempDir::new().unwrap();
    let outside = TempDir::new().unwrap();
    let victim = outside.path().join("korban.txt");
    fs::write(&victim, b"jangan diubah").unwrap();
    let link = dir.path().join(backup_file_name(moment(2, 3)));
    if !try_symlink_file(&victim, &link) {
        return;
    }
    assert!(write_backup(dir.path(), b"isi backup", moment(2, 3)).is_err());
    assert_eq!(fs::read(&victim).unwrap(), b"jangan diubah");
    assert!(fs::symlink_metadata(&link)
        .unwrap()
        .file_type()
        .is_symlink());
    assert_eq!(file_names(dir.path()).len(), 1);
}

#[test]
fn newest_backup_time_reads_names_only() {
    let dir = TempDir::new().unwrap();
    assert_eq!(newest_backup_time(dir.path()).unwrap(), None);
    touch(dir.path(), "zenith-backup-20260105T000000Z.zbk.tmp");
    touch(dir.path(), "zenith-backup-20991231T235959Z.ZBK");
    fs::create_dir(dir.path().join("zenith-backup-20991230T235959Z.zbk")).unwrap();
    assert_eq!(newest_backup_time(dir.path()).unwrap(), None);
    touch(dir.path(), "zenith-backup-20260103T000000Z.zbk");
    touch(dir.path(), "zenith-backup-20260101T120000Z.zbk");
    assert_eq!(
        newest_backup_time(dir.path()).unwrap(),
        Some(Utc.with_ymd_and_hms(2026, 1, 3, 0, 0, 0).unwrap())
    );
}

#[test]
fn backup_is_due_after_more_than_a_day() {
    let dir = TempDir::new().unwrap();
    let now = Utc.with_ymd_and_hms(2026, 1, 3, 0, 0, 0).unwrap();
    assert!(is_backup_due(dir.path(), now).unwrap());
    touch(dir.path(), "zenith-backup-20260102T000000Z.zbk");
    assert!(!is_backup_due(dir.path(), now).unwrap());
    assert!(!is_backup_due(dir.path(), now - Duration::hours(1)).unwrap());
    assert!(is_backup_due(dir.path(), now + Duration::seconds(1)).unwrap());
    assert!(is_backup_due(dir.path(), now - Duration::days(1) - Duration::seconds(1)).unwrap());
}

#[test]
fn backup_exactly_24_hours_old_is_not_due() {
    let dir = TempDir::new().unwrap();
    let written_at = Utc.with_ymd_and_hms(2026, 1, 2, 0, 0, 0).unwrap();
    touch(dir.path(), &backup_file_name(written_at));
    assert!(!is_backup_due(dir.path(), written_at + Duration::hours(24)).unwrap());
    assert!(is_backup_due(
        dir.path(),
        written_at + Duration::hours(24) + Duration::seconds(1)
    )
    .unwrap());
}

#[test]
fn a_future_dated_backup_does_not_postpone_forever() {
    let dir = TempDir::new().unwrap();
    touch(dir.path(), "zenith-backup-20991231T000000Z.zbk");
    assert!(is_backup_due(
        dir.path(),
        Utc.with_ymd_and_hms(2026, 1, 3, 0, 0, 0).unwrap()
    )
    .unwrap());
}

#[test]
fn due_check_on_a_missing_dir_is_an_error() {
    let dir = TempDir::new().unwrap();
    assert!(is_backup_due(&dir.path().join("hilang"), moment(2, 3)).is_err());
}

#[test]
fn prune_keeps_the_newest_by_name_time_and_ignores_foreign_files() {
    let dir = TempDir::new().unwrap();
    let start = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
    let mut expected_kept = Vec::new();
    for offset in 0..35 {
        let name = backup_file_name(start + Duration::hours(offset));
        let path = dir.path().join(&name);
        fs::write(&path, b"x").unwrap();
        let file = fs::OpenOptions::new().write(true).open(&path).unwrap();
        file.set_modified(
            std::time::SystemTime::UNIX_EPOCH
                + std::time::Duration::from_secs(u64::try_from(1_000_000 - offset).unwrap()),
        )
        .unwrap();
        if offset >= 5 {
            expected_kept.push(name);
        }
    }
    let foreign = [
        "catatan.txt",
        "zenith-backup-20200101T000000Z.zbk.tmp",
        "zenith-backup-20200101T000000Z.ZBK",
        ".zenith-backup-20200101T000000Z.zbk.0011223344556677.tmp",
        "zenith-backup-20201301T000000Z.zbk",
    ];
    for name in foreign {
        touch(dir.path(), name);
    }
    fs::create_dir(dir.path().join("zenith-backup-20000101T000000Z.zbk")).unwrap();

    let deleted = prune(dir.path(), KEEP_BACKUPS).deleted;
    let expected_deleted: Vec<_> = (0..5)
        .rev()
        .map(|offset| {
            dir.path()
                .join(backup_file_name(start + Duration::hours(offset)))
        })
        .collect();
    assert_eq!(deleted, expected_deleted);

    let remaining = file_names(dir.path());
    for name in expected_kept.iter().map(String::as_str).chain(foreign) {
        assert!(
            remaining.iter().any(|existing| existing == name),
            "{name} hilang"
        );
    }
    assert!(dir
        .path()
        .join("zenith-backup-20000101T000000Z.zbk")
        .is_dir());
    assert_eq!(remaining.len(), 30 + foreign.len() + 1);

    assert!(prune(dir.path(), KEEP_BACKUPS).deleted.is_empty());
}

#[test]
fn prune_with_fewer_files_than_the_limit_deletes_nothing() {
    let dir = TempDir::new().unwrap();
    touch(dir.path(), "zenith-backup-20260101T000000Z.zbk");
    assert!(prune(dir.path(), KEEP_BACKUPS).deleted.is_empty());
    assert!(prune(dir.path(), 1).deleted.is_empty());
    assert_eq!(prune(dir.path(), 0).deleted.len(), 1);
}

#[test]
fn prune_with_exactly_the_limit_deletes_nothing() {
    let dir = TempDir::new().unwrap();
    let start = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
    backups_at(dir.path(), start, 30);
    assert_eq!(prune(dir.path(), KEEP_BACKUPS), PruneSummary::default());
    assert_eq!(file_names(dir.path()).len(), 30);
}

#[test]
fn prune_one_over_the_limit_deletes_only_the_oldest() {
    let dir = TempDir::new().unwrap();
    let start = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
    let paths = backups_at(dir.path(), start, 31);
    assert_eq!(
        prune(dir.path(), KEEP_BACKUPS).deleted,
        vec![paths[0].clone()]
    );
    assert_eq!(file_names(dir.path()).len(), 30);
}

#[test]
fn prune_of_an_empty_dir_with_keep_zero_is_ok() {
    let dir = TempDir::new().unwrap();
    assert_eq!(prune(dir.path(), 0), PruneSummary::default());
}

#[test]
fn prune_never_deletes_the_backup_just_written() {
    let dir = TempDir::new().unwrap();
    let now = Utc::now();
    let future = backups_at(dir.path(), now + Duration::days(400), 30);
    let written = write_backup(dir.path(), b"terbaru", now).unwrap();
    let summary = prune_backups(dir.path(), KEEP_BACKUPS, &written, now).unwrap();
    assert!(summary.deleted.is_empty(), "{summary:?}");
    assert_eq!(summary.future_dated.len(), 30);
    assert_eq!(fs::read(&written).unwrap(), b"terbaru");
    assert!(future.iter().all(|path| path.is_file()));

    let summary = prune_backups(dir.path(), 0, &written, now).unwrap();
    assert!(summary.deleted.is_empty(), "{summary:?}");
    assert!(written.is_file());
}

#[test]
fn future_dated_backups_do_not_displace_current_ones() {
    let dir = TempDir::new().unwrap();
    let now = Utc.with_ymd_and_hms(2026, 6, 1, 0, 0, 0).unwrap();
    let current = backups_at(dir.path(), now - Duration::hours(31), 31);
    let within_tolerance = dir
        .path()
        .join(backup_file_name(now + Duration::minutes(5)));
    touch(dir.path(), &backup_file_name(now + Duration::minutes(5)));
    let future = backups_at(dir.path(), now + Duration::minutes(6), 3);

    let summary = prune_backups(dir.path(), KEEP_BACKUPS, no_keep(), now).unwrap();
    assert_eq!(
        summary.deleted,
        vec![current[1].clone(), current[0].clone()]
    );
    let mut reported_future = summary.future_dated.clone();
    reported_future.sort();
    assert_eq!(reported_future, future);
    assert!(within_tolerance.is_file());
    assert!(future.iter().all(|path| path.is_file()));
}

#[test]
fn prune_removes_only_stale_orphan_temp_files() {
    let dir = TempDir::new().unwrap();
    let now = Utc::now();
    let two_hours_ago = SystemTime::now() - std::time::Duration::from_secs(2 * 3600);
    let stale = ".zenith-backup-20260101T000000Z.zbk.0123456789abcdef.tmp";
    let fresh = ".zenith-backup-20260101T000001Z.zbk.0123456789abcdef.tmp";
    let lookalikes = [
        ".zenith-backup-20260101T000003Z.zbk.0123456789ABCDEF.tmp",
        ".zenith-backup-20260101T000000Z.zbk.0123456789abcde.tmp",
        ".zenith-backup-2026010T000000Z.zbk.0123456789abcdef.tmp",
        "zenith-backup-20260101T000000Z.zbk.0123456789abcdef.tmp",
        ".zenith-backup-20260101T000000Z.zbk.0123456789abcdef.tmp.bak",
        ".catatan.0123456789abcdef.tmp",
    ];
    for name in [stale, fresh].into_iter().chain(lookalikes) {
        touch(dir.path(), name);
    }
    for name in [stale].into_iter().chain(lookalikes) {
        set_modified(&dir.path().join(name), two_hours_ago);
    }

    let summary = prune_backups(dir.path(), KEEP_BACKUPS, no_keep(), now).unwrap();
    assert_eq!(summary.orphan_temps_deleted, vec![dir.path().join(stale)]);
    assert!(!dir.path().join(stale).exists());
    assert!(dir.path().join(fresh).is_file());
    for name in lookalikes {
        assert!(dir.path().join(name).is_file(), "{name}");
    }
}

#[test]
fn prune_never_deletes_a_symlinked_orphan_temp() {
    let dir = TempDir::new().unwrap();
    let outside = TempDir::new().unwrap();
    let victim = outside.path().join("korban.tmp");
    fs::write(&victim, b"milik orang lain").unwrap();
    let link = dir
        .path()
        .join(".zenith-backup-20260101T000000Z.zbk.0123456789abcdef.tmp");
    if !try_symlink_file(&victim, &link) {
        return;
    }
    set_modified(
        &victim,
        SystemTime::now() - std::time::Duration::from_secs(2 * 3600),
    );
    let summary = prune_backups(
        dir.path(),
        KEEP_BACKUPS,
        no_keep(),
        Utc::now() + Duration::hours(3),
    )
    .unwrap();
    assert!(summary.orphan_temps_deleted.is_empty());
    assert!(fs::symlink_metadata(&link).is_ok());
    assert_eq!(fs::read(&victim).unwrap(), b"milik orang lain");
}

#[test]
fn prune_never_deletes_symlinks_or_their_targets() {
    let dir = TempDir::new().unwrap();
    let outside = TempDir::new().unwrap();
    let victim = outside.path().join("korban.zbk");
    fs::write(&victim, b"milik orang lain").unwrap();
    let link = dir.path().join("zenith-backup-20200101T000000Z.zbk");
    if !try_symlink_file(&victim, &link) {
        return;
    }
    touch(dir.path(), "zenith-backup-20260101T000000Z.zbk");
    assert_eq!(prune(dir.path(), 0).deleted.len(), 1);
    assert!(fs::symlink_metadata(&link).is_ok());
    assert_eq!(fs::read(&victim).unwrap(), b"milik orang lain");
    assert_eq!(newest_backup_time(dir.path()).unwrap(), None);
}

#[test]
fn read_backup_file_caps_the_size() {
    let dir = TempDir::new().unwrap();
    let small = dir.path().join("kecil.zbk");
    fs::write(&small, b"isi").unwrap();
    assert_eq!(read_backup_file(&small).unwrap(), b"isi");

    let huge = dir.path().join("besar.zbk");
    let file = fs::File::create(&huge).unwrap();
    file.set_len(u64::try_from(MAX_BACKUP_BYTES).unwrap() + 1)
        .unwrap();
    assert_eq!(read_backup_file(&huge).unwrap_err(), BackupError::TooLarge);

    assert!(matches!(
        read_backup_file(&dir.path().join("tidak-ada.zbk")).unwrap_err(),
        BackupError::Io(_)
    ));
    assert!(matches!(
        read_backup_file(dir.path()).unwrap_err(),
        BackupError::Io(_)
    ));
}
