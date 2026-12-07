use std::collections::BTreeMap;
use std::io::Write;
use std::path::Path;
use std::process::{Command, Output, Stdio};
use std::str::FromStr;

use adapter_postgres::PostgresLedgerStore;
use backup::{
    create_backup, BackupError, BackupEvent, BackupPayload, BackupSettings, PAYLOAD_FORMAT_VERSION,
};
use chrono::{Duration, TimeZone, Utc};
use ledger_app::{
    record_event, reverse_event, AppError, EventDraft, ExportedEvent, InMemoryLedgerStore,
    LedgerExport, OsSaltSource, Settings, SettingsStore, SystemClock, MANUAL_SOURCE,
};
use ledger_core::EventType;
use ledger_restore::{
    default_target_name, parse_args, quiet, restore, validate_target_name, RestoreArgs,
    DATABASE_FAILED, SAME_AS_SOURCE, TARGET_DROPPED, TARGET_EXISTS,
};
use rust_decimal::Decimal;
use secrecy::SecretString;
use sqlx::postgres::{PgConnectOptions, PgPool};
use sqlx::AssertSqlSafe;
use uuid::Uuid;

const PASSPHRASE: &str = "pulau-kabut-sintetis-7";
const SECRET_NOTE: &str = "catatan-restore-rahasia";
const HOSTILE_NAMES: [&str; 10] = [
    "x\"; drop database postgres; --",
    "ledger_restore_x\"; drop database postgres; --",
    "ledger_restore_",
    "ledger_restore_ABC",
    "ledger_restore_a-b",
    "ledger_restore_a b",
    "ledger_restore_é",
    "ledger_restore_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    "postgres",
    "ledger",
];

fn database_url() -> Option<String> {
    let required = std::env::var_os("CI").is_some()
        || std::env::var("REQUIRE_DB").is_ok_and(|value| value == "1");
    match std::env::var("DATABASE_URL") {
        Ok(url) => Some(url),
        Err(_) if required => {
            panic!("DATABASE_URL wajib diset saat CI atau REQUIRE_DB=1; test database tidak boleh dilewati")
        }
        Err(_) => {
            eprintln!("PERINGATAN: DATABASE_URL tidak diset, test database DILEWATI");
            None
        }
    }
}

fn options_for(url: &str, database: &str) -> PgConnectOptions {
    PgConnectOptions::from_str(url)
        .unwrap_or_else(|error| panic!("{error}"))
        .database(database)
}

fn fresh_target() -> String {
    format!("ledger_restore_{}", Uuid::new_v4().simple())
}

async fn database_exists(admin: &PgPool, name: &str) -> bool {
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)")
        .bind(name)
        .fetch_one(admin)
        .await
        .unwrap_or_else(|error| panic!("{error}"))
}

async fn drop_database(admin: &PgPool, name: &str) {
    sqlx::query(AssertSqlSafe(format!(
        "DROP DATABASE IF EXISTS \"{name}\" WITH (FORCE)"
    )))
    .execute(admin)
    .await
    .unwrap_or_else(|error| panic!("{error}"));
}

fn settings() -> Settings {
    Settings {
        risk_free_rate: Decimal::from_str("0.0375").unwrap_or_else(|error| panic!("{error}")),
        benchmark_asset: "ETH".to_string(),
        target_allocation: BTreeMap::from([
            (
                "BTC".to_string(),
                Decimal::from_str("0.55").unwrap_or_else(|error| panic!("{error}")),
            ),
            (
                "SOL".to_string(),
                Decimal::from_str("0.15").unwrap_or_else(|error| panic!("{error}")),
            ),
        ]),
        backup_target: Some("Z:/folder-sinkron-sintetis".to_string()),
        backup_interval_hours: Some(24),
        coin_ids: BTreeMap::from([("SOL".to_string(), "solana".to_string())]),
    }
}

fn draft(
    event_type: EventType,
    asset: Option<&str>,
    quantity: &str,
    amount: &str,
    day: i64,
) -> EventDraft {
    let trade = asset.is_some();
    EventDraft {
        event_type,
        asset: asset.map(str::to_string),
        quantity: trade
            .then(|| Decimal::from_str(quantity).unwrap_or_else(|error| panic!("{error}"))),
        price_usd: trade.then(|| Decimal::from_str("3").unwrap_or_else(|error| panic!("{error}"))),
        amount_usd: Decimal::from_str(amount).unwrap_or_else(|error| panic!("{error}")),
        fee_usd: if trade {
            Decimal::from_str("0.03").unwrap_or_else(|error| panic!("{error}"))
        } else {
            Decimal::ZERO
        },
        note: event_type.requires_note().then(|| SECRET_NOTE.to_string()),
        reverses_seq: None,
        occurred_at: Utc
            .with_ymd_and_hms(2025, 7, 1, 0, 0, 0)
            .single()
            .unwrap_or_else(|| panic!("waktu tidak sah"))
            + Duration::days(day)
            + Duration::microseconds(654_321),
        source: MANUAL_SOURCE.to_string(),
        to_asset: None,
        to_quantity: None,
    }
}

struct Source {
    admin: PgPool,
    pool: PgPool,
    name: String,
    store: PostgresLedgerStore,
    url: String,
}

impl Source {
    async fn create() -> Option<Self> {
        let url = database_url()?;
        let admin = PgPool::connect(&url)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        let name = format!("ledger_test_{}", Uuid::new_v4().simple());
        sqlx::query(AssertSqlSafe(format!("CREATE DATABASE \"{name}\"")))
            .execute(&admin)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        let pool = PgPool::connect_with(options_for(&url, &name))
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        let store = PostgresLedgerStore::from_pool(pool.clone());
        store
            .migrate()
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        Some(Self {
            admin,
            pool,
            name,
            store,
            url,
        })
    }

    async fn seed(&self) {
        let drafts = [
            draft(EventType::Deposit, None, "0", "900.25", 0),
            draft(EventType::Buy, Some("BTC"), "12", "36", 1),
            draft(
                EventType::Buy,
                Some("SOL"),
                "7.123456789012345678",
                "21.37037037",
                2,
            ),
            draft(EventType::Loss, None, "0", "4.5", 3),
        ];
        for event_draft in drafts {
            record_event(&self.store, &SystemClock, &OsSaltSource, event_draft)
                .await
                .unwrap_or_else(|error| panic!("{error}"));
        }
        reverse_event(
            &self.store,
            &SystemClock,
            &OsSaltSource,
            4,
            "salah input".to_string(),
            Utc.with_ymd_and_hms(2025, 8, 1, 0, 0, 0)
                .single()
                .unwrap_or_else(|| panic!("waktu tidak sah")),
            MANUAL_SOURCE.to_string(),
        )
        .await
        .unwrap_or_else(|error| panic!("{error}"));
        self.store
            .save_settings(&settings())
            .await
            .unwrap_or_else(|error| panic!("{error}"));
    }

    async fn payload(&self) -> BackupPayload {
        payload_of(
            &self
                .store
                .export_events()
                .await
                .unwrap_or_else(|error| panic!("{error}")),
            &self
                .store
                .load_settings()
                .await
                .unwrap_or_else(|error| panic!("{error}")),
        )
    }

    async fn drop(self) {
        self.pool.close().await;
        drop_database(&self.admin, &self.name).await;
    }
}

fn payload_of(events: &[ExportedEvent], settings: &Settings) -> BackupPayload {
    let last = events.last().map(|exported| &exported.stored_event);
    BackupPayload {
        format_version: PAYLOAD_FORMAT_VERSION,
        created_at: Utc::now(),
        event_count: u64::try_from(events.len()).unwrap_or_else(|error| panic!("{error}")),
        head_seq: last.map(|stored| stored.event.seq),
        head_hash: last.map(|stored| stored.chain_hash),
        events: events.iter().map(BackupEvent::from).collect(),
        settings: BackupSettings::from(settings),
    }
}

async fn event_rows(url: &str, database: &str) -> Vec<String> {
    let pool = PgPool::connect_with(options_for(url, database))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let rows = sqlx::query_scalar("SELECT row_to_json(e)::text FROM events e ORDER BY seq")
        .fetch_all(&pool)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    pool.close().await;
    rows
}

fn run_binary_with_stdin(args: &[&str], stdin: Option<&[u8]>, database_url: &str) -> Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_ledger-restore"))
        .args(args)
        .env("DATABASE_URL", database_url)
        .stdin(if stdin.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap_or_else(|error| panic!("{error}"));
    if let Some(bytes) = stdin {
        child
            .stdin
            .take()
            .unwrap_or_else(|| panic!("stdin tidak tersedia"))
            .write_all(bytes)
            .unwrap_or_else(|error| panic!("{error}"));
    }
    child
        .wait_with_output()
        .unwrap_or_else(|error| panic!("{error}"))
}

fn run_binary(args: &[&str], passphrase: &str, database_url: &str) -> Output {
    run_binary_with_stdin(
        args,
        Some(format!("{passphrase}\n").as_bytes()),
        database_url,
    )
}

async fn backup_file_with(source: &Source, dir: &Path, passphrase: &str, name: &str) -> String {
    let bytes = create_backup(
        &source.store,
        &source.store,
        &SystemClock,
        &SecretString::from(passphrase.to_string()),
    )
    .await
    .unwrap_or_else(|error| panic!("{error}"));
    let path = dir.join(name);
    std::fs::write(&path, bytes).unwrap_or_else(|error| panic!("{error}"));
    path.to_string_lossy().into_owned()
}

async fn backup_file(source: &Source, dir: &Path) -> String {
    backup_file_with(source, dir, PASSPHRASE, "cadangan.zbk").await
}

fn assert_no_leak(stderr: &str, passphrase: &str) {
    for secret in [passphrase, SECRET_NOTE, "900.25", "0.0375"] {
        assert!(!stderr.contains(secret), "{secret} bocor: {stderr}");
    }
}

#[test]
fn target_names_are_strictly_validated() {
    for name in HOSTILE_NAMES {
        assert!(validate_target_name(name).is_err(), "{name:?}");
    }
    for name in [
        "ledger_restore_a",
        "ledger_restore_20260102_030405",
        "ledger_restore_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    ] {
        assert!(validate_target_name(name).is_ok(), "{name:?}");
    }
}

#[test]
fn default_target_uses_utc_time() {
    let now = Utc.with_ymd_and_hms(2026, 1, 2, 3, 4, 5).unwrap();
    assert_eq!(default_target_name(now), "ledger_restore_20260102_030405");
    assert!(validate_target_name(&default_target_name(now)).is_ok());
}

#[test]
fn arguments_are_parsed_strictly() {
    let now = Utc.with_ymd_and_hms(2026, 1, 2, 3, 4, 5).unwrap();
    let parse = |args: &[&str]| {
        parse_args(
            &args.iter().map(|arg| arg.to_string()).collect::<Vec<_>>(),
            now,
        )
    };
    assert_eq!(
        parse(&["a.zbk"]).unwrap(),
        RestoreArgs {
            backup_path: "a.zbk".into(),
            target: "ledger_restore_20260102_030405".to_string(),
        }
    );
    assert_eq!(
        parse(&["a.zbk", "--target-db", "ledger_restore_x1"]).unwrap(),
        RestoreArgs {
            backup_path: "a.zbk".into(),
            target: "ledger_restore_x1".to_string(),
        }
    );
    for bad in [
        &[][..],
        &["a.zbk", "--target-db"],
        &["a.zbk", "--target-db", "ledger"],
        &["a.zbk", "--force"],
        &["a.zbk", "b.zbk"],
        &[
            "a.zbk",
            "--target-db",
            "ledger_restore_a",
            "--target-db",
            "ledger_restore_b",
        ],
    ] {
        assert!(parse(bad).is_err(), "{bad:?}");
    }
}

#[tokio::test]
async fn restore_refuses_hostile_names_and_the_source_database() {
    let url = "postgres://pemilik:rahasia@127.0.0.1:1/ledger_restore_sumber";
    let payload = BackupPayload {
        format_version: PAYLOAD_FORMAT_VERSION,
        created_at: Utc::now(),
        event_count: 0,
        head_seq: None,
        head_hash: None,
        events: Vec::new(),
        settings: BackupSettings::from(&Settings::default()),
    };
    for name in HOSTILE_NAMES {
        assert!(restore(url, name, &payload).await.is_err(), "{name:?}");
    }
    let error = restore(url, "ledger_restore_sumber", &payload)
        .await
        .unwrap_err();
    assert!(error.contains(SAME_AS_SOURCE), "{error}");
    assert!(!error.contains("rahasia"), "{error}");
}

#[tokio::test]
async fn restore_refuses_an_existing_target_and_leaves_it_alone() {
    let Some(source) = Source::create().await else {
        return;
    };
    source.seed().await;
    let target = fresh_target();
    sqlx::query(AssertSqlSafe(format!("CREATE DATABASE \"{target}\"")))
        .execute(&source.admin)
        .await
        .unwrap();

    let outcome = restore(&source.url, &target, &source.payload().await).await;
    let still_exists = database_exists(&source.admin, &target).await;
    drop_database(&source.admin, &target).await;
    source.drop().await;

    let error = outcome.unwrap_err();
    assert!(error.contains(TARGET_EXISTS), "{error}");
    assert!(still_exists);
}

#[tokio::test]
async fn failure_after_creation_drops_the_target() {
    let Some(source) = Source::create().await else {
        return;
    };
    source.seed().await;

    let mut tampered_chain = source.payload().await;
    tampered_chain.events[1].event.amount_usd = Decimal::from_str("37").unwrap();
    let mut gapped = source.payload().await;
    gapped.events.remove(2);
    let mut wrong_head = source.payload().await;
    wrong_head.head_seq = Some(4);
    let mut unsupported_version = source.payload().await;
    unsupported_version.events[0].hash_version = 9;

    let mut outcomes = Vec::new();
    for payload in [tampered_chain, gapped, wrong_head, unsupported_version] {
        let target = fresh_target();
        let outcome = restore(&source.url, &target, &payload).await;
        let leftover = database_exists(&source.admin, &target).await;
        drop_database(&source.admin, &target).await;
        outcomes.push((outcome, leftover));
    }
    source.drop().await;

    for (index, (outcome, leftover)) in outcomes.into_iter().enumerate() {
        let error = outcome.unwrap_err();
        assert!(!leftover, "kasus {index}: database restore tertinggal");
        assert!(error.contains(TARGET_DROPPED), "kasus {index}: {error}");
        assert!(!error.contains(SECRET_NOTE), "{error}");
        assert!(!error.contains("900.25"), "{error}");
    }
}

#[tokio::test]
async fn binary_restores_byte_identical_events_and_settings() {
    let Some(source) = Source::create().await else {
        return;
    };
    source.seed().await;
    let dir = tempfile::TempDir::new().unwrap();
    let file = backup_file(&source, dir.path()).await;
    let target = fresh_target();

    let output = run_binary(&[&file, "--target-db", &target], PASSPHRASE, &source.url);
    let restored_rows = if output.status.success() {
        Some(event_rows(&source.url, &target).await)
    } else {
        None
    };
    let restored_settings = if output.status.success() {
        let pool = PgPool::connect_with(options_for(&source.url, &target))
            .await
            .unwrap();
        let settings = PostgresLedgerStore::from_pool(pool.clone())
            .load_settings()
            .await
            .unwrap();
        pool.close().await;
        Some(settings)
    } else {
        None
    };
    let source_rows = event_rows(&source.url, &source.name).await;
    let head = source.payload().await.head_hash.unwrap();
    drop_database(&source.admin, &target).await;
    source.drop().await;

    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "stdout: {stdout}\nstderr: {stderr}"
    );
    assert_eq!(restored_rows.unwrap(), source_rows);
    assert_eq!(source_rows.len(), 5);
    assert_eq!(restored_settings.unwrap(), settings());
    let head_hex: String = head.iter().map(|byte| format!("{byte:02x}")).collect();
    assert!(stdout.contains(&target), "{stdout}");
    assert!(stdout.contains("jumlah event: 5"), "{stdout}");
    assert!(stdout.contains("head seq: 5"), "{stdout}");
    assert!(stdout.contains(&head_hex), "{stdout}");
    assert!(stdout.contains("verifikasi: OK"), "{stdout}");
    assert!(stdout.contains("grants.sql"), "{stdout}");
    for secret in [
        SECRET_NOTE,
        "900.25",
        "0.0375",
        "0.55",
        "folder-sinkron-sintetis",
        PASSPHRASE,
    ] {
        assert!(!stdout.contains(secret), "{secret} bocor: {stdout}");
        assert!(!stderr.contains(secret), "{secret} bocor: {stderr}");
    }
}

#[tokio::test]
async fn binary_with_a_wrong_passphrase_creates_nothing() {
    let Some(source) = Source::create().await else {
        return;
    };
    source.seed().await;
    let dir = tempfile::TempDir::new().unwrap();
    let file = backup_file(&source, dir.path()).await;
    let target = fresh_target();

    let output = run_binary(
        &[&file, "--target-db", &target],
        "pulau-kabut-sintetis-8",
        &source.url,
    );
    let created = database_exists(&source.admin, &target).await;
    drop_database(&source.admin, &target).await;
    source.drop().await;

    assert!(!output.status.success());
    assert!(!created);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains(&BackupError::Decrypt.to_string()),
        "{stderr}"
    );
    assert_no_leak(&stderr, "pulau-kabut-sintetis-8");
    assert_no_leak(&stderr, PASSPHRASE);
}

#[tokio::test]
async fn binary_with_a_tampered_backup_creates_nothing_and_leaks_nothing() {
    let Some(source) = Source::create().await else {
        return;
    };
    source.seed().await;
    let dir = tempfile::TempDir::new().unwrap();
    let file = backup_file(&source, dir.path()).await;
    let mut bytes = std::fs::read(&file).unwrap();
    let last = bytes.len() - 1;
    bytes[last] ^= 0x01;
    std::fs::write(&file, bytes).unwrap();
    let target = fresh_target();

    let output = run_binary(&[&file, "--target-db", &target], PASSPHRASE, &source.url);
    let created = database_exists(&source.admin, &target).await;
    drop_database(&source.admin, &target).await;
    source.drop().await;

    assert_eq!(output.status.code(), Some(1));
    assert!(!created);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains(&BackupError::Decrypt.to_string()),
        "{stderr}"
    );
    assert_no_leak(&stderr, PASSPHRASE);
}

#[tokio::test]
async fn binary_reads_the_passphrase_from_stdin_exactly() {
    let Some(source) = Source::create().await else {
        return;
    };
    source.seed().await;
    let dir = tempfile::TempDir::new().unwrap();
    let spaced = "  pulau-kabut-berspasi  ";
    let non_ascii = "kunci-\u{f1}and\u{fa}-\u{65e5}\u{672c}-\u{e9}t\u{e9}";
    let non_ascii_nfd = "kunci-n\u{303}andu\u{301}-\u{65e5}\u{672c}-e\u{301}te\u{301}";
    let plain_file = backup_file(&source, dir.path()).await;
    let spaced_file = backup_file_with(&source, dir.path(), spaced, "berspasi.zbk").await;
    let non_ascii_file = backup_file_with(&source, dir.path(), non_ascii, "unicode.zbk").await;

    let crlf = format!("{PASSPHRASE}\r\n");
    let spaced_line = format!("{spaced}\n");
    let trimmed_line = format!("{}\n", spaced.trim());
    let non_ascii_line = format!("{non_ascii}\n");
    let non_ascii_nfd_line = format!("{non_ascii_nfd}\n");
    let cases: [(&str, &str, Option<&[u8]>, bool); 8] = [
        ("crlf", &plain_file, Some(crlf.as_bytes()), true),
        (
            "tanpa newline",
            &plain_file,
            Some(PASSPHRASE.as_bytes()),
            true,
        ),
        (
            "spasi dipertahankan",
            &spaced_file,
            Some(spaced_line.as_bytes()),
            true,
        ),
        (
            "spasi dipangkas",
            &spaced_file,
            Some(trimmed_line.as_bytes()),
            false,
        ),
        (
            "non-ascii",
            &non_ascii_file,
            Some(non_ascii_line.as_bytes()),
            true,
        ),
        (
            "nfd untuk backup nfc",
            &non_ascii_file,
            Some(non_ascii_nfd_line.as_bytes()),
            true,
        ),
        ("stdin kosong", &plain_file, Some(b""), false),
        ("stdin tertutup", &plain_file, None, false),
    ];
    let mut outcomes = Vec::new();
    for (label, file, stdin, _) in &cases {
        let target = fresh_target();
        let output = run_binary_with_stdin(&[file, "--target-db", &target], *stdin, &source.url);
        let created = database_exists(&source.admin, &target).await;
        drop_database(&source.admin, &target).await;
        outcomes.push((*label, output, created));
    }
    source.drop().await;

    for ((label, output, created), (_, _, _, should_succeed)) in outcomes.iter().zip(&cases) {
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(
            output.status.success(),
            *should_succeed,
            "{label}: {stderr}"
        );
        assert_eq!(created, should_succeed, "{label}");
        if !should_succeed {
            assert_eq!(output.status.code(), Some(1), "{label}: {stderr}");
            assert!(!stderr.contains("panicked"), "{label}: {stderr}");
        }
        for secret in [PASSPHRASE, spaced.trim(), non_ascii, non_ascii_nfd] {
            assert!(!stderr.contains(secret), "{label}: {secret} bocor");
        }
    }
}

#[test]
fn store_errors_are_reduced_to_a_fixed_message_and_sqlstate() {
    let raw = AppError::Store(format!(
        "new row violates check constraint; Failing row contains ({SECRET_NOTE}, 900.25) [SQLSTATE 23514]"
    ));
    let message = quiet(raw);
    assert!(message.contains(DATABASE_FAILED), "{message}");
    assert!(message.contains("SQLSTATE 23514"), "{message}");
    assert!(!message.contains(SECRET_NOTE), "{message}");
    assert!(!message.contains("900.25"), "{message}");
    assert!(!message.contains("Failing row"), "{message}");

    let untagged = quiet(AppError::Store(format!("bocor {SECRET_NOTE}")));
    assert!(untagged.contains(DATABASE_FAILED), "{untagged}");
    assert!(!untagged.contains(SECRET_NOTE), "{untagged}");
}

#[tokio::test]
async fn database_rejection_of_the_last_event_is_sanitized_and_dropped() {
    let Some(url) = database_url() else {
        return;
    };
    let admin = PgPool::connect(&url).await.unwrap();
    let ledger = InMemoryLedgerStore::default();
    record_event(
        &ledger,
        &SystemClock,
        &OsSaltSource,
        draft(EventType::Deposit, None, "0", "900.25", 0),
    )
    .await
    .unwrap();
    let mut loss = draft(EventType::Loss, None, "0", "4.5", 1);
    loss.note = Some(format!("{SECRET_NOTE}\u{0}"));
    record_event(&ledger, &SystemClock, &OsSaltSource, loss)
        .await
        .unwrap();
    let payload = payload_of(&ledger.export_events().await.unwrap(), &settings());
    let target = fresh_target();

    let outcome = restore(&url, &target, &payload).await;
    let leftover = database_exists(&admin, &target).await;
    drop_database(&admin, &target).await;

    let error = outcome.unwrap_err();
    assert!(!leftover);
    assert!(error.contains("SQLSTATE 22021"), "{error}");
    assert!(error.contains(DATABASE_FAILED), "{error}");
    assert!(error.contains(TARGET_DROPPED), "{error}");
    assert!(!error.contains(SECRET_NOTE), "{error}");
    assert!(!error.contains("900.25"), "{error}");
}

#[tokio::test]
async fn binary_refuses_an_injection_name_before_reading_anything() {
    let Some(url) = database_url() else {
        return;
    };
    let admin = PgPool::connect(&url).await.unwrap();
    let output = run_binary(
        &[
            "tidak-ada.zbk",
            "--target-db",
            "x\"; drop database postgres; --",
        ],
        PASSPHRASE,
        &url,
    );
    assert!(!output.status.success());
    assert!(database_exists(&admin, "postgres").await);
    let stderr = String::from_utf8_lossy(&output.stderr);
    let expected = validate_target_name("x").unwrap_err();
    assert!(stderr.contains(&expected), "{stderr}");
}
