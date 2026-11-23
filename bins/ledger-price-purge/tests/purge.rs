use std::process::{Command, Output};
use std::str::FromStr;

use chrono::{DateTime, Duration, TimeZone, Utc};
use ledger_app::{HourRange, HourlyClose, PriceStore};
use ledger_price_purge::{
    count_closes_in, delete_closes_in, parse_args, purge_with, DATABASE_FAILED, USAGE,
};
use rust_decimal::Decimal;
use sqlx::postgres::PgConnectOptions;
use sqlx::{AssertSqlSafe, ConnectOptions};
use uuid::Uuid;

#[path = "../../../crates/adapter-postgres/tests/common/mod.rs"]
mod common;

use common::{connect_as_runtime_role, TestDatabase};

const PRICE_MARK: &str = "579135";
const SEEDED_HOURS: i64 = 72;
const UNREACHABLE_URL: &str = "postgres://nobody:rahasia-palsu-91@127.0.0.1:1/tidak_ada";

fn hour(day: u32, hour: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 3, day, hour, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("waktu tidak sah"))
}

fn strings(list: &[&str]) -> Vec<String> {
    list.iter().map(|item| (*item).to_string()).collect()
}

fn purge_args(from: &str, to: &str, extra: &[&str]) -> Vec<String> {
    let mut list = strings(&["--asset", "BTC", "--from", from, "--to", to]);
    list.extend(strings(extra));
    list
}

fn seeded_hours() -> Vec<DateTime<Utc>> {
    (0..SEEDED_HOURS)
        .map(|offset| hour(1, 0) + Duration::hours(offset))
        .collect()
}

async fn seed(database: &TestDatabase) {
    for asset in ["BTC", "ETH"] {
        let closes: Vec<HourlyClose> = (0..SEEDED_HOURS)
            .map(|offset| HourlyClose {
                hour_start: hour(1, 0) + Duration::hours(offset),
                close: Decimal::from_str("48213.579135").unwrap_or_else(|error| panic!("{error}"))
                    + Decimal::from(offset),
            })
            .collect();
        database
            .store
            .insert_closes(asset, "binance", &closes)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
    }
}

async fn stored_hours(database: &TestDatabase, asset: &str) -> Vec<DateTime<Utc>> {
    sqlx::query_scalar("SELECT hour_start FROM prices_1h WHERE asset = $1 ORDER BY hour_start")
        .bind(asset)
        .fetch_all(&database.pool)
        .await
        .unwrap_or_else(|error| panic!("{error}"))
}

fn environment_options() -> PgConnectOptions {
    let url = std::env::var("DATABASE_URL").unwrap_or_else(|error| panic!("{error}"));
    PgConnectOptions::from_str(&url)
        .unwrap_or_else(|error| panic!("DATABASE_URL tidak sah: {error}"))
}

fn url_with(options: PgConnectOptions) -> String {
    options.to_url_lossy().to_string()
}

fn percent_decoded(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        let escaped = text
            .get(index + 1..index + 3)
            .filter(|_| bytes[index] == b'%')
            .and_then(|hex| u8::from_str_radix(hex, 16).ok());
        match escaped {
            Some(byte) => {
                decoded.push(byte);
                index += 3;
            }
            None => {
                decoded.push(bytes[index]);
                index += 1;
            }
        }
    }
    String::from_utf8_lossy(&decoded).into_owned()
}

fn environment_password() -> String {
    environment_options()
        .to_url_lossy()
        .password()
        .map(percent_decoded)
        .unwrap_or_default()
}

fn run_binary(arguments: &[String], database_url: Option<&str>) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_ledger-price-purge"));
    command.args(arguments);
    match database_url {
        Some(url) => command.env("DATABASE_URL", url),
        None => command.env_remove("DATABASE_URL"),
    };
    command.output().unwrap_or_else(|error| panic!("{error}"))
}

fn printed(output: &Output) -> (String, String) {
    (
        String::from_utf8_lossy(&output.stdout).into_owned(),
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

fn assert_quiet(output: &Output, secrets: &[&str]) {
    let (stdout, stderr) = printed(output);
    for secret in secrets.iter().chain(&[PRICE_MARK]) {
        if secret.is_empty() {
            continue;
        }
        assert!(!stdout.contains(secret), "stdout bocor: {stdout}");
        assert!(!stderr.contains(secret), "stderr bocor: {stderr}");
    }
}

#[test]
fn percent_decoding_restores_special_characters() {
    assert_eq!(percent_decoded("a%40b%3Ac%2F%25d%3F"), "a@b:c/%d?");
    assert_eq!(percent_decoded("biasa-123"), "biasa-123");
    assert_eq!(percent_decoded("ujung%4"), "ujung%4");
}

#[test]
fn arguments_are_parsed_strictly() {
    let parsed = parse_args(&purge_args(
        "2026-03-01T00:00:00Z",
        "2026-03-03T07:00:00+07:00",
        &[],
    ))
    .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(parsed.asset, "BTC");
    assert_eq!(
        parsed.range,
        HourRange::new(hour(1, 0), hour(3, 0)).unwrap_or_else(|error| panic!("{error}"))
    );
    assert!(!parsed.confirmed);
    let confirmed = parse_args(&strings(&[
        "--yes",
        "--to",
        "2026-03-02T00:00:00Z",
        "--asset",
        "ETH",
        "--from",
        "2026-03-01T00:00:00Z",
    ]))
    .unwrap_or_else(|error| panic!("{error}"));
    assert!(confirmed.confirmed);
    assert_eq!(confirmed.asset, "ETH");

    let usage_errors = [
        strings(&[]),
        strings(&[
            "--from",
            "2026-03-01T00:00:00Z",
            "--to",
            "2026-03-02T00:00:00Z",
        ]),
        purge_args(
            "2026-03-01T00:00:00Z",
            "2026-03-02T00:00:00Z",
            &["--yes", "--yes"],
        ),
        purge_args(
            "2026-03-01T00:00:00Z",
            "2026-03-02T00:00:00Z",
            &["--asset", "ETH"],
        ),
        purge_args("2026-03-01T00:00:00Z", "2026-03-02T00:00:00Z", &["--force"]),
        purge_args("2026-03-01T00:00:00Z", "2026-03-02T00:00:00Z", &["BTC"]),
        strings(&["--asset", "BTC", "--from", "2026-03-01T00:00:00Z", "--to"]),
    ];
    for arguments in usage_errors {
        assert_eq!(
            parse_args(&arguments),
            Err(USAGE.to_string()),
            "{arguments:?}"
        );
    }

    let rule_errors = [
        (
            strings(&[
                "--asset",
                "btc",
                "--from",
                "2026-03-01T00:00:00Z",
                "--to",
                "2026-03-02T00:00:00Z",
            ]),
            "simbol",
        ),
        (
            strings(&[
                "--asset",
                "BTC';DROP",
                "--from",
                "2026-03-01T00:00:00Z",
                "--to",
                "2026-03-02T00:00:00Z",
            ]),
            "simbol",
        ),
        (
            purge_args("2026-03-01T00:30:00Z", "2026-03-02T00:00:00Z", &[]),
            "00:00:00 UTC",
        ),
        (
            purge_args("2026-03-01T05:00:00Z", "2026-03-02T00:00:00Z", &[]),
            "00:00:00 UTC",
        ),
        (
            purge_args("2026-03-01T00:00:00Z", "2026-03-01T23:00:00Z", &[]),
            "00:00:00 UTC",
        ),
        (
            purge_args("2026-03-01T00:00:00+07:00", "2026-03-02T00:00:00Z", &[]),
            "00:00:00 UTC",
        ),
        (
            purge_args("2026-03-02T00:00:00Z", "2026-03-01T00:00:00Z", &[]),
            "sebelum",
        ),
        (
            purge_args("2026-03-01T00:00:00Z", "2026-03-01T00:00:00Z", &[]),
            "sebelum",
        ),
        (
            purge_args("2026-03-01T00:00:00", "2026-03-02T00:00:00Z", &[]),
            "RFC3339",
        ),
    ];
    for (arguments, expected) in rule_errors {
        let error = parse_args(&arguments).err().unwrap_or_default();
        assert!(error.contains(expected), "{arguments:?}: {error}");
    }
}

#[test]
fn the_binary_rejects_bad_input_before_touching_the_database() {
    let bad_inputs = [
        purge_args("2026-03-01T00:30:00Z", "2026-03-02T00:00:00Z", &["--yes"]),
        purge_args("2026-03-01T10:00:00Z", "2026-03-02T00:00:00Z", &["--yes"]),
        purge_args("2026-03-01T00:00:00Z", "2026-03-02T04:00:00Z", &["--yes"]),
        purge_args("2026-03-02T00:00:00Z", "2026-03-01T00:00:00Z", &["--yes"]),
        strings(&[
            "--asset",
            "BTC/../X",
            "--from",
            "2026-03-01T00:00:00Z",
            "--to",
            "2026-03-02T00:00:00Z",
            "--yes",
        ]),
        strings(&["--asset", "BTC"]),
    ];
    for arguments in bad_inputs {
        let output = run_binary(&arguments, Some(UNREACHABLE_URL));
        let (stdout, stderr) = printed(&output);
        assert!(!output.status.success(), "{arguments:?}");
        assert!(stdout.is_empty(), "{stdout}");
        assert!(!stderr.contains("koneksi"), "{arguments:?}: {stderr}");
        assert!(!stderr.contains(DATABASE_FAILED), "{arguments:?}: {stderr}");
        assert_quiet(&output, &["rahasia-palsu-91"]);
    }
}

#[test]
fn a_bad_database_url_is_reported_without_its_secrets() {
    let arguments = purge_args("2026-03-01T00:00:00Z", "2026-03-02T00:00:00Z", &[]);

    let missing = run_binary(&arguments, None);
    assert!(!missing.status.success());
    assert!(printed(&missing).1.contains("DATABASE_URL belum diset"));

    let malformed = run_binary(&arguments, Some("::rahasia-palsu-91::"));
    assert!(!malformed.status.success());
    assert!(printed(&malformed).1.contains("DATABASE_URL tidak sah"));
    assert_quiet(&malformed, &["rahasia-palsu-91"]);

    if common::required_database_url().is_none() {
        return;
    }
    let wrong_password = url_with(environment_options().password("sandi-keliru-73"));
    let rejected = run_binary(&arguments, Some(&wrong_password));
    let (_, stderr) = printed(&rejected);
    assert!(!rejected.status.success());
    assert!(stderr.contains(DATABASE_FAILED), "{stderr}");
    assert_quiet(&rejected, &["sandi-keliru-73", &environment_password()]);
}

#[tokio::test]
async fn the_binary_counts_first_then_deletes_exactly_the_half_open_range() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    seed(&database).await;
    let url = url_with(environment_options().database(&database.name));
    let password = environment_password();
    let window = ("2026-03-02T00:00:00Z", "2026-03-03T00:00:00Z");
    let all_hours = seeded_hours();

    let dry_run = run_binary(&purge_args(window.0, window.1, &[]), Some(&url));
    let (stdout, stderr) = printed(&dry_run);
    assert!(dry_run.status.success(), "{stderr}");
    assert!(stdout.contains("baris prices_1h: 24"), "{stdout}");
    assert!(stdout.contains("--yes"), "{stdout}");
    assert_quiet(&dry_run, &[&password]);
    assert_eq!(stored_hours(&database, "BTC").await, all_hours);

    let confirmed = run_binary(&purge_args(window.0, window.1, &["--yes"]), Some(&url));
    let (stdout, stderr) = printed(&confirmed);
    assert!(confirmed.status.success(), "{stderr}");
    assert!(stdout.contains("dihapus: 24"), "{stdout}");
    assert!(stdout.contains("365 hari terakhir"), "{stdout}");
    assert_quiet(&confirmed, &[&password]);
    let kept: Vec<DateTime<Utc>> = all_hours
        .iter()
        .copied()
        .filter(|hour_start| !(hour(2, 0)..hour(3, 0)).contains(hour_start))
        .collect();
    let btc = stored_hours(&database, "BTC").await;
    assert_eq!(btc, kept);
    assert!(btc.contains(&hour(1, 23)));
    assert!(!btc.contains(&hour(2, 0)));
    assert!(!btc.contains(&hour(2, 23)));
    assert!(btc.contains(&hour(3, 0)));
    assert_eq!(stored_hours(&database, "ETH").await, all_hours);

    let again = run_binary(&purge_args(window.0, window.1, &["--yes"]), Some(&url));
    assert!(printed(&again).0.contains("dihapus: 0"));

    let report = purge_with(
        &database.pool,
        &parse_args(&purge_args(window.0, window.1, &[])).unwrap_or_else(|error| panic!("{error}")),
    )
    .await
    .unwrap_or_else(|error| panic!("{error}"));
    assert!(report.contains("baris prices_1h: 0"), "{report}");

    database.drop_database().await;
}

#[tokio::test]
async fn the_runtime_role_cannot_purge_prices() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    seed(&database).await;
    let role = format!("ledger_runtime_test_{}", Uuid::new_v4().simple());
    let runtime_pool = connect_as_runtime_role(&database, &role).await;
    let range = HourRange::new(hour(2, 0), hour(3, 0)).unwrap_or_else(|error| panic!("{error}"));

    let counted = count_closes_in(&runtime_pool, "BTC", range).await;
    let deleted = delete_closes_in(&runtime_pool, "BTC", range).await;
    runtime_pool.close().await;
    let remaining = stored_hours(&database, "BTC").await.len();
    let admin_pool = database.admin_pool.clone();
    database.drop_database().await;
    sqlx::query(AssertSqlSafe(format!("DROP ROLE \"{role}\"")))
        .execute(&admin_pool)
        .await
        .unwrap_or_else(|error| panic!("DROP ROLE gagal: {error}"));

    assert_eq!(counted, Ok(24));
    let error = deleted.err().unwrap_or_default();
    assert!(error.contains("SQLSTATE 42501"), "{error}");
    assert!(error.contains(DATABASE_FAILED), "{error}");
    assert!(!error.contains(PRICE_MARK), "{error}");
    assert_eq!(
        remaining,
        usize::try_from(SEEDED_HOURS).unwrap_or_else(|error| panic!("{error}"))
    );
}
