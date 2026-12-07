use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::atomic::{AtomicU8, Ordering};

use backup::{
    create_backup, decrypt, encrypt, open_backup, BackupError, KdfParams, PAYLOAD_FORMAT_VERSION,
};
use chrono::{DateTime, Duration, TimeZone, Utc};
use ledger_app::{
    record_event, reverse_event, verify_history, AppError, Clock, EventDraft, ExportedEvent,
    InMemoryLedgerStore, InMemorySettingsStore, LedgerExport, SaltSource, Settings, SettingsStore,
    MANUAL_SOURCE,
};
use ledger_core::EventType;
use ledger_hash::Hash;
use rust_decimal::Decimal;
use secrecy::SecretString;
use serde_json::Value;

type PayloadEdit = Box<dyn Fn(&mut Value)>;

const SECRET_NOTE: &str = "catatan-sintetis-rahasia";

struct FixedClock(DateTime<Utc>);

impl Clock for FixedClock {
    fn now(&self) -> DateTime<Utc> {
        self.0
    }
}

#[derive(Default)]
struct CounterSalt(AtomicU8);

impl SaltSource for CounterSalt {
    fn next_salt(&self) -> Result<Hash, AppError> {
        Ok([self.0.fetch_add(1, Ordering::SeqCst).wrapping_add(1); 32])
    }
}

struct FixedExport(Vec<ExportedEvent>);

impl LedgerExport for FixedExport {
    async fn export_events(&self) -> Result<Vec<ExportedEvent>, AppError> {
        Ok(self.0.clone())
    }
}

struct UntouchableExport;

impl LedgerExport for UntouchableExport {
    async fn export_events(&self) -> Result<Vec<ExportedEvent>, AppError> {
        panic!("ledger tidak boleh dibaca saat passphrase ditolak")
    }
}

struct FailingExport;

impl LedgerExport for FailingExport {
    async fn export_events(&self) -> Result<Vec<ExportedEvent>, AppError> {
        Err(AppError::Store("koneksi putus".to_string()))
    }
}

fn passphrase() -> SecretString {
    SecretString::from("bintang-pagi-sintetis".to_string())
}

fn clock() -> FixedClock {
    FixedClock(
        Utc.with_ymd_and_hms(2026, 3, 4, 5, 6, 7)
            .single()
            .unwrap_or_else(|| panic!("waktu tidak sah")),
    )
}

fn decimal(text: &str) -> Decimal {
    Decimal::from_str(text).unwrap_or_else(|error| panic!("{error}"))
}

fn draft(
    event_type: EventType,
    asset: Option<&str>,
    quantity: Option<&str>,
    amount: &str,
    day: i64,
) -> EventDraft {
    EventDraft {
        event_type,
        asset: asset.map(str::to_string),
        quantity: quantity.map(decimal),
        price_usd: quantity.map(|_| decimal("2")),
        amount_usd: decimal(amount),
        fee_usd: decimal(if quantity.is_some() { "0.10" } else { "0" }),
        note: event_type.requires_note().then(|| SECRET_NOTE.to_string()),
        reverses_seq: None,
        occurred_at: Utc
            .with_ymd_and_hms(2025, 1, 1, 0, 0, 0)
            .single()
            .unwrap_or_else(|| panic!("waktu tidak sah"))
            + Duration::days(day)
            + Duration::microseconds(123_456),
        source: MANUAL_SOURCE.to_string(),
        to_asset: None,
        to_quantity: None,
    }
}

async fn seeded_ledger() -> InMemoryLedgerStore {
    let store = InMemoryLedgerStore::default();
    let salts = CounterSalt::default();
    let drafts = [
        draft(EventType::Deposit, None, None, "1000", 0),
        draft(EventType::Buy, Some("ETH"), Some("10"), "20", 1),
        draft(EventType::Buy, Some("SOL"), Some("5"), "10", 2),
        draft(EventType::Profit, None, None, "7.5", 3),
    ];
    for event_draft in drafts {
        record_event(&store, &clock(), &salts, event_draft)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
    }
    reverse_event(
        &store,
        &clock(),
        &salts,
        3,
        "salah input".to_string(),
        Utc.with_ymd_and_hms(2025, 2, 1, 0, 0, 0)
            .single()
            .unwrap_or_else(|| panic!("waktu tidak sah")),
        MANUAL_SOURCE.to_string(),
    )
    .await
    .unwrap_or_else(|error| panic!("{error}"));
    store
}

async fn settings_with_targets() -> InMemorySettingsStore {
    let store = InMemorySettingsStore::default();
    store
        .save_settings(&Settings {
            risk_free_rate: decimal("0.0425"),
            benchmark_asset: "ETH".to_string(),
            target_allocation: BTreeMap::from([
                ("BTC".to_string(), decimal("0.5")),
                ("ETH".to_string(), decimal("0.3")),
            ]),
            backup_target: Some("D:/sinkron/backup".to_string()),
            backup_interval_hours: Some(24),
            coin_ids: BTreeMap::from([
                ("AAA".to_string(), "alpha-token".to_string()),
                ("BTC".to_string(), "bitcoin".to_string()),
            ]),
        })
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    store
}

async fn sealed_seeded_backup() -> Vec<u8> {
    create_backup(
        &seeded_ledger().await,
        &settings_with_targets().await,
        &clock(),
        &passphrase(),
    )
    .await
    .unwrap_or_else(|error| panic!("{error}"))
}

fn plaintext_json(bytes: &[u8]) -> Value {
    serde_json::from_slice(&decrypt(bytes, &passphrase()).unwrap_or_else(|error| panic!("{error}")))
        .unwrap_or_else(|error| panic!("{error}"))
}

fn reseal(payload: &Value) -> Vec<u8> {
    encrypt(
        &serde_json::to_vec(payload).unwrap_or_else(|error| panic!("{error}")),
        &passphrase(),
        KdfParams::MINIMUM,
    )
    .unwrap_or_else(|error| panic!("{error}"))
}

fn assert_quiet(error: &BackupError) {
    let text = error.to_string();
    assert!(!text.contains(SECRET_NOTE), "{text}");
    assert!(!text.contains("1000"), "{text}");
    assert!(!text.contains("0.0425"), "{text}");
}

#[tokio::test]
async fn empty_ledger_round_trips() {
    let bytes = create_backup(
        &InMemoryLedgerStore::default(),
        &InMemorySettingsStore::default(),
        &clock(),
        &passphrase(),
    )
    .await
    .unwrap();
    let payload = open_backup(&bytes, &passphrase()).unwrap();
    assert_eq!(payload.format_version, PAYLOAD_FORMAT_VERSION);
    assert_eq!(payload.created_at, clock().0);
    assert_eq!(payload.event_count, 0);
    assert_eq!(payload.head_seq, None);
    assert_eq!(payload.head_hash, None);
    assert!(payload.exported_events().is_empty());
    assert_eq!(payload.settings(), Settings::default());
}

#[tokio::test]
async fn ledger_with_reversal_and_targets_round_trips() {
    let ledger = seeded_ledger().await;
    let settings = settings_with_targets().await;
    let bytes = create_backup(&ledger, &settings, &clock(), &passphrase())
        .await
        .unwrap();
    let payload = open_backup(&bytes, &passphrase()).unwrap();

    assert_eq!(
        payload.exported_events(),
        ledger.export_events().await.unwrap()
    );
    assert_eq!(payload.settings(), settings.load_settings().await.unwrap());
    let (head_seq, head_hash) = verify_history(&ledger).await.unwrap().unwrap();
    assert_eq!(payload.event_count, 5);
    assert_eq!(payload.head_seq, Some(head_seq));
    assert_eq!(payload.head_hash, Some(head_hash));
    assert_eq!(
        payload.exported_events()[4].stored_event.event.reverses_seq,
        Some(3)
    );
}

#[tokio::test]
async fn two_backups_of_the_same_ledger_differ() {
    let ledger = seeded_ledger().await;
    let settings = settings_with_targets().await;
    let first = create_backup(&ledger, &settings, &clock(), &passphrase())
        .await
        .unwrap();
    let second = create_backup(&ledger, &settings, &clock(), &passphrase())
        .await
        .unwrap();
    assert_ne!(first, second);
    assert_eq!(first.len(), second.len());
    assert_ne!(first[17..45], second[17..45]);
    assert_eq!(
        open_backup(&first, &passphrase()).unwrap(),
        open_backup(&second, &passphrase()).unwrap()
    );
}

#[tokio::test]
async fn wrong_passphrase_opens_nothing() {
    let bytes = sealed_seeded_backup().await;
    let wrong = SecretString::from("bintang-pagi-sintetiz".to_string());
    assert_eq!(
        open_backup(&bytes, &wrong).unwrap_err(),
        BackupError::Decrypt
    );
}

#[tokio::test]
async fn edited_events_under_valid_encryption_fail_chain_verification() {
    let original = plaintext_json(&sealed_seeded_backup().await);
    let edits: Vec<PayloadEdit> = vec![
        Box::new(|payload| payload["events"][1]["event"]["amount_usd"] = "21".into()),
        Box::new(|payload| payload["events"][3]["event"]["note"] = "diubah".into()),
        Box::new(|payload| payload["events"][2]["event"]["asset"] = "BTC".into()),
        Box::new(|payload| payload["events"][0]["salt"][0] = 99.into()),
        Box::new(|payload| payload["events"][2]["leaf_hash"][31] = 0.into()),
        Box::new(|payload| payload["events"][4]["event"]["reverses_seq"] = 2.into()),
        Box::new(|payload| {
            let events = payload["events"].as_array_mut().unwrap();
            events.swap(1, 2);
        }),
        Box::new(|payload| {
            let events = payload["events"].as_array_mut().unwrap();
            events.remove(2);
            payload["event_count"] = 4.into();
        }),
        Box::new(|payload| payload["events"][1]["hash_version"] = 1.into()),
        Box::new(|payload| payload["events"][1]["hash_version"] = 3.into()),
        Box::new(|payload| payload["events"][1]["hash_version"] = 0.into()),
    ];
    for (index, edit) in edits.iter().enumerate() {
        let mut payload = original.clone();
        edit(&mut payload);
        let error = open_backup(&reseal(&payload), &passphrase()).unwrap_err();
        assert!(
            matches!(error, BackupError::ChainBroken(_)),
            "edit {index}: {error:?}"
        );
        assert_quiet(&error);
    }
}

#[tokio::test]
async fn summary_fields_must_match_the_verified_chain() {
    let original = plaintext_json(&sealed_seeded_backup().await);
    let edits: Vec<PayloadEdit> = vec![
        Box::new(|payload| payload["event_count"] = 4.into()),
        Box::new(|payload| payload["event_count"] = 6.into()),
        Box::new(|payload| payload["head_seq"] = 4.into()),
        Box::new(|payload| payload["head_seq"] = Value::Null),
        Box::new(|payload| payload["head_hash"][0] = 7.into()),
        Box::new(|payload| payload["head_hash"] = Value::Null),
        Box::new(|payload| payload["settings"]["benchmark_asset"] = "USDT".into()),
        Box::new(|payload| payload["settings"]["target_allocation"]["SOL"] = "0.9".into()),
        Box::new(|payload| payload["settings"]["risk_free_rate"] = "1.5".into()),
        Box::new(|payload| payload["settings"]["coin_ids"]["AAA"] = "../coins/list".into()),
        Box::new(|payload| payload["settings"]["coin_ids"]["USDT"] = "tether".into()),
        Box::new(|payload| payload["settings"]["coin_ids"] = Value::Array(Vec::new())),
        Box::new(|payload| payload["settings"]["coin_ids"]["AAA"] = 7.into()),
        Box::new(|payload| payload["settings"]["coin_id_map"] = Value::Object(Default::default())),
        Box::new(|payload| payload["unexpected"] = true.into()),
        Box::new(|payload| payload["events"][0]["extra"] = 1.into()),
        Box::new(|payload| {
            payload.as_object_mut().unwrap().remove("settings");
        }),
        Box::new(|payload| payload["events"] = "bukan daftar".into()),
    ];
    for (index, edit) in edits.iter().enumerate() {
        let mut payload = original.clone();
        edit(&mut payload);
        let error = open_backup(&reseal(&payload), &passphrase()).unwrap_err();
        assert!(
            matches!(error, BackupError::Malformed(_)),
            "edit {index}: {error:?}"
        );
        assert_quiet(&error);
    }
}

#[tokio::test]
async fn non_json_and_future_payloads_are_rejected() {
    for plaintext in [&b""[..], b"bukan json", b"[]", b"null"] {
        let bytes = encrypt(plaintext, &passphrase(), KdfParams::MINIMUM).unwrap();
        assert!(matches!(
            open_backup(&bytes, &passphrase()).unwrap_err(),
            BackupError::Malformed(_)
        ));
    }
    let mut payload = plaintext_json(&sealed_seeded_backup().await);
    payload["format_version"] = 2.into();
    assert_eq!(
        open_backup(&reseal(&payload), &passphrase()).unwrap_err(),
        BackupError::UnsupportedVersion(2)
    );
}

#[tokio::test]
async fn create_backup_refuses_a_tampered_ledger() {
    let mut events = seeded_ledger().await.export_events().await.unwrap();
    events[2].stored_event.event.note = Some("diubah diam-diam".to_string());
    let error = create_backup(
        &FixedExport(events),
        &InMemorySettingsStore::default(),
        &clock(),
        &passphrase(),
    )
    .await
    .unwrap_err();
    assert!(matches!(error, BackupError::ChainBroken(_)), "{error:?}");

    let mut events = seeded_ledger().await.export_events().await.unwrap();
    events[0].hash_version = 1;
    let error = create_backup(
        &FixedExport(events),
        &InMemorySettingsStore::default(),
        &clock(),
        &passphrase(),
    )
    .await
    .unwrap_err();
    assert!(matches!(error, BackupError::ChainBroken(_)), "{error:?}");

    let mut events = seeded_ledger().await.export_events().await.unwrap();
    events[0].hash_version = 3;
    let error = create_backup(
        &FixedExport(events),
        &InMemorySettingsStore::default(),
        &clock(),
        &passphrase(),
    )
    .await
    .unwrap_err();
    assert!(matches!(error, BackupError::ChainBroken(_)), "{error:?}");

    let mut events = seeded_ledger().await.export_events().await.unwrap();
    events.remove(1);
    let error = create_backup(
        &FixedExport(events),
        &InMemorySettingsStore::default(),
        &clock(),
        &passphrase(),
    )
    .await
    .unwrap_err();
    assert!(matches!(error, BackupError::ChainBroken(_)), "{error:?}");
}

#[tokio::test]
async fn create_backup_checks_the_passphrase_before_reading() {
    let error = create_backup(
        &UntouchableExport,
        &InMemorySettingsStore::default(),
        &clock(),
        &SecretString::from("pendek".to_string()),
    )
    .await
    .unwrap_err();
    assert_eq!(error, BackupError::PassphraseTooShort);
}

#[tokio::test]
async fn create_backup_reports_store_failures() {
    let error = create_backup(
        &FailingExport,
        &InMemorySettingsStore::default(),
        &clock(),
        &passphrase(),
    )
    .await
    .unwrap_err();
    assert!(matches!(error, BackupError::Source(_)), "{error:?}");
}

#[tokio::test]
async fn payload_version_zero_or_missing_is_rejected() {
    let original = plaintext_json(&sealed_seeded_backup().await);
    let mut zero = original.clone();
    zero["format_version"] = 0.into();
    assert_eq!(
        open_backup(&reseal(&zero), &passphrase()).unwrap_err(),
        BackupError::UnsupportedVersion(0)
    );
    let mut missing = original;
    missing.as_object_mut().unwrap().remove("format_version");
    let error = open_backup(&reseal(&missing), &passphrase()).unwrap_err();
    assert!(matches!(error, BackupError::Malformed(_)), "{error:?}");
    assert_quiet(&error);
}

#[tokio::test]
async fn settings_without_optional_values_round_trip() {
    let settings_store = InMemorySettingsStore::default();
    let sparse = Settings {
        risk_free_rate: decimal("0.01"),
        benchmark_asset: "SOL".to_string(),
        target_allocation: BTreeMap::new(),
        backup_target: None,
        backup_interval_hours: None,
        coin_ids: BTreeMap::new(),
    };
    settings_store.save_settings(&sparse).await.unwrap();
    let bytes = create_backup(
        &seeded_ledger().await,
        &settings_store,
        &clock(),
        &passphrase(),
    )
    .await
    .unwrap();
    assert_eq!(
        open_backup(&bytes, &passphrase()).unwrap().settings(),
        sparse
    );
}

#[tokio::test]
async fn debug_output_never_shows_notes_amounts_or_settings() {
    let payload = open_backup(&sealed_seeded_backup().await, &passphrase()).unwrap();
    let rendered = [
        format!("{payload:?}"),
        format!("{:?}", payload.events),
        format!("{:?}", payload.settings),
    ];
    for text in &rendered {
        for secret in [
            SECRET_NOTE,
            "1000",
            "0.0425",
            "0.5",
            "sinkron",
            "ETH",
            "AAA",
            "alpha-token",
            "bitcoin",
        ] {
            assert!(!text.contains(secret), "{secret} bocor: {text}");
        }
    }
    assert!(rendered[0].contains("event_count: 5"), "{}", rendered[0]);
    assert!(rendered[0].contains("head_seq: Some(5)"), "{}", rendered[0]);
    assert!(rendered[2].contains("coin_id_count: 2"), "{}", rendered[2]);
}

#[tokio::test]
async fn payloads_written_before_coin_ids_existed_still_open() {
    let mut legacy = plaintext_json(&sealed_seeded_backup().await);
    assert_eq!(
        legacy["settings"]["coin_ids"]["AAA"],
        Value::from("alpha-token")
    );
    legacy["settings"]
        .as_object_mut()
        .unwrap()
        .remove("coin_ids");

    let payload = open_backup(&reseal(&legacy), &passphrase()).unwrap();

    let expected = Settings {
        coin_ids: BTreeMap::new(),
        ..settings_with_targets().await.load_settings().await.unwrap()
    };
    assert_eq!(payload.settings(), expected);
    assert_eq!(payload.event_count, 5);
}
