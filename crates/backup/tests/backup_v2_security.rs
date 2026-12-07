use std::fmt::Display;
use std::str::FromStr;
use std::sync::atomic::{AtomicU8, Ordering};

use backup::{create_backup, decrypt, encrypt, open_backup, BackupError, KdfParams};
use chrono::{DateTime, Duration, TimeZone, Utc};
use ledger_app::{
    record_event, AppError, Clock, EventDraft, ExportedEvent, InMemoryLedgerStore,
    InMemorySettingsStore, LedgerExport, LedgerStore, SaltSource, StoredEvent, MANUAL_SOURCE,
};
use ledger_core::{Event, EventType};
use ledger_hash::{
    canonical_payload_for_version, chain_hash, leaf_hash, Hash, GENESIS_HASH, HASH_VERSION_V1,
};
use rust_decimal::Decimal;
use secrecy::SecretString;
use serde_json::Value;
use uuid::Uuid;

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

fn must<T, E: Display>(result: Result<T, E>) -> T {
    result.unwrap_or_else(|error| panic!("{error}"))
}

fn decimal(text: &str) -> Decimal {
    must(Decimal::from_str(text))
}

fn passphrase() -> SecretString {
    SecretString::from("sandi-cadangan-sintetis".to_string())
}

fn base_time() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 5, 1, 8, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("invalid timestamp"))
}

fn clock() -> FixedClock {
    FixedClock(base_time())
}

fn sealed_v1(event: Event, previous: &Hash, seed: u8) -> StoredEvent {
    let salt = [seed; 32];
    let payload = must(canonical_payload_for_version(&event, HASH_VERSION_V1));
    let leaf = leaf_hash(&salt, &payload);
    StoredEvent {
        event,
        salt,
        leaf_hash: leaf,
        chain_hash: chain_hash(previous, &leaf),
        hash_version: HASH_VERSION_V1,
    }
}

async fn mixed_store() -> InMemoryLedgerStore {
    let store = InMemoryLedgerStore::default();
    let deposit = Event {
        seq: 1,
        event_type: EventType::Deposit,
        asset: None,
        quantity: None,
        price_usd: None,
        amount_usd: decimal("5000"),
        fee_usd: Decimal::ZERO,
        note: None,
        reverses_seq: None,
        event_id: Some(Uuid::from_u128(1)),
        occurred_at: Some(base_time()),
        recorded_at: Some(base_time()),
        source: Some(MANUAL_SOURCE.to_string()),
        to_asset: None,
        to_quantity: None,
    };
    let buy = Event {
        seq: 2,
        event_type: EventType::Buy,
        asset: Some("ETH".to_string()),
        quantity: Some(decimal("2")),
        price_usd: Some(decimal("1000")),
        amount_usd: decimal("2000"),
        fee_usd: decimal("1"),
        note: None,
        reverses_seq: None,
        event_id: Some(Uuid::from_u128(2)),
        occurred_at: Some(base_time() + Duration::hours(1)),
        recorded_at: Some(base_time() + Duration::hours(1)),
        source: Some(MANUAL_SOURCE.to_string()),
        to_asset: None,
        to_quantity: None,
    };
    let first = sealed_v1(deposit, &GENESIS_HASH, 11);
    let second = sealed_v1(buy, &first.chain_hash, 12);
    must(store.append_with(move |_| Ok(first)).await);
    must(store.append_with(move |_| Ok(second)).await);

    let salt = CounterSalt::default();
    let swap_draft = EventDraft {
        event_type: EventType::Swap,
        asset: Some("ETH".to_string()),
        quantity: Some(decimal("1")),
        price_usd: None,
        amount_usd: decimal("1200"),
        fee_usd: decimal("2.4"),
        note: Some("swap uji".to_string()),
        reverses_seq: None,
        occurred_at: base_time() + Duration::hours(2),
        source: MANUAL_SOURCE.to_string(),
        to_asset: Some("牛来".to_string()),
        to_quantity: Some(decimal("100.5")),
    };
    must(record_event(&store, &clock(), &salt, swap_draft).await);
    let follow_buy = EventDraft {
        event_type: EventType::Buy,
        asset: Some("BTC".to_string()),
        quantity: Some(decimal("0.01")),
        price_usd: Some(decimal("50000")),
        amount_usd: decimal("500"),
        fee_usd: decimal("0.5"),
        note: None,
        reverses_seq: None,
        occurred_at: base_time() + Duration::hours(3),
        source: MANUAL_SOURCE.to_string(),
        to_asset: None,
        to_quantity: None,
    };
    must(record_event(&store, &clock(), &salt, follow_buy).await);
    store
}

fn reencrypt_edited(original: &[u8], edit: impl FnOnce(&mut Value)) -> Vec<u8> {
    let plaintext = must(decrypt(original, &passphrase()));
    let mut json_payload: Value = must(serde_json::from_slice(&plaintext));
    edit(&mut json_payload);
    let rewritten = must(serde_json::to_vec(&json_payload));
    must(encrypt(&rewritten, &passphrase(), KdfParams::MINIMUM))
}

#[tokio::test]
async fn tampered_hash_version_in_encrypted_backup_fails_with_chain_broken() {
    let store = mixed_store().await;
    let settings = InMemorySettingsStore::default();
    let sealed = must(create_backup(&store, &settings, &clock(), &passphrase()).await);
    assert!(open_backup(&sealed, &passphrase()).is_ok());

    let cases: [(&str, usize, u32); 6] = [
        ("downgrade swap v2 to v1", 2, 1),
        ("downgrade buy v2 to v1", 3, 1),
        ("upgrade buy v1 to v2", 1, 2),
        ("version zero", 2, 0),
        ("version three", 2, 3),
        ("version ninety nine", 0, 99),
    ];
    for (label, index, forged_version) in cases {
        let forged = reencrypt_edited(&sealed, |payload| {
            payload["events"][index]["hash_version"] = Value::from(forged_version);
        });
        assert!(
            matches!(
                open_backup(&forged, &passphrase()),
                Err(BackupError::ChainBroken(_))
            ),
            "{label}"
        );
    }
}

#[tokio::test]
async fn editing_to_quantity_or_to_asset_in_encrypted_backup_fails_with_chain_broken() {
    let store = mixed_store().await;
    let settings = InMemorySettingsStore::default();
    let sealed = must(create_backup(&store, &settings, &clock(), &passphrase()).await);

    let edited_to_quantity = reencrypt_edited(&sealed, |payload| {
        payload["events"][2]["event"]["to_quantity"] = Value::from("100.500000000000000001");
    });
    assert!(matches!(
        open_backup(&edited_to_quantity, &passphrase()),
        Err(BackupError::ChainBroken(_))
    ));

    let edited_to_asset = reencrypt_edited(&sealed, |payload| {
        payload["events"][2]["event"]["to_asset"] = Value::from("牛來");
    });
    assert!(matches!(
        open_backup(&edited_to_asset, &passphrase()),
        Err(BackupError::ChainBroken(_))
    ));

    let injected_on_legacy = reencrypt_edited(&sealed, |payload| {
        payload["events"][1]["event"]["to_asset"] = Value::from("BTC");
    });
    assert!(matches!(
        open_backup(&injected_on_legacy, &passphrase()),
        Err(BackupError::ChainBroken(_))
    ));
}

#[tokio::test]
async fn create_backup_refuses_forged_hash_version_or_tampered_swap_export() {
    let store = mixed_store().await;
    let settings = InMemorySettingsStore::default();
    let exported = must(store.export_events().await);

    for bad_version in [0_u32, 1, 3] {
        let mut forged = exported.clone();
        forged[2].hash_version = bad_version;
        assert!(matches!(
            create_backup(&FixedExport(forged), &settings, &clock(), &passphrase()).await,
            Err(BackupError::ChainBroken(_))
        ));
    }

    let mut altered_qty = exported;
    altered_qty[2].stored_event.event.to_quantity = Some(decimal("100.6"));
    assert!(matches!(
        create_backup(
            &FixedExport(altered_qty),
            &settings,
            &clock(),
            &passphrase()
        )
        .await,
        Err(BackupError::ChainBroken(_))
    ));
}
