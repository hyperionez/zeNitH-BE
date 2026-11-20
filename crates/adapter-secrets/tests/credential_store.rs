use adapter_secrets::{CredentialStore, SecretError};
use uuid::Uuid;

const MADE_UP_SECRET: &str = "contoh-rahasia-palsu-123";

#[test]
fn secret_bytes_never_reach_error_messages() {
    let error = SecretError::from(keyring::Error::BadEncoding(
        MADE_UP_SECRET.as_bytes().to_vec(),
    ));

    assert!(!error.to_string().contains(MADE_UP_SECRET));
    assert!(!format!("{error:?}").contains(MADE_UP_SECRET));
    assert!(!format!("{error:?}").contains(&format!("{:?}", MADE_UP_SECRET.as_bytes())));
}

#[test]
fn store_debug_shows_only_the_service() {
    let store = CredentialStore::new("zenith-test");

    assert_eq!(
        format!("{store:?}"),
        "CredentialStore { service: \"zenith-test\" }"
    );
}

#[test]
#[ignore = "menyentuh penyimpanan kredensial OS, jalankan lokal dengan --ignored"]
fn round_trip_against_os_store() {
    let store = CredentialStore::new("zenith-test");
    let account = format!("round-trip-{}", Uuid::new_v4().simple());

    assert_eq!(store.read(&account).unwrap(), None);
    store.write(&account, MADE_UP_SECRET).unwrap();
    assert_eq!(
        store.read(&account).unwrap().as_deref(),
        Some(MADE_UP_SECRET)
    );
    store.write(&account, "nilai-palsu-kedua").unwrap();
    assert_eq!(
        store.read(&account).unwrap().as_deref(),
        Some("nilai-palsu-kedua")
    );
    store.delete(&account).unwrap();
    assert_eq!(store.read(&account).unwrap(), None);
    store.delete(&account).unwrap();
}
