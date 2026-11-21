use adapter_secrets::{CredentialStore, ExposeSecret, SecretError, SecretString};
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

    let read_secret = |account: &str| {
        store
            .read(account)
            .unwrap()
            .map(|secret| secret.expose_secret().to_string())
    };

    assert_eq!(read_secret(&account), None);
    store
        .write(&account, &SecretString::from(MADE_UP_SECRET))
        .unwrap();
    assert_eq!(read_secret(&account).as_deref(), Some(MADE_UP_SECRET));
    store
        .write(&account, &SecretString::from("nilai-palsu-kedua"))
        .unwrap();
    assert_eq!(read_secret(&account).as_deref(), Some("nilai-palsu-kedua"));
    store.delete(&account).unwrap();
    assert_eq!(read_secret(&account), None);
    store.delete(&account).unwrap();
}

#[test]
fn secret_values_are_redacted_in_debug_output() {
    let secret = SecretString::from(MADE_UP_SECRET);

    assert!(!format!("{secret:?}").contains(MADE_UP_SECRET));
    assert_eq!(secret.expose_secret(), MADE_UP_SECRET);
}
