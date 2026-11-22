use std::collections::HashSet;

use aes_gcm::aead::{Aead, Payload};
use aes_gcm::{Aes256Gcm, KeyInit, Nonce};
use argon2::{Algorithm, Argon2, Params, Version};
use backup::{
    decrypt, encrypt, BackupError, KdfParams, FILE_FORMAT_VERSION, HEADER_BYTES, MAGIC,
    MIN_PASSPHRASE_CHARS,
};
use secrecy::SecretString;

const FAST_PARAMS: KdfParams = KdfParams::MINIMUM;
const PLAINTEXT: &[u8] = b"{\"isi\":\"payload sintetis untuk test\"}";

fn passphrase(text: &str) -> SecretString {
    SecretString::from(text.to_string())
}

fn correct_passphrase() -> SecretString {
    passphrase("kuda-laut-ungu-42")
}

fn sealed() -> Vec<u8> {
    encrypt(PLAINTEXT, &correct_passphrase(), FAST_PARAMS).unwrap_or_else(|error| panic!("{error}"))
}

fn header_with_params(memory_kib: u32, iterations: u32, parallelism: u32) -> Vec<u8> {
    let mut bytes = sealed();
    bytes[5..9].copy_from_slice(&memory_kib.to_le_bytes());
    bytes[9..13].copy_from_slice(&iterations.to_le_bytes());
    bytes[13..17].copy_from_slice(&parallelism.to_le_bytes());
    bytes
}

#[test]
fn round_trip_returns_the_plaintext() {
    let bytes = sealed();
    assert_eq!(&bytes[..4], &MAGIC);
    assert_eq!(bytes[4], 1);
    assert_eq!(bytes.len(), HEADER_BYTES + PLAINTEXT.len() + 16);
    let plaintext = decrypt(&bytes, &correct_passphrase()).unwrap();
    assert_eq!(plaintext.as_slice(), PLAINTEXT);
}

#[test]
fn header_records_the_kdf_parameters() {
    let bytes = encrypt(PLAINTEXT, &correct_passphrase(), KdfParams::DEFAULT).unwrap();
    assert_eq!(&bytes[5..9], &65_536u32.to_le_bytes());
    assert_eq!(&bytes[9..13], &3u32.to_le_bytes());
    assert_eq!(&bytes[13..17], &1u32.to_le_bytes());
    assert_eq!(
        decrypt(&bytes, &correct_passphrase()).unwrap().as_slice(),
        PLAINTEXT
    );
}

#[test]
fn empty_plaintext_round_trips() {
    let bytes = encrypt(b"", &correct_passphrase(), FAST_PARAMS).unwrap();
    assert_eq!(bytes.len(), HEADER_BYTES + 16);
    assert!(decrypt(&bytes, &correct_passphrase()).unwrap().is_empty());
}

#[test]
fn wrong_passphrase_is_a_plain_decrypt_error() {
    let bytes = sealed();
    for wrong in [
        "kuda-laut-ungu-43",
        "Kuda-laut-ungu-42",
        "kuda-laut-ungu-42 ",
        "passphrase-lain-sama-sekali",
    ] {
        assert_eq!(
            decrypt(&bytes, &passphrase(wrong)).unwrap_err(),
            BackupError::Decrypt
        );
    }
}

#[test]
fn flipping_any_single_byte_is_rejected() {
    let bytes = sealed();
    for index in 0..bytes.len() {
        let mut tampered = bytes.clone();
        tampered[index] ^= 0x01;
        let error = decrypt(&tampered, &correct_passphrase()).unwrap_err();
        let expected_kinds: &[BackupError] = match index {
            0..=3 => &[BackupError::BadMagic],
            4 => &[BackupError::UnsupportedVersion(0)],
            5..=16 => &[BackupError::Decrypt, BackupError::ParamsOutOfBounds],
            _ => &[BackupError::Decrypt],
        };
        assert!(
            expected_kinds.contains(&error),
            "byte {index}: error tidak terduga {error:?}"
        );
    }
}

#[test]
fn every_bit_of_the_salt_nonce_and_tag_matters() {
    let bytes = sealed();
    let last = bytes.len() - 1;
    for index in [17, 32, 33, 44, 45, last - 15, last] {
        for bit in 0..8 {
            let mut tampered = bytes.clone();
            tampered[index] ^= 1 << bit;
            assert_eq!(
                decrypt(&tampered, &correct_passphrase()).unwrap_err(),
                BackupError::Decrypt,
                "byte {index} bit {bit}"
            );
        }
    }
}

#[test]
fn truncated_and_empty_files_are_rejected() {
    let bytes = sealed();
    assert_eq!(
        decrypt(&[], &correct_passphrase()).unwrap_err(),
        BackupError::BadMagic
    );
    assert_eq!(
        decrypt(&bytes[..3], &correct_passphrase()).unwrap_err(),
        BackupError::BadMagic
    );
    for length in [4, 5, 17, HEADER_BYTES, HEADER_BYTES + 15] {
        assert!(
            matches!(
                decrypt(&bytes[..length], &correct_passphrase()).unwrap_err(),
                BackupError::Malformed(_)
            ),
            "panjang {length}"
        );
    }
    for length in [HEADER_BYTES + 16, bytes.len() - 1] {
        assert_eq!(
            decrypt(&bytes[..length], &correct_passphrase()).unwrap_err(),
            BackupError::Decrypt,
            "panjang {length}"
        );
    }
    let mut extended = bytes.clone();
    extended.push(0);
    assert_eq!(
        decrypt(&extended, &correct_passphrase()).unwrap_err(),
        BackupError::Decrypt
    );
}

#[test]
fn unknown_magic_and_version_are_named() {
    let mut foreign = sealed();
    foreign[..4].copy_from_slice(b"PK\x03\x04");
    assert_eq!(
        decrypt(&foreign, &correct_passphrase()).unwrap_err(),
        BackupError::BadMagic
    );
    let mut future = sealed();
    future[4] = 2;
    assert_eq!(
        decrypt(&future, &correct_passphrase()).unwrap_err(),
        BackupError::UnsupportedVersion(2)
    );
}

#[test]
fn out_of_bounds_params_are_rejected() {
    let cases = [
        (u32::MAX, 3, 1),
        (1_048_577, 1, 1),
        (262_145, 1, 1),
        (19_455, 1, 1),
        (0, 1, 1),
        (65_536, 0, 1),
        (65_536, 11, 1),
        (65_536, u32::MAX, 1),
        (65_536, 3, 0),
        (65_536, 3, 5),
        (u32::MAX, u32::MAX, u32::MAX),
    ];
    for (memory_kib, iterations, parallelism) in cases {
        let bytes = header_with_params(memory_kib, iterations, parallelism);
        assert_eq!(
            decrypt(&bytes, &correct_passphrase()).unwrap_err(),
            BackupError::ParamsOutOfBounds,
            "m={memory_kib} t={iterations} p={parallelism}"
        );
    }
}

#[test]
fn encrypt_refuses_out_of_bounds_params() {
    for params in [
        KdfParams {
            memory_kib: 8,
            iterations: 1,
            parallelism: 1,
        },
        KdfParams {
            memory_kib: 65_536,
            iterations: 3,
            parallelism: 8,
        },
        KdfParams {
            memory_kib: 262_145,
            iterations: 1,
            parallelism: 1,
        },
    ] {
        assert_eq!(
            encrypt(PLAINTEXT, &correct_passphrase(), params).unwrap_err(),
            BackupError::ParamsOutOfBounds
        );
    }
}

#[test]
fn boundary_params_are_accepted() {
    for params in [
        KdfParams::MINIMUM,
        KdfParams {
            memory_kib: 19_456,
            iterations: 1,
            parallelism: 4,
        },
    ] {
        let bytes = encrypt(PLAINTEXT, &correct_passphrase(), params).unwrap();
        assert_eq!(
            decrypt(&bytes, &correct_passphrase()).unwrap().as_slice(),
            PLAINTEXT
        );
    }
}

#[test]
fn short_passphrases_are_rejected_both_ways() {
    let bytes = sealed();
    let eleven = "a".repeat(MIN_PASSPHRASE_CHARS - 1);
    for short in ["", "pendek", eleven.as_str(), "ééééééééééé"] {
        assert_eq!(
            encrypt(PLAINTEXT, &passphrase(short), FAST_PARAMS).unwrap_err(),
            BackupError::PassphraseTooShort
        );
        assert_eq!(
            decrypt(&bytes, &passphrase(short)).unwrap_err(),
            BackupError::PassphraseTooShort
        );
    }
    let twelve_multibyte = "é".repeat(MIN_PASSPHRASE_CHARS);
    let bytes = encrypt(PLAINTEXT, &passphrase(&twelve_multibyte), FAST_PARAMS).unwrap();
    assert_eq!(
        decrypt(&bytes, &passphrase(&twelve_multibyte))
            .unwrap()
            .as_slice(),
        PLAINTEXT
    );
}

#[test]
fn two_encryptions_use_fresh_salt_and_nonce() {
    let first = sealed();
    let second = sealed();
    assert_ne!(first[17..33], second[17..33]);
    assert_ne!(first[33..45], second[33..45]);
    assert_ne!(first[HEADER_BYTES..], second[HEADER_BYTES..]);
}

#[test]
fn maximum_memory_is_capped_at_256_mib() {
    assert_eq!(KdfParams::MAXIMUM.memory_kib, 262_144);
    assert_eq!(KdfParams::DEFAULT.memory_kib, 65_536);
}

#[test]
fn salts_and_nonces_are_unique_across_many_encryptions() {
    let mut salts = HashSet::new();
    let mut nonces = HashSet::new();
    for _ in 0..32 {
        let bytes = sealed();
        assert!(salts.insert(bytes[17..33].to_vec()));
        assert!(nonces.insert(bytes[33..45].to_vec()));
    }
}

fn hand_sealed(aad_covers_header: bool) -> Vec<u8> {
    let params = KdfParams::MINIMUM;
    let salt = [7u8; 16];
    let nonce = [9u8; 12];
    let mut header = Vec::new();
    header.extend_from_slice(&MAGIC);
    header.push(FILE_FORMAT_VERSION);
    header.extend_from_slice(&params.memory_kib.to_le_bytes());
    header.extend_from_slice(&params.iterations.to_le_bytes());
    header.extend_from_slice(&params.parallelism.to_le_bytes());
    header.extend_from_slice(&salt);
    header.extend_from_slice(&nonce);
    assert_eq!(header.len(), HEADER_BYTES);

    let argon2_params = Params::new(
        params.memory_kib,
        params.iterations,
        params.parallelism,
        Some(32),
    )
    .unwrap_or_else(|error| panic!("{error}"));
    let mut key = [0u8; 32];
    Argon2::new(Algorithm::Argon2id, Version::V0x13, argon2_params)
        .hash_password_into(b"kuda-laut-ungu-42", &salt, &mut key)
        .unwrap_or_else(|error| panic!("{error}"));
    let aad: &[u8] = if aad_covers_header { &header } else { b"" };
    let ciphertext = Aes256Gcm::new_from_slice(&key)
        .unwrap_or_else(|error| panic!("{error}"))
        .encrypt(
            &Nonce::from(nonce),
            Payload {
                msg: PLAINTEXT,
                aad,
            },
        )
        .unwrap_or_else(|error| panic!("{error}"));
    [header, ciphertext].concat()
}

#[test]
fn hand_built_file_with_header_aad_opens() {
    assert_eq!(
        decrypt(&hand_sealed(true), &correct_passphrase())
            .unwrap()
            .as_slice(),
        PLAINTEXT
    );
}

#[test]
fn ciphertext_sealed_without_header_aad_is_rejected() {
    assert_eq!(
        decrypt(&hand_sealed(false), &correct_passphrase()).unwrap_err(),
        BackupError::Decrypt
    );
}

fn opens_with(sealing: &str, opening: &str) -> Result<Vec<u8>, BackupError> {
    let bytes = encrypt(PLAINTEXT, &passphrase(sealing), FAST_PARAMS)?;
    decrypt(&bytes, &passphrase(opening)).map(|plaintext| plaintext.to_vec())
}

#[test]
fn nfc_and_nfd_forms_of_a_passphrase_open_the_same_backup() {
    let equivalent_forms: [&[&str]; 2] = [
        &[
            "caf\u{e9}-pagi-sintetis\u{2026}",
            "cafe\u{301}-pagi-sintetis\u{2026}",
        ],
        &[
            "pha\u{1e69}-ti\u{1ec7}ng-sintetis",
            "phas\u{323}\u{307}-tie\u{323}\u{302}ng-sintetis",
            "phas\u{307}\u{323}-tie\u{302}\u{323}ng-sintetis",
        ],
    ];
    for forms in equivalent_forms {
        assert!(forms.windows(2).all(|pair| pair[0] != pair[1]));
        for sealing in forms {
            for opening in forms {
                assert_eq!(
                    opens_with(sealing, opening).unwrap().as_slice(),
                    PLAINTEXT,
                    "{sealing:?} -> {opening:?}"
                );
            }
        }
    }
    for (sealing, opening) in [
        ("\u{fb01}le-kabut-sintetis", "file-kabut-sintetis"),
        ("file-kabut-sintetis", "\u{fb01}le-kabut-sintetis"),
    ] {
        assert_eq!(
            opens_with(sealing, opening).unwrap_err(),
            BackupError::Decrypt,
            "{sealing:?} -> {opening:?}"
        );
    }
}

#[test]
fn passphrase_length_is_counted_after_nfc() {
    let bytes = sealed();
    let decomposed = "e\u{301}".repeat(MIN_PASSPHRASE_CHARS / 2);
    assert_eq!(decomposed.chars().count(), MIN_PASSPHRASE_CHARS);
    assert_eq!(
        encrypt(PLAINTEXT, &passphrase(&decomposed), FAST_PARAMS).unwrap_err(),
        BackupError::PassphraseTooShort
    );
    assert_eq!(
        decrypt(&bytes, &passphrase(&decomposed)).unwrap_err(),
        BackupError::PassphraseTooShort
    );
}
