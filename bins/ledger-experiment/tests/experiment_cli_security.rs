use std::fmt::Display;
use std::process::Command;
use std::str::FromStr;
use std::sync::atomic::{AtomicU8, Ordering};

use adapter_hyperevm::HyperEvmAnchor;
use ledger_app::{
    AnchorConfig, AppError, ContractAddress, ExperimentStore, InMemoryExperimentStore, SaltSource,
    SystemClock,
};
use ledger_experiment::{parse_args, record, verify, Command as CliCommand};
use ledger_hash::{ExperimentKind, Hash};
use secrecy::SecretString;
use uuid::Uuid;

fn must<T, E: Display>(result: Result<T, E>) -> T {
    result.unwrap_or_else(|error| panic!("{error}"))
}

#[derive(Default)]
struct CounterSalt(AtomicU8);

impl SaltSource for CounterSalt {
    fn next_salt(&self) -> Result<Hash, AppError> {
        Ok([self.0.fetch_add(1, Ordering::SeqCst).wrapping_add(1); 32])
    }
}

fn strings(items: &[&str]) -> Vec<String> {
    items.iter().map(|item| (*item).to_string()).collect()
}

#[test]
fn cli_parse_args_rejects_malformed_duplicate_unknown_and_injected_arguments() {
    let valid_hex = "a".repeat(64);
    let invalid_arg_sets = vec![
        strings(&[]),
        strings(&["delete"]),
        strings(&["truncate"]),
        strings(&["verify", "--force"]),
        strings(&["anchor", "--skip-check"]),
        strings(&["record"]),
        strings(&["record", "--experiment-id"]),
        strings(&[
            "record",
            "--experiment-id",
            "exp-01",
            "--experiment-id",
            "exp-02",
            "--kind",
            "result",
            "--protocol-hash",
            &valid_hex,
            "--git-commit",
            "abc123",
            "--note",
            "dup",
        ]),
        strings(&[
            "record",
            "--experiment-id",
            "exp-01",
            "--kind",
            "PREREGISTRATION",
            "--protocol-hash",
            &valid_hex,
            "--git-commit",
            "abc123",
            "--note",
            "bad case",
        ]),
        strings(&[
            "record",
            "--experiment-id",
            "exp-01",
            "--kind",
            "result",
            "--protocol-hash",
            "0x1234",
            "--git-commit",
            "abc123",
            "--note",
            "short hash",
        ]),
        strings(&[
            "record",
            "--experiment-id",
            "exp-01",
            "--kind",
            "result",
            "--protocol-hash",
            &format!("0X{valid_hex}"),
            "--git-commit",
            "abc123",
            "--note",
            "upper prefix",
        ]),
        strings(&[
            "record",
            "--experiment-id",
            "exp-01",
            "--kind",
            "result",
            "--protocol-hash",
            &valid_hex,
            "--testset-hash",
            "../../etc/passwd",
            "--git-commit",
            "abc123",
            "--note",
            "traversal hash",
        ]),
        strings(&[
            "record",
            "--experiment-id",
            "exp-01",
            "--kind",
            "result",
            "--protocol-hash",
            &valid_hex,
            "--git-commit",
            "abc123",
            "--note",
            "unknown flag",
            "--seq",
            "99",
        ]),
    ];

    for arguments in invalid_arg_sets {
        assert!(
            parse_args(&arguments).is_err(),
            "expected parse_args error for {arguments:?}"
        );
    }

    let valid_prefixed = strings(&[
        "record",
        "--experiment-id",
        "r1-rlvr-cli-01",
        "--kind",
        "preregistration",
        "--protocol-hash",
        &format!("0x{valid_hex}"),
        "--git-commit",
        "0123456789abcdef",
        "--note",
        "ok",
    ]);
    let parsed = must(parse_args(&valid_prefixed));
    assert!(matches!(
        parsed,
        CliCommand::Record(arguments) if arguments.kind == ExperimentKind::Preregistration
    ));
}

#[tokio::test]
async fn cli_record_and_verify_reject_invalid_fields_and_detect_tampered_chains() {
    let store = InMemoryExperimentStore::default();
    let salts = CounterSalt::default();
    let valid_hex = "b".repeat(64);

    let parse_record = |experiment_id: &str, git_commit: &str, note: &str| {
        let parsed = must(parse_args(&strings(&[
            "record",
            "--experiment-id",
            experiment_id,
            "--kind",
            "result",
            "--protocol-hash",
            &valid_hex,
            "--git-commit",
            git_commit,
            "--note",
            note,
        ])));
        match parsed {
            CliCommand::Record(arguments) => arguments,
            _ => panic!("expected Record command"),
        }
    };

    for (experiment_id, git_commit, note) in [
        ("../escape", "abc123", "ok"),
        ("exp-01", "abc;id", "ok"),
        ("exp-01", "abc123", "contains\0nul"),
    ] {
        assert!(record(
            &store,
            &SystemClock,
            &salts,
            Uuid::new_v4(),
            parse_record(experiment_id, git_commit, note),
        )
        .await
        .is_err());
    }

    let first_output = must(
        record(
            &store,
            &SystemClock,
            &salts,
            Uuid::new_v4(),
            parse_record("r1-cli-01", "abc123", "first synthetic record"),
        )
        .await,
    );
    assert!(first_output.contains("seq 1\n"));
    let verify_ok = must(verify(&store).await);
    assert!(verify_ok.starts_with("records 1\nhead_hash 0x"));

    let mut tampered_records = must(store.load_experiments().await);
    tampered_records[0].record.note = "forged success ci_low=0.5".to_string();
    let tampered_store = InMemoryExperimentStore::with_experiments(tampered_records);
    assert!(verify(&tampered_store).await.is_err());
    assert!(record(
        &tampered_store,
        &SystemClock,
        &salts,
        Uuid::new_v4(),
        parse_record("r1-cli-01", "abc123", "second after tamper"),
    )
    .await
    .is_err());
}

#[test]
fn cli_never_leaks_database_url_credentials_in_error_output() {
    let secret_token = "Sup3rS3cr3tDbP4ss987654321";
    let secret_user = "Secr3tDbUs3r987654321";
    let adversarial_urls = [
        format!("postgres://{secret_user}:{secret_token}@127.0.0.1:1/ledger"),
        format!("postgres://{secret_user}:{secret_token}@invalid host/ledger"),
        format!("http://{secret_user}:{secret_token}@127.0.0.1:5433/ledger"),
        format!("postgres://{secret_user}:{secret_token}@127.0.0.1:notaport/ledger"),
        format!("postgres://{secret_user}:pw@127.0.0.1:5433/ledger?sslmode={secret_token}"),
        format!("postgres://{secret_user}:{secret_token}@127.0.0.1:5433/postgres"),
    ];

    for (index, database_url) in adversarial_urls.iter().enumerate() {
        let output = must(
            Command::new(env!("CARGO_BIN_EXE_ledger-experiment"))
                .arg("verify")
                .env_clear()
                .env("DATABASE_URL", database_url)
                .output(),
        );
        assert!(
            !output.status.success(),
            "case {index} unexpectedly succeeded"
        );
        let stdout_text = String::from_utf8_lossy(&output.stdout);
        let stderr_text = String::from_utf8_lossy(&output.stderr);
        assert!(
            !stdout_text.contains(secret_token)
                && !stderr_text.contains(secret_token)
                && !stdout_text.contains(secret_user)
                && !stderr_text.contains(secret_user),
            "case {index} leaked DATABASE_URL secret in CLI output: stdout={stdout_text:?} stderr={stderr_text:?}"
        );
    }
}

#[test]
fn cli_missing_database_url_and_bad_args_fail_closed() {
    let missing_env = must(
        Command::new(env!("CARGO_BIN_EXE_ledger-experiment"))
            .arg("verify")
            .env_clear()
            .output(),
    );
    assert!(!missing_env.status.success());
    assert!(missing_env.stdout.is_empty());

    let bad_subcommand = must(
        Command::new(env!("CARGO_BIN_EXE_ledger-experiment"))
            .arg("drop")
            .env_clear()
            .output(),
    );
    assert!(!bad_subcommand.status.success());
    assert!(bad_subcommand.stdout.is_empty());
}

#[test]
fn signer_key_validation_never_leaks_raw_private_key() {
    let contract = must(ContractAddress::from_str(
        "0x1111111111111111111111111111111111111111",
    ));
    let config = AnchorConfig {
        rpc_url: "https://rpc.example/v1/SECRET_RPC_PATH_TOKEN_777".to_string(),
        chain_id: 998,
        contract,
        perp_indices: vec![],
    };
    let secret_signer = "not_a_key_SECRET_SIGNER_KEY_555555";
    let error =
        HyperEvmAnchor::with_signer(&config, &SecretString::from(secret_signer.to_string()))
            .err()
            .unwrap_or_else(|| panic!("invalid signer key must fail"));
    let rendered = error.to_string();
    assert!(!rendered.contains(secret_signer));
    assert!(!rendered.contains("SECRET_RPC_PATH_TOKEN_777"));
}
