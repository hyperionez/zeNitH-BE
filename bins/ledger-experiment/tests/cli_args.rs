use ledger_app::{AnchorCycleOutcome, AppError, InMemoryExperimentStore, SaltSource, SystemClock};
use ledger_experiment::{
    describe_outcome, parse_args, record, verify, Command, RecordArguments, USAGE,
};
use ledger_hash::{ExperimentKind, Hash};
use uuid::Uuid;

struct FixedSalt(Hash);

impl SaltSource for FixedSalt {
    fn next_salt(&self) -> Result<Hash, AppError> {
        Ok(self.0)
    }
}

fn strings(items: &[&str]) -> Vec<String> {
    items.iter().map(|item| (*item).to_string()).collect()
}

fn hex_64(byte: u8) -> String {
    format!("{byte:02x}").repeat(32)
}

#[test]
fn parse_args_accepts_record_with_and_without_0x_and_optional_testset_hash() {
    let protocol_hex = hex_64(0xab);
    let testset_hex = hex_64(0xcd);

    let without_prefix = parse_args(&strings(&[
        "record",
        "--experiment-id",
        "r1-rlvr-001",
        "--kind",
        "preregistration",
        "--protocol-hash",
        &protocol_hex,
        "--git-commit",
        "0123456789abcdef",
        "--note",
        "initial run",
    ]))
    .unwrap_or_else(|error| panic!("expected ok: {error}"));

    assert_eq!(
        without_prefix,
        Command::Record(RecordArguments {
            experiment_id: "r1-rlvr-001".to_string(),
            kind: ExperimentKind::Preregistration,
            protocol_hash: [0xab; 32],
            testset_hash: None,
            git_commit: "0123456789abcdef".to_string(),
            note: "initial run".to_string(),
        })
    );

    let with_prefix_and_reordered = parse_args(&strings(&[
        "record",
        "--note",
        "amended",
        "--testset-hash",
        &format!("0x{}", testset_hex.to_uppercase()),
        "--git-commit",
        "v0.13.0",
        "--protocol-hash",
        &format!("0x{protocol_hex}"),
        "--kind",
        "amendment",
        "--experiment-id",
        "r1-rlvr-001",
    ]))
    .unwrap_or_else(|error| panic!("expected ok: {error}"));

    assert_eq!(
        with_prefix_and_reordered,
        Command::Record(RecordArguments {
            experiment_id: "r1-rlvr-001".to_string(),
            kind: ExperimentKind::Amendment,
            protocol_hash: [0xab; 32],
            testset_hash: Some([0xcd; 32]),
            git_commit: "v0.13.0".to_string(),
            note: "amended".to_string(),
        })
    );

    let result_kind = parse_args(&strings(&[
        "record",
        "--experiment-id",
        "r1-rlvr-001",
        "--kind",
        "result",
        "--protocol-hash",
        &protocol_hex,
        "--git-commit",
        "abcdef01",
        "--note",
        "",
    ]))
    .unwrap_or_else(|error| panic!("expected ok: {error}"));

    assert!(matches!(
        result_kind,
        Command::Record(RecordArguments {
            kind: ExperimentKind::Result,
            testset_hash: None,
            ..
        })
    ));
}

#[test]
fn parse_args_accepts_verify_and_anchor_and_rejects_extra_args() {
    assert_eq!(parse_args(&strings(&["verify"])), Ok(Command::Verify));
    assert_eq!(parse_args(&strings(&["anchor"])), Ok(Command::Anchor));

    for bad in [
        strings(&[]),
        strings(&["unknown"]),
        strings(&["verify", "--extra"]),
        strings(&["anchor", "2"]),
    ] {
        assert_eq!(parse_args(&bad), Err(USAGE.to_string()));
    }
}

#[test]
fn parse_args_rejects_missing_duplicate_unknown_and_malformed_flags() {
    let protocol_hex = hex_64(0x11);

    let odd_args = parse_args(&strings(&["record", "--experiment-id"]));
    assert_eq!(odd_args, Err(USAGE.to_string()));

    let unknown_flag = parse_args(&strings(&[
        "record",
        "--bogus",
        "1",
        "--experiment-id",
        "r1-rlvr-001",
        "--kind",
        "result",
        "--protocol-hash",
        &protocol_hex,
        "--git-commit",
        "abc123",
        "--note",
        "n",
    ]));
    assert_eq!(unknown_flag, Err(USAGE.to_string()));

    let duplicate_flag = parse_args(&strings(&[
        "record",
        "--experiment-id",
        "r1-rlvr-001",
        "--experiment-id",
        "r1-rlvr-002",
        "--kind",
        "result",
        "--protocol-hash",
        &protocol_hex,
        "--git-commit",
        "abc123",
        "--note",
        "n",
    ]));
    assert_eq!(
        duplicate_flag,
        Err("--experiment-id diberikan dua kali".to_string())
    );

    let missing_cases = [
        (
            "--experiment-id",
            strings(&[
                "record",
                "--kind",
                "result",
                "--protocol-hash",
                &protocol_hex,
                "--git-commit",
                "abc123",
                "--note",
                "n",
            ]),
        ),
        (
            "--kind",
            strings(&[
                "record",
                "--experiment-id",
                "r1-rlvr-001",
                "--protocol-hash",
                &protocol_hex,
                "--git-commit",
                "abc123",
                "--note",
                "n",
            ]),
        ),
        (
            "--protocol-hash",
            strings(&[
                "record",
                "--experiment-id",
                "r1-rlvr-001",
                "--kind",
                "result",
                "--git-commit",
                "abc123",
                "--note",
                "n",
            ]),
        ),
        (
            "--git-commit",
            strings(&[
                "record",
                "--experiment-id",
                "r1-rlvr-001",
                "--kind",
                "result",
                "--protocol-hash",
                &protocol_hex,
                "--note",
                "n",
            ]),
        ),
        (
            "--note",
            strings(&[
                "record",
                "--experiment-id",
                "r1-rlvr-001",
                "--kind",
                "result",
                "--protocol-hash",
                &protocol_hex,
                "--git-commit",
                "abc123",
            ]),
        ),
    ];
    for (flag, args) in missing_cases {
        assert_eq!(parse_args(&args), Err(format!("{flag} wajib diisi")));
    }

    let bad_kind = parse_args(&strings(&[
        "record",
        "--experiment-id",
        "r1-rlvr-001",
        "--kind",
        "invalid_kind",
        "--protocol-hash",
        &protocol_hex,
        "--git-commit",
        "abc123",
        "--note",
        "n",
    ]));
    assert_eq!(bad_kind, Err("--kind tidak dikenal".to_string()));

    let too_short = "aa".repeat(31);
    let too_long = "aa".repeat(33);
    let non_hex = format!("zz{}", "aa".repeat(31));
    let upper_prefix = format!("0X{protocol_hex}");
    let double_prefix = format!("0x0x{protocol_hex}");

    for bad_hash in [
        &too_short,
        &too_long,
        &non_hex,
        &upper_prefix,
        &double_prefix,
    ] {
        let bad_protocol = parse_args(&strings(&[
            "record",
            "--experiment-id",
            "r1-rlvr-001",
            "--kind",
            "result",
            "--protocol-hash",
            bad_hash,
            "--git-commit",
            "abc123",
            "--note",
            "n",
        ]));
        assert_eq!(
            bad_protocol,
            Err("--protocol-hash harus 64 digit hex".to_string())
        );

        let bad_testset = parse_args(&strings(&[
            "record",
            "--experiment-id",
            "r1-rlvr-001",
            "--kind",
            "result",
            "--protocol-hash",
            &protocol_hex,
            "--testset-hash",
            bad_hash,
            "--git-commit",
            "abc123",
            "--note",
            "n",
        ]));
        assert_eq!(
            bad_testset,
            Err("--testset-hash harus 64 digit hex".to_string())
        );
    }
}

#[tokio::test]
async fn record_verify_and_describe_outcome_format_expected_cli_reports() {
    let store = InMemoryExperimentStore::default();
    let empty_report = verify(&store)
        .await
        .unwrap_or_else(|error| panic!("empty verify failed: {error}"));
    assert_eq!(empty_report, "records 0\nhead_hash -\n");

    let record_id = Uuid::from_u128(555);
    let report = record(
        &store,
        &SystemClock,
        &FixedSalt([0x22; 32]),
        record_id,
        RecordArguments {
            experiment_id: "r1-cli-001".to_string(),
            kind: ExperimentKind::Preregistration,
            protocol_hash: [0x33; 32],
            testset_hash: None,
            git_commit: "abc1234".to_string(),
            note: "cli test".to_string(),
        },
    )
    .await
    .unwrap_or_else(|error| panic!("record failed: {error}"));
    assert!(report.contains("seq 1\n"));
    assert!(report.contains(&format!("record_id {record_id}\n")));
    assert!(report.contains("leaf_hash 0x"));
    assert!(report.contains("chain_hash 0x"));

    let verified = verify(&store)
        .await
        .unwrap_or_else(|error| panic!("verify failed: {error}"));
    assert!(verified.starts_with("records 1\nhead_hash 0x"));

    assert_eq!(
        describe_outcome(&AnchorCycleOutcome::NothingToAnchor {
            synced_batches: 0,
            last_batch_id: 2,
            last_to_seq: 5,
        }),
        "nothing_to_anchor last_batch 2 last_seq 5 synced 0\n"
    );
    assert_eq!(
        describe_outcome(&AnchorCycleOutcome::Submitted {
            batch_id: 3,
            tx_hash: [0x11; 32],
            synced_batches: 1,
        }),
        format!("submitted batch 3 tx 0x{} synced 1\n", "11".repeat(32))
    );
    assert_eq!(
        describe_outcome(&AnchorCycleOutcome::Confirmed {
            batch_id: 4,
            from_seq: 6,
            to_seq: 9,
            block_number: 42,
            synced_batches: 0,
        }),
        "confirmed batch 4 seq 6-9 block 42 synced 0\n"
    );
}
