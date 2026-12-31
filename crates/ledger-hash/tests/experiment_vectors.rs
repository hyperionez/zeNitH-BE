use chrono::{DateTime, TimeZone, Utc};
use ledger_hash::{
    canonical_experiment_payload, chain_hash, leaf_hash, merkle_proof, merkle_root, verify_proof,
    ExperimentKind, ExperimentRecord, Hash, HashError, EXPERIMENT_HASH_VERSION_V1,
    EXPERIMENT_STREAM, GENESIS_HASH, MAX_EXPERIMENT_ID_CHARS, MAX_EXPERIMENT_NOTE_CHARS,
    MAX_GIT_COMMIT_CHARS,
};
use serde::Deserialize;
use uuid::Uuid;

#[derive(Deserialize)]
struct Stream2VectorFile {
    stream: u8,
    hash_version: u32,
    genesis: String,
    records: Vec<Stream2VectorRecord>,
    batches: Vec<Stream2VectorBatch>,
}

#[derive(Deserialize)]
struct Stream2VectorRecord {
    record: RawExperimentRecord,
    salt: String,
    payload: String,
    leaf_hash: String,
    chain_hash: String,
}

#[derive(Deserialize)]
struct RawExperimentRecord {
    seq: u64,
    record_id: Uuid,
    created_at: DateTime<Utc>,
    experiment_id: String,
    kind: String,
    protocol_hash: String,
    testset_hash: Option<String>,
    git_commit: String,
    note: String,
}

#[derive(Deserialize)]
struct Stream2VectorBatch {
    from_seq: usize,
    to_seq: usize,
    merkle_root: String,
    head_hash: String,
    proofs: Vec<Stream2VectorProof>,
}

#[derive(Deserialize)]
struct Stream2VectorProof {
    index: usize,
    proof: Vec<String>,
    sibling_on_left: u64,
}

fn parse_prefixed_hash(hex_text: &str) -> Hash {
    let digits = hex_text
        .strip_prefix("0x")
        .unwrap_or_else(|| panic!("hash missing 0x prefix: {hex_text}"));
    parse_raw_hash(digits)
}

fn parse_raw_hash(digits: &str) -> Hash {
    assert_eq!(digits.len(), 64, "invalid hex hash length: {digits}");
    let mut hash = [0u8; 32];
    for (position, byte) in hash.iter_mut().enumerate() {
        let slice = &digits[position * 2..position * 2 + 2];
        *byte = u8::from_str_radix(slice, 16)
            .unwrap_or_else(|error| panic!("invalid hex digits {slice}: {error}"));
    }
    hash
}

fn to_experiment_record(raw: &RawExperimentRecord) -> ExperimentRecord {
    let kind = ExperimentKind::from_code(&raw.kind)
        .unwrap_or_else(|| panic!("unknown experiment kind: {}", raw.kind));
    ExperimentRecord {
        seq: raw.seq,
        record_id: raw.record_id,
        created_at: raw.created_at,
        experiment_id: raw.experiment_id.clone(),
        kind,
        protocol_hash: parse_raw_hash(&raw.protocol_hash),
        testset_hash: raw.testset_hash.as_deref().map(parse_raw_hash),
        git_commit: raw.git_commit.clone(),
        note: raw.note.clone(),
    }
}

#[test]
fn stream2_v1_vectors_match_all_eleven_records_and_merkle_batches() {
    let vector_json = include_str!("../../../spec/test-vectors/stream2-v1.json");
    let vectors: Stream2VectorFile = serde_json::from_str(vector_json)
        .unwrap_or_else(|error| panic!("invalid stream2-v1.json: {error}"));

    assert_eq!(vectors.stream, EXPERIMENT_STREAM);
    assert_eq!(vectors.hash_version, EXPERIMENT_HASH_VERSION_V1);
    assert_eq!(parse_prefixed_hash(&vectors.genesis), GENESIS_HASH);
    assert_eq!(vectors.records.len(), 11);
    assert_eq!(vectors.batches.len(), 4);

    let mut leaves = Vec::with_capacity(vectors.records.len());
    let mut chain_hashes = Vec::with_capacity(vectors.records.len() + 1);
    chain_hashes.push(GENESIS_HASH);

    for (position, entry) in vectors.records.iter().enumerate() {
        let record = to_experiment_record(&entry.record);
        assert_eq!(record.seq, u64::try_from(position + 1).unwrap_or(u64::MAX));

        let payload = canonical_experiment_payload(&record, vectors.hash_version)
            .unwrap_or_else(|error| panic!("canonical payload failed at #{}: {error}", record.seq));
        let payload_text = std::str::from_utf8(&payload)
            .unwrap_or_else(|error| panic!("payload not utf8 at #{}: {error}", record.seq));
        assert_eq!(
            payload_text, entry.payload,
            "payload mismatch #{}",
            record.seq
        );

        let salt = parse_prefixed_hash(&entry.salt);
        let leaf = leaf_hash(&salt, &payload);
        assert_eq!(
            leaf,
            parse_prefixed_hash(&entry.leaf_hash),
            "leaf_hash mismatch #{}",
            record.seq
        );

        let previous = chain_hashes[chain_hashes.len() - 1];
        let next_chain = chain_hash(&previous, &leaf);
        assert_eq!(
            next_chain,
            parse_prefixed_hash(&entry.chain_hash),
            "chain_hash mismatch #{}",
            record.seq
        );

        leaves.push(leaf);
        chain_hashes.push(next_chain);
    }

    let expected_sizes = [1usize, 2, 3, 5];
    for (batch, expected_size) in vectors.batches.iter().zip(expected_sizes) {
        let batch_leaves = &leaves[batch.from_seq - 1..batch.to_seq];
        assert_eq!(batch_leaves.len(), expected_size);
        let root =
            merkle_root(batch_leaves).unwrap_or_else(|error| panic!("merkle_root failed: {error}"));
        assert_eq!(root, parse_prefixed_hash(&batch.merkle_root));
        assert_eq!(
            chain_hashes[batch.to_seq],
            parse_prefixed_hash(&batch.head_hash)
        );
        assert_eq!(batch.proofs.len(), batch_leaves.len());

        for expected_proof in &batch.proofs {
            let proof = merkle_proof(batch_leaves, expected_proof.index)
                .unwrap_or_else(|error| panic!("merkle_proof failed: {error}"));
            let expected_siblings: Vec<Hash> = expected_proof
                .proof
                .iter()
                .map(|hex_text| parse_prefixed_hash(hex_text))
                .collect();
            assert_eq!(proof.siblings, expected_siblings);
            assert_eq!(proof.sibling_on_left, expected_proof.sibling_on_left);

            let leaf = batch_leaves[expected_proof.index];
            assert!(verify_proof(&leaf, &proof, &root));
            let mut tampered = leaf;
            tampered[0] ^= 0x01;
            assert!(!verify_proof(&tampered, &proof, &root));
        }
    }
}

#[test]
fn canonical_experiment_payload_rejects_invalid_fields_and_versions() {
    let created_at = Utc
        .with_ymd_and_hms(2026, 4, 1, 12, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("invalid datetime"));
    let base = ExperimentRecord {
        seq: 1,
        record_id: Uuid::from_u128(42),
        created_at,
        experiment_id: "exp-valid-01".to_string(),
        kind: ExperimentKind::Preregistration,
        protocol_hash: [0x11; 32],
        testset_hash: None,
        git_commit: "abc1234".to_string(),
        note: "ok".to_string(),
    };

    assert!(canonical_experiment_payload(&base, EXPERIMENT_HASH_VERSION_V1).is_ok());

    for bad_version in [0, 2, u32::MAX] {
        assert_eq!(
            canonical_experiment_payload(&base, bad_version),
            Err(HashError::UnsupportedVersion {
                seq: 1,
                hash_version: bad_version,
            })
        );
    }

    assert_eq!(
        canonical_experiment_payload(
            &ExperimentRecord {
                seq: 0,
                ..base.clone()
            },
            1
        ),
        Err(HashError::InvalidField {
            seq: 0,
            field: "seq"
        })
    );

    for bad_id in [
        "".to_string(),
        "a".to_string(),
        "-bad".to_string(),
        "BadUpper".to_string(),
        "a".repeat(MAX_EXPERIMENT_ID_CHARS + 1),
    ] {
        assert_eq!(
            canonical_experiment_payload(
                &ExperimentRecord {
                    experiment_id: bad_id,
                    ..base.clone()
                },
                1
            ),
            Err(HashError::InvalidField {
                seq: 1,
                field: "experiment_id",
            })
        );
    }

    for bad_commit in [
        "".to_string(),
        "bad commit".to_string(),
        "a".repeat(MAX_GIT_COMMIT_CHARS + 1),
    ] {
        assert_eq!(
            canonical_experiment_payload(
                &ExperimentRecord {
                    git_commit: bad_commit,
                    ..base.clone()
                },
                1
            ),
            Err(HashError::InvalidField {
                seq: 1,
                field: "git_commit",
            })
        );
    }

    for bad_note in [
        "has\0nul".to_string(),
        "n".repeat(MAX_EXPERIMENT_NOTE_CHARS + 1),
    ] {
        assert_eq!(
            canonical_experiment_payload(
                &ExperimentRecord {
                    note: bad_note,
                    ..base.clone()
                },
                1
            ),
            Err(HashError::InvalidField {
                seq: 1,
                field: "note"
            })
        );
    }

    for kind in ExperimentKind::ALL {
        assert_eq!(ExperimentKind::from_code(kind.as_code()), Some(kind));
    }
    assert_eq!(ExperimentKind::from_code("unknown"), None);
}
