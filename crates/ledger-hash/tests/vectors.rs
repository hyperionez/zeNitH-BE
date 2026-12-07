use ledger_core::{Event, EventType};
use ledger_hash::{
    canonical_payload, canonical_payload_for_version, chain_hash, is_supported_hash_version,
    leaf_hash, merkle_proof, merkle_root, verify_proof, Hash, HashError, CURRENT_HASH_VERSION,
    GENESIS_HASH, HASH_VERSION, HASH_VERSION_V1, HASH_VERSION_V2,
};
use rust_decimal::Decimal;
use serde::Deserialize;

#[derive(Deserialize)]
struct VectorFile {
    stream: u64,
    hash_version: u32,
    genesis: String,
    records: Vec<VectorRecord>,
    batches: Vec<VectorBatch>,
}

#[derive(Deserialize)]
struct VectorRecord {
    event: Event,
    salt: String,
    payload: String,
    leaf_hash: String,
    chain_hash: String,
}

#[derive(Deserialize)]
struct VectorBatch {
    from_seq: usize,
    to_seq: usize,
    merkle_root: String,
    head_hash: String,
    proofs: Vec<VectorProof>,
}

#[derive(Deserialize)]
struct VectorProof {
    index: usize,
    proof: Vec<String>,
    sibling_on_left: u64,
}

fn parse_hash(hex_text: &str) -> Hash {
    let digits = hex_text
        .strip_prefix("0x")
        .unwrap_or_else(|| panic!("hash tanpa awalan 0x: {hex_text}"));
    assert_eq!(digits.len(), 64, "panjang hash salah: {hex_text}");
    let mut hash = [0u8; 32];
    for (position, byte) in hash.iter_mut().enumerate() {
        let byte_digits = &digits[position * 2..position * 2 + 2];
        *byte = u8::from_str_radix(byte_digits, 16)
            .unwrap_or_else(|_| panic!("bukan digit hex: {hex_text}"));
    }
    hash
}

#[derive(Deserialize)]
struct VectorFileV2 {
    stream: u64,
    hash_version: u32,
    genesis: String,
    chains: Vec<VectorChainV2>,
}

#[derive(Deserialize)]
struct VectorChainV2 {
    name: String,
    records: Vec<VectorRecordV2>,
    batches: Vec<VectorBatch>,
}

#[derive(Deserialize)]
struct VectorRecordV2 {
    hash_version: u32,
    event: Event,
    salt: String,
    payload: String,
    leaf_hash: String,
    chain_hash: String,
}

fn verify_batches(leaves: &[Hash], chain_hashes: &[Hash], batches: &[VectorBatch]) {
    assert_eq!(batches.len(), 4);
    for batch in batches {
        let batch_name = format!("batch {}..{}", batch.from_seq, batch.to_seq);
        let batch_leaves = &leaves[batch.from_seq - 1..batch.to_seq];
        let root = merkle_root(batch_leaves)
            .unwrap_or_else(|error| panic!("merkle_root {batch_name} gagal: {error}"));
        assert_eq!(root, parse_hash(&batch.merkle_root), "root {batch_name}");
        assert_eq!(
            chain_hashes[batch.to_seq],
            parse_hash(&batch.head_hash),
            "head {batch_name}"
        );
        assert_eq!(batch.proofs.len(), batch_leaves.len(), "{batch_name}");

        for expected in &batch.proofs {
            let proof = merkle_proof(batch_leaves, expected.index)
                .unwrap_or_else(|error| panic!("merkle_proof {batch_name} gagal: {error}"));
            let expected_siblings: Vec<Hash> = expected
                .proof
                .iter()
                .map(|hex_text| parse_hash(hex_text))
                .collect();
            assert_eq!(
                proof.siblings, expected_siblings,
                "proof {batch_name} #{}",
                expected.index
            );
            assert_eq!(
                proof.sibling_on_left, expected.sibling_on_left,
                "bitmask {batch_name}"
            );

            let leaf = batch_leaves[expected.index];
            assert!(verify_proof(&leaf, &proof, &root), "verify {batch_name}");
            let mut tampered_leaf = leaf;
            tampered_leaf[0] ^= 1;
            assert!(
                !verify_proof(&tampered_leaf, &proof, &root),
                "tamper {batch_name}"
            );
        }
    }
}

#[test]
fn hashes_match_python_test_vectors() {
    let vector_json = include_str!("../../../spec/test-vectors/stream0-v1.json");
    let vectors: VectorFile = serde_json::from_str(vector_json).unwrap();
    assert_eq!(vectors.stream, 0);
    assert_eq!(vectors.hash_version, HASH_VERSION);
    assert_eq!(parse_hash(&vectors.genesis), GENESIS_HASH);

    let mut leaves: Vec<Hash> = Vec::new();
    let mut chain_hashes: Vec<Hash> = vec![GENESIS_HASH];
    for record in &vectors.records {
        let seq = record.event.seq;
        let payload = canonical_payload(&record.event).unwrap();
        assert_eq!(
            std::str::from_utf8(&payload).unwrap(),
            record.payload,
            "payload #{seq}"
        );

        let leaf = leaf_hash(&parse_hash(&record.salt), &payload);
        assert_eq!(leaf, parse_hash(&record.leaf_hash), "leaf_hash #{seq}");

        let previous_chain_hash = chain_hashes[chain_hashes.len() - 1];
        let next_chain_hash = chain_hash(&previous_chain_hash, &leaf);
        assert_eq!(
            next_chain_hash,
            parse_hash(&record.chain_hash),
            "chain_hash #{seq}"
        );

        leaves.push(leaf);
        chain_hashes.push(next_chain_hash);
    }

    verify_batches(&leaves, &chain_hashes, &vectors.batches);
}

#[test]
fn hashes_match_python_test_vectors_v2_and_mixed_chains() {
    let vector_json = include_str!("../../../spec/test-vectors/stream0-v2.json");
    let vectors: VectorFileV2 = serde_json::from_str(vector_json).unwrap();
    assert_eq!(vectors.stream, 0);
    assert_eq!(vectors.hash_version, HASH_VERSION_V2);
    assert_eq!(CURRENT_HASH_VERSION, HASH_VERSION_V2);
    assert_eq!(parse_hash(&vectors.genesis), GENESIS_HASH);
    assert_eq!(vectors.chains.len(), 2);

    let v1_vectors: VectorFile =
        serde_json::from_str(include_str!("../../../spec/test-vectors/stream0-v1.json")).unwrap();

    for chain in &vectors.chains {
        let mut leaves: Vec<Hash> = Vec::new();
        let mut chain_hashes: Vec<Hash> = vec![GENESIS_HASH];
        for record in &chain.records {
            let seq = record.event.seq;
            let payload =
                canonical_payload_for_version(&record.event, record.hash_version).unwrap();
            assert_eq!(
                std::str::from_utf8(&payload).unwrap(),
                record.payload,
                "{} payload #{seq}",
                chain.name
            );
            let leaf = leaf_hash(&parse_hash(&record.salt), &payload);
            assert_eq!(
                leaf,
                parse_hash(&record.leaf_hash),
                "{} leaf #{seq}",
                chain.name
            );
            let previous = chain_hashes[chain_hashes.len() - 1];
            let next = chain_hash(&previous, &leaf);
            assert_eq!(
                next,
                parse_hash(&record.chain_hash),
                "{} chain #{seq}",
                chain.name
            );
            leaves.push(leaf);
            chain_hashes.push(next);
        }

        verify_batches(&leaves, &chain_hashes, &chain.batches);

        if chain.name == "campuran-v1-v2" {
            assert_eq!(chain.records.len(), 10);
            for (mixed_record, v1_record) in chain.records[..5].iter().zip(&v1_vectors.records) {
                assert_eq!(mixed_record.hash_version, HASH_VERSION_V1);
                assert_eq!(mixed_record.payload, v1_record.payload);
                assert_eq!(mixed_record.leaf_hash, v1_record.leaf_hash);
                assert_eq!(mixed_record.chain_hash, v1_record.chain_hash);
            }
            assert!(chain.records[5..]
                .iter()
                .all(|record| record.hash_version == HASH_VERSION_V2));
            let crossing: Vec<&VectorBatch> = chain
                .batches
                .iter()
                .filter(|batch| batch.from_seq <= 5 && batch.to_seq >= 6)
                .collect();
            assert_eq!(crossing.len(), 2);
        }
    }
}

#[test]
fn v1_rejects_swap_and_unsupported_versions_fail_closed() {
    assert!(is_supported_hash_version(HASH_VERSION_V1));
    assert!(is_supported_hash_version(HASH_VERSION_V2));
    assert!(!is_supported_hash_version(0));
    assert!(!is_supported_hash_version(3));

    let v2_vectors: VectorFileV2 =
        serde_json::from_str(include_str!("../../../spec/test-vectors/stream0-v2.json")).unwrap();
    let swap_record = v2_vectors.chains[0]
        .records
        .iter()
        .find(|record| record.event.event_type == EventType::Swap)
        .unwrap();
    let deposit_record = &v2_vectors.chains[0].records[0];

    assert_eq!(
        canonical_payload_for_version(&swap_record.event, HASH_VERSION_V1),
        Err(HashError::UnsupportedEventForVersion {
            seq: swap_record.event.seq,
            hash_version: HASH_VERSION_V1,
        })
    );
    assert_eq!(
        canonical_payload_for_version(
            &Event {
                to_asset: Some("BTC".to_string()),
                ..deposit_record.event.clone()
            },
            HASH_VERSION_V1,
        ),
        Err(HashError::UnsupportedEventForVersion {
            seq: deposit_record.event.seq,
            hash_version: HASH_VERSION_V1,
        })
    );
    assert_eq!(
        canonical_payload_for_version(
            &Event {
                to_quantity: Some(Decimal::ONE),
                ..deposit_record.event.clone()
            },
            HASH_VERSION_V1,
        ),
        Err(HashError::UnsupportedEventForVersion {
            seq: deposit_record.event.seq,
            hash_version: HASH_VERSION_V1,
        })
    );
    for unsupported in [0, 3, u32::MAX] {
        assert_eq!(
            canonical_payload_for_version(&deposit_record.event, unsupported),
            Err(HashError::UnsupportedVersion {
                seq: deposit_record.event.seq,
                hash_version: unsupported,
            })
        );
    }
}
