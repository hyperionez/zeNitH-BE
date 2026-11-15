//! Contract test: setiap byte keluaran ledger-hash harus sama dengan test vector
//! `spec/test-vectors/stream0-v1.json` yang dibuat oracle Python. Implementasi TypeScript
//! dan Solidity nanti diuji dengan file yang sama.

use ledger_core::Event;
use ledger_hash::{
    canonical_payload, chain_hash, leaf_hash, merkle_proof, merkle_root, verify_proof, Hash,
    GENESIS_HASH, HASH_VERSION,
};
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

/// "0xabcd..." (64 digit hex) -> 32 byte.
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

    assert_eq!(vectors.batches.len(), 4);
    for batch in &vectors.batches {
        let batch_name = format!("batch {}..{}", batch.from_seq, batch.to_seq);
        let batch_leaves = &leaves[batch.from_seq - 1..batch.to_seq];
        let root = merkle_root(batch_leaves).unwrap();
        assert_eq!(root, parse_hash(&batch.merkle_root), "root {batch_name}");
        assert_eq!(
            chain_hashes[batch.to_seq],
            parse_hash(&batch.head_hash),
            "head {batch_name}"
        );
        assert_eq!(batch.proofs.len(), batch_leaves.len(), "{batch_name}");

        for expected in &batch.proofs {
            let proof = merkle_proof(batch_leaves, expected.index).unwrap();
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
