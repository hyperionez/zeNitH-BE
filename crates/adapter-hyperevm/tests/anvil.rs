use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use adapter_hyperevm::{signer_address, HyperEvmAnchor};
use ledger_app::{
    hex_text, parse_hash, AnchorConfig, AnchorReceipt, AnchorSubmission, ChainAnchor,
    ChainErrorKind, ContractAddress, OnChainStream, PriceSnapshot, LEDGER_STREAM,
};
use ledger_hash::{Hash, MerkleProof};
use secrecy::SecretString;
use serde_json::{json, Value};

const ANVIL_CHAIN_ID: u64 = 998;
const ANVIL_ACCOUNT_ZERO: &str = "0xf39Fd6e51aad88F6F4ce6aB8827279cffFb92266";
const ANVIL_PRIVATE_KEY_ZERO: &str =
    "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80";
const ANVIL_PRIVATE_KEY_ONE: &str =
    "0x59c6995e998f97a5a0044966f0945389dc9e86dae88c7a8412f4603b6b78690d";
const ORACLE_PRECOMPILE_ADDRESS: &str = "0x0000000000000000000000000000000000000807";
const ORACLE_RETURN_95B_BYTECODE: &str = "0x64161e70f60060005260206000f3";
const ORACLE_EXPECTED_PX: u64 = 95_000_000_000;
const STREAM0_V1_JSON: &str = include_str!("../../../spec/test-vectors/stream0-v1.json");

struct AnvilProcess {
    child: Child,
    rpc_url: String,
}

impl Drop for AnvilProcess {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn require_anvil() -> bool {
    std::env::var("REQUIRE_ANVIL").is_ok_and(|value| value == "1")
}

fn locate_anvil() -> Option<PathBuf> {
    if let Ok(explicit) = std::env::var("ANVIL_BIN") {
        let candidate = PathBuf::from(explicit);
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    if Command::new("anvil")
        .arg("--version")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|status| status.success())
    {
        return Some(PathBuf::from("anvil"));
    }
    let windows_default = PathBuf::from(r"D:\foundry\bin\anvil.exe");
    if windows_default.is_file() {
        return Some(windows_default);
    }
    None
}

fn locate_artifact() -> Option<PathBuf> {
    if let Ok(explicit) = std::env::var("LEDGER_ANCHOR_ARTIFACT") {
        let candidate = PathBuf::from(explicit);
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    let workspace_sibling = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("..")
        .join("portofolio-chain")
        .join("out")
        .join("LedgerAnchor.sol")
        .join("LedgerAnchor.json");
    if workspace_sibling.is_file() {
        return Some(workspace_sibling);
    }
    None
}

fn free_local_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0")
        .unwrap_or_else(|error| panic!("bind ephemeral port failed: {error}"));
    listener
        .local_addr()
        .unwrap_or_else(|error| panic!("local_addr failed: {error}"))
        .port()
}

async fn rpc_call(client: &reqwest::Client, rpc_url: &str, method: &str, params: Value) -> Value {
    let response = client
        .post(rpc_url)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": method,
            "params": params,
        }))
        .send()
        .await
        .unwrap_or_else(|error| panic!("rpc {method} request failed: {error}"));
    let body: Value = response
        .json()
        .await
        .unwrap_or_else(|error| panic!("rpc {method} json parse failed: {error}"));
    if let Some(error) = body.get("error") {
        panic!("rpc {method} returned error: {error}");
    }
    body.get("result")
        .cloned()
        .unwrap_or_else(|| panic!("rpc {method} missing result: {body}"))
}

async fn start_anvil(chain_id: u64) -> Option<(AnvilProcess, PathBuf)> {
    let anvil_path = match locate_anvil() {
        Some(path) => path,
        None if require_anvil() => {
            panic!("anvil binary not found while REQUIRE_ANVIL=1")
        }
        None => {
            eprintln!("PERINGATAN: anvil tidak ditemukan, test adapter-hyperevm DILEWATI");
            return None;
        }
    };
    let artifact_path = match locate_artifact() {
        Some(path) => path,
        None if require_anvil() => {
            panic!("LedgerAnchor.json artifact not found while REQUIRE_ANVIL=1")
        }
        None => {
            eprintln!("PERINGATAN: artefak LedgerAnchor.json tidak ditemukan, test adapter-hyperevm DILEWATI");
            return None;
        }
    };

    let port = free_local_port();
    let rpc_url = format!("http://127.0.0.1:{port}");
    let child = Command::new(&anvil_path)
        .args([
            "--host",
            "127.0.0.1",
            "--port",
            &port.to_string(),
            "--chain-id",
            &chain_id.to_string(),
            "--silent",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("failed to spawn anvil: {error}"));

    let process = AnvilProcess {
        child,
        rpc_url: rpc_url.clone(),
    };
    let _ = rustls::crypto::ring::default_provider().install_default();
    let client = reqwest::Client::new();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let ready = client
            .post(&rpc_url)
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "eth_chainId",
                "params": [],
            }))
            .send()
            .await;
        if ready.is_ok_and(|response| response.status().is_success()) {
            break;
        }
        if Instant::now() >= deadline {
            panic!("anvil did not become ready at {rpc_url} within 10s");
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    Some((process, artifact_path))
}

async fn deploy_ledger_anchor(
    client: &reqwest::Client,
    rpc_url: &str,
    artifact_path: &Path,
) -> ContractAddress {
    let raw = std::fs::read_to_string(artifact_path)
        .unwrap_or_else(|error| panic!("failed to read artifact: {error}"));
    let artifact: Value = serde_json::from_str(&raw)
        .unwrap_or_else(|error| panic!("failed to parse artifact json: {error}"));
    let bytecode = artifact
        .pointer("/bytecode/object")
        .and_then(Value::as_str)
        .unwrap_or_else(|| panic!("artifact missing bytecode.object"));

    let tx_hash = rpc_call(
        client,
        rpc_url,
        "eth_sendTransaction",
        json!([{
            "from": ANVIL_ACCOUNT_ZERO,
            "data": bytecode,
        }]),
    )
    .await;
    let tx_hash_str = tx_hash
        .as_str()
        .unwrap_or_else(|| panic!("deploy tx hash not string: {tx_hash}"));

    let deadline = Instant::now() + Duration::from_secs(5);
    let receipt = loop {
        let candidate = rpc_call(
            client,
            rpc_url,
            "eth_getTransactionReceipt",
            json!([tx_hash_str]),
        )
        .await;
        if !candidate.is_null() {
            break candidate;
        }
        if Instant::now() >= deadline {
            panic!("deploy receipt not mined within 5s for {tx_hash_str}");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let contract_hex = receipt
        .get("contractAddress")
        .and_then(Value::as_str)
        .unwrap_or_else(|| panic!("deploy receipt missing contractAddress: {receipt}"));

    contract_hex
        .parse()
        .unwrap_or_else(|error| panic!("invalid deployed contract {contract_hex}: {error}"))
}

fn must_hash(hex: &str) -> Hash {
    parse_hash(hex).unwrap_or_else(|| panic!("invalid hash {hex}"))
}

async fn wait_receipt(
    anchor: &HyperEvmAnchor,
    http: &reqwest::Client,
    rpc_url: &str,
    tx_hash: Hash,
    label: &str,
) -> AnchorReceipt {
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        if let Some(found) = anchor
            .receipt(tx_hash)
            .await
            .unwrap_or_else(|error| panic!("receipt {label} failed: {error}"))
        {
            return found;
        }
        if Instant::now() >= deadline {
            let tx_hex = hex_text(&tx_hash);
            let pending_tx =
                rpc_call(http, rpc_url, "eth_getTransactionByHash", json!([tx_hex])).await;
            let on_chain_nonce = rpc_call(
                http,
                rpc_url,
                "eth_getTransactionCount",
                json!([ANVIL_ACCOUNT_ZERO, "latest"]),
            )
            .await;
            panic!(
                "{label} receipt not mined within 3s (on_chain_nonce={on_chain_nonce}, tx={pending_tx})"
            );
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn hyperevm_anchor_end_to_end_against_anvil_with_deployed_ledger_anchor() {
    let Some((anvil, artifact_path)) = start_anvil(ANVIL_CHAIN_ID).await else {
        return;
    };
    let http = reqwest::Client::new();
    let contract = deploy_ledger_anchor(&http, &anvil.rpc_url, &artifact_path).await;

    let config = AnchorConfig {
        rpc_url: anvil.rpc_url.clone(),
        chain_id: ANVIL_CHAIN_ID,
        contract,
        perp_indices: vec![0, 3],
    };

    let reader = HyperEvmAnchor::read_only(&config)
        .unwrap_or_else(|error| panic!("read_only failed: {error}"));
    let writer = HyperEvmAnchor::with_signer(&config, &SecretString::from(ANVIL_PRIVATE_KEY_ZERO))
        .unwrap_or_else(|error| panic!("with_signer failed: {error}"));

    assert_eq!(reader.contract(), contract);
    assert_eq!(
        reader
            .chain_id()
            .await
            .unwrap_or_else(|error| panic!("chain_id failed: {error}")),
        ANVIL_CHAIN_ID
    );
    assert_eq!(
        reader
            .stream_state(LEDGER_STREAM)
            .await
            .unwrap_or_else(|error| panic!("initial stream_state failed: {error}")),
        OnChainStream {
            last_batch_id: 0,
            last_to_seq: 0,
        }
    );
    let empty_anchor = reader
        .anchor_at(LEDGER_STREAM, 1)
        .await
        .unwrap_or_else(|error| panic!("initial anchor_at failed: {error}"));
    assert!(!empty_anchor.exists());

    let vector: Value = serde_json::from_str(STREAM0_V1_JSON)
        .unwrap_or_else(|error| panic!("parse stream0-v1 failed: {error}"));
    let records = vector
        .get("records")
        .and_then(Value::as_array)
        .unwrap_or_else(|| panic!("stream0-v1 missing records"));
    let batches = vector
        .get("batches")
        .and_then(Value::as_array)
        .unwrap_or_else(|| panic!("stream0-v1 missing batches"));
    let batch_1_5 = batches
        .iter()
        .find(|batch| {
            batch.get("from_seq").and_then(Value::as_u64) == Some(1)
                && batch.get("to_seq").and_then(Value::as_u64) == Some(5)
        })
        .unwrap_or_else(|| panic!("missing batch 1..5 in stream0-v1"));
    let merkle_root = must_hash(
        batch_1_5
            .get("merkle_root")
            .and_then(Value::as_str)
            .unwrap_or_else(|| panic!("missing merkle_root")),
    );
    let head_hash = must_hash(
        batch_1_5
            .get("head_hash")
            .and_then(Value::as_str)
            .unwrap_or_else(|| panic!("missing head_hash")),
    );

    let first_submission = AnchorSubmission {
        stream: LEDGER_STREAM,
        batch_id: 1,
        from_seq: 1,
        to_seq: 5,
        merkle_root,
        head_hash,
        perp_indices: vec![0, 3],
    };

    let read_only_err = reader
        .submit_anchor(&first_submission)
        .await
        .err()
        .unwrap_or_else(|| panic!("read_only submit_anchor should fail"));
    assert_eq!(read_only_err.kind, ChainErrorKind::MissingSigner);

    let tx_hash = writer
        .submit_anchor(&first_submission)
        .await
        .unwrap_or_else(|error| panic!("submit_anchor batch 1 failed: {error}"));
    let receipt = wait_receipt(&writer, &http, &anvil.rpc_url, tx_hash, "batch 1").await;
    assert!(receipt.success);
    assert!(receipt.block_number > 0);
    assert_eq!(
        receipt.prices,
        vec![
            PriceSnapshot {
                perp_index: 0,
                raw_oracle_px: None,
            },
            PriceSnapshot {
                perp_index: 3,
                raw_oracle_px: None,
            },
        ]
    );

    let stream_after_first = reader
        .stream_state(LEDGER_STREAM)
        .await
        .unwrap_or_else(|error| panic!("stream_state after batch 1 failed: {error}"));
    assert_eq!(
        stream_after_first,
        OnChainStream {
            last_batch_id: 1,
            last_to_seq: 5,
        }
    );

    let stored_first = reader
        .anchor_at(LEDGER_STREAM, 1)
        .await
        .unwrap_or_else(|error| panic!("anchor_at(1) failed: {error}"));
    assert!(stored_first.exists());
    assert_eq!(stored_first.from_seq, 1);
    assert_eq!(stored_first.to_seq, 5);
    assert!(stored_first.timestamp > 0);
    assert_eq!(stored_first.block_number, receipt.block_number);
    assert_eq!(stored_first.merkle_root, merkle_root);
    assert_eq!(stored_first.head_hash, head_hash);

    let proofs = batch_1_5
        .get("proofs")
        .and_then(Value::as_array)
        .unwrap_or_else(|| panic!("missing proofs"));
    for proof_entry in proofs {
        let index = usize::try_from(
            proof_entry
                .get("index")
                .and_then(Value::as_u64)
                .unwrap_or_else(|| panic!("missing proof index")),
        )
        .unwrap_or_else(|error| panic!("index overflow: {error}"));
        let leaf = must_hash(
            records[index]
                .get("leaf_hash")
                .and_then(Value::as_str)
                .unwrap_or_else(|| panic!("missing leaf_hash")),
        );
        let siblings: Vec<Hash> = proof_entry
            .get("proof")
            .and_then(Value::as_array)
            .unwrap_or_else(|| panic!("missing proof array"))
            .iter()
            .map(|item| must_hash(item.as_str().unwrap_or_else(|| panic!("sibling not str"))))
            .collect();
        let sibling_on_left = proof_entry
            .get("sibling_on_left")
            .and_then(Value::as_u64)
            .unwrap_or_else(|| panic!("missing sibling_on_left"));
        let merkle_proof = MerkleProof {
            siblings,
            sibling_on_left,
        };
        let verified = reader
            .verify_leaf(LEDGER_STREAM, 1, leaf, &merkle_proof)
            .await
            .unwrap_or_else(|error| panic!("verify_leaf({index}) failed: {error}"));
        assert!(verified, "verify_leaf returned false for index {index}");

        let mut tampered_leaf = leaf;
        tampered_leaf[0] ^= 0x01;
        let tampered = reader
            .verify_leaf(LEDGER_STREAM, 1, tampered_leaf, &merkle_proof)
            .await
            .unwrap_or_else(|error| panic!("tampered verify_leaf failed: {error}"));
        assert!(!tampered, "tampered leaf should return false");
    }

    let missing_batch_verified = reader
        .verify_leaf(
            LEDGER_STREAM,
            2,
            merkle_root,
            &MerkleProof {
                siblings: vec![],
                sibling_on_left: 0,
            },
        )
        .await
        .unwrap_or_else(|error| panic!("verify_leaf missing batch failed: {error}"));
    assert!(!missing_batch_verified);

    let bad_batch_err = writer
        .submit_anchor(&first_submission)
        .await
        .err()
        .unwrap_or_else(|| panic!("replaying batch 1 should revert"));
    assert_eq!(bad_batch_err.kind, ChainErrorKind::Reverted);
    assert_eq!(bad_batch_err.detail, "BadBatchId");

    let non_owner =
        HyperEvmAnchor::with_signer(&config, &SecretString::from(ANVIL_PRIVATE_KEY_ONE))
            .unwrap_or_else(|error| panic!("non_owner signer failed: {error}"));
    let second_submission = AnchorSubmission {
        stream: LEDGER_STREAM,
        batch_id: 2,
        from_seq: 6,
        to_seq: 6,
        merkle_root: [0xaa; 32],
        head_hash: [0xbb; 32],
        perp_indices: vec![0],
    };
    let not_owner_err = non_owner
        .submit_anchor(&second_submission)
        .await
        .err()
        .unwrap_or_else(|| panic!("non-owner submit should revert"));
    assert_eq!(not_owner_err.kind, ChainErrorKind::Reverted);
    assert_eq!(not_owner_err.detail, "NotOwner");

    let _ = rpc_call(
        &http,
        &anvil.rpc_url,
        "anvil_setCode",
        json!([ORACLE_PRECOMPILE_ADDRESS, ORACLE_RETURN_95B_BYTECODE]),
    )
    .await;

    let tx_hash_second = writer
        .submit_anchor(&second_submission)
        .await
        .unwrap_or_else(|error| panic!("submit_anchor batch 2 failed: {error}"));
    let receipt_second =
        wait_receipt(&writer, &http, &anvil.rpc_url, tx_hash_second, "batch 2").await;
    assert!(receipt_second.success);
    assert!(receipt_second.block_number > receipt.block_number);
    assert_eq!(
        receipt_second.prices,
        vec![PriceSnapshot {
            perp_index: 0,
            raw_oracle_px: Some(ORACLE_EXPECTED_PX),
        }]
    );

    let stored_second = reader
        .anchor_at(LEDGER_STREAM, 2)
        .await
        .unwrap_or_else(|error| panic!("anchor_at(2) failed: {error}"));
    assert_eq!(stored_second.from_seq, 6);
    assert_eq!(stored_second.to_seq, 6);
    assert_eq!(stored_second.merkle_root, [0xaa; 32]);
    assert_eq!(stored_second.head_hash, [0xbb; 32]);
    assert_eq!(stored_second.block_number, receipt_second.block_number);

    let single_leaf_ok = reader
        .verify_leaf(
            LEDGER_STREAM,
            2,
            [0xaa; 32],
            &MerkleProof {
                siblings: vec![],
                sibling_on_left: 0,
            },
        )
        .await
        .unwrap_or_else(|error| panic!("verify_leaf batch 2 failed: {error}"));
    assert!(single_leaf_ok);

    let wrong_chain_config = AnchorConfig {
        rpc_url: anvil.rpc_url.clone(),
        chain_id: ANVIL_CHAIN_ID + 1,
        contract,
        perp_indices: vec![],
    };
    let wrong_chain_writer = HyperEvmAnchor::with_signer(
        &wrong_chain_config,
        &SecretString::from(ANVIL_PRIVATE_KEY_ZERO),
    )
    .unwrap_or_else(|error| panic!("wrong_chain_writer failed: {error}"));
    let wrong_chain_err = wrong_chain_writer
        .submit_anchor(&AnchorSubmission {
            stream: LEDGER_STREAM,
            batch_id: 3,
            from_seq: 7,
            to_seq: 7,
            merkle_root: [0xcc; 32],
            head_hash: [0xdd; 32],
            perp_indices: vec![],
        })
        .await
        .err()
        .unwrap_or_else(|| panic!("wrong chain submit should fail"));
    assert_eq!(wrong_chain_err.kind, ChainErrorKind::WrongChain);
}

#[test]
fn signer_address_derives_expected_addresses_and_rejects_invalid_keys() {
    let expected_zero: ContractAddress = ANVIL_ACCOUNT_ZERO
        .parse()
        .unwrap_or_else(|error| panic!("invalid expected zero address: {error}"));
    let expected_one: ContractAddress = "0x70997970C51812dc3A010C7d01b50e0d17dc79C8"
        .parse()
        .unwrap_or_else(|error| panic!("invalid expected one address: {error}"));

    assert_eq!(
        signer_address(&SecretString::from(ANVIL_PRIVATE_KEY_ZERO))
            .unwrap_or_else(|error| panic!("key zero failed: {error}")),
        expected_zero
    );
    assert_eq!(
        signer_address(&SecretString::from(format!(
            "  {} \n",
            ANVIL_PRIVATE_KEY_ZERO.trim_start_matches("0x")
        )))
        .unwrap_or_else(|error| panic!("trimmed key zero without 0x failed: {error}")),
        expected_zero
    );
    assert_eq!(
        signer_address(&SecretString::from(ANVIL_PRIVATE_KEY_ONE))
            .unwrap_or_else(|error| panic!("key one failed: {error}")),
        expected_one
    );

    for bad_key in ["", "   ", "0x1234", "not-a-private-key-secret-token"] {
        let error = signer_address(&SecretString::from(bad_key))
            .err()
            .unwrap_or_else(|| panic!("bad key `{bad_key}` should fail"));
        assert_eq!(error.kind, ChainErrorKind::MissingSigner);
        assert!(!error.detail.contains("secret-token"));
    }
}

#[tokio::test]
async fn hyperevm_anchor_balance_formats_ether_and_checks_chain_id() {
    let Some((anvil, artifact_path)) = start_anvil(ANVIL_CHAIN_ID).await else {
        return;
    };
    let http = reqwest::Client::new();
    let contract = deploy_ledger_anchor(&http, &anvil.rpc_url, &artifact_path).await;
    let config = AnchorConfig {
        rpc_url: anvil.rpc_url.clone(),
        chain_id: ANVIL_CHAIN_ID,
        contract,
        perp_indices: vec![],
    };
    let reader = HyperEvmAnchor::read_only(&config)
        .unwrap_or_else(|error| panic!("read_only failed: {error}"));

    let custom_account: ContractAddress = "0x000000000000000000000000000000000000dEaD"
        .parse()
        .unwrap_or_else(|error| panic!("invalid custom account: {error}"));
    let zero_balance = reader
        .balance(custom_account)
        .await
        .unwrap_or_else(|error| panic!("zero balance failed: {error}"));
    assert_eq!(zero_balance, "0.000000000000000000");

    let _ = rpc_call(
        &http,
        &anvil.rpc_url,
        "anvil_setBalance",
        json!([custom_account.to_string(), "0x11c37937e08000"]),
    )
    .await;
    let fractional = reader
        .balance(custom_account)
        .await
        .unwrap_or_else(|error| panic!("fractional balance failed: {error}"));
    assert_eq!(fractional, "0.005000000000000000");

    let _ = rpc_call(
        &http,
        &anvil.rpc_url,
        "anvil_setBalance",
        json!([custom_account.to_string(), "0x1"]),
    )
    .await;
    let one_wei = reader
        .balance(custom_account)
        .await
        .unwrap_or_else(|error| panic!("one wei balance failed: {error}"));
    assert_eq!(one_wei, "0.000000000000000001");

    let wrong_chain_reader = HyperEvmAnchor::read_only(&AnchorConfig {
        chain_id: ANVIL_CHAIN_ID + 1,
        ..config
    })
    .unwrap_or_else(|error| panic!("wrong_chain_reader failed: {error}"));
    let wrong_chain_err = wrong_chain_reader
        .balance(custom_account)
        .await
        .err()
        .unwrap_or_else(|| panic!("balance on wrong chain should fail"));
    assert_eq!(wrong_chain_err.kind, ChainErrorKind::WrongChain);
}
