use ledger_hash::{
    canonical_payload_for_version, leaf_hash, merkle_proof, verify_proof, Hash, MerkleProof,
};
use serde::{Deserialize, Serialize};

use super::checks::batch_leaves;
use super::{
    alarm, anchor_error, hex_text, parse_hash, AnchorFailureKind, AnchorStatus, AnchorStore,
    ChainAnchor, ChainErrorKind, ContractAddress, LEDGER_STREAM, MAX_PROOF_SIBLINGS, MAX_STREAM,
};
use crate::use_cases::verify_links;
use crate::{AppError, LedgerStore};

pub const PROOF_PACKAGE_VERSION: u32 = 1;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProofPackage {
    pub version: u32,
    pub stream: u8,
    pub batch_id: u64,
    pub chain_id: u64,
    pub contract: String,
    pub seq: u64,
    pub hash_version: u32,
    pub payload: String,
    pub salt: String,
    pub leaf: String,
    pub proof: Vec<String>,
    pub sibling_on_left: String,
    pub merkle_root: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProofCheck {
    pub leaf_matches: bool,
    pub root_matches: bool,
    pub on_chain: bool,
}

impl ProofCheck {
    pub fn is_valid(&self) -> bool {
        self.leaf_matches && self.root_matches && self.on_chain
    }
}

pub async fn verify_record(
    ledger: &impl LedgerStore,
    store: &impl AnchorStore,
    stream: u8,
    seq: u64,
) -> Result<ProofPackage, AppError> {
    if stream != LEDGER_STREAM {
        return Err(anchor_error(
            AnchorFailureKind::InvalidConfig,
            format!("stream {stream} belum didukung"),
        ));
    }
    let config = store.load_anchor_config().await?.ok_or_else(|| {
        anchor_error(
            AnchorFailureKind::NotConfigured,
            "isi RPC, chain id, dan alamat kontrak",
        )
    })?;
    config.validate()?;
    let events = ledger.load_all().await?;
    verify_links(&events).map_err(|error| match error {
        AppError::Tampered { seq, reason } => alarm(format!("event #{seq}: {reason}")),
        other => other,
    })?;
    let stored_event = usize::try_from(seq.saturating_sub(1))
        .ok()
        .filter(|_| seq != 0)
        .and_then(|index| events.get(index))
        .ok_or(AppError::NotFound { seq })?;
    let record = store
        .anchors(config.chain_id, config.contract, stream)
        .await?
        .into_iter()
        .find(|record| {
            record.status == AnchorStatus::Confirmed
                && record.from_seq <= seq
                && seq <= record.to_seq
        })
        .ok_or_else(|| anchor_error(AnchorFailureKind::NotAnchored, format!("event #{seq}")))?;
    let leaves = batch_leaves(&events, record.from_seq, record.to_seq)?;
    if ledger_hash::merkle_root(&leaves)? != record.merkle_root {
        return Err(alarm(format!(
            "merkle root batch {} tidak cocok dengan ledger",
            record.key.batch_id
        )));
    }
    let index = usize::try_from(seq - record.from_seq).map_err(|error| alarm(error.to_string()))?;
    let proof = merkle_proof(&leaves, index)?;
    let payload = canonical_payload_for_version(&stored_event.event, stored_event.hash_version)?;
    let payload = String::from_utf8(payload).map_err(|error| alarm(error.to_string()))?;
    Ok(ProofPackage {
        version: PROOF_PACKAGE_VERSION,
        stream,
        batch_id: record.key.batch_id,
        chain_id: config.chain_id,
        contract: config.contract.to_string(),
        seq,
        hash_version: stored_event.hash_version,
        payload,
        salt: hex_text(&stored_event.salt),
        leaf: hex_text(&stored_event.leaf_hash),
        proof: proof
            .siblings
            .iter()
            .map(|sibling| hex_text(sibling))
            .collect(),
        sibling_on_left: proof.sibling_on_left.to_string(),
        merkle_root: hex_text(&record.merkle_root),
    })
}

pub async fn verify_proof_package(
    chain: &impl ChainAnchor,
    package: &ProofPackage,
) -> Result<ProofCheck, AppError> {
    let parsed = ParsedPackage::parse(package)?;
    if parsed.contract != chain.contract() {
        return Err(invalid_proof("paket untuk kontrak lain"));
    }
    let rpc_chain_id = chain.chain_id().await?;
    if rpc_chain_id != package.chain_id {
        return Err(anchor_error(
            AnchorFailureKind::Chain(ChainErrorKind::WrongChain),
            format!(
                "paket untuk chain {}, RPC chain {rpc_chain_id}",
                package.chain_id
            ),
        ));
    }
    let computed_leaf = leaf_hash(&parsed.salt, package.payload.as_bytes());
    let leaf_matches = computed_leaf == parsed.leaf;
    let root_matches = verify_proof(&computed_leaf, &parsed.proof, &parsed.merkle_root);
    let on_chain = chain
        .verify_leaf(
            package.stream,
            package.batch_id,
            computed_leaf,
            &parsed.proof,
        )
        .await?;
    Ok(ProofCheck {
        leaf_matches,
        root_matches,
        on_chain,
    })
}

struct ParsedPackage {
    contract: ContractAddress,
    salt: Hash,
    leaf: Hash,
    merkle_root: Hash,
    proof: MerkleProof,
}

impl ParsedPackage {
    fn parse(package: &ProofPackage) -> Result<Self, AppError> {
        if package.version != PROOF_PACKAGE_VERSION {
            return Err(invalid_proof(format!(
                "versi paket {} tidak dikenal",
                package.version
            )));
        }
        if package.stream > MAX_STREAM || package.batch_id == 0 || package.seq == 0 {
            return Err(invalid_proof("stream, batch, atau seq tidak sah"));
        }
        if package.proof.len() > MAX_PROOF_SIBLINGS {
            return Err(invalid_proof(format!(
                "proof lebih dari {MAX_PROOF_SIBLINGS} langkah"
            )));
        }
        let contract = package
            .contract
            .parse()
            .map_err(|_| invalid_proof("alamat kontrak tidak sah"))?;
        let hash = |field: &str, text: &str| {
            parse_hash(text).ok_or_else(|| invalid_proof(format!("{field} bukan hash 32 byte")))
        };
        let siblings = package
            .proof
            .iter()
            .map(|sibling| hash("proof", sibling))
            .collect::<Result<Vec<_>, _>>()?;
        let sibling_on_left: u64 = package
            .sibling_on_left
            .parse()
            .map_err(|_| invalid_proof("sibling_on_left bukan bilangan bulat"))?;
        if siblings.len() < u64::BITS as usize && sibling_on_left >> siblings.len() != 0 {
            return Err(invalid_proof(
                "sibling_on_left punya bit di luar panjang proof",
            ));
        }
        check_payload_identity(package)?;
        Ok(Self {
            contract,
            salt: hash("salt", &package.salt)?,
            leaf: hash("leaf", &package.leaf)?,
            merkle_root: hash("merkle_root", &package.merkle_root)?,
            proof: MerkleProof {
                siblings,
                sibling_on_left,
            },
        })
    }
}

fn check_payload_identity(package: &ProofPackage) -> Result<(), AppError> {
    let payload: serde_json::Value =
        serde_json::from_str(&package.payload).map_err(|_| invalid_proof("payload bukan JSON"))?;
    let seq = payload.get("seq").and_then(serde_json::Value::as_u64);
    let version = payload.get("v").and_then(serde_json::Value::as_u64);
    if seq != Some(package.seq) || version != Some(u64::from(package.hash_version)) {
        return Err(invalid_proof(
            "seq atau versi di payload tidak sama dengan paket",
        ));
    }
    Ok(())
}

fn invalid_proof(detail: impl Into<String>) -> AppError {
    anchor_error(AnchorFailureKind::InvalidProof, detail)
}
