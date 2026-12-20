use std::fmt;
use std::time::Duration;

use alloy::contract::Error as ContractError;
use alloy::primitives::utils::format_ether;
use alloy::primitives::{Address, B256, U256};
use alloy::providers::{DynProvider, Provider, ProviderBuilder};
use alloy::rpc::client::{ClientBuilder, RpcClient};
use alloy::rpc::types::TransactionReceipt;
use alloy::signers::local::PrivateKeySigner;
use alloy::signers::Signer;
use alloy::transports::http::{Http, HttpTransportSettings};
use alloy::transports::{RpcError, TransportError, TransportErrorKind};
use ledger_app::{
    AnchorConfig, AnchorReceipt, AnchorSubmission, ChainAnchor, ChainClientError, ChainErrorKind,
    ContractAddress, OnChainAnchor, OnChainStream, PriceSnapshot,
};
use ledger_hash::{Hash, MerkleProof};
use secrecy::{ExposeSecret, SecretString};

#[allow(clippy::too_many_arguments)]
mod abi {
    use alloy::sol;

    sol! {
        #[sol(rpc)]
        contract LedgerAnchor {
            function streams(uint8 stream) external view returns (uint64 lastBatchId, uint64 lastToSeq);
            function anchors(uint8 stream, uint64 batchId) external view returns (
                uint64 fromSeq,
                uint64 toSeq,
                uint64 timestamp,
                uint64 blockNumber,
                bytes32 merkleRoot,
                bytes32 headHash
            );
            function anchor(
                uint8 stream,
                uint64 batchId,
                uint64 fromSeq,
                uint64 toSeq,
                bytes32 merkleRoot,
                bytes32 headHash,
                uint32[] calldata perpIndices
            ) external;
            function verifyLeaf(uint8 stream, uint64 batchId, bytes32 leaf, bytes32[] calldata proof, uint256 siblingOnLeft)
                external view returns (bool);

            event Anchored(
                uint8 indexed stream,
                uint64 indexed batchId,
                uint64 fromSeq,
                uint64 toSeq,
                bytes32 merkleRoot,
                bytes32 headHash,
                uint64 timestamp
            );
            event PriceSnapshot(uint8 indexed stream, uint64 indexed batchId, uint32 perpIndex, uint64 rawOraclePx);
            event PriceSnapshotFailed(uint8 indexed stream, uint64 indexed batchId, uint32 perpIndex);

            error NotOwner();
            error UnknownStream();
            error BadBatchId();
            error BadRange();
            error TooManyAssets();
            error ProofTooLong();
        }
    }
}

use abi::LedgerAnchor;

const RATE_LIMIT_STATUS: u16 = 429;
const REDACTED_RPC: &str = "<rpc>";
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_RESPONSE_BYTES: usize = 2 * 1024 * 1024;
const MIN_REDACTED_PART_CHARS: usize = 8;

pub struct HyperEvmAnchor {
    provider: DynProvider,
    contract: ContractAddress,
    contract_address: Address,
    chain_id: u64,
    redactions: Vec<String>,
    can_sign: bool,
}

impl fmt::Debug for HyperEvmAnchor {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("HyperEvmAnchor")
            .field("contract", &self.contract)
            .field("chain_id", &self.chain_id)
            .field("can_sign", &self.can_sign)
            .finish_non_exhaustive()
    }
}

impl HyperEvmAnchor {
    pub fn read_only(config: &AnchorConfig) -> Result<Self, ChainClientError> {
        let url = parsed_url(config)?;
        let redactions = redactions_for(config, &url);
        let provider = ProviderBuilder::new()
            .connect_client(rpc_client(url)?)
            .erased();
        Ok(Self::assemble(provider, config, redactions, false))
    }

    pub fn with_signer(
        config: &AnchorConfig,
        private_key: &SecretString,
    ) -> Result<Self, ChainClientError> {
        let url = parsed_url(config)?;
        let redactions = redactions_for(config, &url);
        let signer: PrivateKeySigner =
            private_key.expose_secret().trim().parse().map_err(|_| {
                ChainClientError::new(ChainErrorKind::MissingSigner, "kunci signer tidak sah")
            })?;
        let signer = signer.with_chain_id(Some(config.chain_id));
        let provider = ProviderBuilder::new()
            .disable_recommended_fillers()
            .with_gas_estimation()
            .with_simple_nonce_management()
            .with_chain_id(config.chain_id)
            .wallet(signer)
            .connect_client(rpc_client(url)?)
            .erased();
        Ok(Self::assemble(provider, config, redactions, true))
    }

    fn assemble(
        provider: DynProvider,
        config: &AnchorConfig,
        redactions: Vec<String>,
        can_sign: bool,
    ) -> Self {
        Self {
            provider,
            contract: config.contract,
            contract_address: Address::from(*config.contract.as_bytes()),
            chain_id: config.chain_id,
            redactions,
            can_sign,
        }
    }

    pub async fn balance(&self, account: ContractAddress) -> Result<String, ChainClientError> {
        self.ensure_chain().await?;
        let wei = self
            .provider
            .get_balance(Address::from(*account.as_bytes()))
            .await
            .map_err(|error| self.transport_error(&error))?;
        Ok(format_ether(wei))
    }

    fn instance(&self) -> LedgerAnchor::LedgerAnchorInstance<&DynProvider> {
        LedgerAnchor::new(self.contract_address, &self.provider)
    }

    fn contract_error(&self, error: &ContractError) -> ChainClientError {
        if let Some(reverted) =
            error.as_decoded_interface_error::<LedgerAnchor::LedgerAnchorErrors>()
        {
            return ChainClientError::new(ChainErrorKind::Reverted, revert_name(&reverted));
        }
        match error {
            ContractError::TransportError(transport) => self.transport_error(transport),
            ContractError::ZeroData(..) => ChainClientError::new(
                ChainErrorKind::Malformed,
                "alamat kontrak tidak berisi kontrak LedgerAnchor",
            ),
            other => {
                ChainClientError::new(ChainErrorKind::Malformed, self.redacted(&other.to_string()))
            }
        }
    }

    fn transport_error(&self, error: &TransportError) -> ChainClientError {
        match error {
            RpcError::Transport(kind) => {
                let rate_limited = kind
                    .as_http_error()
                    .is_some_and(|http| http.status == RATE_LIMIT_STATUS)
                    || matches!(kind, TransportErrorKind::HttpErrorWithRetryAfter { .. });
                if rate_limited {
                    return ChainClientError::new(
                        ChainErrorKind::RateLimited,
                        "RPC membatasi permintaan (429)",
                    );
                }
                let detail = match kind.as_http_error() {
                    Some(http) => format!("RPC menjawab HTTP {}", http.status),
                    None => "koneksi ke RPC gagal atau timeout".to_string(),
                };
                ChainClientError::new(ChainErrorKind::Network, detail)
            }
            RpcError::ErrorResp(payload) => {
                let detail =
                    self.redacted(&format!("RPC error {}: {}", payload.code, payload.message));
                if payload.as_revert_data().is_some() {
                    ChainClientError::new(ChainErrorKind::Reverted, detail)
                } else if payload.is_retry_err() {
                    ChainClientError::new(ChainErrorKind::RateLimited, detail)
                } else {
                    ChainClientError::new(ChainErrorKind::Network, detail)
                }
            }
            RpcError::NullResp => {
                ChainClientError::new(ChainErrorKind::Network, "RPC menjawab kosong")
            }
            _ => ChainClientError::new(ChainErrorKind::Malformed, "jawaban RPC tidak bisa dibaca"),
        }
    }

    fn redacted(&self, detail: &str) -> String {
        self.redactions
            .iter()
            .filter(|secret| !secret.is_empty())
            .fold(detail.to_string(), |text, secret| {
                text.replace(secret.as_str(), REDACTED_RPC)
            })
    }

    fn receipt_prices(&self, receipt: &TransactionReceipt) -> Vec<PriceSnapshot> {
        receipt
            .inner
            .logs()
            .iter()
            .filter(|log| log.address() == self.contract_address)
            .filter_map(|log| {
                if let Ok(decoded) = log.log_decode::<LedgerAnchor::PriceSnapshot>() {
                    let event = decoded.inner.data;
                    return Some(PriceSnapshot {
                        perp_index: event.perpIndex,
                        raw_oracle_px: Some(event.rawOraclePx),
                    });
                }
                log.log_decode::<LedgerAnchor::PriceSnapshotFailed>()
                    .ok()
                    .map(|decoded| PriceSnapshot {
                        perp_index: decoded.inner.data.perpIndex,
                        raw_oracle_px: None,
                    })
            })
            .collect()
    }

    async fn ensure_chain(&self) -> Result<(), ChainClientError> {
        let reported = self.chain_id().await?;
        if reported != self.chain_id {
            return Err(ChainClientError::new(
                ChainErrorKind::WrongChain,
                format!("RPC melapor chain {reported}, pengaturan {}", self.chain_id),
            ));
        }
        Ok(())
    }
}

impl ChainAnchor for HyperEvmAnchor {
    async fn chain_id(&self) -> Result<u64, ChainClientError> {
        self.provider
            .get_chain_id()
            .await
            .map_err(|error| self.transport_error(&error))
    }

    fn contract(&self) -> ContractAddress {
        self.contract
    }

    async fn stream_state(&self, stream: u8) -> Result<OnChainStream, ChainClientError> {
        let state = self
            .instance()
            .streams(stream)
            .call()
            .await
            .map_err(|error| self.contract_error(&error))?;
        Ok(OnChainStream {
            last_batch_id: state.lastBatchId,
            last_to_seq: state.lastToSeq,
        })
    }

    async fn anchor_at(
        &self,
        stream: u8,
        batch_id: u64,
    ) -> Result<OnChainAnchor, ChainClientError> {
        let anchored = self
            .instance()
            .anchors(stream, batch_id)
            .call()
            .await
            .map_err(|error| self.contract_error(&error))?;
        Ok(OnChainAnchor {
            from_seq: anchored.fromSeq,
            to_seq: anchored.toSeq,
            timestamp: anchored.timestamp,
            block_number: anchored.blockNumber,
            merkle_root: anchored.merkleRoot.0,
            head_hash: anchored.headHash.0,
        })
    }

    async fn submit_anchor(&self, submission: &AnchorSubmission) -> Result<Hash, ChainClientError> {
        if !self.can_sign {
            return Err(ChainClientError::new(
                ChainErrorKind::MissingSigner,
                "klien chain dibuat tanpa kunci signer",
            ));
        }
        self.ensure_chain().await?;
        let pending = self
            .instance()
            .anchor(
                submission.stream,
                submission.batch_id,
                submission.from_seq,
                submission.to_seq,
                B256::from(submission.merkle_root),
                B256::from(submission.head_hash),
                submission.perp_indices.clone(),
            )
            .send()
            .await
            .map_err(|error| self.contract_error(&error))?;
        Ok(pending.tx_hash().0)
    }

    async fn receipt(&self, tx_hash: Hash) -> Result<Option<AnchorReceipt>, ChainClientError> {
        let receipt = self
            .provider
            .get_transaction_receipt(B256::from(tx_hash))
            .await
            .map_err(|error| self.transport_error(&error))?;
        let Some(receipt) = receipt else {
            return Ok(None);
        };
        let Some(block_number) = receipt.block_number else {
            return Ok(None);
        };
        Ok(Some(AnchorReceipt {
            success: receipt.status(),
            block_number,
            prices: self.receipt_prices(&receipt),
        }))
    }

    async fn verify_leaf(
        &self,
        stream: u8,
        batch_id: u64,
        leaf: Hash,
        proof: &MerkleProof,
    ) -> Result<bool, ChainClientError> {
        let siblings: Vec<B256> = proof
            .siblings
            .iter()
            .map(|sibling| B256::from(*sibling))
            .collect();
        self.instance()
            .verifyLeaf(
                stream,
                batch_id,
                B256::from(leaf),
                siblings,
                U256::from(proof.sibling_on_left),
            )
            .call()
            .await
            .map_err(|error| self.contract_error(&error))
    }
}

pub fn signer_address(private_key: &SecretString) -> Result<ContractAddress, ChainClientError> {
    let signer: PrivateKeySigner = private_key.expose_secret().trim().parse().map_err(|_| {
        ChainClientError::new(ChainErrorKind::MissingSigner, "kunci signer tidak sah")
    })?;
    Ok(ContractAddress::from_bytes(signer.address().into_array()))
}

fn parsed_url(config: &AnchorConfig) -> Result<reqwest::Url, ChainClientError> {
    config
        .validate()
        .map_err(|error| ChainClientError::new(ChainErrorKind::Malformed, error.to_string()))?;
    let url: reqwest::Url = config
        .rpc_url
        .parse()
        .map_err(|_| ChainClientError::new(ChainErrorKind::Malformed, "RPC URL tidak sah"))?;
    let has_credentials = !url.username().is_empty() || url.password().is_some();
    if has_credentials || url.host_str().is_none_or(str::is_empty) {
        return Err(ChainClientError::new(
            ChainErrorKind::Malformed,
            "RPC URL harus punya host dan tanpa user:password",
        ));
    }
    Ok(url)
}

fn redactions_for(config: &AnchorConfig, url: &reqwest::Url) -> Vec<String> {
    let normalized = url.as_str().to_string();
    let trimmed = normalized.trim_end_matches('/').to_string();
    let mut redactions = vec![config.rpc_url.clone(), normalized, trimmed];
    let query = url.query().unwrap_or_default();
    let path = url.path().trim_matches('/');
    let mut parts: Vec<String> = vec![query.to_string(), path.to_string()];
    parts.extend(path.split('/').map(str::to_string));
    parts.extend(query.split('&').flat_map(|pair| {
        let value = pair.split_once('=').map_or(pair, |(_, value)| value);
        [pair.to_string(), value.to_string()]
    }));
    parts.extend(
        url.query_pairs()
            .flat_map(|(name, value)| [name.into_owned(), value.into_owned()]),
    );
    let decoded: Vec<String> = parts
        .iter()
        .filter_map(|part| percent_decoded(part))
        .collect();
    parts.extend(decoded);
    redactions.extend(
        parts
            .into_iter()
            .filter(|part| part.chars().count() >= MIN_REDACTED_PART_CHARS),
    );
    redactions.sort_by_key(|secret| std::cmp::Reverse(secret.len()));
    redactions.dedup();
    redactions
}

fn percent_decoded(text: &str) -> Option<String> {
    if !text.contains('%') && !text.contains('+') {
        return None;
    }
    let bytes = text.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while let Some(&byte) = bytes.get(index) {
        let escaped = (byte == b'%')
            .then(|| bytes.get(index + 1..index + 3))
            .flatten()
            .and_then(|digits| std::str::from_utf8(digits).ok())
            .and_then(|digits| u8::from_str_radix(digits, 16).ok());
        match (escaped, byte) {
            (Some(value), _) => {
                decoded.push(value);
                index += 3;
            }
            (None, b'+') => {
                decoded.push(b' ');
                index += 1;
            }
            (None, other) => {
                decoded.push(other);
                index += 1;
            }
        }
    }
    String::from_utf8(decoded).ok()
}

fn rpc_client(url: reqwest::Url) -> Result<RpcClient, ChainClientError> {
    install_tls_provider();
    let http_client = reqwest::Client::builder()
        .connect_timeout(CONNECT_TIMEOUT)
        .timeout(REQUEST_TIMEOUT)
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|_| ChainClientError::new(ChainErrorKind::Network, "klien HTTP gagal dibuat"))?;
    let transport = Http::with_client(http_client, url)
        .with_settings(HttpTransportSettings::new().with_max_response_size(MAX_RESPONSE_BYTES));
    let is_local = transport.guess_local();
    Ok(ClientBuilder::default().transport(transport, is_local))
}

fn install_tls_provider() {
    let _ = rustls::crypto::ring::default_provider().install_default();
}

fn revert_name(reverted: &LedgerAnchor::LedgerAnchorErrors) -> &'static str {
    match reverted {
        LedgerAnchor::LedgerAnchorErrors::NotOwner(_) => "NotOwner",
        LedgerAnchor::LedgerAnchorErrors::UnknownStream(_) => "UnknownStream",
        LedgerAnchor::LedgerAnchorErrors::BadBatchId(_) => "BadBatchId",
        LedgerAnchor::LedgerAnchorErrors::BadRange(_) => "BadRange",
        LedgerAnchor::LedgerAnchorErrors::TooManyAssets(_) => "TooManyAssets",
        LedgerAnchor::LedgerAnchorErrors::ProofTooLong(_) => "ProofTooLong",
    }
}
