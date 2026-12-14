use std::time::Duration;

use chrono::{DateTime, Utc};
use ledger_app::{
    KnowledgeChunk, KnowledgeDocType, KnowledgeError, KnowledgeErrorKind, KnowledgeQuery,
    KnowledgeResult, KnowledgeSearch, KnowledgeStatus, KnowledgeSuggestion,
};
use reqwest::header::CONTENT_TYPE;
use reqwest::{redirect, Client, Response, StatusCode, Url};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use uuid::Uuid;

pub const ML_WORKER_URL_ENV: &str = "ML_WORKER_URL";
pub const DEFAULT_ML_WORKER_URL: &str = "http://127.0.0.1:8765";
pub const MAX_RESPONSE_BYTES: usize = 1024 * 1024;
pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(90);
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);

const SEARCH_PATH: &str = "rag/search";
const MAX_ATTEMPTS: u8 = 3;
const MAX_TITLE_CHARS: usize = 300;
const MAX_SOURCE_PATH_CHARS: usize = 512;
const MAX_SECTION_CHARS: usize = 500;
const MAX_CONTENT_CHARS: usize = 8000;
const MAX_ASSET_CHARS: usize = 32;
const MAX_TOPIC_CHARS: usize = 500;

#[derive(Error, Debug, Clone, PartialEq, Eq)]
pub enum MlWorkerClientError {
    #[error("alamat ml-worker tidak sah: {0}")]
    InvalidUrl(String),

    #[error("klien HTTP ml-worker gagal dibuat: {0}")]
    Client(String),
}

#[derive(Debug, Clone)]
pub struct MlWorkerClient {
    client: Client,
    search_url: Url,
}

impl MlWorkerClient {
    pub fn new(base_url: &str) -> Result<Self, MlWorkerClientError> {
        let base_url = parse_base_url(base_url)?;
        let search_url = base_url
            .join(SEARCH_PATH)
            .map_err(|_| invalid("alamat pencarian tidak dapat dibentuk"))?;
        let _ = rustls::crypto::ring::default_provider().install_default();
        let client = Client::builder()
            .user_agent(concat!("zenith-ledger/", env!("CARGO_PKG_VERSION")))
            .timeout(REQUEST_TIMEOUT)
            .connect_timeout(CONNECT_TIMEOUT)
            .redirect(redirect::Policy::none())
            .no_proxy()
            .build()
            .map_err(|error| MlWorkerClientError::Client(error.without_url().to_string()))?;
        Ok(Self { client, search_url })
    }

    pub fn from_environment() -> Result<Self, MlWorkerClientError> {
        let configured = std::env::var(ML_WORKER_URL_ENV).ok();
        let base_url = configured
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .unwrap_or(DEFAULT_ML_WORKER_URL);
        Self::new(base_url)
    }

    pub fn search_url(&self) -> &Url {
        &self.search_url
    }
}

impl KnowledgeSearch for MlWorkerClient {
    async fn search(&self, query: &KnowledgeQuery) -> Result<KnowledgeResult, KnowledgeError> {
        let body = serde_json::to_vec(&WireRequest::from(query))
            .map_err(|_| malformed("permintaan pencarian catatan gagal dibentuk"))?;
        let response = self
            .client
            .post(self.search_url.clone())
            .header(CONTENT_TYPE, "application/json")
            .body(body)
            .send()
            .await
            .map_err(network_error)?;
        let status = response.status();
        let payload = read_capped(response).await?;
        match status {
            StatusCode::OK => parse_result(&payload, query),
            StatusCode::UNPROCESSABLE_ENTITY | StatusCode::BAD_REQUEST => Err(KnowledgeError::new(
                KnowledgeErrorKind::Rejected,
                "ml-worker menolak argumen pencarian catatan",
            )),
            StatusCode::SERVICE_UNAVAILABLE => Err(KnowledgeError::new(
                KnowledgeErrorKind::Unavailable,
                "indeks catatan atau model pencarian belum siap",
            )),
            other => Err(KnowledgeError::new(
                KnowledgeErrorKind::Unavailable,
                format!("ml-worker gagal menjawab (status {})", other.as_u16()),
            )),
        }
    }
}

#[derive(Serialize)]
struct WireRequest<'a> {
    query: &'a str,
    as_of: String,
    doc_types: Vec<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    asset: Option<&'a str>,
    top_k: u8,
}

impl<'a> From<&'a KnowledgeQuery> for WireRequest<'a> {
    fn from(query: &'a KnowledgeQuery) -> Self {
        Self {
            query: &query.query,
            as_of: query.as_of.to_rfc3339(),
            doc_types: query.doc_types.iter().map(|kind| kind.as_code()).collect(),
            asset: query.asset.as_deref(),
            top_k: query.top_k,
        }
    }
}

#[derive(Deserialize)]
struct WireResult {
    status: String,
    cached: bool,
    index_version: u64,
    attempts: u8,
    chunks: Vec<WireChunk>,
    best_score: Option<f64>,
    suggestion: Option<WireSuggestion>,
}

#[derive(Deserialize)]
struct WireChunk {
    chunk_id: Uuid,
    doc_id: Uuid,
    title: String,
    source_path: String,
    doc_type: String,
    asset: Option<String>,
    written_at: DateTime<Utc>,
    section: String,
    content: String,
    score: f64,
}

#[derive(Deserialize)]
struct WireSuggestion {
    topic: String,
    doc_types: Vec<String>,
    asset: Option<String>,
    written_before: DateTime<Utc>,
}

fn parse_result(payload: &[u8], query: &KnowledgeQuery) -> Result<KnowledgeResult, KnowledgeError> {
    let wire: WireResult = serde_json::from_slice(payload)
        .map_err(|_| malformed("respons pencarian catatan tidak berbentuk JSON yang dikenal"))?;
    let status = match wire.status.as_str() {
        "ok" => KnowledgeStatus::Ok,
        "insufficient" => KnowledgeStatus::Insufficient,
        _ => return Err(malformed("status pencarian catatan tidak dikenal")),
    };
    if wire.attempts > MAX_ATTEMPTS {
        return Err(malformed(
            "jumlah percobaan pencarian catatan tidak masuk akal",
        ));
    }
    if wire.chunks.len() > usize::from(query.top_k) {
        return Err(malformed("ml-worker mengembalikan potongan melebihi top_k"));
    }
    if wire.best_score.is_some_and(|score| !is_score(score)) {
        return Err(malformed("skor terbaik pencarian catatan di luar 0-1"));
    }
    let chunks = wire
        .chunks
        .into_iter()
        .map(|chunk| chunk_from_wire(chunk, query.as_of))
        .collect::<Result<Vec<_>, _>>()?;
    if status == KnowledgeStatus::Insufficient && chunks.len() > 1 {
        return Err(malformed(
            "hasil insufficient hanya boleh berisi satu potongan terdekat",
        ));
    }
    let suggestion = wire.suggestion.map(suggestion_from_wire).transpose()?;
    Ok(KnowledgeResult {
        status,
        cached: wire.cached,
        index_version: wire.index_version,
        attempts: wire.attempts,
        chunks,
        best_score: wire.best_score,
        suggestion,
    })
}

fn chunk_from_wire(
    chunk: WireChunk,
    as_of: DateTime<Utc>,
) -> Result<KnowledgeChunk, KnowledgeError> {
    let doc_type = KnowledgeDocType::from_code(&chunk.doc_type)
        .ok_or_else(|| malformed("jenis dokumen catatan tidak dikenal"))?;
    if chunk.written_at > as_of {
        return Err(malformed(
            "ml-worker mengembalikan catatan yang ditulis setelah as_of",
        ));
    }
    if !is_score(chunk.score) {
        return Err(malformed("skor potongan catatan di luar 0-1"));
    }
    let within = |text: &str, limit: usize| text.chars().count() <= limit;
    if chunk.title.trim().is_empty()
        || !within(&chunk.title, MAX_TITLE_CHARS)
        || chunk.source_path.trim().is_empty()
        || !within(&chunk.source_path, MAX_SOURCE_PATH_CHARS)
        || !within(&chunk.section, MAX_SECTION_CHARS)
        || chunk.content.trim().is_empty()
        || !within(&chunk.content, MAX_CONTENT_CHARS)
        || chunk
            .asset
            .as_deref()
            .is_some_and(|asset| !within(asset, MAX_ASSET_CHARS))
    {
        return Err(malformed("potongan catatan memiliki teks di luar batas"));
    }
    Ok(KnowledgeChunk {
        chunk_id: chunk.chunk_id,
        doc_id: chunk.doc_id,
        title: chunk.title,
        source_path: chunk.source_path,
        doc_type,
        asset: chunk.asset,
        written_at: chunk.written_at,
        section: chunk.section,
        content: chunk.content,
        score: chunk.score,
    })
}

fn suggestion_from_wire(suggestion: WireSuggestion) -> Result<KnowledgeSuggestion, KnowledgeError> {
    let doc_types = suggestion
        .doc_types
        .iter()
        .map(|code| {
            KnowledgeDocType::from_code(code)
                .ok_or_else(|| malformed("jenis dokumen saran tidak dikenal"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let topic: String = suggestion.topic.chars().take(MAX_TOPIC_CHARS).collect();
    Ok(KnowledgeSuggestion {
        topic,
        doc_types,
        asset: suggestion
            .asset
            .map(|asset| asset.chars().take(MAX_ASSET_CHARS).collect()),
        written_before: suggestion.written_before,
    })
}

fn is_score(score: f64) -> bool {
    score.is_finite() && (0.0..=1.0).contains(&score)
}

fn parse_base_url(base_url: &str) -> Result<Url, MlWorkerClientError> {
    let mut url = Url::parse(base_url.trim()).map_err(|_| invalid("alamat tidak dapat diurai"))?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(invalid("hanya http atau https yang diizinkan"));
    }
    if !matches!(
        url.host_str(),
        Some("127.0.0.1") | Some("localhost") | Some("[::1]")
    ) {
        return Err(invalid("ml-worker hanya boleh di alamat loopback"));
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err(invalid("alamat tidak boleh berisi kredensial"));
    }
    if url.query().is_some() || url.fragment().is_some() {
        return Err(invalid("alamat tidak boleh berisi query"));
    }
    if !url.path().ends_with('/') {
        let path = format!("{}/", url.path());
        url.set_path(&path);
    }
    Ok(url)
}

fn invalid(detail: &str) -> MlWorkerClientError {
    MlWorkerClientError::InvalidUrl(detail.to_string())
}

fn malformed(detail: &str) -> KnowledgeError {
    KnowledgeError::new(KnowledgeErrorKind::Malformed, detail)
}

fn network_error(error: reqwest::Error) -> KnowledgeError {
    let detail = if error.is_timeout() {
        "pencarian catatan melewati batas waktu"
    } else {
        "ml-worker tidak dapat dihubungi; jalankan layanan ml-worker"
    };
    KnowledgeError::new(KnowledgeErrorKind::Unavailable, detail)
}

fn too_large() -> KnowledgeError {
    malformed("respons pencarian catatan terlalu besar")
}

async fn read_capped(mut response: Response) -> Result<Vec<u8>, KnowledgeError> {
    let limit = u64::try_from(MAX_RESPONSE_BYTES).unwrap_or(u64::MAX);
    if response
        .content_length()
        .is_some_and(|length| length > limit)
    {
        return Err(too_large());
    }
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(network_error)? {
        if body.len() + chunk.len() > MAX_RESPONSE_BYTES {
            return Err(too_large());
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}
