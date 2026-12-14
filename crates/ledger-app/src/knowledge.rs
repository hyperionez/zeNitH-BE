use std::fmt;
use std::future::Future;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::AppError;

pub const MAX_KNOWLEDGE_QUERY_CHARS: usize = 500;
pub const MAX_KNOWLEDGE_ASSET_CHARS: usize = 32;
pub const MAX_KNOWLEDGE_TOP_K: u8 = 10;
pub const DEFAULT_KNOWLEDGE_TOP_K: u8 = 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KnowledgeDocType {
    Thesis,
    Journal,
    Philosophy,
    Research,
    AiAnalysis,
}

impl KnowledgeDocType {
    pub const ALL: [Self; 5] = [
        Self::Thesis,
        Self::Journal,
        Self::Philosophy,
        Self::Research,
        Self::AiAnalysis,
    ];

    pub fn as_code(self) -> &'static str {
        match self {
            Self::Thesis => "thesis",
            Self::Journal => "journal",
            Self::Philosophy => "philosophy",
            Self::Research => "research",
            Self::AiAnalysis => "ai_analysis",
        }
    }

    pub fn from_code(code: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|kind| kind.as_code() == code)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KnowledgeQuery {
    pub query: String,
    pub as_of: DateTime<Utc>,
    pub doc_types: Vec<KnowledgeDocType>,
    pub asset: Option<String>,
    pub top_k: u8,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KnowledgeStatus {
    Ok,
    Insufficient,
}

impl KnowledgeStatus {
    pub fn as_code(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Insufficient => "insufficient",
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct KnowledgeChunk {
    pub chunk_id: Uuid,
    pub doc_id: Uuid,
    pub title: String,
    pub source_path: String,
    pub doc_type: KnowledgeDocType,
    pub asset: Option<String>,
    pub written_at: DateTime<Utc>,
    pub section: String,
    pub content: String,
    pub score: f64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KnowledgeSuggestion {
    pub topic: String,
    pub doc_types: Vec<KnowledgeDocType>,
    pub asset: Option<String>,
    pub written_before: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct KnowledgeResult {
    pub status: KnowledgeStatus,
    pub cached: bool,
    pub index_version: u64,
    pub attempts: u8,
    pub chunks: Vec<KnowledgeChunk>,
    pub best_score: Option<f64>,
    pub suggestion: Option<KnowledgeSuggestion>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KnowledgeErrorKind {
    Unavailable,
    Rejected,
    Malformed,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KnowledgeError {
    pub kind: KnowledgeErrorKind,
    pub message: String,
}

impl KnowledgeError {
    pub fn new(kind: KnowledgeErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }
}

impl fmt::Display for KnowledgeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for KnowledgeError {}

pub trait KnowledgeSearch: Send + Sync {
    fn search(
        &self,
        query: &KnowledgeQuery,
    ) -> impl Future<Output = Result<KnowledgeResult, KnowledgeError>> + Send;
}

pub trait KnowledgeIndexStore: Send + Sync {
    fn knowledge_index_version(&self) -> impl Future<Output = Result<u64, AppError>> + Send;
}

#[derive(Debug, Clone, Copy, Default)]
pub struct NoKnowledgeSearch;

impl KnowledgeSearch for NoKnowledgeSearch {
    async fn search(&self, _query: &KnowledgeQuery) -> Result<KnowledgeResult, KnowledgeError> {
        Err(KnowledgeError::new(
            KnowledgeErrorKind::Unavailable,
            "pencarian catatan tidak dikonfigurasi",
        ))
    }
}
