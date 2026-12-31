use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use ledger_core::{Event, EventType, LedgerError, LedgerState};
use ledger_hash::{Hash, HashError};
use rust_decimal::Decimal;
use thiserror::Error;
use uuid::Uuid;

mod anchor;
mod anomalies;
mod assistant;
mod backtest;
mod cache;
mod canonical;
mod categories;
mod cost_basis;
mod coverage;
mod exchange;
mod exchange_csv;
mod experiment;
mod exposure;
mod forecast;
mod forecast_report;
mod import_drafts;
mod in_memory;
mod in_memory_anchor;
mod knowledge;
mod llm;
mod market;
mod news;
mod performance;
mod proposals;
mod query;
mod rebalance;
mod reconcile;
mod risk;
mod risk_snapshots;
mod simulate;
mod system;
mod tools;
mod use_cases;
mod valuation;

pub use analytics::risk_attribution::MultivariateFhsMode;
pub use anchor::{
    anchor_due, anchor_overview, clip_error, hex_text, parse_hash, parse_hex_bytes,
    run_anchor_cycle, run_experiment_anchor_cycle, run_forecast_anchor_cycle,
    verify_history_against_chain, verify_proof_package, verify_record, AnchorConfig,
    AnchorCycleOutcome, AnchorDueReason, AnchorFailure, AnchorFailureKind, AnchorKey,
    AnchorOverview, AnchorReceipt, AnchorRecord, AnchorSchedule, AnchorStatus, AnchorStore,
    AnchorSubmission, ChainAnchor, ChainClientError, ChainConfirmation, ChainErrorKind,
    ChainHistory, ChainItem, ContractAddress, LedgerTamper, OnChainAnchor, OnChainStream,
    PriceSnapshot, ProofCheck, ProofPackage, ANCHOR_EVENT_THRESHOLD, ANCHOR_MAX_AGE,
    EXPERIMENT_STREAM, FORECAST_STREAM, LEDGER_STREAM, MAX_ANCHOR_ERROR_CHARS, MAX_PERP_INDICES,
    MAX_PROOF_SIBLINGS, MAX_RPC_URL_BYTES, MAX_STREAM, PROOF_PACKAGE_VERSION, RECEIPT_FIRST_WAIT,
    RECEIPT_MAX_WAIT, RECEIPT_TOTAL_WAIT, SUBMITTED_STALE_AFTER,
};
pub use anomalies::{
    anomaly_report, confirm_transaction_anomaly, list_transaction_anomaly_confirmations,
    transaction_anomalies, unconfirm_transaction_anomaly, AnomalyReport, EcodFeatureKind,
    InMemoryTransactionAnomalyConfirmationStore, TransactionAnomaly, TransactionAnomalyCode,
    TransactionAnomalyConfirmation, TransactionAnomalyConfirmationStore, TransactionAnomalyLayer,
    TransactionAnomalyStatus, COIN_ID_PRICE_DEVIATION_THRESHOLD, FEE_MIN_NOTIONAL_USD,
    FEE_RATIO_THRESHOLD, LIQUID_PRICE_DEVIATION_THRESHOLD, MARKET_ANOMALY_WINDOW_DAYS,
    MAX_ANOMALY_CONFIRMATION_NOTE_CHARS, MAX_ANOMALY_CONFIRMATION_ROWS,
    NEAR_DUPLICATE_QTY_TOLERANCE, NEAR_DUPLICATE_WINDOW_SECONDS, PRICE_MATCH_MAX_HOURS,
};
pub use assistant::{
    ask_assistant, data_version, AskAssistantRequest, AssistantLocale, AssistantReply, ChatTurn,
    QuickPromptId, MAX_ASSISTANT_QUESTION_CHARS, MAX_HISTORY_TURNS, MAX_HISTORY_TURN_CHARS,
    MAX_TOOL_CALLS_PER_TURN, MAX_TOOL_ROUNDS,
};
pub use backtest::{
    allocation_backtest, AllocationBacktest, BacktestPoint, BacktestWindow, BACKTEST_BASE_INDEX,
    BACKTEST_INDEX_DECIMAL_PLACES,
};
pub use cache::{CacheStats, CachedLedgerStore};
pub use categories::{
    asset_categories, classify_coin_categories, classify_other_categories_with_llm,
    refresh_categories, AssetCategory, CategoryFallbackReport, CategoryOrigin, CategoryOutcome,
    CategoryRefresh, CategoryRefreshReport, CategorySource, CategoryStore, ClassifiedAssetCategory,
    FetchedCategory, StoredCategory, CATEGORY_STALE_AFTER_DAYS, MAX_CATEGORY_LOOKUPS_PER_REFRESH,
};
pub use cost_basis::{cost_basis_history, CostBasisPoint, SwapRole};
pub use coverage::{price_coverage, AssetCoverage};
pub use exchange::{
    sanitize_raw, sync_exchange, validate_fill, AccountScope, ExchangeApiKeyInfo,
    ExchangeClientError, ExchangeErrorKind, ExchangeFill, ExchangeFillStore, ExchangeId,
    ExchangeSource, ExchangeSyncBatch, ExchangeSyncCursor, ExchangeSyncReport, FillKind,
    IngestChannel, NoSyncProgress, ReconciliationResolution, ReconciliationResolutionStore,
    ReconciliationRevision, ResolutionStatus, SyncProgress, SyncProgressSink, SyncStream,
    TradeSide, WalletBalanceSnapshot, KEY_EXPIRES_SOON_DAYS, MAX_BALANCE_SNAPSHOT_BYTES,
    MAX_EXCHANGE_RETRY_WAIT, MAX_EXTERNAL_ID_CHARS, MAX_FILL_ASSET_CHARS, MAX_FILL_ID_CHARS,
    MAX_FILL_RAW_BYTES, MAX_SYNC_CURSOR_CHARS, MAX_SYNC_FUTURE_SKEW, MAX_SYNC_RANGE_DAYS,
};
pub use exchange_csv::{
    import_exchange_statement_csv, parse_statement_csv, ParsedStatement, StatementCsvPreset,
    StatementImportReport, MAX_STATEMENT_CSV_BYTES, MAX_STATEMENT_CSV_ROWS,
};
pub use experiment::{
    record_experiment, verify_experiment_links, ExperimentDraft, ExperimentStore,
    InMemoryExperimentStore, StoredExperiment,
};
pub use exposure::{
    asset_correlations, asset_market_stats, stress_test, AssetMarketStats, AssetShock,
    CorrelationReport, ShockMethod, StressReport, StressResult, StressScenario,
    BASIS_POINT_DECIMAL_PLACES, BETA_WINDOW_DAYS, HISTORICAL_REPLAY_DAYS, MAX_CORRELATION_ASSETS,
    MAX_STRESS_BETA, MAX_STRESS_GAIN, STRESS_BENCHMARK_SHOCKS, STRESS_COMBINED_ALTCOIN_SHOCK,
    STRESS_COMBINED_BENCHMARK_SHOCK,
};
pub use forecast::{
    is_forecastable_asset, sync_forecast_assets, verify_forecast_links, ForecastStore,
    InMemoryForecastStore, StoredForecast, MAX_FORECAST_ASSETS, MAX_FORECAST_MODEL_CHARS,
    STABLE_ASSETS,
};
pub use forecast_report::{
    anchor_timing, es_target, forecast_risk_attribution, forecast_risk_report,
    forecast_risk_report_with_snapshots, var_target, AnchorTiming, AssetForecast,
    AssetRiskAttribution, AssetTrackRecord, CorrelationSource, CoverageSummary,
    ForecastRiskAttributionReport, ForecastRiskReport, LevelForecast, PortfolioForecast,
    PortfolioRiskAttribution, TailCount, TrackDay, BTC_FACTOR_ASSET, CORRELATION_WINDOW_DAYS,
    RESIDUAL_WINDOW_DAYS, SHORT_HISTORY_MODEL, TARGET_VOLATILITY_1D, TARGET_VOLATILITY_7D,
    TRACK_RECORD_DAYS, VAR_LEVELS,
};
pub use import_drafts::{
    image_mime_type, import_csv, import_csv_with_llm_mapping, import_screenshot, CsvPreset,
    ImportErrorCode, ImportFailure, ImportRowError, ImportRowErrorCode, MAX_CSV_BYTES,
    MAX_CSV_COLUMNS, MAX_IMAGE_BYTES, MAX_IMPORT_ROWS, MAX_LLM_SAMPLE_BYTES, MAX_LLM_SAMPLE_ROWS,
    MAX_SCREENSHOT_DRAFTS,
};
pub use in_memory::{
    InMemoryCategoryStore, InMemoryLedgerStore, InMemoryLlmStore, InMemoryPriceStore,
    InMemoryReconciliationStore, InMemorySettingsStore,
};
pub use in_memory_anchor::{FakeChainAnchor, InMemoryAnchorStore, InMemoryStreamLock};
pub use knowledge::{
    KnowledgeChunk, KnowledgeDocType, KnowledgeError, KnowledgeErrorKind, KnowledgeIndexStore,
    KnowledgeQuery, KnowledgeResult, KnowledgeSearch, KnowledgeStatus, KnowledgeSuggestion,
    NoKnowledgeSearch, DEFAULT_KNOWLEDGE_TOP_K, MAX_KNOWLEDGE_ASSET_CHARS,
    MAX_KNOWLEDGE_QUERY_CHARS, MAX_KNOWLEDGE_TOP_K,
};
pub use llm::{
    check_llm_privacy, clear_llm_cache, llm_telemetry, CachedAnswer, DatabaseClass, FinishReason,
    LlmAccess, LlmBillingTier, LlmCacheStore, LlmCall, LlmCallStatus, LlmCallStore, LlmClient,
    LlmClientError, LlmErrorKind, LlmMessage, LlmModels, LlmOperation, LlmPart, LlmRequest,
    LlmResponse, LlmRole, LlmRuntime, LlmTelemetry, LlmUsage, PrivacyBlockReason, ToolDeclaration,
    BASE_RETRY_WAIT, MAX_INTERACTIVE_RETRY_AFTER, MAX_RATE_LIMIT_RETRIES, MAX_RETRY_WAIT,
    MAX_TELEMETRY_DAYS,
};
pub use market::{
    clip_untrusted, daily_close_hour, day_start, hour_floor, is_exchange_symbol, is_hour_aligned,
    validate_asset_symbol, validate_coin_id, validate_source_name, validate_target_allocation,
    CoinCandidate, CoinDirectory, FallbackPriceSource, HourRange, HourlyClose, PriceFailureKind,
    PriceInterval, PriceLookup, PricePoint, PriceSource, PriceStore, Settings, SettingsStore,
    SourcedCloses, BACKFILL_DAYS, DAILY_CLOSE_HOUR, DEFAULT_BENCHMARK_ASSET,
    MAX_ASSET_SYMBOL_BYTES, MAX_BACKUP_INTERVAL_HOURS, MAX_BACKUP_TARGET_BYTES,
    MAX_COIN_CANDIDATES, MAX_COIN_ID_BYTES, MAX_COIN_ID_ENTRIES, MAX_CONCURRENT_PRICE_FETCHES,
    MAX_GAP_RANGES_PER_REFRESH, MAX_PREVIEW_DAYS, MAX_PRICE_JUMP_RATIO, MAX_SOURCE_NAME_BYTES,
    MAX_TARGET_ALLOCATION_ENTRIES, MAX_UNTRUSTED_TEXT_CHARS, PRICE_CEILING, PRICE_DECIMAL_PLACES,
    PRICE_JUMP_RETRY_DELAY, SETTINGS_RATE_DECIMAL_PLACES, STALE_AFTER_HOURS, USD_CASH_ASSET,
};
pub use news::{latest_news, NewsArticle, NewsDigest, NewsSource, MAX_NEWS_ARTICLES};
pub use performance::{
    covered_daily_returns, performance_history, performance_overview, return_attribution,
    AssetAttribution, CarriedPrice, CoveredDailyReturn, DrawdownPoint, MonthlyReturn,
    PerformanceHistory, PerformanceOverview, PerformancePeriod, PeriodPerformance,
    ReturnAttribution, ReturnDistribution, RollingPoint, DAY_REFERENCE_MAX_AGE_HOURS,
    MONTH_REFERENCE_MAX_AGE_HOURS, PRICE_LOAD_DAYS_BEFORE_FIRST_EVENT, RETURN_HISTOGRAM_BINS,
    ROLLING_WINDOW_DAYS, WEEK_REFERENCE_MAX_AGE_HOURS,
};
pub use proposals::{
    approve_proposal_batch, count_pending_batches, create_proposals, list_proposal_batches,
    normalize_draft, page_proposal_batches, preview_proposal_batch, reject_proposal_batch,
    summary_delta, update_proposal_draft, ApprovedProposalBatch, CreatedProposalBatch, DraftInput,
    PositionDelta, Proposal, ProposalBatch, ProposalBatchCursor, ProposalBatchPage,
    ProposalBatchPreview, ProposalDraft, ProposalItemError, ProposalSource, ProposalStatus,
    ProposalStore, ProposalWarning, ProposalWarningCode, SummaryDelta, WarningAmounts,
    MAX_PROPOSAL_BATCH_DRAFTS, MAX_PROPOSAL_BATCH_PAGE, MAX_PROPOSAL_NOTE_CHARS,
    MAX_PROPOSAL_WARNINGS, MAX_RATIONALE_CHARS,
};
pub use query::{
    EventFilter, EventPage, EventPreview, EventView, LedgerSummary, PageRequest, PageSize,
    PositionView, MAX_FILTER_TEXT_BYTES,
};
pub use rebalance::{
    rebalance_plan, RebalanceLeg, RebalancePlan, RebalanceSkip, REBALANCE_QUANTITY_DECIMAL_PLACES,
};
pub use reconcile::{
    count_open_reconciliation_findings, draft_proposals_from_findings, finding_fingerprint,
    finding_json, reconciliation_diff, reconciliation_diff_json, resolve_reconciliation_finding,
    unresolve_reconciliation_finding, validate_fingerprint, ExchangeFindingValues, FindingKind,
    LedgerFindingValues, ReconciliationCoverage, ReconciliationDiff, ReconciliationFinding,
    ReconciliationQuery, ReconciliationSummary, WalletDelta, DEFAULT_RECONCILE_LIMIT,
    DEFAULT_RECONCILE_TOOL_LIMIT, FINGERPRINT_HEX_CHARS, MAX_RECONCILE_LIMIT,
    MAX_RECONCILIATION_PROPOSAL_FINDINGS, MAX_RESOLUTION_NOTE_CHARS,
};
pub use risk::{
    asset_daily_returns, first_event_day, risk_report, AnalyticsReturns, BenchmarkMetrics,
    DailyCloses, EquityPoint, ExcludedAsset, ExclusionReason, ForwardRisk, HistoricalRisk,
    PerformanceMetrics, RiskReport, RiskWindow, Undefined, WeightedAsset,
};
pub use risk_snapshots::{
    market_regime, CorrelationSnapshot, InMemoryRiskSnapshotStore, MarketAnomaly,
    MarketAnomalyDirection, MarketAnomalySignal, MarketRegimeSummary, RegimeLabel, RegimeSnapshot,
    RiskSnapshotStore, SnapshotAssetTier, MAX_MARKET_ANOMALY_ROWS, MAX_SNAPSHOT_AGE_DAYS,
    MAX_SNAPSHOT_ASSETS, REGIME_ASSET, REGIME_HISTORY_DAYS,
};
pub use simulate::MAX_SIMULATED_TRADES;
pub use system::{OsSaltSource, SystemClock, SystemSleeper};
pub use tools::{
    KnowledgeCitation, ToolCapabilities, ToolCitation, ToolDispatcher, ToolFailure,
    ToolFailureKind, ToolName, ToolOutcome, DEFAULT_TOOL_EVENT_PAGE_SIZE, MAX_PROPOSE_DRAFTS,
    MAX_TOOL_EVENT_PAGE_SIZE,
};
pub use use_cases::{
    current_state, event_detail, health, ledger_summary, list_events, preview_event,
    preview_reversal, record_event, reverse_event, verify_history, verify_stored_events,
};
pub use valuation::{
    accept_price_jump, allocation_drift, coin_id_candidates, load_settings, preview_source_closes,
    price_series, refresh_prices, update_settings, valuation, AllocationDrift, AssetRefresh,
    HoldingValuation, PriceRefreshReport, RefreshOutcome, Valuation, DUST_VALUE_USD,
};

pub const MANUAL_SOURCE: &str = "manual";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredEvent {
    pub event: Event,
    pub salt: Hash,
    pub leaf_hash: Hash,
    pub chain_hash: Hash,
    pub hash_version: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExportedEvent {
    pub stored_event: StoredEvent,
    pub hash_version: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventDraft {
    pub event_type: EventType,
    pub asset: Option<String>,
    pub quantity: Option<Decimal>,
    pub price_usd: Option<Decimal>,
    pub amount_usd: Decimal,
    pub fee_usd: Decimal,
    pub note: Option<String>,
    pub reverses_seq: Option<u64>,
    pub occurred_at: DateTime<Utc>,
    pub source: String,
    pub to_asset: Option<String>,
    pub to_quantity: Option<Decimal>,
}

#[derive(Error, Debug, PartialEq, Eq)]
pub enum DraftRejection {
    #[error(transparent)]
    Rule(#[from] LedgerError),

    #[error(transparent)]
    Format(#[from] HashError),
}

#[derive(Error, Debug)]
pub enum AppError {
    #[error(transparent)]
    Ledger(#[from] LedgerError),

    #[error("draft ditolak: {0}")]
    Rejected(DraftRejection),

    #[error(transparent)]
    Hash(#[from] HashError),

    #[error("penyimpanan gagal: {0}")]
    Store(String),

    #[error("sumber acak gagal: {0}")]
    Randomness(String),

    #[error("riwayat rusak di #{seq}: {reason}")]
    Tampered { seq: u64, reason: String },

    #[error("query tidak sah: {0}")]
    InvalidQuery(String),

    #[error("event #{seq} tidak ditemukan")]
    NotFound { seq: u64 },

    #[error("sumber harga gagal: {detail}")]
    PriceSource {
        kind: PriceFailureKind,
        detail: String,
    },

    #[error("sumber berita gagal: {0}")]
    NewsSource(String),

    #[error("pengaturan tidak sah: {0}")]
    InvalidSettings(String),

    #[error("skema database tertinggal: versi {applied}, aplikasi butuh {required}")]
    SchemaOutdated { applied: i64, required: i64 },

    #[error("{0}")]
    PrivacyBlocked(PrivacyBlockReason),

    #[error("penyedia AI gagal: {0}")]
    Llm(LlmClientError),

    #[error("usulan {id} tidak ditemukan")]
    ProposalNotFound { id: Uuid },

    #[error("usulan {id} sudah diputuskan")]
    ProposalConflict { id: Uuid },

    #[error("usulan urutan {batch_ord} ditolak: {rejection}")]
    ProposalRejected {
        batch_ord: u32,
        rejection: DraftRejection,
    },

    #[error("{0}")]
    Import(ImportFailure),

    #[error("exchange gagal: {0}")]
    Exchange(ExchangeClientError),

    #[error("{0}")]
    Anchor(AnchorFailure),
}

pub trait Clock: Send + Sync {
    fn now(&self) -> DateTime<Utc>;
}

pub trait Sleeper: Send + Sync {
    fn sleep(&self, duration: Duration) -> impl Future<Output = ()> + Send;
}

pub trait SaltSource: Send + Sync {
    fn next_salt(&self) -> Result<Hash, AppError>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LedgerHead {
    pub seq: u64,
    pub chain_hash: Hash,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LedgerProjection {
    pub head: Option<LedgerHead>,
    pub event_count: u64,
    pub state: LedgerState,
    pub events: Arc<[Event]>,
}

impl LedgerProjection {
    pub fn from_stored(stored_events: Vec<StoredEvent>) -> Result<Self, AppError> {
        use_cases::verify_links(&stored_events)?;
        let head = stored_events.last().map(|head_event| LedgerHead {
            seq: head_event.event.seq,
            chain_hash: head_event.chain_hash,
        });
        let event_count = u64::try_from(stored_events.len()).unwrap_or(u64::MAX);
        let events: Arc<[Event]> = stored_events
            .into_iter()
            .map(|stored_event| stored_event.event)
            .collect();
        let state = ledger_core::replay(&events)?;
        Ok(Self {
            head,
            event_count,
            state,
            events,
        })
    }
}

pub trait LedgerStore: Send + Sync {
    fn load_all(&self) -> impl Future<Output = Result<Vec<StoredEvent>, AppError>> + Send;

    fn head(&self) -> impl Future<Output = Result<Option<LedgerHead>, AppError>> + Send {
        async move {
            Ok(self.load_all().await?.last().map(|head_event| LedgerHead {
                seq: head_event.event.seq,
                chain_hash: head_event.chain_hash,
            }))
        }
    }

    fn projection(&self) -> impl Future<Output = Result<Arc<LedgerProjection>, AppError>> + Send {
        async move { LedgerProjection::from_stored(self.load_all().await?).map(Arc::new) }
    }

    fn events(&self) -> impl Future<Output = Result<Arc<[Event]>, AppError>> + Send {
        async move { Ok(Arc::clone(&self.projection().await?.events)) }
    }

    fn append_with<F>(
        &self,
        build_next: F,
    ) -> impl Future<Output = Result<StoredEvent, AppError>> + Send
    where
        F: FnOnce(&[StoredEvent]) -> Result<StoredEvent, AppError> + Send;

    fn append_batch_with<F>(
        &self,
        build_batch: F,
    ) -> impl Future<Output = Result<Vec<StoredEvent>, AppError>> + Send
    where
        F: FnOnce(&[StoredEvent]) -> Result<Vec<StoredEvent>, AppError> + Send,
    {
        drop(build_batch);
        async {
            Err(AppError::Store(
                "penyimpanan ini tidak mendukung append batch".to_string(),
            ))
        }
    }
}

pub trait LedgerReader: Send + Sync {
    fn ping(&self) -> impl Future<Output = Result<(), AppError>> + Send;

    fn find_event(
        &self,
        seq: u64,
    ) -> impl Future<Output = Result<Option<EventView>, AppError>> + Send;

    fn query_events(
        &self,
        filter: &EventFilter,
        page: PageRequest,
    ) -> impl Future<Output = Result<EventPage, AppError>> + Send;
}

pub trait LedgerExport: Send + Sync {
    fn export_events(&self) -> impl Future<Output = Result<Vec<ExportedEvent>, AppError>> + Send;
}
