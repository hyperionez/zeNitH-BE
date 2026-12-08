use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashSet};

use chrono::{DateTime, Duration, SecondsFormat, Utc};
use ledger_core::{trade_amount, Event, EventType, CASH_ASSET, QUANTITY_DECIMAL_PLACES};
use rust_decimal::{Decimal, RoundingStrategy};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use uuid::Uuid;

use crate::canonical::{canonical_json, hex, keccak};
use crate::exchange::{
    AccountScope, ExchangeFill, ExchangeFillStore, ExchangeId, ExchangeSyncCursor, FillKind,
    ReconciliationResolution, ReconciliationResolutionStore, ResolutionStatus, SyncStream,
    TradeSide, WalletBalanceSnapshot,
};
use crate::import_drafts::USD_QUOTES;
use crate::market::{hour_floor, validate_asset_symbol, HourRange, PriceInterval, PriceStore};
use crate::proposals::{
    create_proposal_batch, sanitize_text, stored_timestamp, CreatedProposalBatch, DraftInput,
    ProposalSource, ProposalStore, ProposalWarning, ProposalWarningCode, MAX_PROPOSAL_NOTE_CHARS,
};
use crate::{AppError, Clock, LedgerStore};

pub const MAX_RECONCILE_LIMIT: u32 = 30;
pub const DEFAULT_RECONCILE_LIMIT: u32 = 30;
pub const DEFAULT_RECONCILE_TOOL_LIMIT: u32 = 20;
pub const MAX_RECONCILIATION_PROPOSAL_FINDINGS: usize = 50;
pub const MAX_RESOLUTION_NOTE_CHARS: usize = 500;
pub const FINGERPRINT_HEX_CHARS: usize = 64;

const USD_PLACES: u32 = 8;
const FINGERPRINT_DOMAIN: &[u8] = b"zenith:reconcile_finding:v1";
const CURSOR_DOMAIN: &[u8] = b"zenith:reconcile_cursor:v1";
const CURSOR_TAG_BYTES: usize = 8;
const TIGHT_SECONDS: i64 = 120;
const LOOSE_SECONDS: i64 = 24 * 60 * 60;
const CSV_MICRO_WINDOW_SECONDS: i64 = 5;
const CONVERT_PAIR_SECONDS: i64 = 2;
const PRICE_LOOKBACK_HOURS: i64 = 24;
const DEFAULT_RATIONALE: &str = "Koreksi hasil rekonsiliasi exchange";

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FindingKind {
    UnmatchedExchangeFill,
    UnmatchedLedgerEvent,
    DuplicateLedgerEvent,
    MissingCashLegOrTypeMismatch,
    BaseFeeQuantityDelta,
    FeeMismatch,
    AmountMismatch,
    TimestampDrift,
    UnrecordedFeeDrift,
    WalletBalanceGap,
}

impl FindingKind {
    pub const ALL: [Self; 10] = [
        Self::UnmatchedExchangeFill,
        Self::UnmatchedLedgerEvent,
        Self::DuplicateLedgerEvent,
        Self::MissingCashLegOrTypeMismatch,
        Self::BaseFeeQuantityDelta,
        Self::FeeMismatch,
        Self::AmountMismatch,
        Self::TimestampDrift,
        Self::UnrecordedFeeDrift,
        Self::WalletBalanceGap,
    ];

    pub fn as_code(self) -> &'static str {
        match self {
            Self::UnmatchedExchangeFill => "unmatched_exchange_fill",
            Self::UnmatchedLedgerEvent => "unmatched_ledger_event",
            Self::DuplicateLedgerEvent => "duplicate_ledger_event",
            Self::MissingCashLegOrTypeMismatch => "missing_cash_leg_or_type_mismatch",
            Self::BaseFeeQuantityDelta => "base_fee_quantity_delta",
            Self::FeeMismatch => "fee_mismatch",
            Self::AmountMismatch => "amount_mismatch",
            Self::TimestampDrift => "timestamp_drift",
            Self::UnrecordedFeeDrift => "unrecorded_fee_drift",
            Self::WalletBalanceGap => "wallet_balance_gap",
        }
    }

    pub fn from_code(code: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|kind| kind.as_code() == code)
    }

    pub fn is_proposable_kind(self) -> bool {
        matches!(
            self,
            Self::UnmatchedExchangeFill
                | Self::DuplicateLedgerEvent
                | Self::BaseFeeQuantityDelta
                | Self::FeeMismatch
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExchangeFindingValues {
    pub fill_kind: FillKind,
    pub side: Option<TradeSide>,
    pub quantity: Option<Decimal>,
    pub price_usd: Option<Decimal>,
    pub amount_usd: Option<Decimal>,
    pub fee: Option<Decimal>,
    pub fee_asset: Option<String>,
    pub fee_usd: Option<Decimal>,
    pub to_asset: Option<String>,
    pub to_quantity: Option<Decimal>,
    pub occurred_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LedgerFindingValues {
    pub event_type: EventType,
    pub quantity: Option<Decimal>,
    pub price_usd: Option<Decimal>,
    pub amount_usd: Decimal,
    pub fee_usd: Decimal,
    pub to_asset: Option<String>,
    pub to_quantity: Option<Decimal>,
    pub occurred_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconciliationFinding {
    pub fingerprint: String,
    pub kind: FindingKind,
    pub exchange: Option<ExchangeId>,
    pub asset: Option<String>,
    pub occurred_at: Option<DateTime<Utc>>,
    pub estimated_impact_usd: Option<Decimal>,
    pub exchange_ref: Option<String>,
    pub ledger_seq: Option<u64>,
    pub proposable: bool,
    pub fair_value_is_estimated: bool,
    pub pending_proposal_batch_id: Option<Uuid>,
    pub exchange_values: Option<ExchangeFindingValues>,
    pub ledger_values: Option<LedgerFindingValues>,
    pub resolution: Option<ReconciliationResolution>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WalletDelta {
    pub asset: String,
    pub ledger_qty: Decimal,
    pub exchange_qty: Decimal,
    pub unified_qty: Decimal,
    pub fund_qty: Decimal,
    pub delta_qty: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconciliationCoverage {
    pub exchanges: Vec<ExchangeId>,
    pub synced_from: Option<DateTime<Utc>>,
    pub synced_to: Option<DateTime<Utc>>,
    pub fill_count: u32,
    pub aggregated_order_count: u32,
    pub internal_transfer_count: u32,
    pub active_event_count: u32,
    pub outside_coverage_count: u32,
    pub wallet_accounts_checked: Vec<AccountScope>,
    pub wallet_snapshot_at: Option<DateTime<Utc>>,
    pub head_seq: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconciliationSummary {
    pub matched_count: u32,
    pub mismatch_count: u32,
    pub unmatched_exchange_count: u32,
    pub unmatched_ledger_count: u32,
    pub duplicate_count: u32,
    pub resolved_count: u32,
    pub unrecorded_fee_total_usd: Decimal,
    pub wallet_deltas: Vec<WalletDelta>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconciliationDiff {
    pub coverage: ReconciliationCoverage,
    pub summary: ReconciliationSummary,
    pub filtered_count: u32,
    pub findings: Vec<ReconciliationFinding>,
    pub next_cursor: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReconciliationQuery {
    pub exchange: Option<ExchangeId>,
    pub from: Option<DateTime<Utc>>,
    pub to: Option<DateTime<Utc>>,
    pub asset: Option<String>,
    pub kinds: Vec<FindingKind>,
    pub include_resolved: bool,
    pub limit: u32,
    pub cursor: Option<String>,
}

impl Default for ReconciliationQuery {
    fn default() -> Self {
        Self {
            exchange: None,
            from: None,
            to: None,
            asset: None,
            kinds: Vec::new(),
            include_resolved: false,
            limit: DEFAULT_RECONCILE_LIMIT,
            cursor: None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum MatchClass {
    Buy,
    Sell,
    FiatBuy,
    FiatSell,
    Deposit,
    Withdraw,
    Airdrop,
    Swap,
}

impl MatchClass {
    fn of_event(event_type: EventType) -> Option<Self> {
        match event_type {
            EventType::Buy => Some(Self::Buy),
            EventType::Sell => Some(Self::Sell),
            EventType::FiatBuy => Some(Self::FiatBuy),
            EventType::FiatSell => Some(Self::FiatSell),
            EventType::Deposit => Some(Self::Deposit),
            EventType::Withdraw => Some(Self::Withdraw),
            EventType::Airdrop => Some(Self::Airdrop),
            EventType::Swap => Some(Self::Swap),
            EventType::Loss | EventType::Profit | EventType::Reversal | EventType::CoinLoss => None,
        }
    }

    fn streams(self) -> &'static [SyncStream] {
        match self {
            Self::Buy | Self::Sell | Self::FiatBuy | Self::FiatSell => &[
                SyncStream::SpotExecutions,
                SyncStream::UtaTxLog,
                SyncStream::CsvImport,
            ],
            Self::Swap => &[
                SyncStream::SpotExecutions,
                SyncStream::UtaTxLog,
                SyncStream::Convert,
                SyncStream::CsvImport,
            ],
            Self::Deposit => &[
                SyncStream::Deposits,
                SyncStream::InternalDeposits,
                SyncStream::UtaTxLog,
                SyncStream::CsvImport,
            ],
            Self::Withdraw => &[
                SyncStream::Withdrawals,
                SyncStream::UtaTxLog,
                SyncStream::CsvImport,
            ],
            Self::Airdrop => &[SyncStream::UtaTxLog, SyncStream::CsvImport],
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ExchangeItem {
    reference: String,
    exchange: ExchangeId,
    class: Option<MatchClass>,
    fill_kind: FillKind,
    asset: String,
    side: Option<TradeSide>,
    occurred_at: DateTime<Utc>,
    gross_qty: Decimal,
    net_qty: Decimal,
    price: Option<Decimal>,
    amount: Option<Decimal>,
    net_amount: Option<Decimal>,
    alternate_amount: Option<Decimal>,
    fee: Decimal,
    fee_asset: Option<String>,
    fee_usd: Option<Decimal>,
    fee_in_other_asset: Option<String>,
    base_fee: bool,
    to_asset: Option<String>,
    to_qty: Option<Decimal>,
    fair_value_estimated: bool,
    fill_count: usize,
}

impl ExchangeItem {
    fn compared_qty(&self) -> Decimal {
        self.net_qty
    }

    fn compared_amount(&self) -> Option<Decimal> {
        self.net_amount.or(self.amount)
    }

    fn values(&self) -> ExchangeFindingValues {
        ExchangeFindingValues {
            fill_kind: self.fill_kind,
            side: self.side,
            quantity: Some(self.gross_qty),
            price_usd: self.price,
            amount_usd: self.amount,
            fee: Some(self.fee),
            fee_asset: self.fee_asset.clone(),
            fee_usd: self.fee_usd,
            to_asset: self.to_asset.clone(),
            to_quantity: self.to_qty,
            occurred_at: self.occurred_at,
        }
    }
}

#[derive(Debug, Clone)]
struct LedgerItem {
    class: MatchClass,
    asset_key: String,
    to_asset_key: Option<String>,
    occurred_at: DateTime<Utc>,
    event: Event,
}

#[derive(Debug, Clone, Copy)]
struct PairMetrics {
    amount_delta: Decimal,
    qty_rel: Decimal,
    to_qty_rel: Decimal,
    time_gap: Duration,
    fee_delta: Option<Decimal>,
    gross_close: bool,
}

impl PairMetrics {
    fn tight(&self) -> bool {
        self.time_gap <= Duration::seconds(TIGHT_SECONDS)
            && self.qty_rel <= tight_qty()
            && self.to_qty_rel <= tight_qty()
            && self.amount_delta <= cent()
            && self.fee_delta.is_none_or(|delta| delta <= cent())
    }

    fn loose(&self) -> bool {
        self.time_gap <= Duration::seconds(LOOSE_SECONDS)
            && ((self.qty_rel <= loose_qty() && self.to_qty_rel <= loose_qty()) || self.gross_close)
    }
}

#[derive(Debug, Clone)]
struct Candidate {
    ledger: usize,
    item: usize,
    metrics: PairMetrics,
}

#[derive(Debug, Clone)]
struct MatchedPair {
    ledger: usize,
    item: usize,
    metrics: PairMetrics,
    label: Option<FindingKind>,
}

#[derive(Debug, Clone)]
struct EngineFinding {
    finding: ReconciliationFinding,
    item: Option<ExchangeItem>,
    event: Option<Event>,
}

struct EngineRun {
    findings: Vec<EngineFinding>,
    matched: Vec<(ExchangeId, bool)>,
    coverage: ReconciliationCoverage,
    fee_totals: BTreeMap<ExchangeId, Decimal>,
    wallet_deltas: Vec<WalletDelta>,
}

fn cent() -> Decimal {
    Decimal::new(1, 2)
}

fn tight_qty() -> Decimal {
    Decimal::new(1, 4)
}

fn loose_qty() -> Decimal {
    Decimal::new(1, 2)
}

fn tiny_quantity() -> Decimal {
    Decimal::new(1, QUANTITY_DECIMAL_PLACES)
}

fn wallet_epsilon() -> Decimal {
    Decimal::new(1, 8)
}

fn round_usd(value: Decimal) -> Decimal {
    value.round_dp_with_strategy(USD_PLACES, RoundingStrategy::MidpointNearestEven)
}

fn round_qty(value: Decimal) -> Decimal {
    value.round_dp_with_strategy(
        QUANTITY_DECIMAL_PLACES,
        RoundingStrategy::MidpointNearestEven,
    )
}

fn overflow() -> AppError {
    AppError::InvalidQuery("nilai rekonsiliasi melampaui batas desimal".to_string())
}

fn add(left: Decimal, right: Decimal) -> Result<Decimal, AppError> {
    left.checked_add(right).ok_or_else(overflow)
}

fn sub(left: Decimal, right: Decimal) -> Result<Decimal, AppError> {
    left.checked_sub(right).ok_or_else(overflow)
}

fn mul(left: Decimal, right: Decimal) -> Result<Decimal, AppError> {
    left.checked_mul(right).ok_or_else(overflow)
}

fn relative(left: Decimal, right: Decimal) -> Decimal {
    let base = right.abs().max(tiny_quantity());
    left.checked_sub(right)
        .and_then(|gap| gap.abs().checked_div(base))
        .unwrap_or(Decimal::MAX)
}

fn absolute_gap(left: Decimal, right: Decimal) -> Decimal {
    left.checked_sub(right)
        .map_or(Decimal::MAX, |gap| gap.abs())
}

fn is_usd_like(asset: &str) -> bool {
    USD_QUOTES.contains(&asset)
}

fn count(value: usize) -> u32 {
    u32::try_from(value).unwrap_or(u32::MAX)
}

struct PriceCache<'a, P> {
    prices: &'a P,
    closes: BTreeMap<(String, DateTime<Utc>), Option<Decimal>>,
}

impl<'a, P: PriceStore> PriceCache<'a, P> {
    fn new(prices: &'a P) -> Self {
        Self {
            prices,
            closes: BTreeMap::new(),
        }
    }

    async fn at(&mut self, asset: &str, at: DateTime<Utc>) -> Result<Option<Decimal>, AppError> {
        if is_usd_like(asset) {
            return Ok(Some(Decimal::ONE));
        }
        let hour = hour_floor(at);
        let key = (asset.to_string(), hour);
        if let Some(cached) = self.closes.get(&key) {
            return Ok(*cached);
        }
        let start = hour.checked_sub_signed(Duration::hours(PRICE_LOOKBACK_HOURS));
        let end = hour.checked_add_signed(Duration::hours(1));
        let range = match (start, end) {
            (Some(start), Some(end)) => HourRange::new(start, end).ok(),
            _ => None,
        };
        let close = match range {
            Some(range) => self
                .prices
                .price_series(asset, PriceInterval::OneHour, range)
                .await?
                .into_iter()
                .filter(|point| point.bucket_start <= hour)
                .max_by_key(|point| point.bucket_start)
                .map(|point| point.close),
            None => None,
        };
        self.closes.insert(key, close);
        Ok(close)
    }

    async fn latest(&mut self, asset: &str) -> Result<Option<Decimal>, AppError> {
        if is_usd_like(asset) {
            return Ok(Some(Decimal::ONE));
        }
        Ok(self
            .prices
            .latest_close(asset)
            .await?
            .map(|close| close.close))
    }
}

struct FeeEstimate {
    fee_usd: Option<Decimal>,
    other_asset: Option<String>,
    base_fee: Decimal,
}

async fn estimate_fees<P: PriceStore>(
    cache: &mut PriceCache<'_, P>,
    fees: &BTreeMap<String, Decimal>,
    asset: &str,
    quote: Option<&str>,
    price: Option<Decimal>,
    at: DateTime<Utc>,
) -> Result<FeeEstimate, AppError> {
    let mut total = Some(Decimal::ZERO);
    let mut other_asset = None;
    let mut base_fee = Decimal::ZERO;
    for (fee_asset, fee) in fees.iter().filter(|(_, fee)| !fee.is_zero()) {
        let usd = if Some(fee_asset.as_str()) == quote && quote.is_some_and(is_usd_like) {
            Some(*fee)
        } else if fee_asset == asset {
            base_fee = add(base_fee, *fee)?;
            match price {
                Some(price) => Some(mul(*fee, price)?),
                None => None,
            }
        } else {
            other_asset.get_or_insert_with(|| fee_asset.clone());
            match cache.at(fee_asset, at).await? {
                Some(close) => Some(mul(*fee, close)?),
                None => None,
            }
        };
        total = match (total, usd) {
            (Some(total), Some(usd)) => Some(add(total, usd)?),
            _ => None,
        };
    }
    Ok(FeeEstimate {
        fee_usd: total.map(round_usd),
        other_asset,
        base_fee,
    })
}

async fn swap_fees<P: PriceStore>(
    cache: &mut PriceCache<'_, P>,
    fees: &BTreeMap<String, Decimal>,
    legs: [(&String, Option<Decimal>); 2],
    at: DateTime<Utc>,
) -> Result<FeeEstimate, AppError> {
    let mut total = Some(Decimal::ZERO);
    let mut other_asset = None;
    for (fee_asset, fee) in fees.iter().filter(|(_, fee)| !fee.is_zero()) {
        let leg_price = legs
            .iter()
            .find(|(leg_asset, _)| *leg_asset == fee_asset)
            .map(|(_, price)| *price);
        let price = match leg_price {
            Some(Some(price)) => Some(price),
            Some(None) => cache.at(fee_asset, at).await?,
            None => {
                other_asset.get_or_insert_with(|| fee_asset.clone());
                cache.at(fee_asset, at).await?
            }
        };
        let usd = match price {
            Some(price) => Some(mul(*fee, price)?),
            None => None,
        };
        total = match (total, usd) {
            (Some(total), Some(usd)) => Some(add(total, usd)?),
            _ => None,
        };
    }
    Ok(FeeEstimate {
        fee_usd: total.map(round_usd),
        other_asset,
        base_fee: Decimal::ZERO,
    })
}

fn display_fee(fees: &BTreeMap<String, Decimal>) -> (Decimal, Option<String>) {
    fees.iter()
        .filter(|(_, fee)| !fee.is_zero())
        .max_by(|left, right| left.1.cmp(right.1).then_with(|| right.0.cmp(left.0)))
        .map_or((Decimal::ZERO, None), |(asset, fee)| {
            (*fee, Some(asset.clone()))
        })
}

async fn trade_item<P: PriceStore>(
    cache: &mut PriceCache<'_, P>,
    reference: String,
    fills: &[&ExchangeFill],
    fill_kind: FillKind,
) -> Result<Option<ExchangeItem>, AppError> {
    let Some(first) = fills.first() else {
        return Ok(None);
    };
    let side = first.side;
    let mut gross_qty = Decimal::ZERO;
    let mut gross_amount = Decimal::ZERO;
    let mut fees: BTreeMap<String, Decimal> = BTreeMap::new();
    for fill in fills {
        gross_qty = add(gross_qty, fill.quantity)?;
        let amount = match (fill.amount_usd, fill.price_usd) {
            (Some(amount), _) => amount,
            (None, Some(price)) => trade_amount(fill.quantity, price).ok_or_else(overflow)?,
            (None, None) => return Ok(None),
        };
        gross_amount = add(gross_amount, amount)?;
        if let Some(fee_asset) = &fill.fee_asset {
            let entry = fees.entry(fee_asset.clone()).or_insert(Decimal::ZERO);
            *entry = add(*entry, fill.fee)?;
        }
    }
    if gross_qty.is_zero() {
        return Ok(None);
    }
    let vwap = round_usd(gross_amount.checked_div(gross_qty).ok_or_else(overflow)?);
    let occurred_at = fills
        .iter()
        .map(|fill| fill.occurred_at)
        .min()
        .unwrap_or(first.occurred_at);
    let quote = first.quote_asset.clone();
    let estimate = estimate_fees(
        cache,
        &fees,
        &first.asset,
        quote.as_deref(),
        Some(vwap),
        occurred_at,
    )
    .await?;
    let base_fee_buy = side == Some(TradeSide::Buy)
        && quote.as_deref().is_some_and(is_usd_like)
        && estimate.base_fee > Decimal::ZERO;
    let (net_qty, net_amount, base_fee) = if base_fee_buy {
        let net_qty = sub(gross_qty, estimate.base_fee)?;
        if net_qty > Decimal::ZERO {
            let net_amount = trade_amount(net_qty, vwap).ok_or_else(overflow)?;
            (net_qty, Some(net_amount), true)
        } else {
            (gross_qty, None, false)
        }
    } else {
        (gross_qty, None, false)
    };
    let class = match side {
        Some(TradeSide::Buy) => Some(MatchClass::Buy),
        Some(TradeSide::Sell) => Some(MatchClass::Sell),
        None => None,
    };
    let (fee, fee_asset) = display_fee(&fees);
    Ok(Some(ExchangeItem {
        reference,
        exchange: first.exchange,
        class,
        fill_kind,
        asset: first.asset.clone(),
        side,
        occurred_at,
        gross_qty,
        net_qty,
        price: Some(vwap),
        amount: Some(round_usd(gross_amount)),
        net_amount,
        alternate_amount: None,
        fee,
        fee_asset,
        fee_usd: estimate.fee_usd,
        fee_in_other_asset: estimate.other_asset,
        base_fee,
        to_asset: None,
        to_qty: None,
        fair_value_estimated: false,
        fill_count: fills.len(),
    }))
}

fn single_fees(fill: &ExchangeFill) -> BTreeMap<String, Decimal> {
    let mut fees = BTreeMap::new();
    if let Some(fee_asset) = &fill.fee_asset {
        if !fill.fee.is_zero() {
            fees.insert(fee_asset.clone(), fill.fee);
        }
    }
    fees
}

async fn cash_item<P: PriceStore>(
    cache: &mut PriceCache<'_, P>,
    fill: &ExchangeFill,
) -> Result<ExchangeItem, AppError> {
    let usd_like = is_usd_like(&fill.asset);
    let class = match (fill.kind, usd_like) {
        (FillKind::Deposit, true) => Some(MatchClass::Deposit),
        (FillKind::Withdraw, true) => Some(MatchClass::Withdraw),
        _ => None,
    };
    let fees = single_fees(fill);
    let estimate = estimate_fees(
        cache,
        &fees,
        &fill.asset,
        Some(fill.asset.as_str()),
        Some(Decimal::ONE),
        fill.occurred_at,
    )
    .await?;
    let amount = usd_like.then(|| round_usd(fill.quantity));
    let alternate_amount = match (amount, fill.kind) {
        (Some(amount), FillKind::Withdraw) if fill.fee_asset.as_deref() == Some(&fill.asset) => {
            Some(round_usd(add(amount, fill.fee)?))
        }
        _ => None,
    };
    Ok(ExchangeItem {
        reference: fill.id.clone(),
        exchange: fill.exchange,
        class,
        fill_kind: fill.kind,
        asset: fill.asset.clone(),
        side: None,
        occurred_at: fill.occurred_at,
        gross_qty: fill.quantity,
        net_qty: fill.quantity,
        price: usd_like.then_some(Decimal::ONE),
        amount,
        net_amount: None,
        alternate_amount,
        fee: fill.fee,
        fee_asset: fill.fee_asset.clone(),
        fee_usd: estimate.fee_usd,
        fee_in_other_asset: estimate.other_asset,
        base_fee: false,
        to_asset: None,
        to_qty: None,
        fair_value_estimated: false,
        fill_count: 1,
    })
}

async fn distribution_item<P: PriceStore>(
    cache: &mut PriceCache<'_, P>,
    fill: &ExchangeFill,
) -> Result<ExchangeItem, AppError> {
    let (price, estimated) = match (fill.price_usd, fill.amount_usd) {
        (Some(price), _) => (Some(price), false),
        (None, Some(amount)) if !fill.quantity.is_zero() => {
            (amount.checked_div(fill.quantity).map(round_usd), false)
        }
        _ => (
            cache
                .at(&fill.asset, fill.occurred_at)
                .await?
                .map(round_usd),
            true,
        ),
    };
    let amount = match (fill.amount_usd, price) {
        (Some(amount), _) => Some(amount),
        (None, Some(price)) => trade_amount(fill.quantity, price),
        (None, None) => None,
    };
    Ok(ExchangeItem {
        reference: fill.id.clone(),
        exchange: fill.exchange,
        class: Some(MatchClass::Airdrop),
        fill_kind: fill.kind,
        asset: fill.asset.clone(),
        side: None,
        occurred_at: fill.occurred_at,
        gross_qty: fill.quantity,
        net_qty: fill.quantity,
        price,
        amount,
        net_amount: None,
        alternate_amount: None,
        fee: fill.fee,
        fee_asset: fill.fee_asset.clone(),
        fee_usd: None,
        fee_in_other_asset: None,
        base_fee: false,
        to_asset: None,
        to_qty: None,
        fair_value_estimated: estimated,
        fill_count: 1,
    })
}

fn leg_fees(legs: &[&ExchangeFill]) -> Result<BTreeMap<String, Decimal>, AppError> {
    let mut fees = BTreeMap::new();
    for leg in legs {
        for (asset, fee) in single_fees(leg) {
            let entry = fees.entry(asset).or_insert(Decimal::ZERO);
            *entry = add(*entry, fee)?;
        }
    }
    Ok(fees)
}

async fn convert_item<P: PriceStore>(
    cache: &mut PriceCache<'_, P>,
    sell: &ExchangeFill,
    buy: &ExchangeFill,
) -> Result<Option<ExchangeItem>, AppError> {
    if sell.quantity.is_zero() || buy.quantity.is_zero() {
        return Ok(None);
    }
    let occurred_at = sell.occurred_at.min(buy.occurred_at);
    let fees = leg_fees(&[sell, buy])?;
    let (fee, fee_asset) = display_fee(&fees);
    let cash_side = if buy.asset == CASH_ASSET {
        Some((TradeSide::Sell, sell, buy.quantity))
    } else if sell.asset == CASH_ASSET {
        Some((TradeSide::Buy, buy, sell.quantity))
    } else {
        None
    };
    if let Some((side, coin_leg, cash_quantity)) = cash_side {
        let price = round_usd(
            cash_quantity
                .checked_div(coin_leg.quantity)
                .ok_or_else(overflow)?,
        );
        let estimate = estimate_fees(
            cache,
            &fees,
            &coin_leg.asset,
            Some(CASH_ASSET),
            Some(price),
            occurred_at,
        )
        .await?;
        return Ok(Some(ExchangeItem {
            reference: sell.id.clone(),
            exchange: sell.exchange,
            class: Some(match side {
                TradeSide::Buy => MatchClass::Buy,
                TradeSide::Sell => MatchClass::Sell,
            }),
            fill_kind: FillKind::Convert,
            asset: coin_leg.asset.clone(),
            side: Some(side),
            occurred_at,
            gross_qty: coin_leg.quantity,
            net_qty: coin_leg.quantity,
            price: Some(price),
            amount: Some(round_usd(cash_quantity)),
            net_amount: None,
            alternate_amount: None,
            fee,
            fee_asset,
            fee_usd: estimate.fee_usd,
            fee_in_other_asset: estimate.other_asset,
            base_fee: false,
            to_asset: None,
            to_qty: None,
            fair_value_estimated: false,
            fill_count: 2,
        }));
    }
    let explicit = sell.amount_usd.or(buy.amount_usd);
    let (fair_value, estimated) = match explicit {
        Some(amount) => (Some(round_usd(amount)), false),
        None => {
            let from_price = cache.at(&sell.asset, occurred_at).await?;
            let to_price = cache.at(&buy.asset, occurred_at).await?;
            let value = match (from_price, to_price) {
                (Some(price), _) => Some(round_usd(mul(sell.quantity, price)?)),
                (None, Some(price)) => Some(round_usd(mul(buy.quantity, price)?)),
                (None, None) => None,
            };
            (value, true)
        }
    };
    let unit_price = fair_value.and_then(|value| value.checked_div(sell.quantity));
    let to_unit_price = fair_value.and_then(|value| value.checked_div(buy.quantity));
    let estimate = swap_fees(
        cache,
        &fees,
        [(&sell.asset, unit_price), (&buy.asset, to_unit_price)],
        occurred_at,
    )
    .await?;
    Ok(Some(ExchangeItem {
        reference: sell.id.clone(),
        exchange: sell.exchange,
        class: Some(MatchClass::Swap),
        fill_kind: FillKind::Convert,
        asset: sell.asset.clone(),
        side: None,
        occurred_at,
        gross_qty: sell.quantity,
        net_qty: sell.quantity,
        price: None,
        amount: fair_value,
        net_amount: None,
        alternate_amount: None,
        fee,
        fee_asset,
        fee_usd: estimate.fee_usd,
        fee_in_other_asset: estimate.other_asset,
        base_fee: false,
        to_asset: Some(buy.asset.clone()),
        to_qty: Some(buy.quantity),
        fair_value_estimated: estimated && fair_value.is_some(),
        fill_count: 2,
    }))
}

fn leg_item(fill: &ExchangeFill) -> ExchangeItem {
    ExchangeItem {
        reference: fill.id.clone(),
        exchange: fill.exchange,
        class: None,
        fill_kind: fill.kind,
        asset: fill.asset.clone(),
        side: fill.side,
        occurred_at: fill.occurred_at,
        gross_qty: fill.quantity,
        net_qty: fill.quantity,
        price: fill.price_usd,
        amount: fill.amount_usd,
        net_amount: None,
        alternate_amount: None,
        fee: fill.fee,
        fee_asset: fill.fee_asset.clone(),
        fee_usd: None,
        fee_in_other_asset: None,
        base_fee: false,
        to_asset: None,
        to_qty: None,
        fair_value_estimated: false,
        fill_count: 1,
    }
}

fn pair_converts<'a>(
    legs: &[&'a ExchangeFill],
) -> (
    Vec<(&'a ExchangeFill, &'a ExchangeFill)>,
    Vec<&'a ExchangeFill>,
) {
    let mut sells: Vec<&ExchangeFill> = legs
        .iter()
        .copied()
        .filter(|leg| leg.side == Some(TradeSide::Sell))
        .collect();
    let mut buys: Vec<&ExchangeFill> = legs
        .iter()
        .copied()
        .filter(|leg| leg.side == Some(TradeSide::Buy))
        .collect();
    let mut leftovers: Vec<&ExchangeFill> = legs
        .iter()
        .copied()
        .filter(|leg| leg.side.is_none())
        .collect();
    sells.sort_by(|left, right| (left.occurred_at, &left.id).cmp(&(right.occurred_at, &right.id)));
    buys.sort_by(|left, right| (left.occurred_at, &left.id).cmp(&(right.occurred_at, &right.id)));
    let mut used = vec![false; buys.len()];
    let mut pairs = Vec::new();
    for sell in sells {
        let by_order = buys.iter().enumerate().find(|(index, buy)| {
            !used[*index]
                && buy.exchange == sell.exchange
                && buy.asset != sell.asset
                && sell.external_order_id.is_some()
                && buy.external_order_id == sell.external_order_id
        });
        let chosen = by_order.map(|(index, _)| index).or_else(|| {
            buys.iter()
                .enumerate()
                .filter(|(index, buy)| {
                    !used[*index]
                        && buy.exchange == sell.exchange
                        && buy.asset != sell.asset
                        && (buy.occurred_at - sell.occurred_at).abs()
                            <= Duration::seconds(CONVERT_PAIR_SECONDS)
                })
                .min_by_key(|(_, buy)| ((buy.occurred_at - sell.occurred_at).abs(), buy.id.clone()))
                .map(|(index, _)| index)
        });
        match chosen.and_then(|index| buys.get(index).map(|buy| (index, *buy))) {
            Some((index, buy)) => {
                used[index] = true;
                pairs.push((sell, buy));
            }
            None => leftovers.push(sell),
        }
    }
    leftovers.extend(
        buys.into_iter()
            .zip(used)
            .filter(|(_, used)| !used)
            .map(|(buy, _)| buy),
    );
    (pairs, leftovers)
}

struct ExchangeSide {
    items: Vec<ExchangeItem>,
    internal_transfers: Vec<ExchangeId>,
    aggregated_orders: Vec<ExchangeId>,
}

async fn build_exchange_side<P: PriceStore>(
    cache: &mut PriceCache<'_, P>,
    fills: &[ExchangeFill],
) -> Result<ExchangeSide, AppError> {
    let mut items = Vec::new();
    let mut internal_transfers: Vec<ExchangeId> = Vec::new();
    let mut aggregated_orders: Vec<ExchangeId> = Vec::new();
    let mut ordered_trades: BTreeMap<
        (ExchangeId, String, String, String, TradeSide),
        Vec<&ExchangeFill>,
    > = BTreeMap::new();
    let mut loose_trades: Vec<&ExchangeFill> = Vec::new();
    let mut convert_legs: Vec<&ExchangeFill> = Vec::new();
    for fill in fills {
        match fill.kind {
            FillKind::InternalTransfer => internal_transfers.push(fill.exchange),
            FillKind::Other => {}
            FillKind::Trade => {
                let usd_quote = fill.quote_asset.as_deref().is_some_and(is_usd_like);
                match (usd_quote, fill.side) {
                    (true, Some(side)) => match &fill.external_order_id {
                        Some(order_id) => ordered_trades
                            .entry((
                                fill.exchange,
                                order_id.clone(),
                                fill.asset.clone(),
                                fill.quote_asset.clone().unwrap_or_default(),
                                side,
                            ))
                            .or_default()
                            .push(fill),
                        None => loose_trades.push(fill),
                    },
                    _ => items.push(leg_item(fill)),
                }
            }
            FillKind::Convert => convert_legs.push(fill),
            FillKind::Deposit | FillKind::Withdraw => items.push(cash_item(cache, fill).await?),
            FillKind::Distribution => items.push(distribution_item(cache, fill).await?),
        }
    }
    for ((exchange, order_id, ..), group) in &ordered_trades {
        let reference = format!("{}:order:{order_id}", exchange.as_code());
        if let Some(item) = trade_item(cache, reference, group, FillKind::Trade).await? {
            aggregated_orders.push(*exchange);
            items.push(item);
        }
    }
    loose_trades
        .sort_by(|left, right| (left.occurred_at, &left.id).cmp(&(right.occurred_at, &right.id)));
    let mut windows: Vec<Vec<&ExchangeFill>> = Vec::new();
    for fill in loose_trades {
        let joined = windows.iter_mut().rev().find(|window| {
            window.first().is_some_and(|first| {
                first.exchange == fill.exchange
                    && first.asset == fill.asset
                    && first.quote_asset == fill.quote_asset
                    && first.side == fill.side
                    && fill.occurred_at - first.occurred_at
                        <= Duration::seconds(CSV_MICRO_WINDOW_SECONDS)
            })
        });
        match joined {
            Some(window) => window.push(fill),
            None => windows.push(vec![fill]),
        }
    }
    for window in &windows {
        let Some(first) = window.first() else {
            continue;
        };
        if let Some(item) = trade_item(cache, first.id.clone(), window, FillKind::Trade).await? {
            aggregated_orders.push(first.exchange);
            items.push(item);
        }
    }
    let (pairs, leftovers) = pair_converts(&convert_legs);
    for (sell, buy) in pairs {
        match convert_item(cache, sell, buy).await? {
            Some(item) => items.push(item),
            None => {
                items.push(leg_item(sell));
                items.push(leg_item(buy));
            }
        }
    }
    items.extend(leftovers.into_iter().map(leg_item));
    items.sort_by(|left, right| {
        (left.occurred_at, &left.reference).cmp(&(right.occurred_at, &right.reference))
    });
    Ok(ExchangeSide {
        items,
        internal_transfers,
        aggregated_orders,
    })
}

fn active_events(events: &[Event]) -> Vec<Event> {
    let reversed: HashSet<u64> = events
        .iter()
        .filter_map(|event| event.reverses_seq)
        .collect();
    events
        .iter()
        .filter(|event| event.event_type != EventType::Reversal && !reversed.contains(&event.seq))
        .cloned()
        .collect()
}

fn ledger_item(event: &Event) -> Option<LedgerItem> {
    let class = MatchClass::of_event(event.event_type)?;
    let occurred_at = event.occurred_at.or(event.recorded_at)?;
    let asset_key = match class {
        MatchClass::Deposit | MatchClass::Withdraw => CASH_ASSET.to_string(),
        _ => event.asset.clone()?.to_uppercase(),
    };
    let to_asset_key = match class {
        MatchClass::Swap => event.to_asset.as_deref().map(str::to_uppercase),
        _ => None,
    };
    Some(LedgerItem {
        class,
        asset_key,
        to_asset_key,
        occurred_at,
        event: event.clone(),
    })
}

type BucketKey = (MatchClass, String, Option<String>);

fn item_key(item: &ExchangeItem) -> Option<BucketKey> {
    let class = item.class?;
    let asset = match class {
        MatchClass::Deposit | MatchClass::Withdraw => CASH_ASSET.to_string(),
        _ => item.asset.to_uppercase(),
    };
    let to_asset = match class {
        MatchClass::Swap => item.to_asset.as_deref().map(str::to_uppercase),
        _ => None,
    };
    Some((class, asset, to_asset))
}

fn metrics(ledger: &LedgerItem, item: &ExchangeItem) -> PairMetrics {
    let event = &ledger.event;
    let time_gap = (ledger.occurred_at - item.occurred_at).abs();
    match ledger.class {
        MatchClass::Deposit | MatchClass::Withdraw => {
            let primary = item.amount.unwrap_or(item.gross_qty);
            let mut amount_delta = absolute_gap(event.amount_usd, primary);
            let mut qty_rel = relative(event.amount_usd, primary);
            if let Some(alternate) = item.alternate_amount {
                if absolute_gap(event.amount_usd, alternate) < amount_delta {
                    amount_delta = absolute_gap(event.amount_usd, alternate);
                    qty_rel = relative(event.amount_usd, alternate);
                }
            }
            PairMetrics {
                amount_delta,
                qty_rel,
                to_qty_rel: Decimal::ZERO,
                time_gap,
                fee_delta: None,
                gross_close: false,
            }
        }
        _ => {
            let ledger_qty = event.quantity.unwrap_or(Decimal::ZERO);
            let qty_rel = relative(ledger_qty, item.compared_qty());
            let to_qty_rel = match (event.to_quantity, item.to_qty) {
                (Some(ledger_to), Some(item_to)) => relative(ledger_to, item_to),
                (None, None) => Decimal::ZERO,
                _ => Decimal::MAX,
            };
            let amount_delta = match item.compared_amount() {
                Some(amount) if !item.fair_value_estimated => {
                    absolute_gap(event.amount_usd, amount)
                }
                _ => Decimal::ZERO,
            };
            let fee_delta = match ledger.class {
                MatchClass::Airdrop => None,
                _ => item.fee_usd.map(|fee| absolute_gap(event.fee_usd, fee)),
            };
            let gross_close = item.base_fee
                && item
                    .gross_qty
                    .checked_mul(tight_qty())
                    .is_some_and(|limit| absolute_gap(ledger_qty, item.gross_qty) <= limit);
            PairMetrics {
                amount_delta,
                qty_rel,
                to_qty_rel,
                time_gap,
                fee_delta,
                gross_close,
            }
        }
    }
}

fn candidate_order<'a>(
    ledger: &'a [LedgerItem],
    items: &'a [ExchangeItem],
) -> impl Fn(&Candidate, &Candidate) -> Ordering + 'a {
    move |left, right| {
        left.metrics
            .amount_delta
            .cmp(&right.metrics.amount_delta)
            .then_with(|| left.metrics.qty_rel.cmp(&right.metrics.qty_rel))
            .then_with(|| left.metrics.time_gap.cmp(&right.metrics.time_gap))
            .then_with(|| {
                ledger[left.ledger]
                    .event
                    .seq
                    .cmp(&ledger[right.ledger].event.seq)
            })
            .then_with(|| items[left.item].reference.cmp(&items[right.item].reference))
    }
}

fn candidates(ledger: &[LedgerItem], items: &[ExchangeItem]) -> Vec<Candidate> {
    let mut buckets: BTreeMap<BucketKey, Vec<usize>> = BTreeMap::new();
    for (index, item) in items.iter().enumerate() {
        if let Some(key) = item_key(item) {
            buckets.entry(key).or_default().push(index);
        }
    }
    let mut found = Vec::new();
    for (ledger_index, entry) in ledger.iter().enumerate() {
        let class = match entry.class {
            MatchClass::FiatBuy | MatchClass::FiatSell => continue,
            other => other,
        };
        let key = (class, entry.asset_key.clone(), entry.to_asset_key.clone());
        let Some(bucket) = buckets.get(&key) else {
            continue;
        };
        let start = match entry
            .occurred_at
            .checked_sub_signed(Duration::seconds(LOOSE_SECONDS))
        {
            Some(earliest) => bucket.partition_point(|index| items[*index].occurred_at < earliest),
            None => 0,
        };
        for item_index in &bucket[start..] {
            let item = &items[*item_index];
            if item.occurred_at - entry.occurred_at > Duration::seconds(LOOSE_SECONDS) {
                break;
            }
            let pair = metrics(entry, item);
            if pair.loose() || pair.tight() {
                found.push(Candidate {
                    ledger: ledger_index,
                    item: *item_index,
                    metrics: pair,
                });
            }
        }
    }
    found
}

fn pass_label(item: &ExchangeItem, pair: &PairMetrics) -> Option<FindingKind> {
    if item.base_fee && pair.gross_close && pair.qty_rel > tight_qty() {
        Some(FindingKind::BaseFeeQuantityDelta)
    } else if pair.fee_delta.is_some_and(|delta| delta > cent()) {
        Some(FindingKind::FeeMismatch)
    } else if pair.amount_delta > cent()
        || pair.qty_rel > tight_qty()
        || pair.to_qty_rel > tight_qty()
    {
        Some(FindingKind::AmountMismatch)
    } else if pair.time_gap > Duration::seconds(TIGHT_SECONDS) {
        Some(FindingKind::TimestampDrift)
    } else {
        None
    }
}

fn ledger_values(event: &Event) -> LedgerFindingValues {
    LedgerFindingValues {
        event_type: event.event_type,
        quantity: event.quantity,
        price_usd: event.price_usd,
        amount_usd: event.amount_usd,
        fee_usd: event.fee_usd,
        to_asset: event.to_asset.clone(),
        to_quantity: event.to_quantity,
        occurred_at: event.occurred_at,
    }
}

pub fn finding_fingerprint(
    kind: FindingKind,
    exchange: Option<ExchangeId>,
    exchange_ref: Option<&str>,
    ledger_seq: Option<u64>,
    asset: Option<&str>,
) -> String {
    let identity = json!({
        "kind": kind.as_code(),
        "exchange": exchange.map(ExchangeId::as_code),
        "exchange_ref": exchange_ref,
        "ledger_seq": ledger_seq,
        "asset": asset,
    });
    hex(&keccak(&[
        FINGERPRINT_DOMAIN,
        canonical_json(&identity).as_bytes(),
    ]))
}

fn engine_finding(
    kind: FindingKind,
    exchange: Option<ExchangeId>,
    item: Option<&ExchangeItem>,
    event: Option<&Event>,
    asset: Option<String>,
    estimated_impact_usd: Option<Decimal>,
) -> EngineFinding {
    let exchange_ref = item.map(|item| item.reference.clone());
    let ledger_seq = event.map(|event| event.seq);
    let occurred_at = item
        .map(|item| item.occurred_at)
        .or_else(|| event.and_then(|event| event.occurred_at.or(event.recorded_at)));
    EngineFinding {
        finding: ReconciliationFinding {
            fingerprint: finding_fingerprint(
                kind,
                exchange,
                exchange_ref.as_deref(),
                ledger_seq,
                asset.as_deref(),
            ),
            kind,
            exchange,
            asset,
            occurred_at,
            estimated_impact_usd: estimated_impact_usd.map(|value| round_usd(value.abs())),
            exchange_ref,
            ledger_seq,
            proposable: false,
            fair_value_is_estimated: item.is_some_and(|item| {
                item.fair_value_estimated && item.class == Some(MatchClass::Swap)
            }),
            pending_proposal_batch_id: None,
            exchange_values: item.map(ExchangeItem::values),
            ledger_values: event.map(ledger_values),
            resolution: None,
        },
        item: item.cloned(),
        event: event.cloned(),
    }
}

fn pair_impact(
    kind: FindingKind,
    item: &ExchangeItem,
    event: &Event,
    pair: &PairMetrics,
) -> Option<Decimal> {
    match kind {
        FindingKind::BaseFeeQuantityDelta => {
            let gap = absolute_gap(event.quantity.unwrap_or(Decimal::ZERO), item.net_qty);
            item.price.and_then(|price| gap.checked_mul(price))
        }
        FindingKind::FeeMismatch => pair.fee_delta,
        FindingKind::AmountMismatch if pair.amount_delta > cent() => Some(pair.amount_delta),
        FindingKind::AmountMismatch => quantity_impact(item, event),
        _ => None,
    }
}

fn quantity_impact(item: &ExchangeItem, event: &Event) -> Option<Decimal> {
    let unit_price = item.price.or_else(|| {
        item.amount
            .and_then(|amount| amount.checked_div(item.gross_qty))
    });
    let base_impact = unit_price.and_then(|price| {
        absolute_gap(event.quantity.unwrap_or(Decimal::ZERO), item.compared_qty())
            .checked_mul(price)
    });
    let to_impact = match (event.to_quantity, item.to_qty, item.amount) {
        (Some(ledger_to), Some(item_to), Some(amount)) => amount
            .checked_div(item_to)
            .and_then(|price| absolute_gap(ledger_to, item_to).checked_mul(price)),
        _ => None,
    };
    match (base_impact, to_impact) {
        (Some(base), Some(to)) => Some(round_usd(base.max(to))),
        (base, to) => base.or(to).map(round_usd),
    }
}

fn coverage_exchange(
    cursors: &[ExchangeSyncCursor],
    class: MatchClass,
    at: DateTime<Utc>,
) -> Option<ExchangeId> {
    cursors
        .iter()
        .filter(|cursor| class.streams().contains(&cursor.stream))
        .filter(|cursor| cursor.synced_from <= at && at <= cursor.synced_to)
        .map(|cursor| cursor.exchange)
        .min()
}

struct WalletOutcome {
    deltas: Vec<WalletDelta>,
    accounts: Vec<AccountScope>,
    snapshot_at: Option<DateTime<Utc>>,
    exchange: Option<ExchangeId>,
}

fn latest_per_account(snapshots: Vec<WalletBalanceSnapshot>) -> Vec<WalletBalanceSnapshot> {
    let mut latest: BTreeMap<(ExchangeId, AccountScope), WalletBalanceSnapshot> = BTreeMap::new();
    for snapshot in snapshots {
        let key = (snapshot.exchange, snapshot.account_scope);
        let newer = latest
            .get(&key)
            .is_none_or(|current| snapshot.captured_at > current.captured_at);
        if newer {
            latest.insert(key, snapshot);
        }
    }
    latest.into_values().collect()
}

fn wallet_outcome(
    snapshots: &[WalletBalanceSnapshot],
    state: &ledger_core::LedgerState,
) -> Result<WalletOutcome, AppError> {
    if snapshots.is_empty() {
        return Ok(WalletOutcome {
            deltas: Vec::new(),
            accounts: Vec::new(),
            snapshot_at: None,
            exchange: None,
        });
    }
    let mut combined: BTreeMap<String, (Decimal, Decimal, Decimal)> = BTreeMap::new();
    for snapshot in snapshots {
        for (asset, quantity) in &snapshot.balances {
            let entry = combined.entry(asset.to_uppercase()).or_insert((
                Decimal::ZERO,
                Decimal::ZERO,
                Decimal::ZERO,
            ));
            entry.0 = add(entry.0, *quantity)?;
            match snapshot.account_scope {
                AccountScope::Unified => entry.1 = add(entry.1, *quantity)?,
                AccountScope::Fund => entry.2 = add(entry.2, *quantity)?,
                AccountScope::Spot | AccountScope::Unknown => {}
            }
        }
    }
    let mut ledger_assets: BTreeMap<String, Decimal> = state
        .positions
        .iter()
        .filter(|(_, position)| !position.quantity.is_zero())
        .map(|(asset, position)| (asset.to_uppercase(), position.quantity))
        .collect();
    ledger_assets.insert(CASH_ASSET.to_string(), state.cash);
    let assets: BTreeSet<String> = combined
        .keys()
        .cloned()
        .chain(ledger_assets.keys().cloned())
        .collect();
    let mut deltas = Vec::new();
    for asset in assets {
        let ledger_qty = ledger_assets.get(&asset).copied().unwrap_or(Decimal::ZERO);
        let (exchange_qty, unified_qty, fund_qty) =
            combined
                .get(&asset)
                .copied()
                .unwrap_or((Decimal::ZERO, Decimal::ZERO, Decimal::ZERO));
        let delta_qty = sub(exchange_qty, ledger_qty)?;
        let threshold = if asset == CASH_ASSET {
            cent()
        } else {
            wallet_epsilon()
        };
        if delta_qty.abs() > threshold {
            deltas.push(WalletDelta {
                asset,
                ledger_qty,
                exchange_qty,
                unified_qty,
                fund_qty,
                delta_qty,
            });
        }
    }
    deltas.sort_by(|left, right| {
        (left.asset != CASH_ASSET, &left.asset).cmp(&(right.asset != CASH_ASSET, &right.asset))
    });
    let mut accounts: Vec<AccountScope> = snapshots.iter().map(|item| item.account_scope).collect();
    accounts.sort_unstable();
    accounts.dedup();
    let exchanges: BTreeSet<ExchangeId> = snapshots.iter().map(|item| item.exchange).collect();
    Ok(WalletOutcome {
        deltas,
        accounts,
        snapshot_at: snapshots.iter().map(|item| item.captured_at).max(),
        exchange: (exchanges.len() == 1)
            .then(|| exchanges.into_iter().next())
            .flatten(),
    })
}

fn build_drafts(engine: &EngineFinding, now: DateTime<Utc>) -> Option<Vec<DraftInput>> {
    let kind = engine.finding.kind;
    let note = |prefix: &str, reference: &str| {
        sanitize_text(&format!("{prefix} {reference}"), MAX_PROPOSAL_NOTE_CHARS)
    };
    match kind {
        FindingKind::UnmatchedExchangeFill => {
            let item = engine.item.as_ref()?;
            exchange_draft(item, note("Rekonsiliasi", &item.reference), None)
                .map(|draft| vec![draft])
        }
        FindingKind::DuplicateLedgerEvent => {
            let event = engine.event.as_ref()?;
            let reference = engine.finding.exchange_ref.clone().unwrap_or_default();
            Some(vec![reversal_draft(
                event,
                note("Duplikat dari", &reference),
                now,
            )])
        }
        FindingKind::BaseFeeQuantityDelta | FindingKind::FeeMismatch => {
            let event = engine.event.as_ref()?;
            let item = engine.item.as_ref()?;
            let replacement = replacement_draft(item, event)?;
            Some(vec![
                reversal_draft(event, note("Koreksi rekonsiliasi", &item.reference), now),
                replacement,
            ])
        }
        _ => None,
    }
}

fn reversal_draft(event: &Event, note: Option<String>, now: DateTime<Utc>) -> DraftInput {
    DraftInput {
        event_type: EventType::Reversal,
        asset: None,
        quantity: None,
        price_usd: None,
        amount_usd: Some(Decimal::ZERO),
        fee_usd: None,
        note: note.or_else(|| Some("Koreksi rekonsiliasi".to_string())),
        reverses_seq: Some(event.seq),
        occurred_at: now,
        warnings: Vec::new(),
        to_asset: None,
        to_quantity: None,
    }
}

fn fee_warnings(item: &ExchangeItem) -> Vec<ProposalWarning> {
    let mut warnings = Vec::new();
    if let Some(asset) = &item.fee_in_other_asset {
        warnings.push(ProposalWarning::fee_in_asset(asset.clone()));
    }
    warnings
}

fn exchange_draft(
    item: &ExchangeItem,
    note: Option<String>,
    occurred_at: Option<DateTime<Utc>>,
) -> Option<DraftInput> {
    let occurred_at = occurred_at.unwrap_or(item.occurred_at);
    let blank = DraftInput {
        event_type: EventType::Buy,
        asset: None,
        quantity: None,
        price_usd: None,
        amount_usd: None,
        fee_usd: None,
        note,
        reverses_seq: None,
        occurred_at,
        warnings: fee_warnings(item),
        to_asset: None,
        to_quantity: None,
    };
    match item.class? {
        MatchClass::Buy | MatchClass::Sell => {
            let quantity =
                Some(round_qty(item.net_qty)).filter(|quantity| *quantity > Decimal::ZERO)?;
            let price = item.price.filter(|price| *price > Decimal::ZERO)?;
            let fee_usd = item.fee_usd.unwrap_or(Decimal::ZERO);
            Some(DraftInput {
                event_type: if item.class == Some(MatchClass::Buy) {
                    EventType::Buy
                } else {
                    EventType::Sell
                },
                asset: Some(item.asset.clone()),
                quantity: Some(quantity),
                price_usd: Some(price),
                fee_usd: Some(fee_usd),
                ..blank
            })
        }
        MatchClass::Deposit => Some(DraftInput {
            event_type: EventType::Deposit,
            amount_usd: Some(item.amount.filter(|amount| *amount > Decimal::ZERO)?),
            warnings: Vec::new(),
            ..blank
        }),
        MatchClass::Withdraw => Some(DraftInput {
            event_type: EventType::Withdraw,
            amount_usd: Some(
                item.alternate_amount
                    .or(item.amount)
                    .filter(|amount| *amount > Decimal::ZERO)?,
            ),
            warnings: Vec::new(),
            ..blank
        }),
        MatchClass::Airdrop => {
            let price = item.price.filter(|price| *price > Decimal::ZERO)?;
            Some(DraftInput {
                event_type: EventType::Airdrop,
                asset: Some(item.asset.clone()),
                quantity: Some(round_qty(item.gross_qty)),
                price_usd: Some(price),
                note: blank
                    .note
                    .clone()
                    .or_else(|| Some("Airdrop dari exchange".to_string())),
                warnings: Vec::new(),
                ..blank
            })
        }
        MatchClass::Swap => {
            let amount = item.amount.filter(|amount| *amount > Decimal::ZERO)?;
            let fee_usd = item.fee_usd.unwrap_or(Decimal::ZERO);
            if fee_usd >= amount {
                return None;
            }
            let mut warnings = blank.warnings.clone();
            if item.fair_value_estimated {
                warnings.push(ProposalWarning {
                    code: ProposalWarningCode::FairValueEstimated,
                    asset: None,
                    amounts: None,
                    text: None,
                });
            }
            Some(DraftInput {
                event_type: EventType::Swap,
                asset: Some(item.asset.clone()),
                quantity: Some(round_qty(item.gross_qty)),
                price_usd: None,
                amount_usd: Some(amount),
                fee_usd: Some(fee_usd),
                to_asset: item.to_asset.clone(),
                to_quantity: item.to_qty.map(round_qty),
                warnings,
                ..blank
            })
        }
        MatchClass::FiatBuy | MatchClass::FiatSell => None,
    }
}

fn replacement_draft(item: &ExchangeItem, event: &Event) -> Option<DraftInput> {
    let occurred_at = event.occurred_at.or(event.recorded_at);
    match event.event_type {
        EventType::Buy | EventType::Sell => {
            let mut draft = exchange_draft(item, event.note.clone(), occurred_at)?;
            draft.event_type = event.event_type;
            draft.asset = event.asset.clone();
            Some(draft)
        }
        EventType::Swap => {
            let fee_usd = item.fee_usd?;
            if fee_usd >= event.amount_usd {
                return None;
            }
            Some(DraftInput {
                event_type: EventType::Swap,
                asset: event.asset.clone(),
                quantity: event.quantity,
                price_usd: None,
                amount_usd: Some(event.amount_usd),
                fee_usd: Some(fee_usd),
                note: event.note.clone(),
                reverses_seq: None,
                occurred_at: occurred_at?,
                warnings: fee_warnings(item),
                to_asset: event.to_asset.clone(),
                to_quantity: event.to_quantity,
            })
        }
        _ => None,
    }
}

async fn run_engine<L, F, Z, R, P>(
    ledger: &L,
    fills: &F,
    resolutions: &Z,
    proposals: &R,
    prices: &P,
    scope: Option<ExchangeId>,
) -> Result<EngineRun, AppError>
where
    L: LedgerStore,
    F: ExchangeFillStore,
    Z: ReconciliationResolutionStore,
    R: ProposalStore,
    P: PriceStore,
{
    let projection = ledger.projection().await?;
    let stored_fills = fills.load_fills(None, None, None).await?;
    let cursors: Vec<ExchangeSyncCursor> = fills
        .load_sync_cursors(None)
        .await?
        .into_iter()
        .filter(|cursor| cursor.stream != SyncStream::WalletBalances)
        .collect();
    let snapshots = latest_per_account(fills.latest_balance_snapshots(None).await?);
    let mut cache = PriceCache::new(prices);
    let side = build_exchange_side(&mut cache, &stored_fills).await?;
    let items = side.items;
    let active = active_events(&projection.events);
    let ledger_items: Vec<LedgerItem> = active.iter().filter_map(ledger_item).collect();
    let all_candidates = candidates(&ledger_items, &items);
    let order = candidate_order(&ledger_items, &items);
    let mut ledger_used = vec![false; ledger_items.len()];
    let mut item_used = vec![false; items.len()];
    let mut pairs: Vec<MatchedPair> = Vec::new();
    for tight in [true, false] {
        let mut pass: Vec<&Candidate> = all_candidates
            .iter()
            .filter(|candidate| {
                if tight {
                    candidate.metrics.tight()
                } else {
                    candidate.metrics.loose()
                }
            })
            .collect();
        pass.sort_by(|left, right| order(left, right));
        for candidate in pass {
            if ledger_used[candidate.ledger] || item_used[candidate.item] {
                continue;
            }
            ledger_used[candidate.ledger] = true;
            item_used[candidate.item] = true;
            let label = if tight {
                None
            } else {
                pass_label(&items[candidate.item], &candidate.metrics)
            };
            pairs.push(MatchedPair {
                ledger: candidate.ledger,
                item: candidate.item,
                metrics: candidate.metrics,
                label,
            });
        }
    }
    let mut findings: Vec<EngineFinding> = Vec::new();
    let mut matched: Vec<(ExchangeId, bool)> = Vec::new();
    let mut fee_totals: BTreeMap<ExchangeId, Decimal> = BTreeMap::new();
    for pair in &pairs {
        let item = &items[pair.item];
        let event = &ledger_items[pair.ledger].event;
        matched.push((item.exchange, pair.label.is_some()));
        if matches!(
            item.class,
            Some(MatchClass::Buy | MatchClass::Sell | MatchClass::Swap)
        ) {
            if let Some(fee) = item.fee_usd {
                let entry = fee_totals.entry(item.exchange).or_insert(Decimal::ZERO);
                *entry = add(*entry, sub(fee, event.fee_usd)?)?;
            }
        }
        if let Some(kind) = pair.label {
            findings.push(engine_finding(
                kind,
                Some(item.exchange),
                Some(item),
                Some(event),
                Some(item.asset.clone()),
                pair_impact(kind, item, event, &pair.metrics),
            ));
        }
    }
    let mut duplicates: Vec<&Candidate> = all_candidates
        .iter()
        .filter(|candidate| !ledger_used[candidate.ledger] && item_used[candidate.item])
        .collect();
    duplicates.sort_by(|left, right| order(left, right));
    for candidate in duplicates {
        if ledger_used[candidate.ledger] {
            continue;
        }
        ledger_used[candidate.ledger] = true;
        let item = &items[candidate.item];
        let event = &ledger_items[candidate.ledger].event;
        findings.push(engine_finding(
            FindingKind::DuplicateLedgerEvent,
            Some(item.exchange),
            Some(item),
            Some(event),
            Some(item.asset.clone()),
            Some(event.amount_usd),
        ));
    }
    let mut cash_leg: Vec<Candidate> = Vec::new();
    for (ledger_index, entry) in ledger_items.iter().enumerate() {
        if ledger_used[ledger_index] {
            continue;
        }
        let wanted = match entry.class {
            MatchClass::FiatBuy => MatchClass::Buy,
            MatchClass::FiatSell => MatchClass::Sell,
            _ => continue,
        };
        for (item_index, item) in items.iter().enumerate() {
            if item.class != Some(wanted)
                || item.fill_kind != FillKind::Trade
                || item.asset.to_uppercase() != entry.asset_key
            {
                continue;
            }
            let probe = LedgerItem {
                class: wanted,
                ..entry.clone()
            };
            let pair = metrics(&probe, item);
            if pair.time_gap <= Duration::seconds(LOOSE_SECONDS)
                && (pair.qty_rel <= loose_qty() || pair.gross_close)
            {
                cash_leg.push(Candidate {
                    ledger: ledger_index,
                    item: item_index,
                    metrics: pair,
                });
            }
        }
    }
    cash_leg.sort_by(|left, right| {
        item_used[left.item]
            .cmp(&item_used[right.item])
            .then_with(|| order(left, right))
    });
    for candidate in &cash_leg {
        if ledger_used[candidate.ledger] {
            continue;
        }
        ledger_used[candidate.ledger] = true;
        item_used[candidate.item] = true;
        let item = &items[candidate.item];
        let event = &ledger_items[candidate.ledger].event;
        findings.push(engine_finding(
            FindingKind::MissingCashLegOrTypeMismatch,
            Some(item.exchange),
            Some(item),
            Some(event),
            Some(item.asset.clone()),
            Some(event.amount_usd),
        ));
    }
    for (index, item) in items.iter().enumerate() {
        if item_used[index] {
            continue;
        }
        findings.push(engine_finding(
            FindingKind::UnmatchedExchangeFill,
            Some(item.exchange),
            Some(item),
            None,
            Some(item.asset.clone()),
            item.amount,
        ));
    }
    let mut outside_coverage_count = 0usize;
    for (index, entry) in ledger_items.iter().enumerate() {
        if ledger_used[index] {
            continue;
        }
        match coverage_exchange(&cursors, entry.class, entry.occurred_at) {
            Some(exchange) => findings.push(engine_finding(
                FindingKind::UnmatchedLedgerEvent,
                Some(exchange),
                None,
                Some(&entry.event),
                entry
                    .event
                    .asset
                    .clone()
                    .or_else(|| Some(CASH_ASSET.to_string())),
                Some(entry.event.amount_usd),
            )),
            None => outside_coverage_count += 1,
        }
    }
    for (exchange, total) in &fee_totals {
        if *total > cent() {
            findings.push(engine_finding(
                FindingKind::UnrecordedFeeDrift,
                Some(*exchange),
                None,
                None,
                None,
                Some(*total),
            ));
        }
    }
    let wallet = wallet_outcome(&snapshots, &projection.state)?;
    for delta in &wallet.deltas {
        let price = cache.latest(&delta.asset).await?;
        let impact = price.and_then(|price| delta.delta_qty.checked_mul(price));
        findings.push(engine_finding(
            FindingKind::WalletBalanceGap,
            wallet.exchange,
            None,
            None,
            Some(delta.asset.clone()),
            impact,
        ));
    }
    let resolved = resolutions.load_resolutions().await?;
    let fingerprints: Vec<String> = findings
        .iter()
        .map(|engine| engine.finding.fingerprint.clone())
        .collect();
    let pending = proposals
        .pending_reconciliation_batches(&fingerprints)
        .await?;
    for engine in &mut findings {
        let fingerprint = engine.finding.fingerprint.clone();
        engine.finding.resolution = resolved.get(&fingerprint).cloned();
        engine.finding.pending_proposal_batch_id = pending.get(&fingerprint).copied();
        engine.finding.proposable = engine.finding.kind.is_proposable_kind()
            && engine.finding.resolution.is_none()
            && engine.finding.pending_proposal_batch_id.is_none()
            && build_drafts(engine, DateTime::<Utc>::UNIX_EPOCH).is_some();
    }
    let in_scope = |exchange: ExchangeId| scope.is_none_or(|wanted| wanted == exchange);
    let wallet_in_scope =
        scope.is_none_or(|wanted| wallet.exchange.is_none_or(|found| found == wanted));
    let scoped_cursors: Vec<&ExchangeSyncCursor> = cursors
        .iter()
        .filter(|cursor| in_scope(cursor.exchange))
        .collect();
    let mut exchanges: BTreeSet<ExchangeId> =
        stored_fills.iter().map(|fill| fill.exchange).collect();
    exchanges.extend(cursors.iter().map(|cursor| cursor.exchange));
    exchanges.extend(snapshots.iter().map(|snapshot| snapshot.exchange));
    let coverage = ReconciliationCoverage {
        exchanges: exchanges
            .into_iter()
            .filter(|exchange| in_scope(*exchange))
            .collect(),
        synced_from: scoped_cursors.iter().map(|cursor| cursor.synced_from).min(),
        synced_to: scoped_cursors.iter().map(|cursor| cursor.synced_to).max(),
        fill_count: count(
            stored_fills
                .iter()
                .filter(|fill| in_scope(fill.exchange))
                .count(),
        ),
        aggregated_order_count: count(
            side.aggregated_orders
                .iter()
                .filter(|exchange| in_scope(**exchange))
                .count(),
        ),
        internal_transfer_count: count(
            side.internal_transfers
                .iter()
                .filter(|exchange| in_scope(**exchange))
                .count(),
        ),
        active_event_count: count(active.len()),
        outside_coverage_count: count(outside_coverage_count),
        wallet_accounts_checked: if wallet_in_scope {
            wallet.accounts.clone()
        } else {
            Vec::new()
        },
        wallet_snapshot_at: wallet.snapshot_at.filter(|_| wallet_in_scope),
        head_seq: projection.head.map(|head| head.seq),
    };
    Ok(EngineRun {
        findings,
        matched,
        coverage,
        fee_totals,
        wallet_deltas: if wallet_in_scope {
            wallet.deltas
        } else {
            Vec::new()
        },
    })
}

fn validate_query(query: &ReconciliationQuery) -> Result<Option<String>, AppError> {
    if query.limit == 0 || query.limit > MAX_RECONCILE_LIMIT {
        return Err(AppError::InvalidQuery(format!(
            "limit rekonsiliasi harus 1-{MAX_RECONCILE_LIMIT}"
        )));
    }
    if let (Some(from), Some(to)) = (query.from, query.to) {
        if from > to {
            return Err(AppError::InvalidQuery(
                "awal rentang rekonsiliasi harus sebelum akhirnya".to_string(),
            ));
        }
    }
    query
        .asset
        .as_deref()
        .map(|asset| {
            let asset = asset.trim().to_uppercase();
            validate_asset_symbol(&asset)?;
            Ok(asset)
        })
        .transpose()
}

fn filter_identity(query: &ReconciliationQuery, asset: Option<&str>) -> String {
    let mut kinds: Vec<&str> = query.kinds.iter().map(|kind| kind.as_code()).collect();
    kinds.sort_unstable();
    kinds.dedup();
    canonical_json(&json!({
        "exchange": query.exchange.map(ExchangeId::as_code),
        "from": query.from.map(|value| value.to_rfc3339()),
        "to": query.to.map(|value| value.to_rfc3339()),
        "asset": asset,
        "kinds": kinds,
        "include_resolved": query.include_resolved,
    }))
}

fn cursor_tag(offset: u64, identity: &str) -> [u8; CURSOR_TAG_BYTES] {
    let digest = keccak(&[CURSOR_DOMAIN, &offset.to_be_bytes(), identity.as_bytes()]);
    let mut tag = [0u8; CURSOR_TAG_BYTES];
    tag.copy_from_slice(&digest[..CURSOR_TAG_BYTES]);
    tag
}

const BASE64_URL: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

fn base64_url_encode(bytes: &[u8]) -> String {
    let mut output = String::new();
    for chunk in bytes.chunks(3) {
        let buffer = chunk
            .iter()
            .enumerate()
            .fold(0u32, |buffer, (index, byte)| {
                buffer | (u32::from(*byte) << (16 - 8 * index))
            });
        let symbols = chunk.len() + 1;
        for position in 0..symbols {
            let index = (buffer >> (18 - 6 * position)) & 0x3f;
            output.push(char::from(BASE64_URL[index as usize]));
        }
    }
    output
}

fn base64_url_decode(text: &str) -> Option<Vec<u8>> {
    let mut output = Vec::new();
    let symbols: Vec<u32> = text
        .bytes()
        .map(|byte| {
            BASE64_URL
                .iter()
                .position(|candidate| *candidate == byte)
                .and_then(|index| u32::try_from(index).ok())
        })
        .collect::<Option<Vec<u32>>>()?;
    for chunk in symbols.chunks(4) {
        if chunk.len() < 2 {
            return None;
        }
        let buffer = chunk
            .iter()
            .enumerate()
            .fold(0u32, |buffer, (index, value)| {
                buffer | (value << (18 - 6 * index))
            });
        for position in 0..chunk.len() - 1 {
            output.push(u8::try_from((buffer >> (16 - 8 * position)) & 0xff).ok()?);
        }
    }
    Some(output)
}

fn encode_cursor(offset: u64, identity: &str) -> String {
    let mut bytes = offset.to_be_bytes().to_vec();
    bytes.extend_from_slice(&cursor_tag(offset, identity));
    base64_url_encode(&bytes)
}

fn decode_cursor(cursor: &str, identity: &str) -> Result<u64, AppError> {
    let broken = || AppError::InvalidQuery("cursor rekonsiliasi rusak".to_string());
    if cursor.len() > 64 {
        return Err(broken());
    }
    let bytes = base64_url_decode(cursor).ok_or_else(broken)?;
    if bytes.len() != 8 + CURSOR_TAG_BYTES || base64_url_encode(&bytes) != cursor {
        return Err(broken());
    }
    let mut offset_bytes = [0u8; 8];
    offset_bytes.copy_from_slice(&bytes[..8]);
    let offset = u64::from_be_bytes(offset_bytes);
    if bytes[8..] != cursor_tag(offset, identity) {
        return Err(broken());
    }
    Ok(offset)
}

fn sort_findings(findings: &mut [ReconciliationFinding]) {
    findings.sort_by(|left, right| {
        match (left.estimated_impact_usd, right.estimated_impact_usd) {
            (Some(left_value), Some(right_value)) => right_value.cmp(&left_value),
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (None, None) => Ordering::Equal,
        }
        .then_with(|| right.occurred_at.cmp(&left.occurred_at))
        .then_with(|| left.fingerprint.cmp(&right.fingerprint))
    });
}

fn finding_matches(
    finding: &ReconciliationFinding,
    query: &ReconciliationQuery,
    asset: Option<&str>,
) -> bool {
    if !query.include_resolved && finding.resolution.is_some() {
        return false;
    }
    if !query.kinds.is_empty() && !query.kinds.contains(&finding.kind) {
        return false;
    }
    if let Some(wanted) = asset {
        let to_asset = finding
            .exchange_values
            .as_ref()
            .and_then(|values| values.to_asset.as_deref());
        let hit = finding.asset.as_deref().map(str::to_uppercase).as_deref() == Some(wanted)
            || to_asset.map(str::to_uppercase).as_deref() == Some(wanted);
        if !hit {
            return false;
        }
    }
    if let Some(at) = finding.occurred_at {
        if query.from.is_some_and(|from| at < from) || query.to.is_some_and(|to| at > to) {
            return false;
        }
    }
    true
}

fn in_exchange(finding: &ReconciliationFinding, exchange: Option<ExchangeId>) -> bool {
    exchange.is_none_or(|wanted| finding.exchange.is_none_or(|found| found == wanted))
}

pub async fn reconciliation_diff<L, F, Z, R, P>(
    ledger: &L,
    fills: &F,
    resolutions: &Z,
    proposals: &R,
    prices: &P,
    query: &ReconciliationQuery,
) -> Result<ReconciliationDiff, AppError>
where
    L: LedgerStore,
    F: ExchangeFillStore,
    Z: ReconciliationResolutionStore,
    R: ProposalStore,
    P: PriceStore,
{
    let asset = validate_query(query)?;
    let identity = filter_identity(query, asset.as_deref());
    let offset = match &query.cursor {
        Some(cursor) => decode_cursor(cursor, &identity)?,
        None => 0,
    };
    let run = run_engine(
        ledger,
        fills,
        resolutions,
        proposals,
        prices,
        query.exchange,
    )
    .await?;
    let scoped: Vec<ReconciliationFinding> = run
        .findings
        .into_iter()
        .map(|engine| engine.finding)
        .filter(|finding| in_exchange(finding, query.exchange))
        .collect();
    let count_kind =
        |kind: FindingKind| count(scoped.iter().filter(|finding| finding.kind == kind).count());
    let fee_total = run
        .fee_totals
        .iter()
        .filter(|(exchange, _)| query.exchange.is_none_or(|wanted| wanted == **exchange))
        .try_fold(Decimal::ZERO, |total, (_, value)| add(total, *value))?;
    let summary = ReconciliationSummary {
        matched_count: count(
            run.matched
                .iter()
                .filter(|(exchange, labelled)| {
                    !labelled && query.exchange.is_none_or(|wanted| wanted == *exchange)
                })
                .count(),
        ),
        mismatch_count: count(
            run.matched
                .iter()
                .filter(|(exchange, labelled)| {
                    *labelled && query.exchange.is_none_or(|wanted| wanted == *exchange)
                })
                .count(),
        ),
        unmatched_exchange_count: count_kind(FindingKind::UnmatchedExchangeFill),
        unmatched_ledger_count: count_kind(FindingKind::UnmatchedLedgerEvent),
        duplicate_count: count_kind(FindingKind::DuplicateLedgerEvent),
        resolved_count: count(
            scoped
                .iter()
                .filter(|finding| finding.resolution.is_some())
                .count(),
        ),
        unrecorded_fee_total_usd: round_usd(fee_total),
        wallet_deltas: run.wallet_deltas,
    };
    let mut filtered: Vec<ReconciliationFinding> = scoped
        .into_iter()
        .filter(|finding| finding_matches(finding, query, asset.as_deref()))
        .collect();
    sort_findings(&mut filtered);
    let filtered_count = count(filtered.len());
    let start = usize::try_from(offset)
        .unwrap_or(usize::MAX)
        .min(filtered.len());
    let limit = usize::try_from(query.limit).unwrap_or(usize::MAX);
    let end = start.saturating_add(limit).min(filtered.len());
    let next_cursor = (end < filtered.len())
        .then(|| encode_cursor(u64::try_from(end).unwrap_or(u64::MAX), &identity));
    let findings = filtered.drain(start..end).collect();
    Ok(ReconciliationDiff {
        coverage: run.coverage,
        summary,
        filtered_count,
        findings,
        next_cursor,
    })
}

pub async fn count_open_reconciliation_findings<L, F, Z, R, P>(
    ledger: &L,
    fills: &F,
    resolutions: &Z,
    proposals: &R,
    prices: &P,
) -> Result<u32, AppError>
where
    L: LedgerStore,
    F: ExchangeFillStore,
    Z: ReconciliationResolutionStore,
    R: ProposalStore,
    P: PriceStore,
{
    let revision = fills.reconciliation_revision().await?;
    if revision.fill_count == 0 && revision.latest_snapshot_at.is_none() {
        return Ok(0);
    }
    let run = run_engine(ledger, fills, resolutions, proposals, prices, None).await?;
    Ok(count(
        run.findings
            .iter()
            .filter(|engine| engine.finding.resolution.is_none())
            .count(),
    ))
}

pub fn validate_fingerprint(fingerprint: &str) -> Result<(), AppError> {
    let valid = fingerprint.len() == FINGERPRINT_HEX_CHARS
        && fingerprint
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte));
    if valid {
        Ok(())
    } else {
        Err(AppError::InvalidQuery(
            "fingerprint temuan harus 64 karakter hex huruf kecil".to_string(),
        ))
    }
}

fn resolution_note(note: &str) -> Result<String, AppError> {
    let cleaned: String = note
        .chars()
        .map(|character| {
            if character.is_control() {
                ' '
            } else {
                character
            }
        })
        .collect();
    let trimmed = cleaned.trim();
    let length = trimmed.chars().count();
    if length == 0 || length > MAX_RESOLUTION_NOTE_CHARS {
        return Err(AppError::InvalidQuery(format!(
            "catatan resolusi harus 1-{MAX_RESOLUTION_NOTE_CHARS} karakter"
        )));
    }
    Ok(trimmed.to_string())
}

pub async fn resolve_reconciliation_finding(
    store: &impl ReconciliationResolutionStore,
    clock: &impl Clock,
    fingerprint: &str,
    status: ResolutionStatus,
    note: &str,
    proposal_batch_id: Option<Uuid>,
) -> Result<ReconciliationResolution, AppError> {
    validate_fingerprint(fingerprint)?;
    let note = resolution_note(note)?;
    let now = stored_timestamp(clock.now());
    let created_at = store
        .load_resolutions()
        .await?
        .get(fingerprint)
        .map_or(now, |existing| existing.created_at);
    let resolution = ReconciliationResolution {
        finding_fingerprint: fingerprint.to_string(),
        status,
        note,
        proposal_batch_id,
        created_at,
        updated_at: now,
    };
    store.upsert_resolution(&resolution).await?;
    Ok(resolution)
}

pub async fn unresolve_reconciliation_finding(
    store: &impl ReconciliationResolutionStore,
    fingerprint: &str,
) -> Result<bool, AppError> {
    validate_fingerprint(fingerprint)?;
    store.delete_resolution(fingerprint).await
}

#[allow(clippy::too_many_arguments)]
pub async fn draft_proposals_from_findings<L, F, Z, R, P>(
    ledger: &L,
    fills: &F,
    resolutions: &Z,
    proposals: &R,
    prices: &P,
    clock: &impl Clock,
    fingerprints: &[String],
    rationale: Option<&str>,
) -> Result<CreatedProposalBatch, AppError>
where
    L: LedgerStore,
    F: ExchangeFillStore,
    Z: ReconciliationResolutionStore,
    R: ProposalStore,
    P: PriceStore,
{
    if fingerprints.is_empty() || fingerprints.len() > MAX_RECONCILIATION_PROPOSAL_FINDINGS {
        return Err(AppError::InvalidQuery(format!(
            "usulan rekonsiliasi harus 1-{MAX_RECONCILIATION_PROPOSAL_FINDINGS} temuan"
        )));
    }
    let mut wanted: Vec<String> = Vec::with_capacity(fingerprints.len());
    for fingerprint in fingerprints {
        validate_fingerprint(fingerprint)?;
        if wanted.contains(fingerprint) {
            return Err(AppError::InvalidQuery(
                "fingerprint temuan tidak boleh berulang".to_string(),
            ));
        }
        wanted.push(fingerprint.clone());
    }
    let pending = proposals.pending_reconciliation_batches(&wanted).await?;
    if let Some(batch_id) = wanted
        .iter()
        .find_map(|fingerprint| pending.get(fingerprint))
    {
        return Err(AppError::ProposalConflict { id: *batch_id });
    }
    let run = run_engine(ledger, fills, resolutions, proposals, prices, None).await?;
    let now = clock.now();
    let mut tagged: Vec<(DraftInput, Option<String>)> = Vec::new();
    let mut targeted: BTreeSet<u64> = BTreeSet::new();
    for fingerprint in &wanted {
        let engine = run
            .findings
            .iter()
            .find(|engine| engine.finding.fingerprint == *fingerprint)
            .ok_or_else(|| {
                AppError::InvalidQuery("temuan rekonsiliasi tidak dikenal".to_string())
            })?;
        if let Some(batch_id) = engine.finding.pending_proposal_batch_id {
            return Err(AppError::ProposalConflict { id: batch_id });
        }
        if !engine.finding.proposable {
            return Err(AppError::InvalidQuery(
                "temuan rekonsiliasi ini tidak dapat diusulkan".to_string(),
            ));
        }
        if let Some(seq) = engine.finding.ledger_seq {
            if !targeted.insert(seq) {
                return Err(AppError::InvalidQuery(
                    "dua temuan menyasar event ledger yang sama".to_string(),
                ));
            }
        }
        let drafts = build_drafts(engine, now).ok_or_else(|| {
            AppError::InvalidQuery("temuan rekonsiliasi ini tidak dapat diusulkan".to_string())
        })?;
        tagged.extend(
            drafts
                .into_iter()
                .map(|draft| (draft, Some(fingerprint.clone()))),
        );
    }
    let rationale = rationale
        .filter(|text| !text.trim().is_empty())
        .unwrap_or(DEFAULT_RATIONALE);
    create_proposal_batch(
        proposals,
        clock,
        ProposalSource::Reconciliation,
        rationale,
        tagged,
    )
    .await
}

fn usd_text(value: Decimal) -> String {
    let mut rounded = round_usd(value);
    rounded.rescale(USD_PLACES);
    rounded.to_string()
}

fn qty_text(value: Decimal) -> String {
    let mut rounded = round_qty(value);
    rounded.rescale(QUANTITY_DECIMAL_PLACES);
    rounded.to_string()
}

fn wallet_text(asset: &str, value: Decimal) -> String {
    if asset == CASH_ASSET {
        usd_text(value)
    } else {
        qty_text(value)
    }
}

fn optional(value: Option<Decimal>, render: fn(Decimal) -> String) -> Value {
    value.map_or(Value::Null, |value| Value::String(render(value)))
}

fn timestamp_text(value: DateTime<Utc>) -> String {
    value.to_rfc3339_opts(SecondsFormat::AutoSi, true)
}

fn optional_time(value: Option<DateTime<Utc>>) -> Value {
    value.map_or(Value::Null, |value| Value::String(timestamp_text(value)))
}

fn exchange_values_json(values: &ExchangeFindingValues) -> Value {
    json!({
        "fill_kind": values.fill_kind.as_code(),
        "side": values.side.map(TradeSide::as_code),
        "quantity": optional(values.quantity, qty_text),
        "price_usd": optional(values.price_usd, usd_text),
        "amount_usd": optional(values.amount_usd, usd_text),
        "fee": optional(values.fee, qty_text),
        "fee_asset": values.fee_asset,
        "fee_usd": optional(values.fee_usd, usd_text),
        "to_asset": values.to_asset,
        "to_quantity": optional(values.to_quantity, qty_text),
        "occurred_at": timestamp_text(values.occurred_at),
    })
}

fn ledger_values_json(values: &LedgerFindingValues) -> Value {
    json!({
        "event_type": values.event_type,
        "quantity": optional(values.quantity, qty_text),
        "price_usd": optional(values.price_usd, usd_text),
        "amount_usd": usd_text(values.amount_usd),
        "fee_usd": usd_text(values.fee_usd),
        "to_asset": values.to_asset,
        "to_quantity": optional(values.to_quantity, qty_text),
        "occurred_at": optional_time(values.occurred_at),
    })
}

fn resolution_json(resolution: &ReconciliationResolution) -> Value {
    json!({
        "status": resolution.status.as_code(),
        "note": resolution.note,
        "proposal_batch_id": resolution.proposal_batch_id.map(|id| id.to_string()),
        "updated_at": timestamp_text(resolution.updated_at),
    })
}

pub fn finding_json(finding: &ReconciliationFinding) -> Value {
    json!({
        "fingerprint": finding.fingerprint,
        "kind": finding.kind.as_code(),
        "exchange": finding.exchange.map(ExchangeId::as_code),
        "asset": finding.asset,
        "occurred_at": optional_time(finding.occurred_at),
        "estimated_impact_usd": optional(finding.estimated_impact_usd, usd_text),
        "exchange_ref": finding.exchange_ref,
        "ledger_seq": finding.ledger_seq,
        "proposable": finding.proposable,
        "fair_value_is_estimated": finding.fair_value_is_estimated,
        "pending_proposal_batch_id": finding.pending_proposal_batch_id.map(|id| id.to_string()),
        "exchange_values": finding.exchange_values.as_ref().map(exchange_values_json),
        "ledger_values": finding.ledger_values.as_ref().map(ledger_values_json),
        "resolution": finding.resolution.as_ref().map(resolution_json),
    })
}

pub fn reconciliation_diff_json(diff: &ReconciliationDiff) -> Value {
    let coverage = &diff.coverage;
    let summary = &diff.summary;
    json!({
        "coverage": {
            "exchanges": coverage.exchanges.iter().map(|exchange| exchange.as_code()).collect::<Vec<_>>(),
            "synced_from": optional_time(coverage.synced_from),
            "synced_to": optional_time(coverage.synced_to),
            "fill_count": coverage.fill_count,
            "aggregated_order_count": coverage.aggregated_order_count,
            "internal_transfer_count": coverage.internal_transfer_count,
            "active_event_count": coverage.active_event_count,
            "outside_coverage_count": coverage.outside_coverage_count,
            "wallet_accounts_checked": coverage.wallet_accounts_checked.iter().map(|scope| scope.as_code()).collect::<Vec<_>>(),
            "wallet_snapshot_at": optional_time(coverage.wallet_snapshot_at),
            "head_seq": coverage.head_seq,
        },
        "summary": {
            "matched_count": summary.matched_count,
            "mismatch_count": summary.mismatch_count,
            "unmatched_exchange_count": summary.unmatched_exchange_count,
            "unmatched_ledger_count": summary.unmatched_ledger_count,
            "duplicate_count": summary.duplicate_count,
            "resolved_count": summary.resolved_count,
            "unrecorded_fee_total_usd": usd_text(summary.unrecorded_fee_total_usd),
            "wallet_deltas": summary.wallet_deltas.iter().map(|delta| json!({
                "asset": delta.asset,
                "ledger_qty": wallet_text(&delta.asset, delta.ledger_qty),
                "exchange_qty": wallet_text(&delta.asset, delta.exchange_qty),
                "unified_qty": wallet_text(&delta.asset, delta.unified_qty),
                "fund_qty": wallet_text(&delta.asset, delta.fund_qty),
                "delta_qty": wallet_text(&delta.asset, delta.delta_qty),
            })).collect::<Vec<_>>(),
        },
        "filtered_count": diff.filtered_count,
        "findings": diff.findings.iter().map(finding_json).collect::<Vec<_>>(),
        "next_cursor": diff.next_cursor,
    })
}
