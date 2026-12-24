use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::future::Future;

use analytics::ecod::{ecod_scores, ECOD_MIN_OBSERVATIONS};
use chrono::{DateTime, Duration, Utc};
use ledger_core::{Event, EventType};
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use tokio::sync::Mutex;

use crate::market::{hour_floor, is_exchange_symbol, HourRange, PriceInterval};
use crate::risk_snapshots::{MarketAnomaly, RiskSnapshotStore};
use crate::{AppError, Clock, LedgerStore, PriceStore, SettingsStore};

pub const MARKET_ANOMALY_WINDOW_DAYS: i64 = 30;
pub const PRICE_MATCH_MAX_HOURS: i64 = 2;
pub const LIQUID_PRICE_DEVIATION_THRESHOLD: f64 = 0.05;
pub const COIN_ID_PRICE_DEVIATION_THRESHOLD: f64 = 0.15;
pub const FEE_RATIO_THRESHOLD: f64 = 0.02;
pub const FEE_MIN_NOTIONAL_USD: f64 = 10.0;
pub const NEAR_DUPLICATE_WINDOW_SECONDS: i64 = 300;
pub const NEAR_DUPLICATE_QTY_TOLERANCE: f64 = 0.001;
pub const MAX_ANOMALY_CONFIRMATION_NOTE_CHARS: usize = 500;
pub const MAX_ANOMALY_CONFIRMATION_ROWS: usize = 10_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransactionAnomalyLayer {
    Rule,
    Ecod,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TransactionAnomalyCode {
    PriceDeviation,
    ExcessiveFee,
    NearDuplicate,
    EcodOutlier,
}

impl TransactionAnomalyCode {
    pub fn as_code(self) -> &'static str {
        match self {
            Self::PriceDeviation => "price_deviation",
            Self::ExcessiveFee => "excessive_fee",
            Self::NearDuplicate => "near_duplicate",
            Self::EcodOutlier => "ecod_outlier",
        }
    }

    pub fn from_code(code: &str) -> Option<Self> {
        match code {
            "price_deviation" => Some(Self::PriceDeviation),
            "excessive_fee" => Some(Self::ExcessiveFee),
            "near_duplicate" => Some(Self::NearDuplicate),
            "ecod_outlier" => Some(Self::EcodOutlier),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TransactionAnomalyStatus {
    ConfirmedValid,
    NeedsReversal,
}

impl TransactionAnomalyStatus {
    pub fn as_code(self) -> &'static str {
        match self {
            Self::ConfirmedValid => "confirmed_valid",
            Self::NeedsReversal => "needs_reversal",
        }
    }

    pub fn from_code(code: &str) -> Option<Self> {
        match code {
            "confirmed_valid" => Some(Self::ConfirmedValid),
            "needs_reversal" => Some(Self::NeedsReversal),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransactionAnomalyConfirmation {
    pub seq: u64,
    pub code: TransactionAnomalyCode,
    pub status: TransactionAnomalyStatus,
    pub note: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EcodFeatureKind {
    NotionalUsd,
    FeeRatio,
    PriceDeviation,
    TimeGapSeconds,
}

const ECOD_FEATURES: [EcodFeatureKind; 4] = [
    EcodFeatureKind::NotionalUsd,
    EcodFeatureKind::FeeRatio,
    EcodFeatureKind::PriceDeviation,
    EcodFeatureKind::TimeGapSeconds,
];

#[derive(Debug, Clone, PartialEq)]
pub struct TransactionAnomaly {
    pub seq: u64,
    pub occurred_at: DateTime<Utc>,
    pub event_type: EventType,
    pub asset: Option<String>,
    pub layer: TransactionAnomalyLayer,
    pub code: TransactionAnomalyCode,
    pub observed_value: f64,
    pub threshold_value: f64,
    pub top_feature: Option<EcodFeatureKind>,
    pub top_feature_percentile: Option<f64>,
    pub peer_seq: Option<u64>,
    pub confirmation: Option<TransactionAnomalyConfirmation>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AnomalyReport {
    pub generated_at: DateTime<Utc>,
    pub market_anomalies: Vec<MarketAnomaly>,
    pub transaction_anomalies: Vec<TransactionAnomaly>,
    pub ecod_active_groups: Vec<String>,
    pub open_transaction_anomaly_count: usize,
    pub needs_reversal_count: usize,
    pub confirmed_valid_count: usize,
}

pub trait TransactionAnomalyConfirmationStore: Send + Sync {
    fn load_confirmations(
        &self,
    ) -> impl Future<Output = Result<Vec<TransactionAnomalyConfirmation>, AppError>> + Send;

    fn upsert_confirmation(
        &self,
        confirmation: &TransactionAnomalyConfirmation,
    ) -> impl Future<Output = Result<TransactionAnomalyConfirmation, AppError>> + Send;

    fn delete_confirmation(
        &self,
        seq: u64,
        code: TransactionAnomalyCode,
    ) -> impl Future<Output = Result<bool, AppError>> + Send;
}

#[derive(Debug, Default)]
pub struct InMemoryTransactionAnomalyConfirmationStore {
    confirmations: Mutex<BTreeMap<(u64, TransactionAnomalyCode), TransactionAnomalyConfirmation>>,
}

impl TransactionAnomalyConfirmationStore for InMemoryTransactionAnomalyConfirmationStore {
    async fn load_confirmations(&self) -> Result<Vec<TransactionAnomalyConfirmation>, AppError> {
        Ok(self.confirmations.lock().await.values().cloned().collect())
    }

    async fn upsert_confirmation(
        &self,
        confirmation: &TransactionAnomalyConfirmation,
    ) -> Result<TransactionAnomalyConfirmation, AppError> {
        let mut confirmations = self.confirmations.lock().await;
        let key = (confirmation.seq, confirmation.code);
        let stored = match confirmations.get(&key) {
            Some(existing)
                if existing.status == confirmation.status && existing.note == confirmation.note =>
            {
                existing.clone()
            }
            Some(existing) => TransactionAnomalyConfirmation {
                created_at: existing.created_at,
                updated_at: confirmation.updated_at.max(existing.updated_at),
                ..confirmation.clone()
            },
            None => confirmation.clone(),
        };
        confirmations.insert(key, stored.clone());
        Ok(stored)
    }

    async fn delete_confirmation(
        &self,
        seq: u64,
        code: TransactionAnomalyCode,
    ) -> Result<bool, AppError> {
        Ok(self
            .confirmations
            .lock()
            .await
            .remove(&(seq, code))
            .is_some())
    }
}

struct Candidate<'a> {
    event: &'a Event,
    time: Option<DateTime<Utc>>,
    deviation: Option<f64>,
    price_breach: Option<(f64, f64)>,
}

fn decimal(value: Decimal) -> Option<f64> {
    value.to_f64().filter(|number| number.is_finite())
}

fn is_trade(event_type: EventType) -> bool {
    matches!(
        event_type,
        EventType::Buy
            | EventType::Sell
            | EventType::FiatBuy
            | EventType::FiatSell
            | EventType::Swap
    )
}

fn ecod_group(event_type: EventType) -> Option<&'static str> {
    match event_type {
        EventType::Buy | EventType::FiatBuy => Some("trade_buy"),
        EventType::Sell | EventType::FiatSell => Some("trade_sell"),
        EventType::Swap => Some("swap"),
        EventType::Deposit | EventType::Withdraw => Some("cash_flow"),
        _ => None,
    }
}

fn active_events(events: &[Event]) -> Vec<&Event> {
    let reversed: BTreeSet<u64> = events
        .iter()
        .filter(|event| event.event_type == EventType::Reversal)
        .filter_map(|event| event.reverses_seq)
        .collect();
    events
        .iter()
        .filter(|event| event.event_type != EventType::Reversal && !reversed.contains(&event.seq))
        .collect()
}

fn deviation_threshold(asset: &str, coin_ids: &std::collections::BTreeMap<String, String>) -> f64 {
    if coin_ids.contains_key(asset) || !is_exchange_symbol(asset) {
        COIN_ID_PRICE_DEVIATION_THRESHOLD
    } else {
        LIQUID_PRICE_DEVIATION_THRESHOLD
    }
}

fn execution_legs(event: &Event) -> Vec<(String, f64)> {
    let Some(asset) = event.asset.clone() else {
        return Vec::new();
    };
    if event.event_type == EventType::Swap {
        let amount = decimal(event.amount_usd);
        let mut legs = Vec::new();
        for (leg, quantity) in [
            (Some(asset), event.quantity),
            (event.to_asset.clone(), event.to_quantity),
        ] {
            let (Some(leg), Some(amount), Some(quantity)) =
                (leg, amount, quantity.and_then(decimal))
            else {
                continue;
            };
            if quantity > 0.0 {
                legs.push((leg, amount / quantity));
            }
        }
        return legs;
    }
    event
        .price_usd
        .and_then(decimal)
        .filter(|price| *price > 0.0)
        .map(|price| vec![(asset, price)])
        .unwrap_or_default()
}

struct PriceLookup<'a, P> {
    prices: &'a P,
    cache: HashMap<(String, DateTime<Utc>), Option<f64>>,
}

impl<P: PriceStore> PriceLookup<'_, P> {
    async fn market_price(
        &mut self,
        asset: &str,
        time: DateTime<Utc>,
    ) -> Result<Option<f64>, AppError> {
        let key = (asset.to_string(), hour_floor(time));
        if let Some(price) = self.cache.get(&key) {
            return Ok(*price);
        }
        let window = Duration::hours(PRICE_MATCH_MAX_HOURS);
        let range = HourRange::new(key.1 - window, key.1 + window + Duration::hours(1))?;
        let points = self
            .prices
            .price_series(asset, PriceInterval::OneHour, range)
            .await?;
        let price = points
            .iter()
            .filter(|point| (point.bucket_start - time).abs() <= window)
            .min_by_key(|point| (point.bucket_start - time).abs())
            .and_then(|point| decimal(point.close))
            .filter(|price| *price > 0.0);
        self.cache.insert(key, price);
        Ok(price)
    }
}

fn notional(event: &Event) -> Option<f64> {
    decimal(event.amount_usd).filter(|amount| *amount >= FEE_MIN_NOTIONAL_USD)
}

fn rule(
    candidate: &Candidate<'_>,
    time: DateTime<Utc>,
    code: TransactionAnomalyCode,
    observed_value: f64,
    threshold_value: f64,
    peer_seq: Option<u64>,
) -> TransactionAnomaly {
    TransactionAnomaly {
        seq: candidate.event.seq,
        occurred_at: time,
        event_type: candidate.event.event_type,
        asset: candidate.event.asset.clone(),
        layer: TransactionAnomalyLayer::Rule,
        code,
        observed_value,
        threshold_value,
        top_feature: None,
        top_feature_percentile: None,
        peer_seq,
        confirmation: None,
    }
}

fn near_duplicate(earlier: &Event, later: &Event) -> bool {
    if earlier.event_type != later.event_type
        || earlier.asset != later.asset
        || earlier.to_asset != later.to_asset
    {
        return false;
    }
    let (Some(first), Some(second)) = (
        earlier.quantity.and_then(decimal),
        later.quantity.and_then(decimal),
    ) else {
        return false;
    };
    let scale = first.abs().max(second.abs());
    scale > 0.0 && (first - second).abs() / scale <= NEAR_DUPLICATE_QTY_TOLERANCE
}

fn rule_anomalies(candidates: &[Candidate<'_>]) -> Vec<TransactionAnomaly> {
    let mut found = Vec::new();
    for candidate in candidates {
        let Some(time) = candidate.time else {
            continue;
        };
        if let Some((deviation, threshold)) = candidate.price_breach {
            found.push(rule(
                candidate,
                time,
                TransactionAnomalyCode::PriceDeviation,
                deviation,
                threshold,
                None,
            ));
        }
        if let (Some(amount), Some(fee)) =
            (notional(candidate.event), decimal(candidate.event.fee_usd))
        {
            let ratio = fee / amount;
            if ratio > FEE_RATIO_THRESHOLD {
                found.push(rule(
                    candidate,
                    time,
                    TransactionAnomalyCode::ExcessiveFee,
                    ratio,
                    FEE_RATIO_THRESHOLD,
                    None,
                ));
            }
        }
    }
    let mut timed: Vec<(&Candidate<'_>, DateTime<Utc>)> = candidates
        .iter()
        .filter_map(|candidate| candidate.time.map(|time| (candidate, time)))
        .collect();
    timed.sort_by_key(|(candidate, time)| (*time, candidate.event.seq));
    let window = Duration::seconds(NEAR_DUPLICATE_WINDOW_SECONDS);
    for (index, (later, later_time)) in timed.iter().enumerate() {
        let peer = timed[..index].iter().rev().find(|(earlier, earlier_time)| {
            *later_time - *earlier_time <= window && near_duplicate(earlier.event, later.event)
        });
        if let Some((earlier, earlier_time)) = peer {
            found.push(rule(
                later,
                *later_time,
                TransactionAnomalyCode::NearDuplicate,
                (*later_time - *earlier_time).num_seconds() as f64,
                NEAR_DUPLICATE_WINDOW_SECONDS as f64,
                Some(earlier.event.seq),
            ));
        }
    }
    found
}

fn ecod_anomalies(candidates: &[Candidate<'_>]) -> (Vec<TransactionAnomaly>, Vec<String>) {
    let mut groups: HashMap<&'static str, Vec<&Candidate<'_>>> = HashMap::new();
    for candidate in candidates {
        if let (Some(group), Some(_)) = (ecod_group(candidate.event.event_type), candidate.time) {
            groups.entry(group).or_default().push(candidate);
        }
    }
    let mut found = Vec::new();
    let mut active = Vec::new();
    for (group, mut members) in groups {
        if members.len() < ECOD_MIN_OBSERVATIONS {
            continue;
        }
        members.sort_by_key(|candidate| (candidate.time, candidate.event.seq));
        let matrix: Vec<Vec<Option<f64>>> = members
            .iter()
            .enumerate()
            .map(|(index, candidate)| {
                let amount = decimal(candidate.event.amount_usd).filter(|amount| *amount > 0.0);
                let fee_ratio = amount
                    .zip(decimal(candidate.event.fee_usd))
                    .map(|(amount, fee)| fee / amount);
                let gap = index
                    .checked_sub(1)
                    .and_then(|previous| members[previous].time.zip(candidate.time))
                    .map(|(previous, current)| (current - previous).num_seconds() as f64);
                vec![amount, fee_ratio, candidate.deviation, gap]
            })
            .collect();
        let Some(result) = ecod_scores(&matrix) else {
            continue;
        };
        active.push(group.to_string());
        for (candidate, item) in members.iter().zip(&result.items) {
            let Some(time) = candidate.time.filter(|_| item.is_anomaly) else {
                continue;
            };
            found.push(TransactionAnomaly {
                seq: candidate.event.seq,
                occurred_at: time,
                event_type: candidate.event.event_type,
                asset: candidate.event.asset.clone(),
                layer: TransactionAnomalyLayer::Ecod,
                code: TransactionAnomalyCode::EcodOutlier,
                observed_value: item.score,
                threshold_value: result.threshold,
                top_feature: ECOD_FEATURES.get(item.top_feature_index).copied(),
                top_feature_percentile: Some(item.top_feature_tail_percentile),
                peer_seq: None,
                confirmation: None,
            });
        }
    }
    active.sort();
    (found, active)
}

pub async fn transaction_anomalies(
    events: &[Event],
    prices: &impl PriceStore,
    coin_ids: &std::collections::BTreeMap<String, String>,
) -> Result<(Vec<TransactionAnomaly>, Vec<String>), AppError> {
    let mut lookup = PriceLookup {
        prices,
        cache: HashMap::new(),
    };
    let mut candidates = Vec::new();
    for event in active_events(events) {
        let time = event.occurred_at.or(event.recorded_at);
        let mut deviation = None;
        let mut price_breach: Option<(f64, f64)> = None;
        if let (Some(time), true, Some(_)) = (time, is_trade(event.event_type), notional(event)) {
            for (asset, executed) in execution_legs(event) {
                if let Some(market) = lookup.market_price(&asset, time).await? {
                    let leg = (executed - market).abs() / market;
                    deviation = Some(deviation.map_or(leg, |current: f64| current.max(leg)));
                    let threshold = deviation_threshold(&asset, coin_ids);
                    let worse = price_breach
                        .is_none_or(|(current, limit)| leg / threshold > current / limit);
                    if leg > threshold && worse {
                        price_breach = Some((leg, threshold));
                    }
                }
            }
        }
        candidates.push(Candidate {
            event,
            time,
            deviation,
            price_breach,
        });
    }
    let mut found = rule_anomalies(&candidates);
    let (ecod, active) = ecod_anomalies(&candidates);
    found.extend(ecod);
    found.sort_by(|left, right| {
        right
            .seq
            .cmp(&left.seq)
            .then((left.layer as u8).cmp(&(right.layer as u8)))
            .then((left.code as u8).cmp(&(right.code as u8)))
    });
    Ok((found, active))
}

fn status_rank(anomaly: &TransactionAnomaly) -> u8 {
    match anomaly
        .confirmation
        .as_ref()
        .map(|confirmation| confirmation.status)
    {
        None => 0,
        Some(TransactionAnomalyStatus::NeedsReversal) => 1,
        Some(TransactionAnomalyStatus::ConfirmedValid) => 2,
    }
}

pub async fn anomaly_report(
    ledger: &impl LedgerStore,
    prices: &impl PriceStore,
    settings: &impl SettingsStore,
    snapshots: &impl RiskSnapshotStore,
    confirmations: &impl TransactionAnomalyConfirmationStore,
    clock: &impl Clock,
) -> Result<AnomalyReport, AppError> {
    let generated_at = clock.now();
    let today = generated_at.date_naive();
    let since = today - Duration::days(MARKET_ANOMALY_WINDOW_DAYS - 1);
    let mut market_anomalies: Vec<MarketAnomaly> = snapshots
        .market_anomalies(since, today)
        .await?
        .into_iter()
        .filter(|anomaly| anomaly.day >= since && anomaly.day <= today && anomaly.is_valid())
        .collect();
    market_anomalies.sort_by(|left, right| {
        right
            .day
            .cmp(&left.day)
            .then_with(|| left.asset.cmp(&right.asset))
    });
    let events = ledger.events().await?;
    let coin_ids = settings.load_settings().await?.coin_ids;
    let (mut transaction_anomalies, ecod_active_groups) =
        transaction_anomalies(&events, prices, &coin_ids).await?;
    let stored: BTreeMap<(u64, TransactionAnomalyCode), TransactionAnomalyConfirmation> =
        confirmations
            .load_confirmations()
            .await?
            .into_iter()
            .map(|confirmation| ((confirmation.seq, confirmation.code), confirmation))
            .collect();
    for anomaly in &mut transaction_anomalies {
        anomaly.confirmation = stored.get(&(anomaly.seq, anomaly.code)).cloned();
    }
    transaction_anomalies.sort_by(|left, right| {
        status_rank(left)
            .cmp(&status_rank(right))
            .then(right.seq.cmp(&left.seq))
            .then((left.layer as u8).cmp(&(right.layer as u8)))
            .then(left.code.cmp(&right.code))
    });
    let count = |rank: u8| {
        transaction_anomalies
            .iter()
            .filter(|anomaly| status_rank(anomaly) == rank)
            .count()
    };
    Ok(AnomalyReport {
        generated_at,
        market_anomalies,
        open_transaction_anomaly_count: count(0),
        needs_reversal_count: count(1),
        confirmed_valid_count: count(2),
        transaction_anomalies,
        ecod_active_groups,
    })
}

fn confirmation_seq(seq: u64) -> Result<u64, AppError> {
    if seq == 0 || i64::try_from(seq).is_err() {
        return Err(AppError::InvalidQuery(
            "nomor urutan event tidak sah".to_string(),
        ));
    }
    Ok(seq)
}

fn confirmation_note(note: Option<&str>) -> Result<Option<String>, AppError> {
    let Some(raw) = note else {
        return Ok(None);
    };
    let cleaned: String = raw
        .chars()
        .filter_map(|character| match character {
            '\r' | '\n' | '\t' => Some(' '),
            character if character.is_control() => None,
            character => Some(character),
        })
        .collect();
    let trimmed = cleaned.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    if trimmed.chars().count() > MAX_ANOMALY_CONFIRMATION_NOTE_CHARS {
        return Err(AppError::InvalidQuery(format!(
            "catatan konfirmasi maksimal {MAX_ANOMALY_CONFIRMATION_NOTE_CHARS} karakter"
        )));
    }
    Ok(Some(trimmed.to_string()))
}

pub async fn confirm_transaction_anomaly(
    ledger: &impl LedgerStore,
    confirmations: &impl TransactionAnomalyConfirmationStore,
    clock: &impl Clock,
    seq: u64,
    code: TransactionAnomalyCode,
    status: TransactionAnomalyStatus,
    note: Option<&str>,
) -> Result<TransactionAnomalyConfirmation, AppError> {
    let seq = confirmation_seq(seq)?;
    let note = confirmation_note(note)?;
    let events = ledger.events().await?;
    let Some(event) = events.iter().find(|event| event.seq == seq) else {
        return Err(AppError::NotFound { seq });
    };
    if event.event_type == EventType::Reversal {
        return Err(AppError::InvalidQuery(format!(
            "event #{seq} adalah reversal dan tidak dapat dikonfirmasi"
        )));
    }
    if events
        .iter()
        .any(|event| event.event_type == EventType::Reversal && event.reverses_seq == Some(seq))
    {
        return Err(AppError::InvalidQuery(format!(
            "event #{seq} sudah dibatalkan"
        )));
    }
    let now = clock.now();
    let now = DateTime::from_timestamp_micros(now.timestamp_micros()).unwrap_or(now);
    confirmations
        .upsert_confirmation(&TransactionAnomalyConfirmation {
            seq,
            code,
            status,
            note,
            created_at: now,
            updated_at: now,
        })
        .await
}

pub async fn unconfirm_transaction_anomaly(
    confirmations: &impl TransactionAnomalyConfirmationStore,
    seq: u64,
    code: TransactionAnomalyCode,
) -> Result<bool, AppError> {
    confirmations
        .delete_confirmation(confirmation_seq(seq)?, code)
        .await
}

pub async fn list_transaction_anomaly_confirmations(
    confirmations: &impl TransactionAnomalyConfirmationStore,
) -> Result<Vec<TransactionAnomalyConfirmation>, AppError> {
    let mut list = confirmations.load_confirmations().await?;
    list.sort_by(|left, right| {
        right
            .updated_at
            .cmp(&left.updated_at)
            .then(right.seq.cmp(&left.seq))
            .then(left.code.cmp(&right.code))
    });
    list.truncate(MAX_ANOMALY_CONFIRMATION_ROWS);
    Ok(list)
}
