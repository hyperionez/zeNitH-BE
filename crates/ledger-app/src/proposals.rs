use std::collections::BTreeMap;
use std::future::Future;

use chrono::{DateTime, SubsecRound, Utc};
use ledger_core::{
    replay, trade_amount, validate_draft_fields, validate_swap_event, Event, EventType, LedgerError,
};
use ledger_hash::{
    canonical_payload_for_version, chain_hash, leaf_hash, CURRENT_HASH_VERSION, GENESIS_HASH,
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::market::validate_asset_symbol;
use crate::use_cases::{
    chain_head, event_count, ledger_events, sequence_number, summarize, verify_chain,
    STORED_TIMESTAMP_SUBSECOND_DIGITS,
};
use crate::{
    AppError, Clock, DraftRejection, LedgerStore, LedgerSummary, PositionView, SaltSource,
    StoredEvent,
};

pub const MAX_PROPOSAL_BATCH_DRAFTS: usize = 500;
pub const MAX_RATIONALE_CHARS: usize = 2000;
pub const MAX_PROPOSAL_NOTE_CHARS: usize = 500;
pub const MAX_PROPOSAL_WARNINGS: usize = 10;
pub const MAX_PROPOSAL_BATCH_PAGE: u32 = 50;

const MAX_WARNING_TEXT_CHARS: usize = 300;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ProposalStatus {
    Pending,
    Approved,
    Rejected,
}

impl ProposalStatus {
    pub fn as_code(self) -> &'static str {
        match self {
            Self::Pending => "PENDING",
            Self::Approved => "APPROVED",
            Self::Rejected => "REJECTED",
        }
    }

    pub fn from_code(code: &str) -> Option<Self> {
        [Self::Pending, Self::Approved, Self::Rejected]
            .into_iter()
            .find(|status| status.as_code() == code)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ProposalSource {
    #[serde(rename = "proposal:assistant")]
    Assistant,
    #[serde(rename = "proposal:mcp")]
    Mcp,
    #[serde(rename = "proposal:reconciliation")]
    Reconciliation,
    #[serde(rename = "import:csv")]
    ImportCsv,
    #[serde(rename = "import:screenshot")]
    ImportScreenshot,
}

impl ProposalSource {
    pub const ALL: [Self; 5] = [
        Self::Assistant,
        Self::Mcp,
        Self::Reconciliation,
        Self::ImportCsv,
        Self::ImportScreenshot,
    ];

    pub fn as_code(self) -> &'static str {
        match self {
            Self::Assistant => "proposal:assistant",
            Self::Mcp => "proposal:mcp",
            Self::Reconciliation => "proposal:reconciliation",
            Self::ImportCsv => "import:csv",
            Self::ImportScreenshot => "import:screenshot",
        }
    }

    pub fn from_code(code: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|source| source.as_code() == code)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProposalWarningCode {
    AmountRecomputed,
    FeeInAsset,
    LowConfidence,
    Ambiguity,
    FairValueEstimated,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WarningAmounts {
    pub from: Decimal,
    pub to: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProposalWarning {
    pub code: ProposalWarningCode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub asset: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub amounts: Option<WarningAmounts>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
}

impl ProposalWarning {
    pub fn amount_recomputed(from: Decimal, to: Decimal) -> Self {
        Self {
            code: ProposalWarningCode::AmountRecomputed,
            asset: None,
            amounts: Some(WarningAmounts { from, to }),
            text: None,
        }
    }

    pub fn fee_in_asset(asset: impl Into<String>) -> Self {
        Self {
            code: ProposalWarningCode::FeeInAsset,
            asset: Some(asset.into()),
            amounts: None,
            text: None,
        }
    }

    pub fn with_text(code: ProposalWarningCode, text: &str) -> Self {
        Self {
            code,
            asset: None,
            amounts: None,
            text: sanitize_text(text, MAX_WARNING_TEXT_CHARS),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProposalDraft {
    pub event_type: EventType,
    pub asset: Option<String>,
    pub quantity: Option<Decimal>,
    pub price_usd: Option<Decimal>,
    pub amount_usd: Decimal,
    pub fee_usd: Decimal,
    pub note: Option<String>,
    pub reverses_seq: Option<u64>,
    pub occurred_at: DateTime<Utc>,
    pub source: ProposalSource,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to_asset: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to_quantity: Option<Decimal>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Proposal {
    pub id: Uuid,
    pub batch_id: Uuid,
    pub batch_ord: u32,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub decided_at: Option<DateTime<Utc>>,
    pub source: ProposalSource,
    pub draft: ProposalDraft,
    pub rationale: String,
    pub warnings: Vec<ProposalWarning>,
    pub status: ProposalStatus,
    pub resulting_seq: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reconciliation_fingerprint: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProposalBatch {
    pub batch_id: Uuid,
    pub source: ProposalSource,
    pub status: ProposalStatus,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub decided_at: Option<DateTime<Utc>>,
    pub rationale: String,
    pub item_count: u32,
    pub warning_count: u32,
    pub items: Vec<Proposal>,
}

impl ProposalBatch {
    pub fn from_items(items: Vec<Proposal>) -> Option<Self> {
        let first = items.first()?.clone();
        let count = |value: usize| u32::try_from(value).unwrap_or(u32::MAX);
        Some(Self {
            batch_id: first.batch_id,
            source: first.source,
            status: first.status,
            created_at: first.created_at,
            updated_at: items
                .iter()
                .map(|item| item.updated_at)
                .max()
                .unwrap_or(first.updated_at),
            decided_at: first.decided_at,
            rationale: first.rationale,
            item_count: count(items.len()),
            warning_count: count(items.iter().map(|item| item.warnings.len()).sum()),
            items,
        })
    }

    pub fn sort_at(&self, status: Option<ProposalStatus>) -> DateTime<Utc> {
        match status {
            Some(ProposalStatus::Approved | ProposalStatus::Rejected) => {
                self.decided_at.unwrap_or(self.created_at)
            }
            Some(ProposalStatus::Pending) | None => self.created_at,
        }
    }

    pub fn cursor(&self, status: Option<ProposalStatus>) -> ProposalBatchCursor {
        ProposalBatchCursor {
            sort_at: self.sort_at(status),
            batch_id: self.batch_id,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProposalBatchCursor {
    pub sort_at: DateTime<Utc>,
    pub batch_id: Uuid,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProposalBatchPage {
    pub batches: Vec<ProposalBatch>,
    pub next_cursor: Option<ProposalBatchCursor>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PositionDelta {
    pub asset: String,
    pub quantity: Decimal,
    pub cost: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SummaryDelta {
    pub cash: Decimal,
    pub capital: Decimal,
    pub realized_pnl: Decimal,
    pub positions: Vec<PositionDelta>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct ProposalItemError {
    pub batch_ord: u32,
    pub proposal_id: Uuid,
    pub reason: DraftRejection,
}

#[derive(Debug, PartialEq, Eq)]
pub struct ProposalBatchPreview {
    pub batch_id: Uuid,
    pub valid: bool,
    pub before: LedgerSummary,
    pub after: Option<LedgerSummary>,
    pub delta: Option<SummaryDelta>,
    pub item_errors: Vec<ProposalItemError>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApprovedProposalBatch {
    pub batch_id: Uuid,
    pub events: Vec<StoredEvent>,
    pub proposals: Vec<Proposal>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DraftInput {
    pub event_type: EventType,
    pub asset: Option<String>,
    pub quantity: Option<Decimal>,
    pub price_usd: Option<Decimal>,
    pub amount_usd: Option<Decimal>,
    pub fee_usd: Option<Decimal>,
    pub note: Option<String>,
    pub reverses_seq: Option<u64>,
    pub occurred_at: DateTime<Utc>,
    pub warnings: Vec<ProposalWarning>,
    pub to_asset: Option<String>,
    pub to_quantity: Option<Decimal>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreatedProposalBatch {
    pub batch_id: Uuid,
    pub proposals: Vec<Proposal>,
}

pub trait ProposalStore: Send + Sync {
    fn insert_proposals(
        &self,
        proposals: &[Proposal],
    ) -> impl Future<Output = Result<(), AppError>> + Send;

    fn count_pending_batches(&self) -> impl Future<Output = Result<u32, AppError>> + Send;

    fn list_proposal_batches(
        &self,
        status: Option<ProposalStatus>,
        limit: u32,
        before: Option<ProposalBatchCursor>,
    ) -> impl Future<Output = Result<ProposalBatchPage, AppError>> + Send;

    fn load_proposal(
        &self,
        id: Uuid,
    ) -> impl Future<Output = Result<Option<Proposal>, AppError>> + Send;

    fn load_batch(
        &self,
        batch_id: Uuid,
    ) -> impl Future<Output = Result<Vec<Proposal>, AppError>> + Send;

    fn update_pending_draft(
        &self,
        id: Uuid,
        draft: &ProposalDraft,
        warnings: &[ProposalWarning],
        updated_at: DateTime<Utc>,
    ) -> impl Future<Output = Result<Proposal, AppError>> + Send;

    fn reject_batch(
        &self,
        batch_id: Uuid,
        decided_at: DateTime<Utc>,
    ) -> impl Future<Output = Result<Vec<Proposal>, AppError>> + Send;

    fn approve_batch_with<F>(
        &self,
        batch_id: Uuid,
        decided_at: DateTime<Utc>,
        build_events: F,
    ) -> impl Future<Output = Result<ApprovedProposalBatch, AppError>> + Send
    where
        F: FnOnce(&[StoredEvent], &[Proposal]) -> Result<Vec<StoredEvent>, AppError> + Send;

    fn pending_reconciliation_batches(
        &self,
        fingerprints: &[String],
    ) -> impl Future<Output = Result<BTreeMap<String, Uuid>, AppError>> + Send {
        async move {
            let mut found = BTreeMap::new();
            if fingerprints.is_empty() {
                return Ok(found);
            }
            let mut before = None;
            loop {
                let page = self
                    .list_proposal_batches(
                        Some(ProposalStatus::Pending),
                        MAX_PROPOSAL_BATCH_PAGE,
                        before,
                    )
                    .await?;
                for proposal in page.batches.iter().flat_map(|batch| batch.items.iter()) {
                    if let Some(fingerprint) = &proposal.reconciliation_fingerprint {
                        if proposal.status == ProposalStatus::Pending
                            && fingerprints.contains(fingerprint)
                        {
                            found
                                .entry(fingerprint.clone())
                                .or_insert(proposal.batch_id);
                        }
                    }
                }
                match page.next_cursor {
                    Some(cursor) if before != Some(cursor) => before = Some(cursor),
                    _ => return Ok(found),
                }
            }
        }
    }
}

pub(crate) fn invalid_draft(reason: impl Into<String>) -> DraftRejection {
    DraftRejection::Rule(LedgerError::InvalidEvent {
        seq: 0,
        reason: reason.into(),
    })
}

fn clip_chars(text: &str, max_chars: usize) -> String {
    text.chars().take(max_chars).collect()
}

pub(crate) fn sanitize_text(text: &str, max_chars: usize) -> Option<String> {
    let cleaned: String = text
        .chars()
        .filter_map(|character| match character {
            '\t' | '\n' | '\r' => Some(' '),
            control if control.is_control() => None,
            kept => Some(kept),
        })
        .collect();
    let trimmed = cleaned.trim();
    (!trimmed.is_empty()).then(|| clip_chars(trimmed, max_chars))
}

pub(crate) fn sanitize_rationale(rationale: &str) -> Result<String, AppError> {
    let cleaned: String = rationale
        .chars()
        .filter(|character| *character == '\n' || !character.is_control())
        .collect();
    let trimmed = cleaned.trim();
    if trimmed.is_empty() {
        return Err(AppError::InvalidQuery(
            "alasan usulan wajib diisi".to_string(),
        ));
    }
    Ok(clip_chars(trimmed, MAX_RATIONALE_CHARS))
}

pub(crate) fn stored_timestamp(timestamp: DateTime<Utc>) -> DateTime<Utc> {
    timestamp.trunc_subsecs(STORED_TIMESTAMP_SUBSECOND_DIGITS)
}

pub(crate) fn draft_event(draft: &ProposalDraft, seq: u64, recorded_at: DateTime<Utc>) -> Event {
    Event {
        seq,
        event_type: draft.event_type,
        asset: draft.asset.clone(),
        quantity: draft.quantity,
        price_usd: draft.price_usd,
        amount_usd: draft.amount_usd,
        fee_usd: draft.fee_usd,
        note: draft.note.clone(),
        reverses_seq: draft.reverses_seq,
        event_id: Some(Uuid::new_v4()),
        occurred_at: Some(stored_timestamp(draft.occurred_at)),
        recorded_at: Some(stored_timestamp(recorded_at)),
        source: Some(draft.source.as_code().to_string()),
        to_asset: draft.to_asset.clone(),
        to_quantity: draft.to_quantity,
    }
}

fn normalized_symbol(symbol: Option<String>) -> Result<Option<String>, DraftRejection> {
    let symbol = symbol
        .map(|symbol| symbol.trim().to_string())
        .filter(|symbol| !symbol.is_empty());
    if let Some(symbol) = &symbol {
        validate_asset_symbol(symbol).map_err(|error| invalid_draft(error.to_string()))?;
    }
    Ok(symbol)
}

pub fn normalize_draft(
    mut input: DraftInput,
    source: ProposalSource,
) -> Result<(ProposalDraft, Vec<ProposalWarning>), DraftRejection> {
    let mut warnings = std::mem::take(&mut input.warnings);
    let asset = normalized_symbol(input.asset.take())?;
    let to_asset = normalized_symbol(input.to_asset.take())?;
    if let Some(note) = &input.note {
        if note.chars().count() > MAX_PROPOSAL_NOTE_CHARS {
            return Err(invalid_draft(format!(
                "note maksimal {MAX_PROPOSAL_NOTE_CHARS} karakter"
            )));
        }
    }
    let amount_usd = if input.event_type == EventType::Swap {
        input.amount_usd.unwrap_or(Decimal::ZERO)
    } else if input.event_type.changes_position() {
        let (Some(quantity), Some(price)) = (input.quantity, input.price_usd) else {
            return Err(invalid_draft(format!(
                "{:?} wajib punya quantity dan price_usd",
                input.event_type
            )));
        };
        let computed = trade_amount(quantity, price)
            .ok_or_else(|| invalid_draft("quantity × price_usd melampaui batas desimal"))?;
        if let Some(given) = input.amount_usd.filter(|given| *given != computed) {
            warnings.push(ProposalWarning::amount_recomputed(given, computed));
        }
        computed
    } else {
        input.amount_usd.ok_or_else(|| {
            invalid_draft(format!("{:?} wajib punya amount_usd", input.event_type))
        })?
    };
    let draft = ProposalDraft {
        event_type: input.event_type,
        asset,
        quantity: input.quantity,
        price_usd: input.price_usd,
        amount_usd,
        fee_usd: input.fee_usd.unwrap_or(Decimal::ZERO),
        note: input
            .note
            .as_deref()
            .and_then(|note| sanitize_text(note, MAX_PROPOSAL_NOTE_CHARS)),
        reverses_seq: input.reverses_seq,
        occurred_at: stored_timestamp(input.occurred_at),
        source,
        to_asset,
        to_quantity: input.to_quantity,
    };
    if draft.event_type == EventType::Swap {
        validate_swap_event(&draft_event(&draft, 0, draft.occurred_at))?;
    }
    validate_draft_fields(&draft_event(&draft, 1, draft.occurred_at))?;
    warnings.sort_by_key(|warning| {
        !matches!(
            warning.code,
            ProposalWarningCode::AmountRecomputed | ProposalWarningCode::FeeInAsset
        )
    });
    warnings.truncate(MAX_PROPOSAL_WARNINGS);
    Ok((draft, warnings))
}

fn batch_ord(position: usize) -> Result<u32, AppError> {
    u32::try_from(position)
        .map_err(|_| AppError::InvalidQuery("batch usulan terlalu besar".to_string()))
}

pub async fn create_proposals(
    store: &impl ProposalStore,
    clock: &impl Clock,
    source: ProposalSource,
    rationale: &str,
    inputs: Vec<DraftInput>,
) -> Result<CreatedProposalBatch, AppError> {
    let tagged = inputs.into_iter().map(|input| (input, None)).collect();
    create_proposal_batch(store, clock, source, rationale, tagged).await
}

pub(crate) async fn create_proposal_batch(
    store: &impl ProposalStore,
    clock: &impl Clock,
    source: ProposalSource,
    rationale: &str,
    inputs: Vec<(DraftInput, Option<String>)>,
) -> Result<CreatedProposalBatch, AppError> {
    let rationale = sanitize_rationale(rationale)?;
    if inputs.is_empty() || inputs.len() > MAX_PROPOSAL_BATCH_DRAFTS {
        return Err(AppError::InvalidQuery(format!(
            "batch usulan harus 1-{MAX_PROPOSAL_BATCH_DRAFTS} draft"
        )));
    }
    let now = stored_timestamp(clock.now());
    let batch_id = Uuid::new_v4();
    let mut proposals = Vec::with_capacity(inputs.len());
    for (position, (input, reconciliation_fingerprint)) in inputs.into_iter().enumerate() {
        let ord = batch_ord(position)?;
        let (draft, warnings) =
            normalize_draft(input, source).map_err(|rejection| AppError::ProposalRejected {
                batch_ord: ord,
                rejection,
            })?;
        proposals.push(Proposal {
            id: Uuid::new_v4(),
            batch_id,
            batch_ord: ord,
            created_at: now,
            updated_at: now,
            decided_at: None,
            source,
            draft,
            rationale: rationale.clone(),
            warnings,
            status: ProposalStatus::Pending,
            resulting_seq: None,
            reconciliation_fingerprint,
        });
    }
    store.insert_proposals(&proposals).await?;
    Ok(CreatedProposalBatch {
        batch_id,
        proposals,
    })
}

pub async fn update_proposal_draft(
    store: &impl ProposalStore,
    clock: &impl Clock,
    id: Uuid,
    input: DraftInput,
) -> Result<Proposal, AppError> {
    let existing = store
        .load_proposal(id)
        .await?
        .ok_or(AppError::ProposalNotFound { id })?;
    if existing.status != ProposalStatus::Pending {
        return Err(AppError::ProposalConflict { id });
    }
    let (draft, warnings) = normalize_draft(input, existing.source).map_err(|rejection| {
        AppError::ProposalRejected {
            batch_ord: existing.batch_ord,
            rejection,
        }
    })?;
    store
        .update_pending_draft(id, &draft, &warnings, stored_timestamp(clock.now()))
        .await
}

pub async fn count_pending_batches(store: &impl ProposalStore) -> Result<u32, AppError> {
    store.count_pending_batches().await
}

pub async fn list_proposal_batches(
    store: &impl ProposalStore,
    status: Option<ProposalStatus>,
    limit: u32,
    before: Option<ProposalBatchCursor>,
) -> Result<ProposalBatchPage, AppError> {
    if limit == 0 || limit > MAX_PROPOSAL_BATCH_PAGE {
        return Err(AppError::InvalidQuery(format!(
            "batas halaman usulan harus 1-{MAX_PROPOSAL_BATCH_PAGE}"
        )));
    }
    store.list_proposal_batches(status, limit, before).await
}

pub fn page_proposal_batches(
    proposals: Vec<Proposal>,
    status: Option<ProposalStatus>,
    limit: u32,
    before: Option<ProposalBatchCursor>,
) -> ProposalBatchPage {
    let mut grouped: Vec<Vec<Proposal>> = Vec::new();
    for proposal in proposals {
        if status.is_some_and(|wanted| wanted != proposal.status) {
            continue;
        }
        match grouped.iter_mut().find(|items| {
            items
                .first()
                .is_some_and(|first| first.batch_id == proposal.batch_id)
        }) {
            Some(items) => items.push(proposal),
            None => grouped.push(vec![proposal]),
        }
    }
    let mut batches: Vec<ProposalBatch> = grouped
        .into_iter()
        .filter_map(|mut items| {
            items.sort_by_key(|item| item.batch_ord);
            ProposalBatch::from_items(items)
        })
        .filter(|batch| {
            before.is_none_or(|cursor| {
                let key = batch.cursor(status);
                (key.sort_at, key.batch_id) < (cursor.sort_at, cursor.batch_id)
            })
        })
        .collect();
    batches.sort_by(|left, right| {
        let left_key = left.cursor(status);
        let right_key = right.cursor(status);
        (right_key.sort_at, right_key.batch_id).cmp(&(left_key.sort_at, left_key.batch_id))
    });
    let limit = usize::try_from(limit).unwrap_or(usize::MAX);
    let next_cursor = (batches.len() > limit)
        .then(|| {
            batches
                .get(limit.saturating_sub(1))
                .map(|batch| batch.cursor(status))
        })
        .flatten();
    batches.truncate(limit);
    ProposalBatchPage {
        batches,
        next_cursor,
    }
}

pub async fn reject_proposal_batch(
    store: &impl ProposalStore,
    clock: &impl Clock,
    batch_id: Uuid,
) -> Result<Vec<Proposal>, AppError> {
    store
        .reject_batch(batch_id, stored_timestamp(clock.now()))
        .await
}

fn decimal_delta(after: Decimal, before: Decimal) -> Result<Decimal, AppError> {
    after.checked_sub(before).ok_or_else(|| {
        AppError::InvalidQuery("selisih pratinjau melampaui batas desimal".to_string())
    })
}

pub fn summary_delta(
    before: &LedgerSummary,
    after: &LedgerSummary,
) -> Result<SummaryDelta, AppError> {
    let mut assets: Vec<&str> = before
        .positions
        .iter()
        .chain(&after.positions)
        .map(|position| position.asset.as_str())
        .collect();
    assets.sort_unstable();
    assets.dedup();
    let find = |positions: &[PositionView], asset: &str| {
        positions
            .iter()
            .find(|position| position.asset == asset)
            .map_or((Decimal::ZERO, Decimal::ZERO), |position| {
                (position.quantity, position.cost)
            })
    };
    let mut positions = Vec::new();
    for asset in assets {
        let (quantity_before, cost_before) = find(&before.positions, asset);
        let (quantity_after, cost_after) = find(&after.positions, asset);
        let quantity = decimal_delta(quantity_after, quantity_before)?;
        let cost = decimal_delta(cost_after, cost_before)?;
        if !quantity.is_zero() || !cost.is_zero() {
            positions.push(PositionDelta {
                asset: asset.to_string(),
                quantity,
                cost,
            });
        }
    }
    positions.sort_by_key(|position| position.quantity >= Decimal::ZERO);
    Ok(SummaryDelta {
        cash: decimal_delta(after.cash, before.cash)?,
        capital: decimal_delta(after.capital, before.capital)?,
        realized_pnl: decimal_delta(after.realized_pnl, before.realized_pnl)?,
        positions,
    })
}

pub async fn preview_proposal_batch(
    ledger: &impl LedgerStore,
    proposals: &impl ProposalStore,
    clock: &impl Clock,
    batch_id: Uuid,
) -> Result<ProposalBatchPreview, AppError> {
    let batch = proposals.load_batch(batch_id).await?;
    ensure_pending_batch(&batch, batch_id)?;
    let stored_events = ledger.load_all().await?;
    let state_before = verify_chain(&stored_events)?;
    let mut events = ledger_events(&stored_events);
    let mut state_after = state_before.clone();
    let mut item_errors = Vec::new();
    let recorded_at = clock.now();
    for proposal in &batch {
        let event = draft_event(&proposal.draft, sequence_number(events.len()), recorded_at);
        let mut candidate = events.clone();
        candidate.push(event.clone());
        let admitted = validate_draft_fields(&event).and_then(|()| replay(&candidate));
        match admitted {
            Ok(state) => {
                events = candidate;
                state_after = state;
            }
            Err(error) => item_errors.push(ProposalItemError {
                batch_ord: proposal.batch_ord,
                proposal_id: proposal.id,
                reason: error.into(),
            }),
        }
    }
    let valid = item_errors.is_empty();
    let before = summarize(
        &state_before,
        event_count(stored_events.len()),
        chain_head(&stored_events),
    );
    let (after, delta) = if valid {
        let after = summarize(&state_after, event_count(events.len()), None);
        let delta = summary_delta(&before, &after)?;
        (Some(after), Some(delta))
    } else {
        (None, None)
    };
    Ok(ProposalBatchPreview {
        batch_id,
        valid,
        before,
        after,
        delta,
        item_errors,
    })
}

fn build_batch_events(
    stored_events: &[StoredEvent],
    proposals: &[Proposal],
    recorded_at: DateTime<Utc>,
    salt_source: &impl SaltSource,
) -> Result<Vec<StoredEvent>, AppError> {
    verify_chain(stored_events)?;
    let mut events = ledger_events(stored_events);
    let mut previous_chain_hash = stored_events
        .last()
        .map_or(GENESIS_HASH, |previous| previous.chain_hash);
    let mut appended = Vec::with_capacity(proposals.len());
    for proposal in proposals {
        let rejected = |rejection: DraftRejection| AppError::ProposalRejected {
            batch_ord: proposal.batch_ord,
            rejection,
        };
        let event = draft_event(&proposal.draft, sequence_number(events.len()), recorded_at);
        validate_draft_fields(&event).map_err(|error| rejected(error.into()))?;
        events.push(event.clone());
        replay(&events).map_err(|error| rejected(error.into()))?;
        let payload = canonical_payload_for_version(&event, CURRENT_HASH_VERSION)
            .map_err(|error| rejected(error.into()))?;
        let salt = salt_source.next_salt()?;
        let event_leaf_hash = leaf_hash(&salt, &payload);
        let event_chain_hash = chain_hash(&previous_chain_hash, &event_leaf_hash);
        previous_chain_hash = event_chain_hash;
        appended.push(StoredEvent {
            event,
            salt,
            leaf_hash: event_leaf_hash,
            chain_hash: event_chain_hash,
            hash_version: CURRENT_HASH_VERSION,
        });
    }
    Ok(appended)
}

pub async fn approve_proposal_batch(
    store: &impl ProposalStore,
    clock: &impl Clock,
    salt_source: &impl SaltSource,
    batch_id: Uuid,
) -> Result<ApprovedProposalBatch, AppError> {
    let decided_at = stored_timestamp(clock.now());
    store
        .approve_batch_with(batch_id, decided_at, move |stored_events, proposals| {
            build_batch_events(stored_events, proposals, decided_at, salt_source)
        })
        .await
}

pub(crate) fn approve_in_place(
    batch: &mut [Proposal],
    events: &[StoredEvent],
    decided_at: DateTime<Utc>,
) -> Result<(), AppError> {
    if events.len() != batch.len() {
        return Err(AppError::Store(
            "jumlah event batch tidak sama dengan jumlah usulan".to_string(),
        ));
    }
    for (proposal, stored_event) in batch.iter_mut().zip(events) {
        proposal.status = ProposalStatus::Approved;
        proposal.resulting_seq = Some(stored_event.event.seq);
        proposal.decided_at = Some(decided_at);
        proposal.updated_at = decided_at;
    }
    Ok(())
}

pub(crate) fn ensure_pending_batch(batch: &[Proposal], batch_id: Uuid) -> Result<(), AppError> {
    if batch.is_empty() {
        return Err(AppError::ProposalNotFound { id: batch_id });
    }
    if batch
        .iter()
        .any(|proposal| proposal.status != ProposalStatus::Pending)
    {
        return Err(AppError::ProposalConflict { id: batch_id });
    }
    Ok(())
}
