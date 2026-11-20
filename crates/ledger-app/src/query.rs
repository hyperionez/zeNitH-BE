use chrono::{DateTime, Utc};
use ledger_core::{EventType, Position};
use ledger_hash::Hash;
use rust_decimal::Decimal;

use crate::{AppError, StoredEvent};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventView {
    pub stored_event: StoredEvent,
    pub reversed_by: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct EventFilter {
    pub event_types: Vec<EventType>,
    pub asset: Option<String>,
    pub occurred_from: Option<DateTime<Utc>>,
    pub occurred_to: Option<DateTime<Utc>>,
    pub note_contains: Option<String>,
}

pub const MAX_FILTER_TEXT_BYTES: usize = 256;

impl EventFilter {
    pub fn validate(&self) -> Result<(), AppError> {
        for (field_name, text) in [
            ("asset", &self.asset),
            ("note_contains", &self.note_contains),
        ] {
            if text
                .as_deref()
                .is_some_and(|text| text.len() > MAX_FILTER_TEXT_BYTES)
            {
                return Err(AppError::InvalidQuery(format!(
                    "filter {field_name} melebihi {MAX_FILTER_TEXT_BYTES} byte"
                )));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PageSize {
    Ten,
    TwentyFive,
    Fifty,
    OneHundred,
}

impl PageSize {
    pub fn rows(self) -> u32 {
        match self {
            Self::Ten => 10,
            Self::TwentyFive => 25,
            Self::Fifty => 50,
            Self::OneHundred => 100,
        }
    }
}

impl TryFrom<u32> for PageSize {
    type Error = AppError;

    fn try_from(rows: u32) -> Result<Self, AppError> {
        match rows {
            10 => Ok(Self::Ten),
            25 => Ok(Self::TwentyFive),
            50 => Ok(Self::Fifty),
            100 => Ok(Self::OneHundred),
            unsupported => Err(AppError::InvalidQuery(format!(
                "ukuran halaman {unsupported} tidak didukung, pilih 10, 25, 50, atau 100"
            ))),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PageRequest {
    pub page: u32,
    pub size: PageSize,
}

impl PageRequest {
    pub fn offset(self) -> Result<u64, AppError> {
        if self.page == 0 {
            return Err(AppError::InvalidQuery(
                "nomor halaman dimulai dari 1".to_string(),
            ));
        }
        Ok(u64::from(self.page - 1) * u64::from(self.size.rows()))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventPage {
    pub items: Vec<EventView>,
    pub total: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PositionView {
    pub asset: String,
    pub quantity: Decimal,
    pub cost: Decimal,
    pub average_cost: Option<Decimal>,
}

impl PositionView {
    pub fn from_position(asset: &str, position: &Position) -> Self {
        Self {
            asset: asset.to_string(),
            quantity: position.quantity,
            cost: position.cost,
            average_cost: position.cost.checked_div(position.quantity),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LedgerSummary {
    pub cash: Decimal,
    pub capital: Decimal,
    pub realized_pnl: Decimal,
    pub positions: Vec<PositionView>,
    pub event_count: u64,
    pub head: Option<(u64, Hash)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventPreview {
    pub before: LedgerSummary,
    pub after: LedgerSummary,
}
