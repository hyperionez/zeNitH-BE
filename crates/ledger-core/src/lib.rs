//! ledger-core: inti pembukuan portofolio.
//!
//! Isinya satu fungsi murni, `replay(events) -> LedgerState`: riwayat event diputar ulang
//! dari nol untuk menghasilkan saldo kas, modal, realized PnL, dan posisi per aset.
//! Tanpa I/O dan tanpa jam, jadi input yang sama selalu memberi hasil yang sama.
//! Hasilnya harus identik dengan oracle Python (dicek oleh `tests/fixture.rs`).

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};
use thiserror::Error;
use uuid::Uuid;

mod apply;
mod rounding;
mod validate;

use apply::apply_event;
use validate::validate_event;

/// Nilai USD disimpan dengan 8 desimal (kolom `NUMERIC(28,8)`).
pub const USD_DECIMAL_PLACES: u32 = 8;
/// Kuantitas aset disimpan dengan 18 desimal (kolom `NUMERIC(28,18)`).
pub const QUANTITY_DECIMAL_PLACES: u32 = 18;

/// Alasan riwayat ditolak. Setiap varian membawa `seq` event yang bermasalah.
#[derive(Error, Debug, PartialEq, Eq)]
pub enum LedgerError {
    #[error(
        "seq harus berurutan dari 1 tanpa lubang: diharapkan #{expected_seq}, ditemukan #{seq}"
    )]
    SequenceGap { expected_seq: u64, seq: u64 },

    #[error("#{seq}: kas jadi minus ({cash})")]
    NegativeCash { seq: u64, cash: Decimal },

    #[error("#{seq}: jual {sell_quantity} {asset}, hanya {held_quantity} dipegang")]
    InsufficientQuantity {
        seq: u64,
        asset: String,
        sell_quantity: Decimal,
        held_quantity: Decimal,
    },

    #[error("#{seq}: sasaran #{reverses_seq} tidak ada sebelum event ini")]
    TargetNotFound { seq: u64, reverses_seq: u64 },

    #[error("#{seq}: REVERSAL tidak bisa di-reverse")]
    CannotReverseReversal { seq: u64 },

    #[error("#{seq}: #{reverses_seq} sudah pernah di-reverse")]
    AlreadyReversed { seq: u64, reverses_seq: u64 },

    #[error("#{seq}: {reason}")]
    InvalidEvent { seq: u64, reason: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum EventType {
    Buy,
    Sell,
    Deposit,
    Withdraw,
    Loss,
    Profit,
    Reversal,
}

/// Satu baris riwayat. Nama field mengikuti kontrak JSON di `spec/`.
/// Empat field terakhir hanya identitas: ikut di-hash, tapi tidak memengaruhi replay.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Event {
    pub seq: u64,
    #[serde(rename = "type")]
    pub event_type: EventType,
    pub asset: Option<String>,
    pub quantity: Option<Decimal>,
    pub price_usd: Option<Decimal>,
    pub amount_usd: Decimal,
    pub fee_usd: Decimal,
    pub note: Option<String>,
    pub reverses_seq: Option<u64>,
    #[serde(default)]
    pub event_id: Option<Uuid>,
    #[serde(default)]
    pub occurred_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub recorded_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub source: Option<String>,
}

/// Posisi satu aset. Menyimpan total cost, bukan harga rata-rata, karena cost / quantity
/// bisa berupa desimal tak berujung yang dipotong berbeda oleh tiap bahasa.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Position {
    pub quantity: Decimal,
    pub cost: Decimal,
}

/// Hasil replay. Selalu berlaku: cash + total cost posisi = capital + realized_pnl.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct LedgerState {
    pub cash: Decimal,
    pub capital: Decimal,
    pub realized_pnl: Decimal,
    pub positions: BTreeMap<String, Position>,
}

/// Putar ulang seluruh riwayat menjadi saldo.
///
/// Dua putaran: pertama cek urutan seq dan bentuk tiap event, lalu hitung saldo.
/// Event yang di-REVERSAL dilewati, seolah tidak pernah terjadi.
pub fn replay(events: &[Event]) -> Result<LedgerState, LedgerError> {
    for (index, event) in events.iter().enumerate() {
        let expected_seq = index as u64 + 1;
        if event.seq != expected_seq {
            return Err(LedgerError::SequenceGap {
                expected_seq,
                seq: event.seq,
            });
        }
        validate_event(event, &events[..index])?;
    }

    let reversed_seqs: HashSet<u64> = events
        .iter()
        .filter_map(|event| event.reverses_seq)
        .collect();
    let mut state = LedgerState::default();
    for event in events {
        if event.event_type != EventType::Reversal && !reversed_seqs.contains(&event.seq) {
            apply_event(&mut state, event)?;
        }
    }
    Ok(state)
}
