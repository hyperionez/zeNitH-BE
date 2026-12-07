use std::str::FromStr;

use chrono::{DateTime, TimeZone, Utc};
use ledger_app::{
    ledger_summary, preview_event, preview_reversal, record_event, reverse_event, AppError,
    DraftRejection, EventDraft, InMemoryLedgerStore, LedgerStore, LedgerSummary, OsSaltSource,
    PositionView, StoredEvent, SystemClock, MANUAL_SOURCE,
};
use ledger_core::{Event, EventType, LedgerError};
use ledger_hash::{canonical_payload, chain_hash, leaf_hash, GENESIS_HASH};
use rust_decimal::Decimal;

fn decimal(text: &str) -> Decimal {
    Decimal::from_str(text).unwrap_or_else(|error| panic!("desimal {text} tidak sah: {error}"))
}

fn occurred_at() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 4, 5, 6, 7, 8)
        .single()
        .unwrap_or_else(|| panic!("waktu dasar tidak sah"))
}

fn cash_draft(event_type: EventType, amount_usd: &str, note: Option<&str>) -> EventDraft {
    EventDraft {
        event_type,
        asset: None,
        quantity: None,
        price_usd: None,
        amount_usd: decimal(amount_usd),
        fee_usd: Decimal::ZERO,
        note: note.map(str::to_string),
        reverses_seq: None,
        occurred_at: occurred_at(),
        source: MANUAL_SOURCE.to_string(),
        to_asset: None,
        to_quantity: None,
    }
}

fn buy_draft(asset: &str, quantity: &str, price_usd: &str, fee_usd: &str) -> EventDraft {
    EventDraft {
        asset: Some(asset.to_string()),
        quantity: Some(decimal(quantity)),
        price_usd: Some(decimal(price_usd)),
        amount_usd: decimal(quantity) * decimal(price_usd),
        fee_usd: decimal(fee_usd),
        ..cash_draft(EventType::Buy, "0", None)
    }
}

fn reversal_draft(target_seq: u64, note: &str) -> EventDraft {
    EventDraft {
        reverses_seq: Some(target_seq),
        amount_usd: Decimal::ZERO,
        ..cash_draft(EventType::Reversal, "0", Some(note))
    }
}

async fn record(store: &InMemoryLedgerStore, draft: EventDraft) -> StoredEvent {
    record_event(store, &SystemClock, &OsSaltSource, draft)
        .await
        .unwrap_or_else(|error| panic!("record gagal: {error}"))
}

async fn snapshot(store: &InMemoryLedgerStore) -> Vec<StoredEvent> {
    store
        .load_all()
        .await
        .unwrap_or_else(|error| panic!("load gagal: {error}"))
}

async fn summary(store: &InMemoryLedgerStore) -> LedgerSummary {
    ledger_summary(store)
        .await
        .unwrap_or_else(|error| panic!("summary gagal: {error}"))
}

async fn seeded_store() -> InMemoryLedgerStore {
    let store = InMemoryLedgerStore::default();
    record(&store, cash_draft(EventType::Deposit, "1000", None)).await;
    record(&store, buy_draft("ABC", "2", "150", "1")).await;
    record(&store, cash_draft(EventType::Deposit, "10", None)).await;
    record(&store, reversal_draft(3, "salah input")).await;
    store
}

fn rejection_cases() -> Vec<(&'static str, EventDraft, LedgerError)> {
    let invalid = |reason: &str| LedgerError::InvalidEvent {
        seq: 5,
        reason: reason.to_string(),
    };
    vec![
        (
            "kas minus",
            cash_draft(EventType::Withdraw, "5000", None),
            LedgerError::NegativeCash {
                seq: 5,
                cash: decimal("-4301"),
            },
        ),
        (
            "sasaran tidak ada",
            reversal_draft(99, "salah input"),
            LedgerError::TargetNotFound {
                seq: 5,
                reverses_seq: 99,
            },
        ),
        (
            "reversal di-reverse",
            reversal_draft(4, "salah input"),
            LedgerError::CannotReverseReversal { seq: 5 },
        ),
        (
            "sudah di-reverse",
            reversal_draft(3, "salah input"),
            LedgerError::AlreadyReversed {
                seq: 5,
                reverses_seq: 3,
            },
        ),
        (
            "loss tanpa note",
            cash_draft(EventType::Loss, "1", None),
            invalid("Loss wajib punya note"),
        ),
        (
            "reversal dengan note kosong",
            reversal_draft(2, "   "),
            invalid("Reversal wajib punya note"),
        ),
        (
            "reversal yang membuat event lama gagal",
            reversal_draft(1, "salah input"),
            LedgerError::NegativeCash {
                seq: 2,
                cash: decimal("-301"),
            },
        ),
    ]
}

#[tokio::test]
async fn draft_rule_violations_are_rejected_by_record_and_preview() {
    let store = seeded_store().await;
    let stored_before = snapshot(&store).await;

    for (label, draft, expected) in rejection_cases() {
        let previewed = preview_event(&store, &SystemClock, draft.clone()).await;
        let recorded = record_event(&store, &SystemClock, &OsSaltSource, draft).await;

        assert!(
            matches!(&previewed, Err(AppError::Rejected(DraftRejection::Rule(error))) if *error == expected),
            "{label}: {previewed:?}"
        );
        assert!(
            matches!(&recorded, Err(AppError::Rejected(DraftRejection::Rule(error))) if *error == expected),
            "{label}: {recorded:?}"
        );
        assert_eq!(snapshot(&store).await, stored_before, "{label}");
    }
}

#[tokio::test]
async fn reversal_rule_violations_are_rejected_by_reverse_and_preview_reversal() {
    let store = seeded_store().await;
    let stored_before = snapshot(&store).await;
    let cases = [
        (
            99,
            "salah input",
            LedgerError::TargetNotFound {
                seq: 5,
                reverses_seq: 99,
            },
        ),
        (
            4,
            "salah input",
            LedgerError::CannotReverseReversal { seq: 5 },
        ),
        (
            3,
            "salah input",
            LedgerError::AlreadyReversed {
                seq: 5,
                reverses_seq: 3,
            },
        ),
        (
            2,
            "",
            LedgerError::InvalidEvent {
                seq: 5,
                reason: "Reversal wajib punya note".to_string(),
            },
        ),
    ];

    for (target_seq, note, expected) in cases {
        let previewed = preview_reversal(&store, &SystemClock, target_seq, note.to_string()).await;
        let reversed = reverse_event(
            &store,
            &SystemClock,
            &OsSaltSource,
            target_seq,
            note.to_string(),
            occurred_at(),
            MANUAL_SOURCE.to_string(),
        )
        .await;

        assert!(
            matches!(&previewed, Err(AppError::Rejected(DraftRejection::Rule(error))) if *error == expected),
            "#{target_seq}: {previewed:?}"
        );
        assert!(
            matches!(&reversed, Err(AppError::Rejected(DraftRejection::Rule(error))) if *error == expected),
            "#{target_seq}: {reversed:?}"
        );
        assert_eq!(snapshot(&store).await, stored_before, "#{target_seq}");
    }
}

#[tokio::test]
async fn stored_history_that_breaks_a_rule_is_a_ledger_error_not_a_rejection() {
    let store = InMemoryLedgerStore::default();
    let withdraw = Event {
        seq: 1,
        event_type: EventType::Withdraw,
        asset: None,
        quantity: None,
        price_usd: None,
        amount_usd: decimal("5"),
        fee_usd: Decimal::ZERO,
        note: None,
        reverses_seq: None,
        event_id: Some(uuid::Uuid::from_u128(7)),
        occurred_at: Some(occurred_at()),
        recorded_at: Some(occurred_at()),
        source: Some(MANUAL_SOURCE.to_string()),
        to_asset: None,
        to_quantity: None,
    };
    let salt = [3; 32];
    let payload =
        canonical_payload(&withdraw).unwrap_or_else(|error| panic!("payload gagal: {error}"));
    let leaf = leaf_hash(&salt, &payload);
    let sealed = StoredEvent {
        event: withdraw,
        salt,
        leaf_hash: leaf,
        chain_hash: chain_hash(&GENESIS_HASH, &leaf),
        hash_version: 1,
    };
    store
        .append_with(move |_| Ok(sealed))
        .await
        .unwrap_or_else(|error| panic!("seed gagal: {error}"));
    let deposit = cash_draft(EventType::Deposit, "100", None);

    let previewed = preview_event(&store, &SystemClock, deposit.clone()).await;
    let recorded = record_event(&store, &SystemClock, &OsSaltSource, deposit).await;

    for result in [previewed.map(|_| ()), recorded.map(|_| ())] {
        assert!(
            matches!(
                result,
                Err(AppError::Ledger(LedgerError::NegativeCash { seq: 1, .. }))
            ),
            "{result:?}"
        );
    }
    assert_eq!(snapshot(&store).await.len(), 1);
}

#[tokio::test]
async fn preview_refuses_a_tampered_history() {
    let store = InMemoryLedgerStore::default();
    let mut deposit = record(
        &InMemoryLedgerStore::default(),
        cash_draft(EventType::Deposit, "100", None),
    )
    .await;
    deposit.event.note = Some("diubah diam-diam".to_string());
    store
        .append_with(move |_| Ok(deposit))
        .await
        .unwrap_or_else(|error| panic!("seed gagal: {error}"));

    let previewed = preview_event(
        &store,
        &SystemClock,
        cash_draft(EventType::Deposit, "1", None),
    )
    .await;
    let reversal = preview_reversal(&store, &SystemClock, 1, "salah input".to_string()).await;

    assert!(
        matches!(previewed, Err(AppError::Tampered { seq: 1, .. })),
        "{previewed:?}"
    );
    assert!(
        matches!(reversal, Err(AppError::Tampered { seq: 1, .. })),
        "{reversal:?}"
    );
}

#[tokio::test]
async fn preview_shows_before_and_after_and_matches_the_recorded_summary() {
    let store = InMemoryLedgerStore::default();
    record(&store, cash_draft(EventType::Deposit, "120", None)).await;
    record(&store, buy_draft("ETH", "0.15", "300", "0")).await;
    let stored_before = snapshot(&store).await;
    let summary_before = summary(&store).await;
    let buy = buy_draft("ETH", "0.05", "300", "0.15");

    let preview = preview_event(&store, &SystemClock, buy.clone())
        .await
        .unwrap_or_else(|error| panic!("preview gagal: {error}"));

    assert_eq!(snapshot(&store).await, stored_before);
    assert_eq!(preview.before, summary_before);
    assert_eq!(preview.before.cash, decimal("75"));
    assert_eq!(preview.after.cash, decimal("59.85"));
    assert_eq!(
        preview.after.positions,
        vec![PositionView {
            asset: "ETH".to_string(),
            quantity: decimal("0.20"),
            cost: decimal("60"),
            average_cost: Some(decimal("300")),
        }]
    );
    assert_eq!(preview.after.event_count, 3);
    assert_eq!(preview.after.head, None);

    let stored = record(&store, buy).await;
    let summary_after = summary(&store).await;
    assert_eq!(
        summary_after.head,
        Some((stored.event.seq, stored.chain_hash))
    );
    assert_eq!(
        preview.after,
        LedgerSummary {
            head: None,
            ..summary_after
        }
    );
}

#[tokio::test]
async fn preview_reversal_shows_the_state_without_the_target() {
    let store = InMemoryLedgerStore::default();
    record(&store, cash_draft(EventType::Deposit, "1000", None)).await;
    let summary_before_buy = summary(&store).await;
    record(&store, buy_draft("ABC", "2", "150", "1")).await;
    let stored_before = snapshot(&store).await;

    let preview = preview_reversal(&store, &SystemClock, 2, "salah input".to_string())
        .await
        .unwrap_or_else(|error| panic!("preview gagal: {error}"));

    assert_eq!(snapshot(&store).await, stored_before);
    assert_eq!(preview.after.cash, summary_before_buy.cash);
    assert_eq!(preview.after.capital, summary_before_buy.capital);
    assert_eq!(preview.after.realized_pnl, summary_before_buy.realized_pnl);
    assert!(preview.after.positions.is_empty());
    assert_eq!(preview.after.event_count, 3);
}
