use std::fmt::Display;
use std::str::FromStr;
use std::sync::atomic::{AtomicU8, Ordering};

use chrono::{DateTime, Duration, TimeZone, Utc};
use ledger_app::{
    create_proposals, current_state, import_csv, ledger_summary, normalize_draft, preview_event,
    record_event, reverse_event, verify_history, AppError, Clock, CsvPreset, DraftInput,
    DraftRejection, EventDraft, InMemoryLedgerStore, ProposalSource, SaltSource, MANUAL_SOURCE,
};
use ledger_core::{EventType, LedgerError};
use ledger_hash::Hash;
use rust_decimal::Decimal;

struct FixedClock(DateTime<Utc>);

impl Clock for FixedClock {
    fn now(&self) -> DateTime<Utc> {
        self.0
    }
}

#[derive(Default)]
struct CounterSalt(AtomicU8);

impl SaltSource for CounterSalt {
    fn next_salt(&self) -> Result<Hash, AppError> {
        Ok([self.0.fetch_add(1, Ordering::SeqCst).wrapping_add(1); 32])
    }
}

fn must<T, E: Display>(result: Result<T, E>) -> T {
    result.unwrap_or_else(|error| panic!("{error}"))
}

fn decimal(text: &str) -> Decimal {
    must(Decimal::from_str(text))
}

fn base_time() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 6, 1, 10, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("invalid timestamp"))
}

fn clock() -> FixedClock {
    FixedClock(base_time())
}

fn deposit_draft(amount: &str, hour: i64) -> EventDraft {
    EventDraft {
        event_type: EventType::Deposit,
        asset: None,
        quantity: None,
        price_usd: None,
        amount_usd: decimal(amount),
        fee_usd: Decimal::ZERO,
        note: None,
        reverses_seq: None,
        occurred_at: base_time() + Duration::hours(hour),
        source: MANUAL_SOURCE.to_string(),
        to_asset: None,
        to_quantity: None,
    }
}

fn buy_draft(asset: &str, quantity: &str, price: &str, hour: i64) -> EventDraft {
    let quantity = decimal(quantity);
    let price = decimal(price);
    EventDraft {
        event_type: EventType::Buy,
        asset: Some(asset.to_string()),
        quantity: Some(quantity),
        price_usd: Some(price),
        amount_usd: quantity * price,
        fee_usd: Decimal::ZERO,
        note: None,
        reverses_seq: None,
        occurred_at: base_time() + Duration::hours(hour),
        source: MANUAL_SOURCE.to_string(),
        to_asset: None,
        to_quantity: None,
    }
}

fn swap_draft(
    asset: Option<&str>,
    quantity: Option<&str>,
    to_asset: Option<&str>,
    to_quantity: Option<&str>,
    amount_usd: &str,
    fee_usd: &str,
    hour: i64,
) -> EventDraft {
    EventDraft {
        event_type: EventType::Swap,
        asset: asset.map(str::to_string),
        quantity: quantity.map(decimal),
        price_usd: None,
        amount_usd: decimal(amount_usd),
        fee_usd: decimal(fee_usd),
        note: Some("swap uji".to_string()),
        reverses_seq: None,
        occurred_at: base_time() + Duration::hours(hour),
        source: MANUAL_SOURCE.to_string(),
        to_asset: to_asset.map(str::to_string),
        to_quantity: to_quantity.map(decimal),
    }
}

fn swap_proposal_input() -> DraftInput {
    DraftInput {
        event_type: EventType::Swap,
        asset: Some("ETH".to_string()),
        quantity: Some(decimal("1")),
        price_usd: None,
        amount_usd: Some(decimal("1200")),
        fee_usd: Some(decimal("2.4")),
        note: Some("usulan swap uji".to_string()),
        reverses_seq: None,
        occurred_at: base_time() + Duration::hours(3),
        warnings: Vec::new(),
        to_asset: Some("BTC".to_string()),
        to_quantity: Some(decimal("0.02")),
    }
}

async fn seeded_store() -> (InMemoryLedgerStore, CounterSalt) {
    let store = InMemoryLedgerStore::default();
    let salt = CounterSalt::default();
    must(record_event(&store, &clock(), &salt, deposit_draft("5000", 0)).await);
    must(record_event(&store, &clock(), &salt, buy_draft("ETH", "2", "1000", 1)).await);
    (store, salt)
}

#[tokio::test]
async fn record_event_rejects_usdt_self_swap_and_unsafe_symbols() {
    let (store, salt) = seeded_store().await;

    for bad_symbol in [
        "USDT", "usdt", "Usdt", " USDT ", "USDT\n", "ETH", "eth", "Eth", " ETH ", "ETH\n", "",
        "   ", "\t", "BTC\x00", "BTC ", " BTC", "btc", "ㅤ",
    ] {
        let draft = swap_draft(
            Some("ETH"),
            Some("1"),
            Some(bad_symbol),
            Some("0.02"),
            "1200",
            "1",
            2,
        );
        assert!(
            record_event(&store, &clock(), &salt, draft).await.is_err(),
            "to_asset={bad_symbol:?}"
        );
    }

    for bad_asset in [
        "USDT", "usdt", "Usdt", " USDT ", "   ", "", "ETH\n", "ETH\x00",
    ] {
        let draft = swap_draft(
            Some(bad_asset),
            Some("1"),
            Some("BTC"),
            Some("0.02"),
            "1200",
            "1",
            2,
        );
        assert!(
            record_event(&store, &clock(), &salt, draft).await.is_err(),
            "asset={bad_asset:?}"
        );
    }

    assert!(matches!(
        record_event(
            &store,
            &clock(),
            &salt,
            swap_draft(
                Some("ETH"),
                Some("1"),
                Some("usdt"),
                Some("1200"),
                "1200",
                "1",
                2,
            ),
        )
        .await,
        Err(AppError::Rejected(DraftRejection::Rule(
            LedgerError::SwapCashAsset { .. }
        )))
    ));

    assert!(matches!(
        record_event(
            &store,
            &clock(),
            &salt,
            swap_draft(
                Some("ETH"),
                Some("1"),
                Some("eth"),
                Some("1"),
                "1200",
                "1",
                2,
            ),
        )
        .await,
        Err(AppError::Rejected(DraftRejection::Rule(
            LedgerError::SwapSameAsset { .. }
        )))
    ));

    for non_0007_target in ["btc", "\u{3164}", "BTC牛", "BBBBBBBBBBBBBBBBBBBBB"] {
        let draft = swap_draft(
            Some("ETH"),
            Some("1"),
            Some(non_0007_target),
            Some("0.02"),
            "1200",
            "1",
            2,
        );
        assert!(
            matches!(
                record_event(&store, &clock(), &salt, draft).await,
                Err(AppError::Rejected(DraftRejection::Rule(
                    LedgerError::InvalidEvent { .. }
                )))
            ),
            "to_asset={non_0007_target:?}"
        );
    }
}

#[tokio::test]
async fn admit_draft_rejects_non_0007_swap_asset_even_when_held_from_legacy_buy() {
    let store = InMemoryLedgerStore::default();
    let salt = CounterSalt::default();
    must(record_event(&store, &clock(), &salt, deposit_draft("10000", 0)).await);
    let legacy_bad_assets = [
        "eth",
        "\u{3164}",
        "\u{115F}",
        "\u{1160}",
        "\u{FFA0}",
        "ETH牛",
        "AAAAAAAAAAAAAAAAAAAAA",
    ];
    for (index, bad_asset) in legacy_bad_assets.iter().enumerate() {
        let hour = i64::try_from(index).unwrap_or(0) + 1;
        must(
            record_event(
                &store,
                &clock(),
                &salt,
                buy_draft(bad_asset, "1", "100", hour),
            )
            .await,
        );
    }

    for bad_asset in legacy_bad_assets {
        let draft = swap_draft(
            Some(bad_asset),
            Some("1"),
            Some("BTC"),
            Some("0.02"),
            "120",
            "1",
            20,
        );
        assert!(
            matches!(
                preview_event(&store, &clock(), draft.clone()).await,
                Err(AppError::Rejected(DraftRejection::Rule(
                    LedgerError::InvalidEvent { .. }
                )))
            ),
            "preview asset={bad_asset:?}"
        );
        assert!(
            matches!(
                record_event(&store, &clock(), &salt, draft).await,
                Err(AppError::Rejected(DraftRejection::Rule(
                    LedgerError::InvalidEvent { .. }
                )))
            ),
            "record asset={bad_asset:?}"
        );
    }
}

#[tokio::test]
async fn record_event_rejects_abusive_swap_numbers_and_decimal_max_overflow() {
    let (store, salt) = seeded_store().await;

    let bad_drafts = [
        swap_draft(
            Some("ETH"),
            Some("1"),
            Some("BTC"),
            Some("0.02"),
            "1200",
            "1200",
            2,
        ),
        swap_draft(
            Some("ETH"),
            Some("1"),
            Some("BTC"),
            Some("0.02"),
            "1200",
            "1200.00000001",
            2,
        ),
        swap_draft(
            Some("ETH"),
            Some("1"),
            Some("BTC"),
            Some("0.02"),
            "1200",
            "-0.01",
            2,
        ),
        swap_draft(
            Some("ETH"),
            Some("1"),
            Some("BTC"),
            Some("0.02"),
            "1200",
            "0.000000001",
            2,
        ),
        swap_draft(
            Some("ETH"),
            Some("1"),
            Some("BTC"),
            Some("0.02"),
            "0",
            "0",
            2,
        ),
        swap_draft(
            Some("ETH"),
            Some("1"),
            Some("BTC"),
            Some("0.02"),
            "-10",
            "0",
            2,
        ),
        swap_draft(
            Some("ETH"),
            Some("1"),
            Some("BTC"),
            Some("0.02"),
            "1200.000000001",
            "0",
            2,
        ),
        swap_draft(
            Some("ETH"),
            Some("0"),
            Some("BTC"),
            Some("0.02"),
            "1200",
            "0",
            2,
        ),
        swap_draft(
            Some("ETH"),
            Some("-1"),
            Some("BTC"),
            Some("0.02"),
            "1200",
            "0",
            2,
        ),
        swap_draft(
            Some("ETH"),
            Some("0.0000000000000000001"),
            Some("BTC"),
            Some("0.02"),
            "1200",
            "0",
            2,
        ),
        swap_draft(
            Some("ETH"),
            Some("1"),
            Some("BTC"),
            Some("0"),
            "1200",
            "0",
            2,
        ),
        swap_draft(
            Some("ETH"),
            Some("1"),
            Some("BTC"),
            Some("-0.02"),
            "1200",
            "0",
            2,
        ),
        swap_draft(
            Some("ETH"),
            Some("1"),
            Some("BTC"),
            Some("0.0000000000000000001"),
            "1200",
            "0",
            2,
        ),
        swap_draft(
            Some("ETH"),
            Some("2.000000000000000001"),
            Some("BTC"),
            Some("0.02"),
            "1200",
            "0",
            2,
        ),
    ];

    for bad in bad_drafts {
        assert!(record_event(&store, &clock(), &salt, bad).await.is_err());
    }

    let smallest_neg_fee = swap_draft(
        Some("ETH"),
        Some("1"),
        Some("BTC"),
        Some("0.02"),
        "1200",
        "-0.00000001",
        2,
    );
    assert!(record_event(&store, &clock(), &salt, smallest_neg_fee)
        .await
        .is_err());

    let mut neg_zero_fee = swap_draft(
        Some("ETH"),
        Some("1"),
        Some("BTC"),
        Some("0.02"),
        "1200",
        "0",
        2,
    );
    let signed_zero = -Decimal::ZERO;
    assert!(signed_zero.is_sign_negative());
    neg_zero_fee.fee_usd = signed_zero;
    assert!(matches!(
        record_event(&store, &clock(), &salt, neg_zero_fee).await,
        Err(AppError::Rejected(DraftRejection::Rule(
            LedgerError::InvalidEvent { .. }
        )))
    ));

    let zero_amount_and_fee = swap_draft(
        Some("ETH"),
        Some("1"),
        Some("BTC"),
        Some("0.02"),
        "0",
        "0",
        2,
    );
    assert!(matches!(
        record_event(&store, &clock(), &salt, zero_amount_and_fee).await,
        Err(AppError::Rejected(DraftRejection::Rule(
            LedgerError::InvalidEvent { .. }
        )))
    ));

    let mut with_price = swap_draft(
        Some("ETH"),
        Some("1"),
        Some("BTC"),
        Some("0.02"),
        "1200",
        "1",
        2,
    );
    with_price.price_usd = Some(decimal("1200"));
    assert!(record_event(&store, &clock(), &salt, with_price)
        .await
        .is_err());

    let mut with_reversal = swap_draft(
        Some("ETH"),
        Some("1"),
        Some("BTC"),
        Some("0.02"),
        "1200",
        "1",
        2,
    );
    with_reversal.reverses_seq = Some(2);
    assert!(record_event(&store, &clock(), &salt, with_reversal)
        .await
        .is_err());

    let mut overflow_amount = swap_draft(
        Some("ETH"),
        Some("1"),
        Some("BTC"),
        Some("0.02"),
        "1200",
        "0",
        2,
    );
    overflow_amount.amount_usd = Decimal::MAX;
    assert!(record_event(&store, &clock(), &salt, overflow_amount)
        .await
        .is_err());

    let mut overflow_to_qty = swap_draft(
        Some("ETH"),
        Some("1"),
        Some("BTC"),
        Some("0.02"),
        "1200",
        "0",
        2,
    );
    overflow_to_qty.to_quantity = Some(Decimal::MAX);
    assert!(record_event(&store, &clock(), &salt, overflow_to_qty)
        .await
        .is_err());
}

#[tokio::test]
async fn record_event_rejects_to_fields_injected_on_legacy_event_types() {
    let (store, salt) = seeded_store().await;

    let mut buy = buy_draft("BTC", "0.01", "50000", 2);
    buy.to_asset = Some("SOL".to_string());
    assert!(record_event(&store, &clock(), &salt, buy).await.is_err());

    let mut deposit = deposit_draft("100", 2);
    deposit.to_quantity = Some(decimal("1"));
    assert!(record_event(&store, &clock(), &salt, deposit)
        .await
        .is_err());

    let mut loss = deposit_draft("10", 2);
    loss.event_type = EventType::Loss;
    loss.note = Some("uji".to_string());
    loss.to_asset = Some("BTC".to_string());
    loss.to_quantity = Some(decimal("1"));
    assert!(record_event(&store, &clock(), &salt, loss).await.is_err());
}

#[tokio::test]
async fn swap_reversal_abuse_is_rejected_while_valid_reversal_restores_state() {
    let (store, salt) = seeded_store().await;
    let before = must(current_state(&store).await);
    let swap_event = swap_draft(
        Some("ETH"),
        Some("1"),
        Some("BTC"),
        Some("0.02"),
        "1200",
        "2.4",
        2,
    );
    must(record_event(&store, &clock(), &salt, swap_event).await);

    let spend_btc = swap_draft(
        Some("BTC"),
        Some("0.01"),
        Some("SOL"),
        Some("5"),
        "600",
        "0",
        3,
    );
    must(record_event(&store, &clock(), &salt, spend_btc).await);

    let blocked = reverse_event(
        &store,
        &clock(),
        &salt,
        3,
        "coba batal terlambat".to_string(),
        base_time() + Duration::hours(4),
        MANUAL_SOURCE.to_string(),
    )
    .await;
    assert!(blocked.is_err());

    must(
        reverse_event(
            &store,
            &clock(),
            &salt,
            4,
            "batal swap kedua".to_string(),
            base_time() + Duration::hours(5),
            MANUAL_SOURCE.to_string(),
        )
        .await,
    );
    must(
        reverse_event(
            &store,
            &clock(),
            &salt,
            3,
            "batal swap pertama".to_string(),
            base_time() + Duration::hours(6),
            MANUAL_SOURCE.to_string(),
        )
        .await,
    );
    let double_reverse = reverse_event(
        &store,
        &clock(),
        &salt,
        3,
        "batal ganda".to_string(),
        base_time() + Duration::hours(7),
        MANUAL_SOURCE.to_string(),
    )
    .await;
    assert!(double_reverse.is_err());

    let after = must(current_state(&store).await);
    assert_eq!(after, before);
    assert!(verify_history(&store).await.is_ok());
}

#[tokio::test]
async fn chained_micro_swaps_keep_exact_accounting_invariant_and_valid_chain() {
    let store = InMemoryLedgerStore::default();
    let salt = CounterSalt::default();
    must(record_event(&store, &clock(), &salt, deposit_draft("1000", 0)).await);
    must(
        record_event(
            &store,
            &clock(),
            &salt,
            buy_draft("AAA", "3", "33.33333333", 1),
        )
        .await,
    );
    let cash_after_buy = must(current_state(&store).await).cash;

    for step in 0..15_i64 {
        let micro = swap_draft(
            Some("AAA"),
            Some("0.000000000000000001"),
            Some("BBB"),
            Some("0.000000000000000001"),
            "0.00000002",
            "0.00000001",
            2 + step,
        );
        must(record_event(&store, &clock(), &salt, micro).await);
    }
    let exit_aaa = swap_draft(
        Some("AAA"),
        Some("2.999999999999999985"),
        Some("CCC"),
        Some("0.333333333333333333"),
        "100.00000001",
        "0.00000001",
        20,
    );
    must(record_event(&store, &clock(), &salt, exit_aaa).await);
    let exit_bbb = swap_draft(
        Some("BBB"),
        Some("0.000000000000000015"),
        Some("CCC"),
        Some("0.1"),
        "0.00000005",
        "0",
        21,
    );
    must(record_event(&store, &clock(), &salt, exit_bbb).await);

    let summary = must(ledger_summary(&store).await);
    let positions_cost: Decimal = summary.positions.iter().map(|position| position.cost).sum();
    assert_eq!(
        summary.cash + positions_cost,
        summary.capital + summary.realized_pnl
    );
    assert_eq!(summary.cash, cash_after_buy);
    assert_eq!(summary.capital, decimal("1000"));
    assert_eq!(summary.positions.len(), 1);
    assert_eq!(summary.positions[0].asset, "CCC");
    assert!(verify_history(&store).await.is_ok());
}

#[tokio::test]
async fn proposal_normalization_rejects_invalid_swap_values_and_bypass_attempts() {
    let store = InMemoryLedgerStore::default();

    let mut usdt_target = swap_proposal_input();
    usdt_target.to_asset = Some("USDT".to_string());
    assert!(matches!(
        normalize_draft(usdt_target, ProposalSource::Assistant),
        Err(ledger_app::DraftRejection::Rule(
            LedgerError::SwapCashAsset { .. }
        ))
    ));

    let mut self_swap = swap_proposal_input();
    self_swap.to_asset = Some("ETH".to_string());
    assert!(matches!(
        normalize_draft(self_swap, ProposalSource::Assistant),
        Err(ledger_app::DraftRejection::Rule(
            LedgerError::SwapSameAsset { .. }
        ))
    ));

    let mut with_price = swap_proposal_input();
    with_price.price_usd = Some(decimal("1200"));
    assert!(matches!(
        normalize_draft(with_price, ProposalSource::Assistant),
        Err(ledger_app::DraftRejection::Rule(
            LedgerError::SwapPriceNotAllowed { .. }
        ))
    ));

    let mut fee_eq = swap_proposal_input();
    fee_eq.fee_usd = Some(decimal("1200"));
    assert!(matches!(
        normalize_draft(fee_eq, ProposalSource::Assistant),
        Err(ledger_app::DraftRejection::Rule(
            LedgerError::SwapFeeNotBelowAmount { .. }
        ))
    ));

    let mut negative_fee = swap_proposal_input();
    negative_fee.fee_usd = Some(decimal("-10"));
    assert!(
        normalize_draft(negative_fee.clone(), ProposalSource::Assistant).is_err(),
        "negative fee must be rejected at normalize_draft"
    );
    assert!(create_proposals(
        &store,
        &clock(),
        ProposalSource::Assistant,
        "uji fee negatif",
        vec![negative_fee],
    )
    .await
    .is_err());

    let mut smallest_negative_fee = swap_proposal_input();
    smallest_negative_fee.fee_usd = Some(decimal("-0.00000001"));
    assert!(normalize_draft(smallest_negative_fee, ProposalSource::Assistant).is_err());

    let mut negative_zero_fee = swap_proposal_input();
    let signed_zero = -Decimal::ZERO;
    assert!(signed_zero.is_sign_negative());
    negative_zero_fee.fee_usd = Some(signed_zero);
    assert!(matches!(
        normalize_draft(negative_zero_fee.clone(), ProposalSource::Assistant),
        Err(DraftRejection::Rule(LedgerError::InvalidEvent { .. }))
    ));
    assert!(create_proposals(
        &store,
        &clock(),
        ProposalSource::Assistant,
        "uji fee minus nol",
        vec![negative_zero_fee],
    )
    .await
    .is_err());

    let mut missing_amount = swap_proposal_input();
    missing_amount.amount_usd = None;
    assert!(matches!(
        normalize_draft(missing_amount.clone(), ProposalSource::Assistant),
        Err(DraftRejection::Rule(LedgerError::InvalidEvent { .. }))
    ));
    assert!(create_proposals(
        &store,
        &clock(),
        ProposalSource::Assistant,
        "uji amount kosong",
        vec![missing_amount],
    )
    .await
    .is_err());

    let mut zero_amount_zero_fee = swap_proposal_input();
    zero_amount_zero_fee.amount_usd = Some(Decimal::ZERO);
    zero_amount_zero_fee.fee_usd = Some(Decimal::ZERO);
    assert!(matches!(
        normalize_draft(zero_amount_zero_fee, ProposalSource::Assistant),
        Err(DraftRejection::Rule(LedgerError::InvalidEvent { .. }))
    ));

    let mut fee_too_precise = swap_proposal_input();
    fee_too_precise.fee_usd = Some(decimal("0.000000001"));
    assert!(normalize_draft(fee_too_precise, ProposalSource::Assistant).is_err());

    let mut amount_too_precise = swap_proposal_input();
    amount_too_precise.amount_usd = Some(decimal("1200.000000001"));
    assert!(normalize_draft(amount_too_precise, ProposalSource::Assistant).is_err());

    let mut zero_qty = swap_proposal_input();
    zero_qty.quantity = Some(Decimal::ZERO);
    assert!(normalize_draft(zero_qty, ProposalSource::Assistant).is_err());

    let mut neg_qty = swap_proposal_input();
    neg_qty.quantity = Some(decimal("-1"));
    assert!(normalize_draft(neg_qty, ProposalSource::Assistant).is_err());

    let mut qty_too_precise = swap_proposal_input();
    qty_too_precise.quantity = Some(decimal("0.0000000000000000001"));
    assert!(normalize_draft(qty_too_precise, ProposalSource::Assistant).is_err());

    let mut zero_to_qty = swap_proposal_input();
    zero_to_qty.to_quantity = Some(Decimal::ZERO);
    assert!(normalize_draft(zero_to_qty, ProposalSource::Assistant).is_err());

    let mut neg_to_qty = swap_proposal_input();
    neg_to_qty.to_quantity = Some(decimal("-0.5"));
    assert!(normalize_draft(neg_to_qty, ProposalSource::Assistant).is_err());

    let mut to_qty_too_precise = swap_proposal_input();
    to_qty_too_precise.to_quantity = Some(decimal("0.0000000000000000001"));
    assert!(normalize_draft(to_qty_too_precise, ProposalSource::Assistant).is_err());
}

#[tokio::test]
async fn zenith_csv_import_rejects_swap_abuse_and_legacy_to_field_injection() {
    let store = InMemoryLedgerStore::default();
    let header =
        "occurred_at,type,asset,quantity,price_usd,amount_usd,fee_usd,note,to_asset,to_quantity\n";
    let bad_rows = [
        "2026-06-01T10:00:00Z,BUY,ETH,1,1000,1000,0,injeksi,BTC,0.02\n",
        "2026-06-01T10:00:00Z,BUY,ETH,1,1000,1000,0,injeksi,BTC,\n",
        "2026-06-01T10:00:00Z,DEPOSIT,,,,500,0,injeksi,,1\n",
        "2026-06-01T10:00:00Z,SWAP,ETH,1,,1200,1,usdt,USDT,1200\n",
        "2026-06-01T10:00:00Z,SWAP,ETH,1,,1200,1,usdt,usdt,1200\n",
        "2026-06-01T10:00:00Z,SWAP,USDT,100,,100,1,usdt,BTC,0.002\n",
        "2026-06-01T10:00:00Z,SWAP,ETH,1,,1200,1,self,ETH,1\n",
        "2026-06-01T10:00:00Z,SWAP,ETH,1,,1200,1,self,eth,1\n",
        "2026-06-01T10:00:00Z,SWAP,ETH,1,1200,1200,1,price,BTC,0.02\n",
        "2026-06-01T10:00:00Z,SWAP,ETH,1,,1200,1200,fee,BTC,0.02\n",
        "2026-06-01T10:00:00Z,SWAP,ETH,1,,1200,-5,negfee,BTC,0.02\n",
        "2026-06-01T10:00:00Z,SWAP,ETH,1,,,1,noamount,BTC,0.02\n",
        "2026-06-01T10:00:00Z,SWAP,ETH,0,,1200,1,zeroqty,BTC,0.02\n",
        "2026-06-01T10:00:00Z,SWAP,ETH,1,,1200,1,zerotoqty,BTC,0\n",
        "2026-06-01T10:00:00Z,SWAP,ETH,1,,1200,1,badchar,BTC!,0.02\n",
        "2026-06-01T10:00:00Z,SWAP,ETH,1,,1200,1,filler,ㅤ,0.02\n",
        "2026-06-01T10:00:00Z,SWAP,ㅤ,1,,1200,1,fillerasset,BTC,0.02\n",
    ];
    for row in bad_rows {
        let csv = format!("{header}{row}");
        assert!(
            import_csv(&store, &clock(), csv.as_bytes(), CsvPreset::Zenith)
                .await
                .is_err(),
            "row should fail: {row}"
        );
    }

    let neg_zero_csv =
        format!("{header}2026-06-01T10:00:00Z,SWAP,ETH,1,,1200,-0,negzero,BTC,0.02\n");
    let batch =
        must(import_csv(&store, &clock(), neg_zero_csv.as_bytes(), CsvPreset::Zenith).await);
    assert_eq!(batch.items.len(), 1);
    assert_eq!(batch.items[0].draft.fee_usd, Decimal::ZERO);
    assert!(!batch.items[0].draft.fee_usd.is_sign_negative());
}
