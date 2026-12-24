use std::collections::BTreeMap;
use std::str::FromStr;

use chrono::{DateTime, Duration, TimeZone, Utc};
use ledger_app::{
    anomaly_report, confirm_transaction_anomaly, list_transaction_anomaly_confirmations,
    record_event, transaction_anomalies, unconfirm_transaction_anomaly, AppError,
    CachedLedgerStore, Clock, EcodFeatureKind, EventDraft, HourlyClose, InMemoryLedgerStore,
    InMemoryPriceStore, InMemoryRiskSnapshotStore, InMemorySettingsStore,
    InMemoryTransactionAnomalyConfirmationStore, LedgerStore, MarketAnomaly,
    MarketAnomalyDirection, MarketAnomalySignal, PriceStore, RiskSnapshotStore, SaltSource,
    Settings, SettingsStore, TransactionAnomalyCode, TransactionAnomalyConfirmationStore,
    TransactionAnomalyLayer, TransactionAnomalyStatus,
};
use ledger_core::EventType;
use rust_decimal::Decimal;
use tokio::sync::Mutex;

struct FixedClock(DateTime<Utc>);

impl Clock for FixedClock {
    fn now(&self) -> DateTime<Utc> {
        self.0
    }
}

struct MutableClock(Mutex<DateTime<Utc>>);

impl MutableClock {
    fn new(time: DateTime<Utc>) -> Self {
        Self(Mutex::new(time))
    }

    async fn set(&self, time: DateTime<Utc>) {
        *self.0.lock().await = time;
    }
}

impl Clock for MutableClock {
    fn now(&self) -> DateTime<Utc> {
        self.0
            .try_lock()
            .map_or_else(|_| Utc::now(), |guard| *guard)
    }
}

struct FixedSalt;

impl SaltSource for FixedSalt {
    fn next_salt(&self) -> Result<[u8; 32], AppError> {
        Ok([9_u8; 32])
    }
}

fn decimal(text: &str) -> Decimal {
    Decimal::from_str(text).unwrap_or_else(|error| panic!("invalid decimal {text}: {error}"))
}

fn utc(year: i32, month: u32, day: u32, hour: u32, minute: u32, second: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(year, month, day, hour, minute, second)
        .single()
        .unwrap_or_else(|| panic!("invalid datetime"))
}

fn buy_draft(
    asset: &str,
    quantity: &str,
    price_usd: &str,
    fee_usd: &str,
    occurred_at: DateTime<Utc>,
) -> EventDraft {
    let qty = decimal(quantity);
    let price = decimal(price_usd);
    EventDraft {
        event_type: EventType::Buy,
        asset: Some(asset.to_string()),
        quantity: Some(qty),
        price_usd: Some(price),
        amount_usd: qty * price,
        fee_usd: decimal(fee_usd),
        note: None,
        reverses_seq: None,
        occurred_at,
        source: "manual".to_string(),
        to_asset: None,
        to_quantity: None,
    }
}

fn swap_draft(
    from_asset: &str,
    from_qty: &str,
    to_asset: &str,
    to_qty: &str,
    amount_usd: &str,
    fee_usd: &str,
    occurred_at: DateTime<Utc>,
) -> EventDraft {
    EventDraft {
        event_type: EventType::Swap,
        asset: Some(from_asset.to_string()),
        quantity: Some(decimal(from_qty)),
        price_usd: None,
        amount_usd: decimal(amount_usd),
        fee_usd: decimal(fee_usd),
        note: None,
        reverses_seq: None,
        occurred_at,
        source: "manual".to_string(),
        to_asset: Some(to_asset.to_string()),
        to_quantity: Some(decimal(to_qty)),
    }
}

fn cash_draft(amount_usd: &str, occurred_at: DateTime<Utc>) -> EventDraft {
    EventDraft {
        event_type: EventType::Deposit,
        asset: None,
        quantity: None,
        price_usd: None,
        amount_usd: decimal(amount_usd),
        fee_usd: Decimal::ZERO,
        note: None,
        reverses_seq: None,
        occurred_at,
        source: "manual".to_string(),
        to_asset: None,
        to_quantity: None,
    }
}

fn reversal_draft(reverses_seq: u64, occurred_at: DateTime<Utc>) -> EventDraft {
    EventDraft {
        event_type: EventType::Reversal,
        asset: None,
        quantity: None,
        price_usd: None,
        amount_usd: Decimal::ZERO,
        fee_usd: Decimal::ZERO,
        note: Some("koreksi tes".to_string()),
        reverses_seq: Some(reverses_seq),
        occurred_at,
        source: "manual".to_string(),
        to_asset: None,
        to_quantity: None,
    }
}

#[tokio::test]
async fn layer_one_rules_achieve_full_recall_and_exclude_dust_and_reversed() {
    let clock = FixedClock(utc(2026, 12, 20, 10, 0, 0));
    let ledger = InMemoryLedgerStore::default();
    let prices = InMemoryPriceStore::default();
    let t0 = utc(2026, 12, 10, 12, 0, 0);

    prices
        .insert_closes(
            "BTC",
            "binance",
            &[HourlyClose {
                hour_start: t0,
                close: decimal("100"),
            }],
        )
        .await
        .unwrap_or_else(|error| panic!("insert btc price failed: {error:?}"));
    prices
        .insert_closes(
            "ETH",
            "binance",
            &[HourlyClose {
                hour_start: t0,
                close: decimal("50"),
            }],
        )
        .await
        .unwrap_or_else(|error| panic!("insert eth price failed: {error:?}"));
    prices
        .insert_closes(
            "MEME",
            "coingecko",
            &[HourlyClose {
                hour_start: t0,
                close: decimal("10"),
            }],
        )
        .await
        .unwrap_or_else(|error| panic!("insert meme price failed: {error:?}"));

    let mut seqs = BTreeMap::new();
    let drafts: Vec<(&str, EventDraft)> = vec![
        ("deposit", cash_draft("100000", t0 - Duration::hours(1))),
        ("btc_bad_price", buy_draft("BTC", "1", "110", "0", t0)),
        ("meme_10pct_ok", buy_draft("MEME", "10", "11", "0", t0)),
        ("meme_20pct_bad", buy_draft("MEME", "10", "12", "0", t0)),
        (
            "swap_bad_leg",
            swap_draft("BTC", "0.5", "ETH", "1.2", "50", "0", t0),
        ),
        ("high_fee", buy_draft("BTC", "1", "100", "3", t0)),
        ("dust_trade", buy_draft("BTC", "0.05", "150", "2", t0)),
        (
            "dup_first",
            buy_draft("ETH", "2", "50", "0", t0 + Duration::minutes(10)),
        ),
        (
            "dup_second",
            buy_draft("ETH", "2.001", "50", "0", t0 + Duration::minutes(12)),
        ),
        (
            "to_reverse",
            buy_draft("BTC", "1", "125", "5", t0 + Duration::minutes(30)),
        ),
    ];

    for (label, draft) in drafts {
        let stored = record_event(&ledger, &clock, &FixedSalt, draft)
            .await
            .unwrap_or_else(|error| panic!("record {label} failed: {error:?}"));
        seqs.insert(label, stored.event.seq);
    }
    let reversed_seq = seqs["to_reverse"];
    record_event(
        &ledger,
        &clock,
        &FixedSalt,
        reversal_draft(reversed_seq, t0 + Duration::minutes(35)),
    )
    .await
    .unwrap_or_else(|error| panic!("reversal failed: {error:?}"));

    let mut coin_ids = BTreeMap::new();
    coin_ids.insert("MEME".to_string(), "meme-token".to_string());

    let events = ledger
        .events()
        .await
        .unwrap_or_else(|error| panic!("events failed: {error:?}"));
    let (found, active_groups) = transaction_anomalies(&events, &prices, &coin_ids)
        .await
        .unwrap_or_else(|error| panic!("anomalies failed: {error:?}"));
    assert!(active_groups.is_empty());

    let has = |label: &str, code: TransactionAnomalyCode| {
        found
            .iter()
            .any(|item| item.seq == seqs[label] && item.code == code)
    };
    assert!(has("btc_bad_price", TransactionAnomalyCode::PriceDeviation));
    assert!(!has(
        "meme_10pct_ok",
        TransactionAnomalyCode::PriceDeviation
    ));
    assert!(has(
        "meme_20pct_bad",
        TransactionAnomalyCode::PriceDeviation
    ));
    assert!(has("swap_bad_leg", TransactionAnomalyCode::PriceDeviation));
    assert!(has("high_fee", TransactionAnomalyCode::ExcessiveFee));
    assert!(!has("dust_trade", TransactionAnomalyCode::PriceDeviation));
    assert!(!has("dust_trade", TransactionAnomalyCode::ExcessiveFee));
    assert!(!has("to_reverse", TransactionAnomalyCode::PriceDeviation));
    assert!(!has("to_reverse", TransactionAnomalyCode::ExcessiveFee));
    assert!(found
        .iter()
        .all(|item| item.event_type != EventType::Reversal));

    let dup = found
        .iter()
        .find(|item| {
            item.seq == seqs["dup_second"] && item.code == TransactionAnomalyCode::NearDuplicate
        })
        .unwrap_or_else(|| panic!("expected near duplicate"));
    assert_eq!(dup.peer_seq, Some(seqs["dup_first"]));
    assert_eq!(dup.layer, TransactionAnomalyLayer::Rule);
}

#[tokio::test]
async fn swap_price_deviation_applies_each_legs_own_threshold() {
    let clock = FixedClock(utc(2026, 12, 20, 10, 0, 0));
    let ledger = InMemoryLedgerStore::default();
    let prices = InMemoryPriceStore::default();
    let t0 = utc(2026, 12, 10, 12, 0, 0);

    prices
        .insert_closes(
            "BTC",
            "binance",
            &[HourlyClose {
                hour_start: t0,
                close: decimal("100"),
            }],
        )
        .await
        .unwrap_or_else(|error| panic!("insert btc failed: {error:?}"));
    prices
        .insert_closes(
            "MEME",
            "coingecko",
            &[HourlyClose {
                hour_start: t0,
                close: decimal("10"),
            }],
        )
        .await
        .unwrap_or_else(|error| panic!("insert meme failed: {error:?}"));

    record_event(
        &ledger,
        &clock,
        &FixedSalt,
        cash_draft("10000", t0 - Duration::hours(2)),
    )
    .await
    .unwrap_or_else(|error| panic!("deposit failed: {error:?}"));
    record_event(
        &ledger,
        &clock,
        &FixedSalt,
        buy_draft("BTC", "10", "100", "0", t0 - Duration::hours(1)),
    )
    .await
    .unwrap_or_else(|error| panic!("buy btc failed: {error:?}"));
    record_event(
        &ledger,
        &clock,
        &FixedSalt,
        buy_draft("MEME", "100", "10", "0", t0 - Duration::hours(1)),
    )
    .await
    .unwrap_or_else(|error| panic!("buy meme failed: {error:?}"));

    let liquid_to_coinid_ok = record_event(
        &ledger,
        &clock,
        &FixedSalt,
        swap_draft("BTC", "1", "MEME", "9.259259", "100", "0", t0),
    )
    .await
    .unwrap_or_else(|error| panic!("swap 1 failed: {error:?}"));
    let coinid_to_liquid_bad = record_event(
        &ledger,
        &clock,
        &FixedSalt,
        swap_draft("MEME", "10", "BTC", "0.909091", "100", "0", t0),
    )
    .await
    .unwrap_or_else(|error| panic!("swap 2 failed: {error:?}"));

    let mut coin_ids = BTreeMap::new();
    coin_ids.insert("MEME".to_string(), "meme-token".to_string());

    let events = ledger
        .events()
        .await
        .unwrap_or_else(|error| panic!("events failed: {error:?}"));
    let (found, _) = transaction_anomalies(&events, &prices, &coin_ids)
        .await
        .unwrap_or_else(|error| panic!("anomalies failed: {error:?}"));

    assert!(
        !found.iter().any(|item| {
            item.seq == liquid_to_coinid_ok.event.seq
                && item.code == TransactionAnomalyCode::PriceDeviation
        }),
        "BTC->MEME swap with 8% deviation on coin-id leg should not fail 5% liquid threshold"
    );
    assert!(
        found.iter().any(|item| {
            item.seq == coinid_to_liquid_bad.event.seq
                && item.code == TransactionAnomalyCode::PriceDeviation
        }),
        "MEME->BTC swap with 10% deviation on liquid BTC leg should exceed 5% threshold"
    );
}

#[tokio::test]
async fn confirmations_ecod_sorting_idempotency_and_reversal_contract() {
    let clock = MutableClock::new(utc(2026, 12, 20, 10, 0, 0));
    let ledger = InMemoryLedgerStore::default();
    let prices = InMemoryPriceStore::default();
    let settings = InMemorySettingsStore::default();
    settings
        .save_settings(&Settings::default())
        .await
        .unwrap_or_else(|error| panic!("save settings failed: {error:?}"));
    let confirmations = InMemoryTransactionAnomalyConfirmationStore::default();

    let base_time = utc(2026, 11, 1, 0, 0, 0);
    record_event(
        &ledger,
        &clock,
        &FixedSalt,
        cash_draft("500000", base_time - Duration::hours(1)),
    )
    .await
    .unwrap_or_else(|error| panic!("deposit failed: {error:?}"));

    for step in 0..32_i64 {
        let occurred = base_time + Duration::hours(step * 24);
        let qty = format!("{:.4}", 1.0 + (step % 5) as f64 * 0.05);
        record_event(
            &ledger,
            &clock,
            &FixedSalt,
            buy_draft("BTC", &qty, "100", "0.1", occurred),
        )
        .await
        .unwrap_or_else(|error| panic!("buy {step} failed: {error:?}"));
    }
    let ecod_outlier = record_event(
        &ledger,
        &clock,
        &FixedSalt,
        buy_draft(
            "BTC",
            "2500",
            "100",
            "0.1",
            base_time + Duration::hours(33 * 24),
        ),
    )
    .await
    .unwrap_or_else(|error| panic!("outlier failed: {error:?}"));
    let fee_event_1 = record_event(
        &ledger,
        &clock,
        &FixedSalt,
        buy_draft("BTC", "1", "100", "5", base_time + Duration::hours(34 * 24)),
    )
    .await
    .unwrap_or_else(|error| panic!("fee 1 failed: {error:?}"));
    let fee_event_2 = record_event(
        &ledger,
        &clock,
        &FixedSalt,
        buy_draft("BTC", "1", "100", "6", base_time + Duration::hours(35 * 24)),
    )
    .await
    .unwrap_or_else(|error| panic!("fee 2 failed: {error:?}"));

    let snapshots = InMemoryRiskSnapshotStore::with_market_anomalies(vec![MarketAnomaly {
        asset: "BTC".to_string(),
        day: chrono::NaiveDate::from_ymd_opt(2026, 12, 19).unwrap_or_default(),
        signal: MarketAnomalySignal::AbsReturn,
        method: "dspot".to_string(),
        observed_value: 0.14,
        threshold_zq: 0.08,
        target_q: 0.01,
        excess_ratio: 1.75,
        direction: Some(MarketAnomalyDirection::Down),
    }]);

    let initial = anomaly_report(
        &ledger,
        &prices,
        &settings,
        &snapshots,
        &confirmations,
        &clock,
    )
    .await
    .unwrap_or_else(|error| panic!("initial report failed: {error:?}"));
    assert_eq!(initial.market_anomalies.len(), 1);
    assert_eq!(initial.ecod_active_groups, vec!["trade_buy".to_string()]);
    assert_eq!(
        initial.open_transaction_anomaly_count
            + initial.needs_reversal_count
            + initial.confirmed_valid_count,
        initial.transaction_anomalies.len()
    );

    let outlier_row = initial
        .transaction_anomalies
        .iter()
        .find(|item| {
            item.seq == ecod_outlier.event.seq && item.code == TransactionAnomalyCode::EcodOutlier
        })
        .unwrap_or_else(|| panic!("expected ecod outlier"));
    assert_eq!(outlier_row.top_feature, Some(EcodFeatureKind::NotionalUsd));
    let original_ecod_score = outlier_row.observed_value;

    let whitespace_confirmed = confirm_transaction_anomaly(
        &ledger,
        &confirmations,
        &clock,
        fee_event_1.event.seq,
        TransactionAnomalyCode::ExcessiveFee,
        TransactionAnomalyStatus::ConfirmedValid,
        Some("   \t\n  "),
    )
    .await
    .unwrap_or_else(|error| panic!("confirm 1 failed: {error:?}"));
    assert_eq!(whitespace_confirmed.note, None);

    let note_500 = "a".repeat(500);
    let note_501 = "a".repeat(501);
    assert!(matches!(
        confirm_transaction_anomaly(
            &ledger,
            &confirmations,
            &clock,
            fee_event_1.event.seq,
            TransactionAnomalyCode::ExcessiveFee,
            TransactionAnomalyStatus::ConfirmedValid,
            Some(&note_501),
        )
        .await,
        Err(AppError::InvalidQuery(_))
    ));

    let first_ecod_confirm = confirm_transaction_anomaly(
        &ledger,
        &confirmations,
        &clock,
        ecod_outlier.event.seq,
        TransactionAnomalyCode::EcodOutlier,
        TransactionAnomalyStatus::ConfirmedValid,
        Some(&note_500),
    )
    .await
    .unwrap_or_else(|error| panic!("confirm ecod failed: {error:?}"));
    assert_eq!(first_ecod_confirm.note.as_deref(), Some(note_500.as_str()));

    clock.set(utc(2026, 12, 20, 10, 5, 0)).await;
    let double_click = confirm_transaction_anomaly(
        &ledger,
        &confirmations,
        &clock,
        ecod_outlier.event.seq,
        TransactionAnomalyCode::EcodOutlier,
        TransactionAnomalyStatus::ConfirmedValid,
        Some(&note_500),
    )
    .await
    .unwrap_or_else(|error| panic!("double click failed: {error:?}"));
    assert_eq!(double_click.created_at, first_ecod_confirm.created_at);
    assert_eq!(double_click.updated_at, first_ecod_confirm.updated_at);

    clock.set(utc(2026, 12, 20, 10, 10, 0)).await;
    let changed_status = confirm_transaction_anomaly(
        &ledger,
        &confirmations,
        &clock,
        fee_event_1.event.seq,
        TransactionAnomalyCode::ExcessiveFee,
        TransactionAnomalyStatus::NeedsReversal,
        Some("cek ulang fee"),
    )
    .await
    .unwrap_or_else(|error| panic!("status change failed: {error:?}"));
    assert_eq!(changed_status.created_at, whitespace_confirmed.created_at);
    assert!(changed_status.updated_at > whitespace_confirmed.updated_at);
    assert_eq!(
        changed_status.status,
        TransactionAnomalyStatus::NeedsReversal
    );

    let report_after_confirm = anomaly_report(
        &ledger,
        &prices,
        &settings,
        &snapshots,
        &confirmations,
        &clock,
    )
    .await
    .unwrap_or_else(|error| panic!("report after confirm failed: {error:?}"));
    assert_eq!(
        report_after_confirm.open_transaction_anomaly_count
            + report_after_confirm.needs_reversal_count
            + report_after_confirm.confirmed_valid_count,
        report_after_confirm.transaction_anomalies.len()
    );
    assert_eq!(report_after_confirm.needs_reversal_count, 1);
    assert_eq!(report_after_confirm.confirmed_valid_count, 1);

    let ranks: Vec<u8> = report_after_confirm
        .transaction_anomalies
        .iter()
        .map(|item| match item.confirmation.as_ref().map(|c| c.status) {
            None => 0,
            Some(TransactionAnomalyStatus::NeedsReversal) => 1,
            Some(TransactionAnomalyStatus::ConfirmedValid) => 2,
        })
        .collect();
    assert!(ranks.windows(2).all(|pair| pair[0] <= pair[1]));

    assert!(!unconfirm_transaction_anomaly(
        &confirmations,
        fee_event_2.event.seq,
        TransactionAnomalyCode::ExcessiveFee,
    )
    .await
    .unwrap_or_else(|error| panic!("unconfirm missing failed: {error:?}")));

    confirm_transaction_anomaly(
        &ledger,
        &confirmations,
        &clock,
        fee_event_2.event.seq,
        TransactionAnomalyCode::ExcessiveFee,
        TransactionAnomalyStatus::ConfirmedValid,
        None,
    )
    .await
    .unwrap_or_else(|error| panic!("confirm 2 failed: {error:?}"));
    assert!(unconfirm_transaction_anomaly(
        &confirmations,
        fee_event_2.event.seq,
        TransactionAnomalyCode::ExcessiveFee,
    )
    .await
    .unwrap_or_else(|error| panic!("unconfirm 1 failed: {error:?}")));
    assert!(!unconfirm_transaction_anomaly(
        &confirmations,
        fee_event_2.event.seq,
        TransactionAnomalyCode::ExcessiveFee,
    )
    .await
    .unwrap_or_else(|error| panic!("unconfirm 2 failed: {error:?}")));

    record_event(
        &ledger,
        &clock,
        &FixedSalt,
        reversal_draft(fee_event_1.event.seq, utc(2026, 12, 20, 10, 12, 0)),
    )
    .await
    .unwrap_or_else(|error| panic!("reverse fee_event_1 failed: {error:?}"));
    for extra in 0..8_i64 {
        record_event(
            &ledger,
            &clock,
            &FixedSalt,
            buy_draft(
                "BTC",
                "1.02",
                "100",
                "0.1",
                base_time + Duration::hours((36 + extra) * 24),
            ),
        )
        .await
        .unwrap_or_else(|error| panic!("extra buy failed: {error:?}"));
    }

    let report_after_reversal = anomaly_report(
        &ledger,
        &prices,
        &settings,
        &snapshots,
        &confirmations,
        &clock,
    )
    .await
    .unwrap_or_else(|error| panic!("report after reversal failed: {error:?}"));
    assert_eq!(report_after_reversal.needs_reversal_count, 0);
    assert!(!report_after_reversal
        .transaction_anomalies
        .iter()
        .any(|item| item.seq == fee_event_1.event.seq));

    let shifted_ecod = report_after_reversal
        .transaction_anomalies
        .iter()
        .find(|item| {
            item.seq == ecod_outlier.event.seq && item.code == TransactionAnomalyCode::EcodOutlier
        })
        .unwrap_or_else(|| panic!("expected shifted ecod outlier"));
    assert!(shifted_ecod.confirmation.is_some());
    assert!((shifted_ecod.observed_value - original_ecod_score).abs() > 1e-6);

    let all_confirmations = list_transaction_anomaly_confirmations(&confirmations)
        .await
        .unwrap_or_else(|error| panic!("list confirmations failed: {error:?}"));
    assert!(all_confirmations
        .iter()
        .any(|item| item.seq == fee_event_1.event.seq));

    let cached_snapshots = CachedLedgerStore::new(snapshots);
    assert_eq!(
        cached_snapshots
            .market_anomalies(
                chrono::NaiveDate::from_ymd_opt(2026, 12, 1).unwrap_or_default(),
                chrono::NaiveDate::from_ymd_opt(2026, 12, 20).unwrap_or_default(),
            )
            .await
            .unwrap_or_else(|error| panic!("cached market anomalies failed: {error:?}"))
            .len(),
        1
    );
    let cached_confirmations = CachedLedgerStore::new(confirmations);
    assert_eq!(
        cached_confirmations
            .load_confirmations()
            .await
            .unwrap_or_else(|error| panic!("cached confirmations failed: {error:?}"))
            .len(),
        all_confirmations.len()
    );
}
