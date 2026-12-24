use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::atomic::{AtomicU8, Ordering};

use chrono::{DateTime, Duration, NaiveDate, TimeZone, Utc};
use ledger_app::{
    anomaly_report, confirm_transaction_anomaly, forecast_risk_attribution,
    forecast_risk_report_with_snapshots, market_regime, record_event, reverse_event,
    transaction_anomalies, unconfirm_transaction_anomaly, AnchorKey, AnchorRecord, AnchorStatus,
    AppError, Clock, ContractAddress, CorrelationSnapshot, CorrelationSource, EventDraft,
    ForecastStore, HourlyClose, InMemoryForecastStore, InMemoryLedgerStore, InMemoryPriceStore,
    InMemoryRiskSnapshotStore, InMemorySettingsStore, InMemoryTransactionAnomalyConfirmationStore,
    LedgerStore, MarketAnomaly, MarketAnomalyDirection, MarketAnomalySignal, MultivariateFhsMode,
    PriceStore, RegimeLabel, RegimeSnapshot, RiskSnapshotStore, SaltSource, SnapshotAssetTier,
    StoredEvent, StoredForecast, TransactionAnomalyCode, TransactionAnomalyStatus, FORECAST_STREAM,
    MANUAL_SOURCE, MAX_ANOMALY_CONFIRMATION_NOTE_CHARS,
};
use ledger_core::EventType;
use ledger_hash::{
    canonical_forecast_payload, chain_hash, leaf_hash, ForecastRecord, ForecastValue, Hash,
    FORECAST_HASH_VERSION_V1, GENESIS_HASH,
};
use rust_decimal::Decimal;
use uuid::Uuid;

const TEST_CONTRACT: &str = "0x1111111111111111111111111111111111111111";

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

struct FailingSnapshotStore;

impl RiskSnapshotStore for FailingSnapshotStore {
    async fn latest_correlation_snapshot(
        &self,
        _as_of: NaiveDate,
    ) -> Result<Option<CorrelationSnapshot>, AppError> {
        Err(AppError::Store(
            "secret_db_pw_123 relation correlation_snapshots does not exist".to_string(),
        ))
    }

    async fn regime_history(
        &self,
        _asset: &str,
        _since: NaiveDate,
        _until: NaiveDate,
    ) -> Result<Vec<RegimeSnapshot>, AppError> {
        Ok(Vec::new())
    }

    async fn market_anomalies(
        &self,
        _since: NaiveDate,
        _until: NaiveDate,
    ) -> Result<Vec<MarketAnomaly>, AppError> {
        Ok(Vec::new())
    }
}

struct TamperedLedgerStore;

impl LedgerStore for TamperedLedgerStore {
    async fn load_all(&self) -> Result<Vec<StoredEvent>, AppError> {
        Err(AppError::Tampered {
            seq: 1,
            reason: "corrupted chain".to_string(),
        })
    }

    async fn append_with<F>(&self, _build: F) -> Result<StoredEvent, AppError>
    where
        F: FnOnce(&[StoredEvent]) -> Result<StoredEvent, AppError> + Send,
    {
        Err(AppError::Tampered {
            seq: 1,
            reason: "corrupted chain".to_string(),
        })
    }
}

fn utc_time(year: i32, month: u32, day: u32, hour: u32, minute: u32, second: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(year, month, day, hour, minute, second)
        .single()
        .unwrap_or_else(|| panic!("invalid utc timestamp"))
}

fn naive_day(year: i32, month: u32, day: u32) -> NaiveDate {
    NaiveDate::from_ymd_opt(year, month, day).unwrap_or_else(|| panic!("invalid naive date"))
}

fn decimal(text: &str) -> Decimal {
    Decimal::from_str(text).unwrap_or_else(|error| panic!("invalid decimal {text}: {error}"))
}

fn contract() -> ContractAddress {
    ContractAddress::from_str(TEST_CONTRACT)
        .unwrap_or_else(|error| panic!("invalid test contract: {error}"))
}

fn build_forecast(
    seq: u64,
    asset: &str,
    target: &str,
    value: &str,
    valid_from: DateTime<Utc>,
    previous_hash: Hash,
) -> StoredForecast {
    let record = ForecastRecord {
        seq,
        forecast_id: Uuid::new_v4(),
        created_at: valid_from + Duration::minutes(10),
        model_run_id: Uuid::new_v4(),
        asset: asset.to_string(),
        target: target.to_string(),
        value: ForecastValue::Decimal(decimal(value)),
        valid_from,
        valid_to: valid_from + Duration::days(1),
    };
    let payload = canonical_forecast_payload(&record, FORECAST_HASH_VERSION_V1)
        .unwrap_or_else(|error| panic!("canonical payload failed: {error}"));
    let salt = [u8::try_from(seq % 250 + 1).unwrap_or(1); 32];
    let leaf = leaf_hash(&salt, &payload);
    let link = chain_hash(&previous_hash, &leaf);
    StoredForecast {
        record,
        hash_version: FORECAST_HASH_VERSION_V1,
        salt,
        leaf_hash: leaf,
        chain_hash: link,
        model: "ewma".to_string(),
    }
}

fn anchor_batch(
    batch_id: u64,
    from_seq: u64,
    to_seq: u64,
    block_time: DateTime<Utc>,
) -> AnchorRecord {
    AnchorRecord {
        key: AnchorKey {
            chain_id: 998,
            contract: contract(),
            stream: FORECAST_STREAM,
            batch_id,
        },
        from_seq,
        to_seq,
        merkle_root: [1; 32],
        head_hash: [2; 32],
        tx_hash: Some([3; 32]),
        block_number: Some(50),
        block_time: Some(block_time),
        status: AnchorStatus::Confirmed,
        error: None,
        created_at: block_time,
    }
}

async fn seed_hourly_prices(
    prices: &InMemoryPriceStore,
    asset: &str,
    start: DateTime<Utc>,
    hours: usize,
    base: i64,
    swing: i64,
) {
    let closes: Vec<HourlyClose> = (0..hours)
        .map(|offset| {
            let step = i64::try_from(offset).unwrap_or(0);
            let delta = ((step * 7 + swing) % 11) - 5;
            HourlyClose {
                hour_start: start + Duration::hours(step),
                close: Decimal::new((base + delta).max(1), 0),
            }
        })
        .collect();
    prices
        .insert_closes(asset, "binance", &closes)
        .await
        .unwrap_or_else(|error| panic!("seed_hourly_prices failed: {error}"));
}

#[tokio::test]
async fn corrupt_or_failing_correlation_snapshot_falls_back_cleanly_without_breaking_risk_report() {
    let today = utc_time(2026, 12, 19, 12, 0, 0);
    let day_start = utc_time(2026, 12, 19, 0, 0, 0);
    let ledger = InMemoryLedgerStore::default();
    let salt = CounterSalt::default();
    let buy_time = utc_time(2026, 12, 1, 0, 0, 0);

    record_event(
        &ledger,
        &FixedClock(buy_time),
        &salt,
        EventDraft {
            event_type: EventType::Deposit,
            occurred_at: buy_time,
            asset: None,
            quantity: None,
            price_usd: None,
            amount_usd: decimal("10000"),
            fee_usd: Decimal::ZERO,
            source: MANUAL_SOURCE.to_string(),
            note: None,
            reverses_seq: None,
            to_asset: None,
            to_quantity: None,
        },
    )
    .await
    .unwrap_or_else(|error| panic!("deposit failed: {error}"));

    for (offset, asset) in ["AAA", "BBB", "CCC"].into_iter().enumerate() {
        record_event(
            &ledger,
            &FixedClock(buy_time + Duration::hours(offset as i64 + 1)),
            &salt,
            EventDraft {
                event_type: EventType::Buy,
                occurred_at: buy_time + Duration::hours(offset as i64 + 1),
                asset: Some(asset.to_string()),
                quantity: Some(decimal("10")),
                price_usd: Some(decimal("100")),
                amount_usd: decimal("1000"),
                fee_usd: Decimal::ZERO,
                source: MANUAL_SOURCE.to_string(),
                note: None,
                reverses_seq: None,
                to_asset: None,
                to_quantity: None,
            },
        )
        .await
        .unwrap_or_else(|error| panic!("buy {asset} failed: {error}"));
    }

    let prices = InMemoryPriceStore::default();
    let price_start = day_start - Duration::days(100);
    seed_hourly_prices(&prices, "AAA", price_start, 24 * 102, 100, 1).await;
    seed_hourly_prices(&prices, "BBB", price_start, 24 * 102, 200, 3).await;
    seed_hourly_prices(&prices, "CCC", price_start, 24 * 102, 300, 7).await;
    seed_hourly_prices(&prices, "BTC", price_start, 24 * 102, 50000, 5).await;

    let f1 = build_forecast(
        1,
        "AAA",
        "vol_1d",
        "0.030000000000",
        day_start,
        GENESIS_HASH,
    );
    let f2 = build_forecast(
        2,
        "BBB",
        "vol_1d",
        "0.040000000000",
        day_start,
        f1.chain_hash,
    );
    let f3 = build_forecast(
        3,
        "CCC",
        "vol_1d",
        "0.050000000000",
        day_start,
        f2.chain_hash,
    );
    let forecasts = InMemoryForecastStore::with_forecasts(vec![f1, f2, f3]);
    forecasts
        .replace_forecast_assets(&["AAA".to_string(), "BBB".to_string(), "CCC".to_string()])
        .await
        .unwrap_or_else(|error| panic!("replace_forecast_assets failed: {error}"));

    let corrupt_snapshots = [
        CorrelationSnapshot {
            as_of_date: naive_day(2026, 12, 19),
            method: "dcc_garch_lw_cc".to_string(),
            assets: vec!["AAA".to_string(), "BBB".to_string()],
            asset_tiers: vec![SnapshotAssetTier::Core, SnapshotAssetTier::Core],
            matrix_upper: vec![f64::NAN],
            fhs_mode: MultivariateFhsMode::CholeskyRecolored,
            fallback_reason: None,
        },
        CorrelationSnapshot {
            as_of_date: naive_day(2026, 12, 19),
            method: "dcc_garch_lw_cc".to_string(),
            assets: vec!["AAA".to_string(), "BBB".to_string(), "CCC".to_string()],
            asset_tiers: vec![
                SnapshotAssetTier::Core,
                SnapshotAssetTier::Core,
                SnapshotAssetTier::Core,
            ],
            matrix_upper: vec![-0.9, -0.9, -0.9],
            fhs_mode: MultivariateFhsMode::CholeskyRecolored,
            fallback_reason: None,
        },
        CorrelationSnapshot {
            as_of_date: naive_day(2026, 12, 19),
            method: "lw_cc".to_string(),
            assets: vec!["AAA".to_string(), "BBB".to_string()],
            asset_tiers: vec![SnapshotAssetTier::Core],
            matrix_upper: vec![0.4],
            fhs_mode: MultivariateFhsMode::Direct,
            fallback_reason: None,
        },
    ];

    for bad in corrupt_snapshots {
        let store = InMemoryRiskSnapshotStore::with_correlations(vec![bad]);
        let report = forecast_risk_report_with_snapshots(
            &ledger,
            &prices,
            &forecasts,
            &store,
            &[],
            &FixedClock(today),
        )
        .await
        .unwrap_or_else(|error| panic!("corrupt snapshot must not fail report: {error}"));
        assert!(report.portfolio.is_ok());

        let attribution =
            forecast_risk_attribution(&ledger, &prices, &forecasts, &store, &FixedClock(today))
                .await
                .unwrap_or_else(|error| {
                    panic!("corrupt snapshot must not fail attribution: {error}")
                });
        let portfolio = attribution
            .portfolio
            .unwrap_or_else(|error| panic!("expected fallback portfolio attribution: {error:?}"));
        assert_eq!(
            portfolio.correlation_source,
            CorrelationSource::SampleFallback90d
        );
    }

    let fallback_from_error = forecast_risk_attribution(
        &ledger,
        &prices,
        &forecasts,
        &FailingSnapshotStore,
        &FixedClock(today),
    )
    .await
    .unwrap_or_else(|error| panic!("snapshot store error must fall back cleanly: {error}"));
    let portfolio = fallback_from_error
        .portfolio
        .unwrap_or_else(|error| panic!("expected fallback after store error: {error:?}"));
    assert_eq!(
        portfolio.correlation_source,
        CorrelationSource::SampleFallback90d
    );
}

#[tokio::test]
async fn market_regime_filters_corrupt_snapshots_without_panicking() {
    let today = utc_time(2026, 12, 19, 12, 0, 0);
    let corrupt = vec![
        RegimeSnapshot {
            as_of_date: naive_day(2026, 12, 19),
            asset: "BTC".to_string(),
            method: "jump_model_k2".to_string(),
            state_count: 2,
            state_label: RegimeLabel::Stress,
            stress_prob: f64::NAN,
            jump_penalty: Some(10.0),
        },
        RegimeSnapshot {
            as_of_date: naive_day(2026, 12, 18),
            asset: "BTC".to_string(),
            method: "jump_model_k2".to_string(),
            state_count: 2,
            state_label: RegimeLabel::Stress,
            stress_prob: 1.5,
            jump_penalty: Some(10.0),
        },
        RegimeSnapshot {
            as_of_date: naive_day(2026, 12, 17),
            asset: "BTC".to_string(),
            method: "jump_model_k2".to_string(),
            state_count: 2,
            state_label: RegimeLabel::Bull,
            stress_prob: 0.2,
            jump_penalty: Some(10.0),
        },
        RegimeSnapshot {
            as_of_date: naive_day(2026, 12, 16),
            asset: "BTC".to_string(),
            method: "jump_model_k2".to_string(),
            state_count: 2,
            state_label: RegimeLabel::Calm,
            stress_prob: -0.2,
            jump_penalty: Some(-5.0),
        },
    ];
    let store = InMemoryRiskSnapshotStore::with_regimes(corrupt);
    let summary = market_regime(&store, &FixedClock(today))
        .await
        .unwrap_or_else(|error| panic!("market_regime must not fail on corrupt rows: {error}"));
    assert!(summary.is_none());
}

#[tokio::test]
async fn anomaly_report_filters_corrupt_market_anomalies_and_confirm_rejects_malicious_inputs() {
    let now = utc_time(2026, 12, 19, 12, 0, 0);
    let ledger = InMemoryLedgerStore::default();
    let salt = CounterSalt::default();
    let base_time = utc_time(2026, 12, 18, 10, 0, 0);

    record_event(
        &ledger,
        &FixedClock(base_time),
        &salt,
        EventDraft {
            event_type: EventType::Deposit,
            occurred_at: base_time,
            asset: None,
            quantity: None,
            price_usd: None,
            amount_usd: decimal("5000"),
            fee_usd: Decimal::ZERO,
            source: MANUAL_SOURCE.to_string(),
            note: None,
            reverses_seq: None,
            to_asset: None,
            to_quantity: None,
        },
    )
    .await
    .unwrap_or_else(|error| panic!("deposit failed: {error}"));

    let buy_active = record_event(
        &ledger,
        &FixedClock(base_time + Duration::hours(1)),
        &salt,
        EventDraft {
            event_type: EventType::Buy,
            occurred_at: base_time + Duration::hours(1),
            asset: Some("AAA".to_string()),
            quantity: Some(decimal("10")),
            price_usd: Some(decimal("100")),
            amount_usd: decimal("1000"),
            fee_usd: decimal("50"),
            source: MANUAL_SOURCE.to_string(),
            note: None,
            reverses_seq: None,
            to_asset: None,
            to_quantity: None,
        },
    )
    .await
    .unwrap_or_else(|error| panic!("active buy failed: {error}"));

    let buy_to_reverse = record_event(
        &ledger,
        &FixedClock(base_time + Duration::hours(2)),
        &salt,
        EventDraft {
            event_type: EventType::Buy,
            occurred_at: base_time + Duration::hours(2),
            asset: Some("AAA".to_string()),
            quantity: Some(decimal("5")),
            price_usd: Some(decimal("100")),
            amount_usd: decimal("500"),
            fee_usd: decimal("1"),
            source: MANUAL_SOURCE.to_string(),
            note: None,
            reverses_seq: None,
            to_asset: None,
            to_quantity: None,
        },
    )
    .await
    .unwrap_or_else(|error| panic!("second buy failed: {error}"));

    let reversal = reverse_event(
        &ledger,
        &FixedClock(base_time + Duration::hours(3)),
        &salt,
        buy_to_reverse.event.seq,
        "mistake".to_string(),
        base_time + Duration::hours(3),
        MANUAL_SOURCE.to_string(),
    )
    .await
    .unwrap_or_else(|error| panic!("reverse_event failed: {error}"));

    let events_before = ledger
        .events()
        .await
        .unwrap_or_else(|error| panic!("events before failed: {error}"));

    let confirmations = InMemoryTransactionAnomalyConfirmationStore::default();
    let clock = FixedClock(now);

    for bad_seq in [0_u64, u64::MAX, i64::MAX as u64 + 1] {
        let confirm_err = confirm_transaction_anomaly(
            &ledger,
            &confirmations,
            &clock,
            bad_seq,
            TransactionAnomalyCode::ExcessiveFee,
            TransactionAnomalyStatus::ConfirmedValid,
            None,
        )
        .await
        .err()
        .unwrap_or_else(|| panic!("confirm must reject seq {bad_seq}"));
        assert!(matches!(confirm_err, AppError::InvalidQuery(_)));

        let unconfirm_err = unconfirm_transaction_anomaly(
            &confirmations,
            bad_seq,
            TransactionAnomalyCode::ExcessiveFee,
        )
        .await
        .err()
        .unwrap_or_else(|| panic!("unconfirm must reject seq {bad_seq}"));
        assert!(matches!(unconfirm_err, AppError::InvalidQuery(_)));
    }

    let missing_err = confirm_transaction_anomaly(
        &ledger,
        &confirmations,
        &clock,
        999_999,
        TransactionAnomalyCode::ExcessiveFee,
        TransactionAnomalyStatus::ConfirmedValid,
        None,
    )
    .await
    .err()
    .unwrap_or_else(|| panic!("missing seq must fail"));
    assert!(matches!(missing_err, AppError::NotFound { seq: 999_999 }));

    for forbidden_seq in [reversal.event.seq, buy_to_reverse.event.seq] {
        let err = confirm_transaction_anomaly(
            &ledger,
            &confirmations,
            &clock,
            forbidden_seq,
            TransactionAnomalyCode::ExcessiveFee,
            TransactionAnomalyStatus::ConfirmedValid,
            None,
        )
        .await
        .err()
        .unwrap_or_else(|| panic!("inactive seq {forbidden_seq} must fail"));
        assert!(matches!(err, AppError::InvalidQuery(_)));
    }

    let huge_note = "x".repeat(102_400);
    let over_limit = "y".repeat(MAX_ANOMALY_CONFIRMATION_NOTE_CHARS + 1);
    for oversized in [huge_note.as_str(), over_limit.as_str()] {
        let err = confirm_transaction_anomaly(
            &ledger,
            &confirmations,
            &clock,
            buy_active.event.seq,
            TransactionAnomalyCode::ExcessiveFee,
            TransactionAnomalyStatus::ConfirmedValid,
            Some(oversized),
        )
        .await
        .err()
        .unwrap_or_else(|| panic!("oversized note must be rejected"));
        assert!(matches!(err, AppError::InvalidQuery(_)));
    }

    let sanitized = confirm_transaction_anomaly(
        &ledger,
        &confirmations,
        &clock,
        buy_active.event.seq,
        TransactionAnomalyCode::ExcessiveFee,
        TransactionAnomalyStatus::ConfirmedValid,
        Some("ok\x00\x07\x1b\r\n\tverified"),
    )
    .await
    .unwrap_or_else(|error| panic!("control-char note sanitization failed: {error}"));
    let stored_note = sanitized
        .note
        .as_deref()
        .unwrap_or_else(|| panic!("expected sanitized note"));
    assert!(!stored_note.chars().any(char::is_control));
    assert_eq!(stored_note, "ok   verified");

    let tampered_ledger = TamperedLedgerStore;
    let tampered_err = confirm_transaction_anomaly(
        &tampered_ledger,
        &confirmations,
        &clock,
        buy_active.event.seq,
        TransactionAnomalyCode::ExcessiveFee,
        TransactionAnomalyStatus::ConfirmedValid,
        None,
    )
    .await
    .err()
    .unwrap_or_else(|| panic!("tampered ledger must fail confirm"));
    assert!(matches!(tampered_err, AppError::Tampered { .. }));

    let corrupt_anomalies = vec![
        MarketAnomaly {
            asset: "BTC".to_string(),
            day: naive_day(2026, 12, 18),
            signal: MarketAnomalySignal::AbsReturn,
            method: "dspot".to_string(),
            observed_value: f64::NAN,
            threshold_zq: 0.05,
            target_q: 0.01,
            excess_ratio: 1.5,
            direction: Some(MarketAnomalyDirection::Down),
        },
        MarketAnomaly {
            asset: "BTC".to_string(),
            day: naive_day(2026, 12, 18),
            signal: MarketAnomalySignal::AbsReturn,
            method: "spot".to_string(),
            observed_value: 0.04,
            threshold_zq: 0.05,
            target_q: 0.01,
            excess_ratio: 0.8,
            direction: Some(MarketAnomalyDirection::Up),
        },
        MarketAnomaly {
            asset: "BTC".to_string(),
            day: naive_day(2026, 12, 18),
            signal: MarketAnomalySignal::AbsReturn,
            method: "spot".to_string(),
            observed_value: 0.09,
            threshold_zq: 0.05,
            target_q: 0.01,
            excess_ratio: 1.8,
            direction: None,
        },
        MarketAnomaly {
            asset: "BTC".to_string(),
            day: naive_day(2026, 12, 18),
            signal: MarketAnomalySignal::VarianceSurprise,
            method: "dspot".to_string(),
            observed_value: 4.0,
            threshold_zq: 2.5,
            target_q: 0.01,
            excess_ratio: 1.6,
            direction: Some(MarketAnomalyDirection::Up),
        },
        MarketAnomaly {
            asset: "BTC".to_string(),
            day: naive_day(2026, 12, 18),
            signal: MarketAnomalySignal::VarianceSurprise,
            method: "rolling_zscore".to_string(),
            observed_value: 4.0,
            threshold_zq: 2.5,
            target_q: 0.01,
            excess_ratio: 1.6,
            direction: None,
        },
    ];
    let snapshots = InMemoryRiskSnapshotStore::with_market_anomalies(corrupt_anomalies);
    let prices = InMemoryPriceStore::default();
    let settings = InMemorySettingsStore::default();
    let report = anomaly_report(
        &ledger,
        &prices,
        &settings,
        &snapshots,
        &confirmations,
        &clock,
    )
    .await
    .unwrap_or_else(|error| panic!("anomaly_report failed: {error}"));
    assert!(report.market_anomalies.is_empty());

    let events_after = ledger
        .events()
        .await
        .unwrap_or_else(|error| panic!("events after failed: {error}"));
    assert_eq!(events_before, events_after);
}

#[tokio::test]
async fn swap_price_deviation_applies_each_legs_own_threshold_instead_of_only_from_asset() {
    let time = utc_time(2026, 12, 18, 12, 0, 0);
    let ledger = InMemoryLedgerStore::default();
    let salt = CounterSalt::default();
    let prices = InMemoryPriceStore::default();

    prices
        .insert_closes(
            "BTC",
            "binance",
            &[HourlyClose {
                hour_start: time,
                close: decimal("1000"),
            }],
        )
        .await
        .unwrap_or_else(|error| panic!("seed BTC price failed: {error}"));
    prices
        .insert_closes(
            "ARX",
            "coingecko",
            &[HourlyClose {
                hour_start: time,
                close: decimal("10"),
            }],
        )
        .await
        .unwrap_or_else(|error| panic!("seed ARX price failed: {error}"));

    record_event(
        &ledger,
        &FixedClock(time - Duration::hours(2)),
        &salt,
        EventDraft {
            event_type: EventType::Deposit,
            occurred_at: time - Duration::hours(2),
            asset: None,
            quantity: None,
            price_usd: None,
            amount_usd: decimal("5000"),
            fee_usd: Decimal::ZERO,
            source: MANUAL_SOURCE.to_string(),
            note: None,
            reverses_seq: None,
            to_asset: None,
            to_quantity: None,
        },
    )
    .await
    .unwrap_or_else(|error| panic!("deposit failed: {error}"));
    record_event(
        &ledger,
        &FixedClock(time - Duration::hours(1)),
        &salt,
        EventDraft {
            event_type: EventType::Buy,
            occurred_at: time - Duration::hours(1),
            asset: Some("ARX".to_string()),
            quantity: Some(decimal("200")),
            price_usd: Some(decimal("10")),
            amount_usd: decimal("2000"),
            fee_usd: Decimal::ZERO,
            source: MANUAL_SOURCE.to_string(),
            note: None,
            reverses_seq: None,
            to_asset: None,
            to_quantity: None,
        },
    )
    .await
    .unwrap_or_else(|error| panic!("buy ARX failed: {error}"));

    let swap_arx_to_btc = record_event(
        &ledger,
        &FixedClock(time),
        &salt,
        EventDraft {
            event_type: EventType::Swap,
            occurred_at: time,
            asset: Some("ARX".to_string()),
            quantity: Some(decimal("110")),
            price_usd: None,
            amount_usd: decimal("1100"),
            fee_usd: Decimal::ZERO,
            source: MANUAL_SOURCE.to_string(),
            note: None,
            reverses_seq: None,
            to_asset: Some("BTC".to_string()),
            to_quantity: Some(decimal("1")),
        },
    )
    .await
    .unwrap_or_else(|error| panic!("swap ARX->BTC failed: {error}"));

    let mut coin_ids = BTreeMap::new();
    coin_ids.insert("ARX".to_string(), "arx-token".to_string());
    let events = ledger
        .events()
        .await
        .unwrap_or_else(|error| panic!("events failed: {error}"));
    let (anomalies, _) = transaction_anomalies(&events, &prices, &coin_ids)
        .await
        .unwrap_or_else(|error| panic!("transaction_anomalies failed: {error}"));

    let flagged = anomalies.iter().any(|item| {
        item.seq == swap_arx_to_btc.event.seq && item.code == TransactionAnomalyCode::PriceDeviation
    });
    assert!(
        flagged,
        "Swap ARX->BTC with 10% BTC leg deviation must trigger BTC's 5% liquid threshold instead of ARX's 15% coin-id threshold"
    );
}

#[tokio::test]
async fn fz0_track_record_excludes_days_where_es_is_unanchored_or_anchored_late() {
    let day1 = utc_time(2026, 12, 10, 0, 0, 0);
    let day2 = day1 + Duration::days(1);
    let day3 = day2 + Duration::days(1);
    let now = utc_time(2026, 12, 19, 12, 0, 0);

    let d1_vol = build_forecast(1, "AAA", "vol_1d", "0.025000000000", day1, GENESIS_HASH);
    let d1_var = build_forecast(
        2,
        "AAA",
        "var_95_1d",
        "0.040000000000",
        day1,
        d1_vol.chain_hash,
    );
    let d1_es = build_forecast(
        3,
        "AAA",
        "es_95_1d",
        "0.060000000000",
        day1,
        d1_var.chain_hash,
    );
    let d2_vol = build_forecast(4, "AAA", "vol_1d", "0.025000000000", day2, d1_es.chain_hash);
    let d2_var = build_forecast(
        5,
        "AAA",
        "var_95_1d",
        "0.040000000000",
        day2,
        d2_vol.chain_hash,
    );
    let d2_es = build_forecast(
        6,
        "AAA",
        "es_95_1d",
        "0.060000000000",
        day2,
        d2_var.chain_hash,
    );

    let anchors = vec![
        anchor_batch(1, 1, 2, day1 + Duration::hours(1)),
        anchor_batch(2, 3, 3, day2 + Duration::hours(4)),
        anchor_batch(3, 4, 5, day2 + Duration::hours(1)),
    ];

    let forecasts =
        InMemoryForecastStore::with_forecasts(vec![d1_vol, d1_var, d1_es, d2_vol, d2_var, d2_es]);
    let ledger = InMemoryLedgerStore::default();
    let prices = InMemoryPriceStore::default();
    seed_hourly_prices(&prices, "AAA", day1 - Duration::hours(2), 96, 100, 2).await;

    let report = forecast_risk_report_with_snapshots(
        &ledger,
        &prices,
        &forecasts,
        &InMemoryRiskSnapshotStore::default(),
        &anchors,
        &FixedClock(now),
    )
    .await
    .unwrap_or_else(|error| panic!("forecast_risk_report_with_snapshots failed: {error}"));
    let track = report
        .track_record
        .iter()
        .find(|record| record.asset == "AAA")
        .unwrap_or_else(|| panic!("AAA track record missing"));
    let cov95 = track
        .coverage
        .iter()
        .find(|entry| entry.level == 95)
        .unwrap_or_else(|| panic!("expected 95% coverage from verified var_95_1d"));
    assert_eq!(cov95.observations, 2);
    assert_eq!(
        cov95.fz0_observations, 0,
        "days where es_95_1d is late or unanchored must never enter mean_fz0"
    );
    assert_eq!(cov95.mean_fz0, None);

    let full_anchors = vec![
        anchor_batch(1, 1, 3, day1 + Duration::hours(1)),
        anchor_batch(2, 4, 6, day2 + Duration::hours(1)),
    ];
    let verified_report = forecast_risk_report_with_snapshots(
        &ledger,
        &prices,
        &forecasts,
        &InMemoryRiskSnapshotStore::default(),
        &full_anchors,
        &FixedClock(now),
    )
    .await
    .unwrap_or_else(|error| panic!("verified forecast_risk_report_with_snapshots failed: {error}"));
    let verified_cov = verified_report
        .track_record
        .iter()
        .find(|record| record.asset == "AAA")
        .and_then(|record| record.coverage.iter().find(|entry| entry.level == 95))
        .unwrap_or_else(|| panic!("verified 95% coverage missing"));
    assert_eq!(verified_cov.fz0_observations, 2);
    assert!(verified_cov.mean_fz0.is_some_and(f64::is_finite));
    assert!(day3 > day2);
}
