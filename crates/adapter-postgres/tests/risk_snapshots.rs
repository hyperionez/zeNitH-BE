use chrono::{Duration, NaiveDate, TimeZone, Utc};
use ledger_app::{
    anomaly_report, confirm_transaction_anomaly, list_transaction_anomaly_confirmations,
    record_event, unconfirm_transaction_anomaly, Clock, CorrelationSnapshot, EventDraft,
    MarketAnomaly, MarketAnomalyDirection, MarketAnomalySignal, MultivariateFhsMode, RegimeLabel,
    RegimeSnapshot, RiskSnapshotStore, SaltSource, SnapshotAssetTier, TransactionAnomalyCode,
    TransactionAnomalyConfirmation, TransactionAnomalyConfirmationStore, TransactionAnomalyStatus,
};
use ledger_core::EventType;
use rust_decimal::Decimal;
use sqlx::PgPool;
use std::str::FromStr;
use uuid::Uuid;

mod common;

use common::TestDatabase;

struct FixedClock(chrono::DateTime<Utc>);

impl Clock for FixedClock {
    fn now(&self) -> chrono::DateTime<Utc> {
        self.0
    }
}

struct FixedSalt;

impl SaltSource for FixedSalt {
    fn next_salt(&self) -> Result<[u8; 32], ledger_app::AppError> {
        Ok([7_u8; 32])
    }
}

fn decimal(text: &str) -> Decimal {
    Decimal::from_str(text).unwrap_or_else(|error| panic!("invalid decimal {text}: {error}"))
}

fn utc(
    year: i32,
    month: u32,
    day: u32,
    hour: u32,
    minute: u32,
    second: u32,
) -> chrono::DateTime<Utc> {
    Utc.with_ymd_and_hms(year, month, day, hour, minute, second)
        .single()
        .unwrap_or_else(|| panic!("invalid datetime"))
}

fn day(year: i32, month: u32, day_num: u32) -> NaiveDate {
    NaiveDate::from_ymd_opt(year, month, day_num).unwrap_or_else(|| panic!("invalid date"))
}

async fn insert_model_run(pool: &PgPool, task: &str, model: &str, asset: &str) -> Uuid {
    let run_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO model_runs \
         (run_id, task, model, asset, horizon_days, params, data_snapshot, git_commit, metrics, champion) \
         VALUES ($1, $2, $3, $4, 1, '{}'::jsonb, $5, 'test7c', '{}'::jsonb, TRUE)",
    )
    .bind(run_id)
    .bind(task)
    .bind(model)
    .bind(asset)
    .bind(vec![3_u8; 32])
    .execute(pool)
    .await
    .unwrap_or_else(|error| panic!("insert model_run failed: {error}"));
    run_id
}

#[tokio::test]
async fn migrations_0017_to_0020_round_trip_snapshots_and_confirmations() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };

    let versions = database
        .store
        .applied_versions()
        .await
        .unwrap_or_else(|error| panic!("applied_versions failed: {error}"));
    assert_eq!(versions.last().copied(), Some(21));

    let cov_run = insert_model_run(&database.pool, "covariance", "dcc_garch_lw_cc", "MARKET").await;
    let d1 = day(2026, 12, 18);
    let d2 = day(2026, 12, 19);

    sqlx::query(
        "INSERT INTO correlation_snapshots \
         (snapshot_id, as_of_date, model_run_id, method, assets, asset_tiers, matrix_upper, fallback_reason, metadata) \
         VALUES ($1, $2, $3, 'lw_cc', $4, $5, $6, NULL, '{\"fhs_mode\": \"direct\"}'::jsonb)",
    )
    .bind(Uuid::new_v4())
    .bind(d1)
    .bind(cov_run)
    .bind(vec!["BTC".to_string(), "ETH".to_string()])
    .bind(vec!["core".to_string(), "core".to_string()])
    .bind(vec![0.62_f64])
    .execute(&database.pool)
    .await
    .unwrap_or_else(|error| panic!("insert corr d1 failed: {error}"));

    sqlx::query(
        "INSERT INTO correlation_snapshots \
         (snapshot_id, as_of_date, model_run_id, method, assets, asset_tiers, matrix_upper, fallback_reason, metadata) \
         VALUES ($1, $2, $3, 'dcc_garch_lw_cc', $4, $5, $6, NULL, '{\"fhs_mode\": \"cholesky_recolored\"}'::jsonb)",
    )
    .bind(Uuid::new_v4())
    .bind(d2)
    .bind(cov_run)
    .bind(vec!["BTC".to_string(), "ETH".to_string(), "SOL".to_string()])
    .bind(vec![
        "core".to_string(),
        "core".to_string(),
        "short_history".to_string(),
    ])
    .bind(vec![0.71_f64, 0.45_f64, 0.52_f64])
    .execute(&database.pool)
    .await
    .unwrap_or_else(|error| panic!("insert corr d2 failed: {error}"));

    assert!(sqlx::query(
        "INSERT INTO correlation_snapshots \
             (snapshot_id, as_of_date, model_run_id, method, assets, asset_tiers, matrix_upper) \
             VALUES ($1, $2, $3, 'lw_cc', ARRAY['ETH','BTC'], ARRAY['core','core'], ARRAY[0.5])",
    )
    .bind(Uuid::new_v4())
    .bind(day(2026, 12, 20))
    .bind(cov_run)
    .execute(&database.pool)
    .await
    .is_err());

    let latest_d1 = database
        .store
        .latest_correlation_snapshot(d1)
        .await
        .unwrap_or_else(|error| panic!("latest d1 failed: {error}"))
        .unwrap_or_else(|| panic!("missing corr d1"));
    assert_eq!(latest_d1.as_of_date, d1);
    assert_eq!(latest_d1.fhs_mode, MultivariateFhsMode::Direct);

    let latest_d2 = database
        .store
        .latest_correlation_snapshot(day(2026, 12, 20))
        .await
        .unwrap_or_else(|error| panic!("latest d2 failed: {error}"))
        .unwrap_or_else(|| panic!("missing corr d2"));
    assert_eq!(
        latest_d2,
        CorrelationSnapshot {
            as_of_date: d2,
            method: "dcc_garch_lw_cc".to_string(),
            assets: vec!["BTC".to_string(), "ETH".to_string(), "SOL".to_string()],
            asset_tiers: vec![
                SnapshotAssetTier::Core,
                SnapshotAssetTier::Core,
                SnapshotAssetTier::ShortHistory,
            ],
            matrix_upper: vec![0.71, 0.45, 0.52],
            fhs_mode: MultivariateFhsMode::CholeskyRecolored,
            fallback_reason: None,
        }
    );

    let regime_run = insert_model_run(&database.pool, "regime", "jump_model_k2", "BTC").await;
    for (as_of, label, prob) in [(d1, "calm", 0.12_f64), (d2, "stress", 0.94_f64)] {
        sqlx::query(
            "INSERT INTO regime_snapshots \
             (snapshot_id, as_of_date, asset, model_run_id, method, state_count, state_label, stress_prob, state_probs, jump_penalty) \
             VALUES ($1, $2, 'BTC', $3, 'jump_model_k2', 2, $4, $5, $6, 25.0)",
        )
        .bind(Uuid::new_v4())
        .bind(as_of)
        .bind(regime_run)
        .bind(label)
        .bind(prob)
        .bind(serde_json::json!({ "calm": 1.0 - prob, "stress": prob }))
        .execute(&database.pool)
        .await
        .unwrap_or_else(|error| panic!("insert regime failed: {error}"));
    }
    let regime_hist = database
        .store
        .regime_history("BTC", d1, d2)
        .await
        .unwrap_or_else(|error| panic!("regime_history failed: {error}"));
    assert_eq!(
        regime_hist,
        vec![
            RegimeSnapshot {
                as_of_date: d1,
                asset: "BTC".to_string(),
                method: "jump_model_k2".to_string(),
                state_count: 2,
                state_label: RegimeLabel::Calm,
                stress_prob: 0.12,
                jump_penalty: Some(25.0),
            },
            RegimeSnapshot {
                as_of_date: d2,
                asset: "BTC".to_string(),
                method: "jump_model_k2".to_string(),
                state_count: 2,
                state_label: RegimeLabel::Stress,
                stress_prob: 0.94,
                jump_penalty: Some(25.0),
            },
        ]
    );

    let anomaly_run = insert_model_run(&database.pool, "market_anomaly", "spot_dspot", "BTC").await;
    sqlx::query(
        "INSERT INTO market_anomalies \
         (anomaly_id, asset, day, signal, method, observed_value, threshold_zq, target_q, excess_ratio, direction, model_run_id) \
         VALUES ($1, 'BTC', $2, 'abs_return', 'dspot', 0.12, 0.08, 0.01, 1.5, 'down', $3), \
                ($4, 'BTC', $2, 'variance_surprise', 'spot', 9.0, 4.5, 0.01, 2.0, NULL, $3)",
    )
    .bind(Uuid::new_v4())
    .bind(d2)
    .bind(anomaly_run)
    .bind(Uuid::new_v4())
    .execute(&database.pool)
    .await
    .unwrap_or_else(|error| panic!("insert market_anomalies failed: {error}"));

    assert!(
        sqlx::query(
            "INSERT INTO market_anomalies \
             (anomaly_id, asset, day, signal, method, observed_value, threshold_zq, target_q, excess_ratio, direction, model_run_id) \
             VALUES ($1, 'ETH', $2, 'variance_surprise', 'spot', 9.0, 4.5, 0.01, 2.0, 'up', $3)",
        )
        .bind(Uuid::new_v4())
        .bind(d2)
        .bind(anomaly_run)
        .execute(&database.pool)
        .await
        .is_err()
    );

    let market_rows = database
        .store
        .market_anomalies(d1, d2)
        .await
        .unwrap_or_else(|error| panic!("market_anomalies failed: {error}"));
    assert_eq!(
        market_rows,
        vec![
            MarketAnomaly {
                asset: "BTC".to_string(),
                day: d2,
                signal: MarketAnomalySignal::AbsReturn,
                method: "dspot".to_string(),
                observed_value: 0.12,
                threshold_zq: 0.08,
                target_q: 0.01,
                excess_ratio: 1.5,
                direction: Some(MarketAnomalyDirection::Down),
            },
            MarketAnomaly {
                asset: "BTC".to_string(),
                day: d2,
                signal: MarketAnomalySignal::VarianceSurprise,
                method: "spot".to_string(),
                observed_value: 9.0,
                threshold_zq: 4.5,
                target_q: 0.01,
                excess_ratio: 2.0,
                direction: None,
            },
        ]
    );

    let t0 = utc(2026, 12, 18, 12, 0, 0);
    let clock_1 = FixedClock(utc(2026, 12, 19, 10, 0, 0));
    record_event(
        &database.store,
        &clock_1,
        &FixedSalt,
        EventDraft {
            event_type: EventType::Deposit,
            asset: None,
            quantity: None,
            price_usd: None,
            amount_usd: decimal("10000"),
            fee_usd: Decimal::ZERO,
            note: None,
            reverses_seq: None,
            occurred_at: t0 - Duration::hours(1),
            source: "manual".to_string(),
            to_asset: None,
            to_quantity: None,
        },
    )
    .await
    .unwrap_or_else(|error| panic!("deposit failed: {error:?}"));
    let buy = record_event(
        &database.store,
        &clock_1,
        &FixedSalt,
        EventDraft {
            event_type: EventType::Buy,
            asset: Some("BTC".to_string()),
            quantity: Some(decimal("1")),
            price_usd: Some(decimal("100")),
            amount_usd: decimal("100"),
            fee_usd: decimal("5"),
            note: None,
            reverses_seq: None,
            occurred_at: t0,
            source: "manual".to_string(),
            to_asset: None,
            to_quantity: None,
        },
    )
    .await
    .unwrap_or_else(|error| panic!("buy failed: {error:?}"));

    let first = confirm_transaction_anomaly(
        &database.store,
        &database.store,
        &clock_1,
        buy.event.seq,
        TransactionAnomalyCode::ExcessiveFee,
        TransactionAnomalyStatus::ConfirmedValid,
        Some("ok"),
    )
    .await
    .unwrap_or_else(|error| panic!("confirm 1 failed: {error:?}"));

    let clock_2 = FixedClock(utc(2026, 12, 19, 10, 5, 0));
    let duplicate = confirm_transaction_anomaly(
        &database.store,
        &database.store,
        &clock_2,
        buy.event.seq,
        TransactionAnomalyCode::ExcessiveFee,
        TransactionAnomalyStatus::ConfirmedValid,
        Some("ok"),
    )
    .await
    .unwrap_or_else(|error| panic!("confirm duplicate failed: {error:?}"));
    assert_eq!(duplicate, first);

    let clock_backwards = FixedClock(utc(2026, 12, 19, 9, 0, 0));
    let backwards = database
        .store
        .upsert_confirmation(&TransactionAnomalyConfirmation {
            seq: buy.event.seq,
            code: TransactionAnomalyCode::ExcessiveFee,
            status: TransactionAnomalyStatus::NeedsReversal,
            note: Some("ubah status saat jam mundur".to_string()),
            created_at: clock_backwards.now(),
            updated_at: clock_backwards.now(),
        })
        .await
        .unwrap_or_else(|error| panic!("backwards upsert failed: {error:?}"));
    assert_eq!(backwards.created_at, first.created_at);
    assert_eq!(backwards.updated_at, first.updated_at);
    assert_eq!(backwards.status, TransactionAnomalyStatus::NeedsReversal);

    let report = anomaly_report(
        &database.store,
        &database.store,
        &database.store,
        &database.store,
        &database.store,
        &clock_2,
    )
    .await
    .unwrap_or_else(|error| panic!("anomaly_report failed: {error:?}"));
    assert_eq!(report.needs_reversal_count, 1);
    assert_eq!(report.market_anomalies.len(), 2);

    let listed = list_transaction_anomaly_confirmations(&database.store)
        .await
        .unwrap_or_else(|error| panic!("list confirmations failed: {error:?}"));
    assert_eq!(listed.len(), 1);

    let padded_over_500 = format!(" {} ", "x".repeat(499));
    assert!(
        sqlx::query(
            "UPDATE transaction_anomaly_confirmations SET note = $1 WHERE event_seq = $2 AND anomaly_code = 'excessive_fee'",
        )
        .bind(padded_over_500)
        .bind(i64::try_from(buy.event.seq).unwrap_or(i64::MAX))
        .execute(&database.pool)
        .await
        .is_err()
    );
    assert!(
        sqlx::query(
            "UPDATE transaction_anomaly_confirmations SET note = $1 WHERE event_seq = $2 AND anomaly_code = 'excessive_fee'",
        )
        .bind("bad\nline")
        .bind(i64::try_from(buy.event.seq).unwrap_or(i64::MAX))
        .execute(&database.pool)
        .await
        .is_err()
    );

    assert!(unconfirm_transaction_anomaly(
        &database.store,
        buy.event.seq,
        TransactionAnomalyCode::ExcessiveFee,
    )
    .await
    .unwrap_or_else(|error| panic!("delete 1 failed: {error:?}")));
    assert!(!unconfirm_transaction_anomaly(
        &database.store,
        buy.event.seq,
        TransactionAnomalyCode::ExcessiveFee,
    )
    .await
    .unwrap_or_else(|error| panic!("delete 2 failed: {error:?}")));

    database.drop_database().await;
}
