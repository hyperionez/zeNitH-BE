use std::str::FromStr;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::Duration;

use chrono::{DateTime, Duration as ChronoDuration, TimeZone, Utc};
use ledger_app::{
    anchor_timing, forecast_risk_report, is_forecastable_asset, record_event, run_anchor_cycle,
    run_forecast_anchor_cycle, sync_forecast_assets, verify_forecast_links, AnchorConfig,
    AnchorCycleOutcome, AnchorFailureKind, AnchorKey, AnchorRecord, AnchorStatus, AnchorStore,
    AnchorTiming, AppError, Clock, ContractAddress, EventDraft, FakeChainAnchor, ForecastStore,
    HourlyClose, InMemoryAnchorStore, InMemoryForecastStore, InMemoryLedgerStore,
    InMemoryPriceStore, PriceStore, SaltSource, Sleeper, StoredForecast, FORECAST_STREAM,
    LEDGER_STREAM, MANUAL_SOURCE, MAX_FORECAST_ASSETS,
};
use ledger_core::EventType;
use ledger_hash::{
    canonical_forecast_payload, chain_hash, leaf_hash, ForecastRecord, ForecastValue, Hash,
    FORECAST_HASH_VERSION_V1, GENESIS_HASH,
};
use rust_decimal::Decimal;
use uuid::Uuid;

const TEST_CHAIN_ID: u64 = 998;
const TEST_CONTRACT_HEX: &str = "0x1111111111111111111111111111111111111111";
const TEST_RPC_URL: &str = "https://rpc.hyperliquid-testnet.example/evm";

struct FixedClock(DateTime<Utc>);

impl Clock for FixedClock {
    fn now(&self) -> DateTime<Utc> {
        self.0
    }
}

#[derive(Default)]
struct NoopSleeper;

impl Sleeper for NoopSleeper {
    async fn sleep(&self, _duration: Duration) {}
}

#[derive(Default)]
struct CounterSalt(AtomicU8);

impl SaltSource for CounterSalt {
    fn next_salt(&self) -> Result<Hash, AppError> {
        Ok([self.0.fetch_add(1, Ordering::SeqCst).wrapping_add(1); 32])
    }
}

struct ForecastSpec<'a> {
    seq: u64,
    asset: &'a str,
    target: &'a str,
    value: ForecastValue,
    valid_from: DateTime<Utc>,
    valid_to: DateTime<Utc>,
    model: &'a str,
    previous_hash: Hash,
}

fn utc_time(year: i32, month: u32, day: u32, hour: u32, minute: u32, second: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(year, month, day, hour, minute, second)
        .single()
        .unwrap_or_else(|| panic!("invalid utc timestamp"))
}

fn decimal(text: &str) -> Decimal {
    Decimal::from_str(text).unwrap_or_else(|error| panic!("invalid decimal {text}: {error}"))
}

fn contract() -> ContractAddress {
    ContractAddress::from_str(TEST_CONTRACT_HEX)
        .unwrap_or_else(|error| panic!("invalid test contract: {error}"))
}

fn anchor_config() -> AnchorConfig {
    AnchorConfig {
        rpc_url: TEST_RPC_URL.to_string(),
        chain_id: TEST_CHAIN_ID,
        contract: contract(),
        perp_indices: vec![],
    }
}

fn build_stored_forecast(spec: ForecastSpec<'_>) -> StoredForecast {
    let record = ForecastRecord {
        seq: spec.seq,
        forecast_id: Uuid::new_v4(),
        created_at: spec.valid_from + ChronoDuration::minutes(10),
        model_run_id: Uuid::new_v4(),
        asset: spec.asset.to_string(),
        target: spec.target.to_string(),
        value: spec.value,
        valid_from: spec.valid_from,
        valid_to: spec.valid_to,
    };
    let payload = canonical_forecast_payload(&record, FORECAST_HASH_VERSION_V1)
        .unwrap_or_else(|error| panic!("canonical forecast payload failed: {error}"));
    let salt_byte = u8::try_from(spec.seq % 250 + 1).unwrap_or(1);
    let salt = [salt_byte; 32];
    let leaf = leaf_hash(&salt, &payload);
    let link = chain_hash(&spec.previous_hash, &leaf);
    StoredForecast {
        record,
        hash_version: FORECAST_HASH_VERSION_V1,
        salt,
        leaf_hash: leaf,
        chain_hash: link,
        model: spec.model.to_string(),
    }
}

fn confirmed_anchor(
    stream: u8,
    batch_id: u64,
    from_seq: u64,
    to_seq: u64,
    block_time: DateTime<Utc>,
    status: AnchorStatus,
) -> AnchorRecord {
    AnchorRecord {
        key: AnchorKey {
            chain_id: TEST_CHAIN_ID,
            contract: contract(),
            stream,
            batch_id,
        },
        from_seq,
        to_seq,
        merkle_root: [1; 32],
        head_hash: [2; 32],
        tx_hash: Some([3; 32]),
        block_number: Some(100),
        block_time: Some(block_time),
        status,
        error: None,
        created_at: block_time,
    }
}

async fn seed_hourly_prices(
    prices: &InMemoryPriceStore,
    asset: &str,
    first_hour: DateTime<Utc>,
    hours: usize,
) {
    let closes: Vec<HourlyClose> = (0..hours)
        .map(|offset| {
            let offset_i64 = i64::try_from(offset).unwrap_or(0);
            let bump = if offset % 2 == 0 {
                Decimal::new(100 + (offset_i64 % 7), 0)
            } else {
                Decimal::new(98 - (offset_i64 % 5), 0)
            };
            HourlyClose {
                hour_start: first_hour + ChronoDuration::hours(offset_i64),
                close: bump,
            }
        })
        .collect();
    prices
        .insert_closes(asset, "binance", &closes)
        .await
        .unwrap_or_else(|error| panic!("seed_hourly_prices failed: {error}"));
}

#[test]
fn verify_forecast_links_rejects_every_tamper_vector() {
    let day_start = utc_time(2026, 12, 16, 0, 0, 0);
    let day_end = day_start + ChronoDuration::days(1);
    let first = build_stored_forecast(ForecastSpec {
        seq: 1,
        asset: "AAA",
        target: "vol_1d",
        value: ForecastValue::Decimal(decimal("0.025000000000")),
        valid_from: day_start,
        valid_to: day_end,
        model: "ewma",
        previous_hash: GENESIS_HASH,
    });
    let second = build_stored_forecast(ForecastSpec {
        seq: 2,
        asset: "AAA",
        target: "var_95_1d",
        value: ForecastValue::Decimal(decimal("0.041000000000")),
        valid_from: day_start,
        valid_to: day_end,
        model: "fhs_aci_ewma",
        previous_hash: first.chain_hash,
    });
    verify_forecast_links(&[first.clone(), second.clone()])
        .unwrap_or_else(|error| panic!("valid forecast chain failed: {error}"));

    let mut value_tampered = first.clone();
    value_tampered.record.value = ForecastValue::Decimal(decimal("0.099000000000"));
    assert!(matches!(
        verify_forecast_links(&[value_tampered, second.clone()]),
        Err(AppError::Tampered { seq: 1, .. })
    ));

    let mut valid_to_tampered = first.clone();
    valid_to_tampered.record.valid_to = day_end + ChronoDuration::days(5);
    assert!(matches!(
        verify_forecast_links(&[valid_to_tampered, second.clone()]),
        Err(AppError::Tampered { seq: 1, .. })
    ));

    let mut salt_tampered = first.clone();
    salt_tampered.salt[0] ^= 0xff;
    assert!(matches!(
        verify_forecast_links(&[salt_tampered, second.clone()]),
        Err(AppError::Tampered { seq: 1, .. })
    ));

    let mut chain_tampered = second.clone();
    chain_tampered.chain_hash[0] ^= 0x01;
    assert!(matches!(
        verify_forecast_links(&[first.clone(), chain_tampered]),
        Err(AppError::Tampered { seq: 2, .. })
    ));

    let mut version_tampered = first.clone();
    version_tampered.hash_version = 2;
    assert!(matches!(
        verify_forecast_links(&[version_tampered]),
        Err(AppError::Tampered { seq: 1, .. })
    ));

    let mut seq_gap = second.clone();
    seq_gap.record.seq = 3;
    assert!(matches!(
        verify_forecast_links(&[first, seq_gap]),
        Err(AppError::Tampered { seq: 3, .. })
    ));
}

#[tokio::test]
async fn tampered_forecast_blocks_stream_1_anchor_and_forecast_report() {
    let day_start = utc_time(2026, 12, 16, 0, 0, 0);
    let day_end = day_start + ChronoDuration::days(1);
    let mut tampered = build_stored_forecast(ForecastSpec {
        seq: 1,
        asset: "AAA",
        target: "vol_1d",
        value: ForecastValue::Decimal(decimal("0.025000000000")),
        valid_from: day_start,
        valid_to: day_end,
        model: "ewma",
        previous_hash: GENESIS_HASH,
    });
    tampered.record.value = ForecastValue::Decimal(decimal("0.001000000000"));

    let forecast_store = InMemoryForecastStore::with_forecasts(vec![tampered]);
    forecast_store
        .replace_forecast_assets(&["AAA".to_string()])
        .await
        .unwrap_or_else(|error| panic!("replace_forecast_assets failed: {error}"));
    let anchor_store = InMemoryAnchorStore::default();
    anchor_store
        .save_anchor_config(&anchor_config())
        .await
        .unwrap_or_else(|error| panic!("save_anchor_config failed: {error}"));
    let chain = FakeChainAnchor::new(TEST_CHAIN_ID, contract());
    let clock = FixedClock(day_start + ChronoDuration::hours(2));

    let anchor_result =
        run_forecast_anchor_cycle(&forecast_store, &anchor_store, &chain, &NoopSleeper, &clock)
            .await;
    assert!(matches!(
        anchor_result,
        Err(AppError::Anchor(failure)) if failure.kind == AnchorFailureKind::Alarm
    ));
    let batches = anchor_store
        .anchors(TEST_CHAIN_ID, contract(), FORECAST_STREAM)
        .await
        .unwrap_or_else(|error| panic!("anchors failed: {error}"));
    assert!(batches.is_empty());

    let ledger = InMemoryLedgerStore::default();
    let prices = InMemoryPriceStore::default();
    let report_result = forecast_risk_report(&ledger, &prices, &forecast_store, &[], &clock).await;
    assert!(matches!(
        report_result,
        Err(AppError::Tampered { seq: 1, .. })
    ));
}

#[tokio::test]
async fn anchor_cycles_strictly_isolate_stream_0_and_stream_1() {
    let ledger = InMemoryLedgerStore::default();
    let anchor_store = InMemoryAnchorStore::default();
    anchor_store
        .save_anchor_config(&anchor_config())
        .await
        .unwrap_or_else(|error| panic!("save_anchor_config failed: {error}"));
    let chain = FakeChainAnchor::new(TEST_CHAIN_ID, contract());
    let clock = FixedClock(utc_time(2026, 12, 16, 1, 0, 0));

    let wrong_stream = run_anchor_cycle(
        &ledger,
        &anchor_store,
        &chain,
        &NoopSleeper,
        &clock,
        FORECAST_STREAM,
    )
    .await;
    assert!(matches!(
        wrong_stream,
        Err(AppError::Anchor(failure)) if failure.kind == AnchorFailureKind::InvalidConfig
    ));

    let day_start = utc_time(2026, 12, 16, 0, 0, 0);
    let stored = build_stored_forecast(ForecastSpec {
        seq: 1,
        asset: "AAA",
        target: "vol_1d",
        value: ForecastValue::Decimal(decimal("0.025000000000")),
        valid_from: day_start,
        valid_to: day_start + ChronoDuration::days(1),
        model: "ewma",
        previous_hash: GENESIS_HASH,
    });
    let forecast_store = InMemoryForecastStore::with_forecasts(vec![stored]);
    let outcome =
        run_forecast_anchor_cycle(&forecast_store, &anchor_store, &chain, &NoopSleeper, &clock)
            .await
            .unwrap_or_else(|error| panic!("run_forecast_anchor_cycle failed: {error}"));
    assert!(matches!(
        outcome,
        AnchorCycleOutcome::Confirmed {
            batch_id: 1,
            from_seq: 1,
            to_seq: 1,
            ..
        }
    ));
    let ledger_batches = anchor_store
        .anchors(TEST_CHAIN_ID, contract(), LEDGER_STREAM)
        .await
        .unwrap_or_else(|error| panic!("anchors failed: {error}"));
    assert!(ledger_batches.is_empty());
}

#[test]
fn anchor_timing_ignores_stream_0_unconfirmed_and_treats_exact_valid_to_as_late() {
    let valid_to = utc_time(2026, 12, 17, 0, 0, 0);
    let before = valid_to - ChronoDuration::seconds(1);
    let wrong_stream = confirmed_anchor(LEDGER_STREAM, 1, 1, 10, before, AnchorStatus::Confirmed);
    let pending = confirmed_anchor(FORECAST_STREAM, 2, 1, 10, before, AnchorStatus::Pending);
    let submitted = confirmed_anchor(FORECAST_STREAM, 3, 1, 10, before, AnchorStatus::Submitted);
    let failed = confirmed_anchor(FORECAST_STREAM, 4, 1, 10, before, AnchorStatus::Failed);

    assert_eq!(
        anchor_timing(1, valid_to, &[wrong_stream, pending, submitted, failed]),
        AnchorTiming::Pending
    );

    let at_boundary =
        confirmed_anchor(FORECAST_STREAM, 5, 1, 10, valid_to, AnchorStatus::Confirmed);
    assert_eq!(
        anchor_timing(1, valid_to, &[at_boundary]),
        AnchorTiming::AfterEnd {
            block_time: valid_to
        }
    );

    let valid_before = confirmed_anchor(FORECAST_STREAM, 6, 1, 10, before, AnchorStatus::Confirmed);
    assert_eq!(
        anchor_timing(1, valid_to, &[valid_before]),
        AnchorTiming::BeforeEnd { block_time: before }
    );
}

#[tokio::test]
async fn sync_forecast_assets_filters_stablecoins_cash_and_invalid_symbols_without_leaking_amounts()
{
    let ledger = InMemoryLedgerStore::default();
    let salt = CounterSalt::default();
    let base_time = utc_time(2026, 12, 1, 0, 0, 0);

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
            amount_usd: decimal("50000"),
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

    for (offset, asset) in ["AAA", "USDC", "牛来", "BBB"].into_iter().enumerate() {
        let occurred = base_time + ChronoDuration::hours(i64::try_from(offset + 1).unwrap_or(1));
        record_event(
            &ledger,
            &FixedClock(occurred),
            &salt,
            EventDraft {
                event_type: EventType::Buy,
                occurred_at: occurred,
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

    let forecast_store = InMemoryForecastStore::default();
    let synced = sync_forecast_assets(&ledger, &forecast_store)
        .await
        .unwrap_or_else(|error| panic!("sync_forecast_assets failed: {error}"));
    assert_eq!(synced, vec!["AAA".to_string(), "BBB".to_string()]);
    assert_eq!(
        forecast_store
            .forecast_assets()
            .await
            .unwrap_or_else(|error| panic!("forecast_assets failed: {error}")),
        vec!["AAA".to_string(), "BBB".to_string()]
    );
    assert!(!is_forecastable_asset("USDT"));
    assert!(!is_forecastable_asset("USDC"));
    assert!(!is_forecastable_asset("FDUSD"));
    assert!(!is_forecastable_asset("DAI"));
    assert!(!is_forecastable_asset("TUSD"));
    assert!(!is_forecastable_asset("BUSD"));
    assert!(!is_forecastable_asset("牛来"));
    assert!(!is_forecastable_asset("AAA'; DROP TABLE forecasts;--"));
    assert!(forecast_store
        .replace_forecast_assets(
            &(0..=MAX_FORECAST_ASSETS)
                .map(|index| format!("C{index}"))
                .collect::<Vec<_>>()
        )
        .await
        .is_err());
}

#[tokio::test]
async fn weird_forecast_values_and_long_model_names_never_panic_in_report() {
    let day_start = utc_time(2026, 12, 16, 0, 0, 0);
    let day_end = day_start + ChronoDuration::days(1);
    let long_model = "m".repeat(256);

    let first = build_stored_forecast(ForecastSpec {
        seq: 1,
        asset: "AAA",
        target: "vol_1d",
        value: ForecastValue::Label("high_vol".to_string()),
        valid_from: day_start,
        valid_to: day_end,
        model: &long_model,
        previous_hash: GENESIS_HASH,
    });
    let second = build_stored_forecast(ForecastSpec {
        seq: 2,
        asset: "BBB",
        target: "vol_1d",
        value: ForecastValue::Decimal(decimal("0.025000000000")),
        valid_from: day_start,
        valid_to: day_end,
        model: &long_model,
        previous_hash: first.chain_hash,
    });
    let third = build_stored_forecast(ForecastSpec {
        seq: 3,
        asset: "BBB",
        target: "var_95_1d",
        value: ForecastValue::Label("elevated".to_string()),
        valid_from: day_start,
        valid_to: day_end,
        model: &long_model,
        previous_hash: second.chain_hash,
    });

    let forecast_store = InMemoryForecastStore::with_forecasts(vec![first, second, third]);
    forecast_store
        .replace_forecast_assets(&["AAA".to_string(), "BBB".to_string()])
        .await
        .unwrap_or_else(|error| panic!("replace_forecast_assets failed: {error}"));
    let ledger = InMemoryLedgerStore::default();
    let prices = InMemoryPriceStore::default();
    let clock = FixedClock(day_start + ChronoDuration::hours(3));

    let report = forecast_risk_report(&ledger, &prices, &forecast_store, &[], &clock)
        .await
        .unwrap_or_else(|error| panic!("forecast_risk_report failed: {error}"));
    assert_eq!(report.missing_assets, vec!["AAA".to_string()]);
    assert_eq!(report.assets.len(), 1);
    assert_eq!(report.assets[0].asset, "BBB");
    assert_eq!(report.assets[0].levels[0].value_at_risk, None);
}

#[tokio::test]
async fn track_record_coverage_excludes_post_hoc_unanchored_or_late_var_forecasts() {
    let day1 = utc_time(2026, 12, 10, 0, 0, 0);
    let day2 = day1 + ChronoDuration::days(1);
    let day3 = day2 + ChronoDuration::days(1);
    let now = utc_time(2026, 12, 16, 12, 0, 0);

    let vol_day1 = build_stored_forecast(ForecastSpec {
        seq: 1,
        asset: "AAA",
        target: "vol_1d",
        value: ForecastValue::Decimal(decimal("0.025000000000")),
        valid_from: day1,
        valid_to: day2,
        model: "ewma",
        previous_hash: GENESIS_HASH,
    });
    let vol_day2 = build_stored_forecast(ForecastSpec {
        seq: 2,
        asset: "AAA",
        target: "vol_1d",
        value: ForecastValue::Decimal(decimal("0.025000000000")),
        valid_from: day2,
        valid_to: day3,
        model: "ewma",
        previous_hash: vol_day1.chain_hash,
    });
    let late_var_day1 = build_stored_forecast(ForecastSpec {
        seq: 3,
        asset: "AAA",
        target: "var_95_1d",
        value: ForecastValue::Decimal(decimal("0.500000000000")),
        valid_from: day1,
        valid_to: day2,
        model: "fhs_aci_ewma",
        previous_hash: vol_day2.chain_hash,
    });
    let unanchored_var_day2 = build_stored_forecast(ForecastSpec {
        seq: 4,
        asset: "AAA",
        target: "var_95_1d",
        value: ForecastValue::Decimal(decimal("0.500000000000")),
        valid_from: day2,
        valid_to: day3,
        model: "fhs_aci_ewma",
        previous_hash: late_var_day1.chain_hash,
    });

    let anchors = vec![
        confirmed_anchor(
            FORECAST_STREAM,
            1,
            1,
            1,
            day1 + ChronoDuration::hours(1),
            AnchorStatus::Confirmed,
        ),
        confirmed_anchor(
            FORECAST_STREAM,
            2,
            2,
            2,
            day2 + ChronoDuration::hours(1),
            AnchorStatus::Confirmed,
        ),
        confirmed_anchor(
            FORECAST_STREAM,
            3,
            3,
            3,
            day2 + ChronoDuration::hours(6),
            AnchorStatus::Confirmed,
        ),
    ];

    let forecast_store = InMemoryForecastStore::with_forecasts(vec![
        vol_day1,
        vol_day2,
        late_var_day1,
        unanchored_var_day2,
    ]);
    let ledger = InMemoryLedgerStore::default();
    let prices = InMemoryPriceStore::default();
    seed_hourly_prices(&prices, "AAA", day1 - ChronoDuration::hours(2), 72).await;

    let report = forecast_risk_report(
        &ledger,
        &prices,
        &forecast_store,
        &anchors,
        &FixedClock(now),
    )
    .await
    .unwrap_or_else(|error| panic!("forecast_risk_report failed: {error}"));
    let track = report
        .track_record
        .iter()
        .find(|record| record.asset == "AAA")
        .unwrap_or_else(|| panic!("AAA track record missing"));
    assert!(
        track.coverage.is_empty(),
        "post-hoc late or unanchored var_95_1d rows must never be counted as verified coverage: {:?}",
        track.coverage
    );
}

#[tokio::test]
async fn forecast_risk_report_survives_non_hour_aligned_ml_timestamps_without_dos() {
    let skewed_start = utc_time(2026, 12, 10, 0, 0, 1);
    let skewed_end = skewed_start + ChronoDuration::days(1);
    let now = utc_time(2026, 12, 16, 12, 0, 0);

    let skewed = build_stored_forecast(ForecastSpec {
        seq: 1,
        asset: "AAA",
        target: "vol_1d",
        value: ForecastValue::Decimal(decimal("0.025000000000")),
        valid_from: skewed_start,
        valid_to: skewed_end,
        model: "ewma",
        previous_hash: GENESIS_HASH,
    });

    let forecast_store = InMemoryForecastStore::with_forecasts(vec![skewed]);
    let ledger = InMemoryLedgerStore::default();
    let prices = InMemoryPriceStore::default();
    seed_hourly_prices(&prices, "AAA", utc_time(2026, 12, 9, 22, 0, 0), 48).await;

    let report = forecast_risk_report(&ledger, &prices, &forecast_store, &[], &FixedClock(now))
        .await
        .unwrap_or_else(|error| {
            panic!("non-hour-aligned ML row must not permanently DoS forecast_risk_report: {error}")
        });
    assert_eq!(report.forecast_count, 1);
}

#[tokio::test]
async fn track_record_rejects_inflated_valid_to_anchored_after_realized_day_ended() {
    let day1 = utc_time(2026, 12, 10, 0, 0, 0);
    let forged_valid_to = day1 + ChronoDuration::days(5);
    let anchored_days_late = day1 + ChronoDuration::days(4);
    let now = utc_time(2026, 12, 16, 12, 0, 0);

    let forged_vol = build_stored_forecast(ForecastSpec {
        seq: 1,
        asset: "AAA",
        target: "vol_1d",
        value: ForecastValue::Decimal(decimal("0.025000000000")),
        valid_from: day1,
        valid_to: forged_valid_to,
        model: "ewma",
        previous_hash: GENESIS_HASH,
    });
    let forged_var = build_stored_forecast(ForecastSpec {
        seq: 2,
        asset: "AAA",
        target: "var_95_1d",
        value: ForecastValue::Decimal(decimal("0.500000000000")),
        valid_from: day1,
        valid_to: forged_valid_to,
        model: "fhs_aci_ewma",
        previous_hash: forged_vol.chain_hash,
    });
    let anchors = vec![confirmed_anchor(
        FORECAST_STREAM,
        1,
        1,
        2,
        anchored_days_late,
        AnchorStatus::Confirmed,
    )];

    let forecast_store = InMemoryForecastStore::with_forecasts(vec![forged_vol, forged_var]);
    let ledger = InMemoryLedgerStore::default();
    let prices = InMemoryPriceStore::default();
    seed_hourly_prices(&prices, "AAA", day1 - ChronoDuration::hours(2), 48).await;

    let report = forecast_risk_report(
        &ledger,
        &prices,
        &forecast_store,
        &anchors,
        &FixedClock(now),
    )
    .await
    .unwrap_or_else(|error| panic!("forecast_risk_report failed: {error}"));
    let verified_days = report
        .track_record
        .iter()
        .find(|record| record.asset == "AAA")
        .map_or(0, |record| record.verified_days);
    assert_eq!(
        verified_days, 0,
        "a 1-day forecast anchored 4 days after the realized day ended must never be verified via inflated valid_to"
    );
}

#[tokio::test]
async fn track_record_does_not_fabricate_zero_volatility_for_label_vol_1d() {
    let day1 = utc_time(2026, 12, 10, 0, 0, 0);
    let day2 = day1 + ChronoDuration::days(1);
    let now = utc_time(2026, 12, 16, 12, 0, 0);

    let label_vol = build_stored_forecast(ForecastSpec {
        seq: 1,
        asset: "AAA",
        target: "vol_1d",
        value: ForecastValue::Label("high_vol".to_string()),
        valid_from: day1,
        valid_to: day2,
        model: "ewma",
        previous_hash: GENESIS_HASH,
    });

    let forecast_store = InMemoryForecastStore::with_forecasts(vec![label_vol]);
    let ledger = InMemoryLedgerStore::default();
    let prices = InMemoryPriceStore::default();
    seed_hourly_prices(&prices, "AAA", day1 - ChronoDuration::hours(2), 48).await;

    let report = forecast_risk_report(&ledger, &prices, &forecast_store, &[], &FixedClock(now))
        .await
        .unwrap_or_else(|error| panic!("forecast_risk_report failed: {error}"));
    let has_zero_fabricated_day = report
        .track_record
        .iter()
        .flat_map(|record| &record.days)
        .any(|day| day.forecast_volatility == 0.0);
    assert!(
        !has_zero_fabricated_day,
        "label vol_1d must not fabricate 0.0 forecast_volatility in track record"
    );
}
