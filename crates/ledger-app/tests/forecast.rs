use std::str::FromStr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration as StdDuration;

use analytics::forecast_risk::{
    aligned_ewma_standardized_residuals, average_fz0_loss, correlation_matrix, coverage_test,
    portfolio_forecast_variance,
};
use analytics::risk_attribution::{multivariate_filtered_var_es, MultivariateFhsMode};
use chrono::{DateTime, Duration, NaiveDate, TimeZone, Utc};
use ledger_app::{
    anchor_timing, forecast_risk_attribution, forecast_risk_report,
    forecast_risk_report_with_snapshots, is_forecastable_asset, market_regime, record_event,
    run_anchor_cycle, run_forecast_anchor_cycle, sync_forecast_assets, verify_forecast_links,
    AnchorConfig, AnchorCycleOutcome, AnchorFailureKind, AnchorKey, AnchorRecord, AnchorStatus,
    AnchorStore, AnchorTiming, AppError, CachedLedgerStore, Clock, ContractAddress,
    CorrelationSnapshot, CorrelationSource, EventDraft, FakeChainAnchor, ForecastStore,
    HourlyClose, InMemoryAnchorStore, InMemoryForecastStore, InMemoryLedgerStore,
    InMemoryPriceStore, InMemoryRiskSnapshotStore, PriceStore, RegimeLabel, RegimeSnapshot,
    SaltSource, Sleeper, SnapshotAssetTier, StoredForecast, Undefined, FORECAST_STREAM,
    LEDGER_STREAM, MAX_FORECAST_ASSETS, SHORT_HISTORY_MODEL, STABLE_ASSETS,
};
use ledger_core::EventType;
use ledger_hash::{
    canonical_forecast_payload, chain_hash, leaf_hash, ForecastRecord, ForecastValue, Hash,
    FORECAST_HASH_VERSION_V1, GENESIS_HASH,
};
use rust_decimal::Decimal;
use uuid::Uuid;

const TEST_CHAIN_ID: u64 = 998;
const TEST_RPC_URL: &str = "https://rpc.example.test/evm";
const TEST_CONTRACT: &str = "0x1111111111111111111111111111111111111111";

struct FixedClock(DateTime<Utc>);

impl Clock for FixedClock {
    fn now(&self) -> DateTime<Utc> {
        self.0
    }
}

struct FixedSalt;

impl SaltSource for FixedSalt {
    fn next_salt(&self) -> Result<Hash, AppError> {
        Ok([11; 32])
    }
}

struct NoSleep;

impl Sleeper for NoSleep {
    async fn sleep(&self, _duration: StdDuration) {}
}

fn decimal(text: &str) -> Decimal {
    Decimal::from_str(text).unwrap_or_else(|error| panic!("invalid decimal {text}: {error}"))
}

fn utc(year: i32, month: u32, day: u32, hour: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(year, month, day, hour, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("invalid datetime"))
}

fn contract() -> ContractAddress {
    TEST_CONTRACT
        .parse()
        .unwrap_or_else(|error| panic!("invalid contract: {error:?}"))
}

fn anchor_config() -> AnchorConfig {
    AnchorConfig {
        rpc_url: TEST_RPC_URL.to_string(),
        chain_id: TEST_CHAIN_ID,
        contract: contract(),
        perp_indices: vec![],
    }
}

type ForecastSpec<'a> = (
    &'a str,
    &'a str,
    ForecastValue,
    DateTime<Utc>,
    DateTime<Utc>,
    &'a str,
);

fn build_stored_forecasts(items: Vec<ForecastSpec<'_>>) -> Vec<StoredForecast> {
    let mut previous = GENESIS_HASH;
    let mut stored = Vec::with_capacity(items.len());
    for (index, (asset, target, value, valid_from, valid_to, model)) in
        items.into_iter().enumerate()
    {
        let seq = u64::try_from(index + 1).unwrap_or(u64::MAX);
        let record = ForecastRecord {
            seq,
            forecast_id: Uuid::from_u128(u128::from(seq) + 1000),
            created_at: valid_from + Duration::minutes(10),
            model_run_id: Uuid::from_u128(u128::from(seq) + 2000),
            asset: asset.to_string(),
            target: target.to_string(),
            value,
            valid_from,
            valid_to,
        };
        let payload = canonical_forecast_payload(&record, FORECAST_HASH_VERSION_V1)
            .unwrap_or_else(|error| panic!("payload failed: {error}"));
        let salt = [u8::try_from((seq % 250) + 1).unwrap_or(1); 32];
        let leaf = leaf_hash(&salt, &payload);
        let link = chain_hash(&previous, &leaf);
        previous = link;
        stored.push(StoredForecast {
            record,
            hash_version: FORECAST_HASH_VERSION_V1,
            salt,
            leaf_hash: leaf,
            chain_hash: link,
            model: model.to_string(),
        });
    }
    stored
}

fn make_anchor_record(
    stream: u8,
    batch_id: u64,
    from_seq: u64,
    to_seq: u64,
    status: AnchorStatus,
    block_time: Option<DateTime<Utc>>,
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
        merkle_root: [3; 32],
        head_hash: [4; 32],
        tx_hash: Some([5; 32]),
        block_number: Some(100),
        block_time,
        status,
        error: None,
        created_at: utc(2026, 12, 16, 1),
    }
}

fn cash_draft(amount: &str, occurred_at: DateTime<Utc>) -> EventDraft {
    EventDraft {
        event_type: EventType::Deposit,
        asset: None,
        quantity: None,
        price_usd: None,
        amount_usd: decimal(amount),
        fee_usd: Decimal::ZERO,
        note: None,
        reverses_seq: None,
        occurred_at,
        source: "manual".to_string(),
        to_asset: None,
        to_quantity: None,
    }
}

fn trade_draft(
    event_type: EventType,
    asset: &str,
    quantity: &str,
    price: &str,
    occurred_at: DateTime<Utc>,
) -> EventDraft {
    let quantity_dec = decimal(quantity);
    let price_dec = decimal(price);
    EventDraft {
        event_type,
        asset: Some(asset.to_string()),
        quantity: Some(quantity_dec),
        price_usd: Some(price_dec),
        amount_usd: quantity_dec * price_dec,
        fee_usd: Decimal::ZERO,
        note: None,
        reverses_seq: None,
        occurred_at,
        source: "manual".to_string(),
        to_asset: None,
        to_quantity: None,
    }
}

struct CountingForecastStore {
    inner: InMemoryForecastStore,
    replace_calls: AtomicUsize,
}

impl CountingForecastStore {
    fn new() -> Self {
        Self {
            inner: InMemoryForecastStore::default(),
            replace_calls: AtomicUsize::new(0),
        }
    }
}

impl ForecastStore for CountingForecastStore {
    async fn load_forecasts(&self) -> Result<Vec<StoredForecast>, AppError> {
        self.inner.load_forecasts().await
    }

    async fn forecast_assets(&self) -> Result<Vec<String>, AppError> {
        self.inner.forecast_assets().await
    }

    async fn replace_forecast_assets(&self, assets: &[String]) -> Result<(), AppError> {
        self.replace_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.replace_forecast_assets(assets).await
    }
}

#[test]
fn verify_forecast_links_accepts_valid_chain_and_detects_seq_hash_and_version_tampering() {
    assert!(verify_forecast_links(&[]).is_ok());

    let day1 = utc(2026, 12, 16, 0);
    let day2 = utc(2026, 12, 17, 0);
    let valid = build_stored_forecasts(vec![
        (
            "BTC",
            "vol_1d",
            ForecastValue::Decimal(decimal("0.035000000000")),
            day1,
            day2,
            "har_rv",
        ),
        (
            "BTC",
            "regime",
            ForecastValue::Label("high_vol".to_string()),
            day1,
            day2,
            "hmm",
        ),
    ]);
    assert!(verify_forecast_links(&valid).is_ok());

    let mut skipped_seq = valid.clone();
    skipped_seq[1].record.seq = 3;
    assert!(matches!(
        verify_forecast_links(&skipped_seq),
        Err(AppError::Tampered { seq: 3, .. })
    ));

    let mut bad_leaf = valid.clone();
    bad_leaf[0].leaf_hash[0] ^= 0xff;
    assert!(matches!(
        verify_forecast_links(&bad_leaf),
        Err(AppError::Tampered { seq: 1, .. })
    ));

    let mut bad_chain = valid.clone();
    bad_chain[1].chain_hash[0] ^= 0x01;
    assert!(matches!(
        verify_forecast_links(&bad_chain),
        Err(AppError::Tampered { seq: 2, .. })
    ));

    let mut bad_version = valid.clone();
    bad_version[0].hash_version = 2;
    assert!(matches!(
        verify_forecast_links(&bad_version),
        Err(AppError::Tampered { seq: 1, .. })
    ));

    let mut altered_value = valid;
    altered_value[0].record.value = ForecastValue::Decimal(decimal("0.099000000000"));
    assert!(matches!(
        verify_forecast_links(&altered_value),
        Err(AppError::Tampered { seq: 1, .. })
    ));
}

#[test]
fn is_forecastable_asset_filters_stables_and_invalid_symbols() {
    assert!(is_forecastable_asset("BTC"));
    assert!(is_forecastable_asset("ETH2"));
    assert!(is_forecastable_asset("A1234567890123456789"));

    for stable in STABLE_ASSETS {
        assert!(!is_forecastable_asset(stable));
    }
    assert!(!is_forecastable_asset(""));
    assert!(!is_forecastable_asset("btc"));
    assert!(!is_forecastable_asset("BTC-USD"));
    assert!(!is_forecastable_asset("A12345678901234567890"));
}

#[tokio::test]
async fn sync_forecast_assets_filters_sorts_truncates_and_skips_redundant_writes() {
    let clock = FixedClock(utc(2026, 12, 16, 1));
    let ledger = InMemoryLedgerStore::default();
    let t0 = utc(2026, 12, 1, 0);
    for draft in [
        cash_draft("10000", t0),
        trade_draft(EventType::Buy, "SOL", "10", "100", t0),
        trade_draft(EventType::Buy, "BTC", "0.05", "40000", t0),
        trade_draft(EventType::Buy, "USDC", "500", "1", t0),
        trade_draft(EventType::Buy, "ETH", "1", "2000", t0),
        trade_draft(EventType::Sell, "ETH", "1", "2100", t0 + Duration::hours(1)),
    ] {
        record_event(&ledger, &clock, &FixedSalt, draft)
            .await
            .unwrap_or_else(|error| panic!("record failed: {error:?}"));
    }

    let store = CountingForecastStore::new();
    let first = sync_forecast_assets(&ledger, &store)
        .await
        .unwrap_or_else(|error| panic!("sync failed: {error:?}"));
    assert_eq!(first, vec!["BTC".to_string(), "SOL".to_string()]);
    assert_eq!(store.replace_calls.load(Ordering::SeqCst), 1);

    let second = sync_forecast_assets(&ledger, &store)
        .await
        .unwrap_or_else(|error| panic!("second sync failed: {error:?}"));
    assert_eq!(second, first);
    assert_eq!(store.replace_calls.load(Ordering::SeqCst), 1);

    let big_ledger = InMemoryLedgerStore::default();
    record_event(&big_ledger, &clock, &FixedSalt, cash_draft("100000", t0))
        .await
        .unwrap_or_else(|error| panic!("deposit failed: {error:?}"));
    for index in 0..(MAX_FORECAST_ASSETS + 5) {
        let symbol = format!("COIN{index:02}");
        record_event(
            &big_ledger,
            &clock,
            &FixedSalt,
            trade_draft(EventType::Buy, &symbol, "1", "10", t0),
        )
        .await
        .unwrap_or_else(|error| panic!("buy {symbol} failed: {error:?}"));
    }
    let capped_store = InMemoryForecastStore::default();
    let capped = sync_forecast_assets(&big_ledger, &capped_store)
        .await
        .unwrap_or_else(|error| panic!("capped sync failed: {error:?}"));
    assert_eq!(capped.len(), MAX_FORECAST_ASSETS);
}

#[test]
fn anchor_timing_handles_pending_before_end_after_end_and_ignores_non_confirmed() {
    let valid_to = utc(2026, 12, 17, 0);
    let before = utc(2026, 12, 16, 18);
    let exact = valid_to;
    let after = utc(2026, 12, 17, 2);

    let ignored = vec![
        make_anchor_record(
            LEDGER_STREAM,
            1,
            1,
            10,
            AnchorStatus::Confirmed,
            Some(before),
        ),
        make_anchor_record(
            FORECAST_STREAM,
            1,
            1,
            10,
            AnchorStatus::Pending,
            Some(before),
        ),
        make_anchor_record(
            FORECAST_STREAM,
            2,
            1,
            10,
            AnchorStatus::Submitted,
            Some(before),
        ),
        make_anchor_record(
            FORECAST_STREAM,
            3,
            1,
            10,
            AnchorStatus::Failed,
            Some(before),
        ),
        make_anchor_record(FORECAST_STREAM, 4, 1, 10, AnchorStatus::Confirmed, None),
        make_anchor_record(
            FORECAST_STREAM,
            5,
            11,
            20,
            AnchorStatus::Confirmed,
            Some(before),
        ),
    ];
    assert_eq!(anchor_timing(5, valid_to, &ignored), AnchorTiming::Pending);
    assert!(!anchor_timing(5, valid_to, &ignored).is_verified());

    let mut with_exact = ignored.clone();
    with_exact.push(make_anchor_record(
        FORECAST_STREAM,
        6,
        1,
        10,
        AnchorStatus::Confirmed,
        Some(exact),
    ));
    assert_eq!(
        anchor_timing(5, valid_to, &with_exact),
        AnchorTiming::AfterEnd { block_time: exact }
    );
    assert!(!anchor_timing(5, valid_to, &with_exact).is_verified());

    let mut with_after = ignored.clone();
    with_after.push(make_anchor_record(
        FORECAST_STREAM,
        6,
        1,
        10,
        AnchorStatus::Confirmed,
        Some(after),
    ));
    assert_eq!(
        anchor_timing(5, valid_to, &with_after),
        AnchorTiming::AfterEnd { block_time: after }
    );

    let mut with_earliest = with_after;
    with_earliest.push(make_anchor_record(
        FORECAST_STREAM,
        7,
        1,
        10,
        AnchorStatus::Confirmed,
        Some(before),
    ));
    assert_eq!(
        anchor_timing(5, valid_to, &with_earliest),
        AnchorTiming::BeforeEnd { block_time: before }
    );
    assert!(anchor_timing(5, valid_to, &with_earliest).is_verified());
}

#[tokio::test]
async fn forecast_risk_report_handles_missing_expired_track_record_and_verified_only_coverage() {
    let now = utc(2026, 12, 16, 12);
    let clock = FixedClock(now);
    let ledger = InMemoryLedgerStore::default();
    let t0 = utc(2026, 10, 1, 0);
    for draft in [
        cash_draft("10000", t0),
        trade_draft(EventType::Buy, "BTC", "0.1", "50000", t0),
        trade_draft(EventType::Buy, "SOL", "10", "100", t0),
    ] {
        record_event(&ledger, &clock, &FixedSalt, draft)
            .await
            .unwrap_or_else(|error| panic!("record failed: {error:?}"));
    }

    let day_old = utc(2026, 9, 1, 0);
    let day_d1 = utc(2026, 12, 12, 0);
    let day_d2 = utc(2026, 12, 13, 0);
    let day_d3 = utc(2026, 12, 14, 0);
    let day_d4 = utc(2026, 12, 15, 0);
    let today = utc(2026, 12, 16, 0);

    let forecasts = build_stored_forecasts(vec![
        (
            "BTC",
            "vol_1d",
            ForecastValue::Decimal(decimal("0.020000000000")),
            day_old,
            day_old + Duration::days(1),
            "ewma",
        ),
        (
            "BTC",
            "vol_1d",
            ForecastValue::Decimal(decimal("0.020000000000")),
            day_d1,
            day_d1 + Duration::days(1),
            "ewma",
        ),
        (
            "BTC",
            "var_95_1d",
            ForecastValue::Decimal(decimal("0.030000000000")),
            day_d1,
            day_d1 + Duration::days(1),
            "fhs_aci_ewma",
        ),
        (
            "BTC",
            "vol_1d",
            ForecastValue::Decimal(decimal("0.025000000000")),
            day_d2,
            day_d2 + Duration::days(1),
            "har_rv",
        ),
        (
            "BTC",
            "var_95_1d",
            ForecastValue::Decimal(decimal("0.030000000000")),
            day_d2,
            day_d2 + Duration::days(1),
            "fhs_aci_har_rv",
        ),
        (
            "BTC",
            "vol_1d",
            ForecastValue::Decimal(decimal("0.022000000000")),
            day_d3,
            day_d3 + Duration::days(1),
            "har_rv",
        ),
        (
            "BTC",
            "var_95_1d",
            ForecastValue::Decimal(decimal("0.030000000000")),
            day_d3,
            day_d3 + Duration::days(1),
            "fhs_aci_har_rv",
        ),
        (
            "BTC",
            "vol_1d",
            ForecastValue::Decimal(decimal("0.021000000000")),
            day_d4,
            day_d4 + Duration::days(1),
            "har_rv",
        ),
        (
            "BTC",
            "var_95_1d",
            ForecastValue::Decimal(decimal("0.030000000000")),
            day_d4,
            day_d4 + Duration::days(1),
            "fhs_aci_har_rv",
        ),
        (
            "BTC",
            "vol_1d",
            ForecastValue::Decimal(decimal("0.031000000000")),
            today,
            today + Duration::days(1),
            "garch11_t",
        ),
        (
            "BTC",
            "vol_7d",
            ForecastValue::Decimal(decimal("0.082000000000")),
            today,
            today + Duration::days(7),
            "garch11_t",
        ),
        (
            "BTC",
            "var_95_1d",
            ForecastValue::Decimal(decimal("0.045000000000")),
            today,
            today + Duration::days(1),
            "fhs_aci_garch11_t",
        ),
        (
            "BTC",
            "es_95_1d",
            ForecastValue::Decimal(decimal("0.055000000000")),
            today,
            today + Duration::days(1),
            "fhs_aci_garch11_t",
        ),
        (
            "SOL",
            "vol_1d",
            ForecastValue::Decimal(decimal("0.050000000000")),
            day_d4,
            day_d4 + Duration::days(1),
            "ewma",
        ),
    ]);

    let store = InMemoryForecastStore::with_forecasts(forecasts);
    store
        .replace_forecast_assets(&["BTC".to_string(), "ETH".to_string(), "SOL".to_string()])
        .await
        .unwrap_or_else(|error| panic!("replace assets failed: {error:?}"));

    let prices = InMemoryPriceStore::default();
    let mut btc_closes = Vec::new();
    let build_day_hours = |day_start: DateTime<Utc>, start_price: f64, end_price: f64| {
        let mut points = Vec::new();
        for offset in 0..=24_i64 {
            let fraction = offset as f64 / 24.0;
            let price = start_price * (end_price / start_price).powf(fraction);
            let close_str = format!("{price:.6}");
            points.push(HourlyClose {
                hour_start: day_start + Duration::hours(offset - 1),
                close: decimal(&close_str),
            });
        }
        points
    };
    btc_closes.extend(build_day_hours(day_d1, 100.0, 95.0));
    btc_closes.extend(build_day_hours(day_d2, 95.0, 97.0));
    btc_closes.extend(build_day_hours(day_d3, 97.0, 90.0));
    btc_closes.extend(build_day_hours(day_d4, 90.0, 82.0));
    btc_closes.push(HourlyClose {
        hour_start: utc(2026, 12, 16, 11),
        close: decimal("50000"),
    });
    prices
        .insert_closes("BTC", "binance", &btc_closes)
        .await
        .unwrap_or_else(|error| panic!("insert btc closes failed: {error:?}"));
    prices
        .insert_closes(
            "SOL",
            "binance",
            &[HourlyClose {
                hour_start: utc(2026, 12, 16, 11),
                close: decimal("100"),
            }],
        )
        .await
        .unwrap_or_else(|error| panic!("insert sol closes failed: {error:?}"));

    let anchors = vec![
        make_anchor_record(
            FORECAST_STREAM,
            1,
            2,
            3,
            AnchorStatus::Confirmed,
            Some(day_d1 + Duration::hours(6)),
        ),
        make_anchor_record(
            FORECAST_STREAM,
            2,
            4,
            5,
            AnchorStatus::Confirmed,
            Some(day_d2 + Duration::hours(6)),
        ),
        make_anchor_record(
            FORECAST_STREAM,
            3,
            6,
            7,
            AnchorStatus::Confirmed,
            Some(day_d3 + Duration::days(1) + Duration::hours(1)),
        ),
        make_anchor_record(
            FORECAST_STREAM,
            4,
            10,
            13,
            AnchorStatus::Confirmed,
            Some(today + Duration::hours(2)),
        ),
    ];

    let report = forecast_risk_report(&ledger, &prices, &store, &anchors, &clock)
        .await
        .unwrap_or_else(|error| panic!("report failed: {error:?}"));

    assert_eq!(report.forecast_count, 14);
    assert_eq!(report.assets.len(), 1);
    let btc = &report.assets[0];
    assert_eq!(btc.asset, "BTC");
    assert_eq!(btc.model, "garch11_t");
    assert!((btc.volatility_1d - 0.031).abs() < 1e-12);
    assert!((btc.volatility_7d.unwrap_or(0.0) - 0.082).abs() < 1e-12);
    assert_eq!(btc.levels.len(), 2);
    assert!((btc.levels[0].value_at_risk.unwrap_or(0.0) - 0.045).abs() < 1e-12);
    assert!((btc.levels[0].expected_shortfall.unwrap_or(0.0) - 0.055).abs() < 1e-12);
    assert_eq!(btc.levels[1].value_at_risk, None);
    assert!(btc.anchor.is_verified());

    assert_eq!(
        report.missing_assets,
        vec!["ETH".to_string(), "SOL".to_string()]
    );

    let btc_track = report
        .track_record
        .iter()
        .find(|record| record.asset == "BTC")
        .unwrap_or_else(|| panic!("missing BTC track record"));
    assert_eq!(btc_track.days.len(), 4);
    assert_eq!(
        btc_track
            .days
            .iter()
            .map(|entry| entry.day)
            .collect::<Vec<_>>(),
        vec![
            NaiveDate::from_ymd_opt(2026, 12, 12).unwrap_or_default(),
            NaiveDate::from_ymd_opt(2026, 12, 13).unwrap_or_default(),
            NaiveDate::from_ymd_opt(2026, 12, 14).unwrap_or_default(),
            NaiveDate::from_ymd_opt(2026, 12, 15).unwrap_or_default(),
        ]
    );
    assert_eq!(btc_track.verified_days, 2);
    assert_eq!(btc_track.days[0].breaches, vec![(95, true)]);
    assert_eq!(btc_track.days[1].breaches, vec![(95, false)]);
    assert_eq!(btc_track.days[2].breaches, vec![(95, true)]);
    assert_eq!(btc_track.days[3].breaches, vec![(95, true)]);
    assert!(btc_track.days[0].anchor.is_verified());
    assert!(btc_track.days[1].anchor.is_verified());
    assert!(matches!(
        btc_track.days[2].anchor,
        AnchorTiming::AfterEnd { .. }
    ));
    assert_eq!(btc_track.days[3].anchor, AnchorTiming::Pending);

    let expected_return_d1 = (95.0_f64 / 100.0_f64).ln();
    assert!((btc_track.days[0].realized_return.unwrap_or(0.0) - expected_return_d1).abs() < 1e-5);
    let expected_rv_d1 = (24.0 * (expected_return_d1 / 24.0).powi(2)).sqrt();
    assert!((btc_track.days[0].realized_volatility.unwrap_or(0.0) - expected_rv_d1).abs() < 1e-5);

    assert_eq!(btc_track.coverage.len(), 1);
    let cov95 = &btc_track.coverage[0];
    assert_eq!(cov95.level, 95);
    assert_eq!(cov95.observations, 2);
    assert_eq!(cov95.violations, 1);
    let expected_cov = coverage_test(&[true, false], 0.95).unwrap_or_else(|| panic!("cov failed"));
    assert!((cov95.kupiec_p_value - expected_cov.kupiec_p_value).abs() < 1e-12);
    assert!((cov95.christoffersen_p_value - expected_cov.independence_p_value).abs() < 1e-12);
}

#[tokio::test]
async fn portfolio_forecast_matches_manual_correlation_variance_and_fhs_var_with_cash_and_uncovered(
) {
    let today_date = NaiveDate::from_ymd_opt(2026, 12, 16).unwrap_or_default();
    let now = utc(2026, 12, 16, 10);
    let today = utc(2026, 12, 16, 0);
    let clock = FixedClock(now);

    let ledger = InMemoryLedgerStore::default();
    let t0 = utc(2025, 1, 1, 0);
    for draft in [
        cash_draft("10000", t0),
        trade_draft(EventType::Buy, "BTC", "40", "100", t0),
        trade_draft(EventType::Buy, "ETH", "30", "100", t0),
        trade_draft(EventType::Buy, "SOL", "10", "100", t0),
    ] {
        record_event(&ledger, &clock, &FixedSalt, draft)
            .await
            .unwrap_or_else(|error| panic!("record failed: {error:?}"));
    }

    let prices = InMemoryPriceStore::default();
    let start_day = today_date - Duration::days(370);
    let mut btc_series = Vec::new();
    let mut eth_series = Vec::new();
    let mut btc_daily = Vec::new();
    let mut eth_daily = Vec::new();
    let mut btc_price = 100.0_f64;
    let mut eth_price = 100.0_f64;
    for step in 0..=369_i64 {
        let day = start_day + Duration::days(step);
        if step > 0 {
            let angle = step as f64 * 0.37;
            let btc_ret = 0.02 * angle.sin() + 0.005 * (angle * 2.3).cos();
            let eth_ret = 0.025 * angle.sin() - 0.015 * (angle * 1.7).cos();
            btc_price *= 1.0 + btc_ret;
            eth_price *= 1.0 + eth_ret;
        }
        let btc_dec = decimal(&format!("{btc_price:.8}"));
        let eth_dec = decimal(&format!("{eth_price:.8}"));
        btc_daily.push((day, btc_dec));
        eth_daily.push((day, eth_dec));
        let hour = day.and_hms_opt(23, 0, 0).unwrap_or_default().and_utc();
        btc_series.push(HourlyClose {
            hour_start: hour,
            close: btc_dec,
        });
        eth_series.push(HourlyClose {
            hour_start: hour,
            close: eth_dec,
        });
    }
    btc_series.push(HourlyClose {
        hour_start: utc(2026, 12, 16, 9),
        close: decimal("100"),
    });
    eth_series.push(HourlyClose {
        hour_start: utc(2026, 12, 16, 9),
        close: decimal("100"),
    });
    prices
        .insert_closes("BTC", "binance", &btc_series)
        .await
        .unwrap_or_else(|error| panic!("btc insert failed: {error:?}"));
    prices
        .insert_closes("ETH", "binance", &eth_series)
        .await
        .unwrap_or_else(|error| panic!("eth insert failed: {error:?}"));
    prices
        .insert_closes(
            "SOL",
            "binance",
            &[HourlyClose {
                hour_start: utc(2026, 12, 16, 9),
                close: decimal("100"),
            }],
        )
        .await
        .unwrap_or_else(|error| panic!("sol insert failed: {error:?}"));

    let forecasts = build_stored_forecasts(vec![
        (
            "BTC",
            "vol_1d",
            ForecastValue::Decimal(decimal("0.040000000000")),
            today,
            today + Duration::days(1),
            "har_rv",
        ),
        (
            "BTC",
            "var_95_1d",
            ForecastValue::Decimal(decimal("0.065000000000")),
            today,
            today + Duration::days(1),
            "fhs_aci_har_rv",
        ),
        (
            "ETH",
            "vol_1d",
            ForecastValue::Decimal(decimal("0.060000000000")),
            today,
            today + Duration::days(1),
            "garch11_t",
        ),
        (
            "ETH",
            "var_95_1d",
            ForecastValue::Decimal(decimal("0.095000000000")),
            today,
            today + Duration::days(1),
            "fhs_aci_garch11_t",
        ),
    ]);
    let store = InMemoryForecastStore::with_forecasts(forecasts);
    store
        .replace_forecast_assets(&["BTC".to_string(), "ETH".to_string(), "SOL".to_string()])
        .await
        .unwrap_or_else(|error| panic!("replace failed: {error:?}"));

    let report = forecast_risk_report(&ledger, &prices, &store, &[], &clock)
        .await
        .unwrap_or_else(|error| panic!("report failed: {error:?}"));

    let portfolio = report
        .portfolio
        .unwrap_or_else(|reason| panic!("expected portfolio forecast, got {reason:?}"));
    assert!((portfolio.covered_weight - 0.90).abs() < 1e-12);
    assert_eq!(portfolio.uncovered_assets, vec!["SOL".to_string()]);

    let last_day = today_date - Duration::days(1);
    let first_day = start_day + Duration::days(1);
    let btc_map: std::collections::BTreeMap<NaiveDate, Decimal> = btc_daily.into_iter().collect();
    let eth_map: std::collections::BTreeMap<NaiveDate, Decimal> = eth_daily.into_iter().collect();
    let mut btc_returns = Vec::new();
    let mut eth_returns = Vec::new();
    for day in first_day.iter_days().take_while(|day| *day <= last_day) {
        let prev = day - Duration::days(1);
        let btc_r = (btc_map[&day] / btc_map[&prev]) - Decimal::ONE;
        let eth_r = (eth_map[&day] / eth_map[&prev]) - Decimal::ONE;
        btc_returns.push(btc_r.to_string().parse::<f64>().unwrap_or(0.0));
        eth_returns.push(eth_r.to_string().parse::<f64>().unwrap_or(0.0));
    }
    let recent = vec![
        btc_returns[btc_returns.len() - 90..].to_vec(),
        eth_returns[eth_returns.len() - 90..].to_vec(),
    ];
    let corr = correlation_matrix(&recent).unwrap_or_else(|| panic!("corr failed"));
    let weights = [0.40, 0.30];
    let variances = [0.04_f64.powi(2), 0.06_f64.powi(2)];
    let expected_variance = portfolio_forecast_variance(&weights, &variances, &corr)
        .unwrap_or_else(|| panic!("variance failed"));
    assert!((portfolio.volatility_1d - expected_variance.sqrt()).abs() < 1e-12);

    let aligned_residuals = aligned_ewma_standardized_residuals(&[btc_returns, eth_returns])
        .unwrap_or_else(|| panic!("aligned residuals failed"));
    for (index, level) in [(0, 0.95_f64), (1, 0.99_f64)] {
        let expected = multivariate_filtered_var_es(
            &weights,
            &variances,
            &corr,
            &aligned_residuals,
            level,
            MultivariateFhsMode::Direct,
        )
        .unwrap_or_else(|| panic!("multivariate fhs failed"));
        assert!(
            (portfolio.levels[index].value_at_risk.unwrap_or(0.0) - expected.value_at_risk).abs()
                < 1e-12
        );
        assert!(
            (portfolio.levels[index].expected_shortfall.unwrap_or(0.0)
                - expected.expected_shortfall)
                .abs()
                < 1e-12
        );
    }
}

#[tokio::test]
async fn dynamic_snapshot_fallback_two_scopes_and_cash_exclusion() {
    let today_date = NaiveDate::from_ymd_opt(2026, 12, 20).unwrap_or_default();
    let now = utc(2026, 12, 20, 10);
    let today = utc(2026, 12, 20, 0);
    let clock = FixedClock(now);

    let ledger = InMemoryLedgerStore::default();
    let t0 = utc(2025, 1, 1, 0);
    for draft in [
        cash_draft("10000", t0),
        trade_draft(EventType::Buy, "BTC", "40", "100", t0),
        trade_draft(EventType::Buy, "ETH", "20", "100", t0),
        trade_draft(EventType::Buy, "NEW", "15", "100", t0),
        trade_draft(EventType::Buy, "TINY", "5", "100", t0),
        trade_draft(EventType::Buy, "USDC", "1000", "1", t0),
    ] {
        record_event(&ledger, &clock, &FixedSalt, draft)
            .await
            .unwrap_or_else(|error| panic!("record failed: {error:?}"));
    }

    let prices = InMemoryPriceStore::default();
    let start_day = today_date - Duration::days(340);
    let mut btc_series = Vec::new();
    let mut eth_series = Vec::new();
    let mut new_series = Vec::new();
    let mut btc_price = 100.0_f64;
    let mut eth_price = 100.0_f64;
    let mut new_price = 100.0_f64;
    for step in 0..=339_i64 {
        let day = start_day + Duration::days(step);
        if step > 0 {
            let angle = step as f64 * 0.33;
            btc_price *= 1.0 + 0.02 * angle.sin();
            eth_price *= 1.0 + 0.025 * angle.sin() + 0.01 * (angle * 1.9).cos();
            new_price *= 1.0 + 0.03 * (angle * 1.3).cos();
        }
        let hour = day.and_hms_opt(23, 0, 0).unwrap_or_default().and_utc();
        btc_series.push(HourlyClose {
            hour_start: hour,
            close: decimal(&format!("{btc_price:.8}")),
        });
        eth_series.push(HourlyClose {
            hour_start: hour,
            close: decimal(&format!("{eth_price:.8}")),
        });
        if step >= 240 {
            new_series.push(HourlyClose {
                hour_start: hour,
                close: decimal(&format!("{new_price:.8}")),
            });
        }
    }
    for (asset, series) in [
        ("BTC", &mut btc_series),
        ("ETH", &mut eth_series),
        ("NEW", &mut new_series),
    ] {
        series.push(HourlyClose {
            hour_start: utc(2026, 12, 20, 9),
            close: decimal("100"),
        });
        prices
            .insert_closes(asset, "binance", series)
            .await
            .unwrap_or_else(|error| panic!("insert {asset} failed: {error:?}"));
    }
    prices
        .insert_closes(
            "TINY",
            "binance",
            &[HourlyClose {
                hour_start: utc(2026, 12, 20, 9),
                close: decimal("100"),
            }],
        )
        .await
        .unwrap_or_else(|error| panic!("insert tiny failed: {error:?}"));
    prices
        .insert_closes(
            "USDC",
            "binance",
            &[HourlyClose {
                hour_start: utc(2026, 12, 20, 9),
                close: decimal("1"),
            }],
        )
        .await
        .unwrap_or_else(|error| panic!("insert usdc failed: {error:?}"));

    let forecasts = build_stored_forecasts(vec![
        (
            "BTC",
            "vol_1d",
            ForecastValue::Decimal(decimal("0.040000000000")),
            today,
            today + Duration::days(1),
            "har_rv",
        ),
        (
            "BTC",
            "var_95_1d",
            ForecastValue::Decimal(decimal("0.065000000000")),
            today,
            today + Duration::days(1),
            "fhs_aci_har_rv",
        ),
        (
            "ETH",
            "vol_1d",
            ForecastValue::Decimal(decimal("0.050000000000")),
            today,
            today + Duration::days(1),
            "garch11_t",
        ),
        (
            "ETH",
            "var_95_1d",
            ForecastValue::Decimal(decimal("0.080000000000")),
            today,
            today + Duration::days(1),
            "fhs_aci_garch11_t",
        ),
        (
            "NEW",
            "vol_1d",
            ForecastValue::Decimal(decimal("0.070000000000")),
            today,
            today + Duration::days(1),
            SHORT_HISTORY_MODEL,
        ),
    ]);
    let store = InMemoryForecastStore::with_forecasts(forecasts);
    store
        .replace_forecast_assets(&[
            "BTC".to_string(),
            "ETH".to_string(),
            "NEW".to_string(),
            "TINY".to_string(),
        ])
        .await
        .unwrap_or_else(|error| panic!("replace failed: {error:?}"));

    let fresh_snapshot = CorrelationSnapshot {
        as_of_date: today_date,
        method: "dcc_garch_lw_cc".to_string(),
        assets: vec!["BTC".to_string(), "ETH".to_string(), "NEW".to_string()],
        asset_tiers: vec![
            SnapshotAssetTier::Core,
            SnapshotAssetTier::Core,
            SnapshotAssetTier::ShortHistory,
        ],
        matrix_upper: vec![0.5, 0.3, 0.2],
        fhs_mode: MultivariateFhsMode::CholeskyRecolored,
        fallback_reason: None,
    };
    let snap_store = InMemoryRiskSnapshotStore::with_correlations(vec![fresh_snapshot.clone()]);
    let attribution = forecast_risk_attribution(&ledger, &prices, &store, &snap_store, &clock)
        .await
        .unwrap_or_else(|error| panic!("attribution failed: {error:?}"))
        .portfolio
        .unwrap_or_else(|reason| panic!("expected attribution, got {reason:?}"));

    assert_eq!(
        attribution.correlation_source,
        CorrelationSource::DynamicSnapshot {
            method: "dcc_garch_lw_cc".to_string(),
            as_of_date: today_date,
            fallback_reason: None,
        }
    );
    assert_eq!(attribution.fhs_mode, MultivariateFhsMode::CholeskyRecolored);
    assert!((attribution.volatility_covered_weight - 0.95).abs() < 1e-12);
    assert!((attribution.var_covered_weight - 0.80).abs() < 1e-12);
    assert_eq!(
        attribution.volatility_uncovered_assets,
        vec!["TINY".to_string()]
    );
    assert_eq!(
        attribution.var_uncovered_assets,
        vec!["NEW".to_string(), "TINY".to_string()]
    );
    assert!(attribution
        .asset_attributions
        .iter()
        .find(|item| item.asset == "NEW")
        .is_some_and(|item| item.short_history && item.component_es.is_empty()));
    let vol_share_sum: f64 = attribution
        .asset_attributions
        .iter()
        .map(|item| item.volatility_share)
        .sum();
    assert!((vol_share_sum - 1.0).abs() < 1e-12);

    let stale_store = InMemoryRiskSnapshotStore::with_correlations(vec![CorrelationSnapshot {
        as_of_date: today_date - Duration::days(2),
        ..fresh_snapshot.clone()
    }]);
    let stale_attr = forecast_risk_attribution(&ledger, &prices, &store, &stale_store, &clock)
        .await
        .unwrap_or_else(|error| panic!("stale attr failed: {error:?}"))
        .portfolio
        .unwrap_or_else(|reason| panic!("expected stale fallback, got {reason:?}"));
    assert_eq!(
        stale_attr.correlation_source,
        CorrelationSource::SampleFallback90d
    );

    let missing_asset_store =
        InMemoryRiskSnapshotStore::with_correlations(vec![CorrelationSnapshot {
            assets: vec!["BTC".to_string(), "ETH".to_string()],
            asset_tiers: vec![SnapshotAssetTier::Core, SnapshotAssetTier::Core],
            matrix_upper: vec![0.5],
            ..fresh_snapshot.clone()
        }]);
    let missing_attr =
        forecast_risk_attribution(&ledger, &prices, &store, &missing_asset_store, &clock)
            .await
            .unwrap_or_else(|error| panic!("missing asset attr failed: {error:?}"))
            .portfolio
            .unwrap_or_else(|reason| panic!("expected missing asset fallback, got {reason:?}"));
    assert_eq!(
        missing_attr.correlation_source,
        CorrelationSource::SampleFallback90d
    );

    let corrupt_store = InMemoryRiskSnapshotStore::with_correlations(vec![CorrelationSnapshot {
        matrix_upper: vec![0.95, 0.95, -0.95],
        ..fresh_snapshot
    }]);
    let corrupt_report =
        forecast_risk_report_with_snapshots(&ledger, &prices, &store, &corrupt_store, &[], &clock)
            .await
            .unwrap_or_else(|error| panic!("corrupt fallback failed: {error:?}"));
    assert!(corrupt_report.portfolio.is_ok());
}

#[tokio::test]
async fn market_regime_handles_empty_window_dedup_and_invalid_rows() {
    let clock = FixedClock(utc(2026, 12, 20, 8));
    let empty_store = InMemoryRiskSnapshotStore::default();
    assert_eq!(
        market_regime(&empty_store, &clock)
            .await
            .unwrap_or_else(|error| panic!("empty regime failed: {error:?}")),
        None
    );

    let day_old = NaiveDate::from_ymd_opt(2026, 8, 1).unwrap_or_default();
    let day_1 = NaiveDate::from_ymd_opt(2026, 12, 18).unwrap_or_default();
    let day_2 = NaiveDate::from_ymd_opt(2026, 12, 19).unwrap_or_default();
    let day_3 = NaiveDate::from_ymd_opt(2026, 12, 20).unwrap_or_default();
    let store = InMemoryRiskSnapshotStore::with_regimes(vec![
        RegimeSnapshot {
            as_of_date: day_old,
            asset: "BTC".to_string(),
            method: "jump_model_k2".to_string(),
            state_count: 2,
            state_label: RegimeLabel::Calm,
            stress_prob: 0.1,
            jump_penalty: Some(10.0),
        },
        RegimeSnapshot {
            as_of_date: day_2,
            asset: "ETH".to_string(),
            method: "jump_model_k2".to_string(),
            state_count: 2,
            state_label: RegimeLabel::Stress,
            stress_prob: 0.9,
            jump_penalty: Some(10.0),
        },
        RegimeSnapshot {
            as_of_date: day_1,
            asset: "BTC".to_string(),
            method: "jump_model_k2".to_string(),
            state_count: 2,
            state_label: RegimeLabel::Calm,
            stress_prob: 0.12,
            jump_penalty: Some(10.0),
        },
        RegimeSnapshot {
            as_of_date: day_2,
            asset: "BTC".to_string(),
            method: "jump_model_k2".to_string(),
            state_count: 2,
            state_label: RegimeLabel::Bull,
            stress_prob: 0.4,
            jump_penalty: Some(10.0),
        },
        RegimeSnapshot {
            as_of_date: day_3,
            asset: "BTC".to_string(),
            method: "jump_model_k2".to_string(),
            state_count: 2,
            state_label: RegimeLabel::Stress,
            stress_prob: 0.91,
            jump_penalty: Some(10.0),
        },
    ]);

    let summary = market_regime(&store, &clock)
        .await
        .unwrap_or_else(|error| panic!("regime failed: {error:?}"))
        .unwrap_or_else(|| panic!("expected regime summary"));
    assert_eq!(summary.current.as_of_date, day_3);
    assert_eq!(summary.current.state_label, RegimeLabel::Stress);
    assert_eq!(summary.history.len(), 2);
    assert_eq!(summary.history[0].as_of_date, day_1);
    assert_eq!(summary.history[1].as_of_date, day_3);
}

#[tokio::test]
async fn track_record_computes_mean_fz0_only_when_both_var_and_es_are_verified() {
    let now = utc(2026, 12, 20, 12);
    let clock = FixedClock(now);
    let ledger = InMemoryLedgerStore::default();
    let t0 = utc(2026, 10, 1, 0);
    record_event(&ledger, &clock, &FixedSalt, cash_draft("10000", t0))
        .await
        .unwrap_or_else(|error| panic!("deposit failed: {error:?}"));
    record_event(
        &ledger,
        &clock,
        &FixedSalt,
        trade_draft(EventType::Buy, "BTC", "0.1", "50000", t0),
    )
    .await
    .unwrap_or_else(|error| panic!("buy failed: {error:?}"));

    let d1 = utc(2026, 12, 16, 0);
    let d2 = utc(2026, 12, 17, 0);
    let d3 = utc(2026, 12, 18, 0);
    let forecasts = build_stored_forecasts(vec![
        (
            "BTC",
            "vol_1d",
            ForecastValue::Decimal(decimal("0.025000000000")),
            d1,
            d1 + Duration::days(1),
            "har_rv",
        ),
        (
            "BTC",
            "var_95_1d",
            ForecastValue::Decimal(decimal("0.040000000000")),
            d1,
            d1 + Duration::days(1),
            "fhs_aci_har_rv",
        ),
        (
            "BTC",
            "es_95_1d",
            ForecastValue::Decimal(decimal("0.055000000000")),
            d1,
            d1 + Duration::days(1),
            "fhs_aci_har_rv",
        ),
        (
            "BTC",
            "vol_1d",
            ForecastValue::Decimal(decimal("0.025000000000")),
            d2,
            d2 + Duration::days(1),
            "har_rv",
        ),
        (
            "BTC",
            "var_95_1d",
            ForecastValue::Decimal(decimal("0.040000000000")),
            d2,
            d2 + Duration::days(1),
            "fhs_aci_har_rv",
        ),
        (
            "BTC",
            "es_95_1d",
            ForecastValue::Decimal(decimal("0.055000000000")),
            d2,
            d2 + Duration::days(1),
            "fhs_aci_har_rv",
        ),
        (
            "BTC",
            "vol_1d",
            ForecastValue::Decimal(decimal("0.025000000000")),
            d3,
            d3 + Duration::days(1),
            "har_rv",
        ),
        (
            "BTC",
            "var_95_1d",
            ForecastValue::Decimal(decimal("0.040000000000")),
            d3,
            d3 + Duration::days(1),
            "fhs_aci_har_rv",
        ),
        (
            "BTC",
            "es_95_1d",
            ForecastValue::Decimal(decimal("0.055000000000")),
            d3,
            d3 + Duration::days(1),
            "fhs_aci_har_rv",
        ),
    ]);
    let store = InMemoryForecastStore::with_forecasts(forecasts);
    store
        .replace_forecast_assets(&["BTC".to_string()])
        .await
        .unwrap_or_else(|error| panic!("replace failed: {error:?}"));

    let prices = InMemoryPriceStore::default();
    let build_day = |day_start: DateTime<Utc>, start_p: f64, end_p: f64| {
        (0..=24_i64)
            .map(|offset| {
                let price = start_p * (end_p / start_p).powf(offset as f64 / 24.0);
                HourlyClose {
                    hour_start: day_start + Duration::hours(offset - 1),
                    close: decimal(&format!("{price:.6}")),
                }
            })
            .collect::<Vec<_>>()
    };
    let mut closes = Vec::new();
    closes.extend(build_day(d1, 100.0, 94.0));
    closes.extend(build_day(d2, 94.0, 96.0));
    closes.extend(build_day(d3, 96.0, 90.0));
    closes.push(HourlyClose {
        hour_start: utc(2026, 12, 20, 11),
        close: decimal("50000"),
    });
    prices
        .insert_closes("BTC", "binance", &closes)
        .await
        .unwrap_or_else(|error| panic!("insert closes failed: {error:?}"));

    let anchors = vec![
        make_anchor_record(
            FORECAST_STREAM,
            1,
            1,
            3,
            AnchorStatus::Confirmed,
            Some(d1 + Duration::hours(4)),
        ),
        make_anchor_record(
            FORECAST_STREAM,
            2,
            4,
            5,
            AnchorStatus::Confirmed,
            Some(d2 + Duration::hours(4)),
        ),
        make_anchor_record(
            FORECAST_STREAM,
            3,
            6,
            6,
            AnchorStatus::Confirmed,
            Some(d2 + Duration::days(1) + Duration::hours(2)),
        ),
        make_anchor_record(
            FORECAST_STREAM,
            4,
            7,
            9,
            AnchorStatus::Confirmed,
            Some(d3 + Duration::hours(4)),
        ),
    ];

    let report = forecast_risk_report(&ledger, &prices, &store, &anchors, &clock)
        .await
        .unwrap_or_else(|error| panic!("report failed: {error:?}"));
    let track = &report.track_record[0];
    let cov95 = track
        .coverage
        .iter()
        .find(|item| item.level == 95)
        .unwrap_or_else(|| panic!("missing 95 coverage"));
    assert_eq!(cov95.observations, 3);
    assert_eq!(cov95.fz0_observations, 2);

    let r1 = (94.0_f64 / 100.0_f64).ln();
    let r3 = (90.0_f64 / 96.0_f64).ln();
    let expected = average_fz0_loss(&[(r1, 0.04, 0.055), (r3, 0.04, 0.055)], 0.95)
        .unwrap_or_else(|| panic!("expected fz0 failed"));
    assert!(
        (cov95.mean_fz0.unwrap_or(0.0) - expected).abs() < 1e-4,
        "mean_fz0 {:?} vs expected {expected}",
        cov95.mean_fz0
    );
}

#[tokio::test]
async fn forecast_risk_report_rejects_empty_and_tampered_forecasts() {
    let clock = FixedClock(utc(2026, 12, 16, 10));
    let ledger = InMemoryLedgerStore::default();
    let prices = InMemoryPriceStore::default();
    let empty_store = InMemoryForecastStore::default();
    let report = forecast_risk_report(&ledger, &prices, &empty_store, &[], &clock)
        .await
        .unwrap_or_else(|error| panic!("empty report failed: {error:?}"));
    assert_eq!(report.forecast_count, 0);
    assert!(report.assets.is_empty());
    assert!(report.track_record.is_empty());
    assert_eq!(report.portfolio, Err(Undefined::EmptyPortfolio));

    let mut tampered = build_stored_forecasts(vec![(
        "BTC",
        "vol_1d",
        ForecastValue::Decimal(decimal("0.030000000000")),
        utc(2026, 12, 16, 0),
        utc(2026, 12, 17, 0),
        "ewma",
    )]);
    tampered[0].chain_hash[0] ^= 0xff;
    let tampered_store = InMemoryForecastStore::with_forecasts(tampered);
    let error = forecast_risk_report(&ledger, &prices, &tampered_store, &[], &clock)
        .await
        .unwrap_err();
    assert!(matches!(error, AppError::Tampered { seq: 1, .. }));
}

#[tokio::test]
async fn run_forecast_anchor_cycle_anchors_first_and_continuation_batches_and_blocks_tamper() {
    let clock = FixedClock(utc(2026, 12, 16, 1));
    let config = anchor_config();
    let anchor_store = InMemoryAnchorStore::default();
    anchor_store
        .save_anchor_config(&config)
        .await
        .unwrap_or_else(|error| panic!("save config failed: {error:?}"));
    let chain = FakeChainAnchor::new(TEST_CHAIN_ID, contract());

    let empty_forecasts = InMemoryForecastStore::default();
    let empty_outcome =
        run_forecast_anchor_cycle(&empty_forecasts, &anchor_store, &chain, &NoSleep, &clock)
            .await
            .unwrap_or_else(|error| panic!("empty cycle failed: {error:?}"));
    assert_eq!(
        empty_outcome,
        AnchorCycleOutcome::NothingToAnchor {
            synced_batches: 0,
            last_batch_id: 0,
            last_to_seq: 0,
        }
    );

    let day1 = utc(2026, 12, 16, 0);
    let day2 = utc(2026, 12, 17, 0);
    let day3 = utc(2026, 12, 18, 0);
    let batch1_items = build_stored_forecasts(vec![
        (
            "BTC",
            "vol_1d",
            ForecastValue::Decimal(decimal("0.030000000000")),
            day1,
            day2,
            "har_rv",
        ),
        (
            "BTC",
            "var_95_1d",
            ForecastValue::Decimal(decimal("0.045000000000")),
            day1,
            day2,
            "fhs_aci_har_rv",
        ),
    ]);
    let store1 = InMemoryForecastStore::with_forecasts(batch1_items.clone());
    let first = run_forecast_anchor_cycle(&store1, &anchor_store, &chain, &NoSleep, &clock)
        .await
        .unwrap_or_else(|error| panic!("first batch failed: {error:?}"));
    assert!(matches!(
        first,
        AnchorCycleOutcome::Confirmed {
            batch_id: 1,
            from_seq: 1,
            to_seq: 2,
            synced_batches: 0,
            ..
        }
    ));

    let repeated = run_forecast_anchor_cycle(&store1, &anchor_store, &chain, &NoSleep, &clock)
        .await
        .unwrap_or_else(|error| panic!("repeated cycle failed: {error:?}"));
    assert_eq!(
        repeated,
        AnchorCycleOutcome::NothingToAnchor {
            synced_batches: 0,
            last_batch_id: 1,
            last_to_seq: 2,
        }
    );

    let batch2_items = build_stored_forecasts(vec![
        (
            "BTC",
            "vol_1d",
            ForecastValue::Decimal(decimal("0.030000000000")),
            day1,
            day2,
            "har_rv",
        ),
        (
            "BTC",
            "var_95_1d",
            ForecastValue::Decimal(decimal("0.045000000000")),
            day1,
            day2,
            "fhs_aci_har_rv",
        ),
        (
            "BTC",
            "vol_1d",
            ForecastValue::Decimal(decimal("0.033000000000")),
            day2,
            day3,
            "har_rv",
        ),
    ]);
    let store2 = InMemoryForecastStore::with_forecasts(batch2_items.clone());
    let second = run_forecast_anchor_cycle(&store2, &anchor_store, &chain, &NoSleep, &clock)
        .await
        .unwrap_or_else(|error| panic!("second batch failed: {error:?}"));
    assert!(matches!(
        second,
        AnchorCycleOutcome::Confirmed {
            batch_id: 2,
            from_seq: 3,
            to_seq: 3,
            synced_batches: 0,
            ..
        }
    ));

    let stream1_records = anchor_store
        .anchors(TEST_CHAIN_ID, contract(), FORECAST_STREAM)
        .await
        .unwrap_or_else(|error| panic!("anchors failed: {error:?}"));
    assert_eq!(stream1_records.len(), 2);
    assert!(anchor_store
        .anchors(TEST_CHAIN_ID, contract(), LEDGER_STREAM)
        .await
        .unwrap_or_else(|error| panic!("stream0 failed: {error:?}"))
        .is_empty());

    let mut tampered_items = batch2_items;
    tampered_items[2].leaf_hash[0] ^= 0xff;
    let tampered_store = InMemoryForecastStore::with_forecasts(tampered_items);
    let alarm = run_forecast_anchor_cycle(&tampered_store, &anchor_store, &chain, &NoSleep, &clock)
        .await
        .unwrap_err();
    assert!(matches!(
        alarm,
        AppError::Anchor(failure) if failure.kind == AnchorFailureKind::Alarm
    ));

    let ledger = InMemoryLedgerStore::default();
    let wrong_stream = run_anchor_cycle(
        &ledger,
        &anchor_store,
        &chain,
        &NoSleep,
        &clock,
        FORECAST_STREAM,
    )
    .await
    .unwrap_err();
    assert!(matches!(
        wrong_stream,
        AppError::Anchor(failure)
            if failure.kind == AnchorFailureKind::InvalidConfig
                && failure.detail.contains("tidak dilayani siklus ini")
    ));
}

#[tokio::test]
async fn cached_ledger_store_passes_through_forecast_store_methods() {
    let day1 = utc(2026, 12, 16, 0);
    let items = build_stored_forecasts(vec![(
        "BTC",
        "vol_1d",
        ForecastValue::Decimal(decimal("0.025000000000")),
        day1,
        day1 + Duration::days(1),
        "ewma",
    )]);
    let cached = CachedLedgerStore::new(InMemoryForecastStore::with_forecasts(items.clone()));
    cached
        .replace_forecast_assets(&["BTC".to_string()])
        .await
        .unwrap_or_else(|error| panic!("replace failed: {error:?}"));
    assert_eq!(
        cached
            .forecast_assets()
            .await
            .unwrap_or_else(|error| panic!("assets failed: {error:?}")),
        vec!["BTC".to_string()]
    );
    assert_eq!(
        cached
            .load_forecasts()
            .await
            .unwrap_or_else(|error| panic!("load failed: {error:?}")),
        items
    );
}
