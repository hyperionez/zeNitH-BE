use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

use chrono::{DateTime, Duration, TimeZone, Utc};
use ledger_app::{
    clip_untrusted, load_settings, price_series, refresh_prices, update_settings, AppError,
    AssetRefresh, Clock, FallbackPriceSource, HourRange, HourlyClose, InMemoryPriceStore,
    InMemorySettingsStore, PriceInterval, PricePoint, PriceSource, PriceStore, RefreshOutcome,
    Settings, SettingsStore, SourcedCloses, BACKFILL_DAYS, MAX_CONCURRENT_PRICE_FETCHES,
    MAX_TARGET_ALLOCATION_ENTRIES, MAX_UNTRUSTED_TEXT_CHARS,
};
use rust_decimal::Decimal;

struct FixedClock(DateTime<Utc>);

impl Clock for FixedClock {
    fn now(&self) -> DateTime<Utc> {
        self.0
    }
}

#[derive(Clone)]
enum Behavior {
    Hourly(Decimal),
    Unavailable,
    Fail(String),
    Fixed(Vec<HourlyClose>),
}

struct FakeSource {
    name: &'static str,
    behaviors: BTreeMap<String, Behavior>,
    calls: Mutex<Vec<(String, HourRange)>>,
    in_flight: AtomicUsize,
    max_in_flight: AtomicUsize,
}

impl FakeSource {
    fn new(name: &'static str, behaviors: &[(&str, Behavior)]) -> Self {
        Self {
            name,
            behaviors: behaviors
                .iter()
                .map(|(asset, behavior)| ((*asset).to_string(), behavior.clone()))
                .collect(),
            calls: Mutex::new(Vec::new()),
            in_flight: AtomicUsize::new(0),
            max_in_flight: AtomicUsize::new(0),
        }
    }

    fn calls(&self) -> Vec<(String, HourRange)> {
        let mut calls = self
            .calls
            .lock()
            .unwrap_or_else(|error| panic!("{error:?}"))
            .clone();
        calls.sort_by(|left, right| left.0.cmp(&right.0));
        calls
    }
}

impl PriceSource for FakeSource {
    async fn hourly_closes(
        &self,
        asset: &str,
        range: HourRange,
    ) -> Result<Option<SourcedCloses>, AppError> {
        self.calls
            .lock()
            .unwrap_or_else(|error| panic!("{error:?}"))
            .push((asset.to_string(), range));
        let now_in_flight = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_in_flight
            .fetch_max(now_in_flight, Ordering::SeqCst);
        for _ in 0..3 {
            tokio::task::yield_now().await;
        }
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        let sourced = |closes| {
            Ok(Some(SourcedCloses {
                source: self.name.to_string(),
                closes,
            }))
        };
        match self.behaviors.get(asset).cloned() {
            Some(Behavior::Hourly(close)) => sourced(
                (0..range.hour_count())
                    .map(|offset| HourlyClose {
                        hour_start: range.start() + Duration::hours(offset),
                        close,
                    })
                    .collect(),
            ),
            Some(Behavior::Fixed(closes)) => sourced(closes),
            Some(Behavior::Fail(reason)) => Err(AppError::PriceSource(reason)),
            Some(Behavior::Unavailable) | None => Ok(None),
        }
    }
}

fn decimal(text: &str) -> Decimal {
    Decimal::from_str(text).unwrap_or_else(|error| panic!("{error:?}"))
}

fn hour(day: u32, hour: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 6, day, hour, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("nilai kosong"))
}

fn clock() -> FixedClock {
    FixedClock(hour(15, 10) + Duration::minutes(37) + Duration::seconds(12))
}

fn outcome_of<'a>(report: &'a [AssetRefresh], asset: &str) -> &'a RefreshOutcome {
    &report
        .iter()
        .find(|refresh| refresh.asset == asset)
        .unwrap_or_else(|| panic!("{asset} tidak ada di laporan"))
        .outcome
}

fn assets(names: &[&str]) -> Vec<String> {
    names.iter().map(|name| (*name).to_string()).collect()
}

#[tokio::test]
async fn new_assets_get_a_full_backfill_and_btc_is_always_included() {
    let store = InMemoryPriceStore::default();
    let source = FakeSource::new(
        "binance",
        &[
            ("BTC", Behavior::Hourly(decimal("60000"))),
            ("ETH", Behavior::Hourly(decimal("3000.5"))),
        ],
    );

    let report = refresh_prices(&store, &source, &clock(), &assets(&["ETH", "USDT", "ETH"]))
        .await
        .unwrap();

    let end = hour(15, 10);
    let backfill = HourRange::new(end - Duration::days(BACKFILL_DAYS), end).unwrap();
    assert_eq!(report.complete_through, end);
    assert_eq!(
        source.calls(),
        vec![("BTC".to_string(), backfill), ("ETH".to_string(), backfill)]
    );
    let expected_rows = u64::try_from(backfill.hour_count()).unwrap();
    for asset in ["BTC", "ETH"] {
        assert_eq!(
            outcome_of(&report.assets, asset),
            &RefreshOutcome::Stored {
                source: "binance".to_string(),
                requested: backfill,
                inserted: expected_rows,
            }
        );
    }
    assert_eq!(report.assets.len(), 2);
    assert_eq!(
        store.last_stored_hour("ETH").await.unwrap(),
        Some(end - Duration::hours(1))
    );
    assert_eq!(store.last_stored_hour("USDT").await.unwrap(), None);
}

#[tokio::test]
async fn existing_assets_resume_after_the_last_stored_hour() {
    let store = InMemoryPriceStore::default();
    let last = hour(15, 6);
    store
        .insert_closes(
            "BTC",
            "binance",
            &[HourlyClose {
                hour_start: last,
                close: decimal("1"),
            }],
        )
        .await
        .unwrap();
    let source = FakeSource::new("binance", &[("BTC", Behavior::Hourly(decimal("2")))]);

    let report = refresh_prices(&store, &source, &clock(), &[])
        .await
        .unwrap();

    let resumed = HourRange::new(last + Duration::hours(1), hour(15, 10)).unwrap();
    assert_eq!(source.calls(), vec![("BTC".to_string(), resumed)]);
    assert_eq!(
        outcome_of(&report.assets, "BTC"),
        &RefreshOutcome::Stored {
            source: "binance".to_string(),
            requested: resumed,
            inserted: 3,
        }
    );
}

#[tokio::test]
async fn a_second_run_in_the_same_hour_fetches_nothing_and_changes_nothing() {
    let store = InMemoryPriceStore::default();
    let source = FakeSource::new("binance", &[("BTC", Behavior::Hourly(decimal("5")))]);
    refresh_prices(&store, &source, &clock(), &[])
        .await
        .unwrap();
    let before = store.latest_close("BTC").await.unwrap();

    let later_same_hour = FixedClock(hour(15, 10) + Duration::minutes(59));
    let report = refresh_prices(&store, &source, &later_same_hour, &[])
        .await
        .unwrap();

    assert_eq!(outcome_of(&report.assets, "BTC"), &RefreshOutcome::UpToDate);
    assert_eq!(source.calls().len(), 1);
    assert_eq!(store.latest_close("BTC").await.unwrap(), before);
}

#[tokio::test]
async fn overlapping_batches_insert_only_missing_hours() {
    let store = InMemoryPriceStore::default();
    let closes: Vec<HourlyClose> = (0..3)
        .map(|offset| HourlyClose {
            hour_start: hour(10, offset),
            close: decimal("7"),
        })
        .collect();
    assert_eq!(
        store
            .insert_closes("BTC", "binance", &closes)
            .await
            .unwrap(),
        3
    );
    assert_eq!(
        store
            .insert_closes("BTC", "binance", &closes)
            .await
            .unwrap(),
        0
    );
    let changed = [HourlyClose {
        hour_start: hour(10, 1),
        close: decimal("99"),
    }];
    assert_eq!(
        store
            .insert_closes("BTC", "coingecko", &changed)
            .await
            .unwrap(),
        0
    );
    let series = store
        .price_series(
            "BTC",
            PriceInterval::OneHour,
            HourRange::new(hour(10, 0), hour(10, 3)).unwrap(),
        )
        .await
        .unwrap();
    assert!(series.iter().all(|point| point.close == decimal("7")));
}

#[tokio::test]
async fn the_incomplete_current_hour_is_never_requested() {
    let store = InMemoryPriceStore::default();
    let source = FakeSource::new("binance", &[("BTC", Behavior::Hourly(decimal("5")))]);
    let just_before_the_hour = FixedClock(hour(15, 10) - Duration::nanoseconds(1));

    refresh_prices(&store, &source, &just_before_the_hour, &[])
        .await
        .unwrap();

    assert_eq!(source.calls()[0].1.end(), hour(15, 9));
}

#[tokio::test]
async fn a_long_absent_asset_is_capped_to_the_backfill_window() {
    let store = InMemoryPriceStore::default();
    let ancient = hour(15, 10) - Duration::days(BACKFILL_DAYS * 2);
    store
        .insert_closes(
            "BTC",
            "binance",
            &[HourlyClose {
                hour_start: ancient,
                close: decimal("1"),
            }],
        )
        .await
        .unwrap();
    let source = FakeSource::new("binance", &[("BTC", Behavior::Hourly(decimal("2")))]);

    refresh_prices(&store, &source, &clock(), &[])
        .await
        .unwrap();

    assert_eq!(
        source.calls()[0].1.start(),
        hour(15, 10) - Duration::days(BACKFILL_DAYS)
    );
}

#[tokio::test]
async fn fallback_is_used_only_when_the_primary_does_not_list_the_asset() {
    let store = InMemoryPriceStore::default();
    let primary = FakeSource::new(
        "binance",
        &[
            ("BTC", Behavior::Hourly(decimal("1"))),
            ("AAA", Behavior::Unavailable),
            ("BBB", Behavior::Fail("HTTP 429".to_string())),
        ],
    );
    let fallback = FakeSource::new(
        "coingecko",
        &[
            ("AAA", Behavior::Hourly(decimal("0.5"))),
            ("BBB", Behavior::Hourly(decimal("0.5"))),
        ],
    );
    let source = FallbackPriceSource { primary, fallback };

    let report = refresh_prices(&store, &source, &clock(), &assets(&["AAA", "BBB", "CCC"]))
        .await
        .unwrap();

    assert!(matches!(
        outcome_of(&report.assets, "AAA"),
        RefreshOutcome::Stored { source, .. } if source == "coingecko"
    ));
    assert!(matches!(
        outcome_of(&report.assets, "BTC"),
        RefreshOutcome::Stored { source, .. } if source == "binance"
    ));
    assert!(
        matches!(outcome_of(&report.assets, "BBB"), RefreshOutcome::Failed(reason) if reason.contains("429"))
    );
    assert_eq!(
        outcome_of(&report.assets, "CCC"),
        &RefreshOutcome::Unavailable
    );
    let fallback_assets: Vec<String> = source
        .fallback
        .calls()
        .into_iter()
        .map(|(asset, _)| asset)
        .collect();
    assert_eq!(fallback_assets, assets(&["AAA", "CCC"]));
    assert_eq!(store.last_stored_hour("BBB").await.unwrap(), None);
    assert_eq!(store.last_stored_hour("CCC").await.unwrap(), None);
}

#[tokio::test]
async fn hostile_batches_are_rejected_whole_without_stopping_other_assets() {
    let end = hour(15, 10);
    let inside = end - Duration::hours(2);
    let close = |hour_start, text: &str| HourlyClose {
        hour_start,
        close: decimal(text),
    };
    let cases: Vec<(&str, Vec<HourlyClose>)> = vec![
        ("AAA", vec![close(end, "1")]),
        ("BBB", vec![close(end - Duration::days(400), "1")]),
        ("CCC", vec![close(inside + Duration::minutes(30), "1")]),
        ("DDD", vec![close(inside, "0")]),
        ("EEE", vec![close(inside, "-3")]),
        ("FFF", vec![close(inside, "1"), close(inside, "2")]),
        (
            "GGG",
            vec![close(inside, "1"), close(inside - Duration::hours(1), "2")],
        ),
        ("HHH", vec![close(inside, "10000000000")]),
        (
            "III",
            vec![
                close(inside - Duration::hours(1), "1"),
                close(inside, "0.0000000000000000001"),
            ],
        ),
    ];
    let mut behaviors: Vec<(&str, Behavior)> = cases
        .iter()
        .map(|(asset, closes)| (*asset, Behavior::Fixed(closes.clone())))
        .collect();
    behaviors.push(("BTC", Behavior::Hourly(decimal("1"))));
    let source = FakeSource::new("binance", &behaviors);
    let store = InMemoryPriceStore::default();
    let names: Vec<String> = cases
        .iter()
        .map(|(asset, _)| (*asset).to_string())
        .collect();

    let report = refresh_prices(&store, &source, &clock(), &names)
        .await
        .unwrap();

    for (asset, _) in &cases {
        assert!(
            matches!(outcome_of(&report.assets, asset), RefreshOutcome::Failed(_)),
            "{asset}: {:?}",
            outcome_of(&report.assets, asset)
        );
        assert_eq!(
            store.last_stored_hour(asset).await.unwrap(),
            None,
            "{asset}"
        );
    }
    assert!(matches!(
        outcome_of(&report.assets, "BTC"),
        RefreshOutcome::Stored { .. }
    ));
}

#[tokio::test]
async fn prices_are_rounded_half_even_to_eighteen_places() {
    let inside = hour(15, 9);
    let source = FakeSource::new(
        "binance",
        &[
            ("BTC", Behavior::Unavailable),
            (
                "AAA",
                Behavior::Fixed(vec![HourlyClose {
                    hour_start: inside,
                    close: decimal("0.0000000000000000125"),
                }]),
            ),
        ],
    );
    let store = InMemoryPriceStore::default();

    refresh_prices(&store, &source, &clock(), &assets(&["AAA"]))
        .await
        .unwrap();

    assert_eq!(
        store
            .latest_close("AAA")
            .await
            .unwrap()
            .map(|close| close.close),
        Some(decimal("0.000000000000000012"))
    );
}

#[tokio::test]
async fn malformed_symbols_and_source_names_never_reach_storage() {
    let source = FakeSource::new("Bad Source!", &[("BTC", Behavior::Hourly(decimal("1")))]);
    let store = InMemoryPriceStore::default();
    let hostile = assets(&["btc", "BTC/../X", "", "ABCDEFGHIJKLMNOPQRSTU", "ÉTH"]);

    let report = refresh_prices(&store, &source, &clock(), &hostile)
        .await
        .unwrap();

    let requested: Vec<String> = source.calls().into_iter().map(|(asset, _)| asset).collect();
    assert_eq!(requested, assets(&["BTC"]));
    assert_eq!(report.assets.len(), hostile.len() + 1);
    assert!(report
        .assets
        .iter()
        .all(|refresh| matches!(refresh.outcome, RefreshOutcome::Failed(_))));
    assert_eq!(store.last_stored_hour("BTC").await.unwrap(), None);
}

#[tokio::test]
async fn fetches_run_concurrently_but_never_above_the_bound() {
    let names = assets(&["A1", "A2", "A3", "A4", "A5", "A6", "A7", "A8", "A9"]);
    let behaviors: Vec<(&str, Behavior)> = names
        .iter()
        .map(|name| (name.as_str(), Behavior::Hourly(decimal("1"))))
        .collect();
    let source = FakeSource::new("binance", &behaviors);
    let store = InMemoryPriceStore::default();

    refresh_prices(&store, &source, &clock(), &names)
        .await
        .unwrap();

    let max_in_flight = source.max_in_flight.load(Ordering::SeqCst);
    assert!(max_in_flight > 1, "{max_in_flight}");
    assert!(
        max_in_flight <= MAX_CONCURRENT_PRICE_FETCHES,
        "{max_in_flight}"
    );
    assert_eq!(source.calls().len(), 10);
}

async fn seeded_series_store() -> InMemoryPriceStore {
    let store = InMemoryPriceStore::default();
    let start = Utc
        .with_ymd_and_hms(2026, 6, 6, 20, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("nilai kosong"));
    let closes: Vec<HourlyClose> = (0..240)
        .filter(|offset| offset % 7 != 3)
        .map(|offset| HourlyClose {
            hour_start: start + Duration::hours(offset),
            close: Decimal::from(1000 + offset),
        })
        .collect();
    store
        .insert_closes("BTC", "binance", &closes)
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    store
}

#[tokio::test]
async fn price_series_takes_the_last_close_of_each_utc_bucket() {
    let store = seeded_series_store().await;
    let range = HourRange::new(hour(7, 0), hour(14, 0)).unwrap();

    let daily = price_series(&store, "BTC", PriceInterval::OneDay, range)
        .await
        .unwrap();
    assert_eq!(daily.len(), 7);
    assert_eq!(daily[0].bucket_start, hour(7, 0));
    let last_hour_of_day_one = (hour(7, 23) - hour(6, 20)).num_hours();
    assert_eq!(daily[0].close, Decimal::from(1000 + last_hour_of_day_one));

    let four_hourly = price_series(&store, "BTC", PriceInterval::FourHours, range)
        .await
        .unwrap();
    assert_eq!(four_hourly.len(), 42);
    assert!(four_hourly
        .iter()
        .all(|point| point.bucket_start.timestamp() % (4 * 3600) == 0));

    assert_eq!(
        four_hourly
            .iter()
            .find(|point| point.bucket_start == hour(8, 0))
            .map(|point| point.close),
        Some(Decimal::from(1030))
    );

    let weekly = price_series(&store, "BTC", PriceInterval::OneWeek, range)
        .await
        .unwrap();
    let monday = Utc.with_ymd_and_hms(2026, 6, 8, 0, 0, 0).single().unwrap();
    assert_eq!(
        weekly,
        vec![
            PricePoint {
                bucket_start: monday - Duration::weeks(1),
                close: Decimal::from(1027),
            },
            PricePoint {
                bucket_start: monday,
                close: Decimal::from(1170),
            },
        ]
    );

    let hourly = price_series(&store, "BTC", PriceInterval::OneHour, range)
        .await
        .unwrap();
    assert!(hourly.len() < 7 * 24);
    assert!(hourly
        .iter()
        .all(|point: &PricePoint| range.contains(point.bucket_start)));
}

#[tokio::test]
async fn a_weekly_bucket_starting_before_the_range_keeps_its_monday_label_and_only_in_range_closes()
{
    let store = seeded_series_store().await;
    let monday_before = Utc.with_ymd_and_hms(2026, 6, 1, 0, 0, 0).single().unwrap();

    let sunday_only = price_series(
        &store,
        "BTC",
        PriceInterval::OneWeek,
        HourRange::new(hour(7, 5), hour(7, 9)).unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(
        sunday_only,
        vec![PricePoint {
            bucket_start: monday_before,
            close: Decimal::from(1012),
        }]
    );

    let next_week_only = price_series(
        &store,
        "BTC",
        PriceInterval::OneWeek,
        HourRange::new(hour(8, 0), hour(9, 0)).unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(
        next_week_only,
        vec![PricePoint {
            bucket_start: monday_before + Duration::weeks(1),
            close: Decimal::from(1051),
        }]
    );
}

#[tokio::test]
async fn price_series_rejects_bad_ranges_and_symbols() {
    let store = seeded_series_store().await;
    assert!(HourRange::new(hour(8, 0), hour(8, 0)).is_err());
    assert!(HourRange::new(hour(9, 0), hour(8, 0)).is_err());
    assert!(HourRange::new(hour(8, 0) + Duration::minutes(1), hour(9, 0)).is_err());
    let range = HourRange::new(hour(7, 0), hour(8, 0)).unwrap();
    for asset in ["", "btc", "BTC'--", "BTC;DROP"] {
        assert!(matches!(
            price_series(&store, asset, PriceInterval::OneHour, range).await,
            Err(AppError::InvalidQuery(_))
        ));
    }
    assert!(price_series(&store, "ETH", PriceInterval::OneDay, range)
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn settings_default_to_btc_and_zero_risk_free_and_round_trip() {
    let store = InMemorySettingsStore::default();
    let defaults = load_settings(&store).await.unwrap();
    assert_eq!(defaults.benchmark_asset, "BTC");
    assert_eq!(defaults.risk_free_rate, Decimal::ZERO);
    assert!(defaults.target_allocation.is_empty());

    let edited = Settings {
        risk_free_rate: decimal("0.0425"),
        benchmark_asset: "ETH".to_string(),
        target_allocation: [
            ("BTC".to_string(), decimal("0.6")),
            ("USDT".to_string(), decimal("0.4")),
        ]
        .into_iter()
        .collect(),
        backup_target: Some("D:/backup".to_string()),
        backup_interval_hours: Some(24),
    };
    update_settings(&store, &edited).await.unwrap();
    assert_eq!(load_settings(&store).await.unwrap(), edited);
}

#[tokio::test]
async fn invalid_settings_are_rejected_and_not_saved() {
    let store = InMemorySettingsStore::default();
    let targets = |pairs: &[(&str, &str)]| -> BTreeMap<String, Decimal> {
        pairs
            .iter()
            .map(|(asset, weight)| ((*asset).to_string(), decimal(weight)))
            .collect()
    };
    let base = Settings::default();
    let invalid = vec![
        Settings {
            risk_free_rate: decimal("1.01"),
            ..base.clone()
        },
        Settings {
            risk_free_rate: decimal("-1.5"),
            ..base.clone()
        },
        Settings {
            risk_free_rate: decimal("0.000000001"),
            ..base.clone()
        },
        Settings {
            benchmark_asset: "USDT".to_string(),
            ..base.clone()
        },
        Settings {
            benchmark_asset: "btc".to_string(),
            ..base.clone()
        },
        Settings {
            benchmark_asset: String::new(),
            ..base.clone()
        },
        Settings {
            target_allocation: targets(&[("BTC", "0.7"), ("ETH", "0.4")]),
            ..base.clone()
        },
        Settings {
            target_allocation: targets(&[("BTC", "-0.1")]),
            ..base.clone()
        },
        Settings {
            target_allocation: targets(&[("BTC", "1.5")]),
            ..base.clone()
        },
        Settings {
            target_allocation: targets(&[("bt c", "0.1")]),
            ..base.clone()
        },
        Settings {
            target_allocation: (0..=MAX_TARGET_ALLOCATION_ENTRIES)
                .map(|index| (format!("A{index}"), Decimal::ZERO))
                .collect(),
            ..base.clone()
        },
        Settings {
            backup_target: Some("  ".to_string()),
            ..base.clone()
        },
        Settings {
            backup_target: Some(" \t\n ".to_string()),
            ..base.clone()
        },
        Settings {
            backup_target: Some("x".repeat(1025)),
            ..base.clone()
        },
        Settings {
            backup_interval_hours: Some(0),
            ..base.clone()
        },
        Settings {
            backup_interval_hours: Some(8761),
            ..base.clone()
        },
    ];
    for settings in invalid {
        let outcome = update_settings(&store, &settings).await;
        assert!(
            matches!(outcome, Err(AppError::InvalidSettings(_))),
            "{settings:?}: {outcome:?}"
        );
        let direct = store.save_settings(&settings).await;
        assert!(
            matches!(direct, Err(AppError::InvalidSettings(_))),
            "{settings:?}: {direct:?}"
        );
    }
    assert_eq!(load_settings(&store).await.unwrap(), Settings::default());

    let boundary = Settings {
        risk_free_rate: decimal("-1"),
        target_allocation: targets(&[("BTC", "0.5"), ("ETH", "0.5")]),
        backup_interval_hours: Some(8760),
        ..base
    };
    update_settings(&store, &boundary).await.unwrap();
    let full = Settings {
        target_allocation: (0..MAX_TARGET_ALLOCATION_ENTRIES)
            .map(|index| (format!("A{index}"), decimal("0.01")))
            .collect(),
        ..Settings::default()
    };
    store.save_settings(&full).await.unwrap();
    assert_eq!(load_settings(&store).await.unwrap(), full);
}

#[test]
fn untrusted_text_is_clipped_on_a_character_boundary() {
    assert_eq!(clip_untrusted("pendek"), "pendek");
    let exact = "x".repeat(MAX_UNTRUSTED_TEXT_CHARS);
    assert_eq!(clip_untrusted(&exact), exact);
    let multibyte = "\u{e9}".repeat(MAX_UNTRUSTED_TEXT_CHARS + 1);
    let clipped = clip_untrusted(&multibyte);
    assert_eq!(clipped.chars().count(), MAX_UNTRUSTED_TEXT_CHARS);
    assert_eq!(clipped.len(), 2 * MAX_UNTRUSTED_TEXT_CHARS);
    assert_eq!(
        clip_untrusted(&"9".repeat(1024 * 1024)).len(),
        MAX_UNTRUSTED_TEXT_CHARS
    );
}
