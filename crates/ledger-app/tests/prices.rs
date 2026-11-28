use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::Duration as StdDuration;

use chrono::{DateTime, Duration, NaiveDate, TimeZone, Utc};
use ledger_app::{
    accept_price_jump, clip_untrusted, coin_id_candidates, daily_close_hour, day_start,
    load_settings, preview_source_closes, price_series, refresh_prices, update_settings,
    validate_asset_symbol, validate_coin_id, AppError, AssetRefresh, Clock, CoinCandidate,
    CoinDirectory, FallbackPriceSource, HourRange, HourlyClose, InMemoryPriceStore,
    InMemorySettingsStore, PriceFailureKind, PriceInterval, PriceLookup, PricePoint, PriceSource,
    PriceStore, RefreshOutcome, Settings, SettingsStore, Sleeper, SourcedCloses, BACKFILL_DAYS,
    MAX_COIN_ID_BYTES, MAX_COIN_ID_ENTRIES, MAX_CONCURRENT_PRICE_FETCHES,
    MAX_GAP_RANGES_PER_REFRESH, MAX_PREVIEW_DAYS, MAX_PRICE_JUMP_RATIO,
    MAX_TARGET_ALLOCATION_ENTRIES, MAX_UNTRUSTED_TEXT_CHARS, PRICE_JUMP_RETRY_DELAY,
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
    NotListed,
    NeedsCoinId(Vec<CoinCandidate>),
    Fail(PriceFailureKind),
    Fixed(Vec<HourlyClose>),
    Split {
        cutoff: DateTime<Utc>,
        before: Box<Behavior>,
        after: Box<Behavior>,
    },
    StepAt {
        at: DateTime<Utc>,
        before: Decimal,
        after: Decimal,
    },
    Attempts(Vec<Behavior>),
}

#[derive(Default)]
struct RecordingSleeper {
    naps: Mutex<Vec<StdDuration>>,
}

impl RecordingSleeper {
    fn naps(&self) -> Vec<StdDuration> {
        self.naps
            .lock()
            .unwrap_or_else(|error| panic!("{error:?}"))
            .clone()
    }
}

struct NoSleep;

impl Sleeper for NoSleep {
    async fn sleep(&self, _duration: StdDuration) {}
}

impl Sleeper for RecordingSleeper {
    async fn sleep(&self, duration: StdDuration) {
        self.naps
            .lock()
            .unwrap_or_else(|error| panic!("{error:?}"))
            .push(duration);
    }
}

struct FakeSource {
    name: &'static str,
    behaviors: BTreeMap<String, Behavior>,
    calls: Mutex<Vec<(String, HourRange)>>,
    coin_ids: Mutex<BTreeMap<String, Option<String>>>,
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
            coin_ids: Mutex::new(BTreeMap::new()),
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

    fn coin_ids(&self) -> BTreeMap<String, Option<String>> {
        self.coin_ids
            .lock()
            .unwrap_or_else(|error| panic!("{error:?}"))
            .clone()
    }
}

impl PriceSource for FakeSource {
    async fn hourly_closes(
        &self,
        asset: &str,
        coin_id: Option<&str>,
        range: HourRange,
    ) -> Result<PriceLookup, AppError> {
        let attempt = {
            let mut calls = self
                .calls
                .lock()
                .unwrap_or_else(|error| panic!("{error:?}"));
            let attempt = calls.iter().filter(|(called, _)| called == asset).count();
            calls.push((asset.to_string(), range));
            attempt
        };
        self.coin_ids
            .lock()
            .unwrap_or_else(|error| panic!("{error:?}"))
            .insert(asset.to_string(), coin_id.map(str::to_string));
        let now_in_flight = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_in_flight
            .fetch_max(now_in_flight, Ordering::SeqCst);
        for _ in 0..3 {
            tokio::task::yield_now().await;
        }
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        let sourced = |closes| {
            Ok(PriceLookup::Found(SourcedCloses {
                source: self.name.to_string(),
                closes,
            }))
        };
        let behavior = match self.behaviors.get(asset).cloned() {
            Some(Behavior::Attempts(list)) => list.get(attempt).or(list.last()).cloned(),
            other => other,
        };
        let behavior = match behavior {
            Some(Behavior::Split {
                cutoff,
                before,
                after,
            }) => Some(if range.start() < cutoff {
                *before
            } else {
                *after
            }),
            other => other,
        };
        match behavior {
            Some(Behavior::Hourly(close)) => sourced(
                (0..range.hour_count())
                    .map(|offset| HourlyClose {
                        hour_start: range.start() + Duration::hours(offset),
                        close,
                    })
                    .collect(),
            ),
            Some(Behavior::Fixed(closes)) => sourced(closes),
            Some(Behavior::StepAt { at, before, after }) => sourced(
                (0..range.hour_count())
                    .map(|offset| {
                        let hour_start = range.start() + Duration::hours(offset);
                        HourlyClose {
                            hour_start,
                            close: if hour_start < at { before } else { after },
                        }
                    })
                    .collect(),
            ),
            Some(Behavior::Fail(kind)) => Err(AppError::PriceSource {
                kind,
                detail: format!("{} gagal: {kind:?}", self.name),
            }),
            Some(Behavior::NeedsCoinId(candidates)) => Ok(PriceLookup::NeedsCoinId(candidates)),
            Some(Behavior::NotListed | Behavior::Split { .. } | Behavior::Attempts(_)) | None => {
                Ok(PriceLookup::NotListed)
            }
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

fn no_coin_ids() -> BTreeMap<String, String> {
    BTreeMap::new()
}

fn coin_ids(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(asset, id)| ((*asset).to_string(), (*id).to_string()))
        .collect()
}

fn candidate(id: &str) -> CoinCandidate {
    CoinCandidate {
        id: id.to_string(),
        symbol: "bbb".to_string(),
        name: format!("Token {id}"),
    }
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

    let report = refresh_prices(
        &store,
        &source,
        &clock(),
        &NoSleep,
        &assets(&["ETH", "USDT", "ETH"]),
        &no_coin_ids(),
    )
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

    let report = refresh_prices(&store, &source, &clock(), &NoSleep, &[], &no_coin_ids())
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
    refresh_prices(&store, &source, &clock(), &NoSleep, &[], &no_coin_ids())
        .await
        .unwrap();
    let before = store.latest_close("BTC").await.unwrap();

    let later_same_hour = FixedClock(hour(15, 10) + Duration::minutes(59));
    let report = refresh_prices(
        &store,
        &source,
        &later_same_hour,
        &NoSleep,
        &[],
        &no_coin_ids(),
    )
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

    refresh_prices(
        &store,
        &source,
        &just_before_the_hour,
        &NoSleep,
        &[],
        &no_coin_ids(),
    )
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

    refresh_prices(&store, &source, &clock(), &NoSleep, &[], &no_coin_ids())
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
            ("AAA", Behavior::NotListed),
            ("BBB", Behavior::Fail(PriceFailureKind::RateLimited)),
            ("DDD", Behavior::NeedsCoinId(vec![candidate("delta")])),
        ],
    );
    let fallback = FakeSource::new(
        "coingecko",
        &[
            ("AAA", Behavior::Hourly(decimal("0.5"))),
            ("BBB", Behavior::Hourly(decimal("0.5"))),
            ("BTC", Behavior::Hourly(decimal("0.5"))),
            ("DDD", Behavior::Hourly(decimal("0.5"))),
        ],
    );
    let source = FallbackPriceSource { primary, fallback };

    let report = refresh_prices(
        &store,
        &source,
        &clock(),
        &NoSleep,
        &assets(&["AAA", "BBB", "CCC", "DDD"]),
        &coin_ids(&[("AAA", "alpha-token")]),
    )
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
    assert!(matches!(
        outcome_of(&report.assets, "BBB"),
        RefreshOutcome::Failed {
            kind: PriceFailureKind::RateLimited,
            retryable: true,
            ..
        }
    ));
    assert_eq!(
        outcome_of(&report.assets, "CCC"),
        &RefreshOutcome::NotListed
    );
    assert_eq!(
        outcome_of(&report.assets, "DDD"),
        &RefreshOutcome::NeedsCoinId {
            candidates: vec![candidate("delta")]
        }
    );
    assert_eq!(
        source.fallback.coin_ids().get("AAA"),
        Some(&Some("alpha-token".to_string()))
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
async fn mapped_coin_ids_reach_the_source_and_missing_ids_ask_for_a_choice() {
    let candidates = vec![candidate("beta-one"), candidate("beta-two")];
    let source = FakeSource::new(
        "coingecko",
        &[
            ("AAA", Behavior::Hourly(decimal("2"))),
            ("BBB", Behavior::NeedsCoinId(candidates.clone())),
            ("BTC", Behavior::Hourly(decimal("3"))),
        ],
    );
    let store = InMemoryPriceStore::default();

    let report = refresh_prices(
        &store,
        &source,
        &clock(),
        &NoSleep,
        &assets(&["AAA", "BBB"]),
        &coin_ids(&[("AAA", "alpha-token"), ("CCC", "unused-id")]),
    )
    .await
    .unwrap();

    assert_eq!(
        source.coin_ids(),
        [
            ("AAA".to_string(), Some("alpha-token".to_string())),
            ("BBB".to_string(), None),
            ("BTC".to_string(), None),
        ]
        .into_iter()
        .collect()
    );
    assert_eq!(
        outcome_of(&report.assets, "BBB"),
        &RefreshOutcome::NeedsCoinId { candidates }
    );
    assert!(matches!(
        outcome_of(&report.assets, "AAA"),
        RefreshOutcome::Stored { .. }
    ));
    assert_eq!(store.last_stored_hour("BBB").await.unwrap(), None);
}

#[tokio::test]
async fn failures_carry_their_kind_and_retry_hint_without_stopping_other_assets() {
    let cases = [
        ("AAA", PriceFailureKind::RateLimited, true),
        ("BBB", PriceFailureKind::Network, true),
        ("CCC", PriceFailureKind::Status(500), true),
        ("DDD", PriceFailureKind::Status(503), true),
        ("EEE", PriceFailureKind::Status(404), false),
        ("FFF", PriceFailureKind::Status(400), false),
        ("GGG", PriceFailureKind::Status(499), false),
        ("HHH", PriceFailureKind::Malformed, false),
        ("III", PriceFailureKind::Other, false),
    ];
    let mut behaviors: Vec<(&str, Behavior)> = cases
        .iter()
        .map(|(asset, kind, _)| (*asset, Behavior::Fail(*kind)))
        .collect();
    behaviors.push(("BTC", Behavior::Hourly(decimal("4"))));
    let source = FakeSource::new("binance", &behaviors);
    let store = InMemoryPriceStore::default();
    let names: Vec<String> = cases
        .iter()
        .map(|(asset, _, _)| (*asset).to_string())
        .collect();

    let report = refresh_prices(&store, &source, &clock(), &NoSleep, &names, &no_coin_ids())
        .await
        .unwrap();

    for (asset, expected_kind, expected_retryable) in cases {
        match outcome_of(&report.assets, asset) {
            RefreshOutcome::Failed {
                kind,
                retryable,
                detail,
            } => {
                assert_eq!(*kind, expected_kind, "{asset}");
                assert_eq!(*retryable, expected_retryable, "{asset}");
                assert!(detail.contains("binance"), "{asset}: {detail}");
            }
            other => panic!("{asset}: {other:?}"),
        }
    }
    assert!(matches!(
        outcome_of(&report.assets, "BTC"),
        RefreshOutcome::Stored { .. }
    ));
    assert!(!PriceFailureKind::Rejected.is_retryable());
    assert!(!PriceFailureKind::Store.is_retryable());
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

    let report = refresh_prices(&store, &source, &clock(), &NoSleep, &names, &no_coin_ids())
        .await
        .unwrap();

    for (asset, _) in &cases {
        assert!(
            matches!(
                outcome_of(&report.assets, asset),
                RefreshOutcome::Failed {
                    kind: PriceFailureKind::Rejected,
                    retryable: false,
                    ..
                }
            ),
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
            ("BTC", Behavior::NotListed),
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

    refresh_prices(
        &store,
        &source,
        &clock(),
        &NoSleep,
        &assets(&["AAA"]),
        &no_coin_ids(),
    )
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
    let hostile = assets(&[
        "btc",
        "BTC/../X",
        "",
        "ABCDEFGHIJKLMNOPQRSTU",
        "\u{e9}TH",
        "\u{725b} \u{6765}",
        "\u{725b}\u{7}",
        "\u{725b}\u{3002}",
    ]);

    let report = refresh_prices(
        &store,
        &source,
        &clock(),
        &NoSleep,
        &hostile,
        &no_coin_ids(),
    )
    .await
    .unwrap();

    let requested: Vec<String> = source.calls().into_iter().map(|(asset, _)| asset).collect();
    assert_eq!(requested, assets(&["BTC"]));
    assert_eq!(report.assets.len(), hostile.len() + 1);
    assert!(report.assets.iter().all(|refresh| matches!(
        refresh.outcome,
        RefreshOutcome::Failed {
            retryable: false,
            ..
        }
    )));
    assert!(matches!(
        outcome_of(&report.assets, "BTC"),
        RefreshOutcome::Failed {
            kind: PriceFailureKind::Rejected,
            ..
        }
    ));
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

    refresh_prices(&store, &source, &clock(), &NoSleep, &names, &no_coin_ids())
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

fn june(day: u32) -> NaiveDate {
    NaiveDate::from_ymd_opt(2026, 6, day).unwrap_or_else(|| panic!("nilai kosong"))
}

fn whole_days(first: NaiveDate, after_last: NaiveDate) -> HourRange {
    HourRange::new(day_start(first), day_start(after_last))
        .unwrap_or_else(|error| panic!("{error:?}"))
}

fn btc_call(range: HourRange) -> (String, HourRange) {
    ("BTC".to_string(), range)
}

fn refresh_of<'a>(report: &'a [AssetRefresh], asset: &str) -> &'a AssetRefresh {
    report
        .iter()
        .find(|refresh| refresh.asset == asset)
        .unwrap_or_else(|| panic!("{asset} tidak ada di laporan"))
}

async fn seed_daily_closes(store: &InMemoryPriceStore, asset: &str, days: &[NaiveDate]) {
    let closes: Vec<HourlyClose> = days
        .iter()
        .map(|day| HourlyClose {
            hour_start: daily_close_hour(*day),
            close: decimal("3"),
        })
        .collect();
    store
        .insert_closes(asset, "binance", &closes)
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
}

async fn seed_june_except(store: &InMemoryPriceStore, first: u32, skipped: &[u32]) {
    let days: Vec<NaiveDate> = (first..=14)
        .filter(|day| !skipped.contains(day))
        .map(june)
        .collect();
    seed_daily_closes(store, "BTC", &days).await;
}

fn tail_of_june_15() -> HourRange {
    HourRange::new(hour(15, 0), hour(15, 10)).unwrap_or_else(|error| panic!("{error:?}"))
}

#[tokio::test]
async fn one_interior_gap_is_fetched_as_one_range_and_a_rerun_asks_for_nothing() {
    let store = InMemoryPriceStore::default();
    seed_june_except(&store, 1, &[5, 6, 7]).await;
    let source = FakeSource::new("binance", &[("BTC", Behavior::Hourly(decimal("2")))]);

    let report = refresh_prices(&store, &source, &clock(), &NoSleep, &[], &no_coin_ids())
        .await
        .unwrap();

    assert_eq!(
        source.calls(),
        vec![
            btc_call(tail_of_june_15()),
            btc_call(whole_days(june(5), june(8)))
        ]
    );
    let btc = refresh_of(&report.assets, "BTC");
    assert_eq!(
        btc.outcome,
        RefreshOutcome::Stored {
            source: "binance".to_string(),
            requested: tail_of_june_15(),
            inserted: 10,
        }
    );
    assert_eq!(
        (btc.gap_days_filled, btc.gap_days_remaining),
        (Some(3), Some(0))
    );
    assert_eq!(
        store
            .daily_closes("BTC", june(1), june(14))
            .await
            .unwrap()
            .len(),
        14
    );
    assert_eq!(
        store
            .price_series("BTC", PriceInterval::OneHour, whole_days(june(5), june(8)))
            .await
            .unwrap()
            .len(),
        72
    );

    let again = refresh_prices(&store, &source, &clock(), &NoSleep, &[], &no_coin_ids())
        .await
        .unwrap();

    assert_eq!(source.calls().len(), 2);
    let btc = refresh_of(&again.assets, "BTC");
    assert_eq!(btc.outcome, RefreshOutcome::UpToDate);
    assert_eq!(
        (btc.gap_days_filled, btc.gap_days_remaining),
        (Some(0), Some(0))
    );
}

#[tokio::test]
async fn separate_gaps_are_fetched_as_separate_ranges_oldest_first() {
    let store = InMemoryPriceStore::default();
    seed_june_except(&store, 1, &[3, 8, 9]).await;
    let source = FakeSource::new("binance", &[("BTC", Behavior::Hourly(decimal("2")))]);

    let report = refresh_prices(&store, &source, &clock(), &NoSleep, &[], &no_coin_ids())
        .await
        .unwrap();

    assert_eq!(
        source.calls(),
        vec![
            btc_call(tail_of_june_15()),
            btc_call(whole_days(june(3), june(4))),
            btc_call(whole_days(june(8), june(10))),
        ]
    );
    let btc = refresh_of(&report.assets, "BTC");
    assert_eq!(
        (btc.gap_days_filled, btc.gap_days_remaining),
        (Some(3), Some(0))
    );
}

#[tokio::test]
async fn days_before_the_first_stored_close_are_not_gaps() {
    let store = InMemoryPriceStore::default();
    seed_june_except(&store, 10, &[11]).await;
    let source = FakeSource::new("binance", &[("BTC", Behavior::Hourly(decimal("2")))]);

    let report = refresh_prices(&store, &source, &clock(), &NoSleep, &[], &no_coin_ids())
        .await
        .unwrap();

    assert_eq!(
        source.calls(),
        vec![
            btc_call(tail_of_june_15()),
            btc_call(whole_days(june(11), june(12)))
        ]
    );
    let btc = refresh_of(&report.assets, "BTC");
    assert_eq!(
        (btc.gap_days_filled, btc.gap_days_remaining),
        (Some(1), Some(0))
    );
}

#[tokio::test]
async fn gap_ranges_beyond_the_cap_wait_for_the_next_refresh() {
    let store = InMemoryPriceStore::default();
    let beyond_cap = 5;
    let runs = MAX_GAP_RANGES_PER_REFRESH + beyond_cap;
    let first = june(14) - Duration::days(2 * i64::try_from(runs).unwrap());
    let seeded: Vec<NaiveDate> = (0..=runs)
        .map(|step| first + Duration::days(2 * i64::try_from(step).unwrap()))
        .collect();
    seed_daily_closes(&store, "BTC", &seeded).await;
    let source = FakeSource::new("binance", &[("BTC", Behavior::Hourly(decimal("2")))]);

    let report = refresh_prices(&store, &source, &clock(), &NoSleep, &[], &no_coin_ids())
        .await
        .unwrap();

    let expected_gaps: Vec<(String, HourRange)> = seeded
        .iter()
        .take(MAX_GAP_RANGES_PER_REFRESH)
        .map(|day| {
            btc_call(whole_days(
                *day + Duration::days(1),
                *day + Duration::days(2),
            ))
        })
        .collect();
    let calls = source.calls();
    assert_eq!(calls[0], btc_call(tail_of_june_15()));
    assert_eq!(calls[1..], expected_gaps[..]);
    let btc = refresh_of(&report.assets, "BTC");
    let cap = u32::try_from(MAX_GAP_RANGES_PER_REFRESH).unwrap();
    let beyond_cap_days = u32::try_from(beyond_cap).unwrap();
    assert_eq!(
        (btc.gap_days_filled, btc.gap_days_remaining),
        (Some(cap), Some(beyond_cap_days))
    );

    let next = refresh_prices(&store, &source, &clock(), &NoSleep, &[], &no_coin_ids())
        .await
        .unwrap();
    let btc = refresh_of(&next.assets, "BTC");
    assert_eq!(
        (btc.gap_days_filled, btc.gap_days_remaining),
        (Some(beyond_cap_days), Some(0))
    );
    assert_eq!(source.calls().len(), 1 + runs);
}

#[tokio::test]
async fn a_gap_the_source_cannot_fill_stays_remaining_and_keeps_the_tail_outcome() {
    let gap_behaviors = [
        Behavior::Fixed(Vec::new()),
        Behavior::Fixed(vec![HourlyClose {
            hour_start: hour(15, 10),
            close: decimal("1"),
        }]),
        Behavior::Fail(PriceFailureKind::Network),
        Behavior::NotListed,
        Behavior::NeedsCoinId(vec![candidate("gamma")]),
    ];
    for gap_behavior in gap_behaviors {
        let store = InMemoryPriceStore::default();
        seed_june_except(&store, 1, &[5]).await;
        let source = FakeSource::new(
            "binance",
            &[(
                "BTC",
                Behavior::Split {
                    cutoff: hour(15, 0),
                    before: Box::new(gap_behavior),
                    after: Box::new(Behavior::Hourly(decimal("2"))),
                },
            )],
        );

        let report = refresh_prices(&store, &source, &clock(), &NoSleep, &[], &no_coin_ids())
            .await
            .unwrap();

        assert_eq!(
            source.calls(),
            vec![
                btc_call(tail_of_june_15()),
                btc_call(whole_days(june(5), june(6)))
            ]
        );
        let btc = refresh_of(&report.assets, "BTC");
        assert_eq!(
            btc.outcome,
            RefreshOutcome::Stored {
                source: "binance".to_string(),
                requested: tail_of_june_15(),
                inserted: 10,
            }
        );
        assert_eq!(
            (btc.gap_days_filled, btc.gap_days_remaining),
            (Some(0), Some(1))
        );
        assert_eq!(
            store
                .price_series("BTC", PriceInterval::OneHour, whole_days(june(5), june(6)))
                .await
                .unwrap(),
            Vec::new()
        );
    }
}

#[tokio::test]
async fn todays_close_is_not_a_gap_until_its_hour_has_ended() {
    let seeded_store = || async {
        let store = InMemoryPriceStore::default();
        seed_daily_closes(&store, "BTC", &[june(10), june(11), june(12)]).await;
        store
            .insert_closes(
                "BTC",
                "binance",
                &[HourlyClose {
                    hour_start: hour(15, 22),
                    close: decimal("3"),
                }],
            )
            .await
            .unwrap();
        store
    };

    let store = seeded_store().await;
    let source = FakeSource::new("binance", &[("BTC", Behavior::Fixed(Vec::new()))]);
    let during_the_last_hour = FixedClock(hour(15, 23) + Duration::minutes(59));
    let report = refresh_prices(
        &store,
        &source,
        &during_the_last_hour,
        &NoSleep,
        &[],
        &no_coin_ids(),
    )
    .await
    .unwrap();

    assert_eq!(
        source.calls(),
        vec![btc_call(whole_days(june(13), june(15)))]
    );
    let btc = refresh_of(&report.assets, "BTC");
    assert_eq!(btc.outcome, RefreshOutcome::UpToDate);
    assert_eq!(
        (btc.gap_days_filled, btc.gap_days_remaining),
        (Some(0), Some(2))
    );

    let store = seeded_store().await;
    let source = FakeSource::new("binance", &[("BTC", Behavior::Fixed(Vec::new()))]);
    let report = refresh_prices(
        &store,
        &source,
        &FixedClock(hour(16, 0)),
        &NoSleep,
        &[],
        &no_coin_ids(),
    )
    .await
    .unwrap();

    assert_eq!(
        source.calls(),
        vec![
            btc_call(HourRange::new(hour(15, 23), hour(16, 0)).unwrap()),
            btc_call(whole_days(june(13), june(16))),
        ]
    );
    let btc = refresh_of(&report.assets, "BTC");
    assert_eq!(
        (btc.gap_days_filled, btc.gap_days_remaining),
        (Some(0), Some(3))
    );
}

#[tokio::test]
async fn an_asset_without_any_stored_close_gets_no_gap_requests() {
    let store = InMemoryPriceStore::default();
    let source = FakeSource::new("binance", &[("BTC", Behavior::Fixed(Vec::new()))]);

    let report = refresh_prices(&store, &source, &clock(), &NoSleep, &[], &no_coin_ids())
        .await
        .unwrap();

    let end = hour(15, 10);
    assert_eq!(
        source.calls(),
        vec![btc_call(
            HourRange::new(end - Duration::days(BACKFILL_DAYS), end).unwrap()
        )]
    );
    let btc = refresh_of(&report.assets, "BTC");
    assert_eq!(
        (btc.gap_days_filled, btc.gap_days_remaining),
        (Some(0), Some(0))
    );
}

struct DailyReadFailingStore {
    inner: InMemoryPriceStore,
    successful_reads: AtomicUsize,
}

impl PriceStore for DailyReadFailingStore {
    async fn last_stored_hour(&self, asset: &str) -> Result<Option<DateTime<Utc>>, AppError> {
        self.inner.last_stored_hour(asset).await
    }

    async fn insert_closes(
        &self,
        asset: &str,
        source: &str,
        closes: &[HourlyClose],
    ) -> Result<u64, AppError> {
        self.inner.insert_closes(asset, source, closes).await
    }

    async fn latest_close(&self, asset: &str) -> Result<Option<HourlyClose>, AppError> {
        self.inner.latest_close(asset).await
    }

    async fn daily_closes(
        &self,
        asset: &str,
        first_day: NaiveDate,
        last_day: NaiveDate,
    ) -> Result<BTreeMap<NaiveDate, Decimal>, AppError> {
        self.successful_reads
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .map_err(|_| AppError::Store("baca harga harian gagal".to_string()))?;
        self.inner.daily_closes(asset, first_day, last_day).await
    }

    async fn price_series(
        &self,
        asset: &str,
        interval: PriceInterval,
        range: HourRange,
    ) -> Result<Vec<PricePoint>, AppError> {
        self.inner.price_series(asset, interval, range).await
    }
}

#[tokio::test]
async fn gap_counts_are_unknown_when_the_daily_read_fails_and_the_tail_is_kept() {
    for (successful_reads, expected_calls) in [(0, 1), (1, 2)] {
        let store = DailyReadFailingStore {
            inner: InMemoryPriceStore::default(),
            successful_reads: AtomicUsize::new(successful_reads),
        };
        seed_june_except(&store.inner, 1, &[5]).await;
        let source = FakeSource::new("binance", &[("BTC", Behavior::Hourly(decimal("2")))]);

        let report = refresh_prices(&store, &source, &clock(), &NoSleep, &[], &no_coin_ids())
            .await
            .unwrap();

        let btc = refresh_of(&report.assets, "BTC");
        assert_eq!(
            btc.outcome,
            RefreshOutcome::Stored {
                source: "binance".to_string(),
                requested: tail_of_june_15(),
                inserted: 10,
            },
            "{successful_reads}"
        );
        assert_eq!(
            (btc.gap_days_filled, btc.gap_days_remaining),
            (None, None),
            "{successful_reads}"
        );
        assert_eq!(source.calls().len(), expected_calls, "{successful_reads}");
    }
}

#[tokio::test]
async fn a_mapped_coin_id_reaches_the_gap_request() {
    let store = InMemoryPriceStore::default();
    let days: Vec<NaiveDate> = (1..=14).filter(|day| *day != 9).map(june).collect();
    seed_daily_closes(&store, "AAA", &days).await;
    let source = FakeSource::new(
        "coingecko",
        &[
            ("AAA", Behavior::Hourly(decimal("2"))),
            ("BTC", Behavior::Hourly(decimal("3"))),
        ],
    );

    let report = refresh_prices(
        &store,
        &source,
        &clock(),
        &NoSleep,
        &assets(&["AAA"]),
        &coin_ids(&[("AAA", "alpha-token")]),
    )
    .await
    .unwrap();

    let aaa_calls: Vec<HourRange> = source
        .calls()
        .into_iter()
        .filter(|(asset, _)| asset == "AAA")
        .map(|(_, range)| range)
        .collect();
    assert_eq!(
        aaa_calls,
        vec![tail_of_june_15(), whole_days(june(9), june(10))]
    );
    assert_eq!(
        source.coin_ids().get("AAA"),
        Some(&Some("alpha-token".to_string()))
    );
    let aaa = refresh_of(&report.assets, "AAA");
    assert_eq!(
        (aaa.gap_days_filled, aaa.gap_days_remaining),
        (Some(1), Some(0))
    );
}

#[tokio::test]
async fn gaps_are_not_checked_when_the_tail_does_not_succeed() {
    let tail_behaviors = [
        Behavior::NotListed,
        Behavior::Fail(PriceFailureKind::RateLimited),
        Behavior::NeedsCoinId(vec![candidate("delta")]),
    ];
    for tail_behavior in tail_behaviors {
        let store = InMemoryPriceStore::default();
        seed_june_except(&store, 1, &[5, 6]).await;
        let source = FakeSource::new("binance", &[("BTC", tail_behavior)]);

        let report = refresh_prices(&store, &source, &clock(), &NoSleep, &[], &no_coin_ids())
            .await
            .unwrap();

        assert_eq!(source.calls(), vec![btc_call(tail_of_june_15())]);
        let btc = refresh_of(&report.assets, "BTC");
        assert!(
            !matches!(
                btc.outcome,
                RefreshOutcome::Stored { .. } | RefreshOutcome::UpToDate
            ),
            "{:?}",
            btc.outcome
        );
        assert_eq!((btc.gap_days_filled, btc.gap_days_remaining), (None, None));
    }
}

fn year_2025(month: u32, day: u32) -> NaiveDate {
    NaiveDate::from_ymd_opt(2025, month, day).unwrap_or_else(|| panic!("nilai kosong"))
}

fn every_day_except(first: NaiveDate, skipped: &[NaiveDate]) -> Vec<NaiveDate> {
    first
        .iter_days()
        .take_while(|day| *day <= june(14))
        .filter(|day| !skipped.contains(day))
        .collect()
}

#[tokio::test]
async fn the_gap_window_starts_exactly_on_the_first_backfill_day() {
    let window_start = year_2025(6, 15);
    assert_eq!(
        (hour(15, 10) - Duration::days(BACKFILL_DAYS)).date_naive(),
        window_start
    );
    let interior_gap = NaiveDate::from_ymd_opt(2026, 1, 10).unwrap();
    let interior_call = btc_call(whole_days(interior_gap, interior_gap + Duration::days(1)));

    let store = InMemoryPriceStore::default();
    let mut days = vec![year_2025(6, 14)];
    days.extend(every_day_except(year_2025(6, 16), &[interior_gap]));
    seed_daily_closes(&store, "BTC", &days).await;
    let source = FakeSource::new("binance", &[("BTC", Behavior::Hourly(decimal("2")))]);
    let report = refresh_prices(&store, &source, &clock(), &NoSleep, &[], &no_coin_ids())
        .await
        .unwrap();

    assert_eq!(
        source.calls(),
        vec![btc_call(tail_of_june_15()), interior_call.clone()]
    );
    let btc = refresh_of(&report.assets, "BTC");
    assert_eq!(
        (btc.gap_days_filled, btc.gap_days_remaining),
        (Some(1), Some(0))
    );

    let store = InMemoryPriceStore::default();
    let days = every_day_except(window_start, &[year_2025(6, 16), interior_gap]);
    seed_daily_closes(&store, "BTC", &days).await;
    let source = FakeSource::new("binance", &[("BTC", Behavior::Hourly(decimal("2")))]);
    let report = refresh_prices(&store, &source, &clock(), &NoSleep, &[], &no_coin_ids())
        .await
        .unwrap();

    assert_eq!(
        source.calls(),
        vec![
            btc_call(tail_of_june_15()),
            btc_call(whole_days(year_2025(6, 16), year_2025(6, 17))),
            interior_call,
        ]
    );
    let btc = refresh_of(&report.assets, "BTC");
    assert_eq!(
        (btc.gap_days_filled, btc.gap_days_remaining),
        (Some(2), Some(0))
    );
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
        coin_ids: coin_ids(&[("AAA", "alpha-token"), ("ETH", "ethereum")]),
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
        Settings {
            coin_ids: coin_ids(&[("USDT", "tether")]),
            ..base.clone()
        },
        Settings {
            coin_ids: coin_ids(&[("aaa", "alpha-token")]),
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

#[tokio::test]
async fn coin_id_map_is_checked_key_by_key_before_saving() {
    let store = InMemorySettingsStore::default();
    let with_ids = |ids: BTreeMap<String, String>| Settings {
        coin_ids: ids,
        ..Settings::default()
    };
    let longest_id = "a".repeat(MAX_COIN_ID_BYTES);
    let longest_symbol = "A".repeat(20);
    let good = with_ids(coin_ids(&[
        ("AAA", "alpha-token"),
        ("BTC", "bitcoin"),
        ("B2B", "b2b_network-2"),
        ("CCC", &longest_id),
        (&longest_symbol, "z"),
    ]));
    update_settings(&store, &good).await.unwrap();
    assert_eq!(load_settings(&store).await.unwrap(), good);

    let too_long_id = "a".repeat(MAX_COIN_ID_BYTES + 1);
    let too_long_symbol = "A".repeat(21);
    let invalid_pairs: Vec<(&str, &str)> = vec![
        ("AAA", "Alpha-Token"),
        ("AAA", "ALPHA"),
        ("AAA", "alpha/token"),
        ("AAA", "../coins/list"),
        ("AAA", ".."),
        ("AAA", "alpha token"),
        ("AAA", "alpha?x=1"),
        ("AAA", "alpha%2Ftoken"),
        ("AAA", "\u{e9}th"),
        ("AAA", ""),
        ("AAA", &too_long_id),
        ("aaa", "alpha-token"),
        ("Aaa", "alpha-token"),
        ("A-A", "alpha-token"),
        ("", "alpha-token"),
        (&too_long_symbol, "alpha-token"),
        ("USDT", "tether"),
    ];
    for (asset, id) in invalid_pairs {
        let settings = with_ids(coin_ids(&[(asset, id)]));
        let outcome = update_settings(&store, &settings).await;
        assert!(
            matches!(outcome, Err(AppError::InvalidSettings(_))),
            "{asset:?} {id:?}: {outcome:?}"
        );
    }
    assert_eq!(load_settings(&store).await.unwrap(), good);

    let entries = |count: usize| {
        with_ids(
            (0..count)
                .map(|index| (format!("A{index}"), format!("token-{index}")))
                .collect(),
        )
    };
    let full = entries(MAX_COIN_ID_ENTRIES);
    update_settings(&store, &full).await.unwrap();
    assert!(matches!(
        update_settings(&store, &entries(MAX_COIN_ID_ENTRIES + 1)).await,
        Err(AppError::InvalidSettings(_))
    ));
    assert_eq!(load_settings(&store).await.unwrap(), full);
}

#[test]
fn coin_id_rule_errors_clip_hostile_input() {
    assert!(validate_coin_id("alpha-token").is_ok());
    let hostile = "A".repeat(1024 * 1024);
    let message = validate_coin_id(&hostile).unwrap_err().to_string();
    assert!(message.len() < 300, "{} byte", message.len());
}

struct InsertFailingStore {
    inner: InMemoryPriceStore,
    failing_asset: &'static str,
}

impl PriceStore for InsertFailingStore {
    async fn last_stored_hour(&self, asset: &str) -> Result<Option<DateTime<Utc>>, AppError> {
        self.inner.last_stored_hour(asset).await
    }

    async fn insert_closes(
        &self,
        asset: &str,
        source: &str,
        closes: &[HourlyClose],
    ) -> Result<u64, AppError> {
        if asset == self.failing_asset {
            return Err(AppError::Store("disk penuh".to_string()));
        }
        self.inner.insert_closes(asset, source, closes).await
    }

    async fn latest_close(&self, asset: &str) -> Result<Option<HourlyClose>, AppError> {
        self.inner.latest_close(asset).await
    }

    async fn daily_closes(
        &self,
        asset: &str,
        first_day: NaiveDate,
        last_day: NaiveDate,
    ) -> Result<BTreeMap<NaiveDate, Decimal>, AppError> {
        self.inner.daily_closes(asset, first_day, last_day).await
    }

    async fn price_series(
        &self,
        asset: &str,
        interval: PriceInterval,
        range: HourRange,
    ) -> Result<Vec<PricePoint>, AppError> {
        self.inner.price_series(asset, interval, range).await
    }
}

#[tokio::test]
async fn store_failures_are_reported_as_store_and_not_retryable() {
    let store = InsertFailingStore {
        inner: InMemoryPriceStore::default(),
        failing_asset: "AAA",
    };
    let source = FakeSource::new(
        "binance",
        &[
            ("AAA", Behavior::Hourly(decimal("1"))),
            ("BBB", Behavior::Hourly(decimal("2"))),
            ("BTC", Behavior::Hourly(decimal("3"))),
        ],
    );

    let report = refresh_prices(
        &store,
        &source,
        &clock(),
        &NoSleep,
        &assets(&["AAA", "BBB"]),
        &no_coin_ids(),
    )
    .await
    .unwrap();

    assert!(matches!(
        outcome_of(&report.assets, "AAA"),
        RefreshOutcome::Failed {
            kind: PriceFailureKind::Store,
            retryable: false,
            detail,
        } if detail.contains("disk penuh")
    ));
    for asset in ["BBB", "BTC"] {
        assert!(
            matches!(
                outcome_of(&report.assets, asset),
                RefreshOutcome::Stored { .. }
            ),
            "{asset}"
        );
    }
    assert_eq!(store.last_stored_hour("AAA").await.unwrap(), None);
}

#[test]
fn only_rate_limits_network_errors_and_5xx_are_retryable() {
    let cases = [
        (PriceFailureKind::Status(0), false),
        (PriceFailureKind::Status(499), false),
        (PriceFailureKind::Status(500), true),
        (PriceFailureKind::Status(599), true),
        (PriceFailureKind::Status(600), false),
        (PriceFailureKind::RateLimited, true),
        (PriceFailureKind::Network, true),
        (PriceFailureKind::Malformed, false),
        (PriceFailureKind::Rejected, false),
        (PriceFailureKind::Store, false),
        (PriceFailureKind::Other, false),
    ];
    for (kind, expected) in cases {
        assert_eq!(kind.is_retryable(), expected, "{kind:?}");
    }
}

#[test]
fn settings_debug_hides_coin_ids_and_target_assets() {
    let settings = Settings {
        target_allocation: [("QQQ".to_string(), decimal("0.25"))].into_iter().collect(),
        coin_ids: coin_ids(&[("ZZZ", "zeta-hidden-token")]),
        ..Settings::default()
    };

    let rendered = format!("{settings:?}");

    for secret in ["QQQ", "0.25", "ZZZ", "zeta-hidden-token"] {
        assert!(!rendered.contains(secret), "{secret} bocor: {rendered}");
    }
    assert!(rendered.contains("coin_id_count: 1"), "{rendered}");
    assert!(rendered.contains("target_count: 1"), "{rendered}");
}

struct FakeDirectory {
    calls: AtomicUsize,
}

impl CoinDirectory for FakeDirectory {
    async fn coin_candidates(&self, asset: &str) -> Result<Vec<CoinCandidate>, AppError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(vec![CoinCandidate {
            id: format!("{}-token", asset.to_lowercase()),
            symbol: asset.to_lowercase(),
            name: asset.to_string(),
        }])
    }
}

#[tokio::test]
async fn candidate_lookup_validates_the_symbol_before_asking_the_directory() {
    let directory = FakeDirectory {
        calls: AtomicUsize::new(0),
    };
    for asset in ["", "aaa", "AAA/../X", "AAA&x=1", "USDT"] {
        assert!(
            matches!(
                coin_id_candidates(&directory, asset).await,
                Err(AppError::InvalidQuery(_))
            ),
            "{asset:?}"
        );
    }
    assert_eq!(directory.calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        coin_id_candidates(&directory, "AAA").await.unwrap()[0].id,
        "aaa-token"
    );
    assert_eq!(directory.calls.load(Ordering::SeqCst), 1);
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

fn hours_between(start: DateTime<Utc>, end: DateTime<Utc>) -> HourRange {
    HourRange::new(start, end).unwrap_or_else(|error| panic!("{error:?}"))
}

fn jump_at(at: DateTime<Utc>, before: &str, after: &str) -> Behavior {
    Behavior::StepAt {
        at,
        before: decimal(before),
        after: decimal(after),
    }
}

async fn seed_hours(
    store: &InMemoryPriceStore,
    asset: &str,
    start: DateTime<Utc>,
    count: i64,
    close: &str,
) {
    let closes: Vec<HourlyClose> = (0..count)
        .map(|offset| HourlyClose {
            hour_start: start + Duration::hours(offset),
            close: decimal(close),
        })
        .collect();
    store
        .insert_closes(asset, "binance", &closes)
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
}

async fn stored_closes(store: &InMemoryPriceStore, asset: &str) -> Vec<(DateTime<Utc>, Decimal)> {
    store
        .price_series(
            asset,
            PriceInterval::OneHour,
            hours_between(hour(1, 0), hour(16, 0)),
        )
        .await
        .unwrap_or_else(|error| panic!("{error:?}"))
        .into_iter()
        .map(|point| (point.bucket_start, point.close))
        .collect()
}

async fn store_with_pending_btc_jump() -> InMemoryPriceStore {
    let store = InMemoryPriceStore::default();
    seed_hours(&store, "BTC", hour(14, 23), 1, "100").await;
    seed_hours(&store, "BTC", hour(15, 0), 6, "101").await;
    store
}

#[tokio::test]
async fn a_tenfold_move_is_allowed_and_anything_beyond_it_is_a_jump() {
    assert_eq!(MAX_PRICE_JUMP_RATIO, Decimal::TEN);
    let cases = [
        ("1000", false),
        ("1000.000000000000000001", true),
        ("10", false),
        ("9.999999999999999999", true),
    ];
    for (candidate, is_jump) in cases {
        let store = InMemoryPriceStore::default();
        seed_hours(&store, "BTC", hour(15, 4), 1, "100").await;
        let source = FakeSource::new(
            "binance",
            &[(
                "BTC",
                Behavior::Fixed(vec![HourlyClose {
                    hour_start: hour(15, 5),
                    close: decimal(candidate),
                }]),
            )],
        );
        let sleeper = RecordingSleeper::default();

        let report = refresh_prices(&store, &source, &clock(), &sleeper, &[], &no_coin_ids())
            .await
            .unwrap();

        let expected = if is_jump {
            RefreshOutcome::JumpNeedsConfirmation {
                hour: hour(15, 5),
                previous_close: decimal("100"),
                candidate_close: decimal(candidate),
                inserted: 0,
            }
        } else {
            RefreshOutcome::Stored {
                source: "binance".to_string(),
                requested: hours_between(hour(15, 5), hour(15, 10)),
                inserted: 1,
            }
        };
        assert_eq!(outcome_of(&report.assets, "BTC"), &expected, "{candidate}");
        let latest = store
            .latest_close("BTC")
            .await
            .unwrap()
            .map(|close| close.close);
        let kept = if is_jump { "100" } else { candidate };
        assert_eq!(latest, Some(decimal(kept)), "{candidate}");
        assert_eq!(sleeper.naps().len(), if is_jump { 2 } else { 0 });
    }
}

#[tokio::test]
async fn a_jump_against_the_last_stored_close_is_retried_then_needs_confirmation() {
    assert_eq!(PRICE_JUMP_RETRY_DELAY, StdDuration::from_secs(2));
    let store = InMemoryPriceStore::default();
    seed_june_except(&store, 1, &[5]).await;
    let source = FakeSource::new("binance", &[("BTC", Behavior::Hourly(decimal("31")))]);
    let sleeper = RecordingSleeper::default();

    let report = refresh_prices(&store, &source, &clock(), &sleeper, &[], &no_coin_ids())
        .await
        .unwrap();

    assert_eq!(source.calls(), vec![btc_call(tail_of_june_15()); 3]);
    assert_eq!(sleeper.naps(), vec![PRICE_JUMP_RETRY_DELAY; 2]);
    let btc = refresh_of(&report.assets, "BTC");
    assert_eq!(
        btc.outcome,
        RefreshOutcome::JumpNeedsConfirmation {
            hour: hour(15, 0),
            previous_close: decimal("3"),
            candidate_close: decimal("31"),
            inserted: 0,
        }
    );
    assert_eq!((btc.gap_days_filled, btc.gap_days_remaining), (None, None));
    assert_eq!(
        store.latest_close("BTC").await.unwrap(),
        Some(HourlyClose {
            hour_start: daily_close_hour(june(14)),
            close: decimal("3"),
        })
    );
}

#[tokio::test]
async fn a_persistent_jump_inside_the_batch_keeps_only_the_closes_before_it() {
    let store = InMemoryPriceStore::default();
    seed_hours(&store, "BTC", hour(14, 23), 1, "100").await;
    seed_hours(&store, "ETH", hour(14, 23), 1, "5").await;
    let source = FakeSource::new(
        "binance",
        &[
            ("BTC", jump_at(hour(15, 6), "101", "2000")),
            ("ETH", Behavior::Hourly(decimal("6"))),
        ],
    );
    let sleeper = RecordingSleeper::default();

    let report = refresh_prices(
        &store,
        &source,
        &clock(),
        &sleeper,
        &assets(&["ETH"]),
        &no_coin_ids(),
    )
    .await
    .unwrap();

    let after_jump = hours_between(hour(15, 6), hour(15, 10));
    let btc_ranges: Vec<HourRange> = source
        .calls()
        .into_iter()
        .filter(|(asset, _)| asset == "BTC")
        .map(|(_, range)| range)
        .collect();
    assert_eq!(btc_ranges, vec![tail_of_june_15(), after_jump, after_jump]);
    assert_eq!(sleeper.naps(), vec![PRICE_JUMP_RETRY_DELAY; 2]);
    let btc = refresh_of(&report.assets, "BTC");
    assert_eq!(
        btc.outcome,
        RefreshOutcome::JumpNeedsConfirmation {
            hour: hour(15, 6),
            previous_close: decimal("101"),
            candidate_close: decimal("2000"),
            inserted: 6,
        }
    );
    assert_eq!((btc.gap_days_filled, btc.gap_days_remaining), (None, None));
    let stored = stored_closes(&store, "BTC").await;
    assert_eq!(stored.len(), 7);
    assert_eq!(stored.last(), Some(&(hour(15, 5), decimal("101"))));
    assert!(stored
        .iter()
        .all(|(hour_start, _)| *hour_start < hour(15, 6)));

    let eth = refresh_of(&report.assets, "ETH");
    assert_eq!(
        eth.outcome,
        RefreshOutcome::Stored {
            source: "binance".to_string(),
            requested: tail_of_june_15(),
            inserted: 10,
        }
    );
    assert_eq!(
        (eth.gap_days_filled, eth.gap_days_remaining),
        (Some(0), Some(0))
    );
    assert_eq!(stored_closes(&store, "ETH").await.len(), 11);
}

#[tokio::test]
async fn a_jump_that_is_gone_on_the_second_attempt_is_stored_as_usual() {
    let store = InMemoryPriceStore::default();
    seed_hours(&store, "BTC", hour(14, 23), 1, "100").await;
    let source = FakeSource::new(
        "binance",
        &[(
            "BTC",
            Behavior::Attempts(vec![
                jump_at(hour(15, 6), "101", "2000"),
                Behavior::Hourly(decimal("102")),
            ]),
        )],
    );
    let sleeper = RecordingSleeper::default();

    let report = refresh_prices(&store, &source, &clock(), &sleeper, &[], &no_coin_ids())
        .await
        .unwrap();

    assert_eq!(
        source.calls(),
        vec![
            btc_call(tail_of_june_15()),
            btc_call(hours_between(hour(15, 6), hour(15, 10)))
        ]
    );
    assert_eq!(sleeper.naps(), vec![PRICE_JUMP_RETRY_DELAY]);
    let btc = refresh_of(&report.assets, "BTC");
    assert_eq!(
        btc.outcome,
        RefreshOutcome::Stored {
            source: "binance".to_string(),
            requested: tail_of_june_15(),
            inserted: 10,
        }
    );
    assert_eq!(
        (btc.gap_days_filled, btc.gap_days_remaining),
        (Some(0), Some(0))
    );
    let stored = stored_closes(&store, "BTC").await;
    assert_eq!(stored.len(), 11);
    assert!(stored.contains(&(hour(15, 5), decimal("101"))));
    assert_eq!(stored.last(), Some(&(hour(15, 9), decimal("102"))));
}

#[tokio::test]
async fn a_new_asset_has_no_anchor_so_its_first_close_is_unchecked() {
    let store = InMemoryPriceStore::default();
    seed_hours(&store, "ETH", hour(15, 0), 1, "3000").await;
    let close = |hour_start, text: &str| HourlyClose {
        hour_start,
        close: decimal(text),
    };
    let source = FakeSource::new(
        "binance",
        &[
            ("BTC", Behavior::Fixed(vec![close(hour(15, 9), "60000")])),
            (
                "AAA",
                Behavior::Fixed(vec![
                    close(hour(15, 8), "0.001"),
                    close(hour(15, 9), "0.0011"),
                ]),
            ),
        ],
    );
    let sleeper = RecordingSleeper::default();

    let report = refresh_prices(
        &store,
        &source,
        &clock(),
        &sleeper,
        &assets(&["AAA"]),
        &no_coin_ids(),
    )
    .await
    .unwrap();

    for (asset, inserted) in [("AAA", 2), ("BTC", 1)] {
        assert!(
            matches!(
                outcome_of(&report.assets, asset),
                RefreshOutcome::Stored { inserted: stored, .. } if *stored == inserted
            ),
            "{asset}: {:?}",
            outcome_of(&report.assets, asset)
        );
    }
    assert!(sleeper.naps().is_empty());
}

#[tokio::test]
async fn a_jump_inside_a_gap_run_stores_up_to_it_and_leaves_the_rest_remaining() {
    let cases = [
        (
            jump_at(day_start(june(6)) + Duration::hours(12), "3", "50"),
            36,
            (Some(1), Some(1)),
        ),
        (Behavior::Hourly(decimal("31")), 0, (Some(0), Some(2))),
        (
            jump_at(day_start(june(6)) + Duration::hours(12), "3", "0.2"),
            36,
            (Some(1), Some(1)),
        ),
        (Behavior::Hourly(decimal("0.2")), 0, (Some(0), Some(2))),
    ];
    for (gap_behavior, stored_hours, gap_counts) in cases {
        let store = InMemoryPriceStore::default();
        seed_june_except(&store, 1, &[5, 6]).await;
        let source = FakeSource::new(
            "binance",
            &[(
                "BTC",
                Behavior::Split {
                    cutoff: hour(15, 0),
                    before: Box::new(gap_behavior),
                    after: Box::new(Behavior::Hourly(decimal("2"))),
                },
            )],
        );
        let sleeper = RecordingSleeper::default();

        let report = refresh_prices(&store, &source, &clock(), &sleeper, &[], &no_coin_ids())
            .await
            .unwrap();

        assert_eq!(
            source.calls(),
            vec![
                btc_call(tail_of_june_15()),
                btc_call(whole_days(june(5), june(7)))
            ]
        );
        assert!(sleeper.naps().is_empty());
        let btc = refresh_of(&report.assets, "BTC");
        assert_eq!(
            btc.outcome,
            RefreshOutcome::Stored {
                source: "binance".to_string(),
                requested: tail_of_june_15(),
                inserted: 10,
            }
        );
        assert_eq!((btc.gap_days_filled, btc.gap_days_remaining), gap_counts);
        assert_eq!(
            store
                .price_series("BTC", PriceInterval::OneHour, whole_days(june(5), june(7)))
                .await
                .unwrap()
                .len(),
            stored_hours
        );
    }
}

#[tokio::test]
async fn accepting_the_previewed_close_stores_it_and_later_refreshes_are_quiet() {
    let store = InMemoryPriceStore::default();
    seed_hours(&store, "BTC", hour(14, 23), 1, "100").await;
    let source = FakeSource::new(
        "binance",
        &[(
            "BTC",
            jump_at(hour(15, 6), "101", "2000.0000000000000000004"),
        )],
    );
    let sleeper = RecordingSleeper::default();
    let report = refresh_prices(&store, &source, &clock(), &sleeper, &[], &no_coin_ids())
        .await
        .unwrap();
    assert!(
        matches!(
            outcome_of(&report.assets, "BTC"),
            RefreshOutcome::JumpNeedsConfirmation { hour: jump_hour, .. } if *jump_hour == hour(15, 6)
        ),
        "{report:?}"
    );

    let after_jump = hours_between(hour(15, 6), hour(15, 10));
    let PriceLookup::Found(previewed) = preview_source_closes(&source, "BTC", None, after_jump)
        .await
        .unwrap()
    else {
        panic!("pratinjau seharusnya berisi harga");
    };
    assert_eq!(
        previewed.closes[0],
        HourlyClose {
            hour_start: hour(15, 6),
            close: decimal("2000"),
        }
    );
    assert_eq!(stored_closes(&store, "BTC").await.len(), 7);

    let accepted = accept_price_jump(
        &store,
        &source,
        &clock(),
        "BTC",
        None,
        hour(15, 6),
        previewed.closes[0].close,
    )
    .await
    .unwrap();

    assert_eq!(
        accepted,
        RefreshOutcome::Stored {
            source: "binance".to_string(),
            requested: after_jump,
            inserted: 4,
        }
    );
    assert_eq!(
        store.latest_close("BTC").await.unwrap(),
        Some(HourlyClose {
            hour_start: hour(15, 9),
            close: decimal("2000"),
        })
    );

    let later = FixedClock(hour(15, 13) + Duration::minutes(5));
    let report = refresh_prices(&store, &source, &later, &sleeper, &[], &no_coin_ids())
        .await
        .unwrap();
    assert_eq!(
        outcome_of(&report.assets, "BTC"),
        &RefreshOutcome::Stored {
            source: "binance".to_string(),
            requested: hours_between(hour(15, 10), hour(15, 13)),
            inserted: 3,
        }
    );
    assert_eq!(sleeper.naps().len(), 2);
}

#[tokio::test]
async fn a_close_that_changed_since_the_preview_is_refused_and_nothing_is_stored() {
    let close = |hour_start, text: &str| HourlyClose {
        hour_start,
        close: decimal(text),
    };
    let cases = [
        (jump_at(hour(15, 6), "101", "2000"), "1999"),
        (
            jump_at(hour(15, 6), "101", "2000"),
            "2000.000000000000000001",
        ),
        (Behavior::Fixed(vec![close(hour(15, 7), "2000")]), "2000"),
        (Behavior::Fixed(Vec::new()), "2000"),
    ];
    for (behavior, expected) in cases {
        let store = store_with_pending_btc_jump().await;
        let source = FakeSource::new("binance", &[("BTC", behavior)]);

        let result = accept_price_jump(
            &store,
            &source,
            &clock(),
            "BTC",
            None,
            hour(15, 6),
            decimal(expected),
        )
        .await;

        assert!(
            matches!(&result, Err(AppError::InvalidQuery(message)) if message.contains("pratinjau")),
            "{expected}: {result:?}"
        );
        assert_eq!(source.calls().len(), 1, "{expected}");
        assert_eq!(stored_closes(&store, "BTC").await.len(), 7, "{expected}");
    }
}

#[tokio::test]
async fn accept_rejects_unaligned_already_stored_and_unfinished_hours() {
    let store = store_with_pending_btc_jump().await;
    let source = FakeSource::new("binance", &[("BTC", jump_at(hour(15, 6), "101", "2000"))]);
    let bad_hours = [
        hour(15, 6) + Duration::minutes(30),
        hour(15, 6) + Duration::nanoseconds(1),
        hour(15, 5),
        hour(15, 0),
        hour(15, 7),
        hour(15, 10),
        hour(15, 11),
        hour(16, 0),
    ];
    for bad_hour in bad_hours {
        let result = accept_price_jump(
            &store,
            &source,
            &clock(),
            "BTC",
            None,
            bad_hour,
            decimal("2000"),
        )
        .await;
        assert!(
            matches!(result, Err(AppError::InvalidQuery(_))),
            "{bad_hour}: {result:?}"
        );
    }
    for (asset, coin_id) in [
        ("btc", None),
        ("", None),
        ("BTC/../X", None),
        ("BTC", Some("Bit/Coin")),
    ] {
        let result = accept_price_jump(
            &store,
            &source,
            &clock(),
            asset,
            coin_id,
            hour(15, 6),
            decimal("2000"),
        )
        .await;
        assert!(
            matches!(result, Err(AppError::InvalidQuery(_))),
            "{asset:?}: {result:?}"
        );
    }
    assert!(source.calls().is_empty());
    assert_eq!(stored_closes(&store, "BTC").await.len(), 7);
}

#[tokio::test]
async fn accept_skips_the_jump_check_only_for_the_accepted_close() {
    let store = store_with_pending_btc_jump().await;
    let close = |hour_start, text: &str| HourlyClose {
        hour_start,
        close: decimal(text),
    };
    let source = FakeSource::new(
        "binance",
        &[(
            "BTC",
            Behavior::Fixed(vec![
                close(hour(15, 6), "2000"),
                close(hour(15, 7), "2010"),
                close(hour(15, 8), "30"),
                close(hour(15, 9), "31"),
            ]),
        )],
    );

    let outcome = accept_price_jump(
        &store,
        &source,
        &clock(),
        "BTC",
        None,
        hour(15, 6),
        decimal("2000"),
    )
    .await
    .unwrap();

    assert_eq!(
        outcome,
        RefreshOutcome::JumpNeedsConfirmation {
            hour: hour(15, 8),
            previous_close: decimal("2010"),
            candidate_close: decimal("30"),
            inserted: 2,
        }
    );
    assert_eq!(source.calls().len(), 1);
    assert_eq!(
        store.latest_close("BTC").await.unwrap(),
        Some(close(hour(15, 7), "2010"))
    );
}

#[tokio::test]
async fn accept_reports_unlisted_assets_and_missing_coin_ids_as_outcomes() {
    let cases = [
        (Behavior::NotListed, RefreshOutcome::NotListed),
        (
            Behavior::NeedsCoinId(vec![candidate("delta")]),
            RefreshOutcome::NeedsCoinId {
                candidates: vec![candidate("delta")],
            },
        ),
    ];
    for (behavior, expected) in cases {
        let store = InMemoryPriceStore::default();
        let source = FakeSource::new("coingecko", &[("AAA", behavior)]);

        let outcome = accept_price_jump(
            &store,
            &source,
            &clock(),
            "AAA",
            Some("alpha-token"),
            hour(15, 6),
            decimal("2"),
        )
        .await
        .unwrap();

        assert_eq!(outcome, expected);
        assert_eq!(
            source.coin_ids().get("AAA"),
            Some(&Some("alpha-token".to_string()))
        );
        assert_eq!(store.last_stored_hour("AAA").await.unwrap(), None);
    }
}

#[tokio::test]
async fn preview_is_capped_at_thirty_days_and_validates_its_input() {
    let source = FakeSource::new(
        "coingecko",
        &[("AAA", Behavior::Hourly(decimal("0.0000000000000000125")))],
    );
    let end = hour(15, 10);
    let thirty_days = hours_between(end - Duration::days(MAX_PREVIEW_DAYS), end);

    let PriceLookup::Found(previewed) =
        preview_source_closes(&source, "AAA", Some("alpha-token"), thirty_days)
            .await
            .unwrap()
    else {
        panic!("pratinjau seharusnya berisi harga");
    };

    assert_eq!(previewed.source, "coingecko");
    assert_eq!(previewed.closes.len(), 30 * 24);
    assert!(previewed
        .closes
        .iter()
        .all(|close| close.close == decimal("0.000000000000000012")));
    let too_long = [
        hours_between(end - Duration::days(MAX_PREVIEW_DAYS + 1), end),
        hours_between(
            end - Duration::days(MAX_PREVIEW_DAYS) - Duration::hours(1),
            end,
        ),
    ];
    for range in too_long {
        assert!(matches!(
            preview_source_closes(&source, "AAA", None, range).await,
            Err(AppError::InvalidQuery(_))
        ));
    }
    for (asset, coin_id) in [
        ("aaa", None),
        ("AAA/../X", None),
        ("", None),
        ("AAA", Some("Alpha/Token")),
        ("AAA", Some("")),
    ] {
        assert!(
            matches!(
                preview_source_closes(&source, asset, coin_id, thirty_days).await,
                Err(AppError::InvalidQuery(_))
            ),
            "{asset:?} {coin_id:?}"
        );
    }
    assert_eq!(source.calls().len(), 1);
}

#[tokio::test]
async fn accept_is_bounded_by_the_backfill_window_and_the_stored_prefix() {
    let end = hour(15, 10);
    let window_start = end - Duration::days(BACKFILL_DAYS);
    let source = FakeSource::new("binance", &[("BTC", Behavior::Hourly(decimal("2")))]);
    let accept = |store, at| {
        let source = &source;
        async move { accept_price_jump(store, source, &clock(), "BTC", None, at, decimal("2")).await }
    };

    let empty = InMemoryPriceStore::default();
    for too_early in [
        window_start - Duration::hours(1),
        Utc.with_ymd_and_hms(1970, 1, 1, 0, 0, 0).single().unwrap(),
    ] {
        let result = accept(&empty, too_early).await;
        assert!(
            matches!(result, Err(AppError::InvalidQuery(_))),
            "{too_early}: {result:?}"
        );
    }
    assert!(source.calls().is_empty());
    assert_eq!(
        accept(&empty, window_start).await.unwrap(),
        RefreshOutcome::Stored {
            source: "binance".to_string(),
            requested: hours_between(window_start, end),
            inserted: u64::try_from(BACKFILL_DAYS * 24).unwrap(),
        }
    );

    let prefixed = InMemoryPriceStore::default();
    seed_hours(&prefixed, "BTC", hour(15, 2), 1, "2").await;
    let skipping = accept(&prefixed, hour(15, 4)).await;
    assert!(
        matches!(skipping, Err(AppError::InvalidQuery(_))),
        "{skipping:?}"
    );
    assert_eq!(source.calls().len(), 1);
    assert_eq!(
        accept(&prefixed, hour(15, 3)).await.unwrap(),
        RefreshOutcome::Stored {
            source: "binance".to_string(),
            requested: hours_between(hour(15, 3), end),
            inserted: 7,
        }
    );

    let long_absent = InMemoryPriceStore::default();
    seed_hours(
        &long_absent,
        "BTC",
        window_start - Duration::days(10),
        1,
        "2",
    )
    .await;
    let after_old_close = accept(
        &long_absent,
        window_start - Duration::days(10) + Duration::hours(1),
    )
    .await;
    assert!(
        matches!(after_old_close, Err(AppError::InvalidQuery(_))),
        "{after_old_close:?}"
    );
    assert!(matches!(
        accept(&long_absent, window_start).await,
        Ok(RefreshOutcome::Stored { .. })
    ));
    assert_eq!(source.calls().len(), 3);
}

#[tokio::test]
async fn a_retry_that_fails_keeps_the_closes_stored_before_the_jump() {
    let cases = [
        (Behavior::NotListed, None),
        (
            Behavior::Fail(PriceFailureKind::RateLimited),
            Some(PriceFailureKind::RateLimited),
        ),
    ];
    for (retry_behavior, failed_kind) in cases {
        let store = InMemoryPriceStore::default();
        seed_hours(&store, "BTC", hour(14, 23), 1, "100").await;
        let source = FakeSource::new(
            "binance",
            &[(
                "BTC",
                Behavior::Attempts(vec![jump_at(hour(15, 6), "101", "2000"), retry_behavior]),
            )],
        );
        let sleeper = RecordingSleeper::default();

        let report = refresh_prices(&store, &source, &clock(), &sleeper, &[], &no_coin_ids())
            .await
            .unwrap();

        let btc = refresh_of(&report.assets, "BTC");
        match failed_kind {
            None => assert_eq!(btc.outcome, RefreshOutcome::NotListed),
            Some(expected) => assert!(
                matches!(
                    btc.outcome,
                    RefreshOutcome::Failed { kind, retryable: true, .. } if kind == expected
                ),
                "{:?}",
                btc.outcome
            ),
        }
        assert_eq!((btc.gap_days_filled, btc.gap_days_remaining), (None, None));
        assert_eq!(source.calls().len(), 2);
        assert_eq!(sleeper.naps(), vec![PRICE_JUMP_RETRY_DELAY]);
        let stored = stored_closes(&store, "BTC").await;
        assert_eq!(stored.len(), 7);
        assert_eq!(stored.last(), Some(&(hour(15, 5), decimal("101"))));
    }
}

#[tokio::test]
async fn accept_reports_a_later_downward_jump() {
    let store = store_with_pending_btc_jump().await;
    let close = |hour_start, text: &str| HourlyClose {
        hour_start,
        close: decimal(text),
    };
    let source = FakeSource::new(
        "binance",
        &[(
            "BTC",
            Behavior::Fixed(vec![close(hour(15, 6), "2000"), close(hour(15, 7), "100")]),
        )],
    );

    let outcome = accept_price_jump(
        &store,
        &source,
        &clock(),
        "BTC",
        None,
        hour(15, 6),
        decimal("2000"),
    )
    .await
    .unwrap();

    assert_eq!(
        outcome,
        RefreshOutcome::JumpNeedsConfirmation {
            hour: hour(15, 7),
            previous_close: decimal("2000"),
            candidate_close: decimal("100"),
            inserted: 1,
        }
    );
    assert_eq!(
        store.latest_close("BTC").await.unwrap(),
        Some(close(hour(15, 6), "2000"))
    );
}

#[test]
fn letters_of_one_script_are_symbols_but_mixed_scripts_fillers_and_punctuation_are_not() {
    for symbol in [
        "BTC",
        "B2B",
        "1INCH",
        "\u{725b}\u{6765}",
        "\u{5e01}1",
        "\u{412}\u{422}\u{421}",
        "\u{ff22}\u{ff34}\u{ff23}",
        "\u{3042}\u{3044}",
        "\u{725b}\u{6765}\u{725b}\u{6765}\u{725b}\u{6765}",
    ] {
        assert!(validate_asset_symbol(symbol).is_ok(), "{symbol:?}");
    }
    for symbol in [
        "",
        "btc",
        "\u{e9}TH",
        "\u{725b} \u{6765}",
        "\u{725b}\t\u{6765}",
        "\u{725b}\u{0}",
        "\u{725b}\u{200b}",
        "\u{725b}\u{3002}",
        "\u{725b}-\u{6765}",
        "\u{725b}\u{6765}\u{725b}\u{6765}\u{725b}\u{6765}\u{725b}",
        "\u{661}\u{662}",
        "\u{c9}TH",
        "A\u{5e01}",
        "\u{412}TC",
        "BTC\u{3164}",
        "BTC\u{5b0}",
        "\u{3164}",
        "\u{ffa0}\u{ffa0}",
        "\u{5e01}\u{115f}",
        "\u{5e01}\u{1160}",
    ] {
        assert!(validate_asset_symbol(symbol).is_err(), "{symbol:?}");
    }
}

#[tokio::test]
async fn an_explicit_coin_id_and_a_non_ascii_symbol_never_reach_the_primary_source() {
    let store = InMemoryPriceStore::default();
    let primary = FakeSource::new(
        "binance",
        &[
            ("BTC", Behavior::Hourly(decimal("1"))),
            ("LIT", Behavior::Hourly(decimal("9"))),
        ],
    );
    let fallback = FakeSource::new(
        "coingecko",
        &[
            ("LIT", Behavior::Hourly(decimal("2"))),
            ("\u{725b}\u{6765}", Behavior::Hourly(decimal("0.5"))),
            (
                "\u{9f99}",
                Behavior::NeedsCoinId(vec![candidate("long-sintetis")]),
            ),
        ],
    );
    let source = FallbackPriceSource { primary, fallback };

    let report = refresh_prices(
        &store,
        &source,
        &clock(),
        &NoSleep,
        &assets(&["LIT", "\u{725b}\u{6765}", "\u{9f99}"]),
        &coin_ids(&[("LIT", "lighter"), ("\u{725b}\u{6765}", "niulai-sintetis")]),
    )
    .await
    .unwrap();

    let primary_assets: Vec<String> = source
        .primary
        .calls()
        .into_iter()
        .map(|(asset, _)| asset)
        .collect();
    assert_eq!(primary_assets, assets(&["BTC"]));
    assert_eq!(
        source.fallback.coin_ids(),
        [
            ("LIT".to_string(), Some("lighter".to_string())),
            (
                "\u{725b}\u{6765}".to_string(),
                Some("niulai-sintetis".to_string())
            ),
            ("\u{9f99}".to_string(), None),
        ]
        .into_iter()
        .collect()
    );
    for asset in ["LIT", "\u{725b}\u{6765}"] {
        assert!(matches!(
            outcome_of(&report.assets, asset),
            RefreshOutcome::Stored { source, .. } if source == "coingecko"
        ));
    }
    assert_eq!(
        outcome_of(&report.assets, "\u{9f99}"),
        &RefreshOutcome::NeedsCoinId {
            candidates: vec![candidate("long-sintetis")]
        }
    );
    assert_eq!(
        store
            .latest_close("LIT")
            .await
            .unwrap()
            .map(|close| close.close),
        Some(decimal("2"))
    );
    assert_eq!(
        store
            .latest_close("\u{725b}\u{6765}")
            .await
            .unwrap()
            .map(|close| close.close),
        Some(decimal("0.5"))
    );
}
