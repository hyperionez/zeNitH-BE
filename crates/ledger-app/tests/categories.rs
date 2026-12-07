use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Mutex;

use chrono::{DateTime, Duration, TimeZone, Utc};
use ledger_app::{
    asset_categories, classify_coin_categories, record_event, refresh_categories, AppError,
    AssetCategory, CategoryOrigin, CategoryOutcome, CategoryRefresh, CategorySource, CategoryStore,
    Clock, EventDraft, FetchedCategory, InMemoryCategoryStore, InMemoryLedgerStore,
    InMemorySettingsStore, LedgerStore, PriceFailureKind, SaltSource, Settings, SettingsStore,
    StoredCategory, StoredEvent, CATEGORY_STALE_AFTER_DAYS, MAX_CATEGORY_LOOKUPS_PER_REFRESH,
    USD_CASH_ASSET,
};
use ledger_core::EventType;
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

#[derive(Default)]
struct FakeCategorySource {
    answers: BTreeMap<String, Result<Vec<String>, PriceFailureKind>>,
    requested: Mutex<Vec<String>>,
}

impl FakeCategorySource {
    fn answering(answers: &[(&str, Result<&[&str], PriceFailureKind>)]) -> Self {
        Self {
            answers: answers
                .iter()
                .map(|(coin_id, answer)| {
                    (
                        (*coin_id).to_string(),
                        answer.map(|names| names.iter().map(|name| (*name).to_string()).collect()),
                    )
                })
                .collect(),
            requested: Mutex::new(Vec::new()),
        }
    }

    fn requested(&self) -> Vec<String> {
        self.requested
            .lock()
            .unwrap_or_else(|error| panic!("{error}"))
            .clone()
    }
}

impl CategorySource for FakeCategorySource {
    async fn coin_categories(&self, coin_id: &str) -> Result<Vec<String>, AppError> {
        self.requested
            .lock()
            .unwrap_or_else(|error| panic!("{error}"))
            .push(coin_id.to_string());
        match self.answers.get(coin_id) {
            Some(Ok(names)) => Ok(names.clone()),
            Some(Err(kind)) => Err(AppError::PriceSource {
                kind: *kind,
                detail: format!("gagal untuk {coin_id}"),
            }),
            None => Err(AppError::PriceSource {
                kind: PriceFailureKind::Status(404),
                detail: "tidak ada".to_string(),
            }),
        }
    }
}

struct UncheckedSettings(Settings);

impl SettingsStore for UncheckedSettings {
    async fn load_settings(&self) -> Result<Settings, AppError> {
        Ok(self.0.clone())
    }

    async fn save_settings(&self, _settings: &Settings) -> Result<(), AppError> {
        Ok(())
    }
}

struct FailingSettings;

impl SettingsStore for FailingSettings {
    async fn load_settings(&self) -> Result<Settings, AppError> {
        Err(AppError::Store("pengaturan tidak terbaca".to_string()))
    }

    async fn save_settings(&self, _settings: &Settings) -> Result<(), AppError> {
        Ok(())
    }
}

struct FailingLedger;

impl LedgerStore for FailingLedger {
    async fn load_all(&self) -> Result<Vec<StoredEvent>, AppError> {
        Err(AppError::Store("ledger tidak terbaca".to_string()))
    }

    async fn append_with<F>(&self, _build_next: F) -> Result<StoredEvent, AppError>
    where
        F: FnOnce(&[StoredEvent]) -> Result<StoredEvent, AppError> + Send,
    {
        Err(AppError::Store("ledger tidak tertulis".to_string()))
    }
}

#[derive(Default)]
struct FailingCategoryStore {
    fail_loads: bool,
    writes: Mutex<Vec<String>>,
}

impl FailingCategoryStore {
    fn writes(&self) -> Vec<String> {
        self.writes
            .lock()
            .unwrap_or_else(|error| panic!("{error}"))
            .clone()
    }

    fn record(&self, asset: &str) -> Result<(), AppError> {
        self.writes
            .lock()
            .unwrap_or_else(|error| panic!("{error}"))
            .push(asset.to_string());
        Err(AppError::Store(format!("tulis {asset} gagal")))
    }
}

impl CategoryStore for FailingCategoryStore {
    async fn load_categories(&self) -> Result<BTreeMap<String, StoredCategory>, AppError> {
        if self.fail_loads {
            Err(AppError::Store("kategori tidak terbaca".to_string()))
        } else {
            Ok(BTreeMap::new())
        }
    }

    async fn save_category(
        &self,
        asset: &str,
        _category: AssetCategory,
        _origin: CategoryOrigin,
        _fetched_at: DateTime<Utc>,
    ) -> Result<(), AppError> {
        self.record(asset)
    }

    async fn record_failed_attempt(
        &self,
        asset: &str,
        _attempted_at: DateTime<Utc>,
    ) -> Result<(), AppError> {
        self.record(asset)
    }
}

fn now() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 6, 28, 9, 30, 0)
        .single()
        .unwrap_or_else(|| panic!("nilai kosong"))
}

fn names(list: &[&str]) -> Vec<String> {
    list.iter().map(|name| (*name).to_string()).collect()
}

fn buy(asset: &str) -> EventDraft {
    EventDraft {
        event_type: if asset == USD_CASH_ASSET {
            EventType::FiatBuy
        } else {
            EventType::Buy
        },
        asset: Some(asset.to_string()),
        quantity: Some(Decimal::ONE),
        price_usd: Some(Decimal::TEN),
        amount_usd: Decimal::TEN,
        fee_usd: Decimal::ZERO,
        note: None,
        reverses_seq: None,
        occurred_at: now() - Duration::days(40),
        source: "manual".to_string(),
        to_asset: None,
        to_quantity: None,
    }
}

async fn ledger_holding(assets: &[&str]) -> InMemoryLedgerStore {
    let store = InMemoryLedgerStore::default();
    let clock = FixedClock(now());
    let salt = CounterSalt::default();
    let deposit = EventDraft {
        event_type: EventType::Deposit,
        asset: None,
        quantity: None,
        price_usd: None,
        amount_usd: Decimal::from(1000),
        ..buy("AAA")
    };
    for draft in std::iter::once(deposit).chain(assets.iter().map(|asset| buy(asset))) {
        record_event(&store, &clock, &salt, draft)
            .await
            .unwrap_or_else(|error| panic!("{error:?}"));
    }
    store
}

fn coin_ids(assets: &[&str]) -> BTreeMap<String, String> {
    assets
        .iter()
        .map(|asset| {
            (
                (*asset).to_string(),
                format!("{}-coin", asset.to_lowercase()),
            )
        })
        .collect()
}

async fn settings_for(assets: &[&str]) -> InMemorySettingsStore {
    let store = InMemorySettingsStore::default();
    store
        .save_settings(&Settings {
            coin_ids: coin_ids(assets),
            ..Settings::default()
        })
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    store
}

fn outcomes(report: &ledger_app::CategoryRefreshReport) -> Vec<(&str, &CategoryOutcome)> {
    report
        .assets
        .iter()
        .map(|refresh| (refresh.asset.as_str(), &refresh.outcome))
        .collect()
}

fn categorized(category: AssetCategory) -> CategoryOutcome {
    CategoryOutcome::Categorized(category)
}

#[test]
fn coingecko_names_map_to_one_category_by_priority() {
    let cases: &[(&[&str], AssetCategory)] = &[
        (&[], AssetCategory::Other),
        (&["", "()"], AssetCategory::Other),
        (&["Smart Contract Platform"], AssetCategory::Other),
        (
            &["Stablecoins", "USD Stablecoin"],
            AssetCategory::Stablecoin,
        ),
        (&["usd stablecoin"], AssetCategory::Stablecoin),
        (
            &["Real World Assets (RWA)", "Decentralized Finance (DeFi)"],
            AssetCategory::Rwa,
        ),
        (
            &[
                "Decentralized Finance (DeFi)",
                "Stablecoins",
                "Real World Assets (RWA)",
            ],
            AssetCategory::Stablecoin,
        ),
        (&["Meme", "Layer 1 (L1)"], AssetCategory::Meme),
        (
            &["Layer 2 (L2)", "Ethereum Ecosystem"],
            AssetCategory::Layer2,
        ),
        (&["Layer 2"], AssetCategory::Layer2),
        (&["Layer-2"], AssetCategory::Layer2),
        (&["Layer2"], AssetCategory::Layer2),
        (&["Layer1"], AssetCategory::Layer1),
        (&["LAYER 1 (L1)"], AssetCategory::Layer1),
        (&["Layer 10"], AssetCategory::Other),
        (&["Layer 21"], AssetCategory::Other),
        (
            &["Layer 1 (L1)", "Decentralized Exchange (DEX)"],
            AssetCategory::Layer1,
        ),
        (
            &["Layer 1 (L1)", "Decentralized Exchange (DEX)", "Perpetuals"],
            AssetCategory::Layer1,
        ),
        (&["Artificial Intelligence (AI)"], AssetCategory::Ai),
        (&["AI Agents", "Gaming (GameFi)"], AssetCategory::Ai),
        (
            &["Chain Abstraction", "Fair Launch", "Airdropped Tokens"],
            AssetCategory::Other,
        ),
        (
            &["Gaming (GameFi)", "Exchange-based Tokens"],
            AssetCategory::Gaming,
        ),
        (&["Exchange-based Tokens"], AssetCategory::Exchange),
        (
            &["Centralized Exchange (CEX) Token"],
            AssetCategory::Exchange,
        ),
        (&["Decentralized Exchange (DEX)"], AssetCategory::Defi),
        (&["Perpetuals", "DEX"], AssetCategory::Defi),
        (
            &["Decentralized Exchange (DEX)", "Exchange-based Tokens"],
            AssetCategory::Exchange,
        ),
        (
            &[
                "Decentralized Exchange (DEX)",
                "Decentralized Finance (DeFi)",
            ],
            AssetCategory::Defi,
        ),
        (&["Decentralized Finance (DeFi)"], AssetCategory::Defi),
        (&["Memento Protocol", "Gamingverse"], AssetCategory::Other),
        (&["Stablecoin-ish", "DeFi"], AssetCategory::Stablecoin),
        (&["Ｍｅｍｅ", "Mème", "ＡＩ"], AssetCategory::Other),
    ];
    for (input, expected) in cases {
        assert_eq!(
            classify_coin_categories(&names(input)),
            *expected,
            "{input:?}"
        );
    }
}

#[test]
fn category_codes_are_stable_and_round_trip() {
    let codes: Vec<&str> = AssetCategory::ALL
        .iter()
        .map(|category| category.as_code())
        .collect();
    assert_eq!(
        codes,
        vec![
            "stablecoin",
            "rwa",
            "meme",
            "layer2",
            "layer1",
            "ai",
            "gaming",
            "exchange",
            "defi",
            "other"
        ]
    );
    for category in AssetCategory::ALL {
        assert_eq!(AssetCategory::from_code(category.as_code()), Some(category));
    }
    for unknown in ["", "Stablecoin", "crypto", "layer 1", "other "] {
        assert_eq!(AssetCategory::from_code(unknown), None, "{unknown:?}");
    }
}

#[tokio::test]
async fn due_assets_are_missing_or_stale_and_ordered_by_last_attempt() {
    let ledger = ledger_holding(&[
        "AAA",
        "BBB",
        "CCC",
        "DDD",
        "EEE",
        "FFF",
        "NOID",
        USD_CASH_ASSET,
    ])
    .await;
    let settings = settings_for(&["AAA", "BBB", "CCC", "DDD", "EEE", "FFF", "ZZZ"]).await;
    let store = InMemoryCategoryStore::default();
    let stale_after = Duration::days(CATEGORY_STALE_AFTER_DAYS);
    for (asset, age) in [
        ("AAA", Duration::days(6)),
        ("BBB", stale_after),
        ("CCC", stale_after + Duration::seconds(1)),
        ("DDD", Duration::days(30)),
    ] {
        store
            .upsert_category(asset, AssetCategory::Other, now() - age)
            .await
            .unwrap();
    }
    store
        .record_failed_attempt("DDD", now() - Duration::days(1))
        .await
        .unwrap();
    let source = FakeCategorySource::answering(&[
        ("ccc-coin", Ok(&["Layer 2 (L2)"])),
        ("ddd-coin", Ok(&["Meme"])),
        ("eee-coin", Ok(&["Decentralized Finance (DeFi)"])),
        ("fff-coin", Ok(&[])),
    ]);

    let report = refresh_categories(&ledger, &settings, &store, &source, &FixedClock(now()))
        .await
        .unwrap();

    assert_eq!(
        outcomes(&report),
        vec![
            ("EEE", &categorized(AssetCategory::Defi)),
            ("FFF", &categorized(AssetCategory::Other)),
            ("NOID", &CategoryOutcome::NoCoinId),
            ("CCC", &categorized(AssetCategory::Layer2)),
            ("DDD", &categorized(AssetCategory::Meme)),
        ]
    );
    assert_eq!(
        source.requested(),
        vec!["eee-coin", "fff-coin", "ccc-coin", "ddd-coin"]
    );
    let stored = store.load_categories().await.unwrap();
    assert_eq!(
        stored["DDD"],
        StoredCategory {
            fetched: Some(FetchedCategory {
                category: AssetCategory::Meme,
                fetched_at: now(),
                origin: CategoryOrigin::Coingecko,
            }),
            attempted_at: now(),
        }
    );
    assert_eq!(
        stored["AAA"].fetched.unwrap().fetched_at,
        now() - Duration::days(6)
    );
    assert_eq!(
        stored["BBB"].fetched.unwrap().category,
        AssetCategory::Other
    );
    assert!(!stored.contains_key("NOID"));
    assert!(!stored.contains_key(USD_CASH_ASSET));
    assert!(!stored.contains_key("ZZZ"));
}

#[tokio::test]
async fn the_lookup_cap_defers_only_what_is_left() {
    let five = ["AA1", "AA2", "AA3", "AA4", "AA5"];
    let source = FakeCategorySource::answering(
        &[
            "aa1-coin", "aa2-coin", "aa3-coin", "aa4-coin", "aa5-coin", "aa6-coin",
        ]
        .map(|coin_id| (coin_id, Ok(["Meme"].as_slice()))),
    );
    let ledger = ledger_holding(&five).await;
    let report = refresh_categories(
        &ledger,
        &settings_for(&five).await,
        &InMemoryCategoryStore::default(),
        &source,
        &FixedClock(now()),
    )
    .await
    .unwrap();
    assert_eq!(MAX_CATEGORY_LOOKUPS_PER_REFRESH, 5);
    assert_eq!(report.assets.len(), 5);
    assert!(report
        .assets
        .iter()
        .all(|refresh| refresh.outcome == categorized(AssetCategory::Meme)));

    let six = ["AA1", "AA2", "AA3", "AA4", "AA5", "AA6"];
    let ledger = ledger_holding(&six).await;
    let report = refresh_categories(
        &ledger,
        &settings_for(&six).await,
        &InMemoryCategoryStore::default(),
        &source,
        &FixedClock(now()),
    )
    .await
    .unwrap();
    assert_eq!(report.assets.len(), 6);
    assert_eq!(
        report.assets[5],
        CategoryRefresh {
            asset: "AA6".to_string(),
            outcome: CategoryOutcome::Deferred,
        }
    );
    assert_eq!(source.requested().len(), 10);
}

#[tokio::test]
async fn permanently_failing_ids_rotate_instead_of_starving_a_good_asset() {
    let assets = ["BAD1", "BAD2", "BAD3", "BAD4", "BAD5", "ZZZ"];
    let ledger = ledger_holding(&assets).await;
    let settings = settings_for(&assets).await;
    let store = InMemoryCategoryStore::default();
    let source = FakeCategorySource::answering(&[("zzz-coin", Ok(&["Gaming (GameFi)"]))]);

    let first = refresh_categories(&ledger, &settings, &store, &source, &FixedClock(now()))
        .await
        .unwrap();

    assert!(first.assets[..5].iter().all(|refresh| matches!(
        refresh.outcome,
        CategoryOutcome::Failed {
            kind: PriceFailureKind::Status(404),
            ..
        }
    )));
    assert_eq!(
        first.assets[5],
        CategoryRefresh {
            asset: "ZZZ".to_string(),
            outcome: CategoryOutcome::Deferred,
        }
    );
    let stored = store.load_categories().await.unwrap();
    assert_eq!(
        stored["BAD1"],
        StoredCategory {
            fetched: None,
            attempted_at: now(),
        }
    );
    assert!(!stored.contains_key("ZZZ"));
    assert_eq!(asset_categories(&store).await.unwrap().len(), 1);

    let later = FixedClock(now() + Duration::hours(1));
    let second = refresh_categories(&ledger, &settings, &store, &source, &later)
        .await
        .unwrap();

    assert_eq!(
        second.assets[0],
        CategoryRefresh {
            asset: "ZZZ".to_string(),
            outcome: categorized(AssetCategory::Gaming),
        }
    );
    assert_eq!(
        second.assets[5],
        CategoryRefresh {
            asset: "BAD5".to_string(),
            outcome: CategoryOutcome::Deferred,
        }
    );
    assert_eq!(
        asset_categories(&store).await.unwrap()["ZZZ"],
        AssetCategory::Gaming
    );
}

#[tokio::test]
async fn a_failed_lookup_keeps_the_previous_category() {
    let ledger = ledger_holding(&["AAA"]).await;
    let settings = settings_for(&["AAA"]).await;
    let store = InMemoryCategoryStore::default();
    let fetched_long_ago = now() - Duration::days(30);
    store
        .upsert_category("AAA", AssetCategory::Meme, fetched_long_ago)
        .await
        .unwrap();
    let source = FakeCategorySource::answering(&[("aaa-coin", Err(PriceFailureKind::Status(500)))]);

    let report = refresh_categories(&ledger, &settings, &store, &source, &FixedClock(now()))
        .await
        .unwrap();

    assert!(matches!(
        outcomes(&report)[..],
        [(
            "AAA",
            CategoryOutcome::Failed {
                kind: PriceFailureKind::Status(500),
                ..
            }
        )]
    ));
    assert_eq!(
        store.load_categories().await.unwrap()["AAA"],
        StoredCategory {
            fetched: Some(FetchedCategory {
                category: AssetCategory::Meme,
                fetched_at: fetched_long_ago,
                origin: CategoryOrigin::Coingecko,
            }),
            attempted_at: now(),
        }
    );
    assert_eq!(
        asset_categories(&store).await.unwrap()["AAA"],
        AssetCategory::Meme
    );
}

#[tokio::test]
async fn rate_limits_and_network_failures_stop_the_refresh_early() {
    for kind in [PriceFailureKind::RateLimited, PriceFailureKind::Network] {
        let assets = ["AAA", "BBB", "CCC", "DDD"];
        let ledger = ledger_holding(&assets).await;
        let settings = settings_for(&assets).await;
        let store = InMemoryCategoryStore::default();
        let source = FakeCategorySource::answering(&[
            ("aaa-coin", Ok(&["Meme"])),
            ("bbb-coin", Err(kind)),
            ("ccc-coin", Ok(&["Meme"])),
            ("ddd-coin", Ok(&["Meme"])),
        ]);

        let report = refresh_categories(&ledger, &settings, &store, &source, &FixedClock(now()))
            .await
            .unwrap();

        let listed = outcomes(&report);
        assert_eq!(listed[0], ("AAA", &categorized(AssetCategory::Meme)));
        assert!(
            matches!(listed[1], ("BBB", CategoryOutcome::Failed { kind: failed, .. }) if *failed == kind),
            "{listed:?}"
        );
        assert_eq!(listed[2], ("CCC", &CategoryOutcome::Deferred));
        assert_eq!(listed[3], ("DDD", &CategoryOutcome::Deferred));
        assert_eq!(source.requested(), vec!["aaa-coin", "bbb-coin"]);
        assert!(store.load_categories().await.unwrap()["BBB"]
            .fetched
            .is_none());
    }
}

#[tokio::test]
async fn an_invalid_stored_coin_id_never_reaches_the_source() {
    let ledger = ledger_holding(&["AAA", "BBB"]).await;
    let settings = UncheckedSettings(Settings {
        coin_ids: [
            ("AAA".to_string(), "BAD ID".to_string()),
            ("BBB".to_string(), "bbb-coin".to_string()),
        ]
        .into_iter()
        .collect(),
        ..Settings::default()
    });
    let store = InMemoryCategoryStore::default();
    let source = FakeCategorySource::answering(&[("bbb-coin", Ok(&["Meme"]))]);

    let report = refresh_categories(&ledger, &settings, &store, &source, &FixedClock(now()))
        .await
        .unwrap();

    let listed = outcomes(&report);
    assert!(
        matches!(
            listed[0],
            (
                "AAA",
                CategoryOutcome::Failed {
                    kind: PriceFailureKind::Other,
                    ..
                }
            )
        ),
        "{listed:?}"
    );
    assert_eq!(listed[1], ("BBB", &categorized(AssetCategory::Meme)));
    assert_eq!(source.requested(), vec!["bbb-coin"]);
}

#[tokio::test]
async fn whole_call_failures_propagate_without_writes_or_lookups() {
    let ledger = ledger_holding(&["AAA"]).await;
    let settings = settings_for(&["AAA"]).await;
    let source = FakeCategorySource::answering(&[("aaa-coin", Ok(&["Meme"]))]);
    let clock = FixedClock(now());
    let store = FailingCategoryStore::default();

    let failures = [
        refresh_categories(&FailingLedger, &settings, &store, &source, &clock).await,
        refresh_categories(&ledger, &FailingSettings, &store, &source, &clock).await,
        refresh_categories(
            &ledger,
            &settings,
            &FailingCategoryStore {
                fail_loads: true,
                ..FailingCategoryStore::default()
            },
            &source,
            &clock,
        )
        .await,
    ];

    for failure in failures {
        assert!(matches!(failure, Err(AppError::Store(_))), "{failure:?}");
    }
    assert!(source.requested().is_empty());
    assert!(store.writes().is_empty());
}

#[tokio::test]
async fn cash_is_always_a_stablecoin_without_a_lookup() {
    let ledger = ledger_holding(&[USD_CASH_ASSET]).await;
    let settings = settings_for(&[]).await;
    let store = InMemoryCategoryStore::default();
    let source = FakeCategorySource::default();

    let report = refresh_categories(&ledger, &settings, &store, &source, &FixedClock(now()))
        .await
        .unwrap();

    assert!(report.assets.is_empty());
    assert!(source.requested().is_empty());
    assert_eq!(
        asset_categories(&store).await.unwrap(),
        [(USD_CASH_ASSET.to_string(), AssetCategory::Stablecoin)]
            .into_iter()
            .collect::<BTreeMap<_, _>>()
    );

    store
        .upsert_category("AAA", AssetCategory::Ai, now())
        .await
        .unwrap();
    store.record_failed_attempt("BBB", now()).await.unwrap();
    let categories = asset_categories(&store).await.unwrap();
    assert_eq!(categories.len(), 2);
    assert_eq!(categories["AAA"], AssetCategory::Ai);
    assert_eq!(categories[USD_CASH_ASSET], AssetCategory::Stablecoin);
}

#[tokio::test]
async fn store_write_failures_are_reported_per_asset() {
    let ledger = ledger_holding(&["AAA", "BBB"]).await;
    let settings = settings_for(&["AAA", "BBB"]).await;
    let source =
        FakeCategorySource::answering(&[("aaa-coin", Ok(&["Meme"])), ("bbb-coin", Ok(&["Meme"]))]);
    let store = FailingCategoryStore::default();

    let report = refresh_categories(&ledger, &settings, &store, &source, &FixedClock(now()))
        .await
        .unwrap();

    assert_eq!(report.assets.len(), 2);
    assert!(report.assets.iter().all(|refresh| matches!(
        refresh.outcome,
        CategoryOutcome::Failed {
            kind: PriceFailureKind::Store,
            ..
        }
    )));
    assert_eq!(source.requested(), vec!["aaa-coin", "bbb-coin"]);
}

#[tokio::test]
async fn in_memory_store_rejects_malformed_symbols_and_keeps_categories_on_attempts() {
    let store = InMemoryCategoryStore::default();
    let long_symbol = "A".repeat(21);
    for asset in ["", "btc", "A-B", long_symbol.as_str()] {
        assert!(matches!(
            store
                .upsert_category(asset, AssetCategory::Other, now())
                .await,
            Err(AppError::InvalidQuery(_))
        ));
        assert!(matches!(
            store.record_failed_attempt(asset, now()).await,
            Err(AppError::InvalidQuery(_))
        ));
    }
    store
        .upsert_category("BTC", AssetCategory::Layer1, now())
        .await
        .unwrap();
    store
        .upsert_category("BTC", AssetCategory::Other, now() + Duration::hours(1))
        .await
        .unwrap();
    store
        .record_failed_attempt("BTC", now() + Duration::hours(2))
        .await
        .unwrap();
    assert_eq!(
        store.load_categories().await.unwrap()["BTC"],
        StoredCategory {
            fetched: Some(FetchedCategory {
                category: AssetCategory::Other,
                fetched_at: now() + Duration::hours(1),
                origin: CategoryOrigin::Coingecko,
            }),
            attempted_at: now() + Duration::hours(2),
        }
    );
}

#[tokio::test]
async fn refresh_never_overrides_manual_choices_or_downgrades_llm_categories() {
    let ledger = ledger_holding(&["AAA", "BBB", "CCC"]).await;
    let settings = settings_for(&["AAA", "BBB", "CCC"]).await;
    let store = InMemoryCategoryStore::default();
    let long_ago = now() - Duration::days(CATEGORY_STALE_AFTER_DAYS + 1);
    for (asset, category, origin) in [
        ("AAA", AssetCategory::Other, CategoryOrigin::Manual),
        ("BBB", AssetCategory::Defi, CategoryOrigin::Llm),
        ("CCC", AssetCategory::Defi, CategoryOrigin::Llm),
    ] {
        store
            .save_category(asset, category, origin, long_ago)
            .await
            .unwrap();
    }
    let source = FakeCategorySource::answering(&[
        ("aaa-coin", Ok(&["Meme"])),
        ("bbb-coin", Ok(&["Smart Contract Platform"])),
        ("ccc-coin", Ok(&["Meme"])),
    ]);

    let report = refresh_categories(&ledger, &settings, &store, &source, &FixedClock(now()))
        .await
        .unwrap();

    assert_eq!(source.requested(), names(&["bbb-coin", "ccc-coin"]));
    assert_eq!(
        outcomes(&report),
        vec![
            ("BBB", &categorized(AssetCategory::Defi)),
            ("CCC", &categorized(AssetCategory::Meme)),
        ]
    );
    let stored = store.load_categories().await.unwrap();
    let fetched = |asset: &str| stored[asset].fetched.unwrap();
    assert_eq!(
        fetched("AAA"),
        FetchedCategory {
            category: AssetCategory::Other,
            fetched_at: long_ago,
            origin: CategoryOrigin::Manual,
        }
    );
    assert_eq!(
        fetched("BBB"),
        FetchedCategory {
            category: AssetCategory::Defi,
            fetched_at: now(),
            origin: CategoryOrigin::Llm,
        }
    );
    assert_eq!(
        fetched("CCC"),
        FetchedCategory {
            category: AssetCategory::Meme,
            fetched_at: now(),
            origin: CategoryOrigin::Coingecko,
        }
    );
}
