use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::atomic::{AtomicU8, Ordering};

use adapter_postgres::PostgresLedgerStore;
use chrono::{DateTime, Duration, NaiveDate, TimeZone, Utc};
use ledger_app::{
    accept_price_jump, hour_floor, record_event, refresh_prices, risk_report, update_settings,
    validate_asset_symbol, valuation, AppError, AssetCategory, CategoryStore, Clock, EventDraft,
    HourRange, HourlyClose, InMemoryLedgerStore, InMemoryPriceStore, InMemorySettingsStore,
    LedgerStore, PriceInterval, PriceLookup, PriceRefreshReport, PriceSource, PriceStore,
    RefreshOutcome, RiskWindow, SaltSource, Settings, SettingsStore, Sleeper, SourcedCloses,
    BACKFILL_DAYS, MAX_COIN_ID_BYTES, MAX_COIN_ID_ENTRIES, MAX_TARGET_ALLOCATION_ENTRIES,
};
use ledger_core::EventType;
use ledger_hash::Hash;
use rust_decimal::Decimal;
use sqlx::postgres::PgPool;
use sqlx::AssertSqlSafe;
use uuid::Uuid;

mod common;

use common::{connect_as_runtime_role, TestDatabase};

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

struct NoSleep;

impl Sleeper for NoSleep {
    async fn sleep(&self, _duration: std::time::Duration) {}
}

struct WaveSource;

impl PriceSource for WaveSource {
    async fn hourly_closes(
        &self,
        asset: &str,
        _coin_id: Option<&str>,
        range: HourRange,
    ) -> Result<PriceLookup, AppError> {
        let base = match asset {
            "BTC" => 50_000,
            "AAA" => 100,
            _ => return Ok(PriceLookup::NotListed),
        };
        Ok(PriceLookup::Found(SourcedCloses {
            source: "binance".to_string(),
            closes: (0..range.hour_count())
                .map(|offset| HourlyClose {
                    hour_start: range.start() + Duration::hours(offset),
                    close: Decimal::from(base + (offset % 37) - (offset % 11))
                        + Decimal::new(offset % 9, 3),
                })
                .collect(),
        }))
    }
}

struct ShiftedWaveSource;

impl PriceSource for ShiftedWaveSource {
    async fn hourly_closes(
        &self,
        asset: &str,
        coin_id: Option<&str>,
        range: HourRange,
    ) -> Result<PriceLookup, AppError> {
        Ok(
            match WaveSource.hourly_closes(asset, coin_id, range).await? {
                PriceLookup::Found(sourced) => PriceLookup::Found(SourcedCloses {
                    source: "coingecko".to_string(),
                    closes: sourced
                        .closes
                        .into_iter()
                        .map(|close| HourlyClose {
                            close: close.close + Decimal::ONE,
                            ..close
                        })
                        .collect(),
                }),
                other => other,
            },
        )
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

fn noisy_coin_id(seed: usize) -> String {
    const ALPHABET: &[u8] = b"abcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut state = u64::try_from(seed).unwrap_or_else(|error| panic!("{error:?}"));
    (0..MAX_COIN_ID_BYTES)
        .map(|_| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            let index = usize::try_from(state >> 33).unwrap_or_else(|error| panic!("{error:?}"))
                % ALPHABET.len();
            char::from(ALPHABET[index])
        })
        .collect()
}

fn sample_closes() -> Vec<HourlyClose> {
    (0..200)
        .filter(|offset| offset % 5 != 2)
        .map(|offset| HourlyClose {
            hour_start: hour(3, 17) + Duration::hours(offset),
            close: Decimal::from(20_000 + offset) + decimal("0.123456789012345678"),
        })
        .collect()
}

async fn assert_price_parity(postgres: &impl PriceStore, memory: &impl PriceStore) {
    for asset in ["BTC", "ETH"] {
        assert_eq!(
            postgres
                .last_stored_hour(asset)
                .await
                .unwrap_or_else(|error| panic!("{error:?}")),
            memory
                .last_stored_hour(asset)
                .await
                .unwrap_or_else(|error| panic!("{error:?}"))
        );
        assert_eq!(
            postgres
                .latest_close(asset)
                .await
                .unwrap_or_else(|error| panic!("{error:?}")),
            memory
                .latest_close(asset)
                .await
                .unwrap_or_else(|error| panic!("{error:?}"))
        );
        let first = NaiveDate::from_ymd_opt(2026, 6, 2).unwrap_or_else(|| panic!("nilai kosong"));
        let last = NaiveDate::from_ymd_opt(2026, 6, 11).unwrap_or_else(|| panic!("nilai kosong"));
        assert_eq!(
            postgres
                .daily_closes(asset, first, last)
                .await
                .unwrap_or_else(|error| panic!("{error:?}")),
            memory
                .daily_closes(asset, first, last)
                .await
                .unwrap_or_else(|error| panic!("{error:?}"))
        );
        for interval in [
            PriceInterval::OneHour,
            PriceInterval::FourHours,
            PriceInterval::OneDay,
            PriceInterval::OneWeek,
        ] {
            for range in [
                HourRange::new(hour(1, 0), hour(14, 0)).unwrap_or_else(|error| panic!("{error:?}")),
                HourRange::new(hour(5, 3), hour(9, 22)).unwrap_or_else(|error| panic!("{error:?}")),
            ] {
                assert_eq!(
                    postgres
                        .price_series(asset, interval, range)
                        .await
                        .unwrap_or_else(|error| panic!("{error:?}")),
                    memory
                        .price_series(asset, interval, range)
                        .await
                        .unwrap_or_else(|error| panic!("{error:?}")),
                    "{asset} {interval:?} {range:?}"
                );
            }
        }
    }
}

#[tokio::test]
async fn price_store_matches_in_memory_and_ignores_conflicts() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let memory = InMemoryPriceStore::default();
    let closes = sample_closes();

    for store_inserted in [
        database
            .store
            .insert_closes("BTC", "binance", &closes)
            .await
            .unwrap(),
        memory
            .insert_closes("BTC", "binance", &closes)
            .await
            .unwrap(),
    ] {
        assert_eq!(store_inserted, u64::try_from(closes.len()).unwrap());
    }
    let overlapping: Vec<HourlyClose> = closes
        .iter()
        .take(3)
        .map(|close| HourlyClose {
            close: decimal("1"),
            ..*close
        })
        .chain([HourlyClose {
            hour_start: hour(3, 19),
            close: decimal("2"),
        }])
        .collect();
    assert_eq!(
        database
            .store
            .insert_closes("BTC", "coingecko", &overlapping)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        memory
            .insert_closes("BTC", "coingecko", &overlapping)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        database
            .store
            .insert_closes("BTC", "binance", &[])
            .await
            .unwrap(),
        0
    );

    assert_price_parity(&database.store, &memory).await;
    let daily = database
        .store
        .daily_closes(
            "BTC",
            NaiveDate::from_ymd_opt(2026, 6, 1).unwrap(),
            NaiveDate::from_ymd_opt(2026, 6, 30).unwrap(),
        )
        .await
        .unwrap();
    assert!(!daily.is_empty());

    database.drop_database().await;
}

#[tokio::test]
async fn price_table_constraints_reject_bad_rows() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let statements = [
        "INSERT INTO prices_1h VALUES ('BTC', '2026-06-01 10:30:00+00', 1, 'binance')",
        "INSERT INTO prices_1h VALUES ('BTC', '2026-06-01 10:00:00.5+00', 1, 'binance')",
        "INSERT INTO prices_1h VALUES ('BTC', '2026-06-01 10:00:00+00', 0, 'binance')",
        "INSERT INTO prices_1h VALUES ('BTC', '2026-06-01 10:00:00+00', -1, 'binance')",
        "INSERT INTO prices_1h VALUES ('BTC', '2026-06-01 10:00:00+00', 'NaN', 'binance')",
        "INSERT INTO prices_1h VALUES ('btc', '2026-06-01 10:00:00+00', 1, 'binance')",
        "INSERT INTO prices_1h VALUES ('BTC', '2026-06-01 10:00:00+00', 1, 'Bad Source')",
        "INSERT INTO prices_1h VALUES ('BTC', '2026-06-01 10:00:00+00', 10000000000, 'binance')",
        "INSERT INTO settings (singleton) VALUES (FALSE)",
        "INSERT INTO settings DEFAULT VALUES",
        "UPDATE settings SET risk_free_rate = 2",
        "UPDATE settings SET benchmark_asset = 'USDT'",
        "UPDATE settings SET target_allocation = '[]'::jsonb",
        "UPDATE settings SET backup_interval_hours = 0",
        "UPDATE settings SET backup_target = ''",
        "UPDATE settings SET backup_target = '   '",
        "UPDATE settings SET target_allocation = (SELECT jsonb_object_agg(md5(i::text), \
         md5((i * 7)::text)) FROM generate_series(1, 1000) AS i)",
        "UPDATE settings SET coin_ids = '[]'::jsonb",
        "UPDATE settings SET coin_ids = '\"bitcoin\"'::jsonb",
        "UPDATE settings SET coin_ids = 'null'::jsonb",
        "UPDATE settings SET coin_ids = NULL",
        "UPDATE settings SET coin_ids = (SELECT jsonb_object_agg(md5(i::text), \
         md5((i * 7)::text)) FROM generate_series(1, 1000) AS i)",
    ];
    for statement in statements {
        assert!(
            sqlx::query(statement)
                .execute(&database.pool)
                .await
                .is_err(),
            "{statement} seharusnya ditolak"
        );
    }
    sqlx::query("INSERT INTO prices_1h VALUES ('BTC', '2026-06-01 10:00:00+07', 1, 'binance')")
        .execute(&database.pool)
        .await
        .unwrap();

    database.drop_database().await;
}

#[tokio::test]
async fn symbol_constraints_accept_what_the_application_accepts() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let accepted = [
        "BTC",
        "1INCH",
        "ДОГ",
        "币安",
        "币1",
        "牛来",
        "ВТС",
        "ＢＴＣ",
        "ÉÉ",
        "ǅ",
        "ΩΩΩΩΩΩΩΩΩΩ",
        "AAAAAAAAAAAAAAAAAAAA",
    ];
    for (index, symbol) in accepted.into_iter().enumerate() {
        validate_asset_symbol(symbol).unwrap();
        let close = HourlyClose {
            hour_start: hour(1, u32::try_from(index).unwrap()),
            close: decimal("1.5"),
        };
        database
            .store
            .insert_closes(symbol, "binance", std::slice::from_ref(&close))
            .await
            .unwrap();
        assert_eq!(
            database.store.latest_close(symbol).await.unwrap(),
            Some(close)
        );
        database
            .store
            .upsert_category(symbol, AssetCategory::Meme, hour(2, 0))
            .await
            .unwrap();
        assert_eq!(
            database.store.load_categories().await.unwrap()[symbol]
                .fetched
                .map(|fetched| fetched.category),
            Some(AssetCategory::Meme)
        );
        let settings = Settings {
            benchmark_asset: symbol.to_string(),
            ..Settings::default()
        };
        update_settings(&database.store, &settings).await.unwrap();
        assert_eq!(database.store.load_settings().await.unwrap(), settings);
    }

    let rejected = [
        "",
        "btc",
        "Btc",
        "дог",
        "ä",
        "BT C",
        "BTC\t",
        "BTC\n",
        "BTC-1",
        "BTC.",
        "$BTC",
        "BT\u{200B}C",
        "BTC\u{FEFF}",
        "Δ٣",
        "ΔΔ\u{0301}",
        "ΩΩΩΩΩΩΩΩΩΩΩ",
        "AAAAAAAAAAAAAAAAAAAAA",
        "ÉTOILE",
        "ǅA",
        "A币",
        "ВTC",
        "BTC\u{3164}",
        "BTC\u{05B0}",
        "\u{3164}",
        "币\u{115F}",
        "币\u{1160}",
        "\u{FFA0}\u{FFA0}",
    ];
    let statements = [
        (
            "INSERT INTO prices_1h VALUES ($1, '2026-06-03 00:00:00+00', 1, 'binance')",
            "prices_1h_asset_check",
        ),
        (
            "INSERT INTO asset_categories (asset, attempted_at) VALUES ($1, now())",
            "asset_categories_asset_check",
        ),
        (
            "UPDATE settings SET benchmark_asset = $1",
            "settings_benchmark_asset_check",
        ),
    ];
    for symbol in rejected {
        assert!(validate_asset_symbol(symbol).is_err(), "{symbol:?}");
        for (statement, constraint) in statements {
            let violation = sqlx::query(statement)
                .bind(symbol)
                .execute(&database.pool)
                .await
                .err()
                .and_then(|error| {
                    error.as_database_error().map(|database_error| {
                        (
                            database_error.code().map(|code| code.to_string()),
                            database_error.constraint().map(str::to_string),
                        )
                    })
                });
            assert_eq!(
                violation,
                Some((Some("23514".to_string()), Some(constraint.to_string()))),
                "{statement} {symbol:?}"
            );
        }
    }

    database.drop_database().await;
}

#[tokio::test]
async fn settings_default_row_round_trips_like_in_memory() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let memory = InMemorySettingsStore::default();
    assert_eq!(
        database.store.load_settings().await.unwrap(),
        memory.load_settings().await.unwrap()
    );

    let edited = Settings {
        risk_free_rate: decimal("0.04250001"),
        benchmark_asset: "ETH".to_string(),
        target_allocation: [
            ("BTC".to_string(), decimal("0.55")),
            ("USDT".to_string(), decimal("0.123456789012345678")),
        ]
        .into_iter()
        .collect(),
        backup_target: Some("D:/cadangan".to_string()),
        backup_interval_hours: Some(24),
        coin_ids: [
            ("AAA".to_string(), "alpha-token".to_string()),
            ("ETH".to_string(), "ethereum".to_string()),
        ]
        .into_iter()
        .collect(),
    };
    for _ in 0..2 {
        update_settings(&database.store, &edited).await.unwrap();
        update_settings(&memory, &edited).await.unwrap();
    }
    assert_eq!(database.store.load_settings().await.unwrap(), edited);
    assert_eq!(memory.load_settings().await.unwrap(), edited);
    let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM settings")
        .fetch_one(&database.pool)
        .await
        .unwrap();
    assert_eq!(rows, 1);

    database.drop_database().await;
}

#[tokio::test]
async fn postgres_settings_store_validates_before_writing_and_after_reading() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let store = &database.store;
    let invalid = [
        Settings {
            target_allocation: (0..=MAX_TARGET_ALLOCATION_ENTRIES)
                .map(|index| (format!("A{index}"), Decimal::ZERO))
                .collect(),
            ..Settings::default()
        },
        Settings {
            target_allocation: [("btc".to_string(), decimal("0.5"))].into_iter().collect(),
            ..Settings::default()
        },
        Settings {
            target_allocation: [
                ("BTC".to_string(), decimal("0.7")),
                ("ETH".to_string(), decimal("0.7")),
            ]
            .into_iter()
            .collect(),
            ..Settings::default()
        },
        Settings {
            risk_free_rate: decimal("0.000000001"),
            ..Settings::default()
        },
        Settings {
            backup_target: Some(" \t ".to_string()),
            ..Settings::default()
        },
    ];
    for settings in &invalid {
        let outcome = store.save_settings(settings).await;
        assert!(
            matches!(outcome, Err(AppError::InvalidSettings(_))),
            "{settings:?}: {outcome:?}"
        );
    }
    assert_eq!(store.load_settings().await.unwrap(), Settings::default());

    let largest = Settings {
        target_allocation: (0..MAX_TARGET_ALLOCATION_ENTRIES)
            .map(|index| {
                (
                    format!("{index:0>20}"),
                    decimal("0.0012345678901234567890123456"),
                )
            })
            .collect(),
        backup_target: Some("x".repeat(1024)),
        coin_ids: (0..MAX_COIN_ID_ENTRIES)
            .map(|index| (format!("{index:0>20}"), noisy_coin_id(index)))
            .collect(),
        ..Settings::default()
    };
    store.save_settings(&largest).await.unwrap();
    assert_eq!(store.load_settings().await.unwrap(), largest);
    let coin_id_rejects = [
        Settings {
            coin_ids: [("USDT".to_string(), "tether".to_string())]
                .into_iter()
                .collect(),
            ..Settings::default()
        },
        Settings {
            coin_ids: [("AAA".to_string(), "../coins/list".to_string())]
                .into_iter()
                .collect(),
            ..Settings::default()
        },
        Settings {
            coin_ids: (0..=MAX_COIN_ID_ENTRIES)
                .map(|index| (format!("A{index}"), format!("token-{index}")))
                .collect(),
            ..Settings::default()
        },
    ];
    for settings in &coin_id_rejects {
        assert!(matches!(
            store.save_settings(settings).await,
            Err(AppError::InvalidSettings(_))
        ));
    }
    assert_eq!(store.load_settings().await.unwrap(), largest);
    sqlx::query("UPDATE settings SET coin_ids = '{}'::jsonb")
        .execute(&database.pool)
        .await
        .unwrap();

    let malformed_coin_ids = [
        (r#"{"AAA": 7}"#, "store"),
        (r#"{"AAA": null}"#, "store"),
        (r#"{"AAA": ["alpha"]}"#, "store"),
        (r#"{"AAA": "Alpha"}"#, "settings"),
        (r#"{"AAA": "../coins/list"}"#, "settings"),
        (r#"{"aaa": "alpha-token"}"#, "settings"),
        (r#"{"USDT": "tether"}"#, "settings"),
    ];
    for (coin_ids, expected) in malformed_coin_ids {
        sqlx::query("UPDATE settings SET coin_ids = $1::jsonb")
            .bind(coin_ids)
            .execute(&database.pool)
            .await
            .unwrap_or_else(|error| panic!("{coin_ids}: {error}"));
        let loaded = store.load_settings().await;
        match expected {
            "store" => assert!(
                matches!(loaded, Err(AppError::Store(_))),
                "{coin_ids}: {loaded:?}"
            ),
            _ => assert!(
                matches!(loaded, Err(AppError::InvalidSettings(_))),
                "{coin_ids}: {loaded:?}"
            ),
        }
    }
    sqlx::query("UPDATE settings SET coin_ids = '{}'::jsonb")
        .execute(&database.pool)
        .await
        .unwrap();

    let malformed = [
        (r#"{"BTC": "abc"}"#, "store"),
        (r#"{"BTC": null}"#, "store"),
        (r#"{"BTC": [1]}"#, "store"),
        (r#"{"BTC": 1e400}"#, "store"),
        (r#"{"BTC": "-0.5"}"#, "settings"),
        (r#"{"BTC": -0.5}"#, "settings"),
        (r#"{"btc": "0.5"}"#, "settings"),
        (r#"{"": "0.5"}"#, "settings"),
        (r#"{"BTC": "0.7", "ETH": 0.7}"#, "settings"),
    ];
    for (targets, expected) in malformed {
        sqlx::query("UPDATE settings SET target_allocation = $1::jsonb")
            .bind(targets)
            .execute(&database.pool)
            .await
            .unwrap_or_else(|error| panic!("{targets}: {error}"));
        let loaded = store.load_settings().await;
        match expected {
            "store" => assert!(
                matches!(loaded, Err(AppError::Store(_))),
                "{targets}: {loaded:?}"
            ),
            _ => assert!(
                matches!(loaded, Err(AppError::InvalidSettings(_))),
                "{targets}: {loaded:?}"
            ),
        }
    }

    database.drop_database().await;
}

fn inserted_for(reports: &[PriceRefreshReport], asset: &str) -> u64 {
    reports
        .iter()
        .flat_map(|report| &report.assets)
        .filter(|refresh| refresh.asset == asset)
        .map(|refresh| match &refresh.outcome {
            RefreshOutcome::Stored { inserted, .. } => *inserted,
            RefreshOutcome::UpToDate => 0,
            other => panic!("{asset}: {other:?}"),
        })
        .sum()
}

#[tokio::test]
async fn concurrent_refreshes_store_exactly_one_row_per_asset_hour() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let clock = FixedClock(hour(10, 7) + Duration::minutes(30));
    let names = vec!["AAA".to_string()];
    let no_coin_ids: BTreeMap<String, String> = BTreeMap::new();

    let (first, second) = tokio::join!(
        refresh_prices(
            &database.store,
            &WaveSource,
            &clock,
            &NoSleep,
            &names,
            &no_coin_ids
        ),
        refresh_prices(
            &database.store,
            &WaveSource,
            &clock,
            &NoSleep,
            &names,
            &no_coin_ids
        ),
    );

    let reports = [first.unwrap(), second.unwrap()];
    let hours = u64::try_from(BACKFILL_DAYS * 24).unwrap();
    for asset in ["AAA", "BTC"] {
        assert_eq!(inserted_for(&reports, asset), hours, "{asset}");
        let (rows, distinct): (i64, i64) = sqlx::query_as(
            "SELECT count(*), count(DISTINCT hour_start) FROM prices_1h WHERE asset = $1",
        )
        .bind(asset)
        .fetch_one(&database.pool)
        .await
        .unwrap();
        assert_eq!(u64::try_from(rows).unwrap(), hours, "{asset}");
        assert_eq!(rows, distinct, "{asset}");
    }

    database.drop_database().await;
}

#[tokio::test]
async fn racing_sources_keep_the_first_stored_close_for_each_hour() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let clock = FixedClock(hour(10, 7) + Duration::minutes(30));
    let names = vec!["AAA".to_string()];
    let no_coin_ids: BTreeMap<String, String> = BTreeMap::new();
    let complete_through = hour_floor(clock.now());
    let range = HourRange::new(
        complete_through - Duration::days(BACKFILL_DAYS),
        complete_through,
    )
    .unwrap();
    let PriceLookup::Found(sourced) = WaveSource.hourly_closes("AAA", None, range).await.unwrap()
    else {
        panic!("AAA seharusnya ada");
    };
    let wave: BTreeMap<DateTime<Utc>, Decimal> = sourced
        .closes
        .into_iter()
        .map(|close| (close.hour_start, close.close))
        .collect();

    let (binance, coingecko) = tokio::join!(
        refresh_prices(
            &database.store,
            &WaveSource,
            &clock,
            &NoSleep,
            &names,
            &no_coin_ids
        ),
        refresh_prices(
            &database.store,
            &ShiftedWaveSource,
            &clock,
            &NoSleep,
            &names,
            &no_coin_ids
        ),
    );
    let reports = [binance.unwrap(), coingecko.unwrap()];
    assert_eq!(
        inserted_for(&reports, "AAA"),
        u64::try_from(BACKFILL_DAYS * 24).unwrap()
    );

    let stored_rows = || async {
        sqlx::query_as::<_, (DateTime<Utc>, Decimal, String)>(
            "SELECT hour_start, close, source FROM prices_1h WHERE asset = 'AAA' ORDER BY hour_start",
        )
        .fetch_all(&database.pool)
        .await
        .unwrap()
    };
    let first_stored = stored_rows().await;
    assert_eq!(first_stored.len(), wave.len());
    for (hour_start, close, source) in &first_stored {
        let expected = match source.as_str() {
            "binance" => wave[hour_start],
            "coingecko" => wave[hour_start] + Decimal::ONE,
            other => panic!("sumber tak terduga {other}"),
        };
        assert_eq!(*close, expected, "{hour_start} {source}");
    }

    let rewrites: Vec<HourlyClose> = first_stored
        .iter()
        .map(|(hour_start, close, _)| HourlyClose {
            hour_start: *hour_start,
            close: *close + decimal("5"),
        })
        .collect();
    for source in ["binance", "coingecko"] {
        assert_eq!(
            database
                .store
                .insert_closes("AAA", source, &rewrites)
                .await
                .unwrap(),
            0
        );
    }
    let again = refresh_prices(
        &database.store,
        &ShiftedWaveSource,
        &clock,
        &NoSleep,
        &names,
        &no_coin_ids,
    )
    .await
    .unwrap();
    assert_eq!(inserted_for(&[again], "AAA"), 0);
    assert_eq!(stored_rows().await, first_stored);

    database.drop_database().await;
}

async fn seeded_ledger(store: &impl LedgerStore) {
    let clock = FixedClock(hour(20, 0));
    let salt = CounterSalt::default();
    let draft =
        |event_type, asset: Option<&str>, quantity: Option<&str>, amount: &str, day| EventDraft {
            event_type,
            asset: asset.map(str::to_string),
            quantity: quantity.map(decimal),
            price_usd: quantity.map(|_| decimal("100")),
            amount_usd: decimal(amount),
            fee_usd: Decimal::ZERO,
            note: None,
            reverses_seq: None,
            occurred_at: hour(day, 12),
            source: "manual".to_string(),
            to_asset: None,
            to_quantity: None,
        };
    for event in [
        draft(EventType::Deposit, None, None, "1000", 1),
        draft(EventType::Buy, Some("AAA"), Some("4"), "400", 1),
        draft(EventType::Deposit, None, None, "250", 4),
        draft(EventType::FiatBuy, Some("AAA"), Some("1"), "100", 6),
    ] {
        record_event(store, &clock, &salt, event)
            .await
            .unwrap_or_else(|error| panic!("{error:?}"));
    }
}

#[tokio::test]
async fn refresh_valuation_and_risk_report_match_in_memory() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let memory_ledger = InMemoryLedgerStore::default();
    let memory_prices = InMemoryPriceStore::default();
    let memory_settings = InMemorySettingsStore::default();
    seeded_ledger(&database.store).await;
    seeded_ledger(&memory_ledger).await;
    let clock = FixedClock(hour(10, 7) + Duration::minutes(30));
    let names = vec!["AAA".to_string(), "ZZZ".to_string()];
    let no_coin_ids: BTreeMap<String, String> = BTreeMap::new();

    let postgres_report = refresh_prices(
        &database.store,
        &WaveSource,
        &clock,
        &NoSleep,
        &names,
        &no_coin_ids,
    )
    .await
    .unwrap();
    let memory_report = refresh_prices(
        &memory_prices,
        &WaveSource,
        &clock,
        &NoSleep,
        &names,
        &no_coin_ids,
    )
    .await
    .unwrap();
    assert_eq!(postgres_report, memory_report);
    let again = refresh_prices(
        &database.store,
        &WaveSource,
        &clock,
        &NoSleep,
        &names,
        &no_coin_ids,
    )
    .await
    .unwrap();
    assert!(again.assets.iter().all(|refresh| matches!(
        refresh.outcome,
        RefreshOutcome::UpToDate | RefreshOutcome::NotListed
    )));

    assert_price_parity(&database.store, &memory_prices).await;
    assert_eq!(
        valuation(&database.store, &database.store, &clock)
            .await
            .unwrap(),
        valuation(&memory_ledger, &memory_prices, &clock)
            .await
            .unwrap()
    );
    for window in [RiskWindow::ThirtyDays, RiskWindow::SinceInception] {
        let postgres_risk = risk_report(
            &database.store,
            &database.store,
            &database.store,
            &clock,
            window,
        )
        .await
        .unwrap();
        let memory_risk = risk_report(
            &memory_ledger,
            &memory_prices,
            &memory_settings,
            &clock,
            window,
        )
        .await
        .unwrap();
        assert_eq!(postgres_risk, memory_risk);
        assert!(postgres_risk.historical.metrics.is_ok());
    }

    database.drop_database().await;
}

#[tokio::test]
async fn interior_gaps_are_backfilled_the_same_as_in_memory() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let memory_prices = InMemoryPriceStore::default();
    let seeded_range = HourRange::new(hour(1, 0), hour(10, 0)).unwrap();
    let PriceLookup::Found(sourced) = WaveSource
        .hourly_closes("BTC", None, seeded_range)
        .await
        .unwrap()
    else {
        panic!("BTC seharusnya ada");
    };
    let with_holes: Vec<HourlyClose> = sourced
        .closes
        .into_iter()
        .filter(|close| !(hour(4, 0)..hour(6, 0)).contains(&close.hour_start))
        .collect();
    database
        .store
        .insert_closes("BTC", "binance", &with_holes)
        .await
        .unwrap();
    memory_prices
        .insert_closes("BTC", "binance", &with_holes)
        .await
        .unwrap();
    let clock = FixedClock(hour(10, 7) + Duration::minutes(30));
    let no_coin_ids: BTreeMap<String, String> = BTreeMap::new();

    let postgres_report = refresh_prices(
        &database.store,
        &WaveSource,
        &clock,
        &NoSleep,
        &[],
        &no_coin_ids,
    )
    .await
    .unwrap();
    let memory_report = refresh_prices(
        &memory_prices,
        &WaveSource,
        &clock,
        &NoSleep,
        &[],
        &no_coin_ids,
    )
    .await
    .unwrap();

    assert_eq!(postgres_report, memory_report);
    let btc = &postgres_report.assets[0];
    assert_eq!(btc.asset, "BTC");
    assert_eq!(
        (btc.gap_days_filled, btc.gap_days_remaining),
        (Some(2), Some(0))
    );
    let first = NaiveDate::from_ymd_opt(2026, 6, 1).unwrap();
    let last = NaiveDate::from_ymd_opt(2026, 6, 9).unwrap();
    let postgres_days = database
        .store
        .daily_closes("BTC", first, last)
        .await
        .unwrap();
    assert_eq!(postgres_days.len(), 9);
    assert_eq!(
        postgres_days,
        memory_prices
            .daily_closes("BTC", first, last)
            .await
            .unwrap()
    );
    assert_price_parity(&database.store, &memory_prices).await;

    let again = refresh_prices(
        &database.store,
        &WaveSource,
        &clock,
        &NoSleep,
        &[],
        &no_coin_ids,
    )
    .await
    .unwrap();
    assert_eq!(again.assets[0].outcome, RefreshOutcome::UpToDate);
    assert_eq!(
        (
            again.assets[0].gap_days_filled,
            again.assets[0].gap_days_remaining
        ),
        (Some(0), Some(0))
    );

    database.drop_database().await;
}

struct JumpingWaveSource {
    from: DateTime<Utc>,
}

impl PriceSource for JumpingWaveSource {
    async fn hourly_closes(
        &self,
        asset: &str,
        coin_id: Option<&str>,
        range: HourRange,
    ) -> Result<PriceLookup, AppError> {
        Ok(
            match WaveSource.hourly_closes(asset, coin_id, range).await? {
                PriceLookup::Found(sourced) => PriceLookup::Found(SourcedCloses {
                    source: sourced.source,
                    closes: sourced
                        .closes
                        .into_iter()
                        .map(|close| HourlyClose {
                            close: if close.hour_start >= self.from {
                                close.close * Decimal::ONE_HUNDRED
                            } else {
                                close.close
                            },
                            ..close
                        })
                        .collect(),
                }),
                other => other,
            },
        )
    }
}

#[tokio::test]
async fn the_jump_guard_and_its_acceptance_match_in_memory() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let memory_prices = InMemoryPriceStore::default();
    let PriceLookup::Found(seeded) = WaveSource
        .hourly_closes(
            "BTC",
            None,
            HourRange::new(hour(1, 0), hour(10, 0)).unwrap(),
        )
        .await
        .unwrap()
    else {
        panic!("BTC seharusnya ada");
    };
    database
        .store
        .insert_closes("BTC", "binance", &seeded.closes)
        .await
        .unwrap();
    memory_prices
        .insert_closes("BTC", "binance", &seeded.closes)
        .await
        .unwrap();
    let clock = FixedClock(hour(10, 7) + Duration::minutes(30));
    let source = JumpingWaveSource { from: hour(10, 3) };
    let no_coin_ids: BTreeMap<String, String> = BTreeMap::new();

    let postgres_report = refresh_prices(
        &database.store,
        &source,
        &clock,
        &NoSleep,
        &[],
        &no_coin_ids,
    )
    .await
    .unwrap();
    let memory_report =
        refresh_prices(&memory_prices, &source, &clock, &NoSleep, &[], &no_coin_ids)
            .await
            .unwrap();

    assert_eq!(postgres_report, memory_report);
    let btc = &postgres_report.assets[0];
    let RefreshOutcome::JumpNeedsConfirmation {
        hour: jump_hour,
        candidate_close,
        inserted,
        ..
    } = btc.outcome
    else {
        panic!("{btc:?}");
    };
    assert_eq!((jump_hour, inserted), (hour(10, 3), 3));
    assert_eq!((btc.gap_days_filled, btc.gap_days_remaining), (None, None));
    assert_price_parity(&database.store, &memory_prices).await;

    let postgres_accept = accept_price_jump(
        &database.store,
        &source,
        &clock,
        "BTC",
        None,
        jump_hour,
        candidate_close,
    )
    .await
    .unwrap();
    let memory_accept = accept_price_jump(
        &memory_prices,
        &source,
        &clock,
        "BTC",
        None,
        jump_hour,
        candidate_close,
    )
    .await
    .unwrap();

    assert_eq!(postgres_accept, memory_accept);
    assert!(
        matches!(postgres_accept, RefreshOutcome::Stored { inserted: 4, .. }),
        "{postgres_accept:?}"
    );
    assert_price_parity(&database.store, &memory_prices).await;

    database.drop_database().await;
}

async fn assert_runtime_privileges(runtime_pool: &PgPool) {
    let forbidden = [
        "UPDATE prices_1h SET close = 1",
        "DELETE FROM prices_1h",
        "TRUNCATE prices_1h",
        "DROP TABLE prices_1h",
        "DELETE FROM settings",
        "TRUNCATE settings",
        "UPDATE asset_categories SET asset = 'ZZZ'",
        "DELETE FROM asset_categories",
        "TRUNCATE asset_categories",
        "DROP TABLE asset_categories",
        "ALTER TABLE asset_categories DROP CONSTRAINT asset_categories_category_check",
        "ALTER TABLE settings DROP CONSTRAINT settings_risk_free_rate_check",
        "UPDATE events SET note = 'diubah' WHERE seq = 1",
        "DELETE FROM events WHERE seq = 1",
        "CREATE TABLE prices_shadow (asset text)",
        "INSERT INTO _sqlx_migrations (version, description, success, checksum, execution_time) \
         VALUES (999, 'palsu', TRUE, '\\x00', 0)",
        "UPDATE _sqlx_migrations SET success = FALSE",
        "DELETE FROM _sqlx_migrations",
        "TRUNCATE _sqlx_migrations",
    ];
    for statement in forbidden {
        let error = sqlx::query(statement)
            .execute(runtime_pool)
            .await
            .err()
            .unwrap_or_else(|| panic!("{statement} seharusnya ditolak"));
        let code = error
            .as_database_error()
            .and_then(|database_error| database_error.code())
            .map(|code| code.to_string());
        assert_eq!(code.as_deref(), Some("42501"), "{statement}: {error}");
    }
    let (schema_create, migrations_write, migrations_read): (bool, bool, bool) = sqlx::query_as(
        "SELECT has_schema_privilege(current_user, 'public', 'CREATE'), \
         has_table_privilege(current_user, '_sqlx_migrations', 'INSERT, UPDATE, DELETE, TRUNCATE'), \
         has_table_privilege(current_user, '_sqlx_migrations', 'SELECT')",
    )
    .fetch_one(runtime_pool)
    .await
    .unwrap_or_else(|error| panic!("{error}"));
    assert!(
        !schema_create,
        "runtime tidak boleh CREATE di schema public"
    );
    assert!(
        !migrations_write,
        "runtime tidak boleh menulis _sqlx_migrations"
    );
    assert!(migrations_read);
}

async fn exercise_runtime_prices_and_settings(
    runtime_pool: PgPool,
    owner_pool: PgPool,
    regrant_sql: String,
) {
    let store = PostgresLedgerStore::from_pool(runtime_pool.clone());
    store
        .ensure_schema_current()
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let closes = sample_closes();
    for _ in 0..2 {
        store
            .insert_closes("BTC", "binance", &closes)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
    }
    assert!(store
        .latest_close("BTC")
        .await
        .unwrap_or_else(|error| panic!("{error}"))
        .is_some());
    let edited = Settings {
        risk_free_rate: decimal("0.01"),
        coin_ids: [("AAA".to_string(), "alpha-token".to_string())]
            .into_iter()
            .collect(),
        ..Settings::default()
    };
    store
        .save_settings(&edited)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(
        store
            .load_settings()
            .await
            .unwrap_or_else(|error| panic!("{error}")),
        edited
    );
    seeded_ledger(&store).await;
    for category in [AssetCategory::Other, AssetCategory::Meme] {
        store
            .upsert_category("AAA", category, hour(5, 0))
            .await
            .unwrap_or_else(|error| panic!("{error}"));
    }
    for asset in ["AAA", "BBB"] {
        store
            .record_failed_attempt(asset, hour(6, 0))
            .await
            .unwrap_or_else(|error| panic!("{error}"));
    }
    let categories = store
        .load_categories()
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(
        categories["AAA"].fetched.map(|fetched| fetched.category),
        Some(AssetCategory::Meme)
    );
    assert_eq!(categories["AAA"].attempted_at, hour(6, 0));
    assert_eq!(categories["BBB"].fetched, None);

    assert_runtime_privileges(&runtime_pool).await;

    sqlx::raw_sql(AssertSqlSafe(regrant_sql))
        .execute(&owner_pool)
        .await
        .unwrap_or_else(|error| panic!("grants.sql gagal setelah ada data: {error}"));

    assert_runtime_privileges(&runtime_pool).await;
    store
        .insert_closes(
            "ETH",
            "binance",
            &[HourlyClose {
                hour_start: hour(4, 0),
                close: decimal("3000"),
            }],
        )
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    store
        .save_settings(&Settings::default())
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    runtime_pool.close().await;
}

#[tokio::test]
async fn runtime_role_reads_and_appends_prices_and_edits_settings_only() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let role = format!("ledger_runtime_test_{}", Uuid::new_v4().simple());
    let runtime_pool = connect_as_runtime_role(&database, &role).await;
    let regrant = sqlx::raw_sql(AssertSqlSafe(common::grants_script(&role, &database.name)))
        .execute(&database.pool)
        .await;

    let outcome = tokio::spawn(exercise_runtime_prices_and_settings(
        runtime_pool,
        database.pool.clone(),
        common::grants_script(&role, &database.name),
    ))
    .await;

    let admin_pool = database.admin_pool.clone();
    let price_rows: i64 = sqlx::query_scalar("SELECT count(*) FROM prices_1h")
        .fetch_one(&database.pool)
        .await
        .unwrap();
    database.drop_database().await;
    sqlx::query(AssertSqlSafe(format!("DROP ROLE \"{role}\"")))
        .execute(&admin_pool)
        .await
        .unwrap_or_else(|error| panic!("DROP ROLE gagal: {error}"));
    if let Err(error) = outcome {
        std::panic::resume_unwind(error.into_panic());
    }
    regrant.unwrap_or_else(|error| panic!("grants.sql tidak idempoten: {error}"));
    assert_eq!(
        price_rows,
        i64::try_from(sample_closes().len() + 1).unwrap()
    );
}
