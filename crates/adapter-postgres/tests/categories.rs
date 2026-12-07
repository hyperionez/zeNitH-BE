use std::sync::atomic::{AtomicU8, Ordering};

use adapter_postgres::sqlstate;
use chrono::{DateTime, Duration, TimeZone, Utc};
use ledger_app::{
    asset_categories, record_event, refresh_categories, AppError, AssetCategory, CategoryOrigin,
    CategoryOutcome, CategorySource, CategoryStore, Clock, EventDraft, FetchedCategory,
    InMemoryCategoryStore, PriceFailureKind, SaltSource, Settings, SettingsStore, StoredCategory,
    USD_CASH_ASSET,
};
use ledger_core::EventType;
use ledger_hash::Hash;
use rust_decimal::Decimal;

mod common;

use common::TestDatabase;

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

struct ScriptedSource;

impl CategorySource for ScriptedSource {
    async fn coin_categories(&self, coin_id: &str) -> Result<Vec<String>, AppError> {
        match coin_id {
            "alpha-token" => Ok(vec!["Meme".to_string()]),
            "beta-one" => Ok(vec!["Layer 1 (L1)".to_string()]),
            _ => Err(AppError::PriceSource {
                kind: PriceFailureKind::Status(404),
                detail: "tidak ada".to_string(),
            }),
        }
    }
}

fn at(day: u32, hour: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 6, day, hour, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("nilai kosong"))
}

async fn write_samples(store: &impl CategoryStore) {
    let fail = |error: AppError| panic!("{error}");
    store
        .upsert_category("BTC", AssetCategory::Other, at(1, 0))
        .await
        .unwrap_or_else(fail);
    store
        .upsert_category("BTC", AssetCategory::Layer1, at(2, 0))
        .await
        .unwrap_or_else(fail);
    store
        .record_failed_attempt("BTC", at(4, 0))
        .await
        .unwrap_or_else(fail);
    store
        .record_failed_attempt("NEW", at(5, 0))
        .await
        .unwrap_or_else(fail);
    store
        .record_failed_attempt("NEW", at(6, 0))
        .await
        .unwrap_or_else(fail);
    for (index, category) in AssetCategory::ALL.into_iter().enumerate() {
        store
            .upsert_category(
                &format!("C{index}"),
                category,
                at(3, 0) + Duration::seconds(1),
            )
            .await
            .unwrap_or_else(fail);
    }
}

#[tokio::test]
async fn category_store_upserts_and_records_attempts_like_in_memory() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let memory = InMemoryCategoryStore::default();
    write_samples(&database.store).await;
    write_samples(&memory).await;

    let stored = database.store.load_categories().await.unwrap();
    assert_eq!(stored, memory.load_categories().await.unwrap());
    assert_eq!(stored.len(), 12);
    assert_eq!(
        stored["BTC"],
        StoredCategory {
            fetched: Some(FetchedCategory {
                category: AssetCategory::Layer1,
                fetched_at: at(2, 0),
                origin: CategoryOrigin::Coingecko,
            }),
            attempted_at: at(4, 0),
        }
    );
    assert_eq!(
        stored["NEW"],
        StoredCategory {
            fetched: None,
            attempted_at: at(6, 0),
        }
    );
    let categories = asset_categories(&database.store).await.unwrap();
    assert_eq!(categories, asset_categories(&memory).await.unwrap());
    assert!(!categories.contains_key("NEW"));

    database.drop_database().await;
}

async fn rejection_code(database: &TestDatabase, statement: &str) -> Option<String> {
    sqlx::query(sqlx::AssertSqlSafe(statement.to_string()))
        .execute(&database.pool)
        .await
        .err()
        .unwrap_or_else(|| panic!("{statement} seharusnya ditolak"))
        .as_database_error()
        .and_then(|database_error| database_error.code())
        .map(|code| code.to_string())
}

#[tokio::test]
async fn category_table_rejects_bad_codes_symbols_and_half_filled_rows() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let insert = "INSERT INTO asset_categories (asset, category, fetched_at, attempted_at) VALUES";
    for values in [
        "('BTC', 'crypto', now(), now())",
        "('BTC', 'Layer1', now(), now())",
        "('BTC', '', now(), now())",
        "('btc', 'meme', now(), now())",
        "('', 'meme', now(), now())",
        "('AAAAAAAAAAAAAAAAAAAAA', 'meme', now(), now())",
        "('BTC', 'meme', NULL, now())",
        "('BTC', NULL, now(), now())",
    ] {
        assert_eq!(
            rejection_code(&database, &format!("{insert} {values}"))
                .await
                .as_deref(),
            Some("23514"),
            "{values}"
        );
    }
    assert_eq!(
        rejection_code(&database, &format!("{insert} ('BTC', 'meme', now(), NULL)"))
            .await
            .as_deref(),
        Some("23502")
    );
    for rejected in [
        database
            .store
            .upsert_category("btc", AssetCategory::Meme, at(1, 0))
            .await
            .unwrap_err(),
        database
            .store
            .record_failed_attempt("btc", at(1, 0))
            .await
            .unwrap_err(),
    ] {
        assert_eq!(sqlstate(&rejected), Some("23514"), "{rejected}");
    }

    database
        .store
        .upsert_category("ETH", AssetCategory::Layer1, at(1, 0))
        .await
        .unwrap();
    sqlx::query("ALTER TABLE asset_categories DROP CONSTRAINT asset_categories_category_check")
        .execute(&database.pool)
        .await
        .unwrap();
    sqlx::query("UPDATE asset_categories SET category = 'crypto'")
        .execute(&database.pool)
        .await
        .unwrap();
    assert!(matches!(
        database.store.load_categories().await,
        Err(AppError::Store(message)) if message.contains("crypto")
    ));
    sqlx::query(
        "ALTER TABLE asset_categories DROP CONSTRAINT asset_categories_fetched_with_category",
    )
    .execute(&database.pool)
    .await
    .unwrap();
    sqlx::query("UPDATE asset_categories SET category = 'meme', fetched_at = NULL")
        .execute(&database.pool)
        .await
        .unwrap();
    assert!(matches!(
        database.store.load_categories().await,
        Err(AppError::Store(message)) if message.contains("ETH")
    ));

    database.drop_database().await;
}

#[tokio::test]
async fn refresh_categories_runs_against_postgres() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let clock = FixedClock(at(28, 9));
    let salt = CounterSalt::default();
    let buy = |asset: &str| EventDraft {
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
        occurred_at: at(1, 12),
        source: "manual".to_string(),
        to_asset: None,
        to_quantity: None,
    };
    let deposit = EventDraft {
        event_type: EventType::Deposit,
        asset: None,
        quantity: None,
        price_usd: None,
        amount_usd: Decimal::from(100),
        ..buy("AAA")
    };
    for draft in [
        deposit,
        buy("AAA"),
        buy("BBB"),
        buy("GONE"),
        buy("NOID"),
        buy(USD_CASH_ASSET),
    ] {
        record_event(&database.store, &clock, &salt, draft)
            .await
            .unwrap();
    }
    database
        .store
        .save_settings(&Settings {
            coin_ids: [
                ("AAA".to_string(), "alpha-token".to_string()),
                ("BBB".to_string(), "beta-one".to_string()),
                ("GONE".to_string(), "gone-token".to_string()),
            ]
            .into_iter()
            .collect(),
            ..Settings::default()
        })
        .await
        .unwrap();

    let report = refresh_categories(
        &database.store,
        &database.store,
        &database.store,
        &ScriptedSource,
        &clock,
    )
    .await
    .unwrap();

    let outcomes: Vec<(&str, &CategoryOutcome)> = report
        .assets
        .iter()
        .map(|refresh| (refresh.asset.as_str(), &refresh.outcome))
        .collect();
    assert_eq!(
        outcomes[..2],
        [
            ("AAA", &CategoryOutcome::Categorized(AssetCategory::Meme)),
            ("BBB", &CategoryOutcome::Categorized(AssetCategory::Layer1)),
        ]
    );
    assert!(matches!(
        outcomes[2],
        (
            "GONE",
            CategoryOutcome::Failed {
                kind: PriceFailureKind::Status(404),
                ..
            }
        )
    ));
    assert_eq!(outcomes[3], ("NOID", &CategoryOutcome::NoCoinId));
    let categories = asset_categories(&database.store).await.unwrap();
    assert_eq!(categories.len(), 3);
    assert_eq!(categories[USD_CASH_ASSET], AssetCategory::Stablecoin);
    let stored = database.store.load_categories().await.unwrap();
    assert!(!stored.contains_key(USD_CASH_ASSET));
    assert_eq!(
        stored["GONE"],
        StoredCategory {
            fetched: None,
            attempted_at: clock.now(),
        }
    );
    assert_eq!(stored["AAA"].attempted_at, clock.now());

    database.drop_database().await;
}
