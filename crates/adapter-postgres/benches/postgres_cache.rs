#[path = "../../ledger-app/benches/fixture/mod.rs"]
mod fixture;

use std::str::FromStr;

use adapter_postgres::PostgresLedgerStore;
use fixture::{build, filled_memory_store, print_header, print_row, sample, BenchResult};
use ledger_app::{
    asset_market_stats, current_state, ledger_summary, performance_overview, valuation, AppError,
    CachedLedgerStore, LedgerExport, PriceStore, Settings,
};
use sqlx::postgres::{PgConnectOptions, PgPool};
use sqlx::AssertSqlSafe;
use tokio::runtime::Runtime;
use uuid::Uuid;

const EVENT_COUNTS: [u64; 2] = [200, 1_000];
const ITERATIONS: usize = 20;

fn database_required() -> bool {
    std::env::var_os("CI").is_some() || std::env::var("REQUIRE_DB").is_ok_and(|value| value == "1")
}

async fn overview_poll<Store>(store: &Store, clock: &fixture::FixedClock) -> Result<(), AppError>
where
    Store: ledger_app::LedgerStore + PriceStore + ledger_app::SettingsStore,
{
    for _ in 0..3 {
        std::hint::black_box(current_state(store).await?);
    }
    std::hint::black_box(valuation(store, store, clock).await?);
    std::hint::black_box(performance_overview(store, store, store, clock).await?);
    std::hint::black_box(asset_market_stats(store, store, store, clock).await?);
    Ok(())
}

fn measure(runtime: &Runtime, pool: PgPool, event_count: u64) -> BenchResult<()> {
    let fixture = build(event_count)?;
    let raw = PostgresLedgerStore::from_pool(pool);
    runtime.block_on(raw.migrate())?;
    let memory = runtime.block_on(filled_memory_store(&fixture))?;
    let exported = runtime.block_on(memory.export_events())?;
    runtime.block_on(raw.restore_ledger(&exported, &Settings::default()))?;
    for (asset, closes) in &fixture.closes {
        runtime.block_on(raw.insert_closes(asset, "binance", closes))?;
    }
    let cached = CachedLedgerStore::new(raw.clone());
    let clock = &fixture.clock;

    macro_rules! compare {
        ($name:expr, |$store:ident| $call:expr) => {{
            let without = sample(runtime, ITERATIONS, || {
                let $store = &raw;
                $call
            })?;
            cached.reset_stats();
            let with = sample(runtime, ITERATIONS, || {
                let $store = &cached;
                $call
            })?;
            print_row($name, event_count, &without, Some((&with, cached.stats())));
        }};
    }

    compare!("pg current_state", |store| current_state(store));
    compare!("pg ledger_summary", |store| ledger_summary(store));
    compare!("pg valuation", |store| valuation(store, store, clock));
    compare!("pg performance_overview", |store| {
        performance_overview(store, store, store, clock)
    });
    compare!("pg overview poll (6 calls)", |store| overview_poll(
        store, clock
    ));
    Ok(())
}

fn main() -> BenchResult<()> {
    let database_url = match std::env::var("DATABASE_URL") {
        Ok(database_url) => database_url,
        Err(_) if database_required() => {
            return Err("DATABASE_URL wajib diset saat CI atau REQUIRE_DB=1".into());
        }
        Err(_) => {
            println!("DATABASE_URL tidak diset, benchmark Postgres DILEWATI");
            return Ok(());
        }
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let admin_pool = runtime.block_on(PgPool::connect(&database_url))?;
    print_header();
    let measured = measure_each(&runtime, &admin_pool, &database_url);
    runtime.block_on(admin_pool.close());
    measured
}

fn measure_each(runtime: &Runtime, admin_pool: &PgPool, database_url: &str) -> BenchResult<()> {
    for event_count in EVENT_COUNTS {
        let name = format!("ledger_bench_{}", Uuid::new_v4().simple());
        runtime.block_on(
            sqlx::query(AssertSqlSafe(format!("CREATE DATABASE \"{name}\""))).execute(admin_pool),
        )?;
        let measured = measure_in(runtime, database_url, &name, event_count);
        let dropped = runtime.block_on(
            sqlx::query(AssertSqlSafe(format!(
                "DROP DATABASE \"{name}\" WITH (FORCE)"
            )))
            .execute(admin_pool),
        );
        measured?;
        dropped?;
    }
    Ok(())
}

fn measure_in(
    runtime: &Runtime,
    database_url: &str,
    name: &str,
    event_count: u64,
) -> BenchResult<()> {
    let options = PgConnectOptions::from_str(database_url)?.database(name);
    let pool = runtime.block_on(PgPool::connect_with(options))?;
    let measured = measure(runtime, pool.clone(), event_count);
    runtime.block_on(pool.close());
    measured
}
