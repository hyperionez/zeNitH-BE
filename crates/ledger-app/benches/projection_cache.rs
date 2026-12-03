mod fixture;

use fixture::{build, filled_memory_store, print_header, print_row, sample, BenchResult};
use ledger_app::{
    asset_market_stats, covered_daily_returns, current_state, ledger_summary, performance_overview,
    risk_report, valuation, AppError, CachedLedgerStore, InMemoryLedgerStore, InMemoryPriceStore,
    InMemorySettingsStore, LedgerStore, PriceStore, RiskWindow,
};

const EVENT_COUNTS: [u64; 3] = [200, 1_000, 5_000];

async fn overview_poll(
    ledger: &impl LedgerStore,
    prices: &InMemoryPriceStore,
    settings: &InMemorySettingsStore,
    clock: &fixture::FixedClock,
) -> Result<(), AppError> {
    for _ in 0..3 {
        std::hint::black_box(current_state(ledger).await?);
    }
    std::hint::black_box(valuation(ledger, prices, clock).await?);
    std::hint::black_box(performance_overview(ledger, prices, settings, clock).await?);
    std::hint::black_box(asset_market_stats(ledger, prices, settings, clock).await?);
    Ok(())
}

fn main() -> BenchResult<()> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    print_header();
    for event_count in EVENT_COUNTS {
        let fixture = build(event_count)?;
        let light = if event_count >= 5_000 { 15 } else { 40 };
        let heavy = if event_count >= 5_000 { 10 } else { 20 };
        let uncached: InMemoryLedgerStore = runtime.block_on(filled_memory_store(&fixture))?;
        let cached = CachedLedgerStore::new(runtime.block_on(filled_memory_store(&fixture))?);
        let prices = InMemoryPriceStore::default();
        for (asset, closes) in &fixture.closes {
            runtime.block_on(prices.insert_closes(asset, "binance", closes))?;
        }
        let settings = InMemorySettingsStore::default();
        let clock = &fixture.clock;

        let replay_only = sample(&runtime, light, || async {
            Ok::<_, AppError>(ledger_core::replay(&fixture.events)?)
        })?;
        print_row("ledger_core::replay", event_count, &replay_only, None);

        let covered = sample(&runtime, heavy, || async {
            covered_daily_returns(&fixture.events, &fixture.daily_closes, fixture.through_day)
        })?;
        print_row("covered_daily_returns", event_count, &covered, None);

        let base = sample(&runtime, light, || uncached.projection())?;
        cached.reset_stats();
        let cold = sample(&runtime, light, || async {
            cached.clear().await;
            cached.projection().await
        })?;
        print_row(
            "projection (cold miss)",
            event_count,
            &base,
            Some((&cold, cached.stats())),
        );

        macro_rules! compare {
            ($name:expr, $iterations:expr, |$ledger:ident| $call:expr) => {{
                let without = sample(&runtime, $iterations, || {
                    let $ledger = &uncached;
                    $call
                })?;
                cached.reset_stats();
                let with = sample(&runtime, $iterations, || {
                    let $ledger = &cached;
                    $call
                })?;
                print_row($name, event_count, &without, Some((&with, cached.stats())));
            }};
        }

        compare!("current_state", light, |ledger| current_state(ledger));
        compare!("ledger_summary", light, |ledger| ledger_summary(ledger));
        compare!("valuation", light, |ledger| valuation(
            ledger, &prices, clock
        ));
        compare!("performance_overview", heavy, |ledger| {
            performance_overview(ledger, &prices, &settings, clock)
        });
        compare!("risk_report (90d)", heavy, |ledger| {
            risk_report(ledger, &prices, &settings, clock, RiskWindow::NinetyDays)
        });
        compare!("overview poll (6 calls)", heavy, |ledger| {
            overview_poll(ledger, &prices, &settings, clock)
        });
    }
    Ok(())
}
