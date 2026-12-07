use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use chrono::{DateTime, Duration, NaiveDate, TimeZone, Utc};
use ledger_app::{
    allocation_backtest, asset_correlations, asset_market_stats, clear_llm_cache,
    cost_basis_history, current_state, daily_close_hour, ledger_summary, performance_history,
    performance_overview, price_coverage, rebalance_plan, record_event, return_attribution,
    reverse_event, risk_report, stress_test, update_settings, valuation, verify_history, AppError,
    BacktestWindow, CacheStats, CachedAnswer, CachedLedgerStore, Clock, EventDraft, HourlyClose,
    InMemoryCategoryStore, InMemoryLedgerStore, InMemoryLlmStore, InMemoryPriceStore,
    InMemorySettingsStore, LedgerHead, LedgerStore, LlmCacheStore, LlmCall, LlmCallStatus,
    LlmCallStore, LlmOperation, PriceStore, RiskWindow, SaltSource, Settings, StoredEvent,
};
use ledger_core::{EventType, LedgerError};
use ledger_hash::{canonical_payload_for_version, chain_hash, leaf_hash, Hash, GENESIS_HASH};
use rust_decimal::Decimal;
use tokio::sync::Notify;

struct FixedClock(DateTime<Utc>);

impl Clock for FixedClock {
    fn now(&self) -> DateTime<Utc> {
        self.0
    }
}

struct SaltFrom(AtomicU8);

impl SaltFrom {
    fn starting_at(first: u8) -> Self {
        Self(AtomicU8::new(first))
    }
}

impl SaltSource for SaltFrom {
    fn next_salt(&self) -> Result<Hash, AppError> {
        Ok([self.0.fetch_add(1, Ordering::SeqCst); 32])
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PauseAt {
    BeforeRead,
    AfterRead,
}

#[derive(Default)]
struct Pause {
    reached: Notify,
    release: Notify,
}

#[derive(Default)]
struct CountingStore {
    stored_events: Mutex<Vec<StoredEvent>>,
    load_calls: AtomicUsize,
    head_calls: AtomicUsize,
    slow_load: bool,
    first_load_pause: Option<(PauseAt, Arc<Pause>)>,
}

impl CountingStore {
    fn paused_with(stored_events: Vec<StoredEvent>, pause_at: PauseAt) -> (Self, Arc<Pause>) {
        let pause = Arc::new(Pause::default());
        let store = Self {
            first_load_pause: Some((pause_at, Arc::clone(&pause))),
            ..Self::with(stored_events)
        };
        (store, pause)
    }

    fn heads(&self) -> usize {
        self.head_calls.load(Ordering::SeqCst)
    }

    async fn hold_if(&self, first_call: bool, at: PauseAt) {
        if let Some((pause_at, pause)) = &self.first_load_pause {
            if first_call && *pause_at == at {
                pause.reached.notify_one();
                pause.release.notified().await;
            }
        }
    }

    fn with(stored_events: Vec<StoredEvent>) -> Self {
        Self {
            stored_events: Mutex::new(stored_events),
            ..Self::default()
        }
    }

    fn slow_with(stored_events: Vec<StoredEvent>) -> Self {
        Self {
            slow_load: true,
            ..Self::with(stored_events)
        }
    }

    fn locked(&self) -> MutexGuard<'_, Vec<StoredEvent>> {
        self.stored_events
            .lock()
            .unwrap_or_else(|error| panic!("kunci store rusak: {error}"))
    }

    fn loads(&self) -> usize {
        self.load_calls.load(Ordering::SeqCst)
    }

    fn replace(&self, stored_events: Vec<StoredEvent>) {
        *self.locked() = stored_events;
    }

    fn overwrite_note(&self, seq: u64, note: &str) {
        let mut stored_events = self.locked();
        let target = stored_events
            .iter_mut()
            .find(|stored_event| stored_event.event.seq == seq)
            .unwrap_or_else(|| panic!("event #{seq} tidak ada"));
        target.event.note = Some(note.to_string());
    }
}

impl LedgerStore for CountingStore {
    async fn load_all(&self) -> Result<Vec<StoredEvent>, AppError> {
        let first_call = self.load_calls.fetch_add(1, Ordering::SeqCst) == 0;
        if self.slow_load {
            tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        }
        self.hold_if(first_call, PauseAt::BeforeRead).await;
        let snapshot = self.locked().clone();
        self.hold_if(first_call, PauseAt::AfterRead).await;
        Ok(snapshot)
    }

    async fn head(&self) -> Result<Option<LedgerHead>, AppError> {
        let head = self.locked().last().map(|stored_event| LedgerHead {
            seq: stored_event.event.seq,
            chain_hash: stored_event.chain_hash,
        });
        self.head_calls.fetch_add(1, Ordering::SeqCst);
        Ok(head)
    }

    async fn append_with<F>(&self, build_next: F) -> Result<StoredEvent, AppError>
    where
        F: FnOnce(&[StoredEvent]) -> Result<StoredEvent, AppError> + Send,
    {
        let mut stored_events = self.locked();
        let next_event = build_next(&stored_events)?;
        stored_events.push(next_event.clone());
        Ok(next_event)
    }
}

fn decimal(text: &str) -> Decimal {
    Decimal::from_str(text).unwrap_or_else(|error| panic!("{error:?}"))
}

fn at(month: u32, day: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, month, day, 12, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("tanggal uji tidak sah"))
}

fn clock() -> FixedClock {
    FixedClock(at(6, 28))
}

fn deposit(amount: &str, occurred_at: DateTime<Utc>) -> EventDraft {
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

fn trade(
    event_type: EventType,
    asset: &str,
    quantity: &str,
    price: &str,
    occurred_at: DateTime<Utc>,
) -> EventDraft {
    let quantity = decimal(quantity);
    let price = decimal(price);
    EventDraft {
        event_type,
        asset: Some(asset.to_string()),
        quantity: Some(quantity),
        price_usd: Some(price),
        amount_usd: quantity * price,
        fee_usd: decimal("1"),
        note: None,
        reverses_seq: None,
        occurred_at,
        source: "manual".to_string(),
        to_asset: None,
        to_quantity: None,
    }
}

async fn record(store: &impl LedgerStore, salt: &SaltFrom, draft: EventDraft) {
    record_event(store, &clock(), salt, draft)
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
}

async fn history(first_salt: u8, deposit_amount: &str) -> Vec<StoredEvent> {
    let store = InMemoryLedgerStore::default();
    let salt = SaltFrom::starting_at(first_salt);
    record(&store, &salt, deposit(deposit_amount, at(3, 1))).await;
    record(
        &store,
        &salt,
        trade(EventType::Buy, "BTC", "0.1", "30000", at(3, 5)),
    )
    .await;
    record(
        &store,
        &salt,
        trade(EventType::Buy, "ETH", "2", "2000", at(3, 10)),
    )
    .await;
    record(
        &store,
        &salt,
        trade(EventType::Sell, "BTC", "0.05", "32000", at(4, 1)),
    )
    .await;
    record(
        &store,
        &salt,
        trade(EventType::Buy, "SOL", "10", "100", at(5, 1)),
    )
    .await;
    reverse_event(
        &store,
        &clock(),
        &salt,
        5,
        "salah input".to_string(),
        at(5, 2),
        "manual".to_string(),
    )
    .await
    .unwrap_or_else(|error| panic!("{error:?}"));
    store
        .load_all()
        .await
        .unwrap_or_else(|error| panic!("{error:?}"))
}

async fn uncached_state(store: &impl LedgerStore) -> ledger_core::LedgerState {
    current_state(store)
        .await
        .unwrap_or_else(|error| panic!("{error:?}"))
}

fn stats(hits: u64, misses: u64) -> CacheStats {
    CacheStats { hits, misses }
}

#[tokio::test]
async fn second_read_on_same_head_is_served_from_cache() {
    let stored = history(1, "10000").await;
    let cached = CachedLedgerStore::new(CountingStore::with(stored.clone()));
    let uncached = CountingStore::with(stored);

    let first = cached
        .projection()
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    assert_eq!(cached.inner().loads(), 1);
    assert_eq!(cached.stats(), stats(0, 1));

    let second = cached
        .projection()
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    let events = cached
        .events()
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    assert_eq!(cached.inner().loads(), 1);
    assert_eq!(cached.stats(), stats(2, 1));
    assert!(Arc::ptr_eq(&first, &second));
    assert!(Arc::ptr_eq(&first.events, &events));

    let expected = uncached
        .projection()
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    assert_eq!(*first, *expected);
    assert_eq!(first.event_count, 6);
    assert_eq!(
        first.head,
        cached
            .inner()
            .head()
            .await
            .unwrap_or_else(|error| panic!("{error:?}"))
    );
}

#[tokio::test]
async fn load_all_always_reads_the_inner_store() {
    let cached = CachedLedgerStore::new(CountingStore::with(history(1, "10000").await));
    cached
        .projection()
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));

    cached
        .load_all()
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    cached
        .load_all()
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));

    assert_eq!(cached.inner().loads(), 3);
    assert_eq!(cached.stats(), stats(0, 1));
}

#[tokio::test]
async fn empty_ledger_is_cached_until_the_first_event_arrives() {
    let cached = CachedLedgerStore::new(CountingStore::default());

    let empty = cached
        .projection()
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    cached
        .events()
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    assert_eq!(empty.head, None);
    assert_eq!(empty.event_count, 0);
    assert!(empty.events.is_empty());
    assert_eq!(cached.inner().loads(), 1);
    assert_eq!(cached.stats(), stats(1, 1));

    let salt = SaltFrom::starting_at(1);
    record(cached.inner(), &salt, deposit("500", at(3, 1))).await;

    let after = cached
        .projection()
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    assert_eq!(after.event_count, 1);
    assert_eq!(after.state.cash, decimal("500"));
    assert_eq!(cached.inner().loads(), 2);
    assert_eq!(cached.stats(), stats(1, 2));
}

#[tokio::test]
async fn recording_and_reversing_through_the_cache_invalidates_it() {
    let cached = CachedLedgerStore::new(CountingStore::with(history(1, "10000").await));
    let salt = SaltFrom::starting_at(100);
    cached
        .projection()
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));

    record(
        &cached,
        &salt,
        trade(EventType::Buy, "ETH", "1", "2100", at(6, 1)),
    )
    .await;
    let after_record = cached
        .projection()
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    assert_eq!(after_record.event_count, 7);
    assert_eq!(after_record.state, uncached_state(cached.inner()).await);
    assert_eq!(
        after_record
            .state
            .positions
            .get("ETH")
            .map(|position| position.quantity),
        Some(decimal("3"))
    );

    reverse_event(
        &cached,
        &clock(),
        &salt,
        7,
        "batal".to_string(),
        at(6, 2),
        "manual".to_string(),
    )
    .await
    .unwrap_or_else(|error| panic!("{error:?}"));
    let after_reversal = cached
        .projection()
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    assert_eq!(after_reversal.event_count, 8);
    assert_eq!(after_reversal.state, uncached_state(cached.inner()).await);
    assert_eq!(
        after_reversal
            .state
            .positions
            .get("ETH")
            .map(|position| position.quantity),
        Some(decimal("2"))
    );
    assert_eq!(cached.stats().misses, 3);
}

#[tokio::test]
async fn writes_that_bypass_the_cache_are_detected_by_the_head() {
    let cached = CachedLedgerStore::new(CountingStore::with(history(1, "10000").await));
    let before = cached
        .projection()
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));

    let salt = SaltFrom::starting_at(100);
    record(cached.inner(), &salt, deposit("250", at(6, 1))).await;

    let after = cached
        .projection()
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    assert_eq!(after.event_count, before.event_count + 1);
    assert_eq!(after.state, uncached_state(cached.inner()).await);
    assert_eq!(after.state.cash, before.state.cash + decimal("250"));
    assert_eq!(cached.stats(), stats(0, 2));
}

#[tokio::test]
async fn reseeding_with_the_same_length_but_new_hashes_is_a_miss() {
    let cached = CachedLedgerStore::new(CountingStore::with(history(1, "10000").await));
    let before = cached
        .projection()
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));

    let reseeded = history(50, "20000").await;
    assert_eq!(reseeded.len(), 6);
    cached.inner().replace(reseeded);

    let after = cached
        .projection()
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    assert_eq!(
        after.head.map(|head| head.seq),
        before.head.map(|head| head.seq)
    );
    assert_ne!(after.head, before.head);
    assert_eq!(after.state, uncached_state(cached.inner()).await);
    assert_ne!(after.state, before.state);
    assert_eq!(cached.stats(), stats(0, 2));
}

#[tokio::test]
async fn verify_history_reads_the_store_even_when_the_cache_is_warm() {
    let cached = CachedLedgerStore::new(CountingStore::with(history(1, "10000").await));
    let head = verify_history(&cached)
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    cached
        .projection()
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));

    cached.inner().overwrite_note(2, "diubah diam-diam");

    assert_eq!(
        cached
            .head()
            .await
            .unwrap_or_else(|error| panic!("{error:?}"))
            .map(|head| (head.seq, head.chain_hash)),
        head
    );
    assert!(matches!(
        verify_history(&cached).await,
        Err(AppError::Tampered { seq: 2, .. })
    ));
}

#[tokio::test]
async fn a_history_that_fails_replay_is_never_cached() {
    let mut stored = history(1, "10000").await;
    let sell = stored
        .iter_mut()
        .find(|stored_event| stored_event.event.seq == 4)
        .unwrap_or_else(|| panic!("event #4 tidak ada"));
    sell.event.quantity = Some(decimal("5"));
    sell.event.amount_usd = decimal("160000");
    reseal(&mut stored);
    let cached = CachedLedgerStore::new(CountingStore::with(stored));

    assert!(matches!(
        cached.projection().await,
        Err(AppError::Ledger(LedgerError::InsufficientQuantity {
            seq: 4,
            ..
        }))
    ));
    assert!(matches!(cached.events().await, Err(AppError::Ledger(_))));
    assert_eq!(cached.inner().loads(), 2);
    assert_eq!(cached.stats(), stats(0, 2));
}

fn reseal(stored_events: &mut [StoredEvent]) {
    let mut previous = GENESIS_HASH;
    for stored_event in stored_events {
        let payload = canonical_payload_for_version(&stored_event.event, stored_event.hash_version)
            .unwrap_or_else(|error| panic!("{error:?}"));
        stored_event.leaf_hash = leaf_hash(&stored_event.salt, &payload);
        stored_event.chain_hash = chain_hash(&previous, &stored_event.leaf_hash);
        previous = stored_event.chain_hash;
    }
}

#[tokio::test]
async fn a_tampered_history_is_never_cached() {
    let cached = CachedLedgerStore::new(CountingStore::with(history(1, "10000").await));
    cached.inner().overwrite_note(3, "diubah diam-diam");

    assert!(matches!(
        cached.projection().await,
        Err(AppError::Tampered { seq: 3, .. })
    ));
    assert!(matches!(
        current_state(&cached).await,
        Err(AppError::Tampered { seq: 3, .. })
    ));
    assert!(matches!(
        current_state(cached.inner()).await,
        Err(AppError::Tampered { seq: 3, .. })
    ));
    assert_eq!(cached.inner().loads(), 3);
    assert_eq!(cached.stats(), stats(0, 2));
}

#[tokio::test]
async fn a_tampered_append_clears_the_cache() {
    let cached = CachedLedgerStore::new(CountingStore::with(history(1, "10000").await));
    cached
        .projection()
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    cached.inner().overwrite_note(1, "diubah diam-diam");

    let salt = SaltFrom::starting_at(100);
    let rejected = record_event(&cached, &clock(), &salt, deposit("1", at(6, 1))).await;
    assert!(matches!(rejected, Err(AppError::Tampered { seq: 1, .. })));

    for _ in 0..2 {
        assert!(matches!(
            cached.projection().await,
            Err(AppError::Tampered { seq: 1, .. })
        ));
    }
    assert_eq!(cached.inner().loads(), 3);
    assert_eq!(cached.stats(), stats(0, 3));
}

async fn wait_for(reached: &Notify) {
    tokio::time::timeout(std::time::Duration::from_secs(5), reached.notified())
        .await
        .unwrap_or_else(|error| panic!("load_all tidak pernah berhenti: {error}"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_clear_during_a_cold_fill_is_not_lost() {
    let (store, pause) = CountingStore::paused_with(history(1, "10000").await, PauseAt::AfterRead);
    let cached = Arc::new(CachedLedgerStore::new(store));
    let filling = {
        let cached = Arc::clone(&cached);
        tokio::spawn(async move { cached.projection().await })
    };
    wait_for(&pause.reached).await;

    cached.clear().await;
    pause.release.notify_one();
    filling
        .await
        .unwrap_or_else(|error| panic!("{error:?}"))
        .unwrap_or_else(|error| panic!("{error:?}"));

    cached
        .projection()
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    assert_eq!(cached.inner().loads(), 2);
    assert_eq!(cached.stats(), stats(0, 2));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tampered_append_during_a_cold_fill_is_not_lost() {
    let (store, pause) = CountingStore::paused_with(history(1, "10000").await, PauseAt::AfterRead);
    let cached = Arc::new(CachedLedgerStore::new(store));
    let filling = {
        let cached = Arc::clone(&cached);
        tokio::spawn(async move { cached.projection().await })
    };
    wait_for(&pause.reached).await;

    cached.inner().overwrite_note(1, "diubah diam-diam");
    let salt = SaltFrom::starting_at(100);
    let rejected = record_event(&*cached, &clock(), &salt, deposit("1", at(6, 1))).await;
    assert!(matches!(rejected, Err(AppError::Tampered { seq: 1, .. })));
    pause.release.notify_one();
    filling
        .await
        .unwrap_or_else(|error| panic!("{error:?}"))
        .unwrap_or_else(|error| panic!("{error:?}"));

    assert!(matches!(
        cached.projection().await,
        Err(AppError::Tampered { seq: 1, .. })
    ));
    assert_eq!(cached.stats(), stats(0, 2));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_head_that_moves_during_a_cold_fill_is_loaded_once() {
    let stored = history(1, "10000").await;
    let source = CountingStore::with(stored.clone());
    record(
        &source,
        &SaltFrom::starting_at(100),
        deposit("250", at(6, 1)),
    )
    .await;
    let longer = source.locked().clone();
    let (store, pause) = CountingStore::paused_with(stored, PauseAt::BeforeRead);
    let cached = Arc::new(CachedLedgerStore::new(store));

    let first_reader = {
        let cached = Arc::clone(&cached);
        tokio::spawn(async move { cached.projection().await })
    };
    wait_for(&pause.reached).await;
    let second_reader = {
        let cached = Arc::clone(&cached);
        tokio::spawn(async move { cached.projection().await })
    };
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while cached.inner().heads() < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap_or_else(|error| panic!("pembaca kedua tidak membaca head: {error}"));

    cached.inner().replace(longer);
    pause.release.notify_one();
    let first = first_reader
        .await
        .unwrap_or_else(|error| panic!("{error:?}"))
        .unwrap_or_else(|error| panic!("{error:?}"));
    let second = second_reader
        .await
        .unwrap_or_else(|error| panic!("{error:?}"))
        .unwrap_or_else(|error| panic!("{error:?}"));

    assert_eq!(first.event_count, 7);
    assert!(Arc::ptr_eq(&first, &second));
    assert_eq!(cached.inner().loads(), 1);
    assert_eq!(cached.stats(), stats(1, 1));
}

#[tokio::test]
async fn a_rejected_draft_keeps_the_cache() {
    let cached = CachedLedgerStore::new(CountingStore::with(history(1, "10000").await));
    cached
        .projection()
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));

    let salt = SaltFrom::starting_at(100);
    let rejected = record_event(
        &cached,
        &clock(),
        &salt,
        trade(EventType::Sell, "BTC", "9", "30000", at(6, 1)),
    )
    .await;
    assert!(matches!(rejected, Err(AppError::Rejected(_))));

    cached
        .projection()
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    assert_eq!(cached.stats(), stats(1, 1));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_cold_reads_load_the_ledger_once() {
    let cached = Arc::new(CachedLedgerStore::new(CountingStore::slow_with(
        history(1, "10000").await,
    )));
    let barrier = Arc::new(tokio::sync::Barrier::new(8));
    let readers: Vec<_> = (0..8)
        .map(|_| {
            let cached = Arc::clone(&cached);
            let barrier = Arc::clone(&barrier);
            tokio::spawn(async move {
                barrier.wait().await;
                cached.projection().await
            })
        })
        .collect();

    let mut projections = Vec::new();
    for reader in readers {
        projections.push(
            reader
                .await
                .unwrap_or_else(|error| panic!("{error:?}"))
                .unwrap_or_else(|error| panic!("{error:?}")),
        );
    }

    assert_eq!(cached.inner().loads(), 1);
    assert_eq!(cached.stats(), stats(7, 1));
    assert!(projections
        .iter()
        .all(|projection| Arc::ptr_eq(projection, &projections[0])));
}

fn june_through_day() -> NaiveDate {
    clock().now().date_naive() - Duration::days(1)
}

async fn seed_prices(prices: &InMemoryPriceStore, asset: &str, base: i64, step: i64) {
    let first_day = june_through_day() - Duration::days(200);
    let closes: Vec<HourlyClose> = first_day
        .iter_days()
        .take_while(|day| *day <= june_through_day())
        .zip(0_i64..)
        .map(|(day, index)| HourlyClose {
            hour_start: daily_close_hour(day),
            close: Decimal::from(base + step * (index % 17)),
        })
        .collect();
    prices
        .insert_closes(asset, "binance", &closes)
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
}

fn same<T: std::fmt::Debug>(raw: Result<T, AppError>, cached: Result<T, AppError>) {
    assert_eq!(format!("{raw:?}"), format!("{cached:?}"));
    assert!(raw.is_ok(), "{raw:?}");
}

#[tokio::test]
async fn every_read_use_case_matches_the_uncached_store() {
    let stored = history(1, "10000").await;
    let raw = CountingStore::with(stored.clone());
    let cached = CachedLedgerStore::new(CountingStore::with(stored));
    let prices = InMemoryPriceStore::default();
    seed_prices(&prices, "BTC", 30000, 150).await;
    seed_prices(&prices, "ETH", 2000, 20).await;
    seed_prices(&prices, "SOL", 100, 3).await;
    let settings = InMemorySettingsStore::default();
    let target = BTreeMap::from([
        ("BTC".to_string(), decimal("0.5")),
        ("ETH".to_string(), decimal("0.3")),
    ]);
    update_settings(
        &settings,
        &Settings {
            target_allocation: target.clone(),
            ..Settings::default()
        },
    )
    .await
    .unwrap_or_else(|error| panic!("{error:?}"));
    let categories = InMemoryCategoryStore::default();
    let clock = clock();

    same(ledger_summary(&raw).await, ledger_summary(&cached).await);
    same(current_state(&raw).await, current_state(&cached).await);
    same(
        valuation(&raw, &prices, &clock).await,
        valuation(&cached, &prices, &clock).await,
    );
    same(
        performance_overview(&raw, &prices, &settings, &clock).await,
        performance_overview(&cached, &prices, &settings, &clock).await,
    );
    same(
        asset_market_stats(&raw, &prices, &settings, &clock).await,
        asset_market_stats(&cached, &prices, &settings, &clock).await,
    );
    same(
        rebalance_plan(&raw, &prices, &settings, &clock, Decimal::ZERO).await,
        rebalance_plan(&cached, &prices, &settings, &clock, Decimal::ZERO).await,
    );
    same(
        price_coverage(&raw, &prices, &settings, &clock).await,
        price_coverage(&cached, &prices, &settings, &clock).await,
    );
    same(
        risk_report(&raw, &prices, &settings, &clock, RiskWindow::NinetyDays).await,
        risk_report(&cached, &prices, &settings, &clock, RiskWindow::NinetyDays).await,
    );
    same(
        performance_history(&raw, &prices, &settings, &clock, RiskWindow::NinetyDays).await,
        performance_history(&cached, &prices, &settings, &clock, RiskWindow::NinetyDays).await,
    );
    same(
        return_attribution(&raw, &prices, &clock, RiskWindow::NinetyDays).await,
        return_attribution(&cached, &prices, &clock, RiskWindow::NinetyDays).await,
    );
    same(
        allocation_backtest(&raw, &prices, &target, BacktestWindow::Days90, &clock).await,
        allocation_backtest(&cached, &prices, &target, BacktestWindow::Days90, &clock).await,
    );
    same(
        cost_basis_history(&raw, "BTC").await,
        cost_basis_history(&cached, "BTC").await,
    );
    same(
        asset_correlations(&raw, &prices, &settings, &clock, RiskWindow::NinetyDays, 5).await,
        asset_correlations(
            &cached,
            &prices,
            &settings,
            &clock,
            RiskWindow::NinetyDays,
            5,
        )
        .await,
    );
    same(
        stress_test(&raw, &prices, &settings, &categories, &clock).await,
        stress_test(&cached, &prices, &settings, &categories, &clock).await,
    );

    assert_eq!(cached.inner().loads(), 1);
    assert_eq!(cached.stats().misses, 1);
}

#[tokio::test]
async fn llm_stores_pass_through_the_cache() {
    let store = CachedLedgerStore::new(InMemoryLlmStore::default());
    let created_at = Utc
        .with_ymd_and_hms(2026, 6, 1, 8, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("nilai kosong"));
    let answer = CachedAnswer {
        key: [7; 32],
        intent: "portfolio_summary".to_string(),
        params: serde_json::json!({}),
        data_version: [1; 32],
        model: "fake-model".to_string(),
        answer: serde_json::json!({ "markdown": "Jawaban." }),
        created_at,
    };
    let call = LlmCall {
        id: uuid::Uuid::from_u128(5),
        created_at,
        provider: "fake".to_string(),
        model: "fake-model".to_string(),
        operation: LlmOperation::Chat,
        effort: None,
        cache_hit: false,
        input_tokens: Some(10),
        output_tokens: Some(4),
        cache_read_tokens: None,
        cache_write_tokens: None,
        latency_ms: Some(120),
        status: LlmCallStatus::Ok,
    };

    store.put_cached(&answer).await.unwrap();
    store.insert_call(&call).await.unwrap();

    assert_eq!(
        store.get_cached(&answer.key).await.unwrap(),
        Some(answer.clone())
    );
    assert_eq!(store.inner().calls().unwrap(), vec![call]);
    assert_eq!(
        store.telemetry(created_at).await.unwrap(),
        store.inner().telemetry(created_at).await.unwrap()
    );
    assert_eq!(clear_llm_cache(&store).await.unwrap(), 1);
    assert!(store.inner().cached().unwrap().is_empty());
}
