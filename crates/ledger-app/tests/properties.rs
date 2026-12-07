use std::collections::BTreeSet;
use std::future::Future;
use std::sync::Mutex;

use chrono::{DateTime, Duration, TimeZone, Utc};
use ledger_app::{
    ledger_summary, list_events, preview_event, record_event, verify_history, AppError, EventDraft,
    EventFilter, InMemoryLedgerStore, LedgerStore, LedgerSummary, OsSaltSource, PageRequest,
    PageSize, StoredEvent, SystemClock,
};
use ledger_core::EventType;
use proptest::prelude::*;
use rust_decimal::Decimal;

const ASSETS: [&str; 3] = ["BTC", "eth", "Sol"];
const NOTES: [Option<&str>; 3] = [None, Some("Bunga Staking"), Some("biaya gas")];
const EVENT_TYPES: [EventType; 11] = [
    EventType::Buy,
    EventType::Sell,
    EventType::Deposit,
    EventType::Withdraw,
    EventType::Loss,
    EventType::Profit,
    EventType::Reversal,
    EventType::FiatBuy,
    EventType::FiatSell,
    EventType::Airdrop,
    EventType::CoinLoss,
];
const PAGE_SIZES: [PageSize; 4] = [
    PageSize::Ten,
    PageSize::TwentyFive,
    PageSize::Fifty,
    PageSize::OneHundred,
];
const STORED_FIELD_COUNT: usize = 16;

#[derive(Debug, Clone)]
struct DraftInput {
    event_type: EventType,
    amount_cents: i64,
    asset_index: usize,
    quantity_thousandths: i64,
    price_cents: i64,
    fee_cents: i64,
    note_index: usize,
    day_offset: i64,
    reverse_pick: usize,
}

fn draft_input_strategy() -> impl Strategy<Value = DraftInput> {
    let weighted_types = prop_oneof![
        4 => Just(EventType::Deposit),
        3 => Just(EventType::Buy),
        2 => Just(EventType::Sell),
        1 => prop::sample::select(EVENT_TYPES.to_vec()),
    ];
    (
        weighted_types,
        1i64..100_000,
        0..ASSETS.len(),
        1i64..5_000,
        1i64..100_000,
        0i64..500,
        0..NOTES.len(),
        0i64..60,
        any::<usize>(),
    )
        .prop_map(
            |(
                event_type,
                amount_cents,
                asset_index,
                quantity_thousandths,
                price_cents,
                fee_cents,
                note_index,
                day_offset,
                reverse_pick,
            )| DraftInput {
                event_type,
                amount_cents,
                asset_index,
                quantity_thousandths,
                price_cents,
                fee_cents,
                note_index,
                day_offset,
                reverse_pick,
            },
        )
}

fn day(offset_days: i64) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 3, 1, 0, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("tanggal dasar tidak sah"))
        + Duration::days(offset_days)
}

fn to_draft(input: &DraftInput, stored_count: usize) -> EventDraft {
    let event_type = input.event_type;
    let note = NOTES[input.note_index]
        .or(event_type.requires_note().then_some("catatan uji"))
        .map(str::to_string);
    let mut draft = EventDraft {
        event_type,
        asset: None,
        quantity: None,
        price_usd: None,
        amount_usd: Decimal::new(input.amount_cents, 2),
        fee_usd: Decimal::ZERO,
        note,
        reverses_seq: None,
        occurred_at: day(input.day_offset),
        source: "uji".to_string(),
        to_asset: None,
        to_quantity: None,
    };
    if event_type == EventType::Reversal {
        draft.amount_usd = Decimal::ZERO;
        draft.reverses_seq = Some((input.reverse_pick % stored_count.max(1)) as u64 + 1);
    } else if event_type.changes_position() {
        let quantity = Decimal::new(input.quantity_thousandths, 3);
        let price_usd = Decimal::new(input.price_cents, 2);
        draft.asset = Some(ASSETS[input.asset_index].to_string());
        draft.quantity = Some(quantity);
        draft.price_usd = Some(price_usd);
        draft.amount_usd = quantity * price_usd;
        if !matches!(event_type, EventType::Airdrop | EventType::CoinLoss) {
            draft.fee_usd = Decimal::new(input.fee_cents, 2);
        }
    }
    draft
}

fn block_on<T>(future: impl Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap_or_else(|error| panic!("runtime gagal dibuat: {error}"))
        .block_on(future)
}

async fn store_from(inputs: &[DraftInput]) -> (InMemoryLedgerStore, Vec<StoredEvent>) {
    let store = InMemoryLedgerStore::default();
    let mut stored_events = Vec::new();
    for input in inputs {
        let draft = to_draft(input, stored_events.len());
        if let Ok(stored_event) = record_event(&store, &SystemClock, &OsSaltSource, draft).await {
            stored_events.push(stored_event);
        }
    }
    (store, stored_events)
}

#[derive(Default)]
struct TamperableStore {
    stored_events: Mutex<Vec<StoredEvent>>,
}

impl TamperableStore {
    fn snapshot(&self) -> Vec<StoredEvent> {
        self.stored_events
            .lock()
            .unwrap_or_else(|error| panic!("kunci store rusak: {error}"))
            .clone()
    }
}

impl LedgerStore for TamperableStore {
    async fn load_all(&self) -> Result<Vec<StoredEvent>, AppError> {
        Ok(self.snapshot())
    }

    async fn append_with<F>(&self, build_next: F) -> Result<StoredEvent, AppError>
    where
        F: FnOnce(&[StoredEvent]) -> Result<StoredEvent, AppError> + Send,
    {
        let mut stored_events = self
            .stored_events
            .lock()
            .map_err(|error| AppError::Store(error.to_string()))?;
        let next_event = build_next(&stored_events)?;
        stored_events.push(next_event.clone());
        Ok(next_event)
    }
}

fn mutate_stored_field(stored_event: &mut StoredEvent, field_index: usize) {
    let event = &mut stored_event.event;
    let one_microsecond = Duration::microseconds(1);
    let smallest_step = Decimal::new(1, 8);
    match field_index {
        0 => event.seq += 1,
        1 => {
            event.event_type = if event.event_type == EventType::Deposit {
                EventType::Profit
            } else {
                EventType::Deposit
            }
        }
        2 => event.asset = Some(format!("{}X", event.asset.clone().unwrap_or_default())),
        3 => event.quantity = Some(event.quantity.unwrap_or_default() + smallest_step),
        4 => event.price_usd = Some(event.price_usd.unwrap_or_default() + smallest_step),
        5 => event.amount_usd += smallest_step,
        6 => event.fee_usd += smallest_step,
        7 => event.note = Some(format!("{}x", event.note.clone().unwrap_or_default())),
        8 => event.reverses_seq = Some(event.reverses_seq.unwrap_or_default() + 1),
        9 => event.event_id = Some(uuid_after(event.event_id)),
        10 => event.occurred_at = event.occurred_at.map(|at| at + one_microsecond),
        11 => event.recorded_at = event.recorded_at.map(|at| at + one_microsecond),
        12 => event.source = Some(format!("{}x", event.source.clone().unwrap_or_default())),
        13 => stored_event.salt[0] ^= 1,
        14 => stored_event.leaf_hash[0] ^= 1,
        _ => stored_event.chain_hash[0] ^= 1,
    }
}

fn uuid_after(event_id: Option<uuid::Uuid>) -> uuid::Uuid {
    uuid::Uuid::from_u128(event_id.map_or(0, |id| id.as_u128()).wrapping_add(1))
}

async fn walk_all_pages(
    store: &InMemoryLedgerStore,
    filter: &EventFilter,
    size: PageSize,
) -> (Vec<u64>, u64) {
    let mut walked = Vec::new();
    let mut total = 0;
    for page in 1u32.. {
        let result = list_events(store, filter, PageRequest { page, size })
            .await
            .unwrap_or_else(|error| panic!("query gagal: {error}"));
        total = result.total;
        assert!(result.items.len() <= size.rows() as usize, "{size:?}");
        if result.items.is_empty() {
            break;
        }
        walked.extend(result.items.iter().map(|item| item.stored_event.event.seq));
    }
    (walked, total)
}

fn filter_strategy() -> impl Strategy<Value = EventFilter> {
    (
        prop::collection::vec(prop::sample::select(EVENT_TYPES.to_vec()), 0..3),
        prop::option::of(prop::sample::select(vec!["btc", "ETH", "sol", "XYZ"])),
        prop::option::of(0i64..60),
        prop::option::of(0i64..60),
        prop::option::of(prop::sample::select(vec![
            "staking",
            "GAS",
            "uji",
            "tidak ada",
        ])),
    )
        .prop_map(
            |(event_types, asset, from_day, to_day, note_contains)| EventFilter {
                event_types,
                asset: asset.map(str::to_string),
                occurred_from: from_day.map(day),
                occurred_to: to_day.map(day),
                note_contains: note_contains.map(str::to_string),
            },
        )
}

fn without_one_constraint(filter: &EventFilter, constraint: usize) -> EventFilter {
    let mut looser = filter.clone();
    match constraint {
        0 => looser.event_types.clear(),
        1 => looser.asset = None,
        2 => looser.occurred_from = None,
        3 => looser.occurred_to = None,
        _ => looser.note_contains = None,
    }
    looser
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn verify_history_returns_the_last_stored_event(
        inputs in prop::collection::vec(draft_input_strategy(), 0..30)
    ) {
        block_on(async {
            let (store, stored_events) = store_from(&inputs).await;
            let verified = verify_history(&store)
                .await
                .unwrap_or_else(|error| panic!("verifikasi gagal: {error}"));
            let expected = stored_events
                .last()
                .map(|head| (head.event.seq, head.chain_hash));
            assert_eq!(verified, expected);
            assert_eq!(
                store.load_all().await.unwrap_or_else(|error| panic!("{error}")),
                stored_events
            );
        });
    }

    #[test]
    fn mutating_any_stored_field_breaks_verification_and_appends(
        inputs in prop::collection::vec(draft_input_strategy(), 1..30),
        event_pick in any::<prop::sample::Index>(),
        field_index in 0..STORED_FIELD_COUNT,
    ) {
        block_on(async {
            let (_, mut stored_events) = store_from(&inputs).await;
            if stored_events.is_empty() {
                return;
            }
            let target_index = event_pick.index(stored_events.len());
            mutate_stored_field(&mut stored_events[target_index], field_index);
            let store = TamperableStore {
                stored_events: Mutex::new(stored_events),
            };
            let tampered_snapshot = store.snapshot();

            let verified = verify_history(&store).await;
            assert!(
                matches!(verified, Err(AppError::Tampered { .. })),
                "field {field_index} event {target_index}: {verified:?}"
            );

            let deposit = EventDraft {
                event_type: EventType::Deposit,
                asset: None,
                quantity: None,
                price_usd: None,
                amount_usd: Decimal::ONE,
                fee_usd: Decimal::ZERO,
                note: None,
                reverses_seq: None,
                occurred_at: day(0),
                source: "uji".to_string(),
                to_asset: None,
                to_quantity: None,
            };
            let appended = record_event(&store, &SystemClock, &OsSaltSource, deposit).await;
            assert!(
                matches!(appended, Err(AppError::Tampered { .. })),
                "field {field_index} event {target_index}: {appended:?}"
            );
            assert_eq!(store.snapshot(), tampered_snapshot);
        });
    }

    #[test]
    fn paging_covers_every_event_exactly_once_for_every_page_size(
        inputs in prop::collection::vec(draft_input_strategy(), 0..30),
        filter in filter_strategy(),
    ) {
        block_on(async {
            let (store, stored_events) = store_from(&inputs).await;
            let all_seqs: Vec<u64> = stored_events.iter().map(|stored| stored.event.seq).rev().collect();

            for size in PAGE_SIZES {
                let (walked, total) = walk_all_pages(&store, &EventFilter::default(), size).await;
                assert_eq!(&walked, &all_seqs, "{size:?}");
                assert_eq!(total, all_seqs.len() as u64);

                let (filtered, filtered_total) = walk_all_pages(&store, &filter, size).await;
                assert_eq!(filtered_total, filtered.len() as u64, "{size:?}");
                let unique: BTreeSet<u64> = filtered.iter().copied().collect();
                assert_eq!(unique.len(), filtered.len(), "{size:?}");
                assert!(filtered.windows(2).all(|pair| pair[0] > pair[1]), "{filtered:?}");
            }
        });
    }

    #[test]
    fn filters_return_subsets_of_looser_filters(
        inputs in prop::collection::vec(draft_input_strategy(), 0..30),
        filter in filter_strategy(),
        constraint in 0usize..5,
    ) {
        block_on(async {
            let (store, _) = store_from(&inputs).await;
            let size = PageSize::OneHundred;
            let (all, _) = walk_all_pages(&store, &EventFilter::default(), size).await;
            let (strict, _) = walk_all_pages(&store, &filter, size).await;
            let looser_filter = without_one_constraint(&filter, constraint);
            let (looser, _) = walk_all_pages(&store, &looser_filter, size).await;

            let all: BTreeSet<u64> = all.into_iter().collect();
            let strict: BTreeSet<u64> = strict.into_iter().collect();
            let looser: BTreeSet<u64> = looser.into_iter().collect();
            assert!(strict.is_subset(&looser), "{filter:?} vs {looser_filter:?}");
            assert!(looser.is_subset(&all));
        });
    }

    #[test]
    fn preview_agrees_with_record_and_never_touches_the_store(
        inputs in prop::collection::vec(draft_input_strategy(), 1..=20)
    ) {
        block_on(async {
            let store = InMemoryLedgerStore::default();
            for input in &inputs {
                let stored_before = store.load_all().await.unwrap_or_else(|error| panic!("{error}"));
                let summary_before = ledger_summary(&store).await.unwrap_or_else(|error| panic!("{error}"));
                let draft = to_draft(input, stored_before.len());

                let previewed = preview_event(&store, &SystemClock, draft.clone()).await;
                assert_eq!(
                    store.load_all().await.unwrap_or_else(|error| panic!("{error}")),
                    stored_before
                );
                let recorded = record_event(&store, &SystemClock, &OsSaltSource, draft).await;

                match (previewed, recorded) {
                    (Ok(preview), Ok(stored)) => {
                        let summary_after = ledger_summary(&store).await.unwrap_or_else(|error| panic!("{error}"));
                        assert_eq!(summary_after.head, Some((stored.event.seq, stored.chain_hash)));
                        assert_eq!(preview.before, summary_before);
                        assert_eq!(preview.after, LedgerSummary { head: None, ..summary_after });
                    }
                    (Err(AppError::Rejected(previewed)), Err(AppError::Rejected(recorded))) => {
                        assert_eq!(previewed, recorded);
                        assert_eq!(
                            store.load_all().await.unwrap_or_else(|error| panic!("{error}")),
                            stored_before
                        );
                    }
                    (previewed, recorded) => panic!("preview {previewed:?} vs record {recorded:?}"),
                }
            }
        });
    }
}
