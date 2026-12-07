use chrono::{DateTime, Duration, TimeZone, Utc};
use ledger_app::{
    event_detail, health, ledger_summary, list_events, record_event, AppError, EventDraft,
    EventFilter, EventPage, InMemoryLedgerStore, LedgerStore, OsSaltSource, PageRequest, PageSize,
    PositionView, SystemClock,
};
use ledger_core::{EventType, Position};
use rust_decimal::Decimal;

const SEEDED_EVENT_COUNT: u64 = 242;
const REVERSED_SEQ: u64 = 4;
const REVERSAL_SEQ: u64 = 242;

fn day(offset_days: i64) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("tanggal dasar tidak sah"))
        + Duration::days(offset_days)
}

fn cash_draft(
    event_type: EventType,
    amount_usd: i64,
    note: Option<&str>,
    day_offset: i64,
) -> EventDraft {
    EventDraft {
        event_type,
        asset: None,
        quantity: None,
        price_usd: None,
        amount_usd: Decimal::from(amount_usd),
        fee_usd: Decimal::ZERO,
        note: note.map(str::to_string),
        reverses_seq: None,
        occurred_at: day(day_offset),
        source: "manual".to_string(),
        to_asset: None,
        to_quantity: None,
    }
}

fn trade_draft(
    event_type: EventType,
    asset: &str,
    quantity: i64,
    price_usd: i64,
    fee_usd: i64,
    day_offset: i64,
) -> EventDraft {
    EventDraft {
        asset: Some(asset.to_string()),
        quantity: Some(Decimal::from(quantity)),
        price_usd: Some(Decimal::from(price_usd)),
        fee_usd: Decimal::from(fee_usd),
        ..cash_draft(event_type, quantity * price_usd, None, day_offset)
    }
}

fn seed_drafts() -> Vec<EventDraft> {
    let mut drafts = vec![cash_draft(
        EventType::Deposit,
        1_000_000,
        Some("setoran awal"),
        1,
    )];
    for seq in 2..=241 {
        drafts.push(match seq % 4 {
            0 => trade_draft(EventType::Buy, "BTC", 1, 10, 0, seq),
            1 => trade_draft(EventType::Buy, "ETH", 1, 10, 0, seq),
            2 => cash_draft(EventType::Profit, 5, Some("Bunga Staking"), seq),
            _ => cash_draft(EventType::Loss, 1, Some("biaya gas"), seq),
        });
    }
    let mut reversal = cash_draft(EventType::Reversal, 0, Some("salah input"), 242);
    reversal.reverses_seq = Some(REVERSED_SEQ);
    drafts.push(reversal);
    drafts
}

async fn store_with(drafts: Vec<EventDraft>) -> InMemoryLedgerStore {
    let store = InMemoryLedgerStore::default();
    for draft in drafts {
        record_event(&store, &SystemClock, &OsSaltSource, draft)
            .await
            .unwrap_or_else(|error| panic!("seed ditolak: {error}"));
    }
    store
}

fn page_request(page: u32, rows: u32) -> PageRequest {
    PageRequest {
        page,
        size: PageSize::try_from(rows)
            .unwrap_or_else(|error| panic!("ukuran halaman tidak sah: {error}")),
    }
}

async fn query(
    store: &InMemoryLedgerStore,
    filter: EventFilter,
    page: u32,
    rows: u32,
) -> EventPage {
    list_events(store, &filter, page_request(page, rows))
        .await
        .unwrap_or_else(|error| panic!("query gagal: {error}"))
}

fn seqs(page: &EventPage) -> Vec<u64> {
    page.items
        .iter()
        .map(|item| item.stored_event.event.seq)
        .collect()
}

#[tokio::test]
async fn summary_reports_balances_sorted_positions_and_head() {
    let store = store_with(vec![
        cash_draft(EventType::Deposit, 1000, None, 1),
        trade_draft(EventType::Buy, "XYZ", 3, 10, 0, 2),
        trade_draft(EventType::Buy, "ABC", 2, 150, 1, 3),
        trade_draft(EventType::Buy, "XYZ", 1, 14, 0, 4),
        trade_draft(EventType::Sell, "ABC", 1, 200, 2, 5),
        trade_draft(EventType::Buy, "DEF", 3, 10, 0, 6),
        trade_draft(EventType::Sell, "DEF", 3, 12, 0, 7),
    ])
    .await;

    let summary = ledger_summary(&store).await.unwrap();

    assert_eq!(summary.cash, Decimal::from(859));
    assert_eq!(summary.capital, Decimal::from(1000));
    assert_eq!(summary.realized_pnl, Decimal::from(53));
    assert_eq!(
        summary.positions,
        vec![
            PositionView {
                asset: "ABC".to_string(),
                quantity: Decimal::from(1),
                cost: Decimal::from(150),
                average_cost: Some(Decimal::from(150)),
            },
            PositionView {
                asset: "XYZ".to_string(),
                quantity: Decimal::from(4),
                cost: Decimal::from(44),
                average_cost: Some(Decimal::from(11)),
            },
        ]
    );
    assert_eq!(summary.event_count, 7);
    let head_event = store.load_all().await.unwrap().pop().unwrap();
    assert_eq!(summary.head, Some((7, head_event.chain_hash)));
}

#[tokio::test]
async fn summary_of_empty_ledger_has_no_head() {
    let summary = ledger_summary(&InMemoryLedgerStore::default())
        .await
        .unwrap();

    assert_eq!(summary.cash, Decimal::ZERO);
    assert_eq!(summary.capital, Decimal::ZERO);
    assert_eq!(summary.realized_pnl, Decimal::ZERO);
    assert!(summary.positions.is_empty());
    assert_eq!(summary.event_count, 0);
    assert_eq!(summary.head, None);
}

#[test]
fn average_cost_is_none_for_zero_quantity() {
    let empty = PositionView::from_position("ABC", &Position::default());
    assert_eq!(empty.average_cost, None);

    let held = PositionView::from_position(
        "ABC",
        &Position {
            quantity: Decimal::from(3),
            cost: Decimal::from(10),
        },
    );
    assert_eq!(
        held.average_cost,
        Some(Decimal::from(10) / Decimal::from(3))
    );
}

#[tokio::test]
async fn pagination_walks_every_event_newest_first() {
    let store = store_with(seed_drafts()).await;

    for rows in [10_u32, 25, 50, 100] {
        let page_count = SEEDED_EVENT_COUNT.div_ceil(u64::from(rows));
        let mut walked = Vec::new();
        for page in 1..=page_count {
            let result = query(
                &store,
                EventFilter::default(),
                u32::try_from(page).unwrap(),
                rows,
            )
            .await;
            assert_eq!(result.total, SEEDED_EVENT_COUNT);
            let expected_len = if page == page_count {
                SEEDED_EVENT_COUNT - (page_count - 1) * u64::from(rows)
            } else {
                u64::from(rows)
            };
            assert_eq!(
                result.items.len() as u64,
                expected_len,
                "rows {rows} page {page}"
            );
            walked.extend(seqs(&result));
        }
        assert_eq!(walked, (1..=SEEDED_EVENT_COUNT).rev().collect::<Vec<u64>>());

        let past_end = query(
            &store,
            EventFilter::default(),
            u32::try_from(page_count + 1).unwrap(),
            rows,
        )
        .await;
        assert!(past_end.items.is_empty());
        assert_eq!(past_end.total, SEEDED_EVENT_COUNT);
    }
}

#[tokio::test]
async fn filters_match_each_field() {
    let store = store_with(seed_drafts()).await;

    let profit_or_loss = query(
        &store,
        EventFilter {
            event_types: vec![EventType::Profit, EventType::Loss],
            ..EventFilter::default()
        },
        1,
        10,
    )
    .await;
    assert_eq!(profit_or_loss.total, 120);
    assert_eq!(seqs(&profit_or_loss)[..3], [239, 238, 235]);

    let deposits = query(
        &store,
        EventFilter {
            event_types: vec![EventType::Deposit],
            ..EventFilter::default()
        },
        1,
        10,
    )
    .await;
    assert_eq!(seqs(&deposits), vec![1]);
    assert_eq!(deposits.total, 1);

    let btc = query(
        &store,
        EventFilter {
            asset: Some("btc".to_string()),
            ..EventFilter::default()
        },
        1,
        10,
    )
    .await;
    assert_eq!(btc.total, 60);
    assert_eq!(seqs(&btc)[..2], [240, 236]);

    let partial_asset = query(
        &store,
        EventFilter {
            asset: Some("BT".to_string()),
            ..EventFilter::default()
        },
        1,
        10,
    )
    .await;
    assert_eq!(partial_asset.total, 0);
    assert!(partial_asset.items.is_empty());

    let date_range = query(
        &store,
        EventFilter {
            occurred_from: Some(day(10)),
            occurred_to: Some(day(19)),
            ..EventFilter::default()
        },
        1,
        25,
    )
    .await;
    assert_eq!(date_range.total, 10);
    assert_eq!(seqs(&date_range), (10..=19).rev().collect::<Vec<u64>>());

    let staking = query(
        &store,
        EventFilter {
            note_contains: Some("STAKING".to_string()),
            ..EventFilter::default()
        },
        1,
        10,
    )
    .await;
    assert_eq!(staking.total, 60);

    let gas = query(
        &store,
        EventFilter {
            note_contains: Some("Gas".to_string()),
            ..EventFilter::default()
        },
        1,
        10,
    )
    .await;
    assert_eq!(gas.total, 60);
}

#[tokio::test]
async fn filters_combine_with_and() {
    let store = store_with(seed_drafts()).await;

    let late_eth_buys = query(
        &store,
        EventFilter {
            event_types: vec![EventType::Buy],
            asset: Some("eth".to_string()),
            occurred_from: Some(day(100)),
            ..EventFilter::default()
        },
        1,
        50,
    )
    .await;
    assert_eq!(late_eth_buys.total, 36);
    assert_eq!(seqs(&late_eth_buys).first(), Some(&241));
    assert_eq!(seqs(&late_eth_buys).last(), Some(&101));

    let early_staking = query(
        &store,
        EventFilter {
            note_contains: Some("staking".to_string()),
            occurred_to: Some(day(50)),
            ..EventFilter::default()
        },
        1,
        10,
    )
    .await;
    assert_eq!(early_staking.total, 13);
    assert_eq!(seqs(&early_staking)[..2], [50, 46]);

    let no_sells = query(
        &store,
        EventFilter {
            event_types: vec![EventType::Sell],
            asset: Some("btc".to_string()),
            ..EventFilter::default()
        },
        1,
        10,
    )
    .await;
    assert_eq!(no_sells.total, 0);
}

#[tokio::test]
async fn reversed_event_points_to_its_reversal() {
    let store = store_with(seed_drafts()).await;

    let reversed = event_detail(&store, REVERSED_SEQ).await.unwrap();
    assert_eq!(reversed.reversed_by, Some(REVERSAL_SEQ));
    let untouched = event_detail(&store, REVERSED_SEQ + 1).await.unwrap();
    assert_eq!(untouched.reversed_by, None);
    let reversal = event_detail(&store, REVERSAL_SEQ).await.unwrap();
    assert_eq!(reversal.stored_event.event.reverses_seq, Some(REVERSED_SEQ));
    assert_eq!(reversal.reversed_by, None);

    let btc = query(
        &store,
        EventFilter {
            asset: Some("BTC".to_string()),
            ..EventFilter::default()
        },
        1,
        100,
    )
    .await;
    let reversed_by: Vec<(u64, Option<u64>)> = btc
        .items
        .iter()
        .filter(|item| item.reversed_by.is_some())
        .map(|item| (item.stored_event.event.seq, item.reversed_by))
        .collect();
    assert_eq!(reversed_by, vec![(REVERSED_SEQ, Some(REVERSAL_SEQ))]);
}

#[tokio::test]
async fn invalid_page_and_size_are_rejected() {
    let store = store_with(seed_drafts()).await;

    let page_zero = list_events(&store, &EventFilter::default(), page_request(0, 10)).await;
    assert!(matches!(page_zero, Err(AppError::InvalidQuery(_))));

    for rows in [0_u32, 1, 20, 101, 1000] {
        assert!(matches!(
            PageSize::try_from(rows),
            Err(AppError::InvalidQuery(_))
        ));
    }
    for rows in [10_u32, 25, 50, 100] {
        assert_eq!(PageSize::try_from(rows).unwrap().rows(), rows);
    }
}

#[tokio::test]
async fn missing_event_is_not_found_and_health_is_ok() {
    let store = store_with(seed_drafts()).await;

    for missing_seq in [0, SEEDED_EVENT_COUNT + 1, u64::MAX] {
        assert!(matches!(
            event_detail(&store, missing_seq).await,
            Err(AppError::NotFound { seq }) if seq == missing_seq
        ));
    }
    health(&store).await.unwrap();
}

#[tokio::test]
async fn oversized_text_filters_are_rejected() {
    let store = store_with(seed_drafts()).await;
    let oversized = "x".repeat(10 * 1024);
    let at_limit = "x".repeat(256);

    for text_filter in [
        EventFilter {
            asset: Some(oversized.clone()),
            ..EventFilter::default()
        },
        EventFilter {
            note_contains: Some(oversized.clone()),
            ..EventFilter::default()
        },
        EventFilter {
            note_contains: Some("é".repeat(129)),
            ..EventFilter::default()
        },
    ] {
        let result = list_events(&store, &text_filter, page_request(1, 10)).await;
        assert!(
            matches!(result, Err(AppError::InvalidQuery(_))),
            "{result:?}"
        );
    }

    let accepted = EventFilter {
        asset: Some(at_limit.clone()),
        note_contains: Some(at_limit),
        ..EventFilter::default()
    };
    assert_eq!(query(&store, accepted, 1, 10).await.total, 0);
}

#[tokio::test]
async fn asset_filter_matches_swap_incoming_to_asset_case_insensitively() {
    let swap = EventDraft {
        event_type: EventType::Swap,
        asset: Some("ETH".to_string()),
        quantity: Some(Decimal::ONE),
        price_usd: None,
        amount_usd: Decimal::from(100),
        fee_usd: Decimal::ONE,
        note: Some("tukar ke sol".to_string()),
        reverses_seq: None,
        occurred_at: day(3),
        source: "manual".to_string(),
        to_asset: Some("SOL".to_string()),
        to_quantity: Some(Decimal::from(2)),
    };
    let store = store_with(vec![
        cash_draft(EventType::Deposit, 1000, None, 1),
        trade_draft(EventType::Buy, "ETH", 1, 100, 0, 2),
        swap,
    ])
    .await;

    let by_to_asset = query(
        &store,
        EventFilter {
            asset: Some("sol".to_string()),
            ..EventFilter::default()
        },
        1,
        10,
    )
    .await;
    assert_eq!(by_to_asset.total, 1);
    assert_eq!(seqs(&by_to_asset), vec![3]);

    let by_from_asset = query(
        &store,
        EventFilter {
            asset: Some("eth".to_string()),
            ..EventFilter::default()
        },
        1,
        10,
    )
    .await;
    assert_eq!(by_from_asset.total, 2);
    assert_eq!(seqs(&by_from_asset), vec![3, 2]);
}
