use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::atomic::{AtomicU8, Ordering};

use chrono::{DateTime, Duration, TimeZone, Utc};
use ledger_app::{
    approve_proposal_batch, count_open_reconciliation_findings, draft_proposals_from_findings,
    finding_fingerprint, preview_proposal_batch, reconciliation_diff, reconciliation_diff_json,
    record_event, reject_proposal_batch, resolve_reconciliation_finding,
    unresolve_reconciliation_finding, validate_fingerprint, AccountScope, AppError, Clock,
    EventDraft, ExchangeFill, ExchangeFillStore, ExchangeId, ExchangeSyncCursor, FillKind,
    FindingKind, HourlyClose, InMemoryLedgerStore, InMemoryPriceStore, InMemoryReconciliationStore,
    IngestChannel, LedgerStore, PriceStore, ProposalSource, ProposalWarningCode,
    ReconciliationQuery, ResolutionStatus, SaltSource, SyncStream, TradeSide,
    WalletBalanceSnapshot, MAX_RECONCILE_LIMIT,
};
use ledger_core::{EventType, CASH_ASSET};
use ledger_hash::Hash;
use rust_decimal::Decimal;
use serde_json::json;
use uuid::Uuid;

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

fn decimal(text: &str) -> Decimal {
    Decimal::from_str(text).unwrap_or_else(|error| panic!("{error}"))
}

fn utc(year: i32, month: u32, day: u32, hour: u32, minute: u32, second: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(year, month, day, hour, minute, second)
        .single()
        .unwrap_or_else(|| panic!("tanggal tidak sah"))
}

struct Fixture {
    ledger: InMemoryLedgerStore,
    fills: InMemoryReconciliationStore,
    prices: InMemoryPriceStore,
    clock: FixedClock,
    salts: CounterSalt,
}

impl Fixture {
    fn new(now: DateTime<Utc>) -> Self {
        Self {
            ledger: InMemoryLedgerStore::default(),
            fills: InMemoryReconciliationStore::default(),
            prices: InMemoryPriceStore::default(),
            clock: FixedClock(now),
            salts: CounterSalt::default(),
        }
    }

    async fn record(&self, draft: EventDraft) -> u64 {
        record_event(&self.ledger, &self.clock, &self.salts, draft)
            .await
            .unwrap_or_else(|error| panic!("{error:?}"))
            .event
            .seq
    }

    async fn deposit(&self, amount: &str, occurred_at: DateTime<Utc>) -> u64 {
        self.record(EventDraft {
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
        })
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn trade(
        &self,
        event_type: EventType,
        asset: &str,
        qty: &str,
        price: &str,
        amount: &str,
        fee: &str,
        occurred_at: DateTime<Utc>,
    ) -> u64 {
        self.record(EventDraft {
            event_type,
            asset: Some(asset.to_string()),
            quantity: Some(decimal(qty)),
            price_usd: Some(decimal(price)),
            amount_usd: decimal(amount),
            fee_usd: decimal(fee),
            note: None,
            reverses_seq: None,
            occurred_at,
            source: "manual".to_string(),
            to_asset: None,
            to_quantity: None,
        })
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn swap(
        &self,
        asset: &str,
        qty: &str,
        to_asset: &str,
        to_qty: &str,
        amount: &str,
        fee: &str,
        occurred_at: DateTime<Utc>,
    ) -> u64 {
        self.record(EventDraft {
            event_type: EventType::Swap,
            asset: Some(asset.to_string()),
            quantity: Some(decimal(qty)),
            price_usd: None,
            amount_usd: decimal(amount),
            fee_usd: decimal(fee),
            note: None,
            reverses_seq: None,
            occurred_at,
            source: "manual".to_string(),
            to_asset: Some(to_asset.to_string()),
            to_quantity: Some(decimal(to_qty)),
        })
        .await
    }

    async fn reverse(&self, target_seq: u64, occurred_at: DateTime<Utc>) -> u64 {
        self.record(EventDraft {
            event_type: EventType::Reversal,
            asset: None,
            quantity: None,
            price_usd: None,
            amount_usd: Decimal::ZERO,
            fee_usd: Decimal::ZERO,
            note: Some("batal untuk uji".to_string()),
            reverses_seq: Some(target_seq),
            occurred_at,
            source: "manual".to_string(),
            to_asset: None,
            to_quantity: None,
        })
        .await
    }

    async fn set_price(&self, asset: &str, hour_start: DateTime<Utc>, close: &str) {
        self.prices
            .insert_closes(
                asset,
                "binance",
                &[HourlyClose {
                    hour_start,
                    close: decimal(close),
                }],
            )
            .await
            .unwrap_or_else(|error| panic!("{error:?}"));
    }

    async fn diff(&self, query: &ReconciliationQuery) -> ledger_app::ReconciliationDiff {
        reconciliation_diff(
            &self.ledger,
            &self.fills,
            &self.fills,
            &self.ledger,
            &self.prices,
            query,
        )
        .await
        .unwrap_or_else(|error| panic!("{error:?}"))
    }
}

#[allow(clippy::too_many_arguments)]
fn trade_fill(
    id: &str,
    exchange: ExchangeId,
    order_id: Option<&str>,
    occurred_at: DateTime<Utc>,
    asset: &str,
    side: TradeSide,
    qty: &str,
    price: &str,
    amount: &str,
    fee: &str,
    fee_asset: Option<&str>,
) -> ExchangeFill {
    ExchangeFill {
        id: id.to_string(),
        exchange,
        ingest_channel: IngestChannel::Api,
        account_scope: AccountScope::Unified,
        kind: FillKind::Trade,
        external_order_id: order_id.map(str::to_string),
        external_exec_id: Some(id.to_string()),
        occurred_at,
        asset: asset.to_string(),
        quote_asset: Some("USDT".to_string()),
        side: Some(side),
        quantity: decimal(qty),
        price_usd: Some(decimal(price)),
        amount_usd: Some(decimal(amount)),
        fee: decimal(fee),
        fee_asset: fee_asset.map(str::to_string),
        raw: json!({ "raw_marker": "internal-only" }),
        imported_at: occurred_at,
    }
}

#[allow(clippy::too_many_arguments)]
fn convert_leg(
    id: &str,
    exchange: ExchangeId,
    order_id: Option<&str>,
    occurred_at: DateTime<Utc>,
    asset: &str,
    side: TradeSide,
    qty: &str,
    amount_usd: Option<&str>,
    fee: &str,
    fee_asset: Option<&str>,
) -> ExchangeFill {
    ExchangeFill {
        id: id.to_string(),
        exchange,
        ingest_channel: IngestChannel::Api,
        account_scope: AccountScope::Unified,
        kind: FillKind::Convert,
        external_order_id: order_id.map(str::to_string),
        external_exec_id: None,
        occurred_at,
        asset: asset.to_string(),
        quote_asset: None,
        side: Some(side),
        quantity: decimal(qty),
        price_usd: None,
        amount_usd: amount_usd.map(decimal),
        fee: decimal(fee),
        fee_asset: fee_asset.map(str::to_string),
        raw: json!({ "leg": id }),
        imported_at: occurred_at,
    }
}

#[tokio::test]
async fn multi_fill_aggregation_computes_exact_half_even_vwap_and_csv_micro_window() {
    let base_time = utc(2026, 8, 1, 10, 0, 0);
    let fixture = Fixture::new(utc(2026, 8, 10, 12, 0, 0));

    let fills = vec![
        trade_fill(
            "bybit:exec:even-1",
            ExchangeId::Bybit,
            Some("ord-even"),
            base_time,
            "TOK",
            TradeSide::Buy,
            "1",
            "0.00000002",
            "0.00000002",
            "0",
            None,
        ),
        trade_fill(
            "bybit:exec:even-2",
            ExchangeId::Bybit,
            Some("ord-even"),
            base_time + Duration::seconds(1),
            "TOK",
            TradeSide::Buy,
            "1",
            "0.00000003",
            "0.00000003",
            "0",
            None,
        ),
        trade_fill(
            "bybit:exec:odd-1",
            ExchangeId::Bybit,
            Some("ord-odd"),
            base_time + Duration::minutes(1),
            "TOK",
            TradeSide::Buy,
            "1",
            "0.00000003",
            "0.00000003",
            "0",
            None,
        ),
        trade_fill(
            "bybit:exec:odd-2",
            ExchangeId::Bybit,
            Some("ord-odd"),
            base_time + Duration::minutes(1) + Duration::seconds(1),
            "TOK",
            TradeSide::Buy,
            "1",
            "0.00000004",
            "0.00000004",
            "0",
            None,
        ),
        trade_fill(
            "csv:binance:w1",
            ExchangeId::Binance,
            None,
            base_time + Duration::minutes(5),
            "SOL",
            TradeSide::Buy,
            "1",
            "100",
            "100",
            "0",
            None,
        ),
        trade_fill(
            "csv:binance:w2",
            ExchangeId::Binance,
            None,
            base_time + Duration::minutes(5) + Duration::seconds(5),
            "SOL",
            TradeSide::Buy,
            "3",
            "120",
            "360",
            "0",
            None,
        ),
        trade_fill(
            "csv:binance:w3",
            ExchangeId::Binance,
            None,
            base_time + Duration::minutes(5) + Duration::seconds(6),
            "SOL",
            TradeSide::Buy,
            "2",
            "130",
            "260",
            "0",
            None,
        ),
    ];
    fixture.fills.insert_fills(&fills).await.unwrap();

    let diff = fixture.diff(&ReconciliationQuery::default()).await;
    assert_eq!(diff.coverage.fill_count, 7);
    assert_eq!(diff.coverage.aggregated_order_count, 4);

    let find_ref = |reference: &str| {
        diff.findings
            .iter()
            .find(|finding| finding.exchange_ref.as_deref() == Some(reference))
            .unwrap_or_else(|| panic!("tidak ketemu {reference}"))
    };
    let even = find_ref("bybit:order:ord-even");
    assert_eq!(
        even.exchange_values.as_ref().unwrap().price_usd,
        Some(decimal("0.00000002"))
    );
    let odd = find_ref("bybit:order:ord-odd");
    assert_eq!(
        odd.exchange_values.as_ref().unwrap().price_usd,
        Some(decimal("0.00000004"))
    );
    let merged_csv = find_ref("csv:binance:w1");
    assert_eq!(
        merged_csv.exchange_values.as_ref().unwrap().quantity,
        Some(decimal("4"))
    );
    assert_eq!(
        merged_csv.exchange_values.as_ref().unwrap().price_usd,
        Some(decimal("115"))
    );
    let separate_csv = find_ref("csv:binance:w3");
    assert_eq!(
        separate_csv.exchange_values.as_ref().unwrap().quantity,
        Some(decimal("2"))
    );
}

#[tokio::test]
async fn base_asset_fee_buy_normalization_preserves_accounting_invariant_and_matches_after_approval(
) {
    let t0 = utc(2026, 8, 1, 8, 0, 0);
    let t1 = utc(2026, 8, 1, 10, 0, 0);
    let now = utc(2026, 8, 2, 12, 0, 0);
    let fixture = Fixture::new(now);

    fixture.deposit("50000", t0).await;
    fixture
        .trade(EventType::Buy, "BTC", "1", "50000", "50000", "0", t1)
        .await;
    fixture
        .fills
        .insert_fills(&[trade_fill(
            "bybit:exec:btc-buy",
            ExchangeId::Bybit,
            Some("ord-btc-1"),
            t1,
            "BTC",
            TradeSide::Buy,
            "1",
            "50000",
            "50000",
            "0.001",
            Some("BTC"),
        )])
        .await
        .unwrap();

    let diff = fixture.diff(&ReconciliationQuery::default()).await;
    let delta = diff
        .findings
        .iter()
        .find(|finding| finding.kind == FindingKind::BaseFeeQuantityDelta)
        .expect("harus mendeteksi BaseFeeQuantityDelta");
    assert!(delta.proposable);
    assert_eq!(delta.ledger_seq, Some(2));
    assert_eq!(delta.estimated_impact_usd, Some(decimal("50")));

    let batch = draft_proposals_from_findings(
        &fixture.ledger,
        &fixture.fills,
        &fixture.fills,
        &fixture.ledger,
        &fixture.prices,
        &fixture.clock,
        std::slice::from_ref(&delta.fingerprint),
        Some("normalisasi fee base asset"),
    )
    .await
    .unwrap();
    assert_eq!(batch.proposals.len(), 2);
    assert_eq!(batch.proposals[0].source, ProposalSource::Reconciliation);
    assert_eq!(batch.proposals[0].draft.event_type, EventType::Reversal);
    assert_eq!(batch.proposals[0].draft.reverses_seq, Some(2));
    assert_eq!(
        batch.proposals[0].reconciliation_fingerprint.as_deref(),
        Some(delta.fingerprint.as_str())
    );
    assert_eq!(batch.proposals[1].draft.event_type, EventType::Buy);
    assert_eq!(batch.proposals[1].draft.quantity, Some(decimal("0.999")));
    assert_eq!(batch.proposals[1].draft.amount_usd, decimal("49950"));
    assert_eq!(batch.proposals[1].draft.fee_usd, decimal("50"));

    let preview = preview_proposal_batch(
        &fixture.ledger,
        &fixture.ledger,
        &fixture.clock,
        batch.batch_id,
    )
    .await
    .unwrap();
    assert_eq!(preview.batch_id, batch.batch_id);
    approve_proposal_batch(
        &fixture.ledger,
        &fixture.clock,
        &fixture.salts,
        batch.batch_id,
    )
    .await
    .unwrap();

    let projection = fixture.ledger.projection().await.unwrap();
    let state = &projection.state;
    let total_cost: Decimal = state.positions.values().map(|position| position.cost).sum();
    assert_eq!(state.cash + total_cost, state.capital + state.realized_pnl);
    assert_eq!(state.cash, Decimal::ZERO);
    assert_eq!(state.positions["BTC"].quantity, decimal("0.999"));

    let after = fixture.diff(&ReconciliationQuery::default()).await;
    assert_eq!(after.summary.matched_count, 1);
    assert_eq!(after.summary.mismatch_count, 0);
    assert!(after
        .findings
        .iter()
        .all(|finding| finding.kind != FindingKind::BaseFeeQuantityDelta));
}

#[tokio::test]
async fn third_party_fee_asset_uses_price_store_within_24h_only() {
    let t_trade = utc(2026, 8, 5, 12, 30, 0);
    let t_stale = utc(2026, 8, 8, 12, 30, 0);
    let fixture = Fixture::new(utc(2026, 8, 10, 12, 0, 0));

    fixture
        .set_price("BNB", utc(2026, 8, 5, 10, 0, 0), "300")
        .await;
    fixture
        .fills
        .insert_fills(&[
            trade_fill(
                "csv:binance:bnb-fresh",
                ExchangeId::Binance,
                Some("ord-bnb-1"),
                t_trade,
                "ETH",
                TradeSide::Buy,
                "1",
                "2000",
                "2000",
                "0.01",
                Some("BNB"),
            ),
            trade_fill(
                "csv:binance:bnb-stale",
                ExchangeId::Binance,
                Some("ord-bnb-2"),
                t_stale,
                "ETH",
                TradeSide::Buy,
                "1",
                "2100",
                "2100",
                "0.01",
                Some("BNB"),
            ),
        ])
        .await
        .unwrap();

    let diff = fixture.diff(&ReconciliationQuery::default()).await;
    let fresh = diff
        .findings
        .iter()
        .find(|finding| finding.exchange_ref.as_deref() == Some("binance:order:ord-bnb-1"))
        .unwrap();
    let stale = diff
        .findings
        .iter()
        .find(|finding| finding.exchange_ref.as_deref() == Some("binance:order:ord-bnb-2"))
        .unwrap();
    assert_eq!(
        fresh.exchange_values.as_ref().unwrap().fee_usd,
        Some(decimal("3"))
    );
    assert_eq!(stale.exchange_values.as_ref().unwrap().fee_usd, None);

    let batch = draft_proposals_from_findings(
        &fixture.ledger,
        &fixture.fills,
        &fixture.fills,
        &fixture.ledger,
        &fixture.prices,
        &fixture.clock,
        std::slice::from_ref(&fresh.fingerprint),
        None,
    )
    .await
    .unwrap();
    assert_eq!(batch.proposals[0].draft.fee_usd, decimal("3"));
    assert!(batch.proposals[0]
        .warnings
        .iter()
        .any(|warning| warning.code == ProposalWarningCode::FeeInAsset
            && warning.asset.as_deref() == Some("BNB")));
}

#[tokio::test]
async fn convert_pairs_handle_usdt_trades_and_non_usdt_swaps_with_g8_warning() {
    let t0 = utc(2026, 8, 1, 8, 0, 0);
    let t1 = utc(2026, 8, 2, 10, 0, 0);
    let t2 = utc(2026, 8, 2, 11, 0, 0);
    let t3 = utc(2026, 8, 2, 12, 0, 0);
    let t4 = utc(2026, 8, 2, 13, 0, 0);
    let now = utc(2026, 8, 10, 12, 0, 0);
    let fixture = Fixture::new(now);

    fixture.deposit("5000", t0).await;
    fixture
        .trade(EventType::Buy, "ETH", "2", "2000", "4000", "0", t1)
        .await;
    fixture
        .trade(EventType::Sell, "ETH", "0.5", "2200", "1100", "0", t2)
        .await;
    fixture
        .set_price("ETH", utc(2026, 8, 2, 12, 0, 0), "2200")
        .await;

    fixture
        .fills
        .insert_fills(&[
            convert_leg(
                "bybit:convert:c-buy:out",
                ExchangeId::Bybit,
                None,
                t1,
                "USDT",
                TradeSide::Sell,
                "4000",
                None,
                "0",
                None,
            ),
            convert_leg(
                "bybit:convert:c-buy:in",
                ExchangeId::Bybit,
                None,
                t1 + Duration::seconds(2),
                "ETH",
                TradeSide::Buy,
                "2",
                None,
                "0",
                None,
            ),
            convert_leg(
                "bybit:convert:c-sell:out",
                ExchangeId::Bybit,
                Some("conv-sell"),
                t2,
                "ETH",
                TradeSide::Sell,
                "0.5",
                None,
                "0",
                None,
            ),
            convert_leg(
                "bybit:convert:c-sell:in",
                ExchangeId::Bybit,
                Some("conv-sell"),
                t2,
                "USDT",
                TradeSide::Buy,
                "1100",
                None,
                "0",
                None,
            ),
            convert_leg(
                "bybit:convert:swap-est:out",
                ExchangeId::Bybit,
                Some("conv-swap-est"),
                t3,
                "ETH",
                TradeSide::Sell,
                "1",
                None,
                "0",
                None,
            ),
            convert_leg(
                "bybit:convert:swap-est:in",
                ExchangeId::Bybit,
                Some("conv-swap-est"),
                t3,
                "SOL",
                TradeSide::Buy,
                "10",
                None,
                "0",
                None,
            ),
            convert_leg(
                "bybit:convert:swap-exact:out",
                ExchangeId::Bybit,
                Some("conv-swap-exact"),
                t4,
                "ETH",
                TradeSide::Sell,
                "0.5",
                Some("1150"),
                "0",
                None,
            ),
            convert_leg(
                "bybit:convert:swap-exact:in",
                ExchangeId::Bybit,
                Some("conv-swap-exact"),
                t4,
                "AVAX",
                TradeSide::Buy,
                "25",
                None,
                "0",
                None,
            ),
        ])
        .await
        .unwrap();

    let diff = fixture.diff(&ReconciliationQuery::default()).await;
    assert_eq!(diff.summary.matched_count, 2);

    let est_swap = diff
        .findings
        .iter()
        .find(|finding| finding.exchange_ref.as_deref() == Some("bybit:convert:swap-est:out"))
        .unwrap();
    assert!(est_swap.proposable);
    assert!(est_swap.fair_value_is_estimated);
    assert_eq!(
        est_swap
            .exchange_values
            .as_ref()
            .unwrap()
            .to_asset
            .as_deref(),
        Some("SOL")
    );
    assert_eq!(
        est_swap.exchange_values.as_ref().unwrap().amount_usd,
        Some(decimal("2200"))
    );

    let exact_swap = diff
        .findings
        .iter()
        .find(|finding| finding.exchange_ref.as_deref() == Some("bybit:convert:swap-exact:out"))
        .unwrap();
    assert!(exact_swap.proposable);
    assert!(!exact_swap.fair_value_is_estimated);

    let est_batch = draft_proposals_from_findings(
        &fixture.ledger,
        &fixture.fills,
        &fixture.fills,
        &fixture.ledger,
        &fixture.prices,
        &fixture.clock,
        std::slice::from_ref(&est_swap.fingerprint),
        None,
    )
    .await
    .unwrap();
    assert_eq!(est_batch.proposals.len(), 1);
    assert_eq!(est_batch.proposals[0].draft.event_type, EventType::Swap);
    assert_eq!(est_batch.proposals[0].draft.asset.as_deref(), Some("ETH"));
    assert_eq!(
        est_batch.proposals[0].draft.to_asset.as_deref(),
        Some("SOL")
    );
    assert_eq!(
        est_batch.proposals[0].draft.to_quantity,
        Some(decimal("10"))
    );
    assert_eq!(est_batch.proposals[0].draft.amount_usd, decimal("2200"));
    assert!(est_batch.proposals[0].warnings.iter().any(|warning| {
        warning.code == ProposalWarningCode::FairValueEstimated && warning.text.is_none()
    }));

    let exact_batch = draft_proposals_from_findings(
        &fixture.ledger,
        &fixture.fills,
        &fixture.fills,
        &fixture.ledger,
        &fixture.prices,
        &fixture.clock,
        std::slice::from_ref(&exact_swap.fingerprint),
        None,
    )
    .await
    .unwrap();
    assert!(exact_batch.proposals[0]
        .warnings
        .iter()
        .all(|warning| warning.code != ProposalWarningCode::FairValueEstimated));

    preview_proposal_batch(
        &fixture.ledger,
        &fixture.ledger,
        &fixture.clock,
        est_batch.batch_id,
    )
    .await
    .unwrap();
    approve_proposal_batch(
        &fixture.ledger,
        &fixture.clock,
        &fixture.salts,
        est_batch.batch_id,
    )
    .await
    .unwrap();

    let after = fixture.diff(&ReconciliationQuery::default()).await;
    assert_eq!(after.summary.matched_count, 3);
    assert!(after
        .findings
        .iter()
        .all(|finding| finding.exchange_ref.as_deref() != Some("bybit:convert:swap-est:out")));
}

#[tokio::test]
async fn swap_matching_requires_matching_to_asset() {
    let t0 = utc(2026, 8, 1, 8, 0, 0);
    let t1 = utc(2026, 8, 1, 9, 0, 0);
    let t2 = utc(2026, 8, 2, 10, 0, 0);
    let fixture = Fixture::new(utc(2026, 8, 5, 12, 0, 0));

    fixture.deposit("5000", t0).await;
    fixture
        .trade(EventType::Buy, "ETH", "1", "2000", "2000", "0", t1)
        .await;
    fixture.swap("ETH", "1", "SOL", "10", "2000", "0", t2).await;

    fixture
        .fills
        .insert_fills(&[
            convert_leg(
                "bybit:convert:wrong-target:out",
                ExchangeId::Bybit,
                Some("conv-avax"),
                t2,
                "ETH",
                TradeSide::Sell,
                "1",
                Some("2000"),
                "0",
                None,
            ),
            convert_leg(
                "bybit:convert:wrong-target:in",
                ExchangeId::Bybit,
                Some("conv-avax"),
                t2,
                "AVAX",
                TradeSide::Buy,
                "10",
                None,
                "0",
                None,
            ),
        ])
        .await
        .unwrap();
    fixture
        .fills
        .upsert_sync_cursor(&ExchangeSyncCursor {
            exchange: ExchangeId::Bybit,
            stream: SyncStream::Convert,
            synced_from: t2 - Duration::hours(1),
            synced_to: t2 + Duration::hours(1),
            last_cursor: None,
        })
        .await
        .unwrap();

    let diff = fixture.diff(&ReconciliationQuery::default()).await;
    assert_eq!(diff.summary.matched_count, 0);
    assert_eq!(diff.summary.unmatched_exchange_count, 1);
    assert_eq!(diff.summary.unmatched_ledger_count, 1);
}

#[tokio::test]
async fn pass2_quantity_discrepancy_must_not_be_classified_as_exact_match() {
    let t0 = utc(2026, 8, 1, 8, 0, 0);
    let t1 = utc(2026, 8, 2, 10, 0, 0);
    let fixture = Fixture::new(utc(2026, 8, 5, 12, 0, 0));

    fixture.deposit("5000", t0).await;
    fixture
        .trade(
            EventType::Buy,
            "ETH",
            "1.005",
            "1990.04975124",
            "2000",
            "0",
            t1,
        )
        .await;
    fixture
        .fills
        .insert_fills(&[trade_fill(
            "bybit:exec:qty-gap",
            ExchangeId::Bybit,
            Some("ord-qty-gap"),
            t1,
            "ETH",
            TradeSide::Buy,
            "1",
            "2000",
            "2000",
            "0",
            None,
        )])
        .await
        .unwrap();

    let diff = fixture.diff(&ReconciliationQuery::default()).await;
    assert_eq!(diff.summary.matched_count, 0);
    assert_eq!(diff.summary.mismatch_count, 1);
    assert!(diff
        .findings
        .iter()
        .any(|finding| finding.ledger_seq == Some(2)));
}

#[tokio::test]
async fn convert_swap_fee_in_buy_asset_estimates_fee_from_fair_value_without_buy_asset_price() {
    let t1 = utc(2026, 8, 2, 10, 0, 0);
    let fixture = Fixture::new(utc(2026, 8, 5, 12, 0, 0));

    fixture
        .fills
        .insert_fills(&[
            convert_leg(
                "bybit:exec:ethbtc:out",
                ExchangeId::Bybit,
                Some("ord-ethbtc"),
                t1,
                "BTC",
                TradeSide::Sell,
                "0.1",
                Some("6000"),
                "0",
                None,
            ),
            convert_leg(
                "bybit:exec:ethbtc:in",
                ExchangeId::Bybit,
                Some("ord-ethbtc"),
                t1,
                "ETH",
                TradeSide::Buy,
                "2",
                None,
                "0.002",
                Some("ETH"),
            ),
        ])
        .await
        .unwrap();

    let diff = fixture.diff(&ReconciliationQuery::default()).await;
    let finding = diff
        .findings
        .iter()
        .find(|finding| finding.exchange_ref.as_deref() == Some("bybit:exec:ethbtc:out"))
        .unwrap();
    assert_eq!(
        finding.exchange_values.as_ref().unwrap().fee_usd,
        Some(decimal("6"))
    );
}

#[tokio::test]
async fn three_pass_engine_covers_section_15_detectors_reversals_and_wallet_deltas() {
    let t_before = utc(2026, 7, 1, 9, 0, 0);
    let t_start = utc(2026, 8, 1, 0, 0, 0);
    let t1 = utc(2026, 8, 2, 10, 0, 0);
    let t2 = utc(2026, 8, 3, 10, 0, 0);
    let t3 = utc(2026, 8, 4, 10, 0, 0);
    let t4 = utc(2026, 8, 5, 10, 0, 0);
    let t5 = utc(2026, 8, 6, 10, 0, 0);
    let t6 = utc(2026, 8, 7, 10, 0, 0);
    let t7 = utc(2026, 8, 8, 10, 0, 0);
    let t_end = utc(2026, 8, 10, 0, 0, 0);
    let now = utc(2026, 8, 12, 12, 0, 0);
    let fixture = Fixture::new(now);

    fixture.deposit("20000", t_before).await;
    fixture
        .trade(EventType::Buy, "BTC", "0.1", "50000", "5000", "5", t1)
        .await;
    let rev_target = fixture
        .trade(
            EventType::Buy,
            "ETH",
            "1",
            "2000",
            "2000",
            "0",
            t1 + Duration::minutes(1),
        )
        .await;
    fixture.reverse(rev_target, t1 + Duration::minutes(2)).await;

    fixture
        .trade(EventType::Buy, "SOL", "10", "100", "1000", "0", t2)
        .await;
    fixture
        .trade(EventType::Buy, "ARB", "100", "1", "100", "100", t3)
        .await;
    fixture
        .trade(
            EventType::Buy,
            "LINK",
            "10",
            "10",
            "100",
            "0",
            t4 + Duration::minutes(15),
        )
        .await;
    fixture
        .trade(EventType::Buy, "DOT", "20", "5", "100", "0", t5)
        .await;
    let dup_seq = fixture
        .trade(
            EventType::Buy,
            "DOT",
            "20",
            "5",
            "100",
            "0",
            t5 + Duration::seconds(5),
        )
        .await;
    fixture
        .trade(EventType::FiatBuy, "ADA", "200", "0.5", "100", "0", t6)
        .await;
    fixture
        .trade(EventType::Buy, "ATOM", "10", "8", "80", "0", t7)
        .await;

    fixture
        .fills
        .insert_fills(&[
            trade_fill(
                "bybit:exec:exact",
                ExchangeId::Bybit,
                Some("ord-exact"),
                t1,
                "BTC",
                TradeSide::Buy,
                "0.1",
                "50000",
                "5000",
                "5",
                Some("USDT"),
            ),
            trade_fill(
                "bybit:exec:fee-mis",
                ExchangeId::Bybit,
                Some("ord-fee"),
                t2,
                "SOL",
                TradeSide::Buy,
                "10",
                "100",
                "1000",
                "2.5",
                Some("USDT"),
            ),
            trade_fill(
                "bybit:exec:amt-mis",
                ExchangeId::Bybit,
                Some("ord-amt"),
                t3,
                "ARB",
                TradeSide::Buy,
                "100",
                "1.005",
                "100.5",
                "100",
                Some("USDT"),
            ),
            trade_fill(
                "bybit:exec:ts-drift",
                ExchangeId::Bybit,
                Some("ord-ts"),
                t4,
                "LINK",
                TradeSide::Buy,
                "10",
                "10",
                "100",
                "0",
                None,
            ),
            trade_fill(
                "bybit:exec:dot-one",
                ExchangeId::Bybit,
                Some("ord-dot"),
                t5,
                "DOT",
                TradeSide::Buy,
                "20",
                "5",
                "100",
                "0",
                None,
            ),
            trade_fill(
                "bybit:exec:fiat-leg",
                ExchangeId::Bybit,
                Some("ord-ada"),
                t6,
                "ADA",
                TradeSide::Buy,
                "200",
                "0.5",
                "100",
                "0",
                None,
            ),
            trade_fill(
                "bybit:exec:unmatched",
                ExchangeId::Bybit,
                Some("ord-unmatched"),
                t7,
                "OP",
                TradeSide::Buy,
                "50",
                "2",
                "100",
                "0.1",
                Some("USDT"),
            ),
            ExchangeFill {
                id: "bybit:txlog:transfer-1".to_string(),
                exchange: ExchangeId::Bybit,
                ingest_channel: IngestChannel::Api,
                account_scope: AccountScope::Unified,
                kind: FillKind::InternalTransfer,
                external_order_id: None,
                external_exec_id: None,
                occurred_at: t2,
                asset: "USDT".to_string(),
                quote_asset: None,
                side: None,
                quantity: decimal("500"),
                price_usd: None,
                amount_usd: None,
                fee: Decimal::ZERO,
                fee_asset: None,
                raw: json!({ "type": "TRANSFER_IN" }),
                imported_at: t2,
            },
        ])
        .await
        .unwrap();

    fixture
        .fills
        .upsert_sync_cursor(&ExchangeSyncCursor {
            exchange: ExchangeId::Bybit,
            stream: SyncStream::SpotExecutions,
            synced_from: t_start,
            synced_to: t_end,
            last_cursor: None,
        })
        .await
        .unwrap();

    let mut unified = BTreeMap::new();
    unified.insert("USDT".to_string(), decimal("10000"));
    unified.insert("BTC".to_string(), decimal("0.1"));
    unified.insert("SOL".to_string(), decimal("10"));
    unified.insert("ARB".to_string(), decimal("100"));
    unified.insert("LINK".to_string(), decimal("10"));
    unified.insert("DOT".to_string(), decimal("20"));
    unified.insert("ADA".to_string(), decimal("200"));
    unified.insert("ATOM".to_string(), decimal("10"));
    let mut fund = BTreeMap::new();
    fund.insert("USDT".to_string(), decimal("3410"));
    fund.insert("OP".to_string(), decimal("50"));

    fixture
        .fills
        .save_balance_snapshot(&WalletBalanceSnapshot {
            id: Uuid::new_v4(),
            exchange: ExchangeId::Bybit,
            account_scope: AccountScope::Unified,
            captured_at: now,
            balances: unified,
        })
        .await
        .unwrap();
    fixture
        .fills
        .save_balance_snapshot(&WalletBalanceSnapshot {
            id: Uuid::new_v4(),
            exchange: ExchangeId::Bybit,
            account_scope: AccountScope::Fund,
            captured_at: now,
            balances: fund,
        })
        .await
        .unwrap();

    let diff = fixture.diff(&ReconciliationQuery::default()).await;
    assert_eq!(diff.coverage.internal_transfer_count, 1);
    assert_eq!(diff.coverage.outside_coverage_count, 1);
    assert_eq!(
        diff.coverage.wallet_accounts_checked,
        vec![AccountScope::Unified, AccountScope::Fund]
    );
    assert_eq!(diff.summary.matched_count, 2);
    assert_eq!(diff.summary.mismatch_count, 3);
    assert_eq!(diff.summary.unmatched_exchange_count, 1);
    assert_eq!(diff.summary.unmatched_ledger_count, 1);
    assert_eq!(diff.summary.duplicate_count, 1);
    assert_eq!(diff.summary.unrecorded_fee_total_usd, decimal("2.5"));

    let has_kind = |kind: FindingKind| diff.findings.iter().any(|finding| finding.kind == kind);
    assert!(has_kind(FindingKind::FeeMismatch));
    assert!(has_kind(FindingKind::AmountMismatch));
    assert!(has_kind(FindingKind::TimestampDrift));
    assert!(has_kind(FindingKind::DuplicateLedgerEvent));
    assert!(has_kind(FindingKind::MissingCashLegOrTypeMismatch));
    assert!(has_kind(FindingKind::UnmatchedExchangeFill));
    assert!(has_kind(FindingKind::UnmatchedLedgerEvent));
    assert!(has_kind(FindingKind::UnrecordedFeeDrift));
    assert!(has_kind(FindingKind::WalletBalanceGap));
    assert!(diff
        .findings
        .iter()
        .all(|finding| finding.asset.as_deref() != Some("ETH")));

    let delta_assets: Vec<&str> = diff
        .summary
        .wallet_deltas
        .iter()
        .map(|delta| delta.asset.as_str())
        .collect();
    assert_eq!(delta_assets, vec![CASH_ASSET, "DOT", "OP"]);
    let usdt_delta = &diff.summary.wallet_deltas[0];
    assert_eq!(usdt_delta.unified_qty, decimal("10000"));
    assert_eq!(usdt_delta.fund_qty, decimal("3410"));
    assert_eq!(usdt_delta.exchange_qty, decimal("13410"));

    let duplicate = diff
        .findings
        .iter()
        .find(|finding| finding.kind == FindingKind::DuplicateLedgerEvent)
        .unwrap();
    assert_eq!(duplicate.ledger_seq, Some(dup_seq));
    let rev_batch = draft_proposals_from_findings(
        &fixture.ledger,
        &fixture.fills,
        &fixture.fills,
        &fixture.ledger,
        &fixture.prices,
        &fixture.clock,
        std::slice::from_ref(&duplicate.fingerprint),
        None,
    )
    .await
    .unwrap();
    assert_eq!(rev_batch.proposals[0].draft.event_type, EventType::Reversal);
    assert_eq!(rev_batch.proposals[0].draft.reverses_seq, Some(dup_seq));
    preview_proposal_batch(
        &fixture.ledger,
        &fixture.ledger,
        &fixture.clock,
        rev_batch.batch_id,
    )
    .await
    .unwrap();
    approve_proposal_batch(
        &fixture.ledger,
        &fixture.clock,
        &fixture.salts,
        rev_batch.batch_id,
    )
    .await
    .unwrap();

    let after = fixture.diff(&ReconciliationQuery::default()).await;
    assert_eq!(after.summary.duplicate_count, 0);
}

#[tokio::test]
async fn fingerprints_g4_conflict_g9_g10_cursors_and_ui1_open_count_enforce_contracts() {
    let t1 = utc(2026, 8, 2, 10, 0, 0);
    let now = utc(2026, 8, 10, 12, 0, 0);
    let fixture = Fixture::new(now);

    assert_eq!(
        count_open_reconciliation_findings(
            &fixture.ledger,
            &fixture.fills,
            &fixture.fills,
            &fixture.ledger,
            &fixture.prices,
        )
        .await
        .unwrap(),
        0
    );

    let fp = finding_fingerprint(
        FindingKind::UnmatchedExchangeFill,
        Some(ExchangeId::Bybit),
        Some("bybit:order:ord-1"),
        None,
        Some("SOL"),
    );
    assert_eq!(fp.len(), 64);
    assert!(validate_fingerprint(&fp).is_ok());
    assert!(validate_fingerprint(&fp.to_uppercase()).is_err());
    assert!(validate_fingerprint("short").is_err());

    fixture
        .fills
        .insert_fills(&[
            trade_fill(
                "bybit:exec:f1",
                ExchangeId::Bybit,
                Some("ord-1"),
                t1,
                "SOL",
                TradeSide::Buy,
                "2",
                "150",
                "300",
                "0.3",
                Some("USDT"),
            ),
            trade_fill(
                "bybit:exec:f2",
                ExchangeId::Bybit,
                Some("ord-2"),
                t1 + Duration::minutes(1),
                "ETH",
                TradeSide::Buy,
                "1",
                "2000",
                "2000",
                "2",
                Some("USDT"),
            ),
            trade_fill(
                "bybit:exec:f3",
                ExchangeId::Bybit,
                Some("ord-3"),
                t1 + Duration::minutes(2),
                "AVAX",
                TradeSide::Buy,
                "10",
                "25",
                "250",
                "0.25",
                Some("USDT"),
            ),
        ])
        .await
        .unwrap();

    assert_eq!(
        count_open_reconciliation_findings(
            &fixture.ledger,
            &fixture.fills,
            &fixture.fills,
            &fixture.ledger,
            &fixture.prices,
        )
        .await
        .unwrap(),
        3
    );

    let page1 = fixture
        .diff(&ReconciliationQuery {
            limit: 2,
            ..ReconciliationQuery::default()
        })
        .await;
    assert_eq!(page1.filtered_count, 3);
    assert_eq!(page1.findings.len(), 2);
    assert_eq!(page1.findings[0].asset.as_deref(), Some("ETH"));
    assert_eq!(page1.findings[1].asset.as_deref(), Some("SOL"));
    let cursor = page1.next_cursor.clone().unwrap();

    let json_view = reconciliation_diff_json(&page1);
    assert!(!json_view.to_string().contains("internal-only"));
    assert_eq!(json_view["filtered_count"], 3);
    assert_eq!(
        json_view["findings"][0]["estimated_impact_usd"],
        "2000.00000000"
    );
    assert_eq!(
        json_view["findings"][0]["exchange_values"]["quantity"],
        "1.000000000000000000"
    );

    let page2 = fixture
        .diff(&ReconciliationQuery {
            limit: 2,
            cursor: Some(cursor.clone()),
            ..ReconciliationQuery::default()
        })
        .await;
    assert_eq!(page2.findings.len(), 1);
    assert_eq!(page2.findings[0].asset.as_deref(), Some("AVAX"));
    assert!(page2.next_cursor.is_none());

    let wrong_filter = reconciliation_diff(
        &fixture.ledger,
        &fixture.fills,
        &fixture.fills,
        &fixture.ledger,
        &fixture.prices,
        &ReconciliationQuery {
            asset: Some("SOL".to_string()),
            limit: 2,
            cursor: Some(cursor),
            ..ReconciliationQuery::default()
        },
    )
    .await
    .unwrap_err();
    assert!(matches!(wrong_filter, AppError::InvalidQuery(_)));

    for bad_limit in [0, MAX_RECONCILE_LIMIT + 1] {
        let err = reconciliation_diff(
            &fixture.ledger,
            &fixture.fills,
            &fixture.fills,
            &fixture.ledger,
            &fixture.prices,
            &ReconciliationQuery {
                limit: bad_limit,
                ..ReconciliationQuery::default()
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(err, AppError::InvalidQuery(_)));
    }

    let sol_fp = page1.findings[1].fingerprint.clone();
    let created = draft_proposals_from_findings(
        &fixture.ledger,
        &fixture.fills,
        &fixture.fills,
        &fixture.ledger,
        &fixture.prices,
        &fixture.clock,
        std::slice::from_ref(&sol_fp),
        None,
    )
    .await
    .unwrap();

    let with_pending = fixture.diff(&ReconciliationQuery::default()).await;
    let sol_finding = with_pending
        .findings
        .iter()
        .find(|finding| finding.fingerprint == sol_fp)
        .unwrap();
    assert_eq!(
        sol_finding.pending_proposal_batch_id,
        Some(created.batch_id)
    );
    assert!(!sol_finding.proposable);

    let conflict = draft_proposals_from_findings(
        &fixture.ledger,
        &fixture.fills,
        &fixture.fills,
        &fixture.ledger,
        &fixture.prices,
        &fixture.clock,
        std::slice::from_ref(&sol_fp),
        None,
    )
    .await
    .unwrap_err();
    assert!(matches!(
        conflict,
        AppError::ProposalConflict { id } if id == created.batch_id
    ));

    reject_proposal_batch(&fixture.ledger, &fixture.clock, created.batch_id)
        .await
        .unwrap();
    let after_reject = fixture.diff(&ReconciliationQuery::default()).await;
    let sol_after_reject = after_reject
        .findings
        .iter()
        .find(|finding| finding.fingerprint == sol_fp)
        .unwrap();
    assert_eq!(sol_after_reject.pending_proposal_batch_id, None);
    assert!(sol_after_reject.proposable);

    resolve_reconciliation_finding(
        &fixture.fills,
        &fixture.clock,
        &sol_fp,
        ResolutionStatus::Ignored,
        "dicatat manual terpisah",
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        count_open_reconciliation_findings(
            &fixture.ledger,
            &fixture.fills,
            &fixture.fills,
            &fixture.ledger,
            &fixture.prices,
        )
        .await
        .unwrap(),
        2
    );
    let hidden = fixture.diff(&ReconciliationQuery::default()).await;
    assert_eq!(hidden.filtered_count, 2);
    assert_eq!(hidden.summary.resolved_count, 1);

    let shown = fixture
        .diff(&ReconciliationQuery {
            include_resolved: true,
            ..ReconciliationQuery::default()
        })
        .await;
    assert_eq!(shown.filtered_count, 3);
    let resolved_item = shown
        .findings
        .iter()
        .find(|finding| finding.fingerprint == sol_fp)
        .unwrap();
    assert!(!resolved_item.proposable);

    assert!(unresolve_reconciliation_finding(&fixture.fills, &sol_fp)
        .await
        .unwrap());
    assert!(!unresolve_reconciliation_finding(&fixture.fills, &sol_fp)
        .await
        .unwrap());
    assert_eq!(
        count_open_reconciliation_findings(
            &fixture.ledger,
            &fixture.fills,
            &fixture.fills,
            &fixture.ledger,
            &fixture.prices,
        )
        .await
        .unwrap(),
        3
    );
}

#[tokio::test]
async fn swap_with_estimated_fair_value_and_to_qty_mismatch_emits_amount_mismatch_with_impact() {
    let t0 = utc(2026, 8, 1, 8, 0, 0);
    let t1 = utc(2026, 8, 1, 9, 0, 0);
    let t2 = utc(2026, 8, 2, 10, 0, 0);
    let fixture = Fixture::new(utc(2026, 8, 5, 12, 0, 0));

    fixture.deposit("5000", t0).await;
    fixture
        .trade(EventType::Buy, "ETH", "1", "2000", "2000", "0", t1)
        .await;
    fixture
        .swap("ETH", "1", "SOL", "10.05", "2000", "0", t2)
        .await;
    fixture
        .set_price("ETH", utc(2026, 8, 2, 10, 0, 0), "2000")
        .await;

    fixture
        .fills
        .insert_fills(&[
            convert_leg(
                "bybit:convert:swap-to-gap:out",
                ExchangeId::Bybit,
                Some("conv-to-gap"),
                t2,
                "ETH",
                TradeSide::Sell,
                "1",
                None,
                "0",
                None,
            ),
            convert_leg(
                "bybit:convert:swap-to-gap:in",
                ExchangeId::Bybit,
                Some("conv-to-gap"),
                t2,
                "SOL",
                TradeSide::Buy,
                "10",
                None,
                "0",
                None,
            ),
        ])
        .await
        .unwrap();

    let diff = fixture.diff(&ReconciliationQuery::default()).await;
    assert_eq!(diff.summary.matched_count, 0);
    assert_eq!(diff.summary.mismatch_count, 1);
    let finding = diff
        .findings
        .iter()
        .find(|finding| finding.ledger_seq == Some(3))
        .expect("harus ada temuan AmountMismatch untuk Swap");
    assert_eq!(finding.kind, FindingKind::AmountMismatch);
    assert!(finding.fair_value_is_estimated);
    assert_eq!(finding.estimated_impact_usd, Some(decimal("10")));
}

#[tokio::test]
async fn exchange_query_scopes_coverage_and_wallet_deltas_consistently() {
    let t0 = utc(2026, 8, 1, 8, 0, 0);
    let t1 = utc(2026, 8, 2, 10, 0, 0);
    let t2 = utc(2026, 8, 3, 10, 0, 0);
    let now = utc(2026, 8, 5, 12, 0, 0);
    let fixture = Fixture::new(now);

    fixture.deposit("5000", t0).await;
    fixture
        .fills
        .insert_fills(&[
            trade_fill(
                "bybit:exec:scope-1",
                ExchangeId::Bybit,
                Some("ord-scope-bybit"),
                t1,
                "SOL",
                TradeSide::Buy,
                "2",
                "100",
                "200",
                "0",
                None,
            ),
            ExchangeFill {
                id: "bybit:txlog:scope-xfer".to_string(),
                exchange: ExchangeId::Bybit,
                ingest_channel: IngestChannel::Api,
                account_scope: AccountScope::Unified,
                kind: FillKind::InternalTransfer,
                external_order_id: None,
                external_exec_id: None,
                occurred_at: t1,
                asset: "USDT".to_string(),
                quote_asset: None,
                side: None,
                quantity: decimal("100"),
                price_usd: None,
                amount_usd: None,
                fee: Decimal::ZERO,
                fee_asset: None,
                raw: json!({ "type": "TRANSFER_IN" }),
                imported_at: t1,
            },
            trade_fill(
                "csv:binance:scope-2",
                ExchangeId::Binance,
                Some("ord-scope-binance"),
                t2,
                "ETH",
                TradeSide::Buy,
                "1",
                "2000",
                "2000",
                "0",
                None,
            ),
        ])
        .await
        .unwrap();

    fixture
        .fills
        .upsert_sync_cursor(&ExchangeSyncCursor {
            exchange: ExchangeId::Bybit,
            stream: SyncStream::SpotExecutions,
            synced_from: t1,
            synced_to: t1 + Duration::hours(1),
            last_cursor: None,
        })
        .await
        .unwrap();
    fixture
        .fills
        .upsert_sync_cursor(&ExchangeSyncCursor {
            exchange: ExchangeId::Binance,
            stream: SyncStream::CsvImport,
            synced_from: t2,
            synced_to: t2 + Duration::hours(1),
            last_cursor: None,
        })
        .await
        .unwrap();

    let mut balances = BTreeMap::new();
    balances.insert("USDT".to_string(), decimal("4900"));
    fixture
        .fills
        .save_balance_snapshot(&WalletBalanceSnapshot {
            id: Uuid::new_v4(),
            exchange: ExchangeId::Bybit,
            account_scope: AccountScope::Unified,
            captured_at: now,
            balances,
        })
        .await
        .unwrap();

    let binance_diff = fixture
        .diff(&ReconciliationQuery {
            exchange: Some(ExchangeId::Binance),
            ..ReconciliationQuery::default()
        })
        .await;
    assert_eq!(binance_diff.coverage.exchanges, vec![ExchangeId::Binance]);
    assert_eq!(binance_diff.coverage.fill_count, 1);
    assert_eq!(binance_diff.coverage.aggregated_order_count, 1);
    assert_eq!(binance_diff.coverage.internal_transfer_count, 0);
    assert_eq!(binance_diff.coverage.synced_from, Some(t2));
    assert_eq!(
        binance_diff.coverage.synced_to,
        Some(t2 + Duration::hours(1))
    );
    assert!(binance_diff.coverage.wallet_accounts_checked.is_empty());
    assert_eq!(binance_diff.coverage.wallet_snapshot_at, None);
    assert!(binance_diff.summary.wallet_deltas.is_empty());
    assert!(binance_diff
        .findings
        .iter()
        .all(|finding| finding.kind != FindingKind::WalletBalanceGap));

    let bybit_diff = fixture
        .diff(&ReconciliationQuery {
            exchange: Some(ExchangeId::Bybit),
            ..ReconciliationQuery::default()
        })
        .await;
    assert_eq!(bybit_diff.coverage.exchanges, vec![ExchangeId::Bybit]);
    assert_eq!(bybit_diff.coverage.fill_count, 2);
    assert_eq!(bybit_diff.coverage.aggregated_order_count, 1);
    assert_eq!(bybit_diff.coverage.internal_transfer_count, 1);
    assert_eq!(bybit_diff.coverage.synced_from, Some(t1));
    assert_eq!(
        bybit_diff.coverage.wallet_accounts_checked,
        vec![AccountScope::Unified]
    );
    assert_eq!(bybit_diff.coverage.wallet_snapshot_at, Some(now));
    assert_eq!(bybit_diff.summary.wallet_deltas.len(), 1);
    assert_eq!(bybit_diff.summary.wallet_deltas[0].asset, CASH_ASSET);
}
