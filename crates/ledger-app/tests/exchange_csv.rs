use std::str::FromStr;

use chrono::{DateTime, TimeZone, Utc};
use ledger_app::{
    import_exchange_statement_csv, parse_statement_csv, AccountScope, AppError, Clock,
    ExchangeFillStore, ExchangeId, FillKind, ImportErrorCode, ImportRowErrorCode,
    InMemoryReconciliationStore, IngestChannel, StatementCsvPreset, SyncStream, TradeSide,
};
use rust_decimal::Decimal;

struct FixedClock(DateTime<Utc>);

impl Clock for FixedClock {
    fn now(&self) -> DateTime<Utc> {
        self.0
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

#[test]
fn bybit_spot_history_auto_detects_matches_api_exec_id_and_splits_cross_pair() {
    let csv = concat!(
        "\u{feff}Timestamp (UTC),Spot Pairs,Direction,Filled Quantity,Filled Price,Filled Value,Fees,Fee Currency,Order ID,Trade ID\n",
        "2026-08-01 10:00:00,BTC/USDT,BUY,0.5,50000,25000,0.0005,BTC,ord-100,exec-100\n",
        "2026-08-01 11:00:00,ETH/BTC,BUY,2,0.05,0.1,0.002,ETH,ord-200,exec-200\n"
    );
    let imported_at = utc(2026, 8, 10, 0, 0, 0);
    let parsed =
        parse_statement_csv(csv.as_bytes(), StatementCsvPreset::Auto, imported_at).unwrap();

    assert_eq!(parsed.preset, StatementCsvPreset::BybitSpotHistory);
    assert_eq!(parsed.exchange, ExchangeId::Bybit);
    assert_eq!(parsed.rows_read, 2);
    assert_eq!(parsed.fills.len(), 3);

    let spot = &parsed.fills[0];
    assert_eq!(spot.id, "bybit:exec:exec-100");
    assert_eq!(spot.ingest_channel, IngestChannel::Csv);
    assert_eq!(spot.account_scope, AccountScope::Unified);
    assert_eq!(spot.kind, FillKind::Trade);
    assert_eq!(spot.asset, "BTC");
    assert_eq!(spot.quote_asset.as_deref(), Some("USDT"));
    assert_eq!(spot.side, Some(TradeSide::Buy));
    assert_eq!(spot.quantity, decimal("0.5"));
    assert_eq!(spot.price_usd, Some(decimal("50000")));
    assert_eq!(spot.amount_usd, Some(decimal("25000")));
    assert_eq!(spot.fee, decimal("0.0005"));
    assert_eq!(spot.fee_asset.as_deref(), Some("BTC"));
    assert_eq!(spot.external_order_id.as_deref(), Some("ord-100"));
    assert_eq!(spot.external_exec_id.as_deref(), Some("exec-100"));

    let out_leg = &parsed.fills[1];
    let in_leg = &parsed.fills[2];
    assert_eq!(out_leg.id, "bybit:exec:exec-200:out");
    assert_eq!(out_leg.kind, FillKind::Convert);
    assert_eq!(out_leg.asset, "BTC");
    assert_eq!(out_leg.side, Some(TradeSide::Sell));
    assert_eq!(out_leg.quantity, decimal("0.1"));
    assert_eq!(in_leg.id, "bybit:exec:exec-200:in");
    assert_eq!(in_leg.kind, FillKind::Convert);
    assert_eq!(in_leg.asset, "ETH");
    assert_eq!(in_leg.side, Some(TradeSide::Buy));
    assert_eq!(in_leg.quantity, decimal("2"));
    assert_eq!(in_leg.fee, decimal("0.002"));
    assert_eq!(in_leg.fee_asset.as_deref(), Some("ETH"));
}

#[test]
fn bybit_uta_transaction_log_groups_trades_and_classifies_transfers_and_converts() {
    let csv = concat!(
        "Time(UTC),Currency,Contract,Type,Direction,Quantity,Filled Price,Fee Paid,Change,Order ID,Trade ID\n",
        "2026-08-02 09:00:00,BTC,BTCUSDT,TRADE,Buy,,60000,-0.0005,0.4995,ord-uta-1,trade-uta-1\n",
        "2026-08-02 09:00:00,USDT,BTCUSDT,TRADE,Buy,,60000,0,-30000,ord-uta-1,trade-uta-1\n",
        "2026-08-02 09:05:00,USDT,,TRANSFER_IN,,,,,1500,,\n",
        "2026-08-02 09:06:00,USDT,,TRANSFER_OUT,,,,,-200,,\n",
        "2026-08-02 09:10:00,SOL,,CURRENCY_SELL,,,,,-4,conv-uta-1,\n",
        "2026-08-02 09:10:00,ETH,,CURRENCY_BUY,,,,,0.3,conv-uta-1,\n",
        "2026-08-02 09:15:00,USDT,,DEPOSIT,,,,,1000,,\n",
        "2026-08-02 09:20:00,ARB,,AIRDROP,,,,,25,,\n"
    );
    let imported_at = utc(2026, 8, 10, 0, 0, 0);
    let parsed =
        parse_statement_csv(csv.as_bytes(), StatementCsvPreset::Auto, imported_at).unwrap();

    assert_eq!(parsed.preset, StatementCsvPreset::BybitUtaTransactionLog);
    assert_eq!(parsed.exchange, ExchangeId::Bybit);
    assert_eq!(parsed.fills.len(), 7);

    let trade = parsed
        .fills
        .iter()
        .find(|fill| fill.kind == FillKind::Trade)
        .unwrap();
    assert_eq!(trade.id, "bybit:exec:trade-uta-1");
    assert_eq!(trade.asset, "BTC");
    assert_eq!(trade.quote_asset.as_deref(), Some("USDT"));
    assert_eq!(trade.side, Some(TradeSide::Buy));
    assert_eq!(trade.quantity, decimal("0.5"));
    assert_eq!(trade.price_usd, Some(decimal("60000")));
    assert_eq!(trade.amount_usd, Some(decimal("30000")));
    assert_eq!(trade.fee, decimal("0.0005"));
    assert_eq!(trade.fee_asset.as_deref(), Some("BTC"));

    assert_eq!(
        parsed
            .fills
            .iter()
            .filter(|fill| fill.kind == FillKind::InternalTransfer)
            .count(),
        2
    );
    assert_eq!(
        parsed
            .fills
            .iter()
            .filter(|fill| fill.kind == FillKind::Convert)
            .count(),
        2
    );
    let deposit = parsed
        .fills
        .iter()
        .find(|fill| fill.kind == FillKind::Deposit)
        .unwrap();
    assert_eq!(deposit.amount_usd, Some(decimal("1000")));
    let airdrop = parsed
        .fills
        .iter()
        .find(|fill| fill.kind == FillKind::Distribution)
        .unwrap();
    assert_eq!(airdrop.asset, "ARB");
    assert_eq!(airdrop.quantity, decimal("25"));
}

#[test]
fn binance_spot_history_handles_attached_numeric_symbols_and_same_second_dedup() {
    let csv = concat!(
        "Date(UTC),Pair,Side,Price,Executed,Amount,Fee\n",
        "2026-08-03 12:00:00,1INCHUSDT,BUY,0.50,2001INCH,100USDT,0.21INCH\n",
        "2026-08-03 12:00:01,1000PEPEUSDT,SELL,0.01,50001000PEPE,50USDT,0.05USDT\n",
        "2026-08-03 12:05:00,SOLUSDT,BUY,100,1SOL,100USDT,0.001SOL\n",
        "2026-08-03 12:05:00,SOLUSDT,BUY,100,1SOL,100USDT,0.001SOL\n"
    );
    let imported_at = utc(2026, 8, 10, 0, 0, 0);
    let parsed =
        parse_statement_csv(csv.as_bytes(), StatementCsvPreset::Auto, imported_at).unwrap();

    assert_eq!(parsed.preset, StatementCsvPreset::BinanceSpotHistory);
    assert_eq!(parsed.exchange, ExchangeId::Binance);
    assert_eq!(parsed.fills.len(), 4);

    assert_eq!(parsed.fills[0].asset, "1INCH");
    assert_eq!(parsed.fills[0].quantity, decimal("200"));
    assert_eq!(parsed.fills[0].fee, decimal("0.2"));
    assert_eq!(parsed.fills[0].fee_asset.as_deref(), Some("1INCH"));

    assert_eq!(parsed.fills[1].asset, "1000PEPE");
    assert_eq!(parsed.fills[1].side, Some(TradeSide::Sell));
    assert_eq!(parsed.fills[1].quantity, decimal("5000"));
    assert_eq!(parsed.fills[1].fee, decimal("0.05"));
    assert_eq!(parsed.fills[1].fee_asset.as_deref(), Some("USDT"));

    assert_ne!(parsed.fills[2].id, parsed.fills[3].id);
    assert!(parsed.fills[2].id.starts_with("csv:binance:"));
    assert!(parsed.fills[3].id.starts_with("csv:binance:"));

    let parsed_again = parse_statement_csv(
        csv.as_bytes(),
        StatementCsvPreset::BinanceSpotHistory,
        imported_at,
    )
    .unwrap();
    assert_eq!(parsed.fills[2].id, parsed_again.fills[2].id);
    assert_eq!(parsed.fills[3].id, parsed_again.fills[3].id);
}

#[test]
fn binance_all_statements_groups_triplets_classifies_ops_and_strips_user_id() {
    let csv = concat!(
        "User_ID,UTC_Time,Account,Operation,Coin,Change,Remark\n",
        "999888777,2026-08-04 08:00:00,Spot,Transaction Spend,USDT,-1000,spot buy\n",
        "999888777,2026-08-04 08:00:00,Spot,Transaction Buy,ETH,0.5,spot buy\n",
        "999888777,2026-08-04 08:00:00,Spot,Transaction Fee,BNB,-0.002,bnb fee\n",
        "999888777,2026-08-04 09:00:00,Spot,Deposit,USDT,2000,chain\n",
        "999888777,2026-08-04 10:00:00,Funding,Withdraw,USDT,-500,out\n",
        "999888777,2026-08-04 11:00:00,Spot,Small Assets Exchange BNB,SOL,-0.02,dust\n",
        "999888777,2026-08-04 11:00:00,Spot,Small Assets Exchange BNB,BNB,0.005,dust\n",
        "999888777,2026-08-04 12:00:00,Spot,Distribution,ARB,10,promo\n",
        "999888777,2026-08-04 13:00:00,Spot,Transfer Between Main and Funding Wallet,USDT,-300,move\n"
    );
    let imported_at = utc(2026, 8, 10, 0, 0, 0);
    let parsed =
        parse_statement_csv(csv.as_bytes(), StatementCsvPreset::Auto, imported_at).unwrap();

    assert_eq!(parsed.preset, StatementCsvPreset::BinanceAllStatements);
    assert_eq!(parsed.exchange, ExchangeId::Binance);
    assert_eq!(parsed.fills.len(), 7);

    for fill in &parsed.fills {
        assert!(
            !fill.raw.to_string().contains("999888777"),
            "user_id bocor di raw: {}",
            fill.raw
        );
        assert!(!fill.raw.to_string().contains("user_id"));
    }

    let trade = &parsed.fills[0];
    assert_eq!(trade.kind, FillKind::Trade);
    assert_eq!(trade.account_scope, AccountScope::Spot);
    assert_eq!(trade.asset, "ETH");
    assert_eq!(trade.quote_asset.as_deref(), Some("USDT"));
    assert_eq!(trade.side, Some(TradeSide::Buy));
    assert_eq!(trade.quantity, decimal("0.5"));
    assert_eq!(trade.price_usd, Some(decimal("2000")));
    assert_eq!(trade.amount_usd, Some(decimal("1000")));
    assert_eq!(trade.fee, decimal("0.002"));
    assert_eq!(trade.fee_asset.as_deref(), Some("BNB"));

    assert_eq!(parsed.fills[1].kind, FillKind::Deposit);
    assert_eq!(parsed.fills[1].amount_usd, Some(decimal("2000")));
    assert_eq!(parsed.fills[2].kind, FillKind::Withdraw);
    assert_eq!(parsed.fills[2].account_scope, AccountScope::Fund);
    assert_eq!(parsed.fills[3].kind, FillKind::Convert);
    assert_eq!(parsed.fills[3].side, Some(TradeSide::Sell));
    assert_eq!(parsed.fills[4].kind, FillKind::Convert);
    assert_eq!(parsed.fills[4].side, Some(TradeSide::Buy));
    assert_eq!(
        parsed.fills[3].external_order_id,
        parsed.fills[4].external_order_id
    );
    assert_eq!(parsed.fills[5].kind, FillKind::Distribution);
    assert_eq!(parsed.fills[6].kind, FillKind::InternalTransfer);
}

#[tokio::test]
async fn import_exchange_statement_csv_is_idempotent_updates_cursor_and_reports_g7_row_errors() {
    let csv = concat!(
        "Date(UTC),Pair,Side,Price,Executed,Amount,Fee\n",
        "2026-08-03 12:00:00,BTCUSDT,BUY,50000,0.1BTC,5000USDT,0.0001BTC\n",
        "2026-08-05 12:00:00,BTCUSDT,SELL,52000,0.05BTC,2600USDT,2.6USDT\n"
    );
    let store = InMemoryReconciliationStore::default();
    let clock = FixedClock(utc(2026, 8, 10, 12, 0, 0));

    let first =
        import_exchange_statement_csv(&store, &clock, csv.as_bytes(), StatementCsvPreset::Auto)
            .await
            .unwrap();
    assert_eq!(first.preset, StatementCsvPreset::BinanceSpotHistory);
    assert_eq!(first.exchange, ExchangeId::Binance);
    assert_eq!(first.rows_read, 2);
    assert_eq!(first.fills_parsed, 2);
    assert_eq!(first.fills_inserted, 2);
    assert_eq!(first.fills_skipped_duplicate, 0);
    assert_eq!(first.synced_from, Some(utc(2026, 8, 3, 12, 0, 0)));
    assert_eq!(first.synced_to, Some(utc(2026, 8, 5, 12, 0, 0)));

    let second =
        import_exchange_statement_csv(&store, &clock, csv.as_bytes(), StatementCsvPreset::Auto)
            .await
            .unwrap();
    assert_eq!(second.fills_inserted, 0);
    assert_eq!(second.fills_skipped_duplicate, 2);

    let cursors = store
        .load_sync_cursors(Some(ExchangeId::Binance))
        .await
        .unwrap();
    assert_eq!(cursors.len(), 1);
    assert_eq!(cursors[0].stream, SyncStream::CsvImport);
    assert_eq!(cursors[0].synced_from, utc(2026, 8, 3, 12, 0, 0));
    assert_eq!(cursors[0].synced_to, utc(2026, 8, 5, 12, 0, 0));

    let bad_csv = concat!(
        "Date(UTC),Pair,Side,Price,Executed,Amount,Fee\n",
        "not-a-date,BTCUSDT,BUY,50000,0.1BTC,5000USDT,0.0001BTC\n",
        "2026-08-03 12:00:00,=CMD(),BUY,50000,0.1BTC,5000USDT,0\n",
        "2026-08-03 12:00:00,BTCUSDT,BUY,abc,0.1BTC,5000USDT,0\n"
    );
    let failure =
        import_exchange_statement_csv(&store, &clock, bad_csv.as_bytes(), StatementCsvPreset::Auto)
            .await
            .unwrap_err();
    match failure {
        AppError::Import(failure) => {
            assert_eq!(failure.code, ImportErrorCode::CsvRowValidationFailed);
            assert_eq!(failure.row_errors.len(), 3);
            assert_eq!(failure.row_errors[0].row, 2);
            assert_eq!(failure.row_errors[0].code, ImportRowErrorCode::InvalidDate);
            assert_eq!(failure.row_errors[1].row, 3);
            assert_eq!(failure.row_errors[1].code, ImportRowErrorCode::InvalidType);
            assert_eq!(failure.row_errors[2].row, 4);
            assert_eq!(
                failure.row_errors[2].code,
                ImportRowErrorCode::InvalidNumber
            );
        }
        other => panic!("expected AppError::Import, got {other:?}"),
    }

    let unknown = import_exchange_statement_csv(
        &store,
        &clock,
        b"col_a,col_b\n1,2\n",
        StatementCsvPreset::Auto,
    )
    .await
    .unwrap_err();
    assert!(matches!(
        unknown,
        AppError::Import(ref failure) if failure.code == ImportErrorCode::CsvUnknownFormat
    ));

    let empty = import_exchange_statement_csv(
        &store,
        &clock,
        b"Date(UTC),Pair,Side,Price,Executed,Amount,Fee\n",
        StatementCsvPreset::Auto,
    )
    .await
    .unwrap_err();
    assert!(matches!(
        empty,
        AppError::Import(ref failure) if failure.code == ImportErrorCode::CsvEmpty
    ));
}
