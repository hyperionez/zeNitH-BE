use std::fmt::Display;

use chrono::{DateTime, TimeZone, Utc};
use ledger_app::{
    import_exchange_statement_csv, parse_statement_csv, AppError, Clock, ExchangeFillStore,
    ImportErrorCode, InMemoryReconciliationStore, StatementCsvPreset, MAX_CSV_COLUMNS,
    MAX_STATEMENT_CSV_BYTES, MAX_STATEMENT_CSV_ROWS,
};

struct FixedClock(DateTime<Utc>);

impl Clock for FixedClock {
    fn now(&self) -> DateTime<Utc> {
        self.0
    }
}

fn must<T, E: Display>(result: Result<T, E>) -> T {
    result.unwrap_or_else(|error| panic!("{error}"))
}

fn fixed_now() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 8, 10, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("invalid timestamp"))
}

fn assert_import_code(result: Result<impl std::fmt::Debug, AppError>, expected: ImportErrorCode) {
    match result {
        Err(AppError::Import(failure)) => {
            assert_eq!(failure.code, expected, "unexpected failure: {failure:?}");
        }
        other => panic!("expected ImportFailure({expected:?}), got {other:?}"),
    }
}

#[test]
fn binance_all_statements_strips_user_id_from_raw_including_duplicate_headers() {
    let now = fixed_now();
    let canary_uid = "987654321098";
    let single_uid_csv = format!(
        "User_ID,UTC_Time,Account,Operation,Coin,Change,Remark\n\
         {canary_uid},2026-08-01 10:00:00,Spot,Buy,BTC,0.50000000,\n\
         {canary_uid},2026-08-01 10:00:00,Spot,Transaction Spend,USDT,-30000.00000000,\n\
         {canary_uid},2026-08-01 10:00:00,Spot,Fee,BTC,-0.00050000,\n\
         {canary_uid},2026-08-02 11:00:00,Spot,Deposit,USDT,1000.00000000,synthetic deposit\n"
    );
    let parsed = must(parse_statement_csv(
        single_uid_csv.as_bytes(),
        StatementCsvPreset::BinanceAllStatements,
        now,
    ));
    assert_eq!(parsed.fills.len(), 2);
    for fill in &parsed.fills {
        let raw_text = fill.raw.to_string();
        assert!(
            !raw_text.contains(canary_uid),
            "User_ID value leaked into raw JSONB: {raw_text}"
        );
        assert!(
            !raw_text.to_lowercase().contains("user_id"),
            "User_ID key leaked into raw JSONB: {raw_text}"
        );
    }

    let second_canary_uid = "112233445566";
    let duplicate_uid_csv = format!(
        "User_ID,User_ID,UTC_Time,Account,Operation,Coin,Change,Remark\n\
         {canary_uid},{second_canary_uid},2026-08-02 11:00:00,Spot,Deposit,USDT,500.00000000,ok\n"
    );
    let parsed_dup = must(parse_statement_csv(
        duplicate_uid_csv.as_bytes(),
        StatementCsvPreset::BinanceAllStatements,
        now,
    ));
    for fill in &parsed_dup.fills {
        let raw_text = fill.raw.to_string();
        assert!(
            !raw_text.contains(second_canary_uid),
            "duplicate User_ID column leaked into raw JSONB: {raw_text}"
        );
        assert!(
            !raw_text.to_lowercase().contains("user_id"),
            "duplicate User_ID key leaked into raw JSONB: {raw_text}"
        );
    }

    let bybit_pii_csv = format!(
        "UID,Account ID,Timestamp (UTC),Spot Pairs,Direction,Filled Quantity,Filled Price,Filled Value,Fees,Fee Currency,Order ID,Trade ID\n\
         {canary_uid},{second_canary_uid},2026-08-01 10:00:00,BTCUSDT,Buy,0.1,60000,6000,0.0001,BTC,ord-pii-1,trd-pii-1\n"
    );
    let parsed_bybit = must(parse_statement_csv(
        bybit_pii_csv.as_bytes(),
        StatementCsvPreset::BybitSpotHistory,
        now,
    ));
    let bybit_raw = parsed_bybit.fills[0].raw.to_string();
    assert!(
        !bybit_raw.contains(canary_uid) && !bybit_raw.contains(second_canary_uid),
        "UID or Account ID leaked into Bybit raw JSONB: {bybit_raw}"
    );
}

#[test]
fn statement_csv_enforces_byte_row_and_column_dos_limits() {
    let now = fixed_now();

    let oversized = vec![b'a'; MAX_STATEMENT_CSV_BYTES + 1];
    assert_import_code(
        parse_statement_csv(&oversized, StatementCsvPreset::Auto, now),
        ImportErrorCode::CsvTooLarge,
    );

    let header = "Date(UTC),Pair,Side,Price,Executed,Amount,Fee\n";
    let row = "2026-08-01 00:00:00,BTCUSDT,BUY,60000,0.001BTC,60USDT,0.000001BTC\n";
    let mut many_rows =
        String::with_capacity(header.len() + row.len() * (MAX_STATEMENT_CSV_ROWS + 1));
    many_rows.push_str(header);
    for _ in 0..=MAX_STATEMENT_CSV_ROWS {
        many_rows.push_str(row);
    }
    assert!(many_rows.len() <= MAX_STATEMENT_CSV_BYTES);
    assert_import_code(
        parse_statement_csv(
            many_rows.as_bytes(),
            StatementCsvPreset::BinanceSpotHistory,
            now,
        ),
        ImportErrorCode::CsvTooManyRows,
    );

    let wide_headers: Vec<String> = (0..=MAX_CSV_COLUMNS)
        .map(|index| format!("col_{index}"))
        .collect();
    let wide_csv = format!("{}\n{}\n", wide_headers.join(","), wide_headers.join(","));
    assert_import_code(
        parse_statement_csv(wide_csv.as_bytes(), StatementCsvPreset::Auto, now),
        ImportErrorCode::CsvUnknownFormat,
    );

    let unclosed_quote = "Date(UTC),Pair,Side,Price,Executed,Amount,Fee\n\"2026-08-01 00:00:00,BTCUSDT,BUY,60000,0.1BTC,6000USDT,0.0001BTC\n";
    assert_import_code(
        parse_statement_csv(
            unclosed_quote.as_bytes(),
            StatementCsvPreset::BinanceSpotHistory,
            now,
        ),
        ImportErrorCode::CsvUnknownFormat,
    );
}

#[test]
fn formula_injection_payloads_are_rejected_in_symbol_label_and_id_columns() {
    let now = fixed_now();

    let bybit_spot_cases = [
        (
            "pair equals formula",
            "Timestamp (UTC),Spot Pairs,Direction,Filled Quantity,Filled Price,Filled Value,Fees,Fee Currency,Order ID,Trade ID\n\
             2026-08-01 10:00:00,=CMD|' /C calc'!A0,Buy,1,100,100,0.1,USDT,ord-1,trd-1\n",
        ),
        (
            "pair leading minus formula",
            "Timestamp (UTC),Spot Pairs,Direction,Filled Quantity,Filled Price,Filled Value,Fees,Fee Currency,Order ID,Trade ID\n\
             2026-08-01 10:00:00,-BTCUSDT,Buy,1,100,100,0.1,USDT,ord-1,trd-1\n",
        ),
        (
            "trade id equals formula",
            "Timestamp (UTC),Spot Pairs,Direction,Filled Quantity,Filled Price,Filled Value,Fees,Fee Currency,Order ID,Trade ID\n\
             2026-08-01 10:00:00,BTCUSDT,Buy,1,100,100,0.1,USDT,ord-1,=CMD|' /C calc'!A0\n",
        ),
        (
            "trade id leading minus formula",
            "Timestamp (UTC),Spot Pairs,Direction,Filled Quantity,Filled Price,Filled Value,Fees,Fee Currency,Order ID,Trade ID\n\
             2026-08-01 10:00:00,BTCUSDT,Buy,1,100,100,0.1,USDT,ord-1,-1+1\n",
        ),
        (
            "order id equals formula",
            "Timestamp (UTC),Spot Pairs,Direction,Filled Quantity,Filled Price,Filled Value,Fees,Fee Currency,Order ID,Trade ID\n\
             2026-08-01 10:00:00,BTCUSDT,Buy,1,100,100,0.1,USDT,=CMD|' /C calc'!A0,trd-1\n",
        ),
        (
            "order id plus formula",
            "Timestamp (UTC),Spot Pairs,Direction,Filled Quantity,Filled Price,Filled Value,Fees,Fee Currency,Order ID,Trade ID\n\
             2026-08-01 10:00:00,BTCUSDT,Buy,1,100,100,0.1,USDT,+SUM(1+1),trd-1\n",
        ),
        (
            "order id at formula",
            "Timestamp (UTC),Spot Pairs,Direction,Filled Quantity,Filled Price,Filled Value,Fees,Fee Currency,Order ID,Trade ID\n\
             2026-08-01 10:00:00,BTCUSDT,Buy,1,100,100,0.1,USDT,@SUM(1+1),trd-1\n",
        ),
    ];
    let mut bypassed = Vec::new();
    for (case_name, csv) in bybit_spot_cases {
        if !matches!(
            parse_statement_csv(csv.as_bytes(), StatementCsvPreset::BybitSpotHistory, now),
            Err(AppError::Import(failure)) if failure.code == ImportErrorCode::CsvRowValidationFailed
        ) {
            bypassed.push(case_name);
        }
    }

    let bybit_uta_cases = [
        (
            "uta order id formula",
            "Time(UTC),Currency,Contract,Type,Direction,Quantity,Filled Price,Fee Paid,Change,Order ID,Trade ID\n\
             2026-08-01 10:00:00,USDT,,DEPOSIT,,,100,,0,100,=CMD|' /C calc'!A0,\n",
        ),
        (
            "uta trade id formula",
            "Time(UTC),Currency,Contract,Type,Direction,Quantity,Filled Price,Fee Paid,Change,Order ID,Trade ID\n\
             2026-08-01 10:00:00,BTC,BTCUSDT,TRADE,Buy,1,100,0,1,ord-1,=HYPERLINK(\"http://evil.test\",\"x\")\n\
             2026-08-01 10:00:00,USDT,BTCUSDT,TRADE,Buy,1,100,0,-100,ord-1,=HYPERLINK(\"http://evil.test\",\"x\")\n",
        ),
    ];
    for (case_name, csv) in bybit_uta_cases {
        if !matches!(
            parse_statement_csv(
                csv.as_bytes(),
                StatementCsvPreset::BybitUtaTransactionLog,
                now,
            ),
            Err(AppError::Import(failure)) if failure.code == ImportErrorCode::CsvRowValidationFailed
        ) {
            bypassed.push(case_name);
        }
    }

    let binance_statement_cases = [
        (
            "binance account equals formula",
            "User_ID,UTC_Time,Account,Operation,Coin,Change,Remark\n\
             10001,2026-08-01 10:00:00,=CMD|' /C calc'!A0,Deposit,USDT,100,\n",
        ),
        (
            "binance account minus formula",
            "User_ID,UTC_Time,Account,Operation,Coin,Change,Remark\n\
             10001,2026-08-01 10:00:00,-Spot,Deposit,USDT,100,\n",
        ),
        (
            "binance operation minus formula",
            "User_ID,UTC_Time,Account,Operation,Coin,Change,Remark\n\
             10001,2026-08-01 10:00:00,Spot,-Deposit,USDT,100,\n",
        ),
        (
            "binance operation at formula",
            "User_ID,UTC_Time,Account,Operation,Coin,Change,Remark\n\
             10001,2026-08-01 10:00:00,Spot,@Deposit,USDT,100,\n",
        ),
        (
            "binance coin plus formula",
            "User_ID,UTC_Time,Account,Operation,Coin,Change,Remark\n\
             10001,2026-08-01 10:00:00,Spot,Deposit,+USDT,100,\n",
        ),
    ];
    for (case_name, csv) in binance_statement_cases {
        if !matches!(
            parse_statement_csv(
                csv.as_bytes(),
                StatementCsvPreset::BinanceAllStatements,
                now,
            ),
            Err(AppError::Import(failure)) if failure.code == ImportErrorCode::CsvRowValidationFailed
        ) {
            bypassed.push(case_name);
        }
    }

    assert!(
        bypassed.is_empty(),
        "formula injection payloads bypassed validation: {bypassed:?}"
    );
}

#[test]
fn hostile_utf8_control_bytes_invalid_numbers_and_column_mismatch_are_handled_safely() {
    let now = fixed_now();

    let invalid_utf8: &[u8] = &[0xff, 0xfe, b'a', b',', b'b', b'\n'];
    assert_import_code(
        parse_statement_csv(invalid_utf8, StatementCsvPreset::Auto, now),
        ImportErrorCode::CsvNotUtf8,
    );

    let nul_in_trade_id = "Timestamp (UTC),Spot Pairs,Direction,Filled Quantity,Filled Price,Filled Value,Fees,Fee Currency,Order ID,Trade ID\n\
         2026-08-01 10:00:00,BTCUSDT,Buy,1,100,100,0.1,USDT,ord-1,trd\0evil\n";
    assert_import_code(
        parse_statement_csv(
            nul_in_trade_id.as_bytes(),
            StatementCsvPreset::BybitSpotHistory,
            now,
        ),
        ImportErrorCode::CsvRowValidationFailed,
    );

    let control_in_account = "User_ID,UTC_Time,Account,Operation,Coin,Change,Remark\n\
         10001,2026-08-01 10:00:00,Spot\x1b[31m,Deposit,USDT,100,ok\n";
    assert_import_code(
        parse_statement_csv(
            control_in_account.as_bytes(),
            StatementCsvPreset::BinanceAllStatements,
            now,
        ),
        ImportErrorCode::CsvRowValidationFailed,
    );

    let nul_in_remark = "User_ID,UTC_Time,Account,Operation,Coin,Change,Remark\n\
         10001,2026-08-01 10:00:00,Spot,Deposit,USDT,100,note\0with\x07control\n";
    if let Ok(parsed) = parse_statement_csv(
        nul_in_remark.as_bytes(),
        StatementCsvPreset::BinanceAllStatements,
        now,
    ) {
        let raw_text = parsed.fills[0].raw.to_string();
        assert!(!raw_text.contains('\0'));
        assert!(!raw_text.contains("\\u0000"));
        assert!(!raw_text.contains('\x07'));
    }

    let hostile_number_rows = [
        (
            "negative quantity",
            "2026-08-01 10:00:00,BTCUSDT,Buy,-1,60000,60000,0.1,USDT,ord-1,trd-1",
        ),
        (
            "negative price",
            "2026-08-01 10:00:00,BTCUSDT,Buy,1,-60000,60000,0.1,USDT,ord-1,trd-1",
        ),
        (
            "negative fee",
            "2026-08-01 10:00:00,BTCUSDT,Buy,1,60000,60000,-0.1,USDT,ord-1,trd-1",
        ),
        (
            "zero quantity",
            "2026-08-01 10:00:00,BTCUSDT,Buy,0,60000,0,0,USDT,ord-1,trd-1",
        ),
        (
            "zero price",
            "2026-08-01 10:00:00,BTCUSDT,Buy,1,0,0,0,USDT,ord-1,trd-1",
        ),
        (
            "NaN quantity",
            "2026-08-01 10:00:00,BTCUSDT,Buy,NaN,60000,60000,0,USDT,ord-1,trd-1",
        ),
        (
            "Infinity quantity",
            "2026-08-01 10:00:00,BTCUSDT,Buy,Infinity,60000,60000,0,USDT,ord-1,trd-1",
        ),
        (
            "scientific notation quantity",
            "2026-08-01 10:00:00,BTCUSDT,Buy,1e5,60000,60000,0,USDT,ord-1,trd-1",
        ),
        (
            "scientific notation fee",
            "2026-08-01 10:00:00,BTCUSDT,Buy,1,60000,60000,1e-5,BTC,ord-1,trd-1",
        ),
        (
            "decimal overflow quantity",
            "2026-08-01 10:00:00,BTCUSDT,Buy,99999999999999999999999999999999,60000,60000,0,USDT,ord-1,trd-1",
        ),
        ("truncated columns", "2026-08-01 10:00:00,BTCUSDT,Buy,1"),
    ];
    let mut bypassed_rows = Vec::new();
    for (case_name, row) in hostile_number_rows {
        let csv = format!(
            "Timestamp (UTC),Spot Pairs,Direction,Filled Quantity,Filled Price,Filled Value,Fees,Fee Currency,Order ID,Trade ID\n{row}\n"
        );
        if !matches!(
            parse_statement_csv(csv.as_bytes(), StatementCsvPreset::BybitSpotHistory, now),
            Err(AppError::Import(failure)) if failure.code == ImportErrorCode::CsvRowValidationFailed
        ) {
            bypassed_rows.push(case_name);
        }
    }
    assert!(
        bypassed_rows.is_empty(),
        "hostile numeric rows bypassed validation: {bypassed_rows:?}"
    );

    let binance_sci_fee = "Date(UTC),Pair,Side,Price,Executed,Amount,Fee,Fee Coin\n\
         2026-08-01 10:00:00,BTCUSDT,BUY,60000,0.1BTC,6000USDT,1e-5,BNB\n";
    assert_import_code(
        parse_statement_csv(
            binance_sci_fee.as_bytes(),
            StatementCsvPreset::BinanceSpotHistory,
            now,
        ),
        ImportErrorCode::CsvRowValidationFailed,
    );

    let binance_sci_fee_no_coin = "Date(UTC),Pair,Side,Price,Executed,Amount,Fee\n\
         2026-08-01 10:00:00,BTCUSDT,BUY,60000,0.1BTC,6000USDT,1e-5\n";
    assert_import_code(
        parse_statement_csv(
            binance_sci_fee_no_coin.as_bytes(),
            StatementCsvPreset::BinanceSpotHistory,
            now,
        ),
        ImportErrorCode::CsvRowValidationFailed,
    );

    let bybit_mismatched_fee_unit = "Timestamp (UTC),Spot Pairs,Direction,Filled Quantity,Filled Price,Filled Value,Fees,Fee Currency,Order ID,Trade ID\n\
         2026-08-01 10:00:00,ETHUSDT,Buy,1,2000,2000,0.001ETH,USDT,ord-mm-1,trd-mm-1\n";
    assert_import_code(
        parse_statement_csv(
            bybit_mismatched_fee_unit.as_bytes(),
            StatementCsvPreset::BybitSpotHistory,
            now,
        ),
        ImportErrorCode::CsvRowValidationFailed,
    );

    let valid_e_prefix_symbols = "Date(UTC),Pair,Side,Price,Executed,Amount,Fee\n\
         2026-08-01 10:00:00,ETHUSDT,BUY,2000,0.1ETH,200USDT,0.0001ETH\n\
         2026-08-01 10:01:00,ENJUSDT,BUY,0.5,10ENJ,5USDT,0.5ENJ\n";
    let parsed_valid = must(parse_statement_csv(
        valid_e_prefix_symbols.as_bytes(),
        StatementCsvPreset::BinanceSpotHistory,
        now,
    ));
    assert_eq!(parsed_valid.fills.len(), 2);
}

#[tokio::test]
async fn duplicate_statement_replay_is_idempotent_without_overwriting_existing_fills() {
    let store = InMemoryReconciliationStore::default();
    let clock = FixedClock(fixed_now());
    let csv = "Date(UTC),Pair,Side,Price,Executed,Amount,Fee\n\
               2026-08-01 10:00:00,BTCUSDT,BUY,60000,0.01BTC,600USDT,0.00001BTC\n\
               2026-08-01 10:00:00,BTCUSDT,BUY,60000,0.01BTC,600USDT,0.00001BTC\n";

    let first = must(
        import_exchange_statement_csv(
            &store,
            &clock,
            csv.as_bytes(),
            StatementCsvPreset::BinanceSpotHistory,
        )
        .await,
    );
    assert_eq!(first.fills_parsed, 2);
    assert_eq!(first.fills_inserted, 2);
    assert_eq!(first.fills_skipped_duplicate, 0);

    let second = must(
        import_exchange_statement_csv(
            &store,
            &clock,
            csv.as_bytes(),
            StatementCsvPreset::BinanceSpotHistory,
        )
        .await,
    );
    assert_eq!(second.fills_parsed, 2);
    assert_eq!(second.fills_inserted, 0);
    assert_eq!(second.fills_skipped_duplicate, 2);

    let stored = must(store.load_fills(None, None, None).await);
    assert_eq!(stored.len(), 2);
    assert_ne!(stored[0].id, stored[1].id);
}
