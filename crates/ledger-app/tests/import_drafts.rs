mod assistant_support;

use assistant_support::{
    decimal, demo_access, json_response, text_response, FakeLlmClient, FakeSleeper, Portfolio,
};
use ledger_app::{
    image_mime_type, import_csv, import_csv_with_llm_mapping, import_screenshot, AppError,
    CsvPreset, DatabaseClass, ImportErrorCode, ImportFailure, ImportRowError, ImportRowErrorCode,
    LlmAccess, LlmBillingTier, LlmOperation, LlmPart, PrivacyBlockReason, ProposalBatch,
    ProposalSource, ProposalStatus, ProposalStore, ProposalWarning, ProposalWarningCode,
    WarningAmounts, MAX_CSV_BYTES, MAX_CSV_COLUMNS, MAX_IMAGE_BYTES, MAX_IMPORT_ROWS,
    MAX_LLM_SAMPLE_BYTES, MAX_SCREENSHOT_DRAFTS,
};
use ledger_core::EventType;
use rust_decimal::Decimal;
use serde_json::json;

const ZENITH_CSV: &str =
    "\u{feff}occurred_at,type,asset,quantity,price_usd,amount_usd,fee_usd,note\r\n\
2026-07-01T09:00:00Z,DEPOSIT,,,,500,,first top-up\r\n\
2026-07-02T10:00:00Z,buy,abc,2,12.5,26,0.1,\"made-up, quoted\"\r\n\
\r\n";

const BYBIT_CSV: &str = "Spot Pairs,Order Type,Direction,Filled Value,Filled Price,Filled Quantity,Fees,Fee Currency,Transaction ID,Timestamp (UTC)\n\
ABCUSDT,LIMIT,BUY,40,20,2,0.002,ABC,t-1,2026-07-03 08:15:00\n\
ABCUSDT,MARKET,SELL,21,21,1,0.021,USDT,t-2,2026-07-04 09:30:00\n";

const BINANCE_CSV: &str = "Date(UTC),Pair,Side,Price,Executed,Amount,Fee\n\
2026-07-05 11:00:00,XYZUSDT,BUY,0.5,100XYZ,50USDT,0.01BNB\n";

fn real_free() -> LlmAccess {
    LlmAccess {
        database_class: DatabaseClass::Real,
        billing_tier: LlmBillingTier::Free,
    }
}

fn failure(result: Result<ProposalBatch, AppError>) -> ImportFailure {
    match result {
        Err(AppError::Import(failure)) => failure,
        other => panic!("expected an import failure, got {other:?}"),
    }
}

fn png(extra: usize) -> Vec<u8> {
    let mut bytes = b"\x89PNG\r\n\x1a\n".to_vec();
    bytes.resize(8 + extra, 0);
    bytes
}

async fn pending_batches(portfolio: &Portfolio) -> u32 {
    portfolio
        .ledger
        .count_pending_batches()
        .await
        .unwrap_or_else(|error| panic!("{error:?}"))
}

#[tokio::test]
async fn the_zenith_template_imports_in_auto_and_explicit_mode() {
    for preset in [CsvPreset::Auto, CsvPreset::Zenith] {
        let portfolio = Portfolio::seeded().await;

        let batch = import_csv(
            &portfolio.ledger,
            &portfolio.clock,
            ZENITH_CSV.as_bytes(),
            preset,
        )
        .await
        .unwrap();

        assert_eq!(batch.source, ProposalSource::ImportCsv);
        assert_eq!(batch.status, ProposalStatus::Pending);
        assert_eq!(batch.item_count, 2);
        assert_eq!(batch.warning_count, 1);
        let deposit = &batch.items[0].draft;
        assert_eq!(deposit.event_type, EventType::Deposit);
        assert_eq!(deposit.amount_usd, decimal("500"));
        assert_eq!(deposit.note.as_deref(), Some("first top-up"));
        let buy = &batch.items[1];
        assert_eq!(buy.draft.event_type, EventType::Buy);
        assert_eq!(buy.draft.asset.as_deref(), Some("ABC"));
        assert_eq!(buy.draft.amount_usd, decimal("25"));
        assert_eq!(buy.draft.fee_usd, decimal("0.1"));
        assert_eq!(buy.draft.note.as_deref(), Some("made-up, quoted"));
        assert_eq!(
            buy.warnings,
            vec![ProposalWarning {
                code: ProposalWarningCode::AmountRecomputed,
                asset: None,
                amounts: Some(WarningAmounts {
                    from: decimal("26"),
                    to: decimal("25"),
                }),
                text: None,
            }]
        );
        assert_eq!(
            portfolio.ledger.load_batch(batch.batch_id).await.unwrap(),
            batch.items
        );
    }
}

#[tokio::test]
async fn bybit_and_binance_presets_split_pairs_and_flag_fees_in_other_assets() {
    let portfolio = Portfolio::seeded().await;

    for preset in [CsvPreset::Auto, CsvPreset::Bybit] {
        let bybit = import_csv(
            &portfolio.ledger,
            &portfolio.clock,
            BYBIT_CSV.as_bytes(),
            preset,
        )
        .await
        .unwrap();
        let buy = &bybit.items[0];
        assert_eq!(buy.draft.event_type, EventType::Buy);
        assert_eq!(buy.draft.asset.as_deref(), Some("ABC"));
        assert_eq!(buy.draft.quantity, Some(decimal("2")));
        assert_eq!(buy.draft.amount_usd, decimal("40"));
        assert_eq!(buy.draft.fee_usd, Decimal::ZERO);
        assert_eq!(buy.warnings, vec![ProposalWarning::fee_in_asset("ABC")]);
        let sell = &bybit.items[1];
        assert_eq!(sell.draft.event_type, EventType::Sell);
        assert_eq!(sell.draft.fee_usd, decimal("0.021"));
        assert!(sell.warnings.is_empty());
        assert_eq!(
            sell.draft.occurred_at.to_rfc3339(),
            "2026-07-04T09:30:00+00:00"
        );
    }

    for preset in [CsvPreset::Auto, CsvPreset::Binance] {
        let binance = import_csv(
            &portfolio.ledger,
            &portfolio.clock,
            BINANCE_CSV.as_bytes(),
            preset,
        )
        .await
        .unwrap();
        let buy = &binance.items[0];
        assert_eq!(buy.draft.asset.as_deref(), Some("XYZ"));
        assert_eq!(buy.draft.quantity, Some(decimal("100")));
        assert_eq!(buy.draft.amount_usd, decimal("50"));
        assert_eq!(buy.warnings, vec![ProposalWarning::fee_in_asset("BNB")]);
    }
}

#[tokio::test]
async fn an_explicit_preset_that_does_not_match_is_an_unknown_format() {
    let portfolio = Portfolio::seeded().await;
    let unknown = "When,Kind,Coin\n2026-07-01,BUY,ABC\n";

    for (csv, preset) in [
        (BINANCE_CSV, CsvPreset::Bybit),
        (BYBIT_CSV, CsvPreset::Zenith),
        (ZENITH_CSV, CsvPreset::Binance),
        (unknown, CsvPreset::Auto),
    ] {
        let rejected =
            failure(import_csv(&portfolio.ledger, &portfolio.clock, csv.as_bytes(), preset).await);
        assert_eq!(rejected.code, ImportErrorCode::CsvUnknownFormat);
    }
    assert_eq!(pending_batches(&portfolio).await, 0);
}

#[tokio::test]
async fn invalid_rows_reject_the_whole_file_with_codes_but_no_values() {
    let portfolio = Portfolio::seeded().await;
    let long_note = "n".repeat(501);
    let csv = format!(
        "occurred_at,type,asset,quantity,price_usd,amount_usd,fee_usd,note\n\
yesterday,BUY,ABC,1,2,,,\n\
2026-07-01T00:00:00Z,TELEPORT,ABC,1,2,,,\n\
2026-07-01T00:00:00Z,BUY,a b,1,2,,,\n\
2026-07-01T00:00:00Z,BUY,ABC,1e3,2,,,\n\
2026-07-01T00:00:00Z,BUY,ABC,-777,2,,,\n\
2026-07-01T00:00:00Z,DEPOSIT,,,,9,,{long_note}\n\
2026-07-01T00:00:00Z,BUY,ABC,1,,,,\n\
2026-07-01T00:00:00Z,DEPOSIT,,,,,,\n\
2026-07-01T00:00:00Z,BUY,ABC,3,4,,,fine\n"
    );

    let rejected = failure(
        import_csv(
            &portfolio.ledger,
            &portfolio.clock,
            csv.as_bytes(),
            CsvPreset::Auto,
        )
        .await,
    );

    assert_eq!(rejected.code, ImportErrorCode::CsvRowValidationFailed);
    let column = |name: &str| Some(name.to_string());
    assert_eq!(
        rejected.row_errors,
        vec![
            ImportRowError {
                row: 2,
                column: column("occurred_at"),
                code: ImportRowErrorCode::InvalidDate
            },
            ImportRowError {
                row: 3,
                column: column("type"),
                code: ImportRowErrorCode::InvalidType
            },
            ImportRowError {
                row: 4,
                column: column("asset"),
                code: ImportRowErrorCode::InvalidSymbol
            },
            ImportRowError {
                row: 5,
                column: column("quantity"),
                code: ImportRowErrorCode::InvalidNumber
            },
            ImportRowError {
                row: 6,
                column: column("quantity"),
                code: ImportRowErrorCode::NegativeValue
            },
            ImportRowError {
                row: 7,
                column: column("note"),
                code: ImportRowErrorCode::NoteTooLong
            },
            ImportRowError {
                row: 8,
                column: column("price_usd"),
                code: ImportRowErrorCode::MissingRequiredField
            },
            ImportRowError {
                row: 9,
                column: column("amount_usd"),
                code: ImportRowErrorCode::MissingRequiredField
            },
        ]
    );
    let shown = format!("{rejected:?} {}", AppError::Import(rejected.clone()));
    for raw in ["777", "1e3", "a b", "TELEPORT", "yesterday"] {
        assert!(!shown.contains(raw), "{raw} leaked into {shown}");
    }
    let wire = serde_json::to_value(&rejected).unwrap();
    assert_eq!(wire["code"], "csv_row_validation_failed");
    assert_eq!(wire["row_errors"][0]["code"], "invalid_date");
    assert_eq!(pending_batches(&portfolio).await, 0);
}

#[tokio::test]
async fn files_are_checked_for_size_rows_encoding_and_content_first() {
    let portfolio = Portfolio::seeded().await;
    let header = "occurred_at,type,asset,quantity,price_usd,amount_usd,fee_usd,note\n";
    let row = "2026-07-01T00:00:00Z,DEPOSIT,,,,1,,\n";
    let too_many = format!("{header}{}", row.repeat(MAX_IMPORT_ROWS + 1));
    let at_limit = format!("{header}{}", row.repeat(MAX_IMPORT_ROWS));
    let too_large = vec![b'a'; MAX_CSV_BYTES + 1];
    let not_utf8 = [header.as_bytes(), b"\xff\xfe\n"].concat();

    for (bytes, code) in [
        (too_large.as_slice(), ImportErrorCode::CsvTooLarge),
        (too_many.as_bytes(), ImportErrorCode::CsvTooManyRows),
        (not_utf8.as_slice(), ImportErrorCode::CsvNotUtf8),
        (header.as_bytes(), ImportErrorCode::CsvEmpty),
        (b"".as_slice(), ImportErrorCode::CsvEmpty),
        (b"a,\"open\n".as_slice(), ImportErrorCode::CsvUnknownFormat),
    ] {
        let rejected =
            failure(import_csv(&portfolio.ledger, &portfolio.clock, bytes, CsvPreset::Auto).await);
        assert_eq!(rejected.code, code);
    }
    let accepted = import_csv(
        &portfolio.ledger,
        &portfolio.clock,
        at_limit.as_bytes(),
        CsvPreset::Auto,
    )
    .await
    .unwrap();
    assert_eq!(accepted.item_count, 500);
}

#[tokio::test]
async fn unknown_headers_fall_back_to_a_mapping_from_the_fast_model() {
    let portfolio = Portfolio::seeded().await;
    let rows: String = (1..=8)
        .map(|day| format!("2026-07-0{day} 10:00:00,BUY,ABC,1,{day}\n"))
        .collect();
    let csv = format!("When,Kind,Coin,Qty,Unit Price\n{rows}");
    let client = FakeLlmClient::scripted(vec![json_response(json!({
        "occurred_at": "When", "type": "Kind", "asset": "Coin",
        "quantity": "Qty", "price_usd": "Unit Price"
    }))]);
    let sleeper = FakeSleeper::default();
    let runtime = portfolio.runtime(&client, &sleeper, demo_access());

    let batch = import_csv_with_llm_mapping(
        &portfolio.ledger,
        &portfolio.clock,
        &runtime,
        csv.as_bytes(),
    )
    .await
    .unwrap();

    assert_eq!(batch.item_count, 8);
    assert_eq!(batch.items[7].draft.amount_usd, decimal("8"));
    let requests = client.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].model, "fast-model");
    assert!(requests[0].response_schema.is_some());
    let LlmPart::Text(sample) = &requests[0].messages[0].parts[0] else {
        panic!("expected a text sample");
    };
    assert_eq!(sample.lines().count(), 6);
    assert!(!sample.contains("2026-07-08"));
    let calls = portfolio.llm.calls().unwrap();
    assert_eq!(calls[0].operation, LlmOperation::ImportCsv);

    let bad_mapping = FakeLlmClient::scripted(vec![json_response(json!({
        "occurred_at": "Missing", "type": "Kind", "asset": "Coin"
    }))]);
    let runtime = portfolio.runtime(&bad_mapping, &sleeper, demo_access());
    let rejected = failure(
        import_csv_with_llm_mapping(
            &portfolio.ledger,
            &portfolio.clock,
            &runtime,
            csv.as_bytes(),
        )
        .await,
    );
    assert_eq!(rejected.code, ImportErrorCode::CsvUnknownFormat);
}

#[tokio::test]
async fn known_formats_never_call_the_model_even_when_mapping_is_allowed() {
    let portfolio = Portfolio::seeded().await;
    let client = FakeLlmClient::default();
    let sleeper = FakeSleeper::default();
    let runtime = portfolio.runtime(&client, &sleeper, real_free());

    let batch = import_csv_with_llm_mapping(
        &portfolio.ledger,
        &portfolio.clock,
        &runtime,
        BINANCE_CSV.as_bytes(),
    )
    .await
    .unwrap();

    assert_eq!(batch.item_count, 1);
    assert_eq!(client.call_count(), 0);
}

#[tokio::test]
async fn screenshots_become_pending_proposals_with_structured_warnings() {
    let portfolio = Portfolio::seeded().await;
    let client = FakeLlmClient::scripted(vec![json_response(json!({
        "transactions": [
            {
                "event_type": "BUY", "occurred_at": "2026-07-06T08:00:00Z", "asset": "abc",
                "quantity": "3", "price_usd": "10", "amount_usd": "31", "fee_usd": "0.2",
                "confidence": "high", "ambiguities": []
            },
            {
                "event_type": "SELL", "occurred_at": "2026-07-07T08:00:00Z", "asset": "XYZ",
                "quantity": "5", "price_usd": "2", "confidence": "low",
                "ambiguities": ["date partly hidden"]
            },
            {
                "event_type": "BUY", "occurred_at": "2026-07-07T09:00:00Z", "asset": "XYZ",
                "quantity": "1e9", "price_usd": "2", "confidence": "high"
            }
        ]
    }))]);
    let sleeper = FakeSleeper::default();
    let runtime = portfolio.runtime(&client, &sleeper, demo_access());

    let batch = import_screenshot(&portfolio.ledger, &portfolio.clock, &runtime, &png(64))
        .await
        .unwrap();

    assert_eq!(batch.source, ProposalSource::ImportScreenshot);
    assert_eq!(batch.item_count, 2);
    let buy = &batch.items[0];
    assert_eq!(buy.draft.asset.as_deref(), Some("ABC"));
    assert_eq!(buy.draft.amount_usd, decimal("30"));
    assert_eq!(
        buy.warnings[0],
        ProposalWarning::amount_recomputed(decimal("31"), decimal("30"))
    );
    assert_eq!(buy.warnings[1].code, ProposalWarningCode::Ambiguity);
    let sell = &batch.items[1];
    assert_eq!(sell.draft.amount_usd, decimal("10"));
    let codes: Vec<ProposalWarningCode> =
        sell.warnings.iter().map(|warning| warning.code).collect();
    assert_eq!(
        codes,
        vec![
            ProposalWarningCode::LowConfidence,
            ProposalWarningCode::Ambiguity
        ]
    );
    assert_eq!(sell.warnings[1].text.as_deref(), Some("date partly hidden"));
    let request = &client.requests()[0];
    assert_eq!(request.model, "main-model");
    assert!(matches!(
        &request.messages[0].parts[0],
        LlmPart::Image { mime_type, .. } if mime_type == "image/png"
    ));
    assert_eq!(
        portfolio.llm.calls().unwrap()[0].operation,
        LlmOperation::ImportScreenshot
    );
}

#[tokio::test]
async fn bad_images_are_refused_before_the_model_is_called() {
    let portfolio = Portfolio::seeded().await;
    let client = FakeLlmClient::default();
    let sleeper = FakeSleeper::default();
    let runtime = portfolio.runtime(&client, &sleeper, demo_access());
    let gif = b"GIF89a-not-allowed".to_vec();
    let renamed_text = b"hello, I am a png.txt".to_vec();
    let huge = png(MAX_IMAGE_BYTES);

    for (bytes, code) in [
        (gif, ImportErrorCode::ImageUnsupported),
        (renamed_text, ImportErrorCode::ImageUnsupported),
        (huge, ImportErrorCode::ImageTooLarge),
    ] {
        let rejected =
            failure(import_screenshot(&portfolio.ledger, &portfolio.clock, &runtime, &bytes).await);
        assert_eq!(rejected.code, code);
    }
    assert_eq!(client.call_count(), 0);
    assert_eq!(image_mime_type(b"\xFF\xD8\xFF\xE0rest"), Some("image/jpeg"));
    assert_eq!(image_mime_type(b"RIFF\0\0\0\0WEBPVP8 "), Some("image/webp"));
    assert_eq!(image_mime_type(b"RIFF\0\0\0\0WAVEfmt "), None);
}

#[tokio::test]
async fn screenshots_without_readable_transactions_store_nothing() {
    let portfolio = Portfolio::seeded().await;
    let sleeper = FakeSleeper::default();

    for reply in [
        json_response(json!({ "transactions": [] })),
        text_response("I cannot read this"),
        json_response(json!({ "transactions": [
            { "event_type": "BUY", "occurred_at": "soon", "asset": "ABC", "confidence": "high" }
        ] })),
    ] {
        let client = FakeLlmClient::scripted(vec![reply]);
        let runtime = portfolio.runtime(&client, &sleeper, demo_access());
        let rejected = failure(
            import_screenshot(&portfolio.ledger, &portfolio.clock, &runtime, &png(16)).await,
        );
        assert_eq!(rejected.code, ImportErrorCode::ImageNoTransactions);
    }
    assert_eq!(pending_batches(&portfolio).await, 0);
}

#[tokio::test]
async fn llm_import_paths_are_blocked_for_the_free_tier_on_the_real_ledger() {
    let portfolio = Portfolio::seeded().await;
    let client = FakeLlmClient::scripted(vec![text_response("never")]);
    let sleeper = FakeSleeper::default();
    let runtime = portfolio.runtime(&client, &sleeper, real_free());

    let screenshot =
        import_screenshot(&portfolio.ledger, &portfolio.clock, &runtime, &png(16)).await;
    let mapped = import_csv_with_llm_mapping(
        &portfolio.ledger,
        &portfolio.clock,
        &runtime,
        b"When,Kind,Coin\n2026-07-01,BUY,ABC\n",
    )
    .await;

    for blocked in [screenshot, mapped] {
        assert!(
            matches!(
                blocked,
                Err(AppError::PrivacyBlocked(
                    PrivacyBlockReason::FreeTierOnRealDatabase
                ))
            ),
            "{blocked:?}"
        );
    }
    assert_eq!(client.call_count(), 0);
    assert!(portfolio.llm.calls().unwrap().is_empty());
}

#[tokio::test]
async fn comma_decimals_are_rejected_and_only_strict_thousands_separators_pass() {
    let portfolio = Portfolio::seeded().await;
    let csv = "occurred_at,type,asset,quantity,price_usd,amount_usd,fee_usd,note\n\
2026-07-01T00:00:00Z,BUY,ABC,\"0,5\",2,,,\n\
2026-07-01T00:00:00Z,BUY,ABC,1,\"1,2345\",,,\n\
2026-07-01T00:00:00Z,BUY,ABC,\",,,1,,,0,,,\",2,,,\n\
2026-07-01T00:00:00Z,BUY,ABC,1,\",123\",,,\n\
2026-07-01T00:00:00Z,BUY,ABC,1,\"1,234.5\",,,\n\
2026-07-01T00:00:00Z,BUY,ABC,\"0,001\",2,,,\n\
2026-07-01T00:00:00Z,BUY,ABC,1,\"0,125\",,,\n";

    let rejected = failure(
        import_csv(
            &portfolio.ledger,
            &portfolio.clock,
            csv.as_bytes(),
            CsvPreset::Zenith,
        )
        .await,
    );

    let errors: Vec<(u32, Option<String>, ImportRowErrorCode)> = rejected
        .row_errors
        .iter()
        .map(|error| (error.row, error.column.clone(), error.code))
        .collect();
    let invalid = |row: u32, column: &str| {
        (
            row,
            Some(column.to_string()),
            ImportRowErrorCode::InvalidNumber,
        )
    };
    assert_eq!(
        errors,
        vec![
            invalid(2, "quantity"),
            invalid(3, "price_usd"),
            invalid(4, "quantity"),
            invalid(5, "price_usd"),
            invalid(7, "quantity"),
            invalid(8, "price_usd"),
        ]
    );

    let valid = "occurred_at,type,asset,quantity,price_usd,amount_usd,fee_usd,note\n\
2026-07-01T00:00:00Z,DEPOSIT,,,,\"12,000\",,\n\
2026-07-01T00:00:00Z,BUY,ABC,1,\"1,234.5\",,,\n";
    let batch = import_csv(
        &portfolio.ledger,
        &portfolio.clock,
        valid.as_bytes(),
        CsvPreset::Zenith,
    )
    .await
    .unwrap();
    assert_eq!(batch.items[0].draft.amount_usd, decimal("12000"));
    assert_eq!(batch.items[1].draft.price_usd, Some(decimal("1234.5")));
}

#[tokio::test]
async fn fee_currencies_must_be_valid_symbols() {
    let portfolio = Portfolio::seeded().await;
    let long_symbol = "Z".repeat(200);
    for fee_currency in ["A B", long_symbol.as_str(), "AB\u{7}C"] {
        let csv = format!(
            "Spot Pairs,Direction,Filled Value,Filled Price,Filled Quantity,Fees,Fee Currency,Timestamp (UTC)\n\
ABCUSDT,BUY,40,20,2,0.002,{fee_currency},2026-07-03 08:15:00\n"
        );

        let rejected = failure(
            import_csv(
                &portfolio.ledger,
                &portfolio.clock,
                csv.as_bytes(),
                CsvPreset::Bybit,
            )
            .await,
        );

        assert_eq!(
            rejected.row_errors,
            vec![ImportRowError {
                row: 2,
                column: Some("fee_asset".to_string()),
                code: ImportRowErrorCode::InvalidSymbol,
            }],
            "{fee_currency:?}"
        );
    }
}

#[tokio::test]
async fn files_with_too_many_columns_are_an_unknown_format() {
    let portfolio = Portfolio::seeded().await;
    let wide_header = format!(
        "occurred_at,type,asset,quantity,price_usd,amount_usd,fee_usd,note{}\n",
        ",x".repeat(MAX_CSV_COLUMNS)
    );
    let wide_row = format!(
        "occurred_at,type,asset,quantity,price_usd,amount_usd,fee_usd,note\n\
2026-07-01T00:00:00Z,DEPOSIT,,,,9,,{}\n",
        ",".repeat(1_000_000)
    );

    for csv in [wide_header, wide_row] {
        let rejected = failure(
            import_csv(
                &portfolio.ledger,
                &portfolio.clock,
                csv.as_bytes(),
                CsvPreset::Auto,
            )
            .await,
        );
        assert_eq!(rejected.code, ImportErrorCode::CsvUnknownFormat);
    }
}

#[tokio::test]
async fn the_mapping_sample_sent_to_the_model_is_capped() {
    let portfolio = Portfolio::seeded().await;
    let huge = "q".repeat(200_000);
    let csv =
        format!("When,Kind,Coin,Qty,Unit Price,Memo\n2026-07-01 10:00:00,BUY,ABC,1,2,{huge}\n");
    let client = FakeLlmClient::scripted(vec![json_response(json!({
        "occurred_at": "When", "type": "Kind", "asset": "Coin",
        "quantity": "Qty", "price_usd": "Unit Price"
    }))]);
    let sleeper = FakeSleeper::default();
    let runtime = portfolio.runtime(&client, &sleeper, demo_access());

    import_csv_with_llm_mapping(
        &portfolio.ledger,
        &portfolio.clock,
        &runtime,
        csv.as_bytes(),
    )
    .await
    .unwrap();

    let requests = client.requests();
    let LlmPart::Text(sample) = &requests[0].messages[0].parts[0] else {
        panic!("expected a text sample");
    };
    assert!(sample.len() <= MAX_LLM_SAMPLE_BYTES, "{}", sample.len());
    assert!(sample.starts_with("When,Kind,Coin,Qty,Unit Price,Memo\n"));
}

#[tokio::test]
async fn exchange_units_may_start_with_digits() {
    let portfolio = Portfolio::seeded().await;
    let csv = "Date(UTC),Pair,Side,Price,Executed,Amount,Fee\n\
2026-07-05 11:00:00,1INCHUSDT,BUY,0.5,50 1INCH,25USDT,0.1USDT\n\
2026-07-05 12:00:00,1000PEPEUSDT,BUY,0.01,1001000PEPE,1USDT,0\n";

    let batch = import_csv(
        &portfolio.ledger,
        &portfolio.clock,
        csv.as_bytes(),
        CsvPreset::Binance,
    )
    .await
    .unwrap();

    assert_eq!(batch.items[0].draft.asset.as_deref(), Some("1INCH"));
    assert_eq!(batch.items[0].draft.quantity, Some(decimal("50")));
    assert_eq!(batch.items[1].draft.asset.as_deref(), Some("1000PEPE"));
    assert_eq!(batch.items[1].draft.quantity, Some(decimal("100")));
}

#[tokio::test]
async fn screenshots_beyond_the_item_cap_are_cut_with_an_ambiguity_warning() {
    let portfolio = Portfolio::seeded().await;
    let transactions: Vec<serde_json::Value> = (1..=MAX_SCREENSHOT_DRAFTS + 5)
        .map(|day| {
            json!({
                "event_type": "BUY",
                "occurred_at": format!("2026-07-{:02}T08:00:00Z", day % 28 + 1),
                "asset": "ABC", "quantity": "1", "price_usd": "2", "confidence": "high"
            })
        })
        .collect();
    let client =
        FakeLlmClient::scripted(vec![json_response(json!({ "transactions": transactions }))]);
    let sleeper = FakeSleeper::default();
    let runtime = portfolio.runtime(&client, &sleeper, demo_access());

    let batch = import_screenshot(&portfolio.ledger, &portfolio.clock, &runtime, &png(64))
        .await
        .unwrap();

    assert_eq!(
        usize::try_from(batch.item_count).unwrap(),
        MAX_SCREENSHOT_DRAFTS
    );
    assert_eq!(batch.items.len(), MAX_SCREENSHOT_DRAFTS);
    let warning = &batch.items[0].warnings[0];
    assert_eq!(warning.code, ProposalWarningCode::Ambiguity);
    assert!(
        warning
            .text
            .as_deref()
            .is_some_and(|text| text.starts_with("5 ")),
        "{warning:?}"
    );
    assert!(batch.items[1..].iter().all(|item| item.warnings.is_empty()));
}

#[tokio::test]
async fn zenith_csv_imports_swap_with_optional_columns_and_rejects_swap_without_them() {
    let csv_with_swap =
        "occurred_at,type,asset,quantity,price_usd,amount_usd,fee_usd,note,to_asset,to_quantity\n\
2026-07-01T09:00:00Z,DEPOSIT,,,,1000,,modal,,\n\
2026-07-02T10:00:00Z,swap,eth,1,,2000,4,tukar ke btc,btc,0.02\n\
2026-07-03T11:00:00Z,BUY,abc,2,10,20,0,beli biasa,,\n";

    for preset in [CsvPreset::Auto, CsvPreset::Zenith] {
        let portfolio = Portfolio::seeded().await;
        let batch = import_csv(
            &portfolio.ledger,
            &portfolio.clock,
            csv_with_swap.as_bytes(),
            preset,
        )
        .await
        .unwrap();

        assert_eq!(batch.item_count, 3);
        let swap = &batch.items[1].draft;
        assert_eq!(swap.event_type, EventType::Swap);
        assert_eq!(swap.asset.as_deref(), Some("ETH"));
        assert_eq!(swap.quantity, Some(decimal("1")));
        assert_eq!(swap.price_usd, None);
        assert_eq!(swap.amount_usd, decimal("2000"));
        assert_eq!(swap.fee_usd, decimal("4"));
        assert_eq!(swap.to_asset.as_deref(), Some("BTC"));
        assert_eq!(swap.to_quantity, Some(decimal("0.02")));
        assert_eq!(batch.items[2].draft.to_asset, None);
        assert_eq!(batch.items[2].draft.to_quantity, None);
    }

    let legacy_csv_with_swap =
        "occurred_at,type,asset,quantity,price_usd,amount_usd,fee_usd,note\n\
2026-07-02T10:00:00Z,SWAP,ETH,1,,2000,4,tanpa kolom tujuan\n";
    let portfolio = Portfolio::seeded().await;
    let rejected = failure(
        import_csv(
            &portfolio.ledger,
            &portfolio.clock,
            legacy_csv_with_swap.as_bytes(),
            CsvPreset::Auto,
        )
        .await,
    );
    assert_eq!(rejected.code, ImportErrorCode::CsvRowValidationFailed);
    assert_eq!(
        rejected.row_errors,
        vec![
            ImportRowError {
                row: 2,
                column: Some("to_quantity".to_string()),
                code: ImportRowErrorCode::MissingRequiredField,
            },
            ImportRowError {
                row: 2,
                column: Some("to_asset".to_string()),
                code: ImportRowErrorCode::MissingRequiredField,
            },
        ]
    );
    assert_eq!(pending_batches(&portfolio).await, 0);
}
