use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use ledger_core::{trade_amount, USD_DECIMAL_PLACES};
use rust_decimal::{Decimal, RoundingStrategy};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::canonical::{canonical_json, hex, keccak};
use crate::exchange::{
    record_coverage, sanitize_raw, validate_fill, AccountScope, ExchangeFill, ExchangeFillStore,
    ExchangeId, ExchangeSyncCursor, FillKind, IngestChannel, SyncStream, TradeSide,
};
use crate::import_drafts::{
    cell, find_column, import_error, normalize_header, parse_amount, parse_records,
    parse_timestamp, row_error, split_unit, spreadsheet_row, USD_QUOTES, UTF8_BOM,
};
use crate::market::validate_asset_symbol;
use crate::{AppError, Clock, ImportErrorCode, ImportFailure, ImportRowError, ImportRowErrorCode};

pub const MAX_STATEMENT_CSV_BYTES: usize = 10 * 1024 * 1024;
pub const MAX_STATEMENT_CSV_ROWS: usize = 20_000;

const MAX_REPORTED_ROW_ERRORS: usize = 100;
const MAX_RAW_GROUP_ROWS: usize = 8;
const ROW_ID_DOMAIN: &[u8] = b"zenith:exchange_csv:v1";
const QUOTE_SUFFIXES: [&str; 14] = [
    "FDUSD", "USDT", "USDC", "BUSD", "TUSD", "USD", "DAI", "BTC", "ETH", "BNB", "EUR", "TRY",
    "BRL", "MNT",
];
const FORMULA_PREFIXES: [char; 4] = ['=', '+', '-', '@'];
const PII_HEADERS: [&str; 3] = ["user_id", "uid", "account_id"];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StatementCsvPreset {
    #[default]
    Auto,
    BybitSpotHistory,
    BybitUtaTransactionLog,
    BinanceSpotHistory,
    BinanceAllStatements,
}

impl StatementCsvPreset {
    pub fn exchange(self) -> Option<ExchangeId> {
        match self {
            Self::Auto => None,
            Self::BybitSpotHistory | Self::BybitUtaTransactionLog => Some(ExchangeId::Bybit),
            Self::BinanceSpotHistory | Self::BinanceAllStatements => Some(ExchangeId::Binance),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedStatement {
    pub preset: StatementCsvPreset,
    pub exchange: ExchangeId,
    pub rows_read: u32,
    pub fills: Vec<ExchangeFill>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatementImportReport {
    pub preset: StatementCsvPreset,
    pub exchange: ExchangeId,
    pub rows_read: u32,
    pub fills_parsed: u32,
    pub fills_inserted: u64,
    pub fills_skipped_duplicate: u64,
    pub synced_from: Option<DateTime<Utc>>,
    pub synced_to: Option<DateTime<Utc>>,
}

struct StatementTable {
    headers: Vec<String>,
    rows: Vec<Vec<String>>,
}

fn read_statement(bytes: &[u8]) -> Result<StatementTable, AppError> {
    if bytes.len() > MAX_STATEMENT_CSV_BYTES {
        return Err(import_error(ImportErrorCode::CsvTooLarge));
    }
    let text = std::str::from_utf8(bytes).map_err(|_| import_error(ImportErrorCode::CsvNotUtf8))?;
    let text = text.strip_prefix(UTF8_BOM).unwrap_or(text);
    let mut records = parse_records(text, MAX_STATEMENT_CSV_ROWS).map_err(import_error)?;
    if records.len() < 2 {
        return Err(import_error(ImportErrorCode::CsvEmpty));
    }
    let headers = records
        .remove(0)
        .iter()
        .map(|header| normalize_header(header))
        .collect();
    Ok(StatementTable {
        headers,
        rows: records,
    })
}

struct BybitSpotColumns {
    occurred_at: usize,
    pair: usize,
    side: usize,
    quantity: usize,
    price: usize,
    value: Option<usize>,
    fee: Option<usize>,
    fee_asset: Option<usize>,
    order_id: Option<usize>,
    trade_id: usize,
}

struct BybitLogColumns {
    occurred_at: usize,
    currency: usize,
    contract: Option<usize>,
    kind: usize,
    direction: Option<usize>,
    quantity: Option<usize>,
    price: Option<usize>,
    fee: Option<usize>,
    change: usize,
    order_id: Option<usize>,
    trade_id: Option<usize>,
}

struct BinanceSpotColumns {
    occurred_at: usize,
    pair: usize,
    side: usize,
    price: usize,
    executed: usize,
    amount: Option<usize>,
    fee: Option<usize>,
    fee_asset: Option<usize>,
}

struct BinanceStatementColumns {
    occurred_at: usize,
    account: usize,
    operation: usize,
    coin: usize,
    change: usize,
}

const ORDER_ID_HEADERS: [&str; 4] = ["order id", "order no.", "order no", "orderid"];

fn bybit_spot_columns(headers: &[String]) -> Option<BybitSpotColumns> {
    let column = |names: &[&str]| find_column(headers, names);
    Some(BybitSpotColumns {
        occurred_at: column(&[
            "timestamp (utc)",
            "filled time",
            "filled time(utc)",
            "trade time",
            "trade time(utc)",
            "time(utc)",
        ])?,
        pair: column(&["spot pairs", "symbol", "pair"])?,
        side: column(&["direction", "side"])?,
        quantity: column(&["filled quantity", "filled qty", "exec qty", "quantity"])?,
        price: column(&["filled price", "exec price", "price"])?,
        value: column(&["filled value", "order value", "exec value", "value"]),
        fee: column(&["fees", "trading fee", "fee", "exec fee"]),
        fee_asset: column(&["fee currency", "fee coin", "fee asset"]),
        order_id: column(&ORDER_ID_HEADERS),
        trade_id: column(&[
            "trade id",
            "transaction id",
            "exec id",
            "execution id",
            "tradeid",
        ])?,
    })
}

fn bybit_log_columns(headers: &[String]) -> Option<BybitLogColumns> {
    let column = |names: &[&str]| find_column(headers, names);
    Some(BybitLogColumns {
        occurred_at: column(&["time(utc)", "time (utc)", "timestamp (utc)"])?,
        currency: column(&["currency", "coin"])?,
        contract: column(&["contract", "spot pairs", "symbol"]),
        kind: column(&["type"])?,
        direction: column(&["direction", "side"]),
        quantity: column(&["quantity", "qty"]),
        price: column(&["filled price", "trade price"]),
        fee: column(&["fee paid", "fee"]),
        change: column(&["change"])?,
        order_id: column(&ORDER_ID_HEADERS),
        trade_id: column(&["trade id", "tradeid"]),
    })
}

fn binance_spot_columns(headers: &[String]) -> Option<BinanceSpotColumns> {
    let column = |names: &[&str]| find_column(headers, names);
    Some(BinanceSpotColumns {
        occurred_at: column(&["date(utc)", "date (utc)", "date"])?,
        pair: column(&["pair", "market", "symbol"])?,
        side: column(&["side", "type"])?,
        price: column(&["price"])?,
        executed: column(&["executed", "filled"])?,
        amount: column(&["amount", "total"]),
        fee: column(&["fee"]),
        fee_asset: column(&["fee coin", "fee asset"]),
    })
}

fn binance_statement_columns(headers: &[String]) -> Option<BinanceStatementColumns> {
    let column = |names: &[&str]| find_column(headers, names);
    Some(BinanceStatementColumns {
        occurred_at: column(&["utc_time", "utc time"])?,
        account: column(&["account"])?,
        operation: column(&["operation"])?,
        coin: column(&["coin"])?,
        change: column(&["change"])?,
    })
}

fn detect_preset(headers: &[String]) -> Option<StatementCsvPreset> {
    if binance_statement_columns(headers).is_some() {
        Some(StatementCsvPreset::BinanceAllStatements)
    } else if bybit_log_columns(headers).is_some() {
        Some(StatementCsvPreset::BybitUtaTransactionLog)
    } else if bybit_spot_columns(headers).is_some() {
        Some(StatementCsvPreset::BybitSpotHistory)
    } else if binance_spot_columns(headers).is_some() {
        Some(StatementCsvPreset::BinanceSpotHistory)
    } else {
        None
    }
}

fn unknown_format() -> AppError {
    import_error(ImportErrorCode::CsvUnknownFormat)
}

struct RowContext<'a> {
    headers: &'a [String],
    imported_at: DateTime<Utc>,
    exchange: ExchangeId,
    seen_rows: BTreeMap<String, u32>,
}

fn is_pii_header(header: &str) -> bool {
    let normalized: String = header
        .trim()
        .to_lowercase()
        .chars()
        .map(|character| {
            if character.is_whitespace() || character == '-' {
                '_'
            } else {
                character
            }
        })
        .collect();
    PII_HEADERS.contains(&normalized.as_str())
}

impl RowContext<'_> {
    fn row_object(&self, row: &[String]) -> Map<String, Value> {
        self.headers
            .iter()
            .enumerate()
            .filter(|(_, header)| !header.is_empty() && !is_pii_header(header))
            .map(|(index, header)| {
                let value = row.get(index).map_or("", |value| value.trim());
                (header.clone(), Value::String(value.to_string()))
            })
            .collect()
    }

    fn hashed_id(&mut self, canonical: &Value) -> String {
        let text = canonical_json(canonical);
        let ord = self.seen_rows.entry(text.clone()).or_insert(0);
        let current = *ord;
        *ord = ord.saturating_add(1);
        let digest = keccak(&[
            ROW_ID_DOMAIN,
            self.exchange.as_code().as_bytes(),
            text.as_bytes(),
            &current.to_be_bytes(),
        ]);
        format!("csv:{}:{}", self.exchange.as_code(), hex(&digest))
    }
}

#[allow(clippy::too_many_arguments)]
fn base_fill(
    context: &RowContext<'_>,
    id: String,
    account_scope: AccountScope,
    kind: FillKind,
    occurred_at: DateTime<Utc>,
    asset: String,
    quantity: Decimal,
    raw: &Value,
) -> ExchangeFill {
    ExchangeFill {
        id,
        exchange: context.exchange,
        ingest_channel: IngestChannel::Csv,
        account_scope,
        kind,
        external_order_id: None,
        external_exec_id: None,
        occurred_at,
        asset,
        quote_asset: None,
        side: None,
        quantity,
        price_usd: None,
        amount_usd: None,
        fee: Decimal::ZERO,
        fee_asset: None,
        raw: sanitize_raw(raw),
        imported_at: context.imported_at,
    }
}

type RowResult<T> = Result<T, ImportRowError>;

fn label<'a>(row: &'a [String], column: usize, header: &str, number: u32) -> RowResult<&'a str> {
    let text = cell(row, Some(column)).ok_or_else(|| {
        row_error(
            number,
            Some(header),
            ImportRowErrorCode::MissingRequiredField,
        )
    })?;
    if text.starts_with(FORMULA_PREFIXES) || text.chars().any(char::is_control) {
        return Err(row_error(
            number,
            Some(header),
            ImportRowErrorCode::InvalidType,
        ));
    }
    Ok(text)
}

fn optional_label<'a>(
    row: &'a [String],
    column: Option<usize>,
    header: &str,
    number: u32,
) -> RowResult<Option<&'a str>> {
    match column.and_then(|index| cell(row, Some(index)).map(|_| index)) {
        Some(index) => label(row, index, header, number).map(Some),
        None => Ok(None),
    }
}

fn symbol(text: &str, header: &str, number: u32) -> RowResult<String> {
    let symbol = text.trim().to_uppercase();
    validate_asset_symbol(&symbol)
        .map_err(|_| row_error(number, Some(header), ImportRowErrorCode::InvalidSymbol))?;
    Ok(symbol)
}

fn timestamp(row: &[String], column: usize, header: &str, number: u32) -> RowResult<DateTime<Utc>> {
    let text = cell(row, Some(column)).ok_or_else(|| {
        row_error(
            number,
            Some(header),
            ImportRowErrorCode::MissingRequiredField,
        )
    })?;
    parse_timestamp(text)
        .ok_or_else(|| row_error(number, Some(header), ImportRowErrorCode::InvalidDate))
}

fn unsigned(text: &str, header: &str, number: u32) -> RowResult<Decimal> {
    parse_amount(text).map_err(|code| row_error(number, Some(header), code))
}

fn positive(value: Decimal, header: &str, number: u32) -> RowResult<Decimal> {
    if value > Decimal::ZERO {
        Ok(value)
    } else {
        Err(row_error(
            number,
            Some(header),
            ImportRowErrorCode::InvalidNumber,
        ))
    }
}

fn has_exponent(text: &str) -> bool {
    let characters: Vec<char> = text.trim().chars().collect();
    characters.iter().enumerate().any(|(index, character)| {
        let after_digit = index
            .checked_sub(1)
            .and_then(|previous| characters.get(previous))
            .is_some_and(char::is_ascii_digit);
        let exponent_digit = match characters.get(index + 1) {
            Some('+' | '-') => characters.get(index + 2),
            next => next,
        };
        matches!(character, 'e' | 'E')
            && after_digit
            && exponent_digit.is_some_and(char::is_ascii_digit)
    })
}

struct FeeColumns<'a> {
    fee: Option<usize>,
    fee_asset: Option<usize>,
    fee_asset_header: &'a str,
}

fn fee_of(
    row: &[String],
    columns: FeeColumns<'_>,
    candidates: &[String],
    inferred: String,
    number: u32,
) -> RowResult<(Decimal, String)> {
    let explicit = optional_label(row, columns.fee_asset, columns.fee_asset_header, number)?
        .map(|text| symbol(text, columns.fee_asset_header, number))
        .transpose()?;
    let Some(text) = cell(row, columns.fee) else {
        return Ok((Decimal::ZERO, explicit.unwrap_or(inferred)));
    };
    if has_exponent(text) {
        return Err(row_error(
            number,
            Some("fee"),
            ImportRowErrorCode::InvalidNumber,
        ));
    }
    let (value, unit) = split_unit(text, candidates);
    let unit = unit.map(|unit| symbol(&unit, "fee", number)).transpose()?;
    let asset = match (explicit, unit) {
        (Some(expected), Some(unit)) if unit != expected => {
            return Err(row_error(
                number,
                Some("fee"),
                ImportRowErrorCode::InvalidNumber,
            ));
        }
        (Some(expected), _) => expected,
        (None, Some(unit)) => unit,
        (None, None) => inferred,
    };
    Ok((unsigned(value, "fee", number)?, asset))
}

fn unit_number(
    text: &str,
    candidates: &[String],
    expected: &str,
    header: &str,
    number: u32,
) -> RowResult<Decimal> {
    if has_exponent(text) {
        return Err(row_error(
            number,
            Some(header),
            ImportRowErrorCode::InvalidNumber,
        ));
    }
    let (value, unit) = split_unit(text, candidates);
    if unit.as_deref().is_some_and(|unit| unit != expected) {
        return Err(row_error(
            number,
            Some(header),
            ImportRowErrorCode::InvalidNumber,
        ));
    }
    unsigned(value, header, number)
}

fn signed(text: &str, header: &str, number: u32) -> RowResult<Decimal> {
    let trimmed = text.trim();
    match trimmed.strip_prefix('-') {
        Some(rest) => unsigned(rest, header, number).map(|value| -value),
        None => unsigned(trimmed, header, number),
    }
}

fn required_number(row: &[String], column: usize, header: &str, number: u32) -> RowResult<Decimal> {
    let text = cell(row, Some(column)).ok_or_else(|| {
        row_error(
            number,
            Some(header),
            ImportRowErrorCode::MissingRequiredField,
        )
    })?;
    unsigned(text, header, number)
}

fn side_of(text: &str, header: &str, number: u32) -> RowResult<TradeSide> {
    match text.trim().to_uppercase().as_str() {
        "BUY" => Ok(TradeSide::Buy),
        "SELL" => Ok(TradeSide::Sell),
        _ => Err(row_error(
            number,
            Some(header),
            ImportRowErrorCode::InvalidType,
        )),
    }
}

fn is_usd_quote(asset: &str) -> bool {
    USD_QUOTES.contains(&asset)
}

fn compact_pair(text: &str, header: &str, number: u32) -> RowResult<String> {
    let compact: String = text
        .trim()
        .to_uppercase()
        .chars()
        .filter(|character| !matches!(character, '/' | '-' | '_' | ' '))
        .collect();
    if compact.is_empty() || !compact.chars().all(char::is_alphanumeric) {
        return Err(row_error(
            number,
            Some(header),
            ImportRowErrorCode::InvalidSymbol,
        ));
    }
    Ok(compact)
}

fn split_pair(pair: &str, header: &str, number: u32) -> RowResult<(String, String)> {
    QUOTE_SUFFIXES
        .iter()
        .filter_map(|quote| {
            let base = pair.strip_suffix(quote)?;
            (!base.is_empty()).then(|| (base.to_string(), (*quote).to_string()))
        })
        .find(|(base, _)| validate_asset_symbol(base).is_ok())
        .ok_or_else(|| row_error(number, Some(header), ImportRowErrorCode::InvalidSymbol))
}

fn round_usd(value: Decimal) -> Decimal {
    value.round_dp_with_strategy(USD_DECIMAL_PLACES, RoundingStrategy::MidpointNearestEven)
}

fn round_quantity(value: Decimal) -> Decimal {
    value.round_dp_with_strategy(
        ledger_core::QUANTITY_DECIMAL_PLACES,
        RoundingStrategy::MidpointNearestEven,
    )
}

fn amount_of(quantity: Decimal, price: Decimal, header: &str, number: u32) -> RowResult<Decimal> {
    trade_amount(quantity, price)
        .ok_or_else(|| row_error(number, Some(header), ImportRowErrorCode::InvalidNumber))
}

fn inferred_fee_asset(side: TradeSide, base: &str, quote: &str) -> String {
    match side {
        TradeSide::Buy => base.to_string(),
        TradeSide::Sell => quote.to_string(),
    }
}

struct TradeInput {
    id: String,
    account_scope: AccountScope,
    occurred_at: DateTime<Utc>,
    base: String,
    quote: String,
    side: TradeSide,
    quantity: Decimal,
    price: Decimal,
    quote_quantity: Decimal,
    fee: Decimal,
    fee_asset: Option<String>,
    order_id: Option<String>,
    exec_id: Option<String>,
}

fn trade_fills(context: &RowContext<'_>, input: TradeInput, raw: &Value) -> Vec<ExchangeFill> {
    if is_usd_quote(&input.quote) {
        let mut fill = base_fill(
            context,
            input.id,
            input.account_scope,
            FillKind::Trade,
            input.occurred_at,
            input.base,
            input.quantity,
            raw,
        );
        fill.quote_asset = Some(input.quote);
        fill.side = Some(input.side);
        fill.price_usd = Some(round_usd(input.price));
        fill.amount_usd = Some(round_usd(input.quote_quantity));
        fill.fee = input.fee;
        fill.fee_asset = input.fee_asset.filter(|_| !input.fee.is_zero());
        fill.external_order_id = input.order_id;
        fill.external_exec_id = input.exec_id;
        return vec![fill];
    }
    let (out_asset, out_quantity, in_asset, in_quantity) = match input.side {
        TradeSide::Buy => (
            input.quote.clone(),
            input.quote_quantity,
            input.base.clone(),
            input.quantity,
        ),
        TradeSide::Sell => (
            input.base.clone(),
            input.quantity,
            input.quote.clone(),
            input.quote_quantity,
        ),
    };
    let order_id = input
        .order_id
        .clone()
        .or_else(|| Some(input.id.chars().take(120).collect()));
    let legs = [
        (
            format!("{}:out", input.id),
            out_asset,
            out_quantity,
            TradeSide::Sell,
        ),
        (
            format!("{}:in", input.id),
            in_asset,
            in_quantity,
            TradeSide::Buy,
        ),
    ];
    let fee_leg = input
        .fee_asset
        .as_deref()
        .and_then(|asset| legs.iter().position(|leg| leg.1 == asset))
        .unwrap_or(1);
    legs.into_iter()
        .enumerate()
        .map(|(index, (id, asset, quantity, side))| {
            let mut fill = base_fill(
                context,
                id,
                input.account_scope,
                FillKind::Convert,
                input.occurred_at,
                asset,
                round_quantity(quantity),
                raw,
            );
            fill.side = Some(side);
            fill.external_order_id = order_id.clone();
            fill.external_exec_id = input.exec_id.clone();
            if index == fee_leg && !input.fee.is_zero() {
                fill.fee = input.fee;
                fill.fee_asset = input.fee_asset.clone();
            }
            fill
        })
        .collect()
}

fn external_id(text: Option<&str>) -> Option<String> {
    text.map(str::trim)
        .filter(|value| !value.is_empty() && value.chars().count() <= 120)
        .map(str::to_string)
}

fn parse_bybit_spot(
    context: &mut RowContext<'_>,
    columns: &BybitSpotColumns,
    row: &[String],
    number: u32,
) -> RowResult<Vec<ExchangeFill>> {
    let occurred_at = timestamp(row, columns.occurred_at, "time", number)?;
    let pair = compact_pair(
        label(row, columns.pair, "symbol", number)?,
        "symbol",
        number,
    )?;
    let (base, quote) = split_pair(&pair, "symbol", number)?;
    let side = side_of(label(row, columns.side, "side", number)?, "side", number)?;
    let candidates = [base.clone(), quote.clone()];
    let quantity_text = cell(row, Some(columns.quantity)).ok_or_else(|| {
        row_error(
            number,
            Some("quantity"),
            ImportRowErrorCode::MissingRequiredField,
        )
    })?;
    let quantity = positive(
        unit_number(quantity_text, &candidates, &base, "quantity", number)?,
        "quantity",
        number,
    )?;
    let price_text = cell(row, Some(columns.price)).ok_or_else(|| {
        row_error(
            number,
            Some("price"),
            ImportRowErrorCode::MissingRequiredField,
        )
    })?;
    let price = positive(
        unit_number(price_text, &candidates, &quote, "price", number)?,
        "price",
        number,
    )?;
    let quote_quantity = match cell(row, columns.value) {
        Some(text) => unit_number(text, &candidates, &quote, "value", number)?,
        None => amount_of(quantity, price, "value", number)?,
    };
    let (fee, fee_asset) = fee_of(
        row,
        FeeColumns {
            fee: columns.fee,
            fee_asset: columns.fee_asset,
            fee_asset_header: "fee currency",
        },
        &candidates,
        inferred_fee_asset(side, &base, &quote),
        number,
    )?;
    let fee_asset = Some(fee_asset);
    let trade_id = external_id(Some(label(row, columns.trade_id, "trade id", number)?))
        .ok_or_else(|| row_error(number, Some("trade id"), ImportRowErrorCode::InvalidType))?;
    let raw = Value::Object(context.row_object(row));
    Ok(trade_fills(
        context,
        TradeInput {
            id: format!("bybit:exec:{trade_id}"),
            account_scope: AccountScope::Unified,
            occurred_at,
            base,
            quote,
            side,
            quantity,
            price,
            quote_quantity,
            fee,
            fee_asset,
            order_id: external_id(optional_label(row, columns.order_id, "order id", number)?),
            exec_id: Some(trade_id),
        },
        &raw,
    ))
}

struct LogRow {
    number: u32,
    occurred_at: DateTime<Utc>,
    currency: String,
    contract: Option<String>,
    kind: String,
    direction: Option<TradeSide>,
    quantity: Option<Decimal>,
    price: Option<Decimal>,
    fee: Decimal,
    change: Decimal,
    order_id: Option<String>,
    trade_id: Option<String>,
    raw: Map<String, Value>,
}

fn read_log_row(
    context: &RowContext<'_>,
    columns: &BybitLogColumns,
    row: &[String],
    number: u32,
) -> RowResult<LogRow> {
    let occurred_at = timestamp(row, columns.occurred_at, "time(utc)", number)?;
    let currency = symbol(
        label(row, columns.currency, "currency", number)?,
        "currency",
        number,
    )?;
    let contract = optional_label(row, columns.contract, "contract", number)?
        .map(|text| compact_pair(text, "contract", number))
        .transpose()?;
    let kind = label(row, columns.kind, "type", number)?
        .trim()
        .to_uppercase()
        .replace(' ', "_");
    let direction = optional_label(row, columns.direction, "direction", number)?
        .map(|text| side_of(text, "direction", number))
        .transpose()?;
    let optional_number = |column: Option<usize>, header: &str| {
        cell(row, column)
            .map(|text| unsigned(text, header, number))
            .transpose()
    };
    let quantity = optional_number(columns.quantity, "quantity")?;
    let price = optional_number(columns.price, "filled price")?;
    let fee = cell(row, columns.fee)
        .map(|text| signed(text, "fee paid", number).map(|value| value.abs()))
        .transpose()?
        .unwrap_or(Decimal::ZERO);
    let change_text = cell(row, Some(columns.change)).ok_or_else(|| {
        row_error(
            number,
            Some("change"),
            ImportRowErrorCode::MissingRequiredField,
        )
    })?;
    Ok(LogRow {
        number,
        occurred_at,
        currency,
        contract,
        kind,
        direction,
        quantity,
        price,
        fee,
        change: signed(change_text, "change", number)?,
        order_id: external_id(optional_label(row, columns.order_id, "order id", number)?),
        trade_id: external_id(optional_label(row, columns.trade_id, "trade id", number)?),
        raw: context.row_object(row),
    })
}

fn log_trade_fills(context: &mut RowContext<'_>, rows: &[LogRow]) -> RowResult<Vec<ExchangeFill>> {
    let first = rows
        .first()
        .ok_or_else(|| row_error(0, Some("type"), ImportRowErrorCode::InvalidEvent))?;
    let number = first.number;
    let contract = rows
        .iter()
        .find_map(|row| row.contract.clone())
        .ok_or_else(|| {
            row_error(
                number,
                Some("contract"),
                ImportRowErrorCode::MissingRequiredField,
            )
        })?;
    let base_row = rows
        .iter()
        .filter(|row| contract.starts_with(&row.currency) && contract.len() > row.currency.len())
        .max_by_key(|row| row.currency.len())
        .ok_or_else(|| row_error(number, Some("currency"), ImportRowErrorCode::InvalidSymbol))?;
    let base = base_row.currency.clone();
    let quote = contract
        .strip_prefix(&base)
        .map(str::to_string)
        .filter(|quote| validate_asset_symbol(quote).is_ok())
        .ok_or_else(|| row_error(number, Some("contract"), ImportRowErrorCode::InvalidSymbol))?;
    let side = match base_row.direction {
        Some(side) => side,
        None if base_row.change.is_sign_negative() => TradeSide::Sell,
        None => TradeSide::Buy,
    };
    let fee_row = rows.iter().find(|row| !row.fee.is_zero());
    let fee = fee_row.map_or(Decimal::ZERO, |row| row.fee);
    let fee_asset = fee_row.map(|row| row.currency.clone());
    let quantity = match base_row.quantity {
        Some(quantity) => quantity,
        None if side == TradeSide::Buy && fee_asset.as_deref() == Some(base.as_str()) => {
            base_row.change.abs().checked_add(fee).ok_or_else(|| {
                row_error(number, Some("change"), ImportRowErrorCode::InvalidNumber)
            })?
        }
        None => base_row.change.abs(),
    };
    let price = match base_row
        .price
        .or_else(|| rows.iter().find_map(|row| row.price))
    {
        Some(price) => price,
        None => {
            let quote_change = rows
                .iter()
                .find(|row| row.currency == quote)
                .map(|row| row.change.abs())
                .ok_or_else(|| {
                    row_error(
                        number,
                        Some("filled price"),
                        ImportRowErrorCode::MissingRequiredField,
                    )
                })?;
            quote_change
                .checked_div(quantity)
                .map(round_usd)
                .ok_or_else(|| {
                    row_error(number, Some("quantity"), ImportRowErrorCode::InvalidNumber)
                })?
        }
    };
    let quote_quantity = amount_of(quantity, price, "quantity", number)?;
    let raw_rows: Vec<Value> = rows
        .iter()
        .take(MAX_RAW_GROUP_ROWS)
        .map(|row| Value::Object(row.raw.clone()))
        .collect();
    let mut raw = Map::new();
    raw.insert("rows".to_string(), Value::Array(raw_rows));
    let raw = Value::Object(raw);
    let trade_id = rows.iter().find_map(|row| row.trade_id.clone());
    let id = match &trade_id {
        Some(trade_id) => format!("bybit:exec:{trade_id}"),
        None => context.hashed_id(&raw),
    };
    Ok(trade_fills(
        context,
        TradeInput {
            id,
            account_scope: AccountScope::Unified,
            occurred_at: rows
                .iter()
                .map(|row| row.occurred_at)
                .min()
                .unwrap_or(first.occurred_at),
            base,
            quote,
            side,
            quantity,
            price,
            quote_quantity,
            fee,
            fee_asset,
            order_id: rows.iter().find_map(|row| row.order_id.clone()),
            exec_id: trade_id,
        },
        &raw,
    ))
}

fn log_single_fill(context: &mut RowContext<'_>, row: &LogRow) -> ExchangeFill {
    let raw = Value::Object(row.raw.clone());
    let id = context.hashed_id(&raw);
    let (kind, side) = match row.kind.as_str() {
        "TRANSFER_IN" | "TRANSFER_OUT" => (FillKind::InternalTransfer, None),
        "CURRENCY_BUY" => (FillKind::Convert, Some(TradeSide::Buy)),
        "CURRENCY_SELL" => (FillKind::Convert, Some(TradeSide::Sell)),
        "DEPOSIT" => (FillKind::Deposit, None),
        "WITHDRAW" | "WITHDRAWAL" => (FillKind::Withdraw, None),
        "AIRDROP" | "BONUS" | "DISTRIBUTION" | "AIRDROP_ASSETS" => (FillKind::Distribution, None),
        _ => (FillKind::Other, None),
    };
    let mut fill = base_fill(
        context,
        id,
        AccountScope::Unified,
        kind,
        row.occurred_at,
        row.currency.clone(),
        row.change.abs(),
        &raw,
    );
    fill.side = side;
    fill.external_order_id = row.order_id.clone();
    if !row.fee.is_zero() {
        fill.fee = row.fee;
        fill.fee_asset = Some(row.currency.clone());
    }
    if matches!(kind, FillKind::Deposit | FillKind::Withdraw) && is_usd_quote(&row.currency) {
        fill.amount_usd = Some(round_usd(row.change.abs()));
    }
    fill
}

fn parse_bybit_log(
    context: &mut RowContext<'_>,
    columns: &BybitLogColumns,
    rows: &[Vec<String>],
    errors: &mut Vec<ImportRowError>,
) -> Vec<ExchangeFill> {
    let mut fills = Vec::new();
    let mut trades: BTreeMap<String, Vec<LogRow>> = BTreeMap::new();
    let mut trade_order: Vec<String> = Vec::new();
    for (index, row) in rows.iter().enumerate() {
        let number = spreadsheet_row(index);
        let parsed = match read_log_row(context, columns, row, number) {
            Ok(parsed) => parsed,
            Err(error) => {
                errors.push(error);
                continue;
            }
        };
        if parsed.kind == "TRADE" {
            let key = match (&parsed.trade_id, &parsed.order_id) {
                (Some(trade_id), _) => format!("trade:{trade_id}"),
                (None, Some(order_id)) => {
                    format!("order:{order_id}:{}", parsed.occurred_at.timestamp())
                }
                (None, None) => format!(
                    "time:{}:{}",
                    parsed.occurred_at.timestamp(),
                    parsed.contract.clone().unwrap_or_default()
                ),
            };
            if !trades.contains_key(&key) {
                trade_order.push(key.clone());
            }
            trades.entry(key).or_default().push(parsed);
        } else {
            fills.push(log_single_fill(context, &parsed));
        }
    }
    for key in trade_order {
        if let Some(group) = trades.get(&key) {
            match log_trade_fills(context, group) {
                Ok(parsed) => fills.extend(parsed),
                Err(error) => errors.push(error),
            }
        }
    }
    fills
}

fn parse_binance_spot(
    context: &mut RowContext<'_>,
    columns: &BinanceSpotColumns,
    row: &[String],
    number: u32,
) -> RowResult<Vec<ExchangeFill>> {
    let occurred_at = timestamp(row, columns.occurred_at, "date(utc)", number)?;
    let pair = compact_pair(label(row, columns.pair, "pair", number)?, "pair", number)?;
    let side = side_of(label(row, columns.side, "side", number)?, "side", number)?;
    let executed_text = cell(row, Some(columns.executed)).ok_or_else(|| {
        row_error(
            number,
            Some("executed"),
            ImportRowErrorCode::MissingRequiredField,
        )
    })?;
    let (base, quote) = binance_pair(&pair, executed_text, number)?;
    let candidates = [base.clone(), quote.clone()];
    let (executed_number, executed_unit) = split_unit(executed_text, &candidates);
    if executed_unit.as_deref().is_some_and(|unit| unit != base) {
        return Err(row_error(
            number,
            Some("executed"),
            ImportRowErrorCode::InvalidSymbol,
        ));
    }
    let quantity = positive(
        unsigned(executed_number, "executed", number)?,
        "executed",
        number,
    )?;
    let price = positive(
        required_number(row, columns.price, "price", number)?,
        "price",
        number,
    )?;
    let quote_quantity = match cell(row, columns.amount) {
        Some(text) => {
            let (amount_number, unit) = split_unit(text, &candidates);
            if unit.as_deref().is_some_and(|unit| unit != quote) {
                return Err(row_error(
                    number,
                    Some("amount"),
                    ImportRowErrorCode::InvalidSymbol,
                ));
            }
            unsigned(amount_number, "amount", number)?
        }
        None => amount_of(quantity, price, "amount", number)?,
    };
    let (fee, fee_asset) = fee_of(
        row,
        FeeColumns {
            fee: columns.fee,
            fee_asset: columns.fee_asset,
            fee_asset_header: "fee coin",
        },
        &candidates,
        inferred_fee_asset(side, &base, &quote),
        number,
    )?;
    let fee_asset = Some(fee_asset);
    let raw = Value::Object(context.row_object(row));
    let id = context.hashed_id(&raw);
    Ok(trade_fills(
        context,
        TradeInput {
            id,
            account_scope: AccountScope::Spot,
            occurred_at,
            base,
            quote,
            side,
            quantity,
            price,
            quote_quantity,
            fee,
            fee_asset,
            order_id: None,
            exec_id: None,
        },
        &raw,
    ))
}

fn binance_pair(pair: &str, executed: &str, number: u32) -> RowResult<(String, String)> {
    let upper = executed.trim().to_uppercase();
    if !upper.chars().any(char::is_alphabetic) {
        return split_pair(pair, "pair", number);
    }
    let attached = (1..pair.len()).rev().find_map(|split| {
        let base = pair.get(..split)?;
        let quote = pair.get(split..)?;
        (upper.ends_with(base)
            && validate_asset_symbol(base).is_ok()
            && validate_asset_symbol(quote).is_ok())
        .then(|| (base.to_string(), quote.to_string()))
    });
    match attached {
        Some(split) => Ok(split),
        None => split_pair(pair, "pair", number),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum OperationClass {
    Trade,
    Convert,
    Fee,
    Single,
}

fn operation_class(operation: &str) -> OperationClass {
    match operation {
        "BUY"
        | "SELL"
        | "TRANSACTION BUY"
        | "TRANSACTION SPEND"
        | "TRANSACTION SOLD"
        | "TRANSACTION REVENUE" => OperationClass::Trade,
        "FEE" | "TRANSACTION FEE" => OperationClass::Fee,
        "SMALL ASSETS EXCHANGE BNB" | "BINANCE CONVERT" | "CONVERT" => OperationClass::Convert,
        _ => OperationClass::Single,
    }
}

fn account_scope_of(account: &str) -> AccountScope {
    match account.trim().to_uppercase().as_str() {
        "SPOT" => AccountScope::Spot,
        "FUNDING" | "FUND" => AccountScope::Fund,
        _ => AccountScope::Unknown,
    }
}

struct StatementRow {
    number: u32,
    occurred_at: DateTime<Utc>,
    account: String,
    operation: String,
    coin: String,
    change: Decimal,
    raw: Map<String, Value>,
}

fn read_statement_row(
    context: &RowContext<'_>,
    columns: &BinanceStatementColumns,
    row: &[String],
    number: u32,
) -> RowResult<StatementRow> {
    let occurred_at = timestamp(row, columns.occurred_at, "utc_time", number)?;
    let account = label(row, columns.account, "account", number)?.to_string();
    let operation = label(row, columns.operation, "operation", number)?
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_uppercase();
    let coin = symbol(label(row, columns.coin, "coin", number)?, "coin", number)?;
    let change_text = cell(row, Some(columns.change)).ok_or_else(|| {
        row_error(
            number,
            Some("change"),
            ImportRowErrorCode::MissingRequiredField,
        )
    })?;
    Ok(StatementRow {
        number,
        occurred_at,
        account,
        operation,
        coin,
        change: signed(change_text, "change", number)?,
        raw: context.row_object(row),
    })
}

fn group_raw(rows: &[&StatementRow]) -> Value {
    let mut raw = Map::new();
    raw.insert(
        "rows".to_string(),
        Value::Array(
            rows.iter()
                .take(MAX_RAW_GROUP_ROWS)
                .map(|row| Value::Object(row.raw.clone()))
                .collect(),
        ),
    );
    Value::Object(raw)
}

fn statement_trade(
    context: &mut RowContext<'_>,
    rows: &[&StatementRow],
) -> RowResult<Vec<ExchangeFill>> {
    let number = rows.first().map_or(0, |row| row.number);
    let invalid = |code| row_error(number, Some("operation"), code);
    let mut changes: BTreeMap<&str, Decimal> = BTreeMap::new();
    let mut fees: BTreeMap<&str, Decimal> = BTreeMap::new();
    for row in rows {
        let target = if operation_class(&row.operation) == OperationClass::Fee {
            &mut fees
        } else {
            &mut changes
        };
        let entry = target.entry(row.coin.as_str()).or_insert(Decimal::ZERO);
        *entry = entry
            .checked_add(row.change)
            .ok_or_else(|| invalid(ImportRowErrorCode::InvalidNumber))?;
    }
    let spent: Vec<(&str, Decimal)> = changes
        .iter()
        .filter(|(_, change)| change.is_sign_negative() && !change.is_zero())
        .map(|(coin, change)| (*coin, change.abs()))
        .collect();
    let received: Vec<(&str, Decimal)> = changes
        .iter()
        .filter(|(_, change)| change.is_sign_positive() && !change.is_zero())
        .map(|(coin, change)| (*coin, *change))
        .collect();
    let ([(spent_coin, spent_quantity)], [(received_coin, received_quantity)]) =
        (spent.as_slice(), received.as_slice())
    else {
        return Err(invalid(ImportRowErrorCode::InvalidEvent));
    };
    let fee_entries: Vec<(&str, Decimal)> = fees
        .iter()
        .filter(|(_, fee)| !fee.is_zero())
        .map(|(coin, fee)| (*coin, fee.abs()))
        .collect();
    if fee_entries.len() > 1 {
        return Err(invalid(ImportRowErrorCode::InvalidEvent));
    }
    let (fee_asset, fee) = fee_entries
        .first()
        .map_or((None, Decimal::ZERO), |(coin, fee)| {
            (Some((*coin).to_string()), *fee)
        });
    let sells_base = *received_coin == ledger_core::CASH_ASSET
        || (*spent_coin != ledger_core::CASH_ASSET && is_usd_quote(received_coin));
    let (side, base, quantity, quote, quote_quantity) = if sells_base {
        (
            TradeSide::Sell,
            *spent_coin,
            *spent_quantity,
            *received_coin,
            *received_quantity,
        )
    } else {
        (
            TradeSide::Buy,
            *received_coin,
            *received_quantity,
            *spent_coin,
            *spent_quantity,
        )
    };
    let price = quote_quantity
        .checked_div(quantity)
        .map(round_usd)
        .ok_or_else(|| invalid(ImportRowErrorCode::InvalidNumber))?;
    let raw = group_raw(rows);
    let id = context.hashed_id(&raw);
    let first = rows
        .first()
        .ok_or_else(|| invalid(ImportRowErrorCode::InvalidEvent))?;
    Ok(trade_fills(
        context,
        TradeInput {
            id,
            account_scope: account_scope_of(&first.account),
            occurred_at: first.occurred_at,
            base: base.to_string(),
            quote: quote.to_string(),
            side,
            quantity,
            price,
            quote_quantity,
            fee,
            fee_asset,
            order_id: None,
            exec_id: None,
        },
        &raw,
    ))
}

fn statement_single(
    context: &mut RowContext<'_>,
    row: &StatementRow,
    convert: bool,
) -> ExchangeFill {
    let raw = Value::Object(row.raw.clone());
    let id = context.hashed_id(&raw);
    let operation = row.operation.as_str();
    let kind = if convert {
        FillKind::Convert
    } else if operation == "DEPOSIT" {
        FillKind::Deposit
    } else if operation == "WITHDRAW" {
        FillKind::Withdraw
    } else if matches!(operation, "DISTRIBUTION" | "AIRDROP ASSETS") {
        FillKind::Distribution
    } else if operation.contains("TRANSFER") {
        FillKind::InternalTransfer
    } else {
        FillKind::Other
    };
    let mut fill = base_fill(
        context,
        id,
        account_scope_of(&row.account),
        kind,
        row.occurred_at,
        row.coin.clone(),
        row.change.abs(),
        &raw,
    );
    if convert {
        fill.side = Some(if row.change.is_sign_negative() {
            TradeSide::Sell
        } else {
            TradeSide::Buy
        });
        fill.external_order_id = Some(format!(
            "binance-convert:{}:{}",
            row.occurred_at.timestamp(),
            row.account
                .trim()
                .to_lowercase()
                .chars()
                .take(32)
                .collect::<String>()
        ));
    }
    if matches!(kind, FillKind::Deposit | FillKind::Withdraw) && is_usd_quote(&row.coin) {
        fill.amount_usd = Some(round_usd(row.change.abs()));
    }
    fill
}

fn parse_binance_statements(
    context: &mut RowContext<'_>,
    columns: &BinanceStatementColumns,
    rows: &[Vec<String>],
    errors: &mut Vec<ImportRowError>,
) -> Vec<ExchangeFill> {
    let mut parsed = Vec::with_capacity(rows.len());
    for (index, row) in rows.iter().enumerate() {
        match read_statement_row(context, columns, row, spreadsheet_row(index)) {
            Ok(row) => parsed.push(row),
            Err(error) => errors.push(error),
        }
    }
    let mut groups: BTreeMap<(DateTime<Utc>, String), Vec<&StatementRow>> = BTreeMap::new();
    let mut fills = Vec::new();
    let mut ordered: Vec<(u32, Vec<ExchangeFill>)> = Vec::new();
    for row in &parsed {
        match operation_class(&row.operation) {
            OperationClass::Trade | OperationClass::Fee => groups
                .entry((row.occurred_at, row.account.trim().to_uppercase()))
                .or_default()
                .push(row),
            OperationClass::Convert => {
                ordered.push((row.number, vec![statement_single(context, row, true)]));
            }
            OperationClass::Single => {
                ordered.push((row.number, vec![statement_single(context, row, false)]));
            }
        }
    }
    for rows in groups.values() {
        let number = rows.first().map_or(0, |row| row.number);
        match statement_trade(context, rows) {
            Ok(trade) => ordered.push((number, trade)),
            Err(error) => errors.push(error),
        }
    }
    ordered.sort_by_key(|(number, _)| *number);
    for (_, group) in ordered {
        fills.extend(group);
    }
    fills
}

fn row_count(rows: usize) -> u32 {
    u32::try_from(rows).unwrap_or(u32::MAX)
}

pub fn parse_statement_csv(
    bytes: &[u8],
    preset: StatementCsvPreset,
    imported_at: DateTime<Utc>,
) -> Result<ParsedStatement, AppError> {
    let table = read_statement(bytes)?;
    let resolved = match preset {
        StatementCsvPreset::Auto => detect_preset(&table.headers).ok_or_else(unknown_format)?,
        chosen => chosen,
    };
    let exchange = resolved.exchange().ok_or_else(unknown_format)?;
    let mut context = RowContext {
        headers: &table.headers,
        imported_at,
        exchange,
        seen_rows: BTreeMap::new(),
    };
    let mut errors = Vec::new();
    let mut fills = Vec::new();
    match resolved {
        StatementCsvPreset::BybitSpotHistory => {
            let columns = bybit_spot_columns(&table.headers).ok_or_else(unknown_format)?;
            for (index, row) in table.rows.iter().enumerate() {
                match parse_bybit_spot(&mut context, &columns, row, spreadsheet_row(index)) {
                    Ok(parsed) => fills.extend(parsed),
                    Err(error) => errors.push(error),
                }
            }
        }
        StatementCsvPreset::BybitUtaTransactionLog => {
            let columns = bybit_log_columns(&table.headers).ok_or_else(unknown_format)?;
            fills = parse_bybit_log(&mut context, &columns, &table.rows, &mut errors);
        }
        StatementCsvPreset::BinanceSpotHistory => {
            let columns = binance_spot_columns(&table.headers).ok_or_else(unknown_format)?;
            for (index, row) in table.rows.iter().enumerate() {
                match parse_binance_spot(&mut context, &columns, row, spreadsheet_row(index)) {
                    Ok(parsed) => fills.extend(parsed),
                    Err(error) => errors.push(error),
                }
            }
        }
        StatementCsvPreset::BinanceAllStatements => {
            let columns = binance_statement_columns(&table.headers).ok_or_else(unknown_format)?;
            fills = parse_binance_statements(&mut context, &columns, &table.rows, &mut errors);
        }
        StatementCsvPreset::Auto => return Err(unknown_format()),
    }
    for fill in &fills {
        if validate_fill(fill).is_err() {
            errors.push(row_error(0, None, ImportRowErrorCode::InvalidEvent));
            break;
        }
    }
    if !errors.is_empty() {
        errors.sort_by_key(|error| error.row);
        errors.truncate(MAX_REPORTED_ROW_ERRORS);
        return Err(AppError::Import(ImportFailure {
            code: ImportErrorCode::CsvRowValidationFailed,
            row_errors: errors,
        }));
    }
    if fills.is_empty() {
        return Err(import_error(ImportErrorCode::CsvEmpty));
    }
    Ok(ParsedStatement {
        preset: resolved,
        exchange,
        rows_read: row_count(table.rows.len()),
        fills,
    })
}

pub async fn import_exchange_statement_csv(
    store: &impl ExchangeFillStore,
    clock: &impl Clock,
    bytes: &[u8],
    preset: StatementCsvPreset,
) -> Result<StatementImportReport, AppError> {
    let parsed = parse_statement_csv(bytes, preset, clock.now())?;
    let fills_inserted = store.insert_fills(&parsed.fills).await?;
    let synced_from = parsed.fills.iter().map(|fill| fill.occurred_at).min();
    let synced_to = parsed.fills.iter().map(|fill| fill.occurred_at).max();
    if let (Some(from), Some(to)) = (synced_from, synced_to) {
        record_coverage(
            store,
            &ExchangeSyncCursor {
                exchange: parsed.exchange,
                stream: SyncStream::CsvImport,
                synced_from: from,
                synced_to: to,
                last_cursor: None,
            },
        )
        .await?;
    }
    let fills_parsed = row_count(parsed.fills.len());
    Ok(StatementImportReport {
        preset: parsed.preset,
        exchange: parsed.exchange,
        rows_read: parsed.rows_read,
        fills_parsed,
        fills_inserted,
        fills_skipped_duplicate: u64::from(fills_parsed).saturating_sub(fills_inserted),
        synced_from,
        synced_to,
    })
}
