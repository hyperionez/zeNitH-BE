use std::collections::{BTreeMap, BTreeSet};
use std::str::FromStr;

use chrono::{DateTime, Duration, Utc};
use ledger_app::{
    sanitize_raw, AccountScope, ExchangeApiKeyInfo, ExchangeClientError, ExchangeErrorKind,
    ExchangeFill, ExchangeId, FillKind, IngestChannel, TradeSide, KEY_EXPIRES_SOON_DAYS,
};
use rust_decimal::Decimal;
use serde_json::Value;

pub const USD_QUOTES: [&str; 4] = ["USDT", "USDC", "FDUSD", "USD"];
pub const QUOTE_SUFFIXES: [&str; 14] = [
    "FDUSD", "USDT", "USDC", "BUSD", "TUSD", "USD", "DAI", "BTC", "ETH", "BNB", "EUR", "TRY",
    "BRL", "MNT",
];

const FORBIDDEN_WALLET_PERMISSIONS: [&str; 2] = ["Withdraw", "SubMemberTransfer"];
const DEPOSIT_SUCCESS: &str = "3";
const INTERNAL_DEPOSIT_SUCCESS: &str = "2";
const WITHDRAW_SUCCESS: &str = "success";
const CONVERT_SUCCESS: &str = "success";
const UNIFIED_CONVERT_ACCOUNT: &str = "eb_convert_uta";
pub const RET_OK: i64 = 0;
pub const RET_RATE_LIMITED: i64 = 10006;
const RET_CLOCK_SKEW: i64 = 10002;
const RET_KEY_EXPIRED: i64 = 33004;
const AUTH_RET_CODES: [i64; 5] = [10003, 10004, 10005, 10007, 10010];

#[derive(Debug, Clone, PartialEq)]
pub struct Envelope {
    pub ret_code: i64,
    pub ret_msg: String,
    pub result: Value,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ParsedPage {
    pub fills: Vec<ExchangeFill>,
    pub next_cursor: Option<String>,
}

pub fn malformed(detail: impl Into<String>) -> ExchangeClientError {
    ExchangeClientError::new(ExchangeErrorKind::Malformed, detail)
}

fn clip(text: &str) -> String {
    text.chars()
        .filter(|character| !character.is_control())
        .take(120)
        .collect()
}

pub fn parse_envelope(body: &[u8]) -> Result<Envelope, ExchangeClientError> {
    let value: Value =
        serde_json::from_slice(body).map_err(|_| malformed("respons Bybit bukan JSON yang sah"))?;
    let ret_code = value
        .get("retCode")
        .and_then(Value::as_i64)
        .ok_or_else(|| malformed("respons Bybit tanpa retCode"))?;
    let ret_msg = value
        .get("retMsg")
        .and_then(Value::as_str)
        .map(clip)
        .unwrap_or_default();
    Ok(Envelope {
        ret_code,
        ret_msg,
        result: value.get("result").cloned().unwrap_or(Value::Null),
    })
}

fn text<'a>(row: &'a Value, key: &str) -> Option<&'a str> {
    row.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
}

fn required_text<'a>(row: &'a Value, key: &str) -> Result<&'a str, ExchangeClientError> {
    text(row, key).ok_or_else(|| malformed(format!("field Bybit {key} hilang")))
}

fn integer(row: &Value, key: &str) -> Option<i64> {
    match row.get(key)? {
        Value::Number(number) => number.as_i64(),
        Value::String(text) => text.trim().parse().ok(),
        _ => None,
    }
}

fn decimal(row: &Value, key: &str) -> Result<Option<Decimal>, ExchangeClientError> {
    let parsed = match row.get(key) {
        None | Some(Value::Null) => return Ok(None),
        Some(Value::String(text)) if text.trim().is_empty() => return Ok(None),
        Some(Value::String(text)) => Decimal::from_str(text.trim()).ok(),
        Some(Value::Number(number)) => Decimal::from_str(&number.to_string()).ok(),
        Some(_) => None,
    };
    parsed
        .map(Some)
        .ok_or_else(|| malformed(format!("field Bybit {key} bukan desimal")))
}

fn required_decimal(row: &Value, key: &str) -> Result<Decimal, ExchangeClientError> {
    decimal(row, key)?.ok_or_else(|| malformed(format!("field Bybit {key} hilang")))
}

fn non_negative(value: Decimal) -> Decimal {
    if value.is_sign_negative() {
        Decimal::ZERO
    } else {
        value
    }
}

fn millis(row: &Value, key: &str) -> Result<DateTime<Utc>, ExchangeClientError> {
    integer(row, key)
        .and_then(DateTime::<Utc>::from_timestamp_millis)
        .ok_or_else(|| malformed(format!("waktu Bybit {key} tidak sah")))
}

fn seconds(row: &Value, key: &str) -> Result<DateTime<Utc>, ExchangeClientError> {
    integer(row, key)
        .and_then(|value| DateTime::<Utc>::from_timestamp(value, 0))
        .ok_or_else(|| malformed(format!("waktu Bybit {key} tidak sah")))
}

fn symbol(row: &Value, key: &str) -> Result<String, ExchangeClientError> {
    Ok(required_text(row, key)?.to_uppercase())
}

fn optional_symbol(row: &Value, key: &str) -> Option<String> {
    text(row, key).map(str::to_uppercase)
}

fn rows<'a>(result: &'a Value, key: &str) -> Result<&'a [Value], ExchangeClientError> {
    match result.get(key) {
        Some(Value::Array(items)) => Ok(items),
        None | Some(Value::Null) => Ok(&[]),
        Some(_) => Err(malformed(format!("daftar Bybit {key} tidak sah"))),
    }
}

fn next_cursor(result: &Value) -> Option<String> {
    text(result, "nextPageCursor").map(str::to_string)
}

pub fn is_usd_quote(asset: &str) -> bool {
    USD_QUOTES.contains(&asset)
}

pub fn split_symbol(pair: &str) -> Option<(String, String)> {
    let pair = pair.trim().to_uppercase();
    QUOTE_SUFFIXES.iter().find_map(|quote| {
        let base = pair.strip_suffix(quote)?;
        (!base.is_empty()).then(|| (base.to_string(), (*quote).to_string()))
    })
}

fn base_fill(
    id: String,
    kind: FillKind,
    account_scope: AccountScope,
    row: &Value,
    imported_at: DateTime<Utc>,
) -> ExchangeFill {
    ExchangeFill {
        id,
        exchange: ExchangeId::Bybit,
        ingest_channel: IngestChannel::Api,
        account_scope,
        kind,
        external_order_id: None,
        external_exec_id: None,
        occurred_at: imported_at,
        asset: String::new(),
        quote_asset: None,
        side: None,
        quantity: Decimal::ZERO,
        price_usd: None,
        amount_usd: None,
        fee: Decimal::ZERO,
        fee_asset: None,
        raw: sanitize_raw(row),
        imported_at,
    }
}

fn fee_in(
    row: &Value,
    key: &str,
    asset: &str,
) -> Result<(Decimal, Option<String>), ExchangeClientError> {
    let fee = non_negative(decimal(row, key)?.unwrap_or(Decimal::ZERO));
    Ok((fee, (!fee.is_zero()).then(|| asset.to_string())))
}

fn side(row: &Value) -> Result<TradeSide, ExchangeClientError> {
    match required_text(row, "side")? {
        "Buy" | "BUY" | "buy" => Ok(TradeSide::Buy),
        "Sell" | "SELL" | "sell" => Ok(TradeSide::Sell),
        _ => Err(malformed("sisi transaksi Bybit tidak dikenal")),
    }
}

pub fn api_key_info(
    result: &Value,
    now: DateTime<Utc>,
) -> Result<ExchangeApiKeyInfo, ExchangeClientError> {
    if integer(result, "readOnly") != Some(1) {
        return Err(ExchangeClientError::new(
            ExchangeErrorKind::KeyNotReadOnly,
            "kunci API Bybit bukan read-only",
        ));
    }
    let permissions = result
        .get("permissions")
        .and_then(Value::as_object)
        .ok_or_else(|| malformed("izin kunci API Bybit tidak terbaca"))?;
    let wallet_permissions: Vec<&str> = match permissions.get("Wallet") {
        None => Vec::new(),
        Some(wallet) => wallet
            .as_array()
            .and_then(|items| {
                items
                    .iter()
                    .map(Value::as_str)
                    .collect::<Option<Vec<&str>>>()
            })
            .ok_or_else(|| malformed("izin Wallet kunci API Bybit tidak terbaca"))?,
    };
    if wallet_permissions.iter().any(|permission| {
        FORBIDDEN_WALLET_PERMISSIONS
            .iter()
            .any(|forbidden| permission.trim().eq_ignore_ascii_case(forbidden))
    }) {
        return Err(ExchangeClientError::new(
            ExchangeErrorKind::KeyWithdrawPermission,
            "kunci API Bybit memiliki izin penarikan atau transfer sub-akun",
        ));
    }
    let expires_at = match text(result, "expiredAt") {
        Some(value) => Some(
            DateTime::parse_from_rfc3339(value)
                .map(|parsed| parsed.with_timezone(&Utc))
                .map_err(|_| malformed("expiredAt Bybit tidak sah"))?,
        ),
        None => None,
    };
    if expires_at.is_some_and(|expires_at| expires_at <= now) {
        return Err(ExchangeClientError::new(
            ExchangeErrorKind::KeyExpired,
            "kunci API Bybit sudah kedaluwarsa",
        ));
    }
    if integer(result, "uta") != Some(1) {
        return Err(ExchangeClientError::new(
            ExchangeErrorKind::AccountNotUnified,
            "akun Bybit bukan Unified Trading Account; gunakan impor CSV",
        ));
    }
    let expires_soon = expires_at.is_some_and(|expires_at| {
        now.checked_add_signed(Duration::days(KEY_EXPIRES_SOON_DAYS))
            .is_none_or(|limit| expires_at <= limit)
    });
    let has_ip_restriction = result
        .get("ips")
        .and_then(Value::as_array)
        .is_some_and(|ips| {
            !ips.is_empty()
                && ips.iter().all(|item| {
                    item.as_str()
                        .is_some_and(|ip| !ip.trim().is_empty() && ip.trim() != "*")
                })
        });
    Ok(ExchangeApiKeyInfo {
        exchange: ExchangeId::Bybit,
        read_only: true,
        is_unified_account: true,
        expires_at,
        expires_soon,
        has_ip_restriction,
    })
}

fn execution_fills(
    row: &Value,
    imported_at: DateTime<Utc>,
) -> Result<Vec<ExchangeFill>, ExchangeClientError> {
    if text(row, "execType").is_some_and(|exec_type| exec_type != "Trade") {
        return Ok(Vec::new());
    }
    let exec_id = required_text(row, "execId")?;
    let (base, quote) = split_symbol(required_text(row, "symbol")?)
        .ok_or_else(|| malformed("pasangan spot Bybit tidak dikenal"))?;
    let trade_side = side(row)?;
    let quantity = non_negative(required_decimal(row, "execQty")?);
    let price = non_negative(required_decimal(row, "execPrice")?);
    let value = match decimal(row, "execValue")? {
        Some(value) => non_negative(value),
        None => quantity
            .checked_mul(price)
            .ok_or_else(|| malformed("nilai eksekusi Bybit melampaui batas"))?,
    };
    let fee = non_negative(decimal(row, "execFee")?.unwrap_or(Decimal::ZERO));
    let fee_asset = optional_symbol(row, "feeCurrency");
    let id = format!("bybit:exec:{exec_id}");
    let template = ExchangeFill {
        external_order_id: text(row, "orderId").map(str::to_string),
        external_exec_id: Some(exec_id.to_string()),
        occurred_at: millis(row, "execTime")?,
        side: Some(trade_side),
        ..base_fill(
            id.clone(),
            FillKind::Trade,
            AccountScope::Unified,
            row,
            imported_at,
        )
    };
    if is_usd_quote(&quote) {
        return Ok(vec![ExchangeFill {
            asset: base,
            quote_asset: Some(quote),
            quantity,
            price_usd: Some(price),
            amount_usd: Some(value),
            fee,
            fee_asset,
            ..template
        }]);
    }
    let (sold, sold_quantity, bought, bought_quantity) = match trade_side {
        TradeSide::Buy => (quote, value, base, quantity),
        TradeSide::Sell => (base, quantity, quote, value),
    };
    let sold_charged = fee_asset.as_deref() != Some(bought.as_str());
    let leg = |suffix: &str, asset: String, quantity: Decimal, side: TradeSide, charged: bool| {
        ExchangeFill {
            id: format!("{id}:{suffix}"),
            kind: FillKind::Convert,
            asset,
            side: Some(side),
            quantity,
            fee: if charged { fee } else { Decimal::ZERO },
            fee_asset: if charged { fee_asset.clone() } else { None },
            ..template.clone()
        }
    };
    Ok(vec![
        leg("out", sold, sold_quantity, TradeSide::Sell, sold_charged),
        leg("in", bought, bought_quantity, TradeSide::Buy, !sold_charged),
    ])
}

pub fn execution_page(
    result: &Value,
    imported_at: DateTime<Utc>,
) -> Result<ParsedPage, ExchangeClientError> {
    let mut fills = Vec::new();
    let mut seen = BTreeSet::new();
    for row in rows(result, "list")? {
        if seen.insert(required_text(row, "execId")?.to_string()) {
            fills.extend(execution_fills(row, imported_at)?);
        }
    }
    Ok(ParsedPage {
        fills,
        next_cursor: next_cursor(result),
    })
}

pub fn transaction_page(
    result: &Value,
    imported_at: DateTime<Utc>,
) -> Result<ParsedPage, ExchangeClientError> {
    let mut fills = Vec::new();
    for row in rows(result, "list")? {
        let entry_type = required_text(row, "type")?;
        let (kind, side) = match entry_type {
            "TRANSFER_IN" | "TRANSFER_OUT" => (FillKind::InternalTransfer, None),
            "CURRENCY_BUY" => (FillKind::Convert, Some(TradeSide::Buy)),
            "CURRENCY_SELL" => (FillKind::Convert, Some(TradeSide::Sell)),
            _ => (FillKind::Other, None),
        };
        let asset = symbol(row, "currency")?;
        let change = decimal(row, "change")?
            .or(decimal(row, "cashFlow")?)
            .unwrap_or(Decimal::ZERO);
        let (fee, fee_asset) = fee_in(row, "fee", &asset)?;
        let id = format!("bybit:txlog:{}", required_text(row, "id")?);
        fills.push(ExchangeFill {
            external_order_id: text(row, "orderId")
                .or_else(|| text(row, "tradeId"))
                .map(str::to_string),
            external_exec_id: text(row, "tradeId").map(str::to_string),
            occurred_at: millis(row, "transactionTime")?,
            asset,
            side,
            quantity: change.abs(),
            fee,
            fee_asset,
            ..base_fill(id, kind, AccountScope::Unified, row, imported_at)
        });
    }
    Ok(ParsedPage {
        fills,
        next_cursor: next_cursor(result),
    })
}

fn status_is(row: &Value, expected: &str) -> bool {
    text(row, "status").is_some_and(|status| status.eq_ignore_ascii_case(expected))
        || integer(row, "status").is_some_and(|status| status.to_string() == expected)
}

pub fn deposit_page(
    result: &Value,
    imported_at: DateTime<Utc>,
) -> Result<ParsedPage, ExchangeClientError> {
    let mut fills = Vec::new();
    for row in rows(result, "rows")?
        .iter()
        .filter(|row| status_is(row, DEPOSIT_SUCCESS))
    {
        let reference = match text(row, "id") {
            Some(id) => id.to_string(),
            None => format!(
                "{}:{}",
                required_text(row, "txID")?,
                text(row, "txIndex").unwrap_or("0")
            ),
        };
        let asset = symbol(row, "coin")?;
        let (fee, fee_asset) = fee_in(row, "depositFee", &asset)?;
        let id = format!("bybit:deposit:{reference}");
        fills.push(ExchangeFill {
            external_exec_id: text(row, "txID").map(str::to_string),
            occurred_at: millis(row, "successAt")?,
            asset,
            quantity: non_negative(required_decimal(row, "amount")?),
            fee,
            fee_asset,
            ..base_fill(id, FillKind::Deposit, AccountScope::Fund, row, imported_at)
        });
    }
    Ok(ParsedPage {
        fills,
        next_cursor: next_cursor(result),
    })
}

pub fn internal_deposit_page(
    result: &Value,
    imported_at: DateTime<Utc>,
) -> Result<ParsedPage, ExchangeClientError> {
    let mut fills = Vec::new();
    for row in rows(result, "rows")?
        .iter()
        .filter(|row| status_is(row, INTERNAL_DEPOSIT_SUCCESS))
    {
        let reference = text(row, "txID")
            .or_else(|| text(row, "id"))
            .ok_or_else(|| malformed("deposit internal Bybit tanpa txID"))?;
        let id = format!("bybit:internal_deposit:{reference}");
        fills.push(ExchangeFill {
            external_exec_id: text(row, "id").map(str::to_string),
            occurred_at: seconds(row, "createdTime")?,
            asset: symbol(row, "coin")?,
            quantity: non_negative(required_decimal(row, "amount")?),
            ..base_fill(id, FillKind::Deposit, AccountScope::Fund, row, imported_at)
        });
    }
    Ok(ParsedPage {
        fills,
        next_cursor: next_cursor(result),
    })
}

pub fn withdraw_page(
    result: &Value,
    imported_at: DateTime<Utc>,
) -> Result<ParsedPage, ExchangeClientError> {
    let mut fills = Vec::new();
    for row in rows(result, "rows")?
        .iter()
        .filter(|row| status_is(row, WITHDRAW_SUCCESS))
    {
        let asset = symbol(row, "coin")?;
        let (fee, fee_asset) = fee_in(row, "withdrawFee", &asset)?;
        let id = format!("bybit:withdraw:{}", required_text(row, "withdrawId")?);
        fills.push(ExchangeFill {
            external_exec_id: text(row, "txID").map(str::to_string),
            occurred_at: millis(row, "updateTime").or_else(|_| millis(row, "createTime"))?,
            asset,
            quantity: non_negative(required_decimal(row, "amount")?),
            fee,
            fee_asset,
            ..base_fill(id, FillKind::Withdraw, AccountScope::Fund, row, imported_at)
        });
    }
    Ok(ParsedPage {
        fills,
        next_cursor: next_cursor(result),
    })
}

pub fn convert_page(
    result: &Value,
    from: DateTime<Utc>,
    to: DateTime<Utc>,
    imported_at: DateTime<Utc>,
) -> Result<(Vec<ExchangeFill>, usize), ExchangeClientError> {
    let items = rows(result, "list")?;
    let mut fills = Vec::new();
    for row in items {
        if !text(row, "exchangeStatus")
            .is_some_and(|status| status.eq_ignore_ascii_case(CONVERT_SUCCESS))
            || text(row, "accountType") == Some(UNIFIED_CONVERT_ACCOUNT)
        {
            continue;
        }
        let occurred_at = millis(row, "createdAt")?;
        if occurred_at < from || occurred_at > to {
            continue;
        }
        let reference = required_text(row, "exchangeTxId")?;
        let legs = [
            ("out", "fromCoin", "fromAmount", TradeSide::Sell),
            ("in", "toCoin", "toAmount", TradeSide::Buy),
        ];
        for (suffix, coin, amount, side) in legs {
            let id = format!("bybit:convert:{reference}:{suffix}");
            fills.push(ExchangeFill {
                external_order_id: Some(reference.to_string()),
                occurred_at,
                asset: symbol(row, coin)?,
                side: Some(side),
                quantity: non_negative(required_decimal(row, amount)?),
                ..base_fill(id, FillKind::Convert, AccountScope::Fund, row, imported_at)
            });
        }
    }
    Ok((fills, items.len()))
}

fn add_balance(
    balances: &mut BTreeMap<String, Decimal>,
    row: &Value,
) -> Result<(), ExchangeClientError> {
    let asset = symbol(row, "coin")?;
    let quantity = decimal(row, "walletBalance")?.unwrap_or(Decimal::ZERO);
    if quantity.is_zero() {
        return Ok(());
    }
    if quantity.is_sign_negative() {
        return Err(malformed("saldo Bybit negatif"));
    }
    let entry = balances.entry(asset).or_insert(Decimal::ZERO);
    *entry = entry
        .checked_add(quantity)
        .ok_or_else(|| malformed("saldo Bybit melampaui batas"))?;
    Ok(())
}

pub fn unified_balances(result: &Value) -> Result<BTreeMap<String, Decimal>, ExchangeClientError> {
    let mut balances = BTreeMap::new();
    for account in rows(result, "list")? {
        for row in rows(account, "coin")? {
            add_balance(&mut balances, row)?;
        }
    }
    Ok(balances)
}

pub fn fund_balances(result: &Value) -> Result<BTreeMap<String, Decimal>, ExchangeClientError> {
    let mut balances = BTreeMap::new();
    for row in rows(result, "balance")? {
        add_balance(&mut balances, row)?;
    }
    Ok(balances)
}

pub fn ret_code_error(ret_code: i64) -> ExchangeClientError {
    let (kind, detail) = match ret_code {
        RET_CLOCK_SKEW => (
            ExchangeErrorKind::ClockSkew,
            "jam komputer tidak sinkron dengan server Bybit".to_string(),
        ),
        RET_KEY_EXPIRED => (
            ExchangeErrorKind::KeyExpired,
            "kunci API Bybit kedaluwarsa".to_string(),
        ),
        code if AUTH_RET_CODES.contains(&code) => (
            ExchangeErrorKind::Auth,
            format!("Bybit menolak autentikasi (retCode {code})"),
        ),
        code => (
            ExchangeErrorKind::Malformed,
            format!("Bybit menolak permintaan (retCode {code})"),
        ),
    };
    ExchangeClientError::new(kind, detail)
}
