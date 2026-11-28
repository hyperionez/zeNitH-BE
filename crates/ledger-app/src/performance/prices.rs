use std::collections::BTreeSet;

use chrono::{DateTime, Duration, NaiveDate, Utc};
use ledger_core::Event;
use rust_decimal::Decimal;

use super::PRICE_LOAD_DAYS_BEFORE_FIRST_EVENT;
use crate::market::{
    hour_floor, validate_asset_symbol, HourRange, PriceInterval, PriceStore, USD_CASH_ASSET,
};
use crate::risk::{effective_events, DailyCloses};
use crate::{AppError, LedgerStore};

pub(crate) async fn load_daily_closes(
    prices: &impl PriceStore,
    assets: impl IntoIterator<Item = String>,
    first_day: NaiveDate,
    last_day: NaiveDate,
) -> Result<DailyCloses, AppError> {
    let mut closes = DailyCloses::new();
    for asset in assets {
        if asset == USD_CASH_ASSET || validate_asset_symbol(&asset).is_err() {
            continue;
        }
        let daily = prices
            .daily_closes(&asset, first_day, last_day)
            .await?
            .into_iter()
            .filter(|(_, close)| *close > Decimal::ZERO)
            .collect();
        closes.insert(asset, daily);
    }
    Ok(closes)
}

pub(crate) fn first_needed_day(first_event_day: NaiveDate) -> NaiveDate {
    first_event_day - Duration::days(1 + PRICE_LOAD_DAYS_BEFORE_FIRST_EVENT)
}

pub(crate) async fn hourly_close_as_of(
    prices: &impl PriceStore,
    asset: &str,
    hour: DateTime<Utc>,
    max_age_hours: i64,
) -> Result<Option<Decimal>, AppError> {
    if asset == USD_CASH_ASSET {
        return Ok(Some(Decimal::ONE));
    }
    if validate_asset_symbol(asset).is_err() {
        return Ok(None);
    }
    let hour = hour_floor(hour);
    let range = HourRange::new(
        hour - Duration::hours(max_age_hours),
        hour + Duration::hours(1),
    )?;
    Ok(prices
        .price_series(asset, PriceInterval::OneHour, range)
        .await?
        .into_iter()
        .rev()
        .find(|point| point.bucket_start <= hour && point.close > Decimal::ZERO)
        .map(|point| point.close))
}

pub(super) struct LedgerHistory {
    pub(super) events: Vec<Event>,
    pub(super) dated_events: Vec<(NaiveDate, Event)>,
    pub(super) first_day: Option<NaiveDate>,
    pub(super) closes: DailyCloses,
}

pub(super) async fn ledger_history(
    ledger: &impl LedgerStore,
    prices: &impl PriceStore,
    extra_assets: &[String],
    through_day: NaiveDate,
) -> Result<LedgerHistory, AppError> {
    let events: Vec<Event> = ledger
        .load_all()
        .await?
        .into_iter()
        .map(|stored_event| stored_event.event)
        .collect();
    let dated_events = effective_events(&events)?;
    let first_day = dated_events.iter().map(|(day, _)| *day).min();
    let assets: BTreeSet<String> = events
        .iter()
        .filter_map(|event| event.asset.clone())
        .chain(extra_assets.iter().cloned())
        .collect();
    let closes = match first_day {
        Some(first_day) => {
            load_daily_closes(prices, assets, first_needed_day(first_day), through_day).await?
        }
        None => DailyCloses::new(),
    };
    Ok(LedgerHistory {
        events,
        dated_events,
        first_day,
        closes,
    })
}
