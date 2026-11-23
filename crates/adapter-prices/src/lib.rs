mod binance;
mod coingecko;
mod http;

pub use binance::{
    binance_pair, parse_klines, BinanceClient, BINANCE_PUBLIC_URL, BINANCE_SOURCE,
    KLINES_PAGE_LIMIT,
};
pub use coingecko::{
    hourly_closes_from_points, matching_candidates, parse_coins_list, parse_market_chart,
    CoinGeckoClient, CoinListing, CLOSE_TOLERANCE_MINUTES, COINGECKO_PUBLIC_URL, COINGECKO_SOURCE,
    DEMO_API_KEY_HEADER, MAX_CHUNK_DAYS,
};
pub use http::{HttpLimits, PriceFetchError};
