use serde_json::{json, Value};

pub fn sample_events() -> Value {
    json!([
        {"event_type": "DEPOSIT", "asset": null, "quantity": null, "price_usd": null, "amount_usd": "1000", "fee_usd": "0", "note": null, "reverses_index": null, "occurred_at": "2025-08-01T10:00:00Z", "source": "legacy"},
        {"event_type": "FIAT_BUY", "asset": "BTC", "quantity": "0.01", "price_usd": "60000", "amount_usd": "600.00", "fee_usd": "0.60", "note": null, "reverses_index": null, "occurred_at": "2025-08-02T10:00:00Z", "source": "legacy"},
        {"event_type": "BUY", "asset": "ETH", "quantity": "0.2", "price_usd": "2000", "amount_usd": "400", "fee_usd": "0.40", "note": null, "reverses_index": null, "occurred_at": "2025-08-03T10:00:00Z", "source": "legacy"},
        {"event_type": "SELL", "asset": "ETH", "quantity": "0.1", "price_usd": "2500", "amount_usd": "250", "fee_usd": "0.25", "note": null, "reverses_index": null, "occurred_at": "2025-08-04T10:00:00Z", "source": "legacy"},
        {"event_type": "AIRDROP", "asset": "ARB", "quantity": "10", "price_usd": "1.25", "amount_usd": "12.50", "fee_usd": "0", "note": "airdrop musim satu", "reverses_index": null, "occurred_at": "2025-08-05T10:00:00Z", "source": "legacy"},
        {"event_type": "COIN_LOSS", "asset": "ARB", "quantity": "4", "price_usd": "1.25", "amount_usd": "5.00", "fee_usd": "0", "note": "hilang di bridge", "reverses_index": null, "occurred_at": "2025-08-06T10:00:00Z", "source": "legacy"},
        {"event_type": "FIAT_SELL", "asset": "BTC", "quantity": "0.004", "price_usd": "65000", "amount_usd": "260.000", "fee_usd": "0.26", "note": null, "reverses_index": null, "occurred_at": "2025-08-07T10:00:00Z", "source": "legacy"},
        {"event_type": "PROFIT", "asset": null, "quantity": null, "price_usd": null, "amount_usd": "15", "fee_usd": "0", "note": "bunga staking", "reverses_index": null, "occurred_at": "2025-08-08T10:00:00Z", "source": "legacy"},
        {"event_type": "LOSS", "asset": null, "quantity": null, "price_usd": null, "amount_usd": "5", "fee_usd": "0", "note": "biaya gas", "reverses_index": null, "occurred_at": "2025-08-09T10:00:00Z", "source": "legacy"},
        {"event_type": "WITHDRAW", "asset": null, "quantity": null, "price_usd": null, "amount_usd": "100", "fee_usd": "0", "note": null, "reverses_index": null, "occurred_at": "2025-08-10T10:00:00Z", "source": "legacy"},
        {"event_type": "DEPOSIT", "asset": null, "quantity": null, "price_usd": null, "amount_usd": "50", "fee_usd": "0", "note": null, "reverses_index": null, "occurred_at": "2025-08-11T10:00:00Z", "source": "legacy"},
        {"event_type": "REVERSAL", "asset": null, "quantity": null, "price_usd": null, "amount_usd": "0", "fee_usd": "0", "note": "salah input", "reverses_index": 10, "occurred_at": "2025-08-12T10:00:00.123456Z", "source": "legacy"}
    ])
}
