use chrono::{DateTime, Duration, TimeZone, Utc};
use ledger_core::{Event, EventType};
use ledger_hash::{
    canonical_payload, chain_hash, leaf_hash, merkle_proof, merkle_root, verify_proof, Hash,
};
use proptest::prelude::*;
use rust_decimal::Decimal;
use serde_json::Value;
use uuid::Uuid;

const EVENT_TYPES: [EventType; 11] = [
    EventType::Buy,
    EventType::Sell,
    EventType::Deposit,
    EventType::Withdraw,
    EventType::Loss,
    EventType::Profit,
    EventType::Reversal,
    EventType::FiatBuy,
    EventType::FiatSell,
    EventType::Airdrop,
    EventType::CoinLoss,
];

const HASHED_FIELD_COUNT: usize = 13;

fn timestamp(microseconds: i64) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2025, 1, 1, 0, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("waktu dasar tidak sah"))
        + Duration::microseconds(microseconds)
}

fn usd_strategy() -> impl Strategy<Value = Decimal> {
    (0i64..i64::MAX).prop_map(|mantissa| Decimal::new(mantissa, 8))
}

fn event_strategy() -> impl Strategy<Value = Event> {
    (
        (
            1u64..1_000_000,
            prop::sample::select(EVENT_TYPES.to_vec()),
            prop::option::of("[A-Z]{1,6}"),
            prop::option::of((0i64..i64::MAX).prop_map(|mantissa| Decimal::new(mantissa, 18))),
            prop::option::of(usd_strategy()),
            usd_strategy(),
            usd_strategy(),
        ),
        (
            prop::option::of("\\PC{0,24}"),
            prop::option::of(1u64..1_000_000),
            any::<u128>(),
            0i64..1_000_000_000_000,
            0i64..1_000_000_000_000,
            "[a-z]{1,10}",
        ),
    )
        .prop_map(
            |(
                (seq, event_type, asset, quantity, price_usd, amount_usd, fee_usd),
                (note, reverses_seq, event_id, occurred_micros, recorded_micros, source),
            )| Event {
                seq,
                event_type,
                asset,
                quantity,
                price_usd,
                amount_usd,
                fee_usd,
                note,
                reverses_seq,
                event_id: Some(Uuid::from_u128(event_id)),
                occurred_at: Some(timestamp(occurred_micros)),
                recorded_at: Some(timestamp(recorded_micros)),
                source: Some(source),
                to_asset: None,
                to_quantity: None,
            },
        )
}

fn smallest_usd_step() -> Decimal {
    Decimal::new(1, 8)
}

fn mutate_field(event: &Event, field_index: usize) -> Event {
    let mut mutated = event.clone();
    let one_microsecond = Duration::microseconds(1);
    match field_index {
        0 => mutated.seq += 1,
        1 => {
            let position = EVENT_TYPES
                .iter()
                .position(|event_type| *event_type == event.event_type)
                .unwrap_or(0);
            mutated.event_type = EVENT_TYPES[(position + 1) % EVENT_TYPES.len()];
        }
        2 => {
            mutated.asset = match &event.asset {
                Some(asset) => Some(format!("{asset}X")),
                None => Some("X".to_string()),
            }
        }
        3 => {
            mutated.quantity = match event.quantity {
                Some(quantity) => Some(quantity + Decimal::new(1, 18)),
                None => Some(Decimal::ONE),
            }
        }
        4 => {
            mutated.price_usd = match event.price_usd {
                Some(price) => Some(price + smallest_usd_step()),
                None => Some(Decimal::ONE),
            }
        }
        5 => mutated.amount_usd += smallest_usd_step(),
        6 => mutated.fee_usd += smallest_usd_step(),
        7 => {
            mutated.note = match &event.note {
                Some(note) => Some(format!("{note}x")),
                None => Some(String::new()),
            }
        }
        8 => {
            mutated.reverses_seq = match event.reverses_seq {
                Some(reverses_seq) => Some(reverses_seq + 1),
                None => Some(1),
            }
        }
        9 => {
            mutated.event_id = event
                .event_id
                .map(|event_id| Uuid::from_u128(event_id.as_u128().wrapping_add(1)))
        }
        10 => mutated.occurred_at = event.occurred_at.map(|at| at + one_microsecond),
        11 => mutated.recorded_at = event.recorded_at.map(|at| at + one_microsecond),
        _ => mutated.source = event.source.as_ref().map(|source| format!("{source}x")),
    }
    mutated
}

fn payload_of(event: &Event) -> Vec<u8> {
    canonical_payload(event).unwrap_or_else(|error| panic!("payload gagal: {error}"))
}

fn decimal_field(payload: &Value, field: &str) -> Option<Decimal> {
    payload[field].as_str().map(|text| {
        text.parse()
            .unwrap_or_else(|error| panic!("{field} bukan desimal: {error}"))
    })
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    #[test]
    fn leaf_and_chain_hash_change_when_any_hashed_field_changes(
        event in event_strategy(),
        salt in any::<Hash>(),
        previous_chain_hash in any::<Hash>(),
    ) {
        let original_payload = payload_of(&event);
        let original_leaf = leaf_hash(&salt, &original_payload);
        let original_chain = chain_hash(&previous_chain_hash, &original_leaf);

        for field_index in 0..HASHED_FIELD_COUNT {
            let mutated_payload = payload_of(&mutate_field(&event, field_index));
            prop_assert_ne!(&mutated_payload, &original_payload, "field {}", field_index);
            let mutated_leaf = leaf_hash(&salt, &mutated_payload);
            prop_assert_ne!(mutated_leaf, original_leaf, "field {}", field_index);
            prop_assert_ne!(
                chain_hash(&previous_chain_hash, &mutated_leaf),
                original_chain,
                "field {}",
                field_index
            );
        }
    }

    #[test]
    fn leaf_and_chain_hash_change_with_salt_and_previous_chain_hash(
        event in event_strategy(),
        salt in any::<Hash>(),
        previous_chain_hash in any::<Hash>(),
        flipped_bit in 0usize..256,
    ) {
        let payload = payload_of(&event);
        let leaf = leaf_hash(&salt, &payload);
        let mut other_salt = salt;
        other_salt[flipped_bit / 8] ^= 1 << (flipped_bit % 8);
        prop_assert_ne!(leaf_hash(&other_salt, &payload), leaf);

        let mut other_previous = previous_chain_hash;
        other_previous[flipped_bit / 8] ^= 1 << (flipped_bit % 8);
        prop_assert_ne!(
            chain_hash(&other_previous, &leaf),
            chain_hash(&previous_chain_hash, &leaf)
        );
    }

    #[test]
    fn canonical_payload_decodes_back_to_the_event_values(event in event_strategy()) {
        let payload = payload_of(&event);
        let decoded: Value = serde_json::from_slice(&payload)
            .unwrap_or_else(|error| panic!("payload bukan JSON: {error}"));

        prop_assert_eq!(
            serde_json::to_vec(&decoded).unwrap_or_else(|error| panic!("{error}")),
            payload.clone()
        );
        prop_assert_eq!(decoded["seq"].as_u64(), Some(event.seq));
        prop_assert_eq!(decoded["v"].as_u64(), Some(1));
        prop_assert_eq!(decimal_field(&decoded, "amount_usd"), Some(event.amount_usd));
        prop_assert_eq!(decimal_field(&decoded, "fee_usd"), Some(event.fee_usd));
        prop_assert_eq!(decimal_field(&decoded, "quantity"), event.quantity);
        prop_assert_eq!(decimal_field(&decoded, "price_usd"), event.price_usd);
        prop_assert_eq!(decoded["asset"].as_str(), event.asset.as_deref());
        prop_assert_eq!(decoded["note"].as_str(), event.note.as_deref());
        prop_assert_eq!(decoded["reverses_seq"].as_u64(), event.reverses_seq);
        prop_assert_eq!(decoded["source"].as_str(), event.source.as_deref());
        prop_assert_eq!(
            decoded["event_id"].as_str().map(str::to_string),
            event.event_id.map(|event_id| event_id.to_string())
        );
        prop_assert_eq!(
            serde_json::from_value::<EventType>(decoded["type"].clone()).ok(),
            Some(event.event_type)
        );
        for (field, value) in [("occurred_at", event.occurred_at), ("recorded_at", event.recorded_at)] {
            let parsed = decoded[field]
                .as_str()
                .and_then(|text| DateTime::parse_from_rfc3339(text).ok())
                .map(|at| at.with_timezone(&Utc));
            prop_assert_eq!(parsed, value, "{}", field);
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn merkle_proof_verifies_every_leaf_and_rejects_a_mutated_sibling(
        leaves in prop::collection::vec(any::<Hash>(), 1..=64),
        sibling_pick in any::<prop::sample::Index>(),
        flipped_bit in 0usize..256,
    ) {
        let root = merkle_root(&leaves).unwrap_or_else(|error| panic!("{error}"));
        for (index, leaf) in leaves.iter().enumerate() {
            let proof = merkle_proof(&leaves, index).unwrap_or_else(|error| panic!("{error}"));
            prop_assert!(verify_proof(leaf, &proof, &root), "index {}", index);

            if proof.siblings.is_empty() {
                prop_assert_eq!(leaves.len(), 1);
                prop_assert_eq!(root, *leaf);
                continue;
            }
            let mut tampered = proof.clone();
            let sibling_index = sibling_pick.index(tampered.siblings.len());
            tampered.siblings[sibling_index][flipped_bit / 8] ^= 1 << (flipped_bit % 8);
            prop_assert!(!verify_proof(leaf, &tampered, &root), "index {}", index);
        }
    }
}
