use adapter_postgres::PostgresLedgerStore;
use chrono::{DateTime, TimeZone, Utc};
use ledger_app::{
    AnchorConfig, AnchorKey, AnchorRecord, AnchorStatus, AnchorStore, ChainConfirmation,
    ContractAddress, PriceSnapshot, LEDGER_STREAM,
};
use rust_decimal::Decimal;
use sqlx::{AssertSqlSafe, Row};
use uuid::Uuid;

mod common;

use common::{connect_as_runtime_role, TestDatabase};

const TEST_RPC_URL: &str = "https://rpc.hyperliquid-testnet.xyz/evm";
const CONTRACT_ONE: &str = "0x1111111111111111111111111111111111111111";
const CONTRACT_TWO: &str = "0x2222222222222222222222222222222222222222";

fn must_contract(hex: &str) -> ContractAddress {
    hex.parse()
        .unwrap_or_else(|error| panic!("invalid contract {hex}: {error}"))
}

fn fixed_time(seconds_offset: i64) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 6, 1, 0, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("invalid base time"))
        + chrono::Duration::seconds(seconds_offset)
}

fn pending_record(
    key: AnchorKey,
    from_seq: u64,
    to_seq: u64,
    created_at: DateTime<Utc>,
) -> AnchorRecord {
    AnchorRecord {
        key,
        from_seq,
        to_seq,
        merkle_root: [0x1a; 32],
        head_hash: [0x2b; 32],
        tx_hash: None,
        block_number: None,
        block_time: None,
        status: AnchorStatus::Pending,
        error: None,
        created_at,
    }
}

#[tokio::test]
async fn anchor_config_round_trips_and_updates_singleton() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };

    let empty = database
        .store
        .load_anchor_config()
        .await
        .unwrap_or_else(|error| panic!("load_anchor_config failed: {error}"));
    assert_eq!(empty, None);

    let first = AnchorConfig {
        rpc_url: TEST_RPC_URL.to_string(),
        chain_id: 998,
        contract: must_contract(CONTRACT_ONE),
        perp_indices: vec![],
    };
    database
        .store
        .save_anchor_config(&first)
        .await
        .unwrap_or_else(|error| panic!("save empty perp_indices config failed: {error}"));
    let loaded_first = database
        .store
        .load_anchor_config()
        .await
        .unwrap_or_else(|error| panic!("load first config failed: {error}"));
    assert_eq!(loaded_first, Some(first));

    let updated = AnchorConfig {
        rpc_url: "https://rpc.example.test/evm".to_string(),
        chain_id: 999,
        contract: must_contract(CONTRACT_TWO),
        perp_indices: vec![0, 3, u32::MAX],
    };
    database
        .store
        .save_anchor_config(&updated)
        .await
        .unwrap_or_else(|error| panic!("update config failed: {error}"));
    let loaded_updated = database
        .store
        .load_anchor_config()
        .await
        .unwrap_or_else(|error| panic!("load updated config failed: {error}"));
    assert_eq!(loaded_updated, Some(updated));

    database.drop_database().await;
}

#[tokio::test]
async fn stream_advisory_lock_blocks_second_caller_and_releases_on_drop() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };

    let first_lock = database
        .store
        .try_lock_stream(LEDGER_STREAM)
        .await
        .unwrap_or_else(|error| panic!("first try_lock_stream failed: {error}"));
    assert!(first_lock.is_some());

    let second_lock = database
        .store
        .try_lock_stream(LEDGER_STREAM)
        .await
        .unwrap_or_else(|error| panic!("second try_lock_stream failed: {error}"));
    assert!(second_lock.is_none());

    let other_stream_lock = database
        .store
        .try_lock_stream(1)
        .await
        .unwrap_or_else(|error| panic!("other stream try_lock_stream failed: {error}"));
    assert!(other_stream_lock.is_some());

    drop(first_lock);
    let immediate = database
        .store
        .try_lock_stream(LEDGER_STREAM)
        .await
        .unwrap_or_else(|error| panic!("immediate reacquire try_lock_stream failed: {error}"));
    assert!(
        immediate.is_some(),
        "stream lock was not immediately released after dropping PostgresStreamLock"
    );
    drop(immediate);

    for iteration in 0..10 {
        let lock = database
            .store
            .try_lock_stream(LEDGER_STREAM)
            .await
            .unwrap_or_else(|error| panic!("iteration {iteration} lock failed: {error}"));
        assert!(
            lock.is_some(),
            "iteration {iteration} failed to immediately reacquire lock after drop"
        );
        drop(lock);
    }

    drop(other_stream_lock);
    database.drop_database().await;
}

#[tokio::test]
async fn anchors_filters_by_chain_contract_stream_and_orders_by_batch_id() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };

    let contract_one = must_contract(CONTRACT_ONE);
    let contract_two = must_contract(CONTRACT_TWO);

    let key_b2 = AnchorKey {
        chain_id: 998,
        contract: contract_one,
        stream: 0,
        batch_id: 2,
    };
    let key_b1 = AnchorKey {
        chain_id: 998,
        contract: contract_one,
        stream: 0,
        batch_id: 1,
    };
    let key_other_chain = AnchorKey {
        chain_id: 999,
        contract: contract_one,
        stream: 0,
        batch_id: 1,
    };
    let key_other_contract = AnchorKey {
        chain_id: 998,
        contract: contract_two,
        stream: 0,
        batch_id: 1,
    };
    let key_other_stream = AnchorKey {
        chain_id: 998,
        contract: contract_one,
        stream: 1,
        batch_id: 1,
    };

    database
        .store
        .upsert_pending(&pending_record(key_b2, 3, 5, fixed_time(20)))
        .await
        .unwrap_or_else(|error| panic!("insert b2 failed: {error}"));
    database
        .store
        .upsert_pending(&pending_record(key_b1, 1, 2, fixed_time(10)))
        .await
        .unwrap_or_else(|error| panic!("insert b1 failed: {error}"));
    database
        .store
        .upsert_pending(&pending_record(key_other_chain, 1, 1, fixed_time(30)))
        .await
        .unwrap_or_else(|error| panic!("insert other chain failed: {error}"));
    database
        .store
        .upsert_pending(&pending_record(key_other_contract, 1, 1, fixed_time(40)))
        .await
        .unwrap_or_else(|error| panic!("insert other contract failed: {error}"));
    database
        .store
        .upsert_pending(&pending_record(key_other_stream, 1, 1, fixed_time(50)))
        .await
        .unwrap_or_else(|error| panic!("insert other stream failed: {error}"));

    let filtered = database
        .store
        .anchors(998, contract_one, 0)
        .await
        .unwrap_or_else(|error| panic!("anchors query failed: {error}"));
    assert_eq!(filtered.len(), 2);
    assert_eq!(filtered[0].key, key_b1);
    assert_eq!(filtered[1].key, key_b2);

    let other_contract_rows = database
        .store
        .anchors(998, contract_two, 0)
        .await
        .unwrap_or_else(|error| panic!("anchors other contract failed: {error}"));
    assert_eq!(other_contract_rows.len(), 1);
    assert_eq!(other_contract_rows[0].key, key_other_contract);

    database.drop_database().await;
}

#[tokio::test]
async fn anchor_lifecycle_retry_and_save_prices_u32_u64_max_work_for_runtime_role() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };

    let role = format!("ledger_anchor_runtime_{}", Uuid::new_v4().simple());
    let runtime_pool = connect_as_runtime_role(&database, &role).await;
    let runtime_store = PostgresLedgerStore::from_pool(runtime_pool.clone());

    let config = AnchorConfig {
        rpc_url: TEST_RPC_URL.to_string(),
        chain_id: 998,
        contract: must_contract(CONTRACT_ONE),
        perp_indices: vec![0, 1, u32::MAX],
    };
    runtime_store
        .save_anchor_config(&config)
        .await
        .unwrap_or_else(|error| panic!("runtime save_anchor_config failed: {error}"));
    assert_eq!(
        runtime_store
            .load_anchor_config()
            .await
            .unwrap_or_else(|error| panic!("runtime load_anchor_config failed: {error}")),
        Some(config.clone())
    );

    let key = AnchorKey {
        chain_id: config.chain_id,
        contract: config.contract,
        stream: LEDGER_STREAM,
        batch_id: 1,
    };
    let first_time = fixed_time(100);
    runtime_store
        .upsert_pending(&pending_record(key, 1, 2, first_time))
        .await
        .unwrap_or_else(|error| panic!("upsert_pending failed: {error}"));
    runtime_store
        .mark_failed(key, "temporary network error")
        .await
        .unwrap_or_else(|error| panic!("mark_failed failed: {error}"));

    let retry_time = fixed_time(200);
    let mut retried = pending_record(key, 1, 3, retry_time);
    retried.merkle_root = [0x3c; 32];
    retried.head_hash = [0x4d; 32];
    runtime_store
        .upsert_pending(&retried)
        .await
        .unwrap_or_else(|error| panic!("retry upsert_pending failed: {error}"));

    let tx_hash = [0x5e; 32];
    runtime_store
        .mark_submitted(key, tx_hash)
        .await
        .unwrap_or_else(|error| panic!("mark_submitted failed: {error}"));

    let block_time = fixed_time(250);
    let confirmation = ChainConfirmation {
        from_seq: 1,
        to_seq: 3,
        merkle_root: [0x3c; 32],
        head_hash: [0x4d; 32],
        block_number: 12_345,
        block_time: Some(block_time),
    };
    runtime_store
        .mark_confirmed(key, confirmation)
        .await
        .unwrap_or_else(|error| panic!("mark_confirmed failed: {error}"));

    let records = runtime_store
        .anchors(config.chain_id, config.contract, LEDGER_STREAM)
        .await
        .unwrap_or_else(|error| panic!("anchors failed: {error}"));
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].status, AnchorStatus::Confirmed);
    assert_eq!(records[0].from_seq, 1);
    assert_eq!(records[0].to_seq, 3);
    assert_eq!(records[0].merkle_root, [0x3c; 32]);
    assert_eq!(records[0].head_hash, [0x4d; 32]);
    assert_eq!(records[0].tx_hash, Some(tx_hash));
    assert_eq!(records[0].block_number, Some(12_345));
    assert_eq!(records[0].block_time, Some(block_time));
    assert_eq!(records[0].error, None);
    assert_eq!(records[0].created_at, retry_time);

    let prices = vec![
        PriceSnapshot {
            perp_index: 0,
            raw_oracle_px: Some(0),
        },
        PriceSnapshot {
            perp_index: 1,
            raw_oracle_px: None,
        },
        PriceSnapshot {
            perp_index: u32::MAX,
            raw_oracle_px: Some(u64::MAX),
        },
    ];
    runtime_store
        .save_prices(key, &prices)
        .await
        .unwrap_or_else(|error| panic!("save_prices failed: {error}"));

    runtime_store
        .save_prices(
            key,
            &[PriceSnapshot {
                perp_index: u32::MAX,
                raw_oracle_px: Some(123),
            }],
        )
        .await
        .unwrap_or_else(|error| panic!("idempotent save_prices failed: {error}"));

    let rows = sqlx::query(
        "SELECT perp_index, raw_oracle_px FROM anchor_prices \
         WHERE chain_id = $1 AND contract = $2 AND stream = $3 AND batch_id = $4 \
         ORDER BY perp_index",
    )
    .bind(998_i64)
    .bind(CONTRACT_ONE)
    .bind(0_i16)
    .bind(1_i64)
    .fetch_all(&runtime_pool)
    .await
    .unwrap_or_else(|error| panic!("select anchor_prices failed: {error}"));

    assert_eq!(rows.len(), 3);
    let first_index: i64 = rows[0]
        .try_get("perp_index")
        .unwrap_or_else(|error| panic!("row 0 perp_index failed: {error}"));
    let first_px: Option<Decimal> = rows[0]
        .try_get("raw_oracle_px")
        .unwrap_or_else(|error| panic!("row 0 raw_oracle_px failed: {error}"));
    assert_eq!(first_index, 0);
    assert_eq!(first_px, Some(Decimal::ZERO));

    let second_index: i64 = rows[1]
        .try_get("perp_index")
        .unwrap_or_else(|error| panic!("row 1 perp_index failed: {error}"));
    let second_px: Option<Decimal> = rows[1]
        .try_get("raw_oracle_px")
        .unwrap_or_else(|error| panic!("row 1 raw_oracle_px failed: {error}"));
    assert_eq!(second_index, 1);
    assert_eq!(second_px, None);

    let third_index: i64 = rows[2]
        .try_get("perp_index")
        .unwrap_or_else(|error| panic!("row 2 perp_index failed: {error}"));
    let third_px: Option<Decimal> = rows[2]
        .try_get("raw_oracle_px")
        .unwrap_or_else(|error| panic!("row 2 raw_oracle_px failed: {error}"));
    assert_eq!(third_index, i64::from(u32::MAX));
    assert_eq!(third_px, Some(Decimal::from(u64::MAX)));

    runtime_pool.close().await;
    let admin_pool = database.admin_pool.clone();
    database.drop_database().await;
    sqlx::query(AssertSqlSafe(format!("DROP ROLE \"{role}\"")))
        .execute(&admin_pool)
        .await
        .unwrap_or_else(|error| panic!("DROP ROLE failed: {error}"));
}
