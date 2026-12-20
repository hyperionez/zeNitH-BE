use std::fmt::Display;
use std::str::FromStr;

use adapter_postgres::PostgresLedgerStore;
use chrono::{DateTime, TimeZone, Utc};
use ledger_app::{
    AnchorConfig, AnchorKey, AnchorRecord, AnchorStatus, AnchorStore, ChainConfirmation,
    ContractAddress, PriceSnapshot, LEDGER_STREAM,
};
use sqlx::{AssertSqlSafe, PgPool};
use uuid::Uuid;

mod common;

use common::{connect_as_runtime_role, TestDatabase};

const MIGRATION_0014_SQL: &str = include_str!("../migrations/0014_anchor_chain.sql");
const GRANTS_SQL: &str = include_str!("../../../infra/grants.sql");
const ML_GRANTS_SQL: &str = include_str!("../../../infra/ml-grants.sql");

const TEST_CHAIN_ID: u64 = 998;
const TEST_CONTRACT_HEX: &str = "0x1111111111111111111111111111111111111111";
const OTHER_CONTRACT_HEX: &str = "0x2222222222222222222222222222222222222222";
const ZERO_CONTRACT_HEX: &str = "0x0000000000000000000000000000000000000000";

fn must<T, E: Display>(result: Result<T, E>) -> T {
    result.unwrap_or_else(|error| panic!("{error}"))
}

fn fixed_time() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 15, 10, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("invalid timestamp"))
}

fn test_contract() -> ContractAddress {
    must(ContractAddress::from_str(TEST_CONTRACT_HEX))
}

fn other_contract() -> ContractAddress {
    must(ContractAddress::from_str(OTHER_CONTRACT_HEX))
}

fn sample_key(batch_id: u64) -> AnchorKey {
    AnchorKey {
        chain_id: TEST_CHAIN_ID,
        contract: test_contract(),
        stream: LEDGER_STREAM,
        batch_id,
    }
}

fn sample_record(key: AnchorKey, from_seq: u64, to_seq: u64) -> AnchorRecord {
    AnchorRecord {
        key,
        from_seq,
        to_seq,
        merkle_root: [0x11; 32],
        head_hash: [0x22; 32],
        tx_hash: None,
        block_number: None,
        block_time: None,
        status: AnchorStatus::Pending,
        error: None,
        created_at: fixed_time(),
    }
}

fn sample_confirmation(from_seq: u64, to_seq: u64) -> ChainConfirmation {
    ChainConfirmation {
        from_seq,
        to_seq,
        merkle_root: [0x11; 32],
        head_hash: [0x22; 32],
        block_number: 100,
        block_time: Some(fixed_time()),
    }
}

async fn assert_sqlstate(pool: &PgPool, statement: &str, expected_codes: &[&str]) {
    let error = sqlx::query(AssertSqlSafe(statement.to_string()))
        .execute(pool)
        .await
        .err()
        .unwrap_or_else(|| panic!("expected SQL error for: {statement}"));
    let code = error
        .as_database_error()
        .and_then(|database_error| database_error.code())
        .map(|code| code.to_string());
    assert!(
        code.as_deref()
            .is_some_and(|actual| expected_codes.contains(&actual)),
        "expected SQLSTATE in {expected_codes:?}, got {code:?} for {statement}: {error}"
    );
}

#[test]
fn grants_sql_enforces_least_privilege_on_anchor_tables() {
    let anchor_settings_lines: Vec<&str> = GRANTS_SQL
        .lines()
        .filter(|line| line.contains("TABLE anchor_settings"))
        .collect();
    assert_eq!(anchor_settings_lines.len(), 1);
    let settings_grant = anchor_settings_lines[0];
    assert!(settings_grant.contains("SELECT, INSERT, UPDATE ON TABLE anchor_settings"));
    assert!(!settings_grant.contains("DELETE"));
    assert!(!settings_grant.contains("TRUNCATE"));

    let anchors_lines: Vec<&str> = GRANTS_SQL
        .lines()
        .filter(|line| line.contains("TABLE anchors "))
        .collect();
    assert_eq!(anchors_lines.len(), 1);
    let anchors_grant = anchors_lines[0];
    assert!(anchors_grant.contains("SELECT, INSERT, UPDATE ("));
    assert!(!anchors_grant.contains("DELETE"));
    assert!(!anchors_grant.contains("TRUNCATE"));
    let update_columns = anchors_grant
        .split_once("UPDATE (")
        .and_then(|(_, rest)| rest.split_once(')'))
        .map(|(columns, _)| columns)
        .unwrap_or("");
    for immutable_key_column in ["chain_id", "contract", "stream", "batch_id"] {
        assert!(
            !update_columns
                .split(',')
                .any(|column| column.trim() == immutable_key_column),
            "anchors UPDATE grant must not include key column {immutable_key_column}"
        );
    }

    let anchor_prices_lines: Vec<&str> = GRANTS_SQL
        .lines()
        .filter(|line| line.contains("TABLE anchor_prices"))
        .collect();
    assert_eq!(anchor_prices_lines.len(), 1);
    let prices_grant = anchor_prices_lines[0];
    assert!(prices_grant.contains("SELECT, INSERT ON TABLE anchor_prices"));
    assert!(!prices_grant.contains("UPDATE"));
    assert!(!prices_grant.contains("DELETE"));
    assert!(!prices_grant.contains("TRUNCATE"));
}

#[test]
fn ml_grants_sql_never_exposes_anchor_tables() {
    for table_name in ["anchor_settings", "anchors", "anchor_prices"] {
        assert!(
            !ML_GRANTS_SQL.contains(table_name),
            "ml-grants.sql must never reference {table_name}"
        );
    }
}

#[test]
fn migration_0014_defines_required_constraints_and_confirmed_immutability_trigger() {
    assert!(MIGRATION_0014_SQL.contains("CREATE TABLE anchor_settings"));
    assert!(MIGRATION_0014_SQL.contains("PRIMARY KEY (chain_id, contract, stream, batch_id)"));
    assert!(MIGRATION_0014_SQL.contains("anchors_status_fields"));
    assert!(MIGRATION_0014_SQL.contains("anchor_prices_anchor_fkey"));
    assert!(MIGRATION_0014_SQL.contains("anchor_prices_raw_px_range"));
    assert!(MIGRATION_0014_SQL.contains("CREATE FUNCTION anchors_guard_confirmed()"));
    assert!(MIGRATION_0014_SQL.contains("BEFORE UPDATE OR DELETE ON anchors"));
    assert!(MIGRATION_0014_SQL.contains("IF OLD.status = 'CONFIRMED' THEN"));
}

#[test]
fn migration_0014_forbids_zero_contract_in_anchors_and_truncate_on_confirmed_tables() {
    let anchors_contract_constraint = MIGRATION_0014_SQL
        .lines()
        .find(|line| line.contains("anchors_contract_format"))
        .unwrap_or("");
    assert!(
        anchors_contract_constraint.contains(ZERO_CONTRACT_HEX),
        "anchors_contract_format CHECK must reject zero contract address {ZERO_CONTRACT_HEX}"
    );
    assert!(
        MIGRATION_0014_SQL.contains("BEFORE TRUNCATE ON anchors"),
        "0014_anchor_chain.sql must add a BEFORE TRUNCATE trigger on anchors to prevent bypassing CONFIRMED immutability"
    );
    assert!(
        MIGRATION_0014_SQL.contains("BEFORE UPDATE OR DELETE ON anchor_prices"),
        "0014_anchor_chain.sql must forbid UPDATE and DELETE on anchor_prices"
    );
    assert!(
        MIGRATION_0014_SQL.contains("BEFORE TRUNCATE ON anchor_prices"),
        "0014_anchor_chain.sql must forbid TRUNCATE on anchor_prices"
    );
}

#[tokio::test]
async fn postgres_anchor_store_rejects_illegal_status_transitions_and_preserves_key_isolation() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let store = &database.store;
    let primary_key = sample_key(1);
    let tx_hash = [0xAA; 32];

    assert!(store.mark_submitted(primary_key, tx_hash).await.is_err());
    assert!(store
        .mark_confirmed(primary_key, sample_confirmation(1, 2))
        .await
        .is_err());
    assert!(store.mark_failed(primary_key, "missing").await.is_err());

    must(
        store
            .upsert_pending(&sample_record(primary_key, 1, 2))
            .await,
    );
    must(store.mark_submitted(primary_key, tx_hash).await);

    assert!(store
        .upsert_pending(&sample_record(primary_key, 1, 2))
        .await
        .is_err());
    assert!(store.mark_submitted(primary_key, [0xBB; 32]).await.is_err());

    must(store.mark_failed(primary_key, "reverted").await);
    assert!(store.mark_submitted(primary_key, [0xCC; 32]).await.is_err());
    assert!(store.mark_failed(primary_key, "again").await.is_err());

    must(
        store
            .upsert_pending(&sample_record(primary_key, 1, 2))
            .await,
    );
    must(store.mark_submitted(primary_key, [0xDD; 32]).await);
    must(
        store
            .mark_confirmed(primary_key, sample_confirmation(1, 2))
            .await,
    );

    assert!(store
        .upsert_pending(&sample_record(primary_key, 1, 2))
        .await
        .is_err());
    assert!(store.mark_submitted(primary_key, [0xEE; 32]).await.is_err());
    assert!(store
        .mark_confirmed(primary_key, sample_confirmation(1, 2))
        .await
        .is_err());
    assert!(store.mark_failed(primary_key, "immutable").await.is_err());

    let other_chain = AnchorKey {
        chain_id: 999,
        ..primary_key
    };
    let other_contract_key = AnchorKey {
        contract: other_contract(),
        ..primary_key
    };
    let other_stream = AnchorKey {
        stream: 1,
        ..primary_key
    };
    for isolated_key in [other_chain, other_contract_key, other_stream] {
        must(
            store
                .upsert_pending(&sample_record(isolated_key, 1, 1))
                .await,
        );
    }
    let primary_rows = must(
        store
            .anchors(TEST_CHAIN_ID, test_contract(), LEDGER_STREAM)
            .await,
    );
    database.drop_database().await;

    assert_eq!(primary_rows.len(), 1);
    assert_eq!(primary_rows[0].status, AnchorStatus::Confirmed);
}

#[tokio::test]
async fn confirmed_anchor_trigger_rejects_direct_update_and_delete() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let key = sample_key(1);
    must(
        database
            .store
            .upsert_pending(&sample_record(key, 1, 2))
            .await,
    );
    must(
        database
            .store
            .mark_confirmed(key, sample_confirmation(1, 2))
            .await,
    );

    assert_sqlstate(
        &database.pool,
        "UPDATE anchors SET error = 'tampered' WHERE batch_id = 1",
        &["23514"],
    )
    .await;
    assert_sqlstate(
        &database.pool,
        "UPDATE anchors SET status = 'FAILED', block_number = NULL WHERE batch_id = 1",
        &["23514"],
    )
    .await;
    assert_sqlstate(
        &database.pool,
        "DELETE FROM anchors WHERE batch_id = 1",
        &["23514"],
    )
    .await;

    let remaining = must(
        database
            .store
            .anchors(TEST_CHAIN_ID, test_contract(), LEDGER_STREAM)
            .await,
    );
    database.drop_database().await;

    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].status, AnchorStatus::Confirmed);
}

#[tokio::test]
async fn migration_0014_check_constraints_reject_invalid_anchor_rows() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let pool = &database.pool;

    let invalid_statements = [
        format!(
            "INSERT INTO anchor_settings (singleton, rpc_url, chain_id, contract, perp_indices) \
             VALUES (false, 'https://rpc.example/evm', 998, '{TEST_CONTRACT_HEX}', '{{}}')"
        ),
        format!(
            "INSERT INTO anchor_settings (singleton, rpc_url, chain_id, contract, perp_indices) \
             VALUES (true, 'ftp://rpc.example/evm', 998, '{TEST_CONTRACT_HEX}', '{{}}')"
        ),
        format!(
            "INSERT INTO anchor_settings (singleton, rpc_url, chain_id, contract, perp_indices) \
             VALUES (true, 'https://rpc.example/evm', 0, '{TEST_CONTRACT_HEX}', '{{}}')"
        ),
        format!(
            "INSERT INTO anchor_settings (singleton, rpc_url, chain_id, contract, perp_indices) \
             VALUES (true, 'https://rpc.example/evm', 998, '{ZERO_CONTRACT_HEX}', '{{}}')"
        ),
        format!(
            "INSERT INTO anchor_settings (singleton, rpc_url, chain_id, contract, perp_indices) \
             VALUES (true, 'https://rpc.example/evm', 998, '{TEST_CONTRACT_HEX}', '{{0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16}}')"
        ),
        format!(
            "INSERT INTO anchor_settings (singleton, rpc_url, chain_id, contract, perp_indices) \
             VALUES (true, 'https://rpc.example/evm', 998, '{TEST_CONTRACT_HEX}', '{{4294967296}}')"
        ),
        format!(
            "INSERT INTO anchors (chain_id, contract, stream, batch_id, from_seq, to_seq, merkle_root, head_hash, status) \
             VALUES (998, '{ZERO_CONTRACT_HEX}', 0, 1, 1, 2, decode(repeat('11', 32), 'hex'), decode(repeat('22', 32), 'hex'), 'PENDING')"
        ),
        format!(
            "INSERT INTO anchors (chain_id, contract, stream, batch_id, from_seq, to_seq, merkle_root, head_hash, status) \
             VALUES (998, '{TEST_CONTRACT_HEX}', 0, 1, 1, 2, decode(repeat('11', 32), 'hex'), decode(repeat('22', 32), 'hex'), 'SUBMITTED')"
        ),
        format!(
            "INSERT INTO anchors (chain_id, contract, stream, batch_id, from_seq, to_seq, merkle_root, head_hash, status) \
             VALUES (998, '{TEST_CONTRACT_HEX}', 0, 1, 1, 2, decode(repeat('11', 32), 'hex'), decode(repeat('22', 32), 'hex'), 'CONFIRMED')"
        ),
        format!(
            "INSERT INTO anchors (chain_id, contract, stream, batch_id, from_seq, to_seq, merkle_root, head_hash, status) \
             VALUES (998, '{TEST_CONTRACT_HEX}', 0, 1, 1, 2, decode('11', 'hex'), decode(repeat('22', 32), 'hex'), 'PENDING')"
        ),
        format!(
            "INSERT INTO anchor_prices (chain_id, contract, stream, batch_id, perp_index, raw_oracle_px) \
             VALUES (998, '{TEST_CONTRACT_HEX}', 0, 99, 0, 100)"
        ),
    ];

    for statement in invalid_statements {
        assert_sqlstate(pool, &statement, &["23503", "23514"]).await;
    }

    database.drop_database().await;
}

#[tokio::test]
async fn runtime_role_grants_enforce_least_privilege_on_anchor_tables() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let runtime_role = format!("ledger_runtime_anchor_{}", Uuid::new_v4().simple());
    let runtime_pool = connect_as_runtime_role(&database, &runtime_role).await;
    let runtime_store = PostgresLedgerStore::from_pool(runtime_pool.clone());

    let config = AnchorConfig {
        rpc_url: "https://rpc.testnet.example/evm".to_string(),
        chain_id: TEST_CHAIN_ID,
        contract: test_contract(),
        perp_indices: vec![0, u32::MAX],
    };
    must(runtime_store.save_anchor_config(&config).await);
    assert_eq!(must(runtime_store.load_anchor_config().await), Some(config));

    let key = sample_key(1);
    must(
        runtime_store
            .upsert_pending(&sample_record(key, 1, 2))
            .await,
    );
    must(runtime_store.mark_submitted(key, [0xAA; 32]).await);
    must(
        runtime_store
            .mark_confirmed(key, sample_confirmation(1, 2))
            .await,
    );
    must(
        runtime_store
            .save_prices(
                key,
                &[
                    PriceSnapshot {
                        perp_index: 0,
                        raw_oracle_px: Some(u64::MAX),
                    },
                    PriceSnapshot {
                        perp_index: u32::MAX,
                        raw_oracle_px: None,
                    },
                ],
            )
            .await,
    );

    let pending_key = sample_key(2);
    must(
        runtime_store
            .upsert_pending(&sample_record(pending_key, 3, 4))
            .await,
    );

    let forbidden_statements = [
        "DELETE FROM anchors WHERE batch_id = 2",
        "TRUNCATE TABLE anchors",
        "UPDATE anchors SET chain_id = 999 WHERE batch_id = 2",
        &format!("UPDATE anchors SET contract = '{OTHER_CONTRACT_HEX}' WHERE batch_id = 2"),
        "UPDATE anchors SET stream = 1 WHERE batch_id = 2",
        "UPDATE anchors SET batch_id = 99 WHERE batch_id = 2",
        "UPDATE anchor_prices SET raw_oracle_px = 1 WHERE batch_id = 1",
        "DELETE FROM anchor_prices WHERE batch_id = 1",
        "TRUNCATE TABLE anchor_prices",
        "DELETE FROM anchor_settings",
        "TRUNCATE TABLE anchor_settings",
    ];
    for statement in forbidden_statements {
        assert_sqlstate(&runtime_pool, statement, &["42501"]).await;
    }

    runtime_pool.close().await;
    let admin_pool = database.admin_pool.clone();
    database.drop_database().await;
    let drop_role = format!("DROP ROLE IF EXISTS \"{runtime_role}\"");
    let _ = sqlx::query(AssertSqlSafe(drop_role))
        .execute(&admin_pool)
        .await;
}

#[tokio::test]
async fn postgres_stream_advisory_lock_prevents_concurrent_access_and_releases_on_drop() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let first_lock = must(database.store.try_lock_stream(LEDGER_STREAM).await)
        .unwrap_or_else(|| panic!("expected first advisory lock"));
    assert!(must(database.store.try_lock_stream(LEDGER_STREAM).await).is_none());
    let other_stream_lock = must(database.store.try_lock_stream(1).await);
    assert!(other_stream_lock.is_some());
    drop(other_stream_lock);
    drop(first_lock);

    let mut reacquired = false;
    for _ in 0..20 {
        if let Some(lock) = must(database.store.try_lock_stream(LEDGER_STREAM).await) {
            drop(lock);
            reacquired = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    database.drop_database().await;
    assert!(
        reacquired,
        "advisory lock must be released after dropping PostgresStreamLock"
    );
}

#[tokio::test]
async fn triggers_forbid_truncate_on_anchors_and_mutation_on_anchor_prices() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let key = sample_key(1);
    must(
        database
            .store
            .upsert_pending(&sample_record(key, 1, 2))
            .await,
    );
    must(
        database
            .store
            .mark_confirmed(key, sample_confirmation(1, 2))
            .await,
    );
    must(
        database
            .store
            .save_prices(
                key,
                &[
                    PriceSnapshot {
                        perp_index: 0,
                        raw_oracle_px: Some(u64::MAX),
                    },
                    PriceSnapshot {
                        perp_index: u32::MAX,
                        raw_oracle_px: None,
                    },
                ],
            )
            .await,
    );
    must(
        database
            .store
            .save_prices(
                key,
                &[PriceSnapshot {
                    perp_index: 0,
                    raw_oracle_px: Some(123),
                }],
            )
            .await,
    );

    let saved_price: Option<rust_decimal::Decimal> = must(
        sqlx::query_scalar(
            "SELECT raw_oracle_px FROM anchor_prices WHERE batch_id = 1 AND perp_index = 0",
        )
        .fetch_one(&database.pool)
        .await,
    );
    assert_eq!(saved_price, Some(rust_decimal::Decimal::from(u64::MAX)));

    assert_sqlstate(
        &database.pool,
        "TRUNCATE TABLE anchors",
        &["0A000", "P0001"],
    )
    .await;
    assert_sqlstate(&database.pool, "TRUNCATE TABLE anchors CASCADE", &["P0001"]).await;
    assert_sqlstate(
        &database.pool,
        "UPDATE anchor_prices SET raw_oracle_px = 1 WHERE batch_id = 1 AND perp_index = 0",
        &["P0001"],
    )
    .await;
    assert_sqlstate(
        &database.pool,
        "DELETE FROM anchor_prices WHERE batch_id = 1",
        &["P0001"],
    )
    .await;
    assert_sqlstate(&database.pool, "TRUNCATE TABLE anchor_prices", &["P0001"]).await;

    let price_count: i64 = must(
        sqlx::query_scalar("SELECT count(*) FROM anchor_prices WHERE batch_id = 1")
            .fetch_one(&database.pool)
            .await,
    );
    database.drop_database().await;
    assert_eq!(price_count, 2);
}

#[tokio::test]
async fn postgres_mark_confirmed_clears_tx_hash_from_failed_and_pending_but_preserves_from_submitted(
) {
    let Some(database) = TestDatabase::create().await else {
        return;
    };
    let store = &database.store;
    let failed_key = sample_key(1);
    let pending_key = sample_key(2);
    let submitted_key = sample_key(3);
    let reverted_tx = [0x9F; 32];
    let confirmed_tx = [0xA1; 32];

    must(store.upsert_pending(&sample_record(failed_key, 1, 2)).await);
    must(store.mark_submitted(failed_key, reverted_tx).await);
    must(store.mark_failed(failed_key, "tx reverted").await);

    let rows_before_confirm = must(
        store
            .anchors(TEST_CHAIN_ID, test_contract(), LEDGER_STREAM)
            .await,
    );
    assert_eq!(rows_before_confirm.len(), 1);
    assert_eq!(rows_before_confirm[0].status, AnchorStatus::Failed);
    assert_eq!(rows_before_confirm[0].tx_hash, Some(reverted_tx));

    must(
        store
            .mark_confirmed(failed_key, sample_confirmation(1, 2))
            .await,
    );

    must(
        store
            .upsert_pending(&sample_record(pending_key, 3, 4))
            .await,
    );
    must(
        store
            .mark_confirmed(pending_key, sample_confirmation(3, 4))
            .await,
    );

    must(
        store
            .upsert_pending(&sample_record(submitted_key, 5, 6))
            .await,
    );
    must(store.mark_submitted(submitted_key, confirmed_tx).await);
    must(
        store
            .mark_confirmed(submitted_key, sample_confirmation(5, 6))
            .await,
    );

    let rows_after_confirm = must(
        store
            .anchors(TEST_CHAIN_ID, test_contract(), LEDGER_STREAM)
            .await,
    );
    database.drop_database().await;

    assert_eq!(rows_after_confirm.len(), 3);
    assert_eq!(rows_after_confirm[0].status, AnchorStatus::Confirmed);
    assert_eq!(rows_after_confirm[0].tx_hash, None);
    assert_eq!(rows_after_confirm[1].status, AnchorStatus::Confirmed);
    assert_eq!(rows_after_confirm[1].tx_hash, None);
    assert_eq!(rows_after_confirm[2].status, AnchorStatus::Confirmed);
    assert_eq!(rows_after_confirm[2].tx_hash, Some(confirmed_tx));
}
