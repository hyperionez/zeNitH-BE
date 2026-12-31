use chrono::{DateTime, Duration, TimeZone, Utc};
use ledger_app::{record_event, Clock, EventDraft, SaltSource};
use ledger_core::EventType;
use rust_decimal::Decimal;
use sqlx::{PgPool, Row};
use uuid::Uuid;

mod common;

use common::TestDatabase;

const CHAIN_PRIMARY: i64 = 998;
const CHAIN_SECONDARY: i64 = 999;
const CONTRACT_ALPHA: &str = "0x1111111111111111111111111111111111111111";
const CONTRACT_BETA: &str = "0x2222222222222222222222222222222222222222";
const SAMPLE_TX_HASH: &str = "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

#[derive(Debug, PartialEq, Eq)]
struct StreamHeadRow {
    stream: i16,
    head_seq: i64,
    unanchored_count: i64,
    oldest_unanchored_at: Option<DateTime<Utc>>,
}

#[derive(Clone, Copy)]
struct AnchorScope<'a> {
    chain_id: i64,
    contract: &'a str,
    stream: i16,
}

fn scope(chain_id: i64, contract: &str, stream: i16) -> AnchorScope<'_> {
    AnchorScope {
        chain_id,
        contract,
        stream,
    }
}

fn expected_head(
    stream: i16,
    head_seq: i64,
    unanchored_count: i64,
    oldest_unanchored_at: Option<DateTime<Utc>>,
) -> StreamHeadRow {
    StreamHeadRow {
        stream,
        head_seq,
        unanchored_count,
        oldest_unanchored_at,
    }
}

struct FixedClock(DateTime<Utc>);

impl Clock for FixedClock {
    fn now(&self) -> DateTime<Utc> {
        self.0
    }
}

struct FixedSalt;

impl SaltSource for FixedSalt {
    fn next_salt(&self) -> Result<[u8; 32], ledger_app::AppError> {
        Ok([5_u8; 32])
    }
}

fn timestamp_at(base_hour: u32, offset_minutes: i64) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 20, base_hour, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("invalid base timestamp"))
        + Duration::minutes(offset_minutes)
}

fn five_timestamps(base_hour: u32) -> Vec<DateTime<Utc>> {
    (0..5)
        .map(|index| timestamp_at(base_hour, index * 10))
        .collect()
}

async fn read_stream_heads(pool: &PgPool) -> Vec<StreamHeadRow> {
    let rows = sqlx::query(
        "SELECT stream, head_seq, unanchored_count, oldest_unanchored_at \
         FROM metrics_stream_heads ORDER BY stream",
    )
    .fetch_all(pool)
    .await
    .unwrap_or_else(|error| panic!("query metrics_stream_heads failed: {error}"));

    rows.into_iter()
        .map(|row| StreamHeadRow {
            stream: row
                .try_get("stream")
                .unwrap_or_else(|error| panic!("stream column failed: {error}")),
            head_seq: row
                .try_get("head_seq")
                .unwrap_or_else(|error| panic!("head_seq column failed: {error}")),
            unanchored_count: row
                .try_get("unanchored_count")
                .unwrap_or_else(|error| panic!("unanchored_count column failed: {error}")),
            oldest_unanchored_at: row
                .try_get("oldest_unanchored_at")
                .unwrap_or_else(|error| panic!("oldest_unanchored_at column failed: {error}")),
        })
        .collect()
}

async fn seed_events(database: &TestDatabase, timestamps: &[DateTime<Utc>]) {
    for (index, recorded_at) in timestamps.iter().enumerate() {
        let clock = FixedClock(*recorded_at);
        record_event(
            &database.store,
            &clock,
            &FixedSalt,
            EventDraft {
                event_type: EventType::Deposit,
                asset: None,
                quantity: None,
                price_usd: None,
                amount_usd: Decimal::from(100 + i64::try_from(index).unwrap_or(0)),
                fee_usd: Decimal::ZERO,
                note: None,
                reverses_seq: None,
                occurred_at: *recorded_at - Duration::minutes(1),
                source: "manual".to_string(),
                to_asset: None,
                to_quantity: None,
            },
        )
        .await
        .unwrap_or_else(|error| panic!("record_event {index} failed: {error:?}"));
    }
}

async fn seed_forecasts(pool: &PgPool, timestamps: &[DateTime<Utc>]) {
    let run_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO model_runs \
         (run_id, task, model, asset, horizon_days, params, data_snapshot, git_commit, metrics, champion) \
         VALUES ($1, 'vol', 'ewma', 'BTC', 1, '{}'::jsonb, $2, 'testcommit', '{}'::jsonb, TRUE)",
    )
    .bind(run_id)
    .bind([3_u8; 32].as_slice())
    .execute(pool)
    .await
    .unwrap_or_else(|error| panic!("insert model_run failed: {error}"));

    for (index, created_at) in timestamps.iter().enumerate() {
        let seq = i64::try_from(index + 1).unwrap_or(i64::MAX);
        let valid_from = timestamp_at(0, 0) + Duration::days(seq);
        let valid_to = valid_from + Duration::days(1);
        sqlx::query(
            "INSERT INTO forecasts \
             (seq, forecast_id, created_at, model_run_id, asset, target, value, \
              valid_from, valid_to, hash_version, salt, leaf_hash, chain_hash) \
             VALUES ($1, $2, $3, $4, 'BTC', 'vol_1d', '0.025000000000', $5, $6, 1, $7, $8, $9)",
        )
        .bind(seq)
        .bind(Uuid::new_v4())
        .bind(*created_at)
        .bind(run_id)
        .bind(valid_from)
        .bind(valid_to)
        .bind([4_u8; 32].as_slice())
        .bind([5_u8; 32].as_slice())
        .bind([6_u8; 32].as_slice())
        .execute(pool)
        .await
        .unwrap_or_else(|error| panic!("insert forecast {seq} failed: {error}"));
    }
}

async fn seed_experiments(pool: &PgPool, timestamps: &[DateTime<Utc>]) {
    for (index, created_at) in timestamps.iter().enumerate() {
        let seq = i64::try_from(index + 1).unwrap_or(i64::MAX);
        sqlx::query(
            "INSERT INTO experiment_records \
             (seq, record_id, created_at, experiment_id, kind, protocol_hash, \
              testset_hash, git_commit, note, hash_version, salt, leaf_hash, chain_hash) \
             VALUES ($1, $2, $3, $4, 'result', $5, NULL, 'abc1234', 'synthetic', 1, $6, $7, $8)",
        )
        .bind(seq)
        .bind(Uuid::new_v4())
        .bind(*created_at)
        .bind(format!("exp-metrics-{seq:02}"))
        .bind([7_u8; 32].as_slice())
        .bind([8_u8; 32].as_slice())
        .bind([9_u8; 32].as_slice())
        .bind([10_u8; 32].as_slice())
        .execute(pool)
        .await
        .unwrap_or_else(|error| panic!("insert experiment_record {seq} failed: {error}"));
    }
}

async fn seed_all_streams(
    database: &TestDatabase,
) -> (Vec<DateTime<Utc>>, Vec<DateTime<Utc>>, Vec<DateTime<Utc>>) {
    let event_times = five_timestamps(1);
    let forecast_times = five_timestamps(2);
    let experiment_times = five_timestamps(3);
    seed_events(database, &event_times).await;
    seed_forecasts(&database.pool, &forecast_times).await;
    seed_experiments(&database.pool, &experiment_times).await;
    (event_times, forecast_times, experiment_times)
}

async fn insert_anchor(
    pool: &PgPool,
    target: AnchorScope<'_>,
    batch_id: i64,
    seq_range: (i64, i64),
    status: &str,
    created_at: DateTime<Utc>,
) {
    let tx_hash: Option<&str> = match status {
        "SUBMITTED" | "CONFIRMED" => Some(SAMPLE_TX_HASH),
        _ => None,
    };
    let block_number: Option<i64> = (status == "CONFIRMED").then_some(1000 + batch_id);
    let block_time: Option<DateTime<Utc>> =
        (status == "CONFIRMED").then_some(created_at + Duration::seconds(5));
    let error_text: Option<&str> = (status == "FAILED").then_some("simulated rpc failure");

    sqlx::query(
        "INSERT INTO anchors \
         (chain_id, contract, stream, batch_id, from_seq, to_seq, merkle_root, head_hash, \
          tx_hash, block_number, block_time, status, error, created_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12::anchor_status, $13, $14)",
    )
    .bind(target.chain_id)
    .bind(target.contract)
    .bind(target.stream)
    .bind(batch_id)
    .bind(seq_range.0)
    .bind(seq_range.1)
    .bind([0x1a_u8; 32].as_slice())
    .bind([0x2b_u8; 32].as_slice())
    .bind(tx_hash)
    .bind(block_number)
    .bind(block_time)
    .bind(status)
    .bind(error_text)
    .bind(created_at)
    .execute(pool)
    .await
    .unwrap_or_else(|error| panic!("insert anchor failed: {error}"));
}

#[tokio::test]
async fn metrics_stream_heads_returns_three_zero_rows_on_empty_database() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };

    assert_eq!(
        read_stream_heads(&database.pool).await,
        vec![
            expected_head(0, 0, 0, None),
            expected_head(1, 0, 0, None),
            expected_head(2, 0, 0, None),
        ]
    );

    database.drop_database().await;
}

#[tokio::test]
async fn metrics_stream_heads_counts_unanchored_and_confirmed_records_for_all_three_streams() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };

    let (event_times, forecast_times, experiment_times) = seed_all_streams(&database).await;

    assert_eq!(
        read_stream_heads(&database.pool).await,
        vec![
            expected_head(0, 5, 5, Some(event_times[0])),
            expected_head(1, 5, 5, Some(forecast_times[0])),
            expected_head(2, 5, 5, Some(experiment_times[0])),
        ]
    );

    for stream in [0_i16, 1_i16, 2_i16] {
        let target = scope(CHAIN_PRIMARY, CONTRACT_ALPHA, stream);
        let moment = timestamp_at(5, i64::from(stream));
        insert_anchor(&database.pool, target, 1, (1, 3), "CONFIRMED", moment).await;
    }

    assert_eq!(
        read_stream_heads(&database.pool).await,
        vec![
            expected_head(0, 5, 2, Some(event_times[3])),
            expected_head(1, 5, 2, Some(forecast_times[3])),
            expected_head(2, 5, 2, Some(experiment_times[3])),
        ]
    );

    for stream in [0_i16, 1_i16, 2_i16] {
        let target = scope(CHAIN_PRIMARY, CONTRACT_ALPHA, stream);
        let moment = timestamp_at(6, i64::from(stream));
        insert_anchor(&database.pool, target, 2, (4, 5), "CONFIRMED", moment).await;
    }

    assert_eq!(
        read_stream_heads(&database.pool).await,
        vec![
            expected_head(0, 5, 0, None),
            expected_head(1, 5, 0, None),
            expected_head(2, 5, 0, None),
        ]
    );

    database.drop_database().await;
}

#[tokio::test]
async fn metrics_stream_heads_ignores_non_confirmed_anchor_statuses() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };

    let (event_times, forecast_times, experiment_times) = seed_all_streams(&database).await;

    for (stream, status, minute) in [(0, "FAILED", 1), (1, "SUBMITTED", 2), (2, "PENDING", 3)] {
        let target = scope(CHAIN_PRIMARY, CONTRACT_ALPHA, stream);
        let moment = timestamp_at(4, minute);
        insert_anchor(&database.pool, target, 1, (1, 5), status, moment).await;
    }

    assert_eq!(
        read_stream_heads(&database.pool).await,
        vec![
            expected_head(0, 5, 5, Some(event_times[0])),
            expected_head(1, 5, 5, Some(forecast_times[0])),
            expected_head(2, 5, 5, Some(experiment_times[0])),
        ]
    );

    let target = scope(CHAIN_PRIMARY, CONTRACT_ALPHA, 0);
    insert_anchor(
        &database.pool,
        target,
        2,
        (1, 2),
        "CONFIRMED",
        timestamp_at(5, 1),
    )
    .await;
    for (batch_id, status, minute) in [(3, "PENDING", 2), (4, "SUBMITTED", 3), (5, "FAILED", 4)] {
        let moment = timestamp_at(5, minute);
        insert_anchor(&database.pool, target, batch_id, (3, 5), status, moment).await;
    }

    assert_eq!(
        read_stream_heads(&database.pool).await[0],
        expected_head(0, 5, 3, Some(event_times[2]))
    );

    database.drop_database().await;
}

#[tokio::test]
async fn metrics_stream_heads_handles_contract_redeploy_and_created_at_tie_breaking() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };

    let event_times = five_timestamps(1);
    let forecast_times = five_timestamps(2);
    seed_events(&database, &event_times).await;
    seed_forecasts(&database.pool, &forecast_times).await;

    let initial_time = timestamp_at(4, 0);
    for stream in [0_i16, 1_i16] {
        let alpha = scope(CHAIN_PRIMARY, CONTRACT_ALPHA, stream);
        insert_anchor(&database.pool, alpha, 1, (1, 5), "CONFIRMED", initial_time).await;
    }

    let before_redeploy = read_stream_heads(&database.pool).await;
    assert_eq!(before_redeploy[0], expected_head(0, 5, 0, None));
    assert_eq!(before_redeploy[1], expected_head(1, 5, 0, None));

    let redeploy_time = timestamp_at(5, 0);
    for (stream, status) in [(0_i16, "PENDING"), (1_i16, "FAILED")] {
        let beta = scope(CHAIN_PRIMARY, CONTRACT_BETA, stream);
        insert_anchor(&database.pool, beta, 1, (1, 5), status, redeploy_time).await;
    }

    let after_redeploy = read_stream_heads(&database.pool).await;
    assert_eq!(
        after_redeploy[0],
        expected_head(0, 5, 5, Some(event_times[0]))
    );
    assert_eq!(
        after_redeploy[1],
        expected_head(1, 5, 5, Some(forecast_times[0]))
    );

    let alpha_zero = scope(CHAIN_PRIMARY, CONTRACT_ALPHA, 0);
    let beta_zero = scope(CHAIN_PRIMARY, CONTRACT_BETA, 0);
    let confirm_time = timestamp_at(6, 0);
    insert_anchor(
        &database.pool,
        beta_zero,
        2,
        (1, 2),
        "CONFIRMED",
        confirm_time,
    )
    .await;
    assert_eq!(
        read_stream_heads(&database.pool).await[0],
        expected_head(0, 5, 3, Some(event_times[2]))
    );

    let shared_time = timestamp_at(7, 0);
    insert_anchor(
        &database.pool,
        alpha_zero,
        10,
        (1, 5),
        "PENDING",
        shared_time,
    )
    .await;
    insert_anchor(&database.pool, beta_zero, 9, (1, 5), "PENDING", shared_time).await;
    assert_eq!(
        read_stream_heads(&database.pool).await[0],
        expected_head(0, 5, 0, None)
    );

    insert_anchor(
        &database.pool,
        beta_zero,
        10,
        (1, 5),
        "PENDING",
        shared_time,
    )
    .await;
    assert_eq!(
        read_stream_heads(&database.pool).await[0],
        expected_head(0, 5, 3, Some(event_times[2]))
    );

    database.drop_database().await;
}

#[tokio::test]
async fn metrics_stream_heads_scopes_confirmed_boundary_by_chain_id_for_same_contract() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };

    let event_times = five_timestamps(1);
    seed_events(&database, &event_times).await;

    let primary = scope(CHAIN_PRIMARY, CONTRACT_ALPHA, 0);
    let secondary = scope(CHAIN_SECONDARY, CONTRACT_ALPHA, 0);

    insert_anchor(
        &database.pool,
        primary,
        1,
        (1, 5),
        "CONFIRMED",
        timestamp_at(4, 0),
    )
    .await;
    assert_eq!(
        read_stream_heads(&database.pool).await[0],
        expected_head(0, 5, 0, None)
    );

    insert_anchor(
        &database.pool,
        secondary,
        1,
        (1, 2),
        "CONFIRMED",
        timestamp_at(5, 0),
    )
    .await;
    assert_eq!(
        read_stream_heads(&database.pool).await[0],
        expected_head(0, 5, 3, Some(event_times[2]))
    );

    let tie_time = timestamp_at(6, 0);
    insert_anchor(&database.pool, primary, 2, (1, 5), "PENDING", tie_time).await;
    insert_anchor(&database.pool, secondary, 2, (3, 5), "PENDING", tie_time).await;
    assert_eq!(
        read_stream_heads(&database.pool).await[0],
        expected_head(0, 5, 3, Some(event_times[2]))
    );

    database.drop_database().await;
}

#[tokio::test]
async fn metrics_stream_heads_isolates_anchors_across_streams() {
    let Some(database) = TestDatabase::create().await else {
        return;
    };

    let (event_times, forecast_times, experiment_times) = seed_all_streams(&database).await;

    let alpha_zero = scope(CHAIN_PRIMARY, CONTRACT_ALPHA, 0);
    let alpha_one = scope(CHAIN_PRIMARY, CONTRACT_ALPHA, 1);
    let alpha_two = scope(CHAIN_PRIMARY, CONTRACT_ALPHA, 2);
    let beta_zero = scope(CHAIN_PRIMARY, CONTRACT_BETA, 0);

    insert_anchor(
        &database.pool,
        alpha_zero,
        1,
        (1, 5),
        "CONFIRMED",
        timestamp_at(4, 0),
    )
    .await;
    assert_eq!(
        read_stream_heads(&database.pool).await,
        vec![
            expected_head(0, 5, 0, None),
            expected_head(1, 5, 5, Some(forecast_times[0])),
            expected_head(2, 5, 5, Some(experiment_times[0])),
        ]
    );

    insert_anchor(
        &database.pool,
        alpha_one,
        1,
        (1, 3),
        "CONFIRMED",
        timestamp_at(5, 0),
    )
    .await;
    insert_anchor(
        &database.pool,
        beta_zero,
        1,
        (1, 5),
        "PENDING",
        timestamp_at(6, 0),
    )
    .await;
    assert_eq!(
        read_stream_heads(&database.pool).await,
        vec![
            expected_head(0, 5, 5, Some(event_times[0])),
            expected_head(1, 5, 2, Some(forecast_times[3])),
            expected_head(2, 5, 5, Some(experiment_times[0])),
        ]
    );

    insert_anchor(
        &database.pool,
        alpha_two,
        1,
        (1, 4),
        "CONFIRMED",
        timestamp_at(7, 0),
    )
    .await;
    assert_eq!(
        read_stream_heads(&database.pool).await,
        vec![
            expected_head(0, 5, 5, Some(event_times[0])),
            expected_head(1, 5, 2, Some(forecast_times[3])),
            expected_head(2, 5, 1, Some(experiment_times[4])),
        ]
    );

    database.drop_database().await;
}
