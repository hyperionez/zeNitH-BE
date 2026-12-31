use std::time::Duration;

use chrono::{DateTime, Utc};
use ledger_hash::Hash;

use super::checks::{
    anchored_time, batch_root, check_stream_state, confirmation_from_chain,
    ensure_record_matches_chain, head_at, key_for, record_from_confirmation,
};
use super::{
    alarm, anchor_error, AnchorConfig, AnchorFailureKind, AnchorKey, AnchorReceipt, AnchorRecord,
    AnchorStatus, AnchorStore, AnchorSubmission, ChainAnchor, ChainConfirmation, ChainErrorKind,
    ChainItem, OnChainStream, EXPERIMENT_STREAM, FORECAST_STREAM, LEDGER_STREAM,
    RECEIPT_FIRST_WAIT, RECEIPT_MAX_WAIT, RECEIPT_TOTAL_WAIT, SUBMITTED_STALE_AFTER,
};
use crate::experiment::{verify_experiment_links, ExperimentStore};
use crate::forecast::{verify_forecast_links, ForecastStore};
use crate::use_cases::{event_count, verify_links};
use crate::{AppError, Clock, LedgerStore, Sleeper, StoredEvent};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AnchorCycleOutcome {
    NothingToAnchor {
        synced_batches: u64,
        last_batch_id: u64,
        last_to_seq: u64,
    },
    Submitted {
        batch_id: u64,
        tx_hash: Hash,
        synced_batches: u64,
    },
    Confirmed {
        batch_id: u64,
        from_seq: u64,
        to_seq: u64,
        block_number: u64,
        synced_batches: u64,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChainHistory {
    pub head: Option<(u64, Hash)>,
    pub last_batch_id: u64,
    pub anchored_to_seq: u64,
    pub unanchored_events: u64,
}

pub async fn run_anchor_cycle(
    ledger: &impl LedgerStore,
    store: &impl AnchorStore,
    chain: &impl ChainAnchor,
    sleeper: &impl Sleeper,
    clock: &impl Clock,
    stream: u8,
) -> Result<AnchorCycleOutcome, AppError> {
    ensure_stream(stream, LEDGER_STREAM)?;
    let config = checked_config(store, chain).await?;
    let _stream_lock = lock_stream(store, stream).await?;
    let events = verified_events(ledger).await?;
    run_locked_cycle(store, chain, sleeper, clock, &config, stream, &events).await
}

pub async fn run_forecast_anchor_cycle(
    forecasts: &impl ForecastStore,
    store: &impl AnchorStore,
    chain: &impl ChainAnchor,
    sleeper: &impl Sleeper,
    clock: &impl Clock,
) -> Result<AnchorCycleOutcome, AppError> {
    let config = checked_config(store, chain).await?;
    let _stream_lock = lock_stream(store, FORECAST_STREAM).await?;
    let stored = forecasts.load_forecasts().await?;
    verify_forecast_links(&stored).map_err(|error| match error {
        AppError::Tampered { seq, reason } => alarm(format!("forecast #{seq}: {reason}")),
        other => other,
    })?;
    run_locked_cycle(
        store,
        chain,
        sleeper,
        clock,
        &config,
        FORECAST_STREAM,
        &stored,
    )
    .await
}

pub async fn run_experiment_anchor_cycle(
    experiments: &impl ExperimentStore,
    store: &impl AnchorStore,
    chain: &impl ChainAnchor,
    sleeper: &impl Sleeper,
    clock: &impl Clock,
) -> Result<AnchorCycleOutcome, AppError> {
    let config = checked_config(store, chain).await?;
    let _stream_lock = lock_stream(store, EXPERIMENT_STREAM).await?;
    let stored = experiments.load_experiments().await?;
    verify_experiment_links(&stored).map_err(|error| match error {
        AppError::Tampered { seq, reason } => alarm(format!("experiment #{seq}: {reason}")),
        other => other,
    })?;
    run_locked_cycle(
        store,
        chain,
        sleeper,
        clock,
        &config,
        EXPERIMENT_STREAM,
        &stored,
    )
    .await
}

async fn lock_stream<Store: AnchorStore>(
    store: &Store,
    stream: u8,
) -> Result<Store::StreamLock, AppError> {
    store
        .try_lock_stream(stream)
        .await?
        .ok_or_else(|| anchor_error(AnchorFailureKind::Busy, format!("stream {stream}")))
}

async fn run_locked_cycle(
    store: &impl AnchorStore,
    chain: &impl ChainAnchor,
    sleeper: &impl Sleeper,
    clock: &impl Clock,
    config: &AnchorConfig,
    stream: u8,
    events: &[impl ChainItem],
) -> Result<AnchorCycleOutcome, AppError> {
    let on_chain = chain.stream_state(stream).await?;
    check_stream_state(stream, on_chain)?;
    let records = store
        .anchors(config.chain_id, config.contract, stream)
        .await?;
    ensure_chain_not_behind(&records, on_chain, events)?;
    let synced_batches =
        sync_with_chain(store, chain, config, stream, &records, on_chain, events).await?;
    check_latest_head(chain, stream, on_chain, events).await?;

    let next_key = key_for(config, stream, on_chain.last_batch_id.saturating_add(1));
    let open_record = records.iter().find(|record| record.key == next_key);
    if let Some(outcome) = resolve_open_record(
        store,
        chain,
        clock,
        open_record,
        events,
        on_chain.last_to_seq.saturating_add(1),
        synced_batches,
    )
    .await?
    {
        return Ok(outcome);
    }

    let from_seq = on_chain.last_to_seq.saturating_add(1);
    let to_seq = event_count(events.len());
    if from_seq > to_seq {
        return Ok(AnchorCycleOutcome::NothingToAnchor {
            synced_batches,
            last_batch_id: on_chain.last_batch_id,
            last_to_seq: on_chain.last_to_seq,
        });
    }
    let submission = AnchorSubmission {
        stream,
        batch_id: next_key.batch_id,
        from_seq,
        to_seq,
        merkle_root: batch_root(events, from_seq, to_seq)?,
        head_hash: head_at(events, to_seq)?,
        perp_indices: config.perp_indices.clone(),
    };
    submit_and_confirm(
        store,
        chain,
        sleeper,
        clock,
        next_key,
        &submission,
        synced_batches,
    )
    .await
}

pub async fn verify_history_against_chain(
    ledger: &impl LedgerStore,
    store: &impl AnchorStore,
    chain: &impl ChainAnchor,
    stream: u8,
) -> Result<ChainHistory, AppError> {
    ensure_stream(stream, LEDGER_STREAM)?;
    checked_config(store, chain).await?;
    let events = verified_events(ledger).await?;
    let on_chain = chain.stream_state(stream).await?;
    check_stream_state(stream, on_chain)?;
    if on_chain.last_to_seq > event_count(events.len()) {
        return Err(alarm(format!(
            "chain meng-anchor sampai #{} tapi ledger hanya punya {} event",
            on_chain.last_to_seq,
            events.len()
        )));
    }
    check_latest_head(chain, stream, on_chain, &events).await?;
    let head = events
        .last()
        .map(|head_event| (head_event.event.seq, head_event.chain_hash));
    Ok(ChainHistory {
        head,
        last_batch_id: on_chain.last_batch_id,
        anchored_to_seq: on_chain.last_to_seq,
        unanchored_events: event_count(events.len()).saturating_sub(on_chain.last_to_seq),
    })
}

fn ensure_stream(stream: u8, expected: u8) -> Result<(), AppError> {
    if stream != expected {
        return Err(anchor_error(
            AnchorFailureKind::InvalidConfig,
            format!("stream {stream} tidak dilayani siklus ini"),
        ));
    }
    Ok(())
}

async fn checked_config(
    store: &impl AnchorStore,
    chain: &impl ChainAnchor,
) -> Result<AnchorConfig, AppError> {
    let config = store.load_anchor_config().await?.ok_or_else(|| {
        anchor_error(
            AnchorFailureKind::NotConfigured,
            "isi RPC, chain id, dan alamat kontrak",
        )
    })?;
    config.validate()?;
    if chain.contract() != config.contract {
        return Err(anchor_error(
            AnchorFailureKind::InvalidConfig,
            "klien chain memakai alamat kontrak yang berbeda dari pengaturan",
        ));
    }
    let rpc_chain_id = chain.chain_id().await?;
    if rpc_chain_id != config.chain_id {
        return Err(anchor_error(
            AnchorFailureKind::Chain(ChainErrorKind::WrongChain),
            format!(
                "RPC melapor chain {rpc_chain_id}, pengaturan {}",
                config.chain_id
            ),
        ));
    }
    Ok(config)
}

async fn verified_events(ledger: &impl LedgerStore) -> Result<Vec<StoredEvent>, AppError> {
    let events = ledger.load_all().await?;
    verify_links(&events).map_err(|error| match error {
        AppError::Tampered { seq, reason } => alarm(format!("event #{seq}: {reason}")),
        other => other,
    })?;
    Ok(events)
}

fn ensure_chain_not_behind(
    records: &[AnchorRecord],
    on_chain: OnChainStream,
    events: &[impl ChainItem],
) -> Result<(), AppError> {
    let confirmed_batch = records
        .iter()
        .filter(|record| record.status == AnchorStatus::Confirmed)
        .map(|record| record.key.batch_id)
        .max()
        .unwrap_or(0);
    let confirmed_to_seq = records
        .iter()
        .filter(|record| record.status == AnchorStatus::Confirmed)
        .map(|record| record.to_seq)
        .max()
        .unwrap_or(0);
    if confirmed_to_seq > on_chain.last_to_seq {
        return Err(alarm(format!(
            "DB mencatat anchor sampai #{confirmed_to_seq}, chain hanya sampai #{}",
            on_chain.last_to_seq
        )));
    }
    if confirmed_batch > on_chain.last_batch_id {
        return Err(alarm(format!(
            "chain hanya punya {} batch, DB mencatat {confirmed_batch} batch terkonfirmasi: testnet di-reset atau kontrak salah",
            on_chain.last_batch_id
        )));
    }
    if on_chain.last_to_seq > event_count(events.len()) {
        return Err(alarm(format!(
            "chain meng-anchor sampai #{} tapi ledger hanya punya {} event",
            on_chain.last_to_seq,
            events.len()
        )));
    }
    Ok(())
}

async fn sync_with_chain(
    store: &impl AnchorStore,
    chain: &impl ChainAnchor,
    config: &AnchorConfig,
    stream: u8,
    records: &[AnchorRecord],
    on_chain: OnChainStream,
    events: &[impl ChainItem],
) -> Result<u64, AppError> {
    let latest_confirmed = records
        .iter()
        .filter(|record| record.status == AnchorStatus::Confirmed)
        .map(|record| record.key.batch_id)
        .max();
    let mut expected_from = 1;
    let mut synced = 0;
    for batch_id in 1..=on_chain.last_batch_id {
        let key = key_for(config, stream, batch_id);
        let existing = records.iter().find(|record| record.key == key);
        if let Some(record) = existing.filter(|record| record.status == AnchorStatus::Confirmed) {
            if record.from_seq != expected_from {
                return Err(alarm(format!(
                    "batch {batch_id} di DB mulai #{}, seharusnya #{expected_from}",
                    record.from_seq
                )));
            }
            if latest_confirmed == Some(batch_id) {
                let anchored = chain.anchor_at(stream, batch_id).await?;
                ensure_record_matches_chain(record, &anchored)?;
            }
            expected_from = record.to_seq.saturating_add(1);
            continue;
        }
        let anchored = chain.anchor_at(stream, batch_id).await?;
        if anchored.from_seq != expected_from {
            return Err(alarm(format!(
                "batch {batch_id} di chain mulai #{}, seharusnya #{expected_from}",
                anchored.from_seq
            )));
        }
        let confirmation = confirmation_from_chain(batch_id, &anchored, events)?;
        let submitted_tx = existing
            .filter(|record| record.status == AnchorStatus::Submitted)
            .and_then(|record| record.tx_hash);
        let receipt = match submitted_tx {
            Some(tx_hash) => chain.receipt(tx_hash).await?,
            None => None,
        }
        .filter(|receipt| receipt.success && receipt.block_number == anchored.block_number);
        if existing.is_none() {
            store
                .upsert_pending(&record_from_confirmation(
                    key,
                    &confirmation,
                    anchored_time(&anchored),
                ))
                .await?;
        }
        if submitted_tx.is_some() && receipt.is_none() {
            store
                .mark_failed(key, "tx ini bukan yang meng-anchor batch di chain")
                .await?;
        }
        store.mark_confirmed(key, confirmation).await?;
        if let Some(receipt) = receipt {
            store.save_prices(key, &receipt.prices).await?;
        }
        expected_from = anchored.to_seq.saturating_add(1);
        synced += 1;
    }
    if expected_from.saturating_sub(1) != on_chain.last_to_seq {
        return Err(alarm(format!(
            "batch di chain berakhir di #{}, state stream di #{}",
            expected_from.saturating_sub(1),
            on_chain.last_to_seq
        )));
    }
    Ok(synced)
}

async fn check_latest_head(
    chain: &impl ChainAnchor,
    stream: u8,
    on_chain: OnChainStream,
    events: &[impl ChainItem],
) -> Result<(), AppError> {
    if on_chain.last_batch_id == 0 {
        if on_chain.last_to_seq != 0 {
            return Err(alarm(format!(
                "stream {stream} di chain belum punya batch tapi melapor event terakhir #{}",
                on_chain.last_to_seq
            )));
        }
        return Ok(());
    }
    let latest = chain.anchor_at(stream, on_chain.last_batch_id).await?;
    if on_chain.last_batch_id == 1 && latest.from_seq != 1 {
        return Err(alarm(format!(
            "batch 1 di chain mulai #{}, seharusnya #1",
            latest.from_seq
        )));
    }
    if latest.to_seq != on_chain.last_to_seq {
        return Err(alarm(format!(
            "batch {} di chain berakhir di #{}, state stream di #{}",
            on_chain.last_batch_id, latest.to_seq, on_chain.last_to_seq
        )));
    }
    confirmation_from_chain(on_chain.last_batch_id, &latest, events).map(|_| ())
}

async fn resolve_open_record(
    store: &impl AnchorStore,
    chain: &impl ChainAnchor,
    clock: &impl Clock,
    open_record: Option<&AnchorRecord>,
    events: &[impl ChainItem],
    expected_from: u64,
    synced_batches: u64,
) -> Result<Option<AnchorCycleOutcome>, AppError> {
    let Some(record) = open_record else {
        return Ok(None);
    };
    match (record.status, record.tx_hash) {
        (AnchorStatus::Submitted, Some(tx_hash)) => match chain.receipt(tx_hash).await? {
            Some(receipt) if receipt.success => {
                let outcome = confirm_receipt(
                    store,
                    chain,
                    record,
                    &receipt,
                    events,
                    expected_from,
                    synced_batches,
                )
                .await?;
                Ok(Some(outcome))
            }
            Some(receipt) => {
                store
                    .mark_failed(
                        record.key,
                        &format!("tx revert di blok {}", receipt.block_number),
                    )
                    .await?;
                Ok(None)
            }
            None if age(clock, record.created_at) < SUBMITTED_STALE_AFTER => {
                Ok(Some(AnchorCycleOutcome::Submitted {
                    batch_id: record.key.batch_id,
                    tx_hash,
                    synced_batches,
                }))
            }
            None => {
                store
                    .mark_failed(
                        record.key,
                        "tx tidak ditemukan di chain setelah batas tunggu",
                    )
                    .await?;
                Ok(None)
            }
        },
        (AnchorStatus::Submitted | AnchorStatus::Pending, _) => {
            store
                .mark_failed(record.key, "siklus sebelumnya berhenti sebelum tx terkirim")
                .await?;
            Ok(None)
        }
        (AnchorStatus::Failed | AnchorStatus::Confirmed, _) => Ok(None),
    }
}

async fn submit_and_confirm(
    store: &impl AnchorStore,
    chain: &impl ChainAnchor,
    sleeper: &impl Sleeper,
    clock: &impl Clock,
    key: AnchorKey,
    submission: &AnchorSubmission,
    synced_batches: u64,
) -> Result<AnchorCycleOutcome, AppError> {
    let record = AnchorRecord {
        key,
        from_seq: submission.from_seq,
        to_seq: submission.to_seq,
        merkle_root: submission.merkle_root,
        head_hash: submission.head_hash,
        tx_hash: None,
        block_number: None,
        block_time: None,
        status: AnchorStatus::Pending,
        error: None,
        created_at: clock.now(),
    };
    store.upsert_pending(&record).await?;
    let tx_hash = match chain.submit_anchor(submission).await {
        Ok(tx_hash) => tx_hash,
        Err(error) => {
            store.mark_failed(key, &error.to_string()).await?;
            return Err(error.into());
        }
    };
    store.mark_submitted(key, tx_hash).await?;

    let Some(receipt) = wait_for_receipt(chain, sleeper, tx_hash).await? else {
        return Ok(AnchorCycleOutcome::Submitted {
            batch_id: key.batch_id,
            tx_hash,
            synced_batches,
        });
    };
    if !receipt.success {
        let detail = format!("tx revert di blok {}", receipt.block_number);
        store.mark_failed(key, &detail).await?;
        return Err(anchor_error(
            AnchorFailureKind::Chain(ChainErrorKind::Reverted),
            detail,
        ));
    }
    let outcome =
        confirm_receipt_for(store, chain, key, submission, &receipt, synced_batches).await?;
    Ok(outcome)
}

async fn wait_for_receipt(
    chain: &impl ChainAnchor,
    sleeper: &impl Sleeper,
    tx_hash: Hash,
) -> Result<Option<AnchorReceipt>, AppError> {
    let mut wait = RECEIPT_FIRST_WAIT;
    let mut waited = Duration::ZERO;
    while waited < RECEIPT_TOTAL_WAIT {
        sleeper.sleep(wait).await;
        waited = waited.saturating_add(wait);
        match chain.receipt(tx_hash).await {
            Ok(Some(receipt)) => return Ok(Some(receipt)),
            Ok(None) => {}
            Err(error)
                if matches!(
                    error.kind,
                    ChainErrorKind::Network | ChainErrorKind::RateLimited
                ) => {}
            Err(error) => return Err(error.into()),
        }
        wait = wait.saturating_mul(2).min(RECEIPT_MAX_WAIT);
    }
    Ok(None)
}

async fn confirm_receipt(
    store: &impl AnchorStore,
    chain: &impl ChainAnchor,
    record: &AnchorRecord,
    receipt: &AnchorReceipt,
    events: &[impl ChainItem],
    expected_from: u64,
    synced_batches: u64,
) -> Result<AnchorCycleOutcome, AppError> {
    let key = record.key;
    let anchored = chain.anchor_at(key.stream, key.batch_id).await?;
    if anchored.from_seq != expected_from {
        return Err(alarm(format!(
            "batch {} di chain mulai #{}, seharusnya #{expected_from}",
            key.batch_id, anchored.from_seq
        )));
    }
    ensure_record_matches_chain(record, &anchored)?;
    let confirmation = confirmation_from_chain(key.batch_id, &anchored, events)?;
    if receipt.block_number != anchored.block_number {
        store
            .mark_failed(key, "tx ini bukan yang meng-anchor batch di chain")
            .await?;
        store.mark_confirmed(key, confirmation).await?;
        return Ok(confirmed_outcome(key, confirmation, synced_batches));
    }
    store.mark_confirmed(key, confirmation).await?;
    store.save_prices(key, &receipt.prices).await?;
    Ok(confirmed_outcome(key, confirmation, synced_batches))
}

async fn confirm_receipt_for(
    store: &impl AnchorStore,
    chain: &impl ChainAnchor,
    key: AnchorKey,
    submission: &AnchorSubmission,
    receipt: &AnchorReceipt,
    synced_batches: u64,
) -> Result<AnchorCycleOutcome, AppError> {
    let anchored = chain.anchor_at(key.stream, key.batch_id).await?;
    let matches_submission = anchored.from_seq == submission.from_seq
        && anchored.to_seq == submission.to_seq
        && anchored.merkle_root == submission.merkle_root
        && anchored.head_hash == submission.head_hash;
    if !matches_submission {
        return Err(alarm(format!(
            "isi batch {} di chain tidak sama dengan yang dikirim",
            key.batch_id
        )));
    }
    let confirmation = ChainConfirmation {
        from_seq: anchored.from_seq,
        to_seq: anchored.to_seq,
        merkle_root: anchored.merkle_root,
        head_hash: anchored.head_hash,
        block_number: anchored.block_number,
        block_time: anchored_time(&anchored),
    };
    store.mark_confirmed(key, confirmation).await?;
    store.save_prices(key, &receipt.prices).await?;
    Ok(confirmed_outcome(key, confirmation, synced_batches))
}

fn confirmed_outcome(
    key: AnchorKey,
    confirmation: ChainConfirmation,
    synced_batches: u64,
) -> AnchorCycleOutcome {
    AnchorCycleOutcome::Confirmed {
        batch_id: key.batch_id,
        from_seq: confirmation.from_seq,
        to_seq: confirmation.to_seq,
        block_number: confirmation.block_number,
        synced_batches,
    }
}

fn age(clock: &impl Clock, since: DateTime<Utc>) -> Duration {
    (clock.now() - since).to_std().unwrap_or(Duration::ZERO)
}
