use ledger_app::{
    hex_text, parse_hex_bytes, record_experiment, verify_experiment_links, AnchorCycleOutcome,
    Clock, ExperimentDraft, ExperimentStore, SaltSource,
};
use ledger_hash::{ExperimentKind, Hash};
use uuid::Uuid;

pub const USAGE: &str = "pemakaian: ledger-experiment record --experiment-id <id> \
--kind <preregistration|result|amendment> --protocol-hash <64 hex> [--testset-hash <64 hex>] \
--git-commit <rev> --note <teks> | verify | anchor";

const RECORD_FLAGS: [&str; 6] = [
    "--experiment-id",
    "--kind",
    "--protocol-hash",
    "--testset-hash",
    "--git-commit",
    "--note",
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordArguments {
    pub experiment_id: String,
    pub kind: ExperimentKind,
    pub protocol_hash: Hash,
    pub testset_hash: Option<Hash>,
    pub git_commit: String,
    pub note: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    Record(RecordArguments),
    Verify,
    Anchor,
}

fn parse_hash_argument(flag: &str, text: &str) -> Result<Hash, String> {
    let invalid = || format!("{flag} harus 64 digit hex");
    let digits = text.strip_prefix("0x").unwrap_or(text);
    parse_hex_bytes(&format!("0x{digits}"))
        .and_then(|bytes| Hash::try_from(bytes).ok())
        .ok_or_else(invalid)
}

fn parse_record(arguments: &[String]) -> Result<RecordArguments, String> {
    let mut values: [Option<&str>; RECORD_FLAGS.len()] = [None; RECORD_FLAGS.len()];
    for pair in arguments.chunks(2) {
        let [flag, value] = pair else {
            return Err(USAGE.to_string());
        };
        let slot = RECORD_FLAGS
            .iter()
            .position(|known| known == flag)
            .and_then(|position| values.get_mut(position))
            .ok_or_else(|| USAGE.to_string())?;
        if slot.replace(value.as_str()).is_some() {
            return Err(format!("{flag} diberikan dua kali"));
        }
    }
    let [experiment_id, kind, protocol_hash, testset_hash, git_commit, note] = values;
    let required = |value: Option<&str>, flag: &str| {
        value
            .map(str::to_string)
            .ok_or_else(|| format!("{flag} wajib diisi"))
    };
    let [experiment_flag, kind_flag, protocol_flag, testset_flag, commit_flag, note_flag] =
        RECORD_FLAGS;
    Ok(RecordArguments {
        experiment_id: required(experiment_id, experiment_flag)?,
        kind: ExperimentKind::from_code(&required(kind, kind_flag)?)
            .ok_or_else(|| format!("{kind_flag} tidak dikenal"))?,
        protocol_hash: parse_hash_argument(
            protocol_flag,
            &required(protocol_hash, protocol_flag)?,
        )?,
        testset_hash: testset_hash
            .map(|text| parse_hash_argument(testset_flag, text))
            .transpose()?,
        git_commit: required(git_commit, commit_flag)?,
        note: required(note, note_flag)?,
    })
}

pub fn parse_args(arguments: &[String]) -> Result<Command, String> {
    match arguments.split_first() {
        Some((command, rest)) if command == "record" => parse_record(rest).map(Command::Record),
        Some((command, [])) if command == "verify" => Ok(Command::Verify),
        Some((command, [])) if command == "anchor" => Ok(Command::Anchor),
        _ => Err(USAGE.to_string()),
    }
}

pub async fn record(
    store: &impl ExperimentStore,
    clock: &impl Clock,
    salts: &impl SaltSource,
    record_id: Uuid,
    arguments: RecordArguments,
) -> Result<String, String> {
    let draft = ExperimentDraft {
        record_id,
        experiment_id: arguments.experiment_id,
        kind: arguments.kind,
        protocol_hash: arguments.protocol_hash,
        testset_hash: arguments.testset_hash,
        git_commit: arguments.git_commit,
        note: arguments.note,
    };
    let stored = record_experiment(store, clock, salts, draft)
        .await
        .map_err(|error| error.to_string())?;
    Ok(format!(
        "seq {}\nrecord_id {}\nleaf_hash {}\nchain_hash {}\n",
        stored.record.seq,
        stored.record.record_id,
        hex_text(&stored.leaf_hash),
        hex_text(&stored.chain_hash)
    ))
}

pub async fn verify(store: &impl ExperimentStore) -> Result<String, String> {
    let experiments = store
        .load_experiments()
        .await
        .map_err(|error| error.to_string())?;
    verify_experiment_links(&experiments).map_err(|error| error.to_string())?;
    let head = experiments
        .last()
        .map_or_else(|| "-".to_string(), |stored| hex_text(&stored.chain_hash));
    Ok(format!("records {}\nhead_hash {head}\n", experiments.len()))
}

pub fn describe_outcome(outcome: &AnchorCycleOutcome) -> String {
    match outcome {
        AnchorCycleOutcome::NothingToAnchor {
            synced_batches,
            last_batch_id,
            last_to_seq,
        } => format!(
            "nothing_to_anchor last_batch {last_batch_id} last_seq {last_to_seq} synced {synced_batches}\n"
        ),
        AnchorCycleOutcome::Submitted {
            batch_id,
            tx_hash,
            synced_batches,
        } => format!(
            "submitted batch {batch_id} tx {} synced {synced_batches}\n",
            hex_text(tx_hash)
        ),
        AnchorCycleOutcome::Confirmed {
            batch_id,
            from_seq,
            to_seq,
            block_number,
            synced_batches,
        } => format!(
            "confirmed batch {batch_id} seq {from_seq}-{to_seq} block {block_number} synced {synced_batches}\n"
        ),
    }
}
