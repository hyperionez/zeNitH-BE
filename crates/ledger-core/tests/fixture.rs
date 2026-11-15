//! Differential test: `replay` Rust harus memberi hasil yang sama persis dengan oracle Python
//! untuk setiap case di `spec/fixtures/ledger-v1.json`.
//! Case dengan `expected: null` adalah riwayat yang wajib ditolak.

use ledger_core::{replay, Event, LedgerState};
use serde::Deserialize;

#[derive(Deserialize)]
struct FixtureCase {
    name: String,
    events: Vec<Event>,
    expected: Option<LedgerState>,
}

#[derive(Deserialize)]
struct FixtureFile {
    cases: Vec<FixtureCase>,
}

#[test]
fn replay_matches_python_oracle() {
    let fixture_json = include_str!("../../../spec/fixtures/ledger-v1.json");
    let fixture: FixtureFile = serde_json::from_str(fixture_json).unwrap();
    assert_eq!(fixture.cases.len(), 21);

    for case in &fixture.cases {
        match (&replay(&case.events), &case.expected) {
            (Ok(actual_state), Some(expected_state)) => {
                assert_eq!(actual_state, expected_state, "{}", case.name)
            }
            (Err(_), None) => {}
            (Ok(_), None) => panic!("{} seharusnya ditolak", case.name),
            (Err(error), Some(_)) => panic!("{} seharusnya diterima: {error}", case.name),
        }
    }
}
