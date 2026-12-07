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

fn assert_fixture_matches(fixture_json: &str, expected_count: usize) {
    let fixture: FixtureFile = serde_json::from_str(fixture_json)
        .unwrap_or_else(|error| panic!("fixture JSON tidak valid: {error}"));
    assert_eq!(fixture.cases.len(), expected_count);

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

#[test]
fn replay_matches_python_oracle() {
    assert_fixture_matches(include_str!("../../../spec/fixtures/ledger-v2.json"), 37);
}

#[test]
fn replay_matches_python_oracle_v3() {
    assert_fixture_matches(include_str!("../../../spec/fixtures/ledger-v3.json"), 70);
}
