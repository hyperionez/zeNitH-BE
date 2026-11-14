// impor: Event, LedgerState, replay dari crate ledger_core; Deserialize dari serde
use ledger_core::{Event,replay, LedgerState};
use serde::{Deserialize};
// struct Case: name, events, expected (bisa null)
// struct Fixture: cases

#[derive(Deserialize)]
pub struct Case {
    name : String,
    events: Vec<Event>,
    expected: Option<LedgerState>
}

#[derive(Deserialize)]
pub struct Fixture{
    cases: Vec<Case>,
}

#[test]
pub fn replay_fixture(){
    let text = include_str!("../../../spec/fixtures/ledger-v1.json");
    let fixture : Fixture = serde_json::from_str(text).unwrap();
    assert_eq!(fixture.cases.len(), 21);
    for case in &fixture.cases {
        match(&replay(&case.events), &case.expected){
            (Ok(state), Some(exp)) => assert_eq!(state,exp, "{}", case.name),
            (Err(_), None) => {},
            (Ok(_), None) => panic!("{} seharusnya ditolak", case.name),
            (Err(e), Some(_)) => panic!("{} seharusnya di terima {}", case.name, e)
        }
    }
}
// #[test] fn ...
//   baca file fixture saat compile (include_str!, path ../../../spec/fixtures/ledger-v1.json)
//   parse jadi Fixture (unwrap boleh di test)
//   pastikan jumlah case 21
//   untuk setiap case (pinjam, jangan ambil):
//     cocokkan (hasil replay, expected) ke 4 kombinasi di tabel