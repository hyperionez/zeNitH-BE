mod common;

use std::fs::File;
use std::path::PathBuf;

use common::sample_events;
use ledger_import::{parse_events, read_events_file, ImportError, MAX_IMPORT_FILE_BYTES};
use uuid::Uuid;

struct TempFile {
    path: PathBuf,
}

impl TempFile {
    fn sized(length: u64) -> Self {
        let path =
            std::env::temp_dir().join(format!("ledger_import_{}.json", Uuid::new_v4().simple()));
        File::create(&path)
            .and_then(|file| file.set_len(length))
            .unwrap_or_else(|error| panic!("file sementara gagal dibuat: {error}"));
        Self { path }
    }

    fn with_text(text: &str) -> Self {
        let file = Self::sized(0);
        std::fs::write(&file.path, text)
            .unwrap_or_else(|error| panic!("file sementara gagal ditulis: {error}"));
        file
    }
}

impl Drop for TempFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

#[test]
fn file_over_the_limit_is_rejected_before_reading() {
    let oversized = TempFile::sized(MAX_IMPORT_FILE_BYTES + 1);

    let result = read_events_file(&oversized.path);

    assert!(
        matches!(
            result,
            Err(ImportError::FileTooLarge { size, limit })
                if size == MAX_IMPORT_FILE_BYTES + 1 && limit == MAX_IMPORT_FILE_BYTES
        ),
        "{:?}",
        result.map(|text| text.len())
    );
}

#[test]
fn limit_is_sixteen_mebibytes() {
    assert_eq!(MAX_IMPORT_FILE_BYTES, 16 * 1024 * 1024);
}

#[test]
fn small_file_is_read_and_parsed() {
    let events = TempFile::with_text(&sample_events().to_string());

    let text = read_events_file(&events.path).unwrap();

    assert_eq!(parse_events(&text).unwrap().len(), 12);
}

#[test]
fn missing_file_is_a_read_error() {
    let missing = std::env::temp_dir().join(format!("ledger_import_{}.json", Uuid::new_v4()));

    assert!(matches!(
        read_events_file(&missing),
        Err(ImportError::ReadFailed(_))
    ));
}
