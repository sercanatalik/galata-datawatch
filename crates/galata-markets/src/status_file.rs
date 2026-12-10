//! **A status document, read from the status folder, with the last good copy
//! kept a moment** (`keep-last-status-read`).
//!
//! Every service replaces its report by writing a temporary file and renaming
//! it over the old one. In one container that is atomic. Read from another
//! container over the shared folder, the name is missing for about 200 ms at
//! each replacement (measured 2026-12-10), so a single read can find no file
//! where one has stood for days.
//!
//! ```text
//!   read ok ---------> the document, and it becomes the kept copy
//!   read fails ------> the kept copy, where it was read in the last 10 s
//!   or is not JSON     nothing, where it was not
//! ```
//!
//! The kept copy is judged as any report is: by what it states and by the
//! heartbeat inside it, which only gets older. So a kept copy delays "this
//! report is gone" by the window, never "this service stopped".

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::Value;

/// How long a copy stands in for a read that failed: two of galata-exec's
/// writes, far under every limit a report is judged stale by.
pub const KEPT: Duration = Duration::from_secs(10);

/// Each status document as last read successfully, by file name.
#[derive(Debug, Clone)]
pub struct Kept {
    inner: Arc<Mutex<Inner>>,
}

#[derive(Debug)]
struct Inner {
    /// How long a copy stands in, micros.
    window_micros: i64,
    /// The document and when it was read, micros, by file name.
    read: HashMap<String, (i64, Value)>,
}

impl Default for Kept {
    fn default() -> Kept {
        Kept {
            inner: Arc::new(Mutex::new(Inner {
                window_micros: KEPT.as_micros() as i64,
                read: HashMap::new(),
            })),
        }
    }
}

impl Kept {
    /// Keep a copy for `window` instead of [`KEPT`].
    pub fn keep_for(&self, window: Duration) {
        self.lock().window_micros = window.as_micros() as i64;
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Whether the copy read at `at` still stands in at `now`. A clock that
    /// went backwards keeps nothing.
    fn young(window_micros: i64, at: i64, now: i64) -> bool {
        (0..window_micros).contains(&now.saturating_sub(at))
    }

    /// **The document `name` in `folder`, as of `now_micros`.** The file is
    /// always read: a document that reads and parses is returned and kept. One
    /// that does not is answered by the kept copy while that is young enough,
    /// and by nothing after.
    pub fn read(&self, folder: &Path, name: &str, now_micros: i64) -> Option<Value> {
        let fresh = std::fs::read(folder.join(name))
            .ok()
            .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok());
        let mut inner = self.lock();
        match fresh {
            Some(document) => {
                inner
                    .read
                    .insert(name.to_string(), (now_micros, document.clone()));
                Some(document)
            }
            None => {
                let window = inner.window_micros;
                inner
                    .read
                    .get(name)
                    .filter(|(at, _)| Kept::young(window, *at, now_micros))
                    .map(|(_, document)| document.clone())
            }
        }
    }

    /// **The names in `folder` from `prefix` to `.json`**, as listed now, and
    /// those of them read lately that the listing misses: a report missing
    /// from the listing for a moment is still asked for by [`Kept::read`].
    pub fn names(&self, folder: &Path, prefix: &str, now_micros: i64) -> Vec<String> {
        let named = |name: &str| name.starts_with(prefix) && name.ends_with(".json");
        let mut names: Vec<String> = std::fs::read_dir(folder)
            .into_iter()
            .flatten()
            .filter_map(Result::ok)
            .map(|entry| entry.file_name().to_string_lossy().to_string())
            .filter(|name| named(name))
            .collect();
        let inner = self.lock();
        for (name, (at, _)) in &inner.read {
            if named(name)
                && Kept::young(inner.window_micros, *at, now_micros)
                && !names.contains(name)
            {
                names.push(name.clone());
            }
        }
        names.sort();
        names
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const SECOND: i64 = 1_000_000;

    fn folder() -> tempfile::TempDir {
        tempfile::tempdir().unwrap()
    }

    fn write(dir: &tempfile::TempDir, name: &str, value: &Value) {
        std::fs::write(dir.path().join(name), value.to_string()).unwrap();
    }

    #[test]
    fn a_document_that_reads_is_returned() {
        let dir = folder();
        write(&dir, "exec-example.json", &json!({"heartbeat_ms": 1}));
        let kept = Kept::default();
        assert_eq!(
            kept.read(dir.path(), "exec-example.json", 0),
            Some(json!({"heartbeat_ms": 1}))
        );
    }

    #[test]
    fn a_missing_file_reads_as_the_kept_copy_for_ten_seconds_and_no_longer() {
        let dir = folder();
        write(&dir, "exec-example.json", &json!({"heartbeat_ms": 1}));
        let kept = Kept::default();
        kept.read(dir.path(), "exec-example.json", 100 * SECOND);
        std::fs::remove_file(dir.path().join("exec-example.json")).unwrap();
        assert_eq!(
            kept.read(dir.path(), "exec-example.json", 109 * SECOND),
            Some(json!({"heartbeat_ms": 1})),
            "within the ten seconds"
        );
        assert_eq!(
            kept.read(dir.path(), "exec-example.json", 110 * SECOND),
            None,
            "after them"
        );
        // A read answered by the copy does not make the copy younger.
        assert_eq!(
            kept.read(dir.path(), "exec-example.json", 111 * SECOND),
            None
        );
    }

    #[test]
    fn an_invalid_file_reads_as_the_kept_copy() {
        let dir = folder();
        write(&dir, "exec-example.json", &json!({"heartbeat_ms": 1}));
        let kept = Kept::default();
        kept.read(dir.path(), "exec-example.json", 100 * SECOND);
        std::fs::write(dir.path().join("exec-example.json"), "{\"heartbeat").unwrap();
        assert_eq!(
            kept.read(dir.path(), "exec-example.json", 101 * SECOND),
            Some(json!({"heartbeat_ms": 1}))
        );
        assert_eq!(
            kept.read(dir.path(), "exec-example.json", 120 * SECOND),
            None
        );
    }

    #[test]
    fn a_file_never_read_is_nothing() {
        let dir = folder();
        let kept = Kept::default();
        assert_eq!(kept.read(dir.path(), "exec-example.json", 0), None);
        std::fs::write(dir.path().join("exec-example.json"), "not json").unwrap();
        assert_eq!(kept.read(dir.path(), "exec-example.json", 0), None);
    }

    #[test]
    fn a_later_good_read_replaces_the_copy() {
        let dir = folder();
        let kept = Kept::default();
        write(&dir, "exec-example.json", &json!({"heartbeat_ms": 1}));
        kept.read(dir.path(), "exec-example.json", 100 * SECOND);
        write(&dir, "exec-example.json", &json!({"heartbeat_ms": 2}));
        assert_eq!(
            kept.read(dir.path(), "exec-example.json", 108 * SECOND),
            Some(json!({"heartbeat_ms": 2})),
            "the file is the source while it reads"
        );
        std::fs::remove_file(dir.path().join("exec-example.json")).unwrap();
        assert_eq!(
            kept.read(dir.path(), "exec-example.json", 115 * SECOND),
            Some(json!({"heartbeat_ms": 2})),
            "kept from the later read, not the first"
        );
    }

    #[test]
    fn one_name_never_answers_for_another_and_a_clock_gone_back_keeps_nothing() {
        let dir = folder();
        let kept = Kept::default();
        write(&dir, "exec-example.json", &json!({"heartbeat_ms": 1}));
        kept.read(dir.path(), "exec-example.json", 100 * SECOND);
        assert_eq!(
            kept.read(dir.path(), "ledger-example.json", 100 * SECOND),
            None
        );
        std::fs::remove_file(dir.path().join("exec-example.json")).unwrap();
        assert_eq!(
            kept.read(dir.path(), "exec-example.json", 50 * SECOND),
            None
        );
    }

    #[test]
    fn a_name_missing_from_the_listing_is_still_named_while_its_copy_is_young() {
        let dir = folder();
        let kept = Kept::default();
        write(&dir, "service-a.json", &json!({"service": "a"}));
        write(&dir, "service-b.json", &json!({"service": "b"}));
        write(&dir, "exec-example.json", &json!({}));
        for name in kept.names(dir.path(), "service-", 100 * SECOND) {
            kept.read(dir.path(), &name, 100 * SECOND);
        }
        std::fs::remove_file(dir.path().join("service-a.json")).unwrap();
        assert_eq!(
            kept.names(dir.path(), "service-", 105 * SECOND),
            vec!["service-a.json", "service-b.json"]
        );
        assert_eq!(
            kept.names(dir.path(), "service-", 111 * SECOND),
            vec!["service-b.json"]
        );
    }
}
