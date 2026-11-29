//! **galata-paper's own record** (`add-paper-trading`, design D4), under an
//! owner-only root:
//!
//! ```text
//!   var/paper/
//!     journal.jsonl       each command, with the market sequence it was
//!                         applied after: written and synced BEFORE it is applied
//!     checkpoint.json     the engine's whole state, the two stream positions
//!                         and the output count it reflects; replaced atomically
//!     publication.json    how many outputs the account stream acknowledged
//!     events/<alias>.jsonl every event envelope published for an account:
//!                         what its projection is rewritten from
//! ```
//!
//! **Replay is exact** because the journal records the interleaving the two
//! streams cannot: a restart loads the checkpoint, replays the market window
//! from its sequence, and puts each journaled command back after the market
//! message it followed. Outputs are numbered, and the publication cursor keeps
//! one already acknowledged from going again.

use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};

use galata_wire::{Account, Envelope};
use serde::{Deserialize, Serialize};

use crate::core::Snapshot;
use crate::core::command::Message;

/// Why the record could not be read or written.
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    /// A file could not be read or written.
    #[error("{path}: {source}")]
    Io {
        /// The file.
        path: PathBuf,
        /// Why.
        #[source]
        source: std::io::Error,
    },
    /// A file did not hold what it should.
    #[error("{path}: line {line}: {detail}")]
    Corrupt {
        /// The file.
        path: PathBuf,
        /// The line, from 1; 0 for a whole-file document.
        line: usize,
        /// What was wrong.
        detail: String,
    },
    /// The root is exposed to others, or cannot be made.
    #[error(transparent)]
    Root(#[from] galata_datawatch::ledger::accounts::LedgerError),
}

/// One journaled command.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Entry {
    /// Its position in the paper order stream.
    pub order_seq: u64,
    /// The newest market-window sequence folded before it.
    pub after_market_seq: u64,
    /// The command.
    pub message: Message,
}

/// The engine's state at a point, and where the streams and outputs stood.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Checkpoint {
    /// The last market-window sequence folded in.
    pub market_seq: u64,
    /// The last paper order sequence applied.
    pub order_seq: u64,
    /// How many outputs the engine had produced.
    pub outputs: u64,
    /// The engine.
    pub snapshot: Snapshot,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
struct Publication {
    published: u64,
}

/// The record's root.
#[derive(Debug, Clone)]
pub struct Store {
    root: PathBuf,
}

impl Store {
    /// Open the root, creating it owner-only, or refuse one others can read.
    pub fn open(root: &Path) -> Result<Store, StoreError> {
        galata_datawatch::ledger::accounts::check_root(root)?;
        let events = root.join("events");
        fs::create_dir_all(&events).map_err(|source| StoreError::Io {
            path: events.clone(),
            source,
        })?;
        Ok(Store {
            root: root.to_path_buf(),
        })
    }

    fn path(&self, name: &str) -> PathBuf {
        self.root.join(name)
    }

    /// Append one command to the journal and sync it: it is applied only once
    /// this returns.
    pub fn journal(&self, entry: &Entry) -> Result<(), StoreError> {
        let path = self.path("journal.jsonl");
        let line = serde_json::to_string(entry).expect("an entry serialises");
        append_synced(&path, &line)
    }

    /// Every journaled command, in order.
    pub fn journaled(&self) -> Result<Vec<Entry>, StoreError> {
        read_lines(&self.path("journal.jsonl"))
    }

    /// Replace the checkpoint, atomically.
    pub fn checkpoint(&self, checkpoint: &Checkpoint) -> Result<(), StoreError> {
        let json = serde_json::to_vec(checkpoint).expect("a checkpoint serialises");
        replace_synced(&self.path("checkpoint.json"), &json)
    }

    /// The newest checkpoint, where one was written.
    pub fn last_checkpoint(&self) -> Result<Option<Checkpoint>, StoreError> {
        read_document(&self.path("checkpoint.json"))
    }

    /// Record that outputs up to `published` were acknowledged.
    pub fn published(&self, published: u64) -> Result<(), StoreError> {
        let json = serde_json::to_vec(&Publication { published }).expect("serialises");
        replace_synced(&self.path("publication.json"), &json)
    }

    /// How many outputs were acknowledged: zero before the first.
    pub fn publication(&self) -> Result<u64, StoreError> {
        Ok(
            read_document::<Publication>(&self.path("publication.json"))?
                .map_or(0, |p| p.published),
        )
    }

    /// Keep an event an account published, for its projection.
    pub fn keep_event(&self, alias: &Account, envelope: &Envelope) -> Result<(), StoreError> {
        let path = self.path(&format!("events/{alias}.jsonl"));
        let line = serde_json::to_string(envelope).expect("an envelope serialises");
        append_synced(&path, &line)
    }

    /// Every event an account published, in order.
    pub fn events(&self, alias: &Account) -> Result<Vec<Envelope>, StoreError> {
        read_lines(&self.path(&format!("events/{alias}.jsonl")))
    }

    /// The accounts with kept events.
    pub fn accounts(&self) -> Result<Vec<Account>, StoreError> {
        let dir = self.path("events");
        let entries = fs::read_dir(&dir).map_err(|source| StoreError::Io {
            path: dir.clone(),
            source,
        })?;
        let mut accounts: Vec<Account> = entries
            .filter_map(Result::ok)
            .filter_map(|e| {
                let name = e.file_name().to_string_lossy().to_string();
                Account::new(name.strip_suffix(".jsonl")?).ok()
            })
            .collect();
        accounts.sort();
        Ok(accounts)
    }
}

fn append_synced(path: &Path, line: &str) -> Result<(), StoreError> {
    let io = |source| StoreError::Io {
        path: path.to_path_buf(),
        source,
    };
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .map_err(io)?;
    file.write_all(line.as_bytes()).map_err(io)?;
    file.write_all(b"\n").map_err(io)?;
    file.sync_data().map_err(io)
}

fn replace_synced(path: &Path, bytes: &[u8]) -> Result<(), StoreError> {
    let io = |source| StoreError::Io {
        path: path.to_path_buf(),
        source,
    };
    let partial = path.with_extension("partial");
    let mut file = File::create(&partial).map_err(io)?;
    file.write_all(bytes).map_err(io)?;
    file.sync_all().map_err(io)?;
    fs::rename(&partial, path).map_err(io)?;
    if let Some(dir) = path.parent()
        && let Ok(dir) = File::open(dir)
    {
        let _ = dir.sync_all();
    }
    Ok(())
}

fn read_document<T: for<'de> Deserialize<'de>>(path: &Path) -> Result<Option<T>, StoreError> {
    let bytes = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(source) => {
            return Err(StoreError::Io {
                path: path.to_path_buf(),
                source,
            });
        }
    };
    serde_json::from_slice(&bytes)
        .map(Some)
        .map_err(|e| StoreError::Corrupt {
            path: path.to_path_buf(),
            line: 0,
            detail: e.to_string(),
        })
}

/// A JSON-lines file, every line read. A last line cut short by a crash mid
/// write is the one line that may be dropped: it was never synced, so nothing
/// acted on it.
fn read_lines<T: for<'de> Deserialize<'de>>(path: &Path) -> Result<Vec<T>, StoreError> {
    let file = match File::open(path) {
        Ok(file) => file,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(source) => {
            return Err(StoreError::Io {
                path: path.to_path_buf(),
                source,
            });
        }
    };
    let lines: Vec<String> = BufReader::new(file)
        .lines()
        .collect::<Result<_, _>>()
        .map_err(|source| StoreError::Io {
            path: path.to_path_buf(),
            source,
        })?;
    let last = lines.len();
    let mut out = Vec::with_capacity(last);
    for (i, line) in lines.iter().enumerate() {
        match serde_json::from_str(line) {
            Ok(value) => out.push(value),
            Err(_) if i + 1 == last && !line.ends_with('}') => break,
            Err(e) => {
                return Err(StoreError::Corrupt {
                    path: path.to_path_buf(),
                    line: i + 1,
                    detail: e.to_string(),
                });
            }
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::command::{Command, SCHEMA};
    use crate::core::{Config, Engine};
    use galata_wire::Num;

    fn entry(seq: u64) -> Entry {
        Entry {
            order_seq: seq,
            after_market_seq: 10 * seq,
            message: Message {
                schema: SCHEMA,
                alias: Account::new("alpha").unwrap(),
                client: "operator".into(),
                received_micros: 1,
                command: Command::Create {
                    cash: Num::from(1000),
                },
            },
        }
    }

    #[test]
    fn the_root_is_owner_only() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("paper");
        Store::open(&root).unwrap();
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(&root).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o700);
        fs::set_permissions(&root, fs::Permissions::from_mode(0o755)).unwrap();
        assert!(Store::open(&root).is_err(), "an exposed root is refused");
    }

    #[test]
    fn the_journal_reads_back_in_order_and_survives_a_torn_last_line() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("paper")).unwrap();
        store.journal(&entry(1)).unwrap();
        store.journal(&entry(2)).unwrap();
        // A crash mid-write leaves a line cut short: it was never synced.
        let path = store.path("journal.jsonl");
        let mut file = OpenOptions::new().append(true).open(&path).unwrap();
        file.write_all(br#"{"order_seq":3,"after"#).unwrap();
        let read = store.journaled().unwrap();
        assert_eq!(read, vec![entry(1), entry(2)]);
    }

    #[test]
    fn a_checkpoint_and_the_cursor_read_back() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("paper")).unwrap();
        assert_eq!(store.last_checkpoint().unwrap(), None);
        assert_eq!(store.publication().unwrap(), 0);
        let checkpoint = Checkpoint {
            market_seq: 5,
            order_seq: 2,
            outputs: 9,
            snapshot: Engine::new(Config::default()).snapshot(),
        };
        store.checkpoint(&checkpoint).unwrap();
        store.published(9).unwrap();
        assert_eq!(store.last_checkpoint().unwrap(), Some(checkpoint));
        assert_eq!(store.publication().unwrap(), 9);
    }
}
