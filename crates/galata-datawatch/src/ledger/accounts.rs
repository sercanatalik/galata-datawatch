//! Accounts: who they are in the record, and who they are in the vault.
//!
//! ```text
//!   [ledger.account.acct]  ──resolve──▶  alias `acct`, address (a Secret),
//!   address_var = "…"                    fingerprint = HMAC(key, address)
//!
//!   the record ──read back──▶  Bindings: acct_s1 ↔ fingerprint, acct_s2 ↔ …
//! ```
//!
//! **Three refusals live here**, each preferring a stopped ledger to a history
//! that silently means something else: an alias whose address changed, an
//! alias whose history cannot be verified, and an account none of whose
//! segments carries a fingerprint to verify against.
//!
//! **And one repair** ([`check_and_restore`]): a segment that states no
//! account, beside segments of the same account that do, is made to state it
//! again before the record is read. A merge dropped the labels of every
//! segment it wrote until 2026-12-05, and a payload read back from such a
//! segment is addressed to nobody.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use galata_wire::{Account, AccountSeen, Event, Origin, TokenError, Venue};
use hmac::{Hmac, Mac};
use sha2::Sha256;

use crate::config::{ConfigError, Ledger, Secret, SecretSource};
use crate::record::{ACCOUNT_FP_LABEL, ACCOUNT_LABEL, AccountAddress};

/// How many hex digits of the HMAC a fingerprint keeps.
///
/// 64 bits: enough that two of one deployment's addresses colliding is not a
/// case worth handling (a birthday bound near four billion addresses), and
/// short enough to read in a refusal.
pub const FINGERPRINT_HEX: usize = 16;

/// The per-deployment key fingerprints are made under. Held as a secret.
#[derive(Debug, Clone)]
pub struct FingerprintKey(Secret);

impl FingerprintKey {
    /// Hold one.
    pub fn new(secret: Secret) -> FingerprintKey {
        FingerprintKey(secret)
    }
}

/// The keyed fingerprint of an address: HMAC-SHA-256, lower-cased input,
/// truncated to [`FINGERPRINT_HEX`] digits.
///
/// **Keyed**, because an unkeyed hash of an address is reversed by hashing the
/// public list of active ones. With the key it proves two segments came from
/// one address, and says nothing else.
pub fn fingerprint(key: &FingerprintKey, address: &str) -> String {
    // HMAC accepts a key of any length, so this cannot fail; the fallback is
    // there so no panic sits on the path every account takes at boot.
    let Ok(mut mac) = Hmac::<Sha256>::new_from_slice(key.0.expose().as_bytes()) else {
        return String::new();
    };
    mac.update(address.trim().to_ascii_lowercase().as_bytes());
    mac.finalize()
        .into_bytes()
        .iter()
        .take(FINGERPRINT_HEX / 2)
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// [`fingerprint`] of an address held as a [`Secret`]: what a frame naming an
/// account is matched by, the address going into the HMAC and nowhere else.
pub fn fingerprint_secret(key: &FingerprintKey, address: &Secret) -> String {
    fingerprint(key, address.expose())
}

/// A declared account, resolved: its alias, its venue, and its address held so
/// that it cannot print itself.
#[derive(Debug, Clone)]
pub struct ResolvedAccount {
    /// Its alias. What the record, the bus and the status surface know.
    pub alias: Account,
    /// The venue holding it.
    pub venue: Venue,
    /// The dexes to snapshot.
    pub dexes: Vec<String>,
    /// The keyed fingerprint of its address.
    pub fingerprint: String,
    address: Secret,
    /// The session key its reads are signed with, on a venue that signs them
    /// (`session_key_var`); none on one that reads by address alone.
    session_key: Option<Secret>,
    /// Days before the session key expires from which the status warns.
    pub key_warn_days: u32,
}

/// The days before a session key expires from which the status warns, where
/// the configuration names none.
pub const KEY_WARN_DAYS: u32 = 14;

/// What a venue's check of an account's session key found it to be.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KeyStanding {
    /// When it expires, where the venue states it.
    pub expiry_micros: Option<i64>,
}

/// Why a session key is not read with (design D4 of `add-derive-account-ledger`).
/// **Never carries the key, the wallet or an address.**
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum KeyRefusal {
    /// The account declares no key, on a venue whose reads are signed.
    #[error("no session key is declared for it")]
    Absent,
    /// The key's value is not a key.
    #[error("{0}")]
    Unreadable(String),
    /// The venue registers the key to another wallet than the one declared.
    #[error("the session key is registered to another wallet than the one declared")]
    OtherWallet,
    /// The venue does not list the key among the wallet's keys.
    #[error("the session key is not registered to the wallet")]
    NotRegistered,
    /// The venue did not answer the question, so the key could not be checked.
    #[error("the venue did not answer what the session key may do, so it could not be checked")]
    Unanswered,
    /// The key holds scopes the ledger does not read with.
    #[error("the session key holds {}, which the ledger does not read with", named(.scopes))]
    Scopes {
        /// Each, as the venue names it.
        scopes: Vec<String>,
    },
    /// The key's expiry has passed.
    #[error("the session key expired at {expiry}")]
    Expired {
        /// When, as a UTC time.
        expiry: String,
    },
}

fn named(scopes: &[String]) -> String {
    scopes
        .iter()
        .map(|s| format!("`{s}`"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// A time in microseconds as a UTC time to the second, for a message:
/// `2027-02-25 09:30:00 UTC`.
pub fn utc(micros: i64) -> String {
    crate::calendar::time_of(micros)
}

impl ResolvedAccount {
    /// Hand the address to the one thing that needs it: the request.
    pub fn address(&self) -> &Secret {
        &self.address
    }

    /// Hand the session key to the one thing that needs it: the signer. Read
    /// once, at boot, with the address.
    pub fn session_key(&self) -> Option<&Secret> {
        self.session_key.as_ref()
    }

    /// The same account under the alias a binding gave it.
    pub fn with_alias(mut self, alias: Account) -> ResolvedAccount {
        self.alias = alias;
        self
    }

    /// Where this account's payloads land in the record.
    pub fn record_address(&self) -> AccountAddress {
        AccountAddress {
            venue: self.venue.as_str().to_string(),
            account: self.alias.as_str().to_string(),
            fingerprint: self.fingerprint.clone(),
        }
    }

    /// An account known by an address the ledger found rather than was told:
    /// a discovered sub-account.
    pub fn discovered(
        alias: Account,
        venue: Venue,
        dexes: Vec<String>,
        key: &FingerprintKey,
        address: Secret,
    ) -> ResolvedAccount {
        ResolvedAccount {
            alias,
            venue,
            dexes,
            fingerprint: fingerprint(key, address.expose()),
            address,
            session_key: None,
            key_warn_days: KEY_WARN_DAYS,
        }
    }
}

/// Why the ledger will not write.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum LedgerError {
    /// The configuration or a secret could not be read.
    #[error(transparent)]
    Config(#[from] ConfigError),
    /// An alias is not a token.
    #[error(transparent)]
    Token(#[from] TokenError),
    /// The record could not be read back.
    #[error(transparent)]
    Replay(#[from] crate::replay::ReplayError),
    /// A segment's footer could not be read.
    #[error(transparent)]
    Segment(#[from] galata_segments::SegmentError),
    /// An answer could not be recorded.
    #[error(transparent)]
    Record(crate::record::RecordError),
    /// The fingerprint key could not be read, and an account already has history.
    #[error(
        "{var} could not be read, and `{alias}` already has history under the ledger root. \
         Nothing is written under it until that history can be verified: a new key would \
         fingerprint the same address differently, and the refusal below would then fire on \
         every boot"
    )]
    Unverifiable {
        /// The account with history.
        alias: String,
        /// The key's variable. **Never the key.**
        var: String,
    },
    /// An alias now resolves to a different address from the one its history came from.
    #[error(
        "`{alias}` resolves to an address fingerprinted {current}, and its history was written \
         from {recorded} ({segment}). Repointing an alias merges two accounts' histories: give \
         the new address a new alias"
    )]
    Repointed {
        /// The alias.
        alias: String,
        /// A fingerprint one of its segments carries.
        recorded: String,
        /// The fingerprint of the address the vault resolves now.
        current: String,
        /// The segment it was read from.
        segment: PathBuf,
    },
    /// An account has history, and none of its segments carries a
    /// fingerprint to verify against.
    #[error(
        "no segment of `{alias}` carries a {ACCOUNT_FP_LABEL} label ({segment} is its newest), \
         so whose address its history came from cannot be checked. A tool that rewrote them \
         dropped the label"
    )]
    Unlabelled {
        /// The alias.
        alias: String,
        /// Its newest segment.
        segment: PathBuf,
    },
    /// A declared dex the venue says does not exist.
    #[error(
        "`{alias}` declares dex `{dex}`, which the venue says does not exist. Every snapshot of \
         it would fail, and read as an outage forever"
    )]
    UnknownDex {
        /// The account.
        alias: String,
        /// The dex.
        dex: String,
    },
    /// A declared master is, by the venue's own account, a sub-account.
    #[error(
        "`{alias}` is declared as a master, and the venue says its address is a sub-account. It \
         would be polled twice, once declared and once discovered under its real master, and \
         its history would split in two. Declare the master instead"
    )]
    NotAMaster {
        /// The alias.
        alias: String,
    },
    /// The ledger root is readable by more than its owner.
    #[error(
        "the ledger root {root} has mode {mode:o}. Its raw answers carry sub-account \
         addresses, so it must be readable by its owner only: chmod 700"
    )]
    RootExposed {
        /// The root.
        root: PathBuf,
        /// Its permission bits.
        mode: u32,
    },
    /// An account's session key is not read with (design D4 of
    /// `add-derive-account-ledger`). The ledger exits, so the service
    /// manager's retries show the refusal until the key is fixed.
    #[error("`{alias}`: {reason}. Nothing is read with it until the key is fixed")]
    KeyRefused {
        /// The account.
        alias: String,
        /// Why.
        reason: KeyRefusal,
    },
    /// The ledger root could not be inspected.
    #[error("the ledger root {root}: {source}")]
    Root {
        /// The root.
        root: PathBuf,
        /// Why.
        #[source]
        source: std::io::Error,
    },
}

/// **Refuse a ledger root anyone but its owner can read**, creating it 0700
/// where it does not exist yet.
///
/// Its raw answers carry sub-account addresses (`design/measured.md`,
/// 2026-09-25), so the root is the boundary D1's aliases cannot be.
pub fn check_root(root: &Path) -> Result<(), LedgerError> {
    let io = |source| LedgerError::Root {
        root: root.to_path_buf(),
        source,
    };
    if !root.exists() {
        std::fs::create_dir_all(root).map_err(io)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(root, std::fs::Permissions::from_mode(0o700)).map_err(io)?;
        }
        return Ok(());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(root).map_err(io)?.permissions().mode() & 0o777;
        if mode & 0o077 != 0 {
            return Err(LedgerError::RootExposed {
                root: root.to_path_buf(),
                mode,
            });
        }
    }
    Ok(())
}

/// Resolve every declared account on one venue, and the key that fingerprints them.
///
/// A key that cannot be read is refused as [`LedgerError::Unverifiable`] when
/// any of these accounts already has history, and as the secret source's own
/// refusal otherwise.
pub fn resolve(
    ledger: &Ledger,
    venue: &str,
    secrets: &dyn SecretSource,
) -> Result<(FingerprintKey, Vec<ResolvedAccount>), LedgerError> {
    let declared: Vec<(&String, &crate::config::LedgerAccount)> = ledger
        .account
        .iter()
        .filter(|(_, a)| a.venue == venue)
        .collect();

    let key = match secrets.secret(&ledger.fingerprint_key_var) {
        Ok(secret) => FingerprintKey::new(secret),
        Err(refusal) => {
            if let Some((alias, _)) = declared
                .iter()
                .find(|(alias, _)| has_history(&ledger.root, venue, alias))
            {
                return Err(LedgerError::Unverifiable {
                    alias: alias.to_string(),
                    var: ledger.fingerprint_key_var.clone(),
                });
            }
            return Err(refusal.into());
        }
    };

    let venue_token = Venue::new(venue)?;
    let mut out = Vec::with_capacity(declared.len());
    for (alias, account) in declared {
        let address = secrets.secret(&account.address_var)?;
        let session_key = account
            .session_key_var
            .as_deref()
            .map(|var| secrets.secret(var))
            .transpose()?;
        out.push(ResolvedAccount {
            alias: Account::new(alias.as_str())?,
            venue: venue_token.clone(),
            dexes: account.dexes.clone(),
            fingerprint: fingerprint(&key, address.expose()),
            address,
            session_key,
            key_warn_days: account.session_key_warn_days.unwrap_or(KEY_WARN_DAYS),
        });
    }
    Ok((key, out))
}

fn account_dir(root: &Path, venue: &str, alias: &str) -> PathBuf {
    root.join(format!("venue={venue}"))
        .join(format!("account={alias}"))
}

fn has_history(root: &Path, venue: &str, alias: &str) -> bool {
    newest_segment(&account_dir(root, venue, alias)).is_some()
}

/// The newest segment anywhere under a directory, by the position its name
/// carries. No file is opened.
fn newest_segment(dir: &Path) -> Option<PathBuf> {
    let mut best: Option<(i128, PathBuf)> = None;
    let mut stack = vec![dir.to_path_buf()];
    while let Some(here) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&here) else {
            continue;
        };
        for entry in entries.filter_map(|e| e.ok()) {
            if entry.file_type().is_ok_and(|t| t.is_dir()) {
                stack.push(entry.path());
            }
        }
        for (cursor, path) in galata_segments::list_segments(&here) {
            let position = cursor.last_position();
            if best.as_ref().is_none_or(|(p, _)| position > *p) {
                best = Some((position, path));
            }
        }
    }
    best.map(|(_, path)| path)
}

/// What one account directory's segments state about whose they are: one
/// footer read a segment, nothing decoded.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Stated {
    /// The alias the directory is named for.
    pub alias: String,
    /// Each `(alias, fingerprint)` its segments state, with the newest
    /// segment stating it. One entry, whose alias is the directory's, is an
    /// account whose history agrees with itself.
    pub stated: BTreeMap<(String, String), PathBuf>,
    /// Its segments that state no fingerprint, in no order.
    pub unlabelled: Vec<PathBuf>,
    /// Its segments whose footer could not be read. Named and left: a replay
    /// meets the same segment and says so in its own way.
    pub unread: Vec<PathBuf>,
    /// Its newest segment, by the position its name carries.
    pub newest: Option<PathBuf>,
    /// How many segments it holds: the footers read.
    pub segments: usize,
}

impl Stated {
    /// The one account every labelled segment states, where they state one
    /// and it is the directory's alias: what a segment stating none is
    /// restored to.
    fn agreed(&self) -> Option<(&str, &str)> {
        let mut stated = self.stated.keys();
        match (stated.next(), stated.next()) {
            (Some((alias, fingerprint)), None) if *alias == self.alias => {
                Some((alias.as_str(), fingerprint.as_str()))
            }
            _ => None,
        }
    }
}

/// Every segment under a directory, with the position its name carries.
fn segments_under(dir: &Path) -> Vec<(i128, PathBuf)> {
    let mut out = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(here) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&here) else {
            continue;
        };
        for entry in entries.filter_map(|e| e.ok()) {
            if entry.file_type().is_ok_and(|t| t.is_dir()) {
                stack.push(entry.path());
            }
        }
        for (cursor, path) in galata_segments::list_segments(&here) {
            out.push((cursor.last_position(), path));
        }
    }
    out
}

/// **Walk one venue's account directories**: what every segment under each
/// states about whose rows it holds.
///
/// Every `account=` directory there, whether or not the ledger resolves it
/// now: a sub-account is resolved after the venue is asked, and its history
/// is read before that.
pub fn walk(root: &Path, venue: &str) -> Vec<Stated> {
    let venue_dir = root.join(format!("venue={venue}"));
    let mut aliases: Vec<String> = std::fs::read_dir(&venue_dir)
        .into_iter()
        .flatten()
        .filter_map(|e| e.ok())
        .filter(|e| e.file_type().is_ok_and(|t| t.is_dir()))
        .filter_map(|e| e.file_name().to_str().map(str::to_string))
        .filter_map(|name| name.strip_prefix("account=").map(str::to_string))
        .collect();
    aliases.sort();
    aliases
        .into_iter()
        .map(|alias| {
            let mut segments = segments_under(&account_dir(root, venue, &alias));
            // Oldest first, so the entry kept for each statement, and the
            // newest of all, is the last met.
            segments.sort();
            let mut stated = Stated {
                alias,
                ..Stated::default()
            };
            for (_, path) in segments {
                match galata_segments::Segment::open(&path) {
                    Ok(segment) => {
                        match segment.label(ACCOUNT_FP_LABEL).filter(|f| !f.is_empty()) {
                            Some(fingerprint) => {
                                let alias = segment.label(ACCOUNT_LABEL).unwrap_or_default();
                                stated.stated.insert((alias, fingerprint), path.clone());
                            }
                            None => stated.unlabelled.push(path.clone()),
                        }
                    }
                    Err(_) => stated.unread.push(path.clone()),
                }
                stated.newest = Some(path);
                stated.segments += 1;
            }
            stated
        })
        .collect()
}

/// **The boot check**: every segment of each resolved account that states a
/// fingerprint, against the address the vault resolves now.
///
/// An account with no history passes, and its first segment sets the
/// fingerprint every later boot is checked against. One whose segments state
/// another fingerprint, or two, is refused ([`LedgerError::Repointed`]). One
/// with history and no segment stating any is refused
/// ([`LedgerError::Unlabelled`]): there is nothing to check it against, and
/// nothing to restore it from. A segment stating none beside others that do
/// refuses nothing: it is what [`restore`] repairs.
///
/// **Every segment, not the newest alone.** The newest was enough while only
/// the record's own writer wrote segments. A merge writes them too, and the
/// newest segment of a quiet account is a merged one.
///
/// Returns the walk it checked, for [`restore`].
pub fn check_fingerprints(
    root: &Path,
    venue: &str,
    accounts: &[ResolvedAccount],
) -> Result<Vec<Stated>, LedgerError> {
    let walked = walk(root, venue);
    for account in accounts.iter().filter(|a| a.venue.as_str() == venue) {
        let Some(stated) = walked.iter().find(|s| s.alias == account.alias.as_str()) else {
            continue;
        };
        if let Some(((_, recorded), segment)) = stated
            .stated
            .iter()
            .find(|((_, fingerprint), _)| *fingerprint != account.fingerprint)
        {
            return Err(LedgerError::Repointed {
                alias: account.alias.to_string(),
                recorded: recorded.clone(),
                current: account.fingerprint.clone(),
                segment: segment.clone(),
            });
        }
        if stated.stated.is_empty()
            && !stated.unlabelled.is_empty()
            && let Some(segment) = &stated.newest
        {
            return Err(LedgerError::Unlabelled {
                alias: account.alias.to_string(),
                segment: segment.clone(),
            });
        }
    }
    Ok(walked)
}

/// What a start's restore did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Restored {
    /// Segments read: one footer each.
    pub segments: usize,
    /// Segments made to state their account again.
    pub restored: usize,
    /// The rows in them, none changed.
    pub rows: usize,
    /// Segments left stating no account: in a directory with nothing to
    /// restore from, or that could not be read or rewritten. What the status
    /// states.
    pub left: usize,
    /// The directories holding them, by alias.
    pub left_in: Vec<String>,
}

/// **Make each segment that states no account state the one its directory's
/// other segments state**, rewriting it under its own name with its rows as
/// they were ([`galata_segments::relabel()`]).
///
/// Restored only where the directory's labelled segments agree: one alias,
/// the directory's own, and one fingerprint. For a resolved account
/// [`check_fingerprints`] has just shown that fingerprint to be the resolved
/// one. A directory the ledger no longer resolves is restored from its own
/// segments on the same terms, since its history is still read.
///
/// **Nothing is stated on the ledger's own authority.** A directory whose
/// segments state no account at all, or more than one, is left as it is,
/// named in a warning and counted: a guess written into a footer is read
/// back as fact.
///
/// A segment that cannot be rewritten is left as it was, warned of and
/// counted, and the start goes on: the record is still read, and the count
/// says that some of it is read as nobody's.
pub fn restore(walked: &[Stated]) -> Restored {
    let mut out = Restored::default();
    for stated in walked {
        out.segments += stated.segments;
        let mut left = stated.unread.len();
        for path in &stated.unread {
            tracing::warn!(
                account = %stated.alias,
                segment = %path.display(),
                "a segment's footer could not be read, so whose rows it holds is not known"
            );
        }
        match stated.agreed() {
            Some((alias, fingerprint)) => {
                let labels = [(ACCOUNT_LABEL, alias), (ACCOUNT_FP_LABEL, fingerprint)];
                for path in &stated.unlabelled {
                    match galata_segments::relabel(path, &labels, galata_segments::Codec::Zstd) {
                        Ok(rows) => {
                            out.restored += 1;
                            out.rows += rows;
                        }
                        Err(error) => {
                            left += 1;
                            tracing::warn!(
                                account = %stated.alias,
                                segment = %path.display(),
                                %error,
                                "a segment stating no account could not be rewritten to state \
                                 it; it is left as it was, and its rows are read as nobody's"
                            );
                        }
                    }
                }
            }
            None if !stated.unlabelled.is_empty() => {
                left += stated.unlabelled.len();
                tracing::warn!(
                    account = %stated.alias,
                    segments = stated.unlabelled.len(),
                    stated = stated.stated.len(),
                    "segments of this account state no account, and its other segments do not \
                     agree on one to restore them to; they are left as they are, and their rows \
                     are read as nobody's"
                );
            }
            None => {}
        }
        if left > 0 {
            out.left += left;
            out.left_in.push(stated.alias.clone());
        }
    }
    out
}

/// **What a start does before it reads its record**: the boot check over
/// every segment of the venue's accounts ([`check_fingerprints`]), then the
/// restore of those that state none ([`restore`]). A refusal rewrites
/// nothing.
pub fn check_and_restore(
    root: &Path,
    venue: &str,
    accounts: &[ResolvedAccount],
) -> Result<Restored, LedgerError> {
    let walked = check_fingerprints(root, venue, accounts)?;
    let unlabelled: usize = walked.iter().map(|s| s.unlabelled.len()).sum();
    if unlabelled > 0 {
        // Said before the rewrite, so the log's own times bound how long it
        // took: no clock is read here.
        tracing::info!(
            venue,
            segments = unlabelled,
            "segments state no account; restoring them before the record is read"
        );
    }
    let restored = restore(&walked);
    if restored.restored > 0 || restored.left > 0 {
        tracing::info!(
            venue,
            restored = restored.restored,
            rows = restored.rows,
            left = restored.left,
            "segments stating no account were made to state it before the record is read"
        );
    }
    Ok(restored)
}

/// A discovered sub-account's alias: `<master>_s<ordinal>`.
///
/// `_` is the separator because it is the one character a token allows and a
/// declared alias does not (`Config::validate`), so a discovered alias can
/// never collide with a declared one.
pub fn sub_alias(master: &Account, ordinal: u32) -> Result<Account, TokenError> {
    Account::new(format!("{master}_s{ordinal}"))
}

/// What a discovery run made of one sub-account it saw.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Seen {
    /// Seen for the first time: bound to the next ordinal. The row is to be
    /// written.
    New {
        /// Its alias.
        alias: Account,
        /// The binding to record.
        seen: AccountSeen,
    },
    /// Already bound, and the venue now gives it a different name. The row is
    /// to be written; the ordinal does not change.
    Renamed {
        /// Its alias.
        alias: Account,
        /// The binding to record.
        seen: AccountSeen,
    },
    /// Already bound, unchanged. Nothing to write.
    Known {
        /// Its alias.
        alias: Account,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Bound {
    ordinal: u32,
    name: Option<String>,
}

/// Every sub-account binding, **as the record states it**.
///
/// Rebuilt from the record's `accounts` rows at every boot, never kept in a
/// side file: *a separate cursor is a second source of truth about the same
/// fact* (`capture/walk.rs`), and losing one is undetectable.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Bindings {
    /// master → fingerprint → binding.
    masters: BTreeMap<Account, BTreeMap<String, Bound>>,
}

impl Bindings {
    /// From binding rows in the order they were written: a later row for the
    /// same fingerprint updates its name and never its ordinal.
    pub fn from_seen(rows: impl IntoIterator<Item = AccountSeen>) -> Bindings {
        let mut bindings = Bindings::default();
        for row in rows {
            let under = bindings.masters.entry(row.master.clone()).or_default();
            match under.get_mut(&row.fingerprint) {
                Some(bound) => bound.name = row.name,
                None => {
                    under.insert(
                        row.fingerprint,
                        Bound {
                            ordinal: row.ordinal,
                            name: row.name,
                        },
                    );
                }
            }
        }
        bindings
    }

    /// Read one venue's bindings back out of the ledger root.
    pub fn read(root: &Path, venue: &str) -> Result<Bindings, LedgerError> {
        // **Each account's `accounts` partition only, streamed**
        // (`bound-ledger-memory`): this read collected the venue's whole
        // record, every snapshot of every kind, to find a few rows, about
        // 170 MiB of raw answers at every start by 2026-11-30.
        let venue_dir = root.join(format!("venue={venue}"));
        let mut scopes: Vec<String> = std::fs::read_dir(&venue_dir)
            .into_iter()
            .flatten()
            .filter_map(|e| e.ok())
            .filter_map(|e| e.file_name().to_str().map(str::to_string))
            .filter(|name| name.starts_with("account="))
            .map(|account| {
                format!(
                    "venue={venue}/{account}/kind={}",
                    galata_wire::Kind::Accounts.as_str()
                )
            })
            .collect();
        scopes.sort();
        let scopes: Vec<&str> = scopes.iter().map(String::as_str).collect();
        let mut seen = Vec::new();
        for replayed in crate::replay::stream_range(root, Some(&scopes), i64::MIN, i64::MAX) {
            let replayed = replayed?;
            let payload = replayed.payload();
            if payload.kind != galata_wire::Kind::Accounts.as_str()
                || payload.origin != Origin::Generated
            {
                continue;
            }
            if let Ok(envelope) = crate::ingest::generated_envelope(&payload.payload)
                && let Event::AccountSeen(s) = envelope.event
            {
                seen.push(s);
            }
        }
        Ok(Bindings::from_seen(seen))
    }

    /// The name a fingerprint bound under a master was last recorded with:
    /// `None` when it has none or is not bound.
    pub fn name_of(&self, master: &Account, fingerprint: &str) -> Option<String> {
        self.masters.get(master)?.get(fingerprint)?.name.clone()
    }

    /// Every alias bound under a master, in ordinal order
    /// (`add-hyperliquid-algo-execution`: galata-exec tells an alias never
    /// bound from one bound once and no longer listed).
    pub fn aliases(&self, master: &Account) -> Vec<Account> {
        let mut ordinals: Vec<u32> = self
            .masters
            .get(master)
            .into_iter()
            .flat_map(|under| under.values().map(|b| b.ordinal))
            .collect();
        ordinals.sort_unstable();
        ordinals
            .into_iter()
            .filter_map(|n| sub_alias(master, n).ok())
            .collect()
    }

    /// Every fingerprint bound under a master, and its alias, listed by the
    /// venue now or not.
    pub fn bound(&self, master: &Account) -> BTreeMap<String, Account> {
        self.masters
            .get(master)
            .into_iter()
            .flatten()
            .filter_map(|(fp, b)| Some((fp.clone(), sub_alias(master, b.ordinal).ok()?)))
            .collect()
    }

    /// The alias a fingerprint is bound to under a master, if it is.
    pub fn alias_of(&self, master: &Account, fingerprint: &str) -> Option<Account> {
        let bound = self.masters.get(master)?.get(fingerprint)?;
        sub_alias(master, bound.ordinal).ok()
    }

    /// Record that a discovery run saw a sub-account, and say what to write.
    ///
    /// A new one takes **the next unused ordinal** under its master: one more
    /// than the highest bound, so an ordinal is never reused, even for a
    /// sub-account that has since vanished.
    pub fn observe(
        &mut self,
        master: &Account,
        fingerprint: &str,
        name: Option<&str>,
    ) -> Result<Seen, TokenError> {
        let under = self.masters.entry(master.clone()).or_default();
        let name = name.map(str::to_string);
        if let Some(bound) = under.get_mut(fingerprint) {
            let alias = sub_alias(master, bound.ordinal)?;
            if bound.name == name {
                return Ok(Seen::Known { alias });
            }
            bound.name = name.clone();
            return Ok(Seen::Renamed {
                alias,
                seen: AccountSeen {
                    master: master.clone(),
                    ordinal: bound.ordinal,
                    fingerprint: fingerprint.to_string(),
                    name,
                },
            });
        }
        let ordinal = under.values().map(|b| b.ordinal).max().unwrap_or(0) + 1;
        let alias = sub_alias(master, ordinal)?;
        under.insert(
            fingerprint.to_string(),
            Bound {
                ordinal,
                name: name.clone(),
            },
        );
        Ok(Seen::New {
            alias,
            seen: AccountSeen {
                master: master.clone(),
                ordinal,
                fingerprint: fingerprint.to_string(),
                name,
            },
        })
    }

    /// The bound sub-accounts a discovery run did **not** see. Kept, never
    /// deleted, and no longer polled.
    pub fn missing(&self, master: &Account, present: &BTreeSet<String>) -> Vec<Account> {
        let Some(under) = self.masters.get(master) else {
            return Vec::new();
        };
        under
            .iter()
            .filter(|(fp, _)| !present.contains(*fp))
            .filter_map(|(_, bound)| sub_alias(master, bound.ordinal).ok())
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Ledger;
    use crate::record::{Archive, Payload, PayloadAddress};

    const ADDRESS: &str = "0x3f9aa0c1d2e3f4a5b6c7d8e9f0a1b2c3d4e5f6a7";
    const OTHER: &str = "0x00000000000000000000000000000000000000aa";

    struct Secrets(BTreeMap<&'static str, &'static str>);
    impl SecretSource for Secrets {
        fn secret(&self, name: &str) -> Result<Secret, ConfigError> {
            self.0
                .get(name)
                .map(|v| Secret::new(*v))
                .ok_or_else(|| ConfigError::SecretAbsent {
                    name: name.to_string(),
                })
        }
    }

    fn ledger(root: &Path) -> Ledger {
        Ledger {
            root: root.to_path_buf(),
            tape: None,
            snapshot_secs: 10,
            discover_secs: 600,
            events_secs: Some(300),
            fold_position_tolerance: Some(0.0),
            fold_relative_tolerance: Some(0.00002),
            settle_secs: None,
            ledger_share: 0.25,
            fingerprint_key_var: "KEY".into(),
            account: [(
                "acct".to_string(),
                crate::config::LedgerAccount {
                    venue: "hyperliquid".into(),
                    address_var: "MAIN".into(),
                    dexes: vec![String::new(), "xyz".into()],
                    address: None,
                    session_key_var: None,
                    session_key_warn_days: None,
                    market: None,
                },
            )]
            .into(),
        }
    }

    fn secrets(address: &'static str) -> Secrets {
        Secrets([("KEY", "deployment-key"), ("MAIN", address)].into())
    }

    fn key(value: &str) -> FingerprintKey {
        FingerprintKey::new(Secret::new(value))
    }

    fn write_under(root: &Path, account: &ResolvedAccount) {
        let mut archive = Archive::open(root);
        archive
            .append(Payload {
                seq: 1,
                recv_micros: 1_758_326_400_000_000,
                address: PayloadAddress::Account(account.record_address()),
                channel: "clearinghouseState".into(),
                kind: "margin".into(),
                symbol: None,
                origin: Origin::Fetched,
                payload: b"{}".to_vec(),
            })
            .unwrap();
    }

    #[test]
    fn a_resolved_address_does_not_print() {
        let dir = tempfile::tempdir().unwrap();
        let (_, accounts) = resolve(&ledger(dir.path()), "hyperliquid", &secrets(ADDRESS)).unwrap();
        let printed = format!("{:?}", accounts[0]);
        assert!(printed.contains("acct"), "{printed}");
        assert!(
            !printed.contains("3f9a"),
            "the address reached Debug: {printed}"
        );
        assert!(
            !printed.to_lowercase().contains(&ADDRESS[2..10]),
            "{printed}"
        );
    }

    #[test]
    fn a_session_key_is_read_at_boot_beside_the_address_and_does_not_print() {
        const SESSION_KEY: &str =
            "0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318";
        let dir = tempfile::tempdir().unwrap();
        let mut ledger = ledger(dir.path());
        let main = ledger.account.get_mut("acct").unwrap();
        main.venue = "derive-xyz".into();
        main.dexes = vec![];
        main.session_key_var = Some("SESSION".into());

        let with_key = Secrets(
            [
                ("KEY", "deployment-key"),
                ("MAIN", ADDRESS),
                ("SESSION", SESSION_KEY),
            ]
            .into(),
        );
        let (_, accounts) = resolve(&ledger, "derive-xyz", &with_key).unwrap();
        assert_eq!(
            accounts[0].session_key().map(|k| k.expose()),
            Some(SESSION_KEY)
        );
        let printed = format!("{:?}", accounts[0]);
        assert!(!printed.contains(&SESSION_KEY[2..12]), "{printed}");

        // A key the vault does not hold is refused by its name, not its value.
        let refusal = resolve(&ledger, "derive-xyz", &secrets(ADDRESS))
            .unwrap_err()
            .to_string();
        assert!(refusal.contains("SESSION"), "{refusal}");

        // A venue that reads by address alone holds no key.
        let (_, hyperliquid) =
            resolve(&self::ledger(dir.path()), "hyperliquid", &secrets(ADDRESS)).unwrap();
        assert!(hyperliquid[0].session_key().is_none());
    }

    #[cfg(unix)]
    #[test]
    fn a_group_readable_ledger_root_is_refused() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("ledger");
        check_root(&root).expect("a missing root is created");
        let mode = std::fs::metadata(&root).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o700, "created owner-only");

        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o755)).unwrap();
        let err = check_root(&root).unwrap_err();
        assert!(
            matches!(err, LedgerError::RootExposed { mode: 0o755, .. }),
            "{err}"
        );
        assert!(err.to_string().contains("755"), "{err}");
    }

    #[test]
    fn one_address_under_two_keys_gives_two_fingerprints() {
        let a = fingerprint(&key("one"), ADDRESS);
        let b = fingerprint(&key("two"), ADDRESS);
        assert_ne!(a, b);
        assert_eq!(a.len(), FINGERPRINT_HEX);
        assert_eq!(
            a,
            fingerprint(&key("one"), &ADDRESS.to_uppercase().replace("0X", "0x")),
            "an address's case is not its identity"
        );
    }

    #[test]
    fn a_repointed_alias_writes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let (_, before) = resolve(&ledger(dir.path()), "hyperliquid", &secrets(ADDRESS)).unwrap();
        write_under(dir.path(), &before[0]);
        check_fingerprints(dir.path(), "hyperliquid", &before).expect("the same address passes");

        let (_, after) = resolve(&ledger(dir.path()), "hyperliquid", &secrets(OTHER)).unwrap();
        let err = check_fingerprints(dir.path(), "hyperliquid", &after).unwrap_err();
        assert!(matches!(err, LedgerError::Repointed { .. }), "{err}");
        let message = err.to_string();
        assert!(message.contains(&before[0].fingerprint), "{message}");
        assert!(message.contains(&after[0].fingerprint), "{message}");
        assert!(
            !message.contains(&OTHER[2..12]),
            "no address in the refusal: {message}"
        );
    }

    const AT: i64 = 1_758_326_400_000_000;
    const SECOND: i64 = 1_000_000;

    /// One fetched payload, which the archive commits as one segment.
    fn record_at(root: &Path, address: &AccountAddress, recv_micros: i64, kind: &str) {
        Archive::open(root)
            .append(Payload {
                seq: recv_micros as u64,
                recv_micros,
                address: PayloadAddress::Account(address.clone()),
                channel: "clearinghouseState".into(),
                kind: kind.into(),
                symbol: None,
                origin: Origin::Fetched,
                payload: format!(r#"{{"at":{recv_micros}}}"#).into_bytes(),
            })
            .unwrap();
    }

    /// A failure row beside an account's payloads, in a segment of its own.
    fn fail_at(root: &Path, address: &AccountAddress, recv_micros: i64) {
        let mut archive = Archive::open(root);
        archive.append_failure(crate::record::Failure {
            seq: recv_micros as u64,
            recv_micros,
            venue: address.venue.clone(),
            account: Some(address.clone()),
            channel: "clearinghouseState".into(),
            kind: "margin".into(),
            error: "would not normalise".into(),
        });
        archive.flush().unwrap();
    }

    fn address_of(venue: &str, alias: &str, fingerprint: &str) -> AccountAddress {
        AccountAddress {
            venue: venue.into(),
            account: alias.into(),
            fingerprint: fingerprint.into(),
        }
    }

    /// Every segment under a directory, oldest first by name.
    fn segments(dir: &Path) -> Vec<PathBuf> {
        let mut found = segments_under(dir);
        found.sort();
        found.into_iter().map(|(_, path)| path).collect()
    }

    /// Make a segment state no account, as a merge left it before it carried
    /// its inputs' labels.
    fn unlabel(path: &Path) {
        galata_segments::relabel(path, &[], galata_segments::Codec::Zstd).unwrap();
    }

    fn labels_of(path: &Path) -> (Option<String>, Option<String>) {
        (
            galata_segments::label(path, ACCOUNT_LABEL).unwrap(),
            galata_segments::label(path, ACCOUNT_FP_LABEL).unwrap(),
        )
    }

    /// Every file under a root: its path, its bytes and when it was written.
    fn files(root: &Path) -> Vec<(PathBuf, Vec<u8>, std::time::SystemTime)> {
        let mut out = Vec::new();
        let mut stack = vec![root.to_path_buf()];
        while let Some(here) = stack.pop() {
            for entry in std::fs::read_dir(&here).unwrap().flatten() {
                let path = entry.path();
                if path.is_dir() {
                    stack.push(path);
                } else {
                    let modified = entry.metadata().unwrap().modified().unwrap();
                    out.push((path.clone(), std::fs::read(&path).unwrap(), modified));
                }
            }
        }
        out.sort();
        out
    }

    /// Every payload the record holds, by sequence.
    fn payloads(root: &Path) -> Vec<(u64, Vec<u8>)> {
        let mut out: Vec<(u64, Vec<u8>)> = crate::replay::read_all(root)
            .unwrap()
            .into_iter()
            .map(|r| (r.seq(), r.payload().payload.clone()))
            .collect();
        out.sort();
        out
    }

    #[test]
    fn segments_stating_no_account_are_restored_from_the_accounts_others() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let (_, accounts) = resolve(&ledger(root), "hyperliquid", &secrets(ADDRESS)).unwrap();
        let acct = accounts[0].record_address();
        for i in 0..3 {
            record_at(root, &acct, AT + i * SECOND, "margin");
        }
        record_at(root, &acct, AT, "fills");
        fail_at(root, &acct, AT + SECOND);
        let home = account_dir(root, "hyperliquid", "acct");
        let all = segments(&home);
        assert_eq!(all.len(), 5);
        // The newest, a whole kind and the failures lose their account.
        let newest = all.last().unwrap().clone();
        let fills = segments(&home.join("kind=fills")).remove(0);
        let failure = all
            .iter()
            .find(|p| p.components().any(|c| c.as_os_str() == "failures"))
            .unwrap()
            .clone();
        for path in [&newest, &fills, &failure] {
            unlabel(path);
            assert_eq!(labels_of(path), (None, None));
        }
        let held = payloads(root);

        // An unlabelled newest segment refuses nothing while others state it.
        let walked = check_fingerprints(root, "hyperliquid", &accounts).unwrap();
        assert_eq!(walked.len(), 1);
        assert_eq!(walked[0].unlabelled.len(), 3);
        assert_eq!(walked[0].segments, 5);

        let restored = check_and_restore(root, "hyperliquid", &accounts).unwrap();
        assert_eq!(
            (restored.segments, restored.restored, restored.left),
            (5, 3, 0)
        );
        assert_eq!(restored.rows, 3);
        let stated = (Some("acct".to_string()), Some(acct.fingerprint.clone()));
        for path in segments(&home) {
            assert_eq!(labels_of(&path), stated, "{}", path.display());
        }
        assert_eq!(segments(&home), all, "every segment under its own name");
        assert_eq!(payloads(root), held, "and every payload as it was");

        // A second start finds nothing to restore, and writes nothing.
        let before = files(root);
        let again = check_and_restore(root, "hyperliquid", &accounts).unwrap();
        assert_eq!((again.segments, again.restored, again.left), (5, 0, 0));
        assert_eq!(files(root), before, "no file was written again");
    }

    #[test]
    fn an_older_segment_of_another_address_refuses_the_start_and_rewrites_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let (key, accounts) = resolve(&ledger(root), "hyperliquid", &secrets(ADDRESS)).unwrap();
        let acct = accounts[0].record_address();
        // The alias once pointed elsewhere. Its newest segment is of the
        // address resolved now, which was all the check used to read.
        let was = address_of("hyperliquid", "acct", &fingerprint(&key, OTHER));
        record_at(root, &was, AT, "margin");
        record_at(root, &acct, AT + SECOND, "margin");
        record_at(root, &acct, AT + 2 * SECOND, "fills");
        unlabel(&segments(&account_dir(root, "hyperliquid", "acct").join("kind=fills"))[0]);
        let before = files(root);

        let err = check_and_restore(root, "hyperliquid", &accounts).unwrap_err();
        let LedgerError::Repointed {
            alias,
            recorded,
            current,
            ..
        } = &err
        else {
            panic!("{err}")
        };
        assert_eq!(alias, "acct");
        assert_eq!(recorded, &was.fingerprint);
        assert_eq!(current, &acct.fingerprint);
        assert_eq!(files(root), before, "nothing under it is rewritten");
    }

    #[test]
    fn an_account_none_of_whose_segments_states_an_address_refuses_the_start() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let (_, accounts) = resolve(&ledger(root), "hyperliquid", &secrets(ADDRESS)).unwrap();
        let acct = accounts[0].record_address();
        record_at(root, &acct, AT, "margin");
        record_at(root, &acct, AT + SECOND, "margin");
        for path in segments(root) {
            unlabel(&path);
        }
        let before = files(root);

        let err = check_and_restore(root, "hyperliquid", &accounts).unwrap_err();
        assert!(
            matches!(&err, LedgerError::Unlabelled { alias, .. } if alias == "acct"),
            "{err}"
        );
        assert!(err.to_string().contains("no segment of `acct`"), "{err}");
        assert_eq!(files(root), before, "no address is stated for them");
    }

    #[test]
    fn a_directory_the_ledger_does_not_resolve_is_restored_from_its_own_segments_or_left() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let (_, accounts) = resolve(&ledger(root), "hyperliquid", &secrets(ADDRESS)).unwrap();
        let acct = accounts[0].record_address();
        record_at(root, &acct, AT, "margin");

        // A sub-account: resolved only once the venue has been asked, and its
        // history is read before that. One fingerprint: restored from it.
        let sub = address_of("hyperliquid", "acct_s1", "aaaaaaaaaaaaaaaa");
        record_at(root, &sub, AT, "margin");
        record_at(root, &sub, AT + SECOND, "margin");
        let sub_home = account_dir(root, "hyperliquid", "acct_s1");
        unlabel(&segments(&sub_home)[0]);

        // Two fingerprints under one alias: which is an unlabelled segment's?
        for (i, fp) in ["bbbbbbbbbbbbbbbb", "cccccccccccccccc"].iter().enumerate() {
            let two = address_of("hyperliquid", "acct_s2", fp);
            record_at(root, &two, AT + i as i64 * SECOND, "margin");
        }
        record_at(
            root,
            &address_of("hyperliquid", "acct_s2", "bbbbbbbbbbbbbbbb"),
            AT + 2 * SECOND,
            "fills",
        );
        let two_home = account_dir(root, "hyperliquid", "acct_s2");
        unlabel(&segments(&two_home.join("kind=fills"))[0]);

        // A retired account with nothing to restore from.
        let old = address_of("hyperliquid", "old", "dddddddddddddddd");
        record_at(root, &old, AT, "margin");
        record_at(root, &old, AT + SECOND, "margin");
        let old_home = account_dir(root, "hyperliquid", "old");
        for path in segments(&old_home) {
            unlabel(&path);
        }

        // Segments under a name they do not state: a directory renamed.
        let moved = address_of("hyperliquid", "before", "eeeeeeeeeeeeeeee");
        record_at(root, &moved, AT, "margin");
        record_at(root, &moved, AT + SECOND, "margin");
        let moved_home = account_dir(root, "hyperliquid", "after");
        std::fs::rename(account_dir(root, "hyperliquid", "before"), &moved_home).unwrap();
        unlabel(&segments(&moved_home)[0]);

        // Another venue's account, which is its own ledger's to restore.
        let purse = address_of("derive-xyz", "purse", "ffffffffffffffff");
        record_at(root, &purse, AT, "margin");
        record_at(root, &purse, AT + SECOND, "margin");
        let purse_home = account_dir(root, "derive-xyz", "purse");
        unlabel(&segments(&purse_home)[0]);

        let untouched = |home: &Path| files(home);
        let before = (
            untouched(&two_home),
            untouched(&old_home),
            untouched(&moved_home),
            untouched(&purse_home),
        );
        let held = payloads(root);

        let restored = check_and_restore(root, "hyperliquid", &accounts).unwrap();
        assert_eq!(restored.restored, 1, "{restored:?}");
        for path in segments(&sub_home) {
            assert_eq!(
                labels_of(&path),
                (
                    Some("acct_s1".to_string()),
                    Some("aaaaaaaaaaaaaaaa".to_string())
                )
            );
        }
        // One of two fingerprints', two of the retired account's, one moved.
        assert_eq!(restored.left, 4, "{restored:?}");
        assert_eq!(
            restored.left_in,
            ["acct_s2", "after", "old"].map(String::from)
        );
        assert_eq!(
            (
                untouched(&two_home),
                untouched(&old_home),
                untouched(&moved_home),
                untouched(&purse_home),
            ),
            before,
            "what could not be restored, and another venue's, are as they were"
        );
        assert_eq!(payloads(root), held);
    }

    #[test]
    fn a_missing_key_refuses_an_alias_with_history() {
        let dir = tempfile::tempdir().unwrap();
        let (_, accounts) = resolve(&ledger(dir.path()), "hyperliquid", &secrets(ADDRESS)).unwrap();
        write_under(dir.path(), &accounts[0]);

        let keyless = Secrets([("MAIN", ADDRESS)].into());
        let err = resolve(&ledger(dir.path()), "hyperliquid", &keyless).unwrap_err();
        assert!(matches!(err, LedgerError::Unverifiable { .. }), "{err}");
        assert!(
            err.to_string().contains("`acct` already has history"),
            "{err}"
        );
    }

    #[test]
    fn a_missing_key_with_no_history_is_the_secret_sources_refusal() {
        let dir = tempfile::tempdir().unwrap();
        let keyless = Secrets([("MAIN", ADDRESS)].into());
        let err = resolve(&ledger(dir.path()), "hyperliquid", &keyless).unwrap_err();
        assert!(err.to_string().contains("KEY is not set"), "{err}");
    }

    fn master() -> Account {
        Account::new("acct").unwrap()
    }

    #[test]
    fn a_new_sub_account_gets_the_next_ordinal() {
        let mut bindings = Bindings::from_seen([
            AccountSeen {
                master: master(),
                ordinal: 1,
                fingerprint: "aa".into(),
                name: None,
            },
            AccountSeen {
                master: master(),
                ordinal: 2,
                fingerprint: "bb".into(),
                name: None,
            },
        ]);
        let seen = bindings.observe(&master(), "cc", Some("arb")).unwrap();
        let Seen::New { alias, seen } = seen else {
            panic!("not new: {seen:?}")
        };
        assert_eq!(alias.as_str(), "acct_s3");
        assert_eq!(seen.ordinal, 3);
    }

    #[test]
    fn an_ordinal_is_never_reused_after_a_sub_account_vanishes() {
        let mut bindings = Bindings::default();
        bindings.observe(&master(), "aa", None).unwrap();
        bindings.observe(&master(), "bb", None).unwrap();
        let missing = bindings.missing(&master(), &["bb".to_string()].into());
        assert_eq!(missing, vec![Account::new("acct_s1").unwrap()]);
        let Seen::New { alias, .. } = bindings.observe(&master(), "cc", None).unwrap() else {
            panic!()
        };
        assert_eq!(alias.as_str(), "acct_s3");
    }

    #[test]
    fn a_renamed_sub_account_keeps_its_ordinal() {
        let mut bindings = Bindings::default();
        bindings.observe(&master(), "aa", Some("arb")).unwrap();
        bindings.observe(&master(), "bb", Some("hedge")).unwrap();
        let seen = bindings.observe(&master(), "bb", Some("hedge-2")).unwrap();
        let Seen::Renamed { alias, seen } = seen else {
            panic!("not renamed: {seen:?}")
        };
        assert_eq!(alias.as_str(), "acct_s2");
        assert_eq!(seen.name.as_deref(), Some("hedge-2"));
        assert!(matches!(
            bindings.observe(&master(), "bb", Some("hedge-2")).unwrap(),
            Seen::Known { .. }
        ));
    }

    #[test]
    fn ordinals_survive_a_restart_with_only_the_record() {
        let dir = tempfile::tempdir().unwrap();
        let (_, accounts) = resolve(&ledger(dir.path()), "hyperliquid", &secrets(ADDRESS)).unwrap();
        let mut bindings = Bindings::default();
        let mut archive = Archive::open(dir.path());
        for (fp, name) in [("aa", "arb"), ("bb", "hedge")] {
            let (Seen::New { alias, seen } | Seen::Renamed { alias, seen }) =
                bindings.observe(&master(), fp, Some(name)).unwrap()
            else {
                panic!()
            };
            let envelope = galata_wire::Envelope::for_account(
                accounts[0].venue.clone(),
                alias.clone(),
                None,
                1_758_326_400_000_000,
                Event::AccountSeen(seen),
            );
            let mut address = accounts[0].record_address();
            address.account = alias.to_string();
            crate::ingest::record_generated_at(
                &mut archive,
                &crate::sink::NullSink,
                PayloadAddress::Account(address),
                envelope,
            )
            .unwrap();
        }
        // Nothing survives but the directory.
        drop(bindings);
        let back = Bindings::read(dir.path(), "hyperliquid").unwrap();
        assert_eq!(back.alias_of(&master(), "aa").unwrap().as_str(), "acct_s1");
        assert_eq!(back.alias_of(&master(), "bb").unwrap().as_str(), "acct_s2");
    }
}
