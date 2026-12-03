//! **An algo's client ids**: `<name>-<run>-<seq>` (design D8).
//!
//! `<run>` is the runner's start in base-36 seconds, so a restart's ids never
//! meet an earlier run's, and nothing is stored to make them so. A retry of an
//! order carries the id it was first sent with, and galata-markets answers it
//! as a repeat.
//!
//! On a real account the same id travels to the venue as an [`AlgoId`]
//! (`algo-client-ids`), which galata-markets derives from it and the algo's
//! number; it lives in galata-wire so every reader of venue orders decodes it.

pub use galata_wire::algo_id::AlgoId;

/// The longest name an algo may have: with a run of at most 7 characters and
/// a sequence, its ids stay a galata token, at most 64.
pub const NAME_MAX: usize = 40;

/// Why a name is no algo's.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0:?} is not an algo's name: letters, digits, '-' and '_', at most {NAME_MAX}")]
pub struct BadName(pub String);

/// Check an algo's name.
pub fn check(name: &str) -> Result<(), BadName> {
    let ok = !name.is_empty()
        && name.len() <= NAME_MAX
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_');
    if ok {
        Ok(())
    } else {
        Err(BadName(name.into()))
    }
}

/// A number in base 36, lowercase.
pub fn base36(mut n: u64) -> String {
    const DIGITS: &[u8] = b"0123456789abcdefghijklmnopqrstuvwxyz";
    if n == 0 {
        return "0".into();
    }
    let mut out = Vec::new();
    while n > 0 {
        out.push(DIGITS[(n % 36) as usize]);
        n /= 36;
    }
    out.reverse();
    String::from_utf8(out).expect("ascii")
}

/// One run's ids.
#[derive(Debug, Clone)]
pub struct Ids {
    prefix: String,
    seq: u64,
}

impl Ids {
    /// The ids of `name`'s run started at `started_micros`.
    pub fn new(name: &str, started_micros: i64) -> Result<Ids, BadName> {
        check(name)?;
        let run = base36((started_micros.max(0) / 1_000_000) as u64);
        Ok(Ids {
            prefix: format!("{name}-{run}-"),
            seq: 0,
        })
    }

    /// The run, as its ids carry it.
    pub fn run(&self) -> &str {
        let trimmed = self.prefix.trim_end_matches('-');
        trimmed.rsplit('-').next().unwrap_or(trimmed)
    }

    /// The next id.
    pub fn next_id(&mut self) -> String {
        self.seq += 1;
        format!("{}{}", self.prefix, self.seq)
    }

    /// Whether an id is one of this algo's, from any run.
    pub fn is_ours(name: &str, id: &str) -> bool {
        id.strip_prefix(name)
            .and_then(|rest| rest.strip_prefix('-'))
            .is_some_and(|rest| rest.split('-').count() == 2)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_are_name_run_and_sequence_and_stay_a_token() {
        let at = 1_795_900_000_000_000;
        let mut ids = Ids::new("a1", at).unwrap();
        let first = ids.next_id();
        assert_eq!(first, format!("a1-{}-1", base36(1_795_900_000)));
        assert_eq!(ids.next_id(), format!("a1-{}-2", base36(1_795_900_000)));
        assert!(Ids::is_ours("a1", &first));
        assert!(!Ids::is_ours("a", &first));
        let longest = "n".repeat(NAME_MAX);
        let id = Ids::new(&longest, i64::MAX).unwrap().next_id();
        assert!(id.len() <= 64, "{} characters", id.len());
    }

    #[test]
    fn a_restart_is_a_new_run_and_never_reuses_an_id() {
        let mut first = Ids::new("a1", 1_795_900_000_000_000).unwrap();
        let mut second = Ids::new("a1", 1_795_900_001_000_000).unwrap();
        assert_ne!(first.run(), second.run());
        assert_ne!(first.next_id(), second.next_id());
    }

    #[test]
    fn a_name_too_long_or_not_a_token_is_refused() {
        assert!(Ids::new(&"n".repeat(NAME_MAX + 1), 0).is_err());
        assert!(Ids::new("a.1", 0).is_err());
        assert!(Ids::new("", 0).is_err());
    }
}
