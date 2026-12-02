//! **A real algo order's client id** (`algo-client-ids`).
//!
//! Hyperliquid's `cloid` is 16 bytes, written `0x` and 32 hex digits, and is
//! ours to choose. A real algo order's carries who placed it:
//!
//! ```text
//!   byte  0..1   2..3      4..7          8..15
//!         mark   algo #    run (u32 s)   seq (u64)
//!         "ga"   1..65535  runner start  runner sequence
//! ```
//!
//! The run and sequence are the runner's own (`<name>-<run>-<seq>`, the run in
//! base 36 seconds), so the mapping needs no stored table in either direction:
//! a retry derives the same id, and any order or fill the venue reports names
//! its algo. Only the algo's number needs the registry, to name the algo.

use std::fmt;

/// The two bytes every algo client id starts with: `ga`.
pub const MARK: [u8; 2] = *b"ga";

/// An algo client id, decoded.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct AlgoId {
    /// The algo's number, as its registry record gives it. Never 0.
    pub number: u16,
    /// The runner's start, in seconds.
    pub run: u32,
    /// The order's sequence in that run.
    pub seq: u64,
}

/// Why a runner id cannot become an algo client id.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AlgoIdError {
    /// Number 0 is no algo's.
    #[error("0 is no algo's number")]
    NoNumber,
    /// Not `<name>-<run>-<seq>`, with a base-36 run that fits 32 bits.
    #[error("{0:?} is not a runner's order id: <name>-<run>-<seq>")]
    NotARunnerId(String),
}

impl AlgoId {
    /// The algo client id of the runner's order `runner_id`, placed by algo
    /// `number`.
    pub fn from_runner_id(number: u16, runner_id: &str) -> Result<AlgoId, AlgoIdError> {
        if number == 0 {
            return Err(AlgoIdError::NoNumber);
        }
        let bad = || AlgoIdError::NotARunnerId(runner_id.into());
        let mut parts = runner_id.rsplitn(3, '-');
        let seq = parts.next().ok_or_else(bad)?;
        let run = parts.next().ok_or_else(bad)?;
        let name = parts.next().ok_or_else(bad)?;
        if name.is_empty() {
            return Err(bad());
        }
        let seq = digits(seq, 10).ok_or_else(bad)?;
        let run = u32::try_from(digits(run, 36).ok_or_else(bad)?).map_err(|_| bad())?;
        Ok(AlgoId { number, run, seq })
    }

    /// The runner's own id for this order, given the algo's name.
    pub fn runner_id(&self, name: &str) -> String {
        format!("{name}-{}-{}", base36(u64::from(self.run)), self.seq)
    }

    /// The 16 bytes.
    pub fn to_bytes(self) -> [u8; 16] {
        let mut b = [0u8; 16];
        b[0..2].copy_from_slice(&MARK);
        b[2..4].copy_from_slice(&self.number.to_be_bytes());
        b[4..8].copy_from_slice(&self.run.to_be_bytes());
        b[8..16].copy_from_slice(&self.seq.to_be_bytes());
        b
    }

    /// Whether this id's run started while its algo existed: at or after its
    /// record's creation, and, for a deleted record, at or before its
    /// deletion, each in seconds. A desk id that happens to bear the mark and
    /// a known number almost never also falls in that window (design D3).
    pub fn within(&self, created_secs: u32, deleted_secs: Option<u32>) -> bool {
        self.run >= created_secs && deleted_secs.is_none_or(|d| self.run <= d)
    }

    /// The venue's form: `0x` and 32 lowercase hex digits.
    pub fn to_cloid(self) -> String {
        let mut s = String::with_capacity(34);
        s.push_str("0x");
        for byte in self.to_bytes() {
            s.push_str(&format!("{byte:02x}"));
        }
        s
    }

    /// An algo's id, when `cloid` is in the venue's form, bears the mark and
    /// names a number. Anything else is no algo's.
    pub fn decode(cloid: &str) -> Option<AlgoId> {
        let hex = cloid.strip_prefix("0x")?;
        if hex.len() != 32 || !hex.is_ascii() {
            return None;
        }
        let mut b = [0u8; 16];
        for (i, byte) in b.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).ok()?;
        }
        if b[0..2] != MARK {
            return None;
        }
        let number = u16::from_be_bytes([b[2], b[3]]);
        if number == 0 {
            return None;
        }
        Some(AlgoId {
            number,
            run: u32::from_be_bytes([b[4], b[5], b[6], b[7]]),
            seq: u64::from_be_bytes(b[8..16].try_into().expect("8 bytes")),
        })
    }
}

impl fmt::Display for AlgoId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_cloid())
    }
}

/// Lowercase digits in `radix`, nothing else, parsed; `None` when empty,
/// signed or too large.
fn digits(s: &str, radix: u32) -> Option<u64> {
    if s.is_empty()
        || !s
            .chars()
            .all(|c| c.is_digit(radix) && !c.is_ascii_uppercase())
    {
        return None;
    }
    u64::from_str_radix(s, radix).ok()
}

fn base36(mut n: u64) -> String {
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

#[cfg(test)]
mod tests {
    use super::*;

    const RUN: u32 = 1_795_900_000;

    fn runner_id(seq: u64) -> String {
        format!("a1-{}-{seq}", base36(u64::from(RUN)))
    }

    #[test]
    fn a_runner_id_becomes_a_cloid_holding_the_mark_number_run_and_sequence() {
        let id = AlgoId::from_runner_id(7, &runner_id(41)).unwrap();
        assert_eq!(
            id,
            AlgoId {
                number: 7,
                run: RUN,
                seq: 41
            }
        );
        let cloid = id.to_cloid();
        assert_eq!(cloid.len(), 34);
        assert!(cloid.starts_with("0x6761"), "{cloid}");
        assert_eq!(&cloid[6..10], "0007");
        assert_eq!(AlgoId::decode(&cloid), Some(id));
        assert_eq!(id.runner_id("a1"), runner_id(41));
    }

    #[test]
    fn a_retry_derives_the_same_cloid() {
        let first = AlgoId::from_runner_id(7, &runner_id(41))
            .unwrap()
            .to_cloid();
        let retry = AlgoId::from_runner_id(7, &runner_id(41))
            .unwrap()
            .to_cloid();
        assert_eq!(first, retry);
        let next = AlgoId::from_runner_id(7, &runner_id(42))
            .unwrap()
            .to_cloid();
        assert_ne!(first, next);
    }

    #[test]
    fn a_name_with_dashes_keeps_its_run_and_sequence() {
        let id = AlgoId::from_runner_id(3, &format!("mean-rev-2-{}-9", base36(5))).unwrap();
        assert_eq!((id.run, id.seq), (5, 9));
    }

    #[test]
    fn an_unmarked_or_malformed_cloid_is_no_algos() {
        // A desk order's random cloid.
        assert_eq!(AlgoId::decode("0x9f3c00000000000000000000000000ab"), None);
        assert_eq!(AlgoId::decode("0x00000000000000000000000000000abc"), None);
        // The mark with number 0.
        assert_eq!(AlgoId::decode("0x67610000000000000000000000000001"), None);
        // Not the venue's form.
        assert_eq!(AlgoId::decode("0x6761"), None);
        assert_eq!(AlgoId::decode("6761000700000000000000000000000001"), None);
        assert_eq!(AlgoId::decode("0x6761000zz0000000000000000000000001"), None);
        assert_eq!(AlgoId::decode("a1-abc-1"), None);
    }

    #[test]
    fn the_venues_uppercase_hex_still_decodes() {
        let id = AlgoId::from_runner_id(7, &runner_id(41)).unwrap();
        assert_eq!(
            AlgoId::decode(&id.to_cloid().to_uppercase().replacen("0X", "0x", 1)),
            Some(id)
        );
    }

    #[test]
    fn what_is_not_a_runner_id_is_refused() {
        assert_eq!(
            AlgoId::from_runner_id(0, &runner_id(1)),
            Err(AlgoIdError::NoNumber)
        );
        for bad in [
            "a1",
            "a1-abc",
            "-abc-1",
            "a1-ABC-1",
            "a1-abc-x",
            "a1-abc--1",
            "a1-zzzzzzzz-1",
        ] {
            assert!(
                matches!(
                    AlgoId::from_runner_id(1, bad),
                    Err(AlgoIdError::NotARunnerId(_))
                ),
                "{bad}"
            );
        }
    }

    #[test]
    fn a_run_outside_the_algos_lifetime_is_not_its() {
        let id = AlgoId {
            number: 7,
            run: RUN,
            seq: 1,
        };
        assert!(id.within(RUN - 60, None));
        assert!(id.within(RUN, Some(RUN)));
        assert!(
            !id.within(RUN + 1, None),
            "started before the record existed"
        );
        assert!(
            !id.within(RUN - 60, Some(RUN - 1)),
            "started after it was deleted"
        );
    }

    #[test]
    fn the_largest_values_round_trip() {
        let id = AlgoId {
            number: u16::MAX,
            run: u32::MAX,
            seq: u64::MAX,
        };
        assert_eq!(AlgoId::decode(&id.to_cloid()), Some(id));
        assert_eq!(AlgoId::from_runner_id(u16::MAX, &id.runner_id("a")), Ok(id));
    }
}
