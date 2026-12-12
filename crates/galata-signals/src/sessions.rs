//! When an xyz perp's oracle follows its external market, and when its own
//! book.
//!
//! trade.xyz's GOLD, CL (WTIOIL) and XYZ100 follow **CME Globex hours**
//! (docs.trade.xyz, Specification Index): external from Sunday 18:00 to
//! Friday 17:00 New York time, internal during the daily maintenance hour
//! 17:00–18:00 Monday to Thursday, and internal on futures holiday closures.
//! In the internal session the oracle moves by an EMA toward the venue's own
//! impact prices, so a premium there is pulled to zero by construction.
//!
//! The rule is written here from those hours. The closures (Good Friday,
//! Christmas, New Year) are **a generated file with an end date**,
//! `data/globex-closures.toml`, written from the exchange calendar by
//! galata-research's `scripts/write_globex_closures.py` and never typed by
//! hand. A time outside the dates it covers is refused, never answered:
//! `scripts/check-globex-closures.sh` fails 90 days before it runs out. An
//! early close is not modelled: trade.xyz does not say whether one makes the
//! rest of the day internal.

use std::collections::BTreeSet;
use std::sync::OnceLock;

use jiff::civil::{Date, Weekday};
use jiff::tz::TimeZone;

const MIN: i64 = 60_000_000;
const HOUR: i64 = 60 * MIN;

/// The closures file, as built in.
pub const FILE: &str = include_str!("../data/globex-closures.toml");

/// The weekday dates the market does not open, and the dates they cover.
#[derive(Debug, Clone, PartialEq)]
pub struct Closures {
    /// The exchange calendar they came from.
    pub calendar: String,
    /// The code that wrote the file.
    pub generator: String,
    /// The first date covered.
    pub first: Date,
    /// The last date covered.
    pub last: Date,
    /// A session dated one of these is closed.
    pub days: BTreeSet<Date>,
}

impl Closures {
    /// Read a closures file.
    pub fn read(text: &str) -> Result<Closures, String> {
        let doc: toml::Table =
            toml::from_str(text).map_err(|e| format!("the closures file does not parse: {e}"))?;
        let word = |key: &str| -> Result<&str, String> {
            doc.get(key)
                .and_then(|v| v.as_str())
                .filter(|v| !v.is_empty())
                .ok_or_else(|| format!("the closures file states no {key}"))
        };
        let date = |text: &str| -> Result<Date, String> {
            text.parse::<Date>()
                .map_err(|e| format!("the closures file: {text} is not a date: {e}"))
        };
        let (first, last) = (date(word("first")?)?, date(word("last")?)?);
        if last < first {
            return Err(format!(
                "the closures file ends ({last}) before it starts ({first})"
            ));
        }
        let mut days = BTreeSet::new();
        for day in doc
            .get("closures")
            .and_then(|v| v.as_array())
            .ok_or("the closures file lists no closures")?
        {
            let day = date(
                day.as_str()
                    .ok_or("the closures file: a closure is not a date")?,
            )?;
            if day < first || day > last {
                return Err(format!(
                    "the closures file lists {day}, outside the dates it covers ({first} to {last})"
                ));
            }
            days.insert(day);
        }
        Ok(Closures {
            calendar: word("calendar")?.to_string(),
            generator: word("generator")?.to_string(),
            first,
            last,
            days,
        })
    }

    /// The file built into this crate.
    pub fn built_in() -> &'static Closures {
        static HELD: OnceLock<Closures> = OnceLock::new();
        HELD.get_or_init(|| Closures::read(FILE).expect("the built-in closures file reads"))
    }
}

fn new_york() -> Result<&'static TimeZone, String> {
    static ZONE: OnceLock<Result<TimeZone, String>> = OnceLock::new();
    ZONE.get_or_init(|| {
        TimeZone::get("America/New_York")
            .map_err(|e| format!("New York's time zone cannot be read: {e}"))
    })
    .as_ref()
    .map_err(String::clone)
}

/// Whether the Globex session is open at `at_micros`: Sunday 18:00 to Friday
/// 17:00 New York, less the daily break and closures. Refused outside the
/// dates the closures cover.
pub fn external(at_micros: i64, closed: &Closures) -> Result<bool, String> {
    let at = jiff::Timestamp::from_microsecond(at_micros)
        .map_err(|e| format!("{at_micros} is not a time: {e}"))?;
    let ny = at.to_zoned(new_york()?.clone());
    let (weekday, hour, day) = (ny.weekday(), ny.hour(), ny.date());
    // A Globex session is dated by the day it closes: 18:00 onwards belongs
    // to the next day's.
    let trade_date = if hour >= 18 {
        day.tomorrow().map_err(|e| e.to_string())?
    } else {
        day
    };
    if day < closed.first || trade_date > closed.last {
        return Err(format!(
            "the {} closures cover {} to {}, not {day}: regenerate data/globex-closures.toml",
            closed.calendar, closed.first, closed.last
        ));
    }
    if weekday == Weekday::Saturday
        || (weekday == Weekday::Sunday && hour < 18)
        || (weekday == Weekday::Friday && hour >= 17)
    {
        return Ok(false);
    }
    if hour == 17 {
        return Ok(false); // the daily maintenance hour, Monday to Thursday
    }
    Ok(!closed.days.contains(&trade_date))
}

/// The share of `[start, end)` in the external session, minute by minute.
///
/// **Counted per UTC hour**, not per minute: New York is a whole number of
/// hours from UTC in both seasons, and every threshold of the rule falls on a
/// New York hour, so the session is constant over a UTC hour. Each hour's
/// minutes on the grid from `start` are counted and the session asked once.
pub fn external_share(start: i64, end: i64, closed: &Closures) -> Result<f64, String> {
    if end <= start {
        return Err("an empty interval has no share".to_string());
    }
    let n = (end - start + MIN - 1) / MIN;
    let mut count = 0;
    for hour in start.div_euclid(HOUR)..=(end - 1).div_euclid(HOUR) {
        // The grid's minutes k with hour start <= start + k·MIN < hour end.
        let ceil = |x: i64| -(-x).div_euclid(MIN);
        let k_lo = ceil(hour * HOUR - start).max(0);
        let k_hi = ceil((hour + 1) * HOUR - start).min(n);
        if k_hi > k_lo && external(hour * HOUR, closed)? {
            count += k_hi - k_lo;
        }
    }
    Ok(count as f64 / n as f64)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(text: &str) -> i64 {
        text.parse::<jiff::Timestamp>().unwrap().as_microsecond()
    }

    fn closed() -> &'static Closures {
        Closures::built_in()
    }

    #[test]
    fn the_file_states_where_it_came_from_and_when_it_runs_out() {
        let closed = closed();
        assert_eq!(closed.calendar, "CMES");
        assert!(
            closed.generator.starts_with("galata-research "),
            "{}",
            closed.generator
        );
        assert!(
            closed
                .generator
                .contains("scripts/write_globex_closures.py")
        );
        assert!(closed.last >= "2028-12-31".parse().unwrap());
        assert!(closed.days.contains(&"2026-12-25".parse().unwrap()));
    }

    #[test]
    fn the_week_runs_from_sunday_evening_to_friday_evening() {
        // New York is UTC−5 in December.
        assert!(external(at("2026-12-02T17:00:00Z"), closed()).unwrap()); // Wednesday noon
        assert!(!external(at("2026-12-05T12:00:00Z"), closed()).unwrap()); // Saturday
        assert!(!external(at("2026-12-06T22:59:00Z"), closed()).unwrap()); // Sunday 17:59
        assert!(external(at("2026-12-06T23:00:00Z"), closed()).unwrap()); // Sunday 18:00
        assert!(external(at("2026-12-04T21:59:00Z"), closed()).unwrap()); // Friday 16:59
        assert!(!external(at("2026-12-04T22:00:00Z"), closed()).unwrap()); // Friday 17:00
        assert!(!external(at("2026-12-04T23:30:00Z"), closed()).unwrap()); // Friday 18:30
    }

    #[test]
    fn the_daily_break_is_internal() {
        // 17:30 New York on a Tuesday.
        assert!(!external(at("2026-12-01T22:30:00Z"), closed()).unwrap());
        assert!(external(at("2026-12-01T21:59:00Z"), closed()).unwrap());
        assert!(external(at("2026-12-01T23:00:00Z"), closed()).unwrap());
    }

    #[test]
    fn a_closure_is_internal_from_the_evening_before() {
        // Christmas 2026 is a Friday: its session opens Thursday 18:00.
        assert!(!external(at("2026-12-25T17:00:00Z"), closed()).unwrap()); // noon on the day
        assert!(!external(at("2026-12-24T23:30:00Z"), closed()).unwrap()); // Thursday 18:30
        assert!(external(at("2026-12-24T21:00:00Z"), closed()).unwrap()); // Thursday 16:00
    }

    #[test]
    fn a_change_of_daylight_time_moves_the_break_in_utc() {
        // The clocks go forward on 2027-03-14: the break is 22:00 UTC before, 21:00 after.
        assert!(!external(at("2027-03-10T22:30:00Z"), closed()).unwrap());
        assert!(external(at("2027-03-10T21:30:00Z"), closed()).unwrap());
        assert!(external(at("2027-03-17T22:30:00Z"), closed()).unwrap());
        assert!(!external(at("2027-03-17T21:30:00Z"), closed()).unwrap());
    }

    #[test]
    fn a_time_past_the_files_end_is_refused_naming_it() {
        let short = Closures::read(
            "calendar = \"CMES\"\ngenerator = \"a test\"\nfirst = \"2026-01-01\"\nlast = \"2026-12-31\"\nclosures = [\"2026-12-25\"]\n",
        )
        .unwrap();
        assert!(external(at("2026-12-31T12:00:00Z"), &short).is_ok());
        let why = external(at("2027-01-04T17:00:00Z"), &short).unwrap_err();
        assert!(
            why.contains("2026-12-31") && why.contains("2027-01-04"),
            "{why}"
        );
        // The evening of the last day already belongs to the next day's session.
        assert!(external(at("2026-12-31T23:30:00Z"), &short).is_err());
        // A Saturday past the end is refused too, never answered internal.
        assert!(external(at("2027-01-02T12:00:00Z"), &short).is_err());
        assert!(external(at("2025-12-31T12:00:00Z"), &short).is_err());
        assert!(
            external_share(
                at("2027-01-04T17:00:00Z"),
                at("2027-01-04T18:00:00Z"),
                &short
            )
            .is_err()
        );
    }

    #[test]
    fn a_file_that_does_not_say_its_dates_is_refused() {
        assert!(
            Closures::read("calendar = \"CMES\"\n")
                .unwrap_err()
                .contains("states no first")
        );
        let outside = "calendar = \"CMES\"\ngenerator = \"g\"\nfirst = \"2026-01-01\"\nlast = \"2026-12-31\"\nclosures = [\"2027-01-01\"]\n";
        assert!(
            Closures::read(outside)
                .unwrap_err()
                .contains("outside the dates it covers")
        );
    }

    #[test]
    fn a_share_is_counted_by_the_minute() {
        // Friday 21:00 to 23:00 UTC: external until 22:00.
        let (lo, hi) = (at("2026-12-04T21:00:00Z"), at("2026-12-04T23:00:00Z"));
        assert_eq!(external_share(lo, hi, closed()).unwrap(), 0.5);
        // From 21:30 for an hour: half of it.
        assert_eq!(
            external_share(lo + 30 * MIN, lo + 90 * MIN, closed()).unwrap(),
            0.5
        );
        // An interval of 90 seconds has two grid minutes.
        assert_eq!(external_share(lo, lo + 90_000_000, closed()).unwrap(), 1.0);
        assert!(external_share(lo, lo, closed()).is_err());
    }
}
