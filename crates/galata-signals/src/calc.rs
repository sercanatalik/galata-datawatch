//! **What the period calculators share**: a run's identity, the period it
//! computes, a row and the reason it is absent, and `params` written as
//! `py/signals` wrote them (`port-ten-signals-to-rust`).
//!
//! **The period.** A calculator computes the latest whole period closed since
//! its signal's newest stored row: whole by the tape's frontier for the
//! datasets it reads as well as by the run's instant
//! ([`crate::frontier::period`]). A named period (`--asof`) must be a
//! period's end the tape holds whole, and is skipped when it is stored unless
//! the run was asked to redo it. A redo appends beside what it repairs.
//!
//! **A figure that cannot be computed is a row.** [`Sheet::put`] writes a
//! value when there is a finite one and otherwise an absent row with the
//! reason, in the words `py/signals` used, or `not defined` when it gave
//! none.
//!
//! Nothing here reads a clock.

use std::path::Path;

use crate::rows::Row;

/// One run of one period calculator.
#[derive(Debug, Clone)]
pub struct Run {
    /// The signal it writes.
    pub signal: &'static str,
    /// The run's clock reading.
    pub computed_micros: i64,
    /// Which code computed it.
    pub code: String,
    /// A period end to compute instead of the latest whole one (`--asof`).
    pub asof: Option<i64>,
    /// Compute `asof` though it is stored (`--redo`): the repair of a period
    /// stored short. The rows keep the true computed time, so a reader taking
    /// the newest computation of each asof reads the repair.
    pub redo: bool,
}

impl Run {
    /// `<signal>-<computed>`, as `py/signals` names a run.
    pub fn run_id(&self) -> String {
        format!("{}-{}", self.signal, self.computed_micros)
    }
}

/// Why a run wrote nothing it should have.
#[derive(Debug, Clone, PartialEq)]
pub enum Fail {
    /// What was asked cannot be computed as asked: exit status 2.
    BadArgument(String),
    /// The calculator's own failure: exit status 1.
    Broken(String),
}

impl From<String> for Fail {
    fn from(why: String) -> Fail {
        Fail::Broken(why)
    }
}

/// What a run came to: its rows, and what it says of itself.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Outcome {
    /// The rows; none when there was nothing new.
    pub rows: Vec<Row>,
    /// One line per thing worth saying.
    pub said: Vec<String>,
}

impl Outcome {
    /// An outcome of no rows, saying why.
    pub fn nothing(said: String) -> Outcome {
        Outcome {
            rows: Vec::new(),
            said: vec![said],
        }
    }
}

/// The period this run computes, or `None` when it is already stored and the
/// run was not asked to redo it. `stored` is the newest asof on the tape for
/// the signal's horizon.
pub fn period(
    run: &Run,
    width: i64,
    frontier: Option<i64>,
    stored: Option<i64>,
) -> Result<Option<i64>, Fail> {
    let asof = crate::frontier::period(run.asof, run.computed_micros, width, frontier)
        .map_err(Fail::BadArgument)?;
    if !run.redo && stored.is_some_and(|s| asof <= s) {
        return Ok(None);
    }
    Ok(Some(asof))
}

/// The period of a calculator that reads `kinds` and writes one horizon:
/// the tape's frontier and the stored cursor read, then [`period`]. The
/// second value is the newest stored asof, for the line a run says when
/// there is nothing new.
pub fn cursor(
    tape: &Path,
    run: &Run,
    horizon: &str,
    width: i64,
    kinds: &[&str],
) -> Result<(Option<i64>, Option<i64>), Fail> {
    let frontier = crate::frontier::frontier(tape, kinds)?;
    let stored = crate::store::newest_asof(tape, run.signal, horizon)?;
    Ok((period(run, width, frontier, stored)?, stored))
}

/// `2026-12-05 10:00`, UTC.
pub fn minute(micros: i64) -> String {
    stamp(micros).strftime("%Y-%m-%d %H:%M").to_string()
}

/// `2026-12-05`, UTC.
pub fn day(micros: i64) -> String {
    stamp(micros).strftime("%Y-%m-%d").to_string()
}

/// Python's `datetime.isoformat()` in UTC: `2026-12-05T10:00:00+00:00`, with
/// six decimals of a second only when there are any.
pub fn iso(micros: i64) -> String {
    let whole = stamp(micros).strftime("%Y-%m-%dT%H:%M:%S").to_string();
    match micros.rem_euclid(1_000_000) {
        0 => format!("{whole}+00:00"),
        part => format!("{whole}.{part:06}+00:00"),
    }
}

/// Python's `str(datetime)` in UTC: [`iso`] with a space for the `T`.
pub fn spoken(micros: i64) -> String {
    iso(micros).replacen('T', " ", 1)
}

fn stamp(micros: i64) -> jiff::Zoned {
    jiff::Timestamp::from_microsecond(micros)
        .unwrap_or(jiff::Timestamp::UNIX_EPOCH)
        .to_zoned(jiff::tz::TimeZone::UTC)
}

/// A value of `params`, written as Python's `json.dumps(..., sort_keys=True)`
/// writes it: keys in order, `, ` and `: ` between, a float by its `repr`.
#[derive(Debug, Clone, PartialEq)]
pub enum J {
    /// `null`.
    Null,
    /// `true` or `false`.
    Bool(bool),
    /// A whole number.
    Int(i64),
    /// A float.
    Float(f64),
    /// A string.
    Str(String),
    /// A list, in its order.
    List(Vec<J>),
    /// An object; its keys are sorted when written.
    Map(Vec<(&'static str, J)>),
}

impl J {
    /// A float, or `null` when there is none.
    pub fn float(value: Option<f64>) -> J {
        value.map_or(J::Null, J::Float)
    }

    /// A string.
    pub fn text(value: &str) -> J {
        J::Str(value.to_string())
    }

    /// The text of the value.
    pub fn dump(&self) -> String {
        match self {
            J::Null => "null".to_string(),
            J::Bool(b) => b.to_string(),
            J::Int(i) => i.to_string(),
            J::Float(f) => py_float(*f),
            // serde_json escapes as Python does for what a name holds.
            J::Str(s) => serde_json::Value::String(s.clone()).to_string(),
            J::List(items) => format!(
                "[{}]",
                items.iter().map(J::dump).collect::<Vec<_>>().join(", ")
            ),
            J::Map(entries) => {
                let mut entries: Vec<&(&'static str, J)> = entries.iter().collect();
                entries.sort_by_key(|(key, _)| *key);
                format!(
                    "{{{}}}",
                    entries
                        .iter()
                        .map(|(key, value)| format!("\"{key}\": {}", value.dump()))
                        .collect::<Vec<_>>()
                        .join(", ")
                )
            }
        }
    }
}

/// A float as Python's `repr` writes it: the shortest digits that read back
/// as the same double, in exponent form (`1.25e-05`, `1e+16`) below 1e-4 and
/// from 1e16, with `.0` on a whole number.
pub fn py_float(v: f64) -> String {
    if v.is_nan() {
        return "NaN".to_string();
    }
    if v.is_infinite() {
        return if v > 0.0 { "Infinity" } else { "-Infinity" }.to_string();
    }
    if v == 0.0 {
        return if v.is_sign_negative() { "-0.0" } else { "0.0" }.to_string();
    }
    // Rust's `{:e}` gives the same shortest digits: `1.25e-5`.
    let text = format!("{v:e}");
    let (mantissa, exponent) = text.split_once('e').expect("an exponent form");
    let exponent: i32 = exponent.parse().expect("a whole exponent");
    if (-4..16).contains(&exponent) {
        return format!("{v:?}");
    }
    let sign = if exponent < 0 { '-' } else { '+' };
    format!("{mantissa}e{sign}{:02}", exponent.abs())
}

/// The mean; NaN of nothing.
pub fn mean(values: &[f64]) -> f64 {
    values.iter().sum::<f64>() / values.len() as f64
}

/// The sample standard deviation (n − 1); NaN under two values.
pub fn std(values: &[f64]) -> f64 {
    if values.len() < 2 {
        return f64::NAN;
    }
    let mu = mean(values);
    let squares: f64 = values.iter().map(|v| (v - mu) * (v - mu)).sum();
    (squares / (values.len() - 1) as f64).sqrt()
}

/// The rows of one instrument (or pair) at one asof, sharing everything but
/// the measure.
pub struct Sheet<'a> {
    run: &'a Run,
    horizon: &'static str,
    ticker_i: String,
    ticker_j: Option<String>,
    asof: i64,
    model: &'static str,
    params: String,
    /// The rows put so far.
    pub rows: Vec<Row>,
}

impl<'a> Sheet<'a> {
    /// A sheet for `ticker_i` at `asof`.
    pub fn new(
        run: &'a Run,
        horizon: &'static str,
        ticker_i: &str,
        asof: i64,
        model: &'static str,
        params: &J,
    ) -> Sheet<'a> {
        Sheet {
            run,
            horizon,
            ticker_i: ticker_i.to_string(),
            ticker_j: None,
            asof,
            model,
            params: params.dump(),
            rows: Vec::new(),
        }
    }

    /// The same sheet for a pair.
    pub fn with_second(mut self, ticker_j: &str) -> Sheet<'a> {
        self.ticker_j = Some(ticker_j.to_string());
        self
    }

    /// Other `params` for the rows put from here on.
    pub fn params(&mut self, params: &J) {
        self.params = params.dump();
    }

    /// One row: the value when it is a finite number, else absent with
    /// `reason`, or `not defined` when no reason is given.
    pub fn put(&mut self, measure: &str, value: Option<f64>, reason: Option<&str>, n: Option<f64>) {
        let value = value.filter(|v| v.is_finite());
        self.rows.push(Row {
            signal: self.run.signal.to_string(),
            horizon: self.horizon.to_string(),
            measure: measure.to_string(),
            ticker_i: self.ticker_i.clone(),
            ticker_j: self.ticker_j.clone(),
            h: 1,
            value,
            absent: match value {
                Some(_) => None,
                None => Some(reason.unwrap_or("not defined").to_string()),
            },
            n_eff: n,
            asof_micros: self.asof,
            target_micros: self.asof,
            computed_micros: self.run.computed_micros,
            fitted_through_micros: None,
            fit_from_micros: None,
            model: self.model.to_string(),
            params: self.params.clone(),
            fitted: false,
            after_gap: false,
            code: self.run.code.clone(),
            run_id: self.run.run_id(),
        });
    }

    /// Every measure absent for one reason.
    pub fn absent(&mut self, measures: &[&str], reason: &str, n: Option<f64>) {
        for measure in measures {
            self.put(measure, None, Some(reason), n);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HOUR: i64 = 3_600_000_000;

    fn run(asof: Option<i64>, redo: bool) -> Run {
        Run {
            signal: "basis",
            computed_micros: 10 * HOUR + 45 * 60_000_000,
            code: "test".to_string(),
            asof,
            redo,
        }
    }

    #[test]
    fn nothing_new_when_the_latest_whole_period_is_stored() {
        // The tape reaches 10:40: the hour to 10:00 is whole, and stored.
        let frontier = Some(10 * HOUR + 40 * 60_000_000);
        assert_eq!(
            period(&run(None, false), HOUR, frontier, Some(10 * HOUR)),
            Ok(None)
        );
        assert_eq!(
            period(&run(None, false), HOUR, frontier, Some(9 * HOUR)),
            Ok(Some(10 * HOUR))
        );
        assert_eq!(
            period(&run(None, false), HOUR, frontier, None),
            Ok(Some(10 * HOUR))
        );
    }

    #[test]
    fn an_hour_the_tape_does_not_hold_whole_is_not_computed() {
        // The run at 10:45 with the tape reaching 09:55: the hour to 10:00 is not whole.
        let frontier = Some(9 * HOUR + 55 * 60_000_000);
        assert_eq!(
            period(&run(None, false), HOUR, frontier, Some(8 * HOUR)),
            Ok(Some(9 * HOUR))
        );
        assert_eq!(
            period(&run(None, false), HOUR, frontier, Some(9 * HOUR)),
            Ok(None)
        );
    }

    #[test]
    fn a_stored_period_is_computed_only_on_a_redo() {
        let frontier = Some(10 * HOUR + 40 * 60_000_000);
        assert_eq!(
            period(&run(Some(8 * HOUR), false), HOUR, frontier, Some(10 * HOUR)),
            Ok(None)
        );
        assert_eq!(
            period(&run(Some(8 * HOUR), true), HOUR, frontier, Some(10 * HOUR)),
            Ok(Some(8 * HOUR))
        );
    }

    #[test]
    fn a_time_that_is_not_a_period_end_names_the_width() {
        let frontier = Some(10 * HOUR + 40 * 60_000_000);
        let half = 10 * HOUR + 30 * 60_000_000 - HOUR;
        match period(&run(Some(half), true), HOUR, frontier, None) {
            Err(Fail::BadArgument(why)) => {
                assert!(why.contains("not the end of a 60-minute period"), "{why}")
            }
            other => panic!("{other:?}"),
        }
        match period(&run(Some(11 * HOUR), true), HOUR, frontier, None) {
            Err(Fail::BadArgument(why)) => assert!(why.contains("holds whole"), "{why}"),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn floats_read_as_python_writes_them() {
        for (value, text) in [
            (0.94, "0.94"),
            (1.0, "1.0"),
            (0.0000125, "1.25e-05"),
            (0.00000625, "6.25e-06"),
            (0.0001, "0.0001"),
            (250000.0, "250000.0"),
            (1e16, "1e+16"),
            (1e-12, "1e-12"),
            (-0.0025, "-0.0025"),
            (1234567890123456.0, "1234567890123456.0"),
        ] {
            assert_eq!(py_float(value), text);
        }
    }

    #[test]
    fn params_are_written_as_json_dumps_sorts_them() {
        let params = J::Map(vec![
            ("z", J::Float(4.0)),
            ("dex", J::text("main")),
            ("winsorise", J::List(vec![J::Float(0.01), J::Float(0.99)])),
            ("weekend", J::Bool(false)),
            ("last", J::Null),
            ("n", J::Int(48)),
        ]);
        assert_eq!(
            params.dump(),
            r#"{"dex": "main", "last": null, "n": 48, "weekend": false, "winsorise": [0.01, 0.99], "z": 4.0}"#
        );
    }

    #[test]
    fn times_are_spoken_as_python_speaks_them() {
        let at = 1_796_464_800_000_000; // 2026-12-05T10:00:00Z
        assert_eq!(iso(at), "2026-12-05T10:00:00+00:00");
        assert_eq!(iso(at + 5), "2026-12-05T10:00:00.000005+00:00");
        assert_eq!(minute(at), "2026-12-05 10:00");
        assert_eq!(day(at), "2026-12-05");
        assert_eq!(spoken(at), "2026-12-05 10:00:00+00:00");
    }

    #[test]
    fn a_figure_that_is_not_finite_is_absent() {
        let run = run(None, false);
        let mut sheet = Sheet::new(&run, "1h", "BTC", 10 * HOUR, "m", &J::Map(vec![]));
        sheet.put("a", Some(1.5), None, Some(3.0));
        sheet.put("b", Some(f64::NAN), Some("why"), None);
        sheet.put("c", None, None, None);
        assert_eq!(sheet.rows[0].value, Some(1.5));
        assert_eq!(sheet.rows[1].absent.as_deref(), Some("why"));
        assert_eq!(sheet.rows[2].absent.as_deref(), Some("not defined"));
        assert_eq!(
            sheet.rows[0].run_id,
            format!("basis-{}", run.computed_micros)
        );
    }
}
