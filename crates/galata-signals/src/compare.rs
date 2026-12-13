//! **Two writers of one signal, compared row for row**
//! (`signal-writer-comparison`).
//!
//! A calculator moves from `py/signals` to this crate only after both are
//! shown to write the same rows for the same run. The EWMA covariance was
//! held to that once, by hand (2026-11-28: 315 rows, the largest difference
//! 2.2e-15 relative); this is the same check as a function, so it is made the
//! same way for every calculator after it.
//!
//! - **Matched by what a row measures**: signal, horizon, measure, both
//!   instruments, `h` and asof. A key one writer lacks is *missing* from it;
//!   a key a writer holds twice is a *duplicate*.
//! - **Field for field.** Every field of the schema must be equal, but:
//!   `code` names the writer and is not compared; `value` and `n_eff` agree
//!   within a relative tolerance; `params` is compared as parsed JSON, its
//!   numbers within the same tolerance, since the two languages order keys
//!   and print floats differently.
//! - **A figure against a refusal is a difference whatever the tolerance**,
//!   and so are two different reasons.
//!
//! - **A fitted measure may be given its own tolerance**
//!   (`port-realvol-to-rust`, design D2): a figure that comes out of a
//!   least-squares fit agrees between two solvers only as far as the fit is
//!   determined. The measures are named and their tolerance stated, at most
//!   [`MAX_FITTED`]; every other measure keeps the first tolerance, so a
//!   wrong sum is not hidden behind a loose one. The report gives the largest
//!   difference of each kind apart.
//!
//! The fitted covariance horizons are not accepted this way: those are
//! re-run (`move-signals-to-rust`, design D3).

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;

use crate::rows::Row;

/// The relative tolerance when none is given.
pub const TOLERANCE: f64 = 1e-12;

/// What a row measures.
pub type Key = (String, String, String, String, Option<String>, i64, i64);

fn key(row: &Row) -> Key {
    (
        row.signal.clone(),
        row.horizon.clone(),
        row.measure.clone(),
        row.ticker_i.clone(),
        row.ticker_j.clone(),
        row.h,
        row.asof_micros,
    )
}

/// A key as the report prints it.
pub fn name(key: &Key) -> String {
    let (signal, horizon, measure, i, j, h, asof) = key;
    let pair = match j {
        Some(j) => format!("{i}/{j}"),
        None => i.clone(),
    };
    format!("{signal} {horizon} {measure} {pair} h={h} asof={asof}")
}

/// The largest absolute floor a comparison may be given (design D4).
pub const MAX_FLOOR: f64 = 1e-9;

/// The loosest tolerance fitted measures may be given: past it a regression
/// is too ill-conditioned for either solver's digits to mean much.
pub const MAX_FITTED: f64 = 1e-8;

/// The measures that come out of a fit, and the tolerance they are held to.
#[derive(Debug, Clone, PartialEq)]
pub struct Fitted {
    pub measures: Vec<String>,
    pub tolerance: f64,
}

/// One field of one matched pair that does not agree.
#[derive(Debug, Clone, PartialEq)]
pub struct Difference {
    pub key: String,
    pub field: String,
    pub python: String,
    pub rust: String,
}

/// What a comparison found.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Report {
    /// The horizons compared, when the comparison was narrowed.
    pub horizons: Option<Vec<String>>,
    pub tolerance: f64,
    /// The absolute floor: two numbers no further apart than this agree
    /// whatever their relative difference. Zero unless stated.
    pub floor: f64,
    /// The pairs of numbers that agreed only by the floor.
    pub by_floor: usize,
    /// Rows from each writer, of the horizons compared.
    pub python_rows: usize,
    pub rust_rows: usize,
    /// Rows of other horizons: counted, not compared, not missing.
    pub left_out: usize,
    pub matched: usize,
    /// The largest relative difference among matched values.
    pub largest: f64,
    /// The fitted measures and their tolerance, when stated.
    pub fitted: Option<Fitted>,
    /// The largest relative difference among the fitted measures' rows,
    /// which `largest` then does not speak of.
    pub largest_fitted: f64,
    pub missing_from_python: Vec<String>,
    pub missing_from_rust: Vec<String>,
    pub duplicates: Vec<String>,
    pub differences: Vec<Difference>,
    /// Horizons whose fitted figures are reported, not held
    /// (`port-fitted-covariance-to-rust`, D6): two fits find their own
    /// optimum. Their keys, reasons, spans, model and the words of their
    /// params are held exactly; turbulence, which no model makes, is held
    /// at the tolerance.
    pub reported: Option<Vec<String>>,
    /// Each reported (signal, measure)'s largest relative difference in its
    /// values and in the numbers of its params, and how many pairs.
    pub reported_largest: BTreeMap<(String, String), (f64, usize)>,
}

impl Report {
    /// Every key matched once, and every compared field agreeing.
    pub fn agrees(&self) -> bool {
        self.missing_from_python.is_empty()
            && self.missing_from_rust.is_empty()
            && self.duplicates.is_empty()
            && self.differences.is_empty()
    }

    /// The report, as text.
    pub fn text(&self) -> String {
        let mut out = String::new();
        if let Some(h) = &self.horizons {
            out.push_str(&format!("horizons: {}\n", h.join(", ")));
        }
        out.push_str(&format!(
            "rows: python {}, rust {}, matched {}, left out {}\n",
            self.python_rows, self.rust_rows, self.matched, self.left_out
        ));
        out.push_str(&format!(
            "tolerance: {:e} relative; largest difference found: {:e}\n",
            self.tolerance, self.largest
        ));
        if let Some(f) = &self.fitted {
            out.push_str(&format!(
                "fitted tolerance: {:e} relative, for {}; largest difference found: {:e}\n",
                f.tolerance,
                f.measures.join(", "),
                self.largest_fitted
            ));
        }
        out.push_str(&format!(
            "floor: {:e} absolute; pairs that agreed only by it: {}\n",
            self.floor, self.by_floor
        ));
        if let Some(h) = &self.reported {
            out.push_str(&format!(
                "reported, not held: the fitted figures of {}\n",
                h.join(", ")
            ));
            for ((signal, measure), (d, n)) in &self.reported_largest {
                out.push_str(&format!(
                    "reported: {signal} {measure}: largest relative difference {d:e} over {n} pair(s)\n"
                ));
            }
        }
        for k in &self.missing_from_rust {
            out.push_str(&format!("missing from rust: {k}\n"));
        }
        for k in &self.missing_from_python {
            out.push_str(&format!("missing from python: {k}\n"));
        }
        for k in &self.duplicates {
            out.push_str(&format!("duplicate: {k}\n"));
        }
        for d in &self.differences {
            out.push_str(&format!(
                "differs: {} — {}: python {}, rust {}\n",
                d.key, d.field, d.python, d.rust
            ));
        }
        out.push_str(if self.agrees() {
            "the writers agree\n"
        } else {
            "the writers differ\n"
        });
        out
    }
}

/// |a − b| over the larger magnitude; 0 for two equal values, NaNs included.
pub fn relative(a: f64, b: f64) -> f64 {
    if a == b || (a.is_nan() && b.is_nan()) {
        return 0.0;
    }
    let scale = a.abs().max(b.abs());
    if scale.is_finite() && scale > 0.0 {
        (a - b).abs() / scale
    } else {
        f64::INFINITY
    }
}

/// How a comparison judges two numbers.
#[derive(Debug, Clone, Copy)]
struct Rule {
    tolerance: f64,
    floor: f64,
}

/// Whether two matched numbers differ. Within the relative tolerance they
/// agree, and their difference counts toward the largest found. Past it they
/// still agree when no further apart than the floor: a figure that is a
/// difference of near-equal quantities sits at zero, where no relative
/// tolerance means anything. Such a pair is counted, and is not what the
/// largest relative difference speaks of.
fn numbers_differ(a: f64, b: f64, rule: Rule, largest: &mut f64, by_floor: &mut usize) -> bool {
    let d = relative(a, b);
    if d <= rule.tolerance {
        *largest = largest.max(d);
        return false;
    }
    if (a - b).abs() <= rule.floor {
        *by_floor += 1;
        return false;
    }
    if d.is_finite() {
        *largest = largest.max(d);
    }
    true
}

fn shown<T: std::fmt::Debug>(v: &Option<T>) -> String {
    match v {
        Some(v) => format!("{v:?}"),
        None => "absent".to_string(),
    }
}

/// Where two JSON values first differ, numbers by the rule; the largest
/// relative difference met on the way is folded into `largest`.
fn json_differs(
    a: &serde_json::Value,
    b: &serde_json::Value,
    rule: Rule,
    largest: &mut f64,
    by_floor: &mut usize,
    path: &str,
) -> Option<String> {
    use serde_json::Value;
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => {
            let (x, y) = (
                x.as_f64().unwrap_or(f64::NAN),
                y.as_f64().unwrap_or(f64::NAN),
            );
            numbers_differ(x, y, rule, largest, by_floor)
                .then(|| format!("{path}: {x:?} against {y:?}"))
        }
        (Value::Object(x), Value::Object(y)) => {
            let keys: std::collections::BTreeSet<&String> = x.keys().chain(y.keys()).collect();
            keys.into_iter().find_map(|k| match (x.get(k), y.get(k)) {
                (Some(p), Some(q)) => {
                    json_differs(p, q, rule, largest, by_floor, &format!("{path}.{k}"))
                }
                (Some(_), None) => Some(format!("{path}.{k}: only python has it")),
                _ => Some(format!("{path}.{k}: only rust has it")),
            })
        }
        (Value::Array(x), Value::Array(y)) => {
            if x.len() != y.len() {
                return Some(format!("{path}: {} items against {}", x.len(), y.len()));
            }
            x.iter().zip(y).enumerate().find_map(|(k, (p, q))| {
                json_differs(p, q, rule, largest, by_floor, &format!("{path}[{k}]"))
            })
        }
        _ => (a != b).then(|| format!("{path}: {a} against {b}")),
    }
}

/// Whether a row's numbers are reported rather than held.
fn is_reported(report: &Report, row: &Row) -> bool {
    row.signal != "turbulence"
        && report
            .reported
            .as_ref()
            .is_some_and(|h| h.contains(&row.horizon))
}

fn pair(key: &str, python: &Row, rust: &Row, rule: Rule, report: &mut Report) {
    if is_reported(report, python) {
        // Every number is measured and folded into the report; none fails it.
        let loose = Rule {
            tolerance: f64::INFINITY,
            floor: 0.0,
        };
        let (mut largest, mut floor) = (0.0f64, 0usize);
        for (p, r) in [(python.value, rust.value), (python.n_eff, rust.n_eff)] {
            if let (Some(a), Some(b)) = (p, r) {
                let d = relative(a, b);
                if d.is_finite() {
                    largest = largest.max(d);
                }
            }
        }
        if let (Ok(p), Ok(r)) = (
            serde_json::from_str::<serde_json::Value>(&python.params),
            serde_json::from_str::<serde_json::Value>(&rust.params),
        ) {
            let mut in_params = 0.0f64;
            let mut nums = Vec::new();
            collect_numbers(&p, &r, &mut nums);
            for (a, b) in nums {
                let d = relative(a, b);
                if d.is_finite() {
                    in_params = in_params.max(d);
                }
            }
            largest = largest.max(in_params);
            let _ = json_differs(&p, &r, loose, &mut 0.0, &mut floor, "params");
        }
        let entry = report
            .reported_largest
            .entry((python.signal.clone(), python.measure.clone()))
            .or_insert((0.0, 0));
        entry.0 = entry.0.max(largest);
        entry.1 += 1;
        // What is not a fitted number is held: a value against a refusal,
        // the reasons, the spans, the model and the words of the params.
        let held = Rule {
            tolerance: f64::INFINITY,
            floor: 0.0,
        };
        let before = report.largest;
        held_fields(key, python, rust, held, report);
        report.largest = before;
        return;
    }
    held_fields(key, python, rust, rule, report);
}

/// The pairs of numbers at the same place in two JSON values of one shape.
fn collect_numbers(a: &serde_json::Value, b: &serde_json::Value, out: &mut Vec<(f64, f64)>) {
    use serde_json::Value;
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => out.push((
            x.as_f64().unwrap_or(f64::NAN),
            y.as_f64().unwrap_or(f64::NAN),
        )),
        (Value::Object(x), Value::Object(y)) => {
            for (k, p) in x {
                if let Some(q) = y.get(k) {
                    collect_numbers(p, q, out);
                }
            }
        }
        (Value::Array(x), Value::Array(y)) => {
            for (p, q) in x.iter().zip(y) {
                collect_numbers(p, q, out);
            }
        }
        _ => {}
    }
}

fn held_fields(key: &str, python: &Row, rust: &Row, rule: Rule, report: &mut Report) {
    // A fitted measure's row is held to the fitted tolerance, and its
    // differences are counted apart.
    let fitted = report
        .fitted
        .as_ref()
        .filter(|f| f.measures.contains(&python.measure))
        .map(|f| f.tolerance);
    let rule = Rule {
        tolerance: fitted.unwrap_or(rule.tolerance),
        ..rule
    };
    let (mut largest, mut by_floor) = (
        if fitted.is_some() {
            report.largest_fitted
        } else {
            report.largest
        },
        report.by_floor,
    );
    let mut differ = |field: &str, p: String, r: String| {
        report.differences.push(Difference {
            key: key.to_string(),
            field: field.to_string(),
            python: p,
            rust: r,
        });
    };
    // A value xor the reason it is absent: a figure against a refusal is a
    // difference whatever the tolerance, and so are two reasons that differ.
    for (field, p, r) in [
        ("value", python.value, rust.value),
        ("n_eff", python.n_eff, rust.n_eff),
    ] {
        match (p, r) {
            (Some(a), Some(b)) => {
                if numbers_differ(a, b, rule, &mut largest, &mut by_floor) {
                    differ(field, format!("{a:?}"), format!("{b:?}"));
                }
            }
            (None, None) => {}
            _ => differ(
                field,
                match (p, &python.absent) {
                    (None, Some(why)) if field == "value" => format!("absent ({why})"),
                    _ => shown(&p),
                },
                match (r, &rust.absent) {
                    (None, Some(why)) if field == "value" => format!("absent ({why})"),
                    _ => shown(&r),
                },
            ),
        }
    }
    if python.absent != rust.absent && python.value.is_none() && rust.value.is_none() {
        differ("absent", shown(&python.absent), shown(&rust.absent));
    }
    let exact: [(&str, String, String); 8] = [
        (
            "target_micros",
            python.target_micros.to_string(),
            rust.target_micros.to_string(),
        ),
        (
            "computed_micros",
            python.computed_micros.to_string(),
            rust.computed_micros.to_string(),
        ),
        (
            "fitted_through_micros",
            shown(&python.fitted_through_micros),
            shown(&rust.fitted_through_micros),
        ),
        (
            "fit_from_micros",
            shown(&python.fit_from_micros),
            shown(&rust.fit_from_micros),
        ),
        ("model", python.model.clone(), rust.model.clone()),
        ("fitted", python.fitted.to_string(), rust.fitted.to_string()),
        (
            "after_gap",
            python.after_gap.to_string(),
            rust.after_gap.to_string(),
        ),
        ("run_id", python.run_id.clone(), rust.run_id.clone()),
    ];
    for (field, p, r) in exact {
        if p != r {
            differ(field, p, r);
        }
    }
    let parsed = (
        serde_json::from_str::<serde_json::Value>(&python.params),
        serde_json::from_str::<serde_json::Value>(&rust.params),
    );
    match parsed {
        (Ok(p), Ok(r)) => {
            if json_differs(&p, &r, rule, &mut largest, &mut by_floor, "params").is_some() {
                differ("params", python.params.clone(), rust.params.clone());
            }
        }
        // Not JSON on a side: then the text itself must be equal.
        _ if python.params != rust.params => {
            differ("params", python.params.clone(), rust.params.clone())
        }
        _ => {}
    }
    if fitted.is_some() {
        report.largest_fitted = largest;
    } else {
        report.largest = largest;
    }
    report.by_floor = by_floor;
}

/// Compare one run's rows from each writer, every measure at one tolerance.
pub fn compare(
    python: &[Row],
    rust: &[Row],
    horizons: Option<&[String]>,
    tolerance: f64,
    floor: f64,
) -> Report {
    compare_fitted(python, rust, horizons, tolerance, floor, None)
}

/// [`compare`], with the measures named in `fitted` held to its tolerance.
pub fn compare_fitted(
    python: &[Row],
    rust: &[Row],
    horizons: Option<&[String]>,
    tolerance: f64,
    floor: f64,
    fitted: Option<Fitted>,
) -> Report {
    compare_reported(python, rust, horizons, tolerance, floor, fitted, None)
}

/// [`compare_fitted`], with the fitted figures of the `reported` horizons
/// measured and reported but not held (`port-fitted-covariance-to-rust`, D6).
pub fn compare_reported(
    python: &[Row],
    rust: &[Row],
    horizons: Option<&[String]>,
    tolerance: f64,
    floor: f64,
    fitted: Option<Fitted>,
    reported: Option<Vec<String>>,
) -> Report {
    let rule = Rule { tolerance, floor };
    let mut report = Report {
        horizons: horizons.map(<[String]>::to_vec),
        tolerance,
        floor,
        fitted,
        reported,
        ..Report::default()
    };
    let index = |rows: &[Row], report: &mut Report| -> BTreeMap<Key, Row> {
        let mut held: BTreeMap<Key, Row> = BTreeMap::new();
        for row in rows {
            if horizons.is_some_and(|h| !h.contains(&row.horizon)) {
                report.left_out += 1;
                continue;
            }
            match held.entry(key(row)) {
                Entry::Occupied(taken) => {
                    let named = name(taken.key());
                    if !report.duplicates.contains(&named) {
                        report.duplicates.push(named);
                    }
                }
                Entry::Vacant(free) => {
                    free.insert(row.clone());
                }
            }
        }
        held
    };
    let p = index(python, &mut report);
    let r = index(rust, &mut report);
    let counted = |rows: &[Row]| {
        rows.iter()
            .filter(|row| !horizons.is_some_and(|h| !h.contains(&row.horizon)))
            .count()
    };
    report.python_rows = counted(python);
    report.rust_rows = counted(rust);
    for (k, row) in &p {
        match r.get(k) {
            Some(other) => {
                report.matched += 1;
                pair(&name(k), row, other, rule, &mut report);
            }
            None => report.missing_from_rust.push(name(k)),
        }
    }
    for k in r.keys() {
        if !p.contains_key(k) {
            report.missing_from_python.push(name(k));
        }
    }
    report
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_reported_horizon_measures_its_figures_and_holds_its_words() {
        let mut p = row("1h", "covariance", Some("ETH"), 1.0);
        let mut r = row("1h", "covariance", Some("ETH"), 1.5);
        let report = compare_reported(
            &[p.clone()],
            &[r.clone()],
            None,
            1e-12,
            0.0,
            None,
            Some(vec!["1h".into()]),
        );
        assert!(report.agrees(), "{}", report.text());
        let (d, n) = report.reported_largest[&("varcov".to_string(), "covariance".to_string())];
        assert!((d - 1.0 / 3.0).abs() < 1e-15 && n == 1);
        assert!(
            report
                .text()
                .contains("reported: varcov covariance: largest relative difference")
        );
        // A different reason, model or value-against-refusal still fails.
        r.model = "gjr-t/ccc".into();
        assert!(
            !compare_reported(
                &[p.clone()],
                &[r.clone()],
                None,
                1e-12,
                0.0,
                None,
                Some(vec!["1h".into()])
            )
            .agrees()
        );
        r.model = p.model.clone();
        p.value = None;
        p.absent = Some("too short".into());
        assert!(
            !compare_reported(&[p], &[r], None, 1e-12, 0.0, None, Some(vec!["1h".into()])).agrees()
        );
    }

    fn row(horizon: &str, measure: &str, j: Option<&str>, value: f64) -> Row {
        Row {
            signal: "varcov".into(),
            horizon: horizon.into(),
            measure: measure.into(),
            ticker_i: "BTC".into(),
            ticker_j: j.map(str::to_string),
            h: 1,
            value: Some(value),
            absent: None,
            n_eff: Some(30.5),
            asof_micros: 1_000,
            target_micros: 2_000,
            computed_micros: 3_000,
            fitted_through_micros: None,
            fit_from_micros: None,
            model: "ewma".into(),
            params: "{\"lam\": 0.94}".into(),
            fitted: false,
            after_gap: false,
            code: "one".into(),
            run_id: "varcov-3000".into(),
        }
    }

    fn refused(mut row: Row, why: &str) -> Row {
        row.value = None;
        row.absent = Some(why.into());
        row
    }

    #[test]
    fn the_writers_agree() {
        let p = [
            row("30m", "covariance", Some("ETH"), 0.5),
            row("30m", "correlation", Some("ETH"), 0.25),
        ];
        let mut r = p.clone();
        // The writer's name is not compared.
        r[0].code = "another".into();
        let report = compare(&p, &r, None, TOLERANCE, 0.0);
        assert!(report.agrees(), "{}", report.text());
        assert_eq!(
            (report.python_rows, report.rust_rows, report.matched),
            (2, 2, 2)
        );
        assert!(report.text().contains("rows: python 2, rust 2, matched 2"));
        assert!(report.text().contains("the writers agree"));
    }

    #[test]
    fn a_row_only_one_writer_wrote() {
        let p = [row("30m", "correlation", Some("ETH"), 0.25)];
        let report = compare(&p, &[], None, TOLERANCE, 0.0);
        assert!(!report.agrees());
        assert_eq!(
            report.missing_from_rust,
            ["varcov 30m correlation BTC/ETH h=1 asof=1000"]
        );
        let report = compare(&[], &p, None, TOLERANCE, 0.0);
        assert_eq!(report.missing_from_python.len(), 1);
    }

    #[test]
    fn a_key_held_twice_is_a_duplicate() {
        let p = [row("30m", "covariance", None, 0.5)];
        let r = [p[0].clone(), p[0].clone()];
        let report = compare(&p, &r, None, TOLERANCE, 0.0);
        assert!(!report.agrees());
        assert_eq!(report.duplicates.len(), 1);
    }

    #[test]
    fn values_inside_the_tolerance() {
        let p = [row("30m", "covariance", None, 1.0)];
        let r = [row("30m", "covariance", None, 1.0 + 2e-15)];
        let report = compare(&p, &r, None, 1e-12, 0.0);
        assert!(report.agrees(), "{}", report.text());
        assert!(report.largest > 1e-15 && report.largest < 3e-15);
        // And outside it.
        let report = compare(&p, &r, None, 1e-16, 0.0);
        assert_eq!(report.differences.len(), 1);
        assert_eq!(report.differences[0].field, "value");
    }

    #[test]
    fn the_tolerance_is_stated() {
        let p = [row("30m", "covariance", None, 1.0)];
        let report = compare(&p, &p, None, TOLERANCE, 0.0);
        assert!(
            report
                .text()
                .contains("tolerance: 1e-12 relative; largest difference found: 0e0")
        );
    }

    #[test]
    fn a_figure_against_a_refusal() {
        let p = [row("30m", "covariance", None, 1.0)];
        let r = [refused(p[0].clone(), "too few joint returns")];
        let report = compare(&p, &r, None, 1.0, 0.0);
        assert!(!report.agrees());
        let d = &report.differences[0];
        assert_eq!((d.field.as_str(), d.python.as_str()), ("value", "1.0"));
        assert_eq!(d.rust, "absent (too few joint returns)");
    }

    #[test]
    fn a_different_reason() {
        let p = [refused(
            row("30m", "covariance", None, 1.0),
            "no return for CL",
        )];
        let r = [refused(
            row("30m", "covariance", None, 1.0),
            "no return for GOLD",
        )];
        let report = compare(&p, &r, None, TOLERANCE, 0.0);
        assert_eq!(report.differences.len(), 1);
        let d = &report.differences[0];
        assert_eq!(d.field, "absent");
        assert!(d.python.contains("CL") && d.rust.contains("GOLD"));
    }

    #[test]
    fn params_in_a_different_key_order() {
        let mut p = [row("30m", "covariance", None, 1.0)];
        let mut r = p.clone();
        p[0].params = "{\"lam\": 0.94, \"n\": 59}".into();
        r[0].params = "{\"n\":59,\"lam\":0.94}".into();
        assert!(compare(&p, &r, None, TOLERANCE, 0.0).agrees());
        r[0].params = "{\"n\":60,\"lam\":0.94}".into();
        let report = compare(&p, &r, None, TOLERANCE, 0.0);
        assert_eq!(report.differences[0].field, "params");
    }

    #[test]
    fn one_field_differs() {
        let p = [row("30m", "covariance", None, 1.0)];
        let mut r = p.clone();
        r[0].after_gap = true;
        let report = compare(&p, &r, None, TOLERANCE, 0.0);
        assert!(!report.agrees());
        let text = report.text();
        assert!(text.contains("differs: varcov 30m covariance BTC h=1 asof=1000 — after_gap: python false, rust true"), "{text}");
        assert!(text.contains("the writers differ"));
    }

    #[test]
    fn a_writer_that_computes_more_horizons() {
        let p = [
            row("30m", "covariance", None, 1.0),
            row("1h", "covariance", None, 2.0),
        ];
        let r = [row("30m", "covariance", None, 1.0)];
        let only = ["30m".to_string(), "1d".to_string(), "1w".to_string()];
        let report = compare(&p, &r, Some(&only), TOLERANCE, 0.0);
        assert!(report.agrees(), "{}", report.text());
        assert_eq!(
            (report.left_out, report.python_rows, report.matched),
            (1, 1, 1)
        );
        assert!(report.text().contains("horizons: 30m, 1d, 1w"));
        // Not narrowed, the same row is missing.
        assert_eq!(
            compare(&p, &r, None, TOLERANCE, 0.0)
                .missing_from_rust
                .len(),
            1
        );
    }

    #[test]
    fn a_floor_lets_two_near_zero_figures_agree_and_counts_them() {
        let p = vec![row("30m", "variance", None, 1e-17)];
        let r = vec![row("30m", "variance", None, -2e-17)];
        assert!(!compare(&p, &r, None, TOLERANCE, 0.0).agrees());
        let report = compare(&p, &r, None, TOLERANCE, 1e-12);
        assert!(report.agrees());
        assert_eq!(report.by_floor, 1);
        assert_eq!(report.largest, 0.0);
        assert!(
            report
                .text()
                .contains("floor: 1e-12 absolute; pairs that agreed only by it: 1")
        );
    }

    #[test]
    fn a_floor_does_not_excuse_a_real_difference() {
        let p = vec![row("30m", "variance", None, 1.0)];
        let r = vec![row("30m", "variance", None, 1.001)];
        let report = compare(&p, &r, None, TOLERANCE, 1e-9);
        assert!(!report.agrees());
        assert_eq!(report.by_floor, 0);
    }

    #[test]
    fn a_fitted_measure_is_held_to_its_own_tolerance() {
        let fitted = || {
            Some(Fitted {
                measures: vec!["sigma_1d".to_string()],
                tolerance: 1e-10,
            })
        };
        // The fitted measure 4e-12 apart, a closed-form one 1e-14 apart.
        let python = [
            row("1d", "sigma_1d", None, 1.0),
            row("1d", "vol_term", None, 2.0),
        ];
        let rust = [
            row("1d", "sigma_1d", None, 1.0 + 4e-12),
            row("1d", "vol_term", None, 2.0 + 2e-14),
        ];
        let alone = compare(&python, &rust, None, 1e-12, 0.0);
        assert!(!alone.agrees());
        let report = compare_fitted(&python, &rust, None, 1e-12, 0.0, fitted());
        assert!(report.agrees(), "{}", report.text());
        assert!(report.largest < 2e-14 && report.largest > 0.0);
        assert!((report.largest_fitted - 4e-12).abs() < 1e-15);
        assert!(report.text().contains(
            "fitted tolerance: 1e-10 relative, for sigma_1d; largest difference found: "
        ));
        // It does not excuse a closed-form measure.
        let rust = [
            row("1d", "sigma_1d", None, 1.0),
            row("1d", "vol_term", None, 2.0 + 8e-12),
        ];
        let report = compare_fitted(&python, &rust, None, 1e-12, 0.0, fitted());
        assert_eq!(report.differences.len(), 1);
        assert!(report.differences[0].key.contains("vol_term"));
        // Nor a fitted one past it.
        let rust = [
            row("1d", "sigma_1d", None, 1.0 + 1e-9),
            row("1d", "vol_term", None, 2.0),
        ];
        assert!(!compare_fitted(&python, &rust, None, 1e-12, 0.0, fitted()).agrees());
    }
}
