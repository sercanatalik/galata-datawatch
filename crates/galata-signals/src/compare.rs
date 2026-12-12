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
//! Fitted figures are not accepted this way: those are re-run
//! (`move-signals-to-rust`, design D3).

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
    /// Rows from each writer, of the horizons compared.
    pub python_rows: usize,
    pub rust_rows: usize,
    /// Rows of other horizons: counted, not compared, not missing.
    pub left_out: usize,
    pub matched: usize,
    /// The largest relative difference among matched values.
    pub largest: f64,
    pub missing_from_python: Vec<String>,
    pub missing_from_rust: Vec<String>,
    pub duplicates: Vec<String>,
    pub differences: Vec<Difference>,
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

fn shown<T: std::fmt::Debug>(v: &Option<T>) -> String {
    match v {
        Some(v) => format!("{v:?}"),
        None => "absent".to_string(),
    }
}

/// Where two JSON values first differ, numbers within the tolerance; the
/// largest relative difference met on the way is folded into `largest`.
fn json_differs(
    a: &serde_json::Value,
    b: &serde_json::Value,
    tolerance: f64,
    largest: &mut f64,
    path: &str,
) -> Option<String> {
    use serde_json::Value;
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => {
            let (x, y) = (
                x.as_f64().unwrap_or(f64::NAN),
                y.as_f64().unwrap_or(f64::NAN),
            );
            let d = relative(x, y);
            *largest = largest.max(if d.is_finite() { d } else { 0.0 });
            (d > tolerance).then(|| format!("{path}: {x:?} against {y:?}"))
        }
        (Value::Object(x), Value::Object(y)) => {
            let keys: std::collections::BTreeSet<&String> = x.keys().chain(y.keys()).collect();
            keys.into_iter().find_map(|k| match (x.get(k), y.get(k)) {
                (Some(p), Some(q)) => {
                    json_differs(p, q, tolerance, largest, &format!("{path}.{k}"))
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
                json_differs(p, q, tolerance, largest, &format!("{path}[{k}]"))
            })
        }
        _ => (a != b).then(|| format!("{path}: {a} against {b}")),
    }
}

fn pair(key: &str, python: &Row, rust: &Row, tolerance: f64, report: &mut Report) {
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
                let d = relative(a, b);
                if d.is_finite() {
                    report.largest = report.largest.max(d);
                }
                if d > tolerance {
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
            let mut largest = report.largest;
            if json_differs(&p, &r, tolerance, &mut largest, "params").is_some() {
                differ("params", python.params.clone(), rust.params.clone());
            }
            report.largest = largest;
        }
        // Not JSON on a side: then the text itself must be equal.
        _ if python.params != rust.params => {
            differ("params", python.params.clone(), rust.params.clone())
        }
        _ => {}
    }
}

/// Compare one run's rows from each writer.
pub fn compare(
    python: &[Row],
    rust: &[Row],
    horizons: Option<&[String]>,
    tolerance: f64,
) -> Report {
    let mut report = Report {
        horizons: horizons.map(<[String]>::to_vec),
        tolerance,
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
                pair(&name(k), row, other, tolerance, &mut report);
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
        let report = compare(&p, &r, None, TOLERANCE);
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
        let report = compare(&p, &[], None, TOLERANCE);
        assert!(!report.agrees());
        assert_eq!(
            report.missing_from_rust,
            ["varcov 30m correlation BTC/ETH h=1 asof=1000"]
        );
        let report = compare(&[], &p, None, TOLERANCE);
        assert_eq!(report.missing_from_python.len(), 1);
    }

    #[test]
    fn a_key_held_twice_is_a_duplicate() {
        let p = [row("30m", "covariance", None, 0.5)];
        let r = [p[0].clone(), p[0].clone()];
        let report = compare(&p, &r, None, TOLERANCE);
        assert!(!report.agrees());
        assert_eq!(report.duplicates.len(), 1);
    }

    #[test]
    fn values_inside_the_tolerance() {
        let p = [row("30m", "covariance", None, 1.0)];
        let r = [row("30m", "covariance", None, 1.0 + 2e-15)];
        let report = compare(&p, &r, None, 1e-12);
        assert!(report.agrees(), "{}", report.text());
        assert!(report.largest > 1e-15 && report.largest < 3e-15);
        // And outside it.
        let report = compare(&p, &r, None, 1e-16);
        assert_eq!(report.differences.len(), 1);
        assert_eq!(report.differences[0].field, "value");
    }

    #[test]
    fn the_tolerance_is_stated() {
        let p = [row("30m", "covariance", None, 1.0)];
        let report = compare(&p, &p, None, TOLERANCE);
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
        let report = compare(&p, &r, None, 1.0);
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
        let report = compare(&p, &r, None, TOLERANCE);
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
        assert!(compare(&p, &r, None, TOLERANCE).agrees());
        r[0].params = "{\"n\":60,\"lam\":0.94}".into();
        let report = compare(&p, &r, None, TOLERANCE);
        assert_eq!(report.differences[0].field, "params");
    }

    #[test]
    fn one_field_differs() {
        let p = [row("30m", "covariance", None, 1.0)];
        let mut r = p.clone();
        r[0].after_gap = true;
        let report = compare(&p, &r, None, TOLERANCE);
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
        let report = compare(&p, &r, Some(&only), TOLERANCE);
        assert!(report.agrees(), "{}", report.text());
        assert_eq!(
            (report.left_out, report.python_rows, report.matched),
            (1, 1, 1)
        );
        assert!(report.text().contains("horizons: 30m, 1d, 1w"));
        // Not narrowed, the same row is missing.
        assert_eq!(compare(&p, &r, None, TOLERANCE).missing_from_rust.len(), 1);
    }
}
