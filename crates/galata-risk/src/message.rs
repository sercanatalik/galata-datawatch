//! **What is published** (`book-risk`, `risk-limits`, design D5): JSON with a
//! `schema` version, under `risk.book.figures` (one per measurement) and
//! `risk.book.limits` (one per change of a limit's state).

use serde_json::{Value, json};

use crate::book::{Book, Unmeasured};
use crate::limits::State;
use crate::measure::Risk;

/// The messages' schema version.
pub const SCHEMA: u32 = 1;
/// One measurement.
pub const FIGURES: &str = "risk.book.figures";
/// One change of a limit's state.
pub const LIMITS: &str = "risk.book.limits";

fn reasons(r: &[Unmeasured]) -> Value {
    Value::Array(
        r.iter()
            .map(|u| json!({"what": u.what, "why": u.why}))
            .collect(),
    )
}

/// A limit's state as published.
pub fn state(s: &State) -> Value {
    match s {
        State::NotSet => json!({"state": "not_set"}),
        State::Within { figure, limit } => {
            json!({"state": "within", "figure": figure, "limit": limit})
        }
        State::Breached { figure, limit } => {
            json!({"state": "breached", "figure": figure, "limit": limit})
        }
        State::Unmeasured { limit, reasons: r } => {
            json!({"state": "unmeasured", "limit": limit, "reasons": reasons(r)})
        }
    }
}

/// One measurement: the book, its VaR figures or why there are none, and
/// every limit's state.
pub fn figures(
    measured_at: i64,
    code: &str,
    book: &Book,
    risk: &Result<Risk, Vec<Unmeasured>>,
    limits: &[(String, State)],
) -> Value {
    let factors: Vec<Value> = match risk {
        Ok(r) => r
            .shares
            .iter()
            .map(|s| json!({"factor": s.factor, "exposure_usd": s.exposure_usd, "component_var_usd": s.component_usd, "share_pct": s.share_pct}))
            .collect(),
        Err(_) => book.exposures.iter().map(|(f, e)| json!({"factor": f, "exposure_usd": e})).collect(),
    };
    let mut unmeasured: Vec<Unmeasured> = book.unmeasured.clone();
    if let Err(r) = risk {
        unmeasured.extend(r.iter().cloned());
    }
    json!({
        "schema": SCHEMA,
        "measured_at": measured_at,
        "code": code,
        "var_99_usd": risk.as_ref().ok().map(|r| r.var_99_usd),
        "returns": risk.as_ref().ok().map(|r| r.returns),
        "gross_usd": book.gross_usd,
        "factors": factors,
        "unmeasured": reasons(&unmeasured),
        "limits": limits.iter().map(|(n, s)| (n.clone(), state(s))).collect::<serde_json::Map<String, Value>>(),
        "proxy": "Derive options count by their stated delta at the Hyperliquid mark of their underlying",
    })
}

/// One change of a limit's state.
pub fn change(measured_at: i64, limit: &str, from: &str, to: &State) -> Value {
    json!({"schema": SCHEMA, "measured_at": measured_at, "limit": limit, "from": from, "to": to.word(), "state": state(to)})
}
