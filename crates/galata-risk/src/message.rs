//! **What is published** (`book-risk`, `risk-limits`, design D5): JSON with a
//! `schema` version, under `risk.book.figures` (one per measurement) and
//! `risk.book.limits` (one per change of a limit's state).

use serde_json::{Value, json};

use crate::book::{Book, Unmeasured};
use crate::limits::State;
use crate::measure::{OptionFigures, Risk};

/// The messages' schema version: 2 carries the basis breakdown, the options'
/// figures and the stablecoins (`extend-book-risk` D6).
pub const SCHEMA: u32 = 2;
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
    options: &OptionFigures,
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
    let breakdown: Vec<Value> = book
        .breakdown
        .iter()
        .map(|(f, b)| {
            json!({
                "factor": f,
                "spot_usd": b.spot_usd,
                "perp_usd": b.perp_usd,
                "options_usd": b.options_usd,
                "net_usd": b.net_usd(),
                "legs": b.legs.iter().map(|l| json!({
                    "venue": l.venue, "account": l.account, "instrument": l.instrument,
                    "leg": l.leg.word(), "units": l.units, "usd": l.usd,
                })).collect::<Vec<_>>(),
            })
        })
        .collect();
    let stablecoins: Vec<Value> = book
        .stablecoins
        .iter()
        .map(|s| json!({"venue": s.venue, "account": s.account, "asset": s.asset, "amount": s.amount}))
        .collect();
    let options = json!({
        "gamma_loss_99_usd": options.gamma_loss_99_usd,
        "vega_loss_usd": options.vega_loss_usd,
        "vega_shock_points": options.vega_shock_points,
        "underlyings": options.underlyings.iter().map(|u| json!({
            "factor": u.factor, "gamma": u.gamma, "vega": u.vega,
            "gamma_loss_99_usd": u.gamma_loss_99_usd, "vega_loss_usd": u.vega_loss_usd,
        })).collect::<Vec<_>>(),
        "unmeasured": reasons(&options.unmeasured),
    });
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
        "breakdown": breakdown,
        "options": options,
        "stablecoins": stablecoins,
        "proxy": "Derive options count by their stated delta, gamma and vega at the Hyperliquid mark of their underlying; gamma and vega losses are a delta-gamma approximation and a stated volatility shock, beside the VaR and not in it",
    })
}

/// One change of a limit's state.
pub fn change(measured_at: i64, limit: &str, from: &str, to: &State) -> Value {
    json!({"schema": SCHEMA, "measured_at": measured_at, "limit": limit, "from": from, "to": to.word(), "state": state(to)})
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::assets::Assets;
    use crate::book::{Holding, Leg, book};
    use crate::measure::options;

    #[test]
    fn schema_2_carries_the_breakdown_the_options_and_the_stablecoins() {
        let h = |instrument: &str, leg: Leg, amount: f64| Holding {
            venue: "derive-xyz".into(),
            account: "sub1".into(),
            instrument: instrument.into(),
            leg,
            amount,
            delta: Some(1.0),
            gamma: Some(0.001),
            vega: Some(2.0),
        };
        let holdings = [
            h("ETH-PERP", Leg::Perp, 1.0),
            h("ETH-20261225-2000-C", Leg::Option, -10.0),
            h("USDC", Leg::Spot, 500.0),
        ];
        let prices: BTreeMap<String, f64> = [("ETH".to_string(), 2_000.0)].into();
        let b = book(&holdings, &prices, &Assets::default());
        let risk = Risk {
            var_99_usd: 10.0,
            shares: Vec::new(),
            returns: 100,
            vols: [("ETH".to_string(), 0.03)].into(),
        };
        let o = options(&holdings, &prices, &Assets::default(), Some(&risk), 5.0);
        let m = figures(7, "test", &b, &Ok(risk), &o, &[]);
        assert_eq!(m["schema"], 2);
        let eth = &m["breakdown"][0];
        assert_eq!(eth["factor"], "ETH");
        assert_eq!(eth["perp_usd"], 2_000.0);
        assert_eq!(eth["options_usd"], -20_000.0);
        assert_eq!(eth["net_usd"], -18_000.0);
        assert_eq!(eth["legs"].as_array().unwrap().len(), 2);
        assert_eq!(eth["legs"][1]["leg"], "option");
        assert_eq!(m["stablecoins"][0]["asset"], "USDC");
        assert_eq!(m["stablecoins"][0]["amount"], 500.0);
        assert_eq!(m["options"]["vega_shock_points"], 5.0);
        assert_eq!(m["options"]["vega_loss_usd"], 100.0);
        assert_eq!(m["options"]["underlyings"][0]["factor"], "ETH");
        assert!(m["options"]["gamma_loss_99_usd"].as_f64().unwrap() > 0.0);
        assert_eq!(m["options"]["unmeasured"], serde_json::json!([]));
    }
}
