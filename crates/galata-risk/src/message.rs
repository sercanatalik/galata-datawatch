//! **What is published** (`book-risk`, `risk-limits`, design D5): JSON with a
//! `schema` version, under `risk.book.figures` (one per measurement) and
//! `risk.book.limits` (one per change of a limit's state).

use serde_json::{Value, json};

use crate::book::{Book, Unmeasured};
use crate::limits::State;
use crate::measure::{OptionFigures, Risk};
use crate::nonlinear::{OptionRisk, UsdGreeks};

/// The messages' schema version: 2 carries the basis breakdown, the options'
/// figures and the stablecoins (`extend-book-risk` D6); 3 adds the options'
/// non-linear figures, `option_risk` (`option-risk`, design D8).
pub const SCHEMA: u32 = 3;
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
    option_risk: &OptionRisk,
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
        "net_usd": book.net_usd,
        "factors": factors,
        "unmeasured": reasons(&unmeasured),
        "limits": limits.iter().map(|(n, s)| (n.clone(), state(s))).collect::<serde_json::Map<String, Value>>(),
        "breakdown": breakdown,
        "options": options,
        "stablecoins": stablecoins,
        "option_risk": option_risk_json(option_risk),
        "proxy": "Derive options count by their stated delta, gamma and vega at the Hyperliquid mark of their underlying; gamma and vega losses are a delta-gamma approximation and a stated volatility shock, beside the VaR and not in it",
    })
}

/// A paper account's measurement's subject: `risk.paper.<alias>.figures`,
/// never the book's (`add-strategy-risk`, D4).
pub fn paper_figures(alias: &str) -> String {
    format!("risk.paper.{alias}.figures")
}

/// **A measurement's strategies** (`add-strategy-risk`, D6): each
/// strategy's exposure by factor, its VaR alone and its share of the book's,
/// what no strategy accounts for, the diversification, and why none is
/// stated where none is. Optional and additive under schema 3: a reader that
/// does not know it reads the measurement as before.
pub fn add_strategies(measurement: &mut Value, s: &crate::strategies::Strategies) {
    let row = |r: &crate::strategies::StrategyRisk| {
        json!({
            "strategy": r.strategy,
            "exposure_usd": r.exposure_usd,
            "var_alone_usd": r.var_alone_usd,
            "var_share_usd": r.var_share_usd,
            "share_pct": r.share_pct,
        })
    };
    measurement["strategies"] = json!(s.rows.iter().map(row).collect::<Vec<_>>());
    measurement["unattributed"] = s.unattributed.as_ref().map(row).unwrap_or(Value::Null);
    measurement["diversification_usd"] = json!(s.diversification_usd);
    measurement["strategies_unmeasured"] = reasons(&s.unmeasured);
}

/// **A measurement's sub-books** (`risk-by-book`): each group of accounts'
/// gross, net, VaR alone and share of the book's, and each strategy within
/// it. Optional and additive under schema 3, absent where no group is
/// configured.
pub fn add_books(measurement: &mut Value, b: &crate::books::Books) {
    if b.groups.is_empty() && b.unmeasured.is_empty() {
        return;
    }
    let part = |p: &crate::books::Part| {
        json!({
            "strategy": p.strategy,
            "account": p.account,
            "gross_usd": p.gross_usd,
            "net_usd": p.net_usd,
            "var_alone_usd": p.var_alone_usd,
            "unvalued": p.unvalued,
        })
    };
    let group = |g: &crate::books::GroupRisk| {
        json!({
            "name": g.name,
            "configured": g.configured,
            "accounts": g.accounts,
            "gross_usd": g.gross_usd,
            "net_usd": g.net_usd,
            "exposure_usd": g.exposure_usd,
            "var_alone_usd": g.var_alone_usd,
            "var_share_usd": g.var_share_usd,
            "share_pct": g.share_pct,
            "vega_usd": g.vega_usd,
            "vega_unmeasured": reasons(&g.vega_unmeasured),
            "parts": g.parts.iter().map(part).collect::<Vec<_>>(),
        })
    };
    measurement["books"] = json!(b.groups.iter().map(group).collect::<Vec<_>>());
    measurement["books_unmeasured"] = reasons(&b.unmeasured);
}

fn greeks(g: &UsdGreeks) -> Value {
    json!({"delta": g.delta, "gamma_1pct": g.gamma_1pct, "vega_point": g.vega_point, "theta_day": g.theta_day})
}

/// The options' non-linear figures (design D8): each array of a ladder is
/// aligned to `shocks`.
pub fn option_risk_json(o: &OptionRisk) -> Value {
    json!({
        "shocks": o.shocks,
        "underlyings": o.underlyings.iter().map(|u| json!({
            "factor": u.factor,
            "mark": u.mark,
            "greeks_usd": greeks(&u.greeks),
            "ladder": u.ladder.as_ref().map(|l| json!({
                "spot": l.spot,
                "options_delta_usd": l.options_delta_usd,
                "net_delta_usd": l.net_delta_usd,
                "pnl_usd": l.pnl_usd,
                "gamma_1pct_usd": l.gamma_1pct_usd,
                // The venue's delta $ beside the revalued one at 0 (design D2).
                "options_delta_usd_at_zero_venue": l.venue_delta_usd,
            })),
            "expiries": u.expiries.as_ref().map(|es| es.iter().map(|e| json!({
                "expiry_micros": e.expiry_micros,
                "left_seconds": e.left_seconds,
                "contracts": e.contracts,
                "delta_usd": e.greeks.delta,
                "gamma_1pct_usd": e.greeks.gamma_1pct,
                "vega_point_usd": e.greeks.vega_point,
                "theta_day_usd": e.greeks.theta_day,
            })).collect::<Vec<_>>()),
            "unmeasured": reasons(&u.unmeasured),
        })).collect::<Vec<_>>(),
        "totals_usd": greeks(&o.totals),
        "awaiting_settlement": o.awaiting_settlement.iter().map(|s| json!({"name": s.name, "amount": s.amount})).collect::<Vec<_>>(),
        "discounts": o.discounts.iter().map(|(e, d)| (e.to_string(), json!(d))).collect::<serde_json::Map<String, Value>>(),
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

    fn no_option_risk() -> OptionRisk {
        OptionRisk {
            shocks: vec![-0.1, 0.0, 0.1],
            underlyings: Vec::new(),
            totals: UsdGreeks::default(),
            awaiting_settlement: Vec::new(),
            discounts: BTreeMap::new(),
        }
    }

    #[test]
    fn the_net_exposure_is_published_whether_or_not_the_var_is_measured() {
        let prices: BTreeMap<String, f64> = [("ETH".to_string(), 2_000.0)].into();
        let held = [Holding {
            venue: "hyperliquid".into(),
            account: "acct".into(),
            underlying: Some("ETH".into()),
            instrument: "ETH".into(),
            amount: -2.0,
            ..Default::default()
        }];
        let b = book(&held, &prices, &Assets::default());
        let o = options(&[], &prices, &Assets::default(), None, 5.0);
        // The VaR unmeasured: the net is still there, signed.
        let m = figures(7, "test", &b, &Err(Vec::new()), &o, &no_option_risk(), &[]);
        assert_eq!(m["net_usd"], -4_000.0);
        // Nothing held: zero, not absent.
        let empty = book(&[], &prices, &Assets::default());
        let m = figures(
            7,
            "test",
            &empty,
            &Err(Vec::new()),
            &o,
            &no_option_risk(),
            &[],
        );
        assert_eq!(m["net_usd"], 0.0);
    }

    #[test]
    fn a_book_with_no_options_is_schema_3_with_an_empty_option_risk() {
        let prices: BTreeMap<String, f64> = [("ETH".to_string(), 2_000.0)].into();
        let b = book(&[], &prices, &Assets::default());
        let o = options(&[], &prices, &Assets::default(), None, 5.0);
        let m = figures(7, "test", &b, &Err(Vec::new()), &o, &no_option_risk(), &[]);
        assert_eq!(m["schema"], 3);
        assert_eq!(m["option_risk"]["underlyings"], serde_json::json!([]));
        assert_eq!(
            m["option_risk"]["shocks"],
            serde_json::json!([-0.1, 0.0, 0.1])
        );
    }

    #[test]
    fn schema_3_carries_each_underlyings_option_risk() {
        use crate::nonlinear::{Expiry, Ladder, Settling, Underlying};
        let g = UsdGreeks {
            delta: Some(-1600.0),
            gamma_1pct: Some(-800.0),
            vega_point: Some(-60.0),
            theta_day: Some(85.0),
        };
        let o = OptionRisk {
            underlyings: vec![Underlying {
                factor: "ETH".into(),
                mark: Some(2000.0),
                greeks: g,
                ladder: Some(Ladder {
                    spot: vec![1800.0, 2000.0, 2200.0],
                    options_delta_usd: vec![1.0, 2.0, 3.0],
                    net_delta_usd: vec![4.0, 5.0, 6.0],
                    pnl_usd: vec![-7.0, 0.0, 8.0],
                    gamma_1pct_usd: vec![-9.0, -10.0, -11.0],
                    venue_delta_usd: Some(-1600.0),
                }),
                expiries: Some(vec![Expiry {
                    expiry_micros: 99,
                    left_seconds: 9,
                    contracts: -2.0,
                    greeks: g,
                }]),
                unmeasured: Vec::new(),
            }],
            totals: g,
            awaiting_settlement: vec![Settling {
                name: "derive-xyz/sub1 ETH-20261129-1800-P".into(),
                amount: 3.0,
            }],
            discounts: [(99_i64, 0.9973)].into(),
            ..no_option_risk()
        };
        let prices: BTreeMap<String, f64> = [("ETH".to_string(), 2_000.0)].into();
        let b = book(&[], &prices, &Assets::default());
        let f = options(&[], &prices, &Assets::default(), None, 5.0);
        let m = figures(7, "test", &b, &Err(Vec::new()), &f, &o, &[]);
        let r = &m["option_risk"];
        let shocks = r["shocks"].as_array().unwrap().len();
        let eth = &r["underlyings"][0];
        assert_eq!(eth["greeks_usd"]["gamma_1pct"], -800.0);
        for key in [
            "spot",
            "options_delta_usd",
            "net_delta_usd",
            "pnl_usd",
            "gamma_1pct_usd",
        ] {
            assert_eq!(
                eth["ladder"][key].as_array().unwrap().len(),
                shocks,
                "{key} aligned to shocks"
            );
        }
        assert_eq!(eth["ladder"]["options_delta_usd_at_zero_venue"], -1600.0);
        assert_eq!(eth["expiries"][0]["contracts"], -2.0);
        assert_eq!(eth["expiries"][0]["theta_day_usd"], 85.0);
        assert_eq!(r["totals_usd"]["vega_point"], -60.0);
        assert_eq!(r["awaiting_settlement"][0]["amount"], 3.0);
        assert_eq!(r["discounts"]["99"], 0.9973);
    }

    #[test]
    fn schema_3_still_carries_the_breakdown_the_options_and_the_stablecoins() {
        let h = |instrument: &str, leg: Leg, amount: f64| Holding {
            option: None,
            venue: "derive-xyz".into(),
            account: "sub1".into(),
            underlying: Some(
                match instrument {
                    "ETH-20261225-2000-C" | "ETH-PERP" => "ETH",
                    other => other,
                }
                .into(),
            ),
            instrument: instrument.into(),
            leg,
            amount,
            delta: Some(1.0),
            gamma: Some(0.001),
            vega: Some(2.0),
            theta: None,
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
            ..Risk::default()
        };
        let o = options(&holdings, &prices, &Assets::default(), Some(&risk), 5.0);
        let m = figures(7, "test", &b, &Ok(risk), &o, &no_option_risk(), &[]);
        assert_eq!(m["schema"], 3);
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

    #[test]
    fn a_measurements_strategies_are_an_added_section() {
        let mut m = json!({"schema": 3, "var_99_usd": 1000.0});
        let s = crate::strategies::Strategies {
            rows: vec![crate::strategies::StrategyRisk {
                strategy: "trend".into(),
                exposure_usd: [("BTC".to_string(), 60_000.0)].into(),
                var_alone_usd: 1500.0,
                var_share_usd: 1500.0,
                share_pct: 150.0,
            }],
            unattributed: None,
            diversification_usd: Some(500.0),
            unmeasured: Vec::new(),
        };
        add_strategies(&mut m, &s);
        assert_eq!(m["schema"], 3, "additive: no new schema");
        assert_eq!(m["strategies"][0]["var_share_usd"], 1500.0);
        assert_eq!(m["unattributed"], Value::Null);
        assert_eq!(m["diversification_usd"], 500.0);
        assert_eq!(m["strategies_unmeasured"], json!([]));
    }
}
