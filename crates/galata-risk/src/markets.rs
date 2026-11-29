//! **The book as galata-markets serves it**, and nothing else read: accounts
//! and their positions, prices, daily candles, and galata-risk's own last
//! published states (`book-risk`: read from galata-markets alone).
//!
//! Holdings are read from every account's newest state, on whatever venue
//! serves them: `positions` rows (a signed `size` of a ticker, Hyperliquid's
//! shape), `position_state` rows (an `amount` of an instrument with the
//! venue's greeks, Derive's), `balances` and `collateral` rows (a token held),
//! and `borrow_lend` rows (a token borrowed, named and not counted).

use std::collections::BTreeMap;

use serde_json::Value;

use crate::book::{Holding, Leg};
use crate::measure::Daily;

const DAY: i64 = 86_400_000_000;

/// The venue whose options are revalued: the one capture prices them on.
pub const OPTIONS_VENUE: &str = "derive-xyz";

/// galata-markets, as galata-risk's client.
pub struct Markets {
    base: String,
    token: String,
    http: reqwest::Client,
    /// Options' reference data, kept once read.
    references: std::sync::Mutex<BTreeMap<String, Reference>>,
}

/// An option's newest pricing and mark, as capture serves them.
#[derive(Debug, Clone, PartialEq)]
pub struct OptionQuote {
    /// Implied volatility at the mark, a fraction per year.
    pub iv: f64,
    /// The forward the venue priced against.
    pub forward: f64,
    /// When the pricing was recorded, micros.
    pub at_micros: i64,
    /// The venue's mark per unit, where served.
    pub mark: Option<f64>,
}

/// An option's contract terms, from its reference data.
#[derive(Debug, Clone, PartialEq)]
pub struct Reference {
    pub strike: f64,
    pub call: bool,
    pub expiry_micros: i64,
}

/// `/v1/prices`' answer as each option's quote; an option without both an
/// IV and a forward has no quote.
fn option_quotes(answer: &Value) -> BTreeMap<String, OptionQuote> {
    let mut out = BTreeMap::new();
    if let Some(prices) = answer["prices"].as_object() {
        for (ticker, p) in prices {
            let pricing = &p["pricing"];
            let (Some(iv), Some(forward), Some(at_micros)) = (
                number(&pricing["iv"]),
                number(&pricing["forward"]),
                pricing["at_micros"].as_i64(),
            ) else {
                continue;
            };
            out.insert(
                ticker.clone(),
                OptionQuote {
                    iv,
                    forward,
                    at_micros,
                    mark: number(&p["mark"]["value"]),
                },
            );
        }
    }
    out
}

/// `/v1/instruments/{venue}/{ticker}`'s answer as an option's terms; `None`
/// unless it states a strike, a right and an expiry time.
fn reference(view: &Value) -> Option<Reference> {
    let r = &view["reference"];
    Some(Reference {
        strike: number(&r["strike"])?,
        call: match r["right"].as_str()? {
            "call" => true,
            "put" => false,
            _ => return None,
        },
        expiry_micros: r["expiry_micros"].as_i64()?,
    })
}

fn number(v: &Value) -> Option<f64> {
    v.as_f64()
        .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
}

/// A `position_state` row (Derive's shape: an `amount` of an instrument with
/// the venue's greeks) as a holding; `None` for a row with no amount.
fn position_state(venue: &str, alias: &str, row: &Value) -> Option<Holding> {
    let name = row["ticker"].as_str()?;
    let amount = number(&row["amount"]).filter(|a| *a != 0.0)?;
    let leg = match row["instrument_type"].as_str() {
        Some("perp") => Leg::Perp,
        Some("option") => Leg::Option,
        _ => Leg::Spot,
    };
    Some(Holding {
        venue: venue.into(),
        account: alias.into(),
        instrument: name.into(),
        leg,
        amount,
        delta: number(&row["delta"]),
        gamma: number(&row["gamma"]),
        vega: number(&row["vega"]),
        theta: number(&row["theta"]),
    })
}

impl Markets {
    /// A client of the service at `base` (`http://host:8780`) with its token.
    pub fn new(base: &str, token: String) -> Markets {
        // galata-markets is reached over plain HTTP on the tailnet, and the
        // container holds no certificate store: loading one would refuse the
        // start (measured 2026-11-28, "No CA certificates were loaded").
        let http = reqwest::Client::builder()
            .tls_certs_only(Vec::new())
            .build()
            .expect("a client with no certificates to load builds");
        Markets {
            base: base.trim_end_matches('/').to_string(),
            token,
            http,
            references: std::sync::Mutex::new(BTreeMap::new()),
        }
    }

    async fn get(&self, path: &str) -> Result<Option<Value>, String> {
        let response = self
            .http
            .get(format!("{}{path}", self.base))
            .bearer_auth(&self.token)
            .timeout(std::time::Duration::from_secs(30))
            .send()
            .await
            .map_err(|e| format!("galata-markets {path}: {e}"))?;
        if response.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !response.status().is_success() {
            return Err(format!("galata-markets {path}: {}", response.status()));
        }
        response
            .json()
            .await
            .map(Some)
            .map_err(|e| format!("galata-markets {path}: {e}"))
    }

    /// Every position of every account galata-markets serves.
    pub async fn holdings(&self) -> Result<Vec<Holding>, String> {
        let listing = self.get("/v1/accounts").await?.unwrap_or(Value::Null);
        let mut out = Vec::new();
        for account in listing["accounts"].as_array().cloned().unwrap_or_default() {
            let (Some(venue), Some(alias)) = (account["venue"].as_str(), account["alias"].as_str())
            else {
                continue;
            };
            let Some(now) = self
                .get(&format!("/v1/accounts/{venue}/{alias}/now"))
                .await?
            else {
                continue;
            };
            let rows = |kind: &str| {
                now["kinds"][kind]["rows"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default()
            };
            let held = |instrument: &str, leg: Leg, amount: f64| Holding {
                venue: venue.into(),
                account: alias.into(),
                instrument: instrument.into(),
                leg,
                amount,
                ..Default::default()
            };
            for row in rows("positions") {
                if let (Some(ticker), Some(size)) = (row["ticker"].as_str(), number(&row["size"]))
                    && size != 0.0
                {
                    out.push(held(ticker, Leg::Perp, size));
                }
            }
            out.extend(
                rows("position_state")
                    .iter()
                    .filter_map(|row| position_state(venue, alias, row)),
            );
            // Spot balances (Hyperliquid) and collateral (Derive): the token
            // held, `total` including what is supplied to lending
            // (extend-book-risk D2, measured 2026-11-29).
            for (kind, field) in [("balances", "total"), ("collateral", "amount")] {
                for row in rows(kind) {
                    if let (Some(asset), Some(amount)) =
                        (row["asset"].as_str(), number(&row[field]))
                        && amount != 0.0
                    {
                        out.push(held(asset, Leg::Spot, amount));
                    }
                }
            }
            // A borrow is named, not counted, until its statement is measured.
            for row in rows("borrow_lend") {
                if let (Some(token), Some(value)) =
                    (row["token"].as_str(), number(&row["borrow_value"]))
                    && value != 0.0
                {
                    out.push(held(token, Leg::Borrow, value));
                }
            }
        }
        out.sort_by(|a, b| {
            (&a.venue, &a.account, &a.instrument).cmp(&(&b.venue, &b.account, &b.instrument))
        });
        Ok(out)
    }

    /// Each factor's latest price on Hyperliquid, the market that carries its
    /// history; a factor with none is left out, and the book says so.
    pub async fn prices(&self, factors: &[String]) -> Result<BTreeMap<String, f64>, String> {
        if factors.is_empty() {
            return Ok(BTreeMap::new());
        }
        let answer = self
            .get(&format!(
                "/v1/prices?venue=hyperliquid&tickers={}",
                factors.join(",")
            ))
            .await?
            .unwrap_or(Value::Null);
        let mut out = BTreeMap::new();
        if let Some(prices) = answer["prices"].as_object() {
            for (ticker, p) in prices {
                if let Some(v) = number(&p["price"]["value"]) {
                    out.insert(ticker.clone(), v);
                }
            }
        }
        Ok(out)
    }

    /// A factor's closed daily bars over the `days` before `now`.
    pub async fn daily(&self, factor: &str, now: i64, days: i64) -> Result<Vec<Daily>, String> {
        let from = now - now.rem_euclid(DAY) - days * DAY;
        let answer = self
            .get(&format!("/v1/candles?venue=hyperliquid&ticker={factor}&period=1d&from={from}&to={now}&format=json"))
            .await?
            .unwrap_or(Value::Null);
        let mut out: Vec<Daily> = answer["bars"]
            .as_array()
            .cloned()
            .unwrap_or_default()
            .iter()
            .filter_map(|b| {
                Some(Daily {
                    start: b["start_micros"].as_i64()?,
                    close: number(&b["close"])?,
                })
            })
            .filter(|d| d.start + DAY <= now)
            .collect();
        out.sort_by_key(|d| d.start);
        Ok(out)
    }

    /// Each option's newest pricing and mark, as capture serves them: one
    /// question for every option held (`option-risk`, design D4). An option
    /// capture does not serve is absent.
    pub async fn option_quotes(
        &self,
        tickers: &[String],
    ) -> Result<BTreeMap<String, OptionQuote>, String> {
        if tickers.is_empty() {
            return Ok(BTreeMap::new());
        }
        let answer = self
            .get(&format!(
                "/v1/prices?venue={OPTIONS_VENUE}&tickers={}",
                tickers.join(",")
            ))
            .await?
            .unwrap_or(Value::Null);
        Ok(option_quotes(&answer))
    }

    /// An option's strike, right and expiry time, as its reference data
    /// states them; read once per instrument per process (they do not
    /// change). `None` while capture has recorded no reference for it.
    pub async fn reference(&self, ticker: &str) -> Result<Option<Reference>, String> {
        if let Some(r) = self.references.lock().expect("unpoisoned").get(ticker) {
            return Ok(Some(r.clone()));
        }
        let Some(view) = self
            .get(&format!("/v1/instruments/{OPTIONS_VENUE}/{ticker}"))
            .await?
        else {
            return Ok(None);
        };
        let found = reference(&view);
        if let Some(r) = &found {
            self.references
                .lock()
                .expect("unpoisoned")
                .insert(ticker.to_string(), r.clone());
        }
        Ok(found)
    }

    /// Add an option to the shared watchlist (`option-risk`, design D7).
    pub async fn watch(&self, ask: Value) -> Result<crate::follow::Added, String> {
        let response = self
            .http
            .post(format!("{}/v1/watchlist", self.base))
            .bearer_auth(&self.token)
            .json(&ask)
            .timeout(std::time::Duration::from_secs(30))
            .send()
            .await
            .map_err(|e| format!("galata-markets /v1/watchlist: {e}"))?;
        let status = response.status().as_u16();
        let text = response.text().await.unwrap_or_default();
        let body = serde_json::from_str(&text).unwrap_or(Value::String(text));
        crate::follow::added(status, &body)
    }

    /// galata-risk's own last published limit states: `(limit, state)`.
    pub async fn last_states(&self) -> Result<Vec<(String, String)>, String> {
        let Some(answer) = self.get("/v1/risk").await? else {
            return Ok(Vec::new());
        };
        Ok(answer["measurement"]["limits"]
            .as_object()
            .map(|m| {
                m.iter()
                    .filter_map(|(k, v)| Some((k.clone(), v["state"].as_str()?.to_string())))
                    .collect()
            })
            .unwrap_or_default())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_derive_options_theta_reaches_its_holding() {
        let row = json!({
            "ticker": "ETH-20261225-2200-C", "instrument_type": "option",
            "amount": "-3", "delta": "0.41", "gamma": "0.0012",
            "vega": "2.1", "theta": "-1.75",
        });
        let h = position_state("derive-xyz", "sub1", &row).unwrap();
        assert_eq!(h.leg, Leg::Option);
        assert_eq!(h.amount, -3.0);
        assert_eq!(h.theta, Some(-1.75));
        assert_eq!(
            (h.delta, h.gamma, h.vega),
            (Some(0.41), Some(0.0012), Some(2.1))
        );
    }

    #[test]
    fn a_row_without_a_theta_leaves_it_absent() {
        let row =
            json!({"ticker": "ETH-PERP", "instrument_type": "perp", "amount": 1.5, "delta": 1});
        let h = position_state("derive-xyz", "sub1", &row).unwrap();
        assert_eq!(h.leg, Leg::Perp);
        assert_eq!(h.theta, None);
    }

    #[test]
    fn an_options_quote_is_its_pricing_and_mark() {
        let answer = json!({"venue": "derive-xyz", "prices": {
            "ETH-20261225-2200-C": {
                "price": null, "mid": null,
                "mark": {"value": "61.4", "at_micros": 1_795_900_000_000_000_i64},
                "pricing": {"iv": "0.63408", "forward": "2011.5", "delta": "0.41",
                            "at_micros": 1_795_900_000_500_000_i64},
            },
            "ETH-20261225-2400-C": {"price": null, "mid": null, "mark": null},
        }});
        let q = option_quotes(&answer);
        assert_eq!(q.len(), 1, "an option without pricing has no quote");
        assert_eq!(
            q["ETH-20261225-2200-C"],
            OptionQuote {
                iv: 0.63408,
                forward: 2011.5,
                at_micros: 1_795_900_000_500_000,
                mark: Some(61.4)
            }
        );
    }

    #[test]
    fn an_option_absent_from_prices_has_no_quote() {
        let answer =
            json!({"venue": "derive-xyz", "prices": {}, "absent": ["ETH-20261225-2200-C"]});
        assert!(option_quotes(&answer).is_empty());
        assert!(option_quotes(&Value::Null).is_empty());
    }

    #[test]
    fn an_options_reference_is_its_strike_right_and_expiry() {
        let view = json!({"venue": "derive-xyz", "ticker": "ETH-20261225-2200-P", "reference": {
            "contract_type": "option", "strike": "2200", "right": "put",
            "expiry_micros": 1_798_185_600_000_000_i64,
        }});
        assert_eq!(
            reference(&view),
            Some(Reference {
                strike: 2200.0,
                call: false,
                expiry_micros: 1_798_185_600_000_000
            })
        );
        let perp = json!({"reference": {"contract_type": "perpetual"}});
        assert_eq!(reference(&perp), None);
    }

    #[test]
    fn a_row_with_no_amount_is_no_holding() {
        let row = json!({"ticker": "ETH-PERP", "instrument_type": "perp", "amount": "0"});
        assert_eq!(position_state("derive-xyz", "sub1", &row), None);
    }
}
