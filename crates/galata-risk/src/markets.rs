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

/// galata-markets, as galata-risk's client.
pub struct Markets {
    base: String,
    token: String,
    http: reqwest::Client,
}

fn number(v: &Value) -> Option<f64> {
    v.as_f64()
        .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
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
            for row in rows("position_state") {
                if let (Some(name), Some(amount)) = (row["ticker"].as_str(), number(&row["amount"]))
                    && amount != 0.0
                {
                    let leg = match row["instrument_type"].as_str() {
                        Some("perp") => Leg::Perp,
                        Some("option") => Leg::Option,
                        _ => Leg::Spot,
                    };
                    out.push(Holding {
                        delta: number(&row["delta"]),
                        gamma: number(&row["gamma"]),
                        vega: number(&row["vega"]),
                        ..held(name, leg, amount)
                    });
                }
            }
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
