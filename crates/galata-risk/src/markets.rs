//! **The book as galata-markets serves it**, and nothing else read: accounts
//! and their positions, prices, daily candles, and galata-risk's own last
//! published states (`book-risk`: read from galata-markets alone).
//!
//! Contract quantities and terms come from bookings. Account state supplies
//! the cross-check, option Greeks, balances, collateral and borrowing.

use std::collections::BTreeMap;

use serde_json::Value;

use crate::book::{Holding, Leg, Unmeasured};
use crate::measure::Daily;

const DAY: i64 = 86_400_000_000;

/// The venue whose options are revalued: the one capture prices them on.
pub const OPTIONS_VENUE: &str = "derive-xyz";

/// galata-markets, as galata-risk's client.
pub struct Markets {
    base: String,
    token: String,
    http: reqwest::Client,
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
    /// The venue's delta per contract, where its pricing states one: a paper
    /// option's delta (`add-strategy-risk`, D5).
    pub delta: Option<f64>,
}

/// An option's contract terms, from its reference data.
#[derive(Debug, Clone, PartialEq)]
pub struct Reference {
    pub strike: f64,
    pub call: bool,
    pub expiry_micros: i64,
}

/// What galata-risk has to tell paper accounts apart by.
pub const PAPER: &str = "paper";

/// The real book's holdings, and each paper account's, by alias.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Books {
    pub real: Vec<Holding>,
    pub paper: BTreeMap<String, Vec<Holding>>,
    /// When each real account's venue greeks (`position_state`) were read,
    /// by (venue, alias); an account with none stated is absent.
    pub greeks_read: BTreeMap<(String, String), i64>,
}

/// When an account's `position_state` set was read, as `now` states it.
fn greeks_read_micros(now: &Value) -> Option<i64> {
    now["kinds"]["position_state"]["read_micros"].as_i64()
}

/// Each strategy's units by factor, or why it cannot be measured.
pub type StrategyUnits = BTreeMap<String, Result<BTreeMap<String, f64>, Vec<Unmeasured>>>;

use galata_wire::booking::{Contract, RiskPosition};

/// Join current Greeks to booked contracts. A stale or incomplete side of
/// the join must never turn a missing exposure into zero.
pub(crate) fn positions(
    venue: &str,
    alias: &str,
    now: &Value,
    mut booked: Vec<RiskPosition>,
) -> Result<Vec<Holding>, String> {
    let mut out = Vec::new();
    for (kind, field) in [("positions", "size"), ("position_state", "amount")] {
        for row in now["kinds"][kind]["rows"].as_array().into_iter().flatten() {
            let invalid = || format!("{venue}/{alias}: invalid {kind} row");
            let size = &row[field];
            let q: galata_wire::Num = size
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| size.to_string())
                .parse()
                .map_err(|_| invalid())?;
            if q.is_zero() {
                continue;
            }
            let ticker = row["ticker"].as_str().ok_or_else(invalid)?;
            let stated = if venue == PAPER {
                row["instrument_venue"].as_str()
            } else {
                Some(venue)
            };
            let mut matches = booked.iter().enumerate().filter(|(_, p)| {
                let id = &p.terms.instrument;
                id.market == ticker
                    && stated.is_none_or(|v| v == id.venue.as_str())
                    && id.dex.as_deref() == row["dex"].as_str()
            });
            let mismatch = || format!("{venue}/{alias}: bookings disagree with {ticker}");
            let (i, p) = matches.next().ok_or_else(mismatch)?;
            if matches.next().is_some()
                || q != p.quantity
                || p.terms.multiplier <= galata_wire::Num::ZERO
                || p.terms.underlying.is_empty()
            {
                return Err(mismatch());
            }
            let RiskPosition { terms, quantity } = booked.swap_remove(i);
            let (leg, option) = match terms.contract {
                Contract::Perpetual => (Leg::Perp, None),
                Contract::Option(o) => (Leg::Option, Some(o)),
                Contract::Spot => (Leg::Spot, None),
            };
            out.push(Holding {
                venue: terms.instrument.venue.to_string(),
                account: alias.into(),
                instrument: ticker.into(),
                underlying: Some(terms.underlying),
                option,
                leg,
                amount: quantity
                    .checked_mul(terms.multiplier)
                    .ok_or_else(invalid)?
                    .to_string()
                    .parse()
                    .map_err(|_| invalid())?,
                delta: if leg == Leg::Option {
                    number(&row["delta"])
                } else {
                    Some(1.0)
                },
                gamma: number(&row["gamma"]),
                vega: number(&row["vega"]),
                theta: number(&row["theta"]),
            });
        }
    }
    if !booked.is_empty() {
        return Err(format!(
            "{venue}/{alias}: booked positions absent from current state"
        ));
    }
    Ok(out)
}

/// `/v1/strategies/{venue}/{alias}`' answer as each strategy's units. A
/// holding the drill-down could not value is a reason only when its units
/// are not known: one it names only for want of a price is valued here at
/// galata-risk's own prices, and an entry with no flag, from a galata-markets
/// before the flag, counts as units not known (`fix-strategy-risk-reasons`,
/// D2). Its `what` already names the venue and account (D3).
fn strategy_units(answer: &Value) -> StrategyUnits {
    let mut out = StrategyUnits::new();
    for s in answer["strategies"].as_array().cloned().unwrap_or_default() {
        let Some(name) = s["strategy"].as_str() else {
            continue;
        };
        let unvalued: Vec<Unmeasured> = s["unvalued"]
            .as_array()
            .cloned()
            .unwrap_or_default()
            .iter()
            .filter(|u| u["units_known"] != true)
            .map(|u| {
                Unmeasured::new(
                    u["what"].as_str().unwrap_or("a holding"),
                    u["why"].as_str().unwrap_or("it cannot be valued"),
                )
            })
            .collect();
        if !unvalued.is_empty() {
            out.insert(name.to_string(), Err(unvalued));
            continue;
        }
        let units = s["exposure"]
            .as_object()
            .map(|by| {
                by.iter()
                    .filter_map(|(f, e)| e["units"].as_f64().map(|u| (f.clone(), u)))
                    .collect()
            })
            .unwrap_or_default();
        out.insert(name.to_string(), Ok(units));
    }
    out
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
                    delta: number(&pricing["delta"]),
                },
            );
        }
    }
    out
}

impl Reference {
    /// The same recorded option terms as used for the position and watchlist.
    pub fn of(h: &Holding) -> Option<Self> {
        let option = h.option.as_ref()?;
        Some(Self {
            strike: option.strike.to_string().parse().ok()?,
            call: option.right == galata_wire::booking::Right::Call,
            expiry_micros: option.expiry_micros,
        })
    }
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

    /// **Every position of every account galata-markets serves, the real
    /// book apart from each paper account** (`add-strategy-risk`, D4): a
    /// paper account, marked paper or under the venue `paper`, never enters
    /// the real book.
    pub async fn books(&self) -> Result<Books, String> {
        let listing = self
            .get("/v1/accounts")
            .await?
            .ok_or("missing account listing")?;
        let mut books = Books::default();
        for account in listing["accounts"]
            .as_array()
            .ok_or("invalid account listing")?
        {
            let (Some(venue), Some(alias)) = (account["venue"].as_str(), account["alias"].as_str())
            else {
                return Err("account without venue or alias".into());
            };
            let paper = account["paper"] == true || venue == PAPER;
            let missing = || format!("missing account data for {venue}/{alias}");
            let now = self
                .get(&format!("/v1/accounts/{venue}/{alias}/now"))
                .await?
                .ok_or_else(missing)?;
            let mut report = self
                .get(&format!("/v1/strategies/{venue}/{alias}/bookings"))
                .await?
                .ok_or_else(missing)?;
            if !now["kinds"].is_object() {
                return Err(missing());
            }
            if !report["incomplete"].is_null() {
                return Err(format!("{venue}/{alias}: {}", report["incomplete"]));
            }
            let booked = serde_json::from_value(report["risk_positions"].take())
                .map_err(|e| format!("{venue}/{alias}: {e}"))?;
            let out = if paper {
                books.paper.entry(alias.into()).or_default()
            } else {
                &mut books.real
            };
            out.extend(positions(venue, alias, &now, booked)?);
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
            if let Some(read) = greeks_read_micros(&now) {
                books
                    .greeks_read
                    .insert((venue.to_string(), alias.to_string()), read);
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
        books.real.sort_by(|a, b| {
            (&a.venue, &a.account, &a.instrument).cmp(&(&b.venue, &b.account, &b.instrument))
        });
        Ok(books)
    }

    /// **Each strategy's signed units of each factor on one account**, as the
    /// drill-down names them (`add-strategy-risk`, D2); a strategy holding
    /// something the drill-down cannot value is its reasons instead.
    pub async fn strategy_units(&self, venue: &str, alias: &str) -> Result<StrategyUnits, String> {
        let answer = self
            .get(&format!("/v1/strategies/{venue}/{alias}"))
            .await?
            .unwrap_or(Value::Null);
        Ok(strategy_units(&answer))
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
pub(crate) mod tests {
    use super::*;
    use serde_json::json;

    pub(crate) fn position(v: &str, t: &str, u: &str, q: &str, option: bool) -> RiskPosition {
        use galata_wire::booking::*;
        let contract = if option {
            Contract::Option(OptionTerms {
                strike: 2200.into(),
                right: Right::Call,
                expiry_micros: 1798185600000000,
            })
        } else {
            Contract::Perpetual
        };
        RiskPosition {
            quantity: q.parse().unwrap(),
            terms: Terms {
                instrument: InstrumentId::new(galata_wire::Venue::new(v).unwrap(), None, t),
                contract,
                underlying: u.into(),
                quote: "USD".into(),
                settlement: "USDC".into(),
                multiplier: 1.into(),
            },
        }
    }

    #[test]
    fn exact_quantities_and_instrument_identity_are_required() {
        let mut p = position("hyperliquid", "BTC", "BTC", "1.0000000000000001", false);
        let now = btc("1");
        assert!(positions("hyperliquid", "acct", &now, vec![p.clone()]).is_err());
        p.quantity = 1.into();
        assert!(positions("derive-xyz", "acct", &now, vec![p.clone()]).is_err());
        p.terms.instrument.dex = Some("xyz".into());
        assert!(positions("hyperliquid", "acct", &now, vec![p]).is_err());
    }

    #[test]
    fn require_exact_booking_and_match_opaque_contracts() {
        let now = btc("1");
        let mut p = position("derive-xyz", "BTC", "ETH", "1", true);
        p.terms.multiplier = 2.into();
        assert!(positions(PAPER, "a", &now, vec![]).is_err());
        assert!(positions(PAPER, "a", &btc("2"), vec![p.clone()]).is_err());
        assert!(positions(PAPER, "a", &btc("0"), vec![p.clone()]).is_err());
        assert!(positions(PAPER, "a", &now, vec![p.clone(), p.clone()]).is_err());
        let h = positions(PAPER, "a", &now, vec![p]).unwrap().pop().unwrap();
        assert_eq!(
            (h.leg, h.amount, h.underlying.as_deref()),
            (Leg::Option, 2., Some("ETH"))
        );
    }

    fn state(row: Value, q: &str, option: bool) -> Holding {
        let p = position(
            "derive-xyz",
            row["ticker"].as_str().unwrap(),
            "ETH",
            q,
            option,
        );
        positions(
            "derive-xyz",
            "sub1",
            &json!({"kinds":{"position_state":{"rows":[row]}}}),
            vec![p],
        )
        .unwrap()
        .pop()
        .unwrap()
    }

    #[test]
    fn a_derive_options_theta_reaches_its_holding() {
        let row = json!({
            "ticker": "ETH-20261225-2200-C", "instrument_type": "option",
            "amount": "-3", "delta": "0.41", "gamma": "0.0012",
            "vega": "2.1", "theta": "-1.75",
        });
        let h = state(row, "-3", true);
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
        let h = state(row, "1.5", false);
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
                mark: Some(61.4),
                delta: Some(0.41),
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
        let mut h = state(json!({"ticker":"opaque","amount":"1"}), "1", true);
        h.option.as_mut().unwrap().right = galata_wire::booking::Right::Put;
        assert_eq!(
            Reference::of(&h),
            Some(Reference {
                strike: 2200.,
                call: false,
                expiry_micros: 1798185600000000
            })
        );
        h.option = None;
        assert_eq!(Reference::of(&h), None);
    }

    #[test]
    fn a_row_with_no_amount_is_no_holding() {
        let row = json!({"ticker": "ETH-PERP", "instrument_type": "perp", "amount": "0"});
        assert!(
            positions(
                "derive-xyz",
                "sub1",
                &json!({"kinds":{"position_state":{"rows":[row]}}}),
                vec![]
            )
            .unwrap()
            .is_empty()
        );
    }

    #[test]
    fn the_venue_greeks_read_time_is_the_position_state_sets() {
        let now = serde_json::json!({"kinds": {
            "position_state": {"read_micros": 1_795_900_000_000_000_i64, "rows": []},
            "margin_state": {"read_micros": 1_795_900_009_000_000_i64, "rows": []},
        }});
        assert_eq!(greeks_read_micros(&now), Some(1_795_900_000_000_000));
        let none = serde_json::json!({"kinds": {"positions": {"read_micros": 1, "rows": []}}});
        assert_eq!(greeks_read_micros(&none), None);
    }

    // ---- add-strategy-risk --------------------------------------------------------

    /// A stand-in galata-markets answering `answer(path)`, at a URL.
    async fn stand_in(answer: fn(&str) -> Option<Value>) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = socket.read(&mut buf).await.unwrap_or(0);
                    let text = String::from_utf8_lossy(&buf[..n]).to_string();
                    let path = text.split(' ').nth(1).unwrap_or("").to_string();
                    let (status, body) = match answer(&path) {
                        Some(v) => (200, v.to_string()),
                        None => (404, r#"{"error":"not held"}"#.to_string()),
                    };
                    let reply = format!(
                        "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = socket.write_all(reply.as_bytes()).await;
                });
            }
        });
        url
    }

    fn btc(size: &str) -> Value {
        json!({"kinds": {"positions": {"rows": [{"ticker": "BTC", "size": size}]}}})
    }

    #[tokio::test]
    async fn a_paper_account_beside_the_real_book_never_enters_it() {
        // As galata-risk's start does: the HTTP client's crypto provider.
        let _ = rustls::crypto::ring::default_provider().install_default();
        let url = stand_in(|path| match path {
            "/v1/accounts" => Some(json!({"accounts": [
                {"venue": "hyperliquid", "alias": "acct", "paper": false},
                {"venue": "paper", "alias": "alpha", "paper": true},
            ]})),
            "/v1/strategies/hyperliquid/acct/bookings" => Some(json!({"risk_positions":[
                position("hyperliquid","BTC","BTC","1",false)
            ]})),
            "/v1/strategies/paper/alpha/bookings" => Some(json!({"risk_positions":[
                position("hyperliquid","BTC","BTC","2",false),
                position("derive-xyz","ETH-20261225-2000-C","ETH","-3",true),
                position("derive-xyz","BTC-PERP","BTC","0.5",false)
            ]})),
            "/v1/accounts/hyperliquid/acct/now" => Some(btc("1")),
            "/v1/accounts/paper/alpha/now" => Some(json!({"kinds": {
                "positions": {"rows": [
                    {"ticker": "BTC", "size": "2"},
                    {"ticker": "ETH-20261225-2000-C", "size": "-3"},
                    {"ticker": "BTC-PERP", "size": "0.5"},
                ]},
                "balances": {"rows": [{"asset": "ETH", "total": "4"}, {"asset": "USDC", "total": "1000"}]},
            }})),
            _ => None,
        })
        .await;
        let books = Markets::new(&url, "token".into()).books().await.unwrap();
        assert_eq!(books.real.len(), 1);
        assert_eq!(
            (books.real[0].account.as_str(), books.real[0].amount),
            ("acct", 1.0)
        );
        let alpha = &books.paper["alpha"];
        let by = |name: &str| alpha.iter().find(|h| h.instrument == name).unwrap();
        // Named as the drill-down names a paper holding.
        assert_eq!(
            (by("BTC").venue.as_str(), by("BTC").leg),
            ("hyperliquid", Leg::Perp)
        );
        let call = by("ETH-20261225-2000-C");
        assert_eq!(
            (call.venue.as_str(), call.leg, call.delta),
            ("derive-xyz", Leg::Option, None)
        );
        let perp = by("BTC-PERP");
        assert_eq!((perp.venue.as_str(), perp.delta), ("derive-xyz", Some(1.0)));
        assert_eq!(
            (by("ETH").venue.as_str(), by("ETH").leg),
            ("paper", Leg::Spot)
        );
        assert_eq!(
            by("USDC").leg,
            Leg::Spot,
            "a stablecoin is listed, named apart by the book"
        );
    }

    #[test]
    fn a_strategys_units_are_read_and_an_unvalued_holding_is_its_reason() {
        let answer = json!({"strategies": [
            {"strategy": "trend", "exposure": {"BTC": {"units": 1.2, "perp": "60000"}}, "unvalued": []},
            {"strategy": "mm", "exposure": {}, "unvalued": [{"what": "derive-xyz/alpha ETH-20261225-2000-C",
                "why": "its venue states no delta for it", "units_known": false}]},
        ]});
        let u = strategy_units(&answer);
        assert_eq!(u["trend"].as_ref().unwrap()["BTC"], 1.2);
        let why = u["mm"].as_ref().unwrap_err();
        assert_eq!(
            why[0].what, "derive-xyz/alpha ETH-20261225-2000-C",
            "the holding named once, as the drill-down names it"
        );
    }

    #[test]
    fn a_holding_named_only_for_want_of_a_price_leaves_its_units_read() {
        let answer = json!({"strategies": [
            {"strategy": "rates", "exposure": {"30Y": {"units": 2.0}, "BTC": {"units": 0.1, "perp": "9000"}},
             "unvalued": [{"what": "hyperliquid/acct xyz:30Y", "why": "no price for its factor 30Y", "units_known": true}]},
        ]});
        let u = strategy_units(&answer);
        let rates = u["rates"]
            .as_ref()
            .expect("measured at galata-risk's prices");
        assert_eq!((rates["30Y"], rates["BTC"]), (2.0, 0.1));
    }

    #[test]
    fn an_entry_without_the_flag_is_still_a_reason() {
        let answer = json!({"strategies": [
            {"strategy": "rates", "exposure": {"30Y": {"units": 2.0}},
             "unvalued": [{"what": "hyperliquid/acct xyz:30Y", "why": "no price for its factor 30Y"}]},
        ]});
        let u = strategy_units(&answer);
        assert_eq!(
            u["rates"].as_ref().unwrap_err()[0].why,
            "no price for its factor 30Y"
        );
    }

    /// The live case (`fix-strategy-risk-reasons`): the drill-down lacks a
    /// price the book has. Synthetic figures.
    #[test]
    fn a_price_only_miss_is_measured_at_the_books_prices_and_shares_sum() {
        use crate::assets::Assets;
        use crate::book::book;
        use crate::measure::Risk;
        use crate::strategies::{Units, add, measure};
        use galata_quant::var;
        let perp = |instrument: &str, amount: f64| Holding {
            venue: "hyperliquid".into(),
            account: "acct".into(),
            underlying: Some(
                if instrument == "xyz:30Y" {
                    "30Y"
                } else {
                    instrument
                }
                .into(),
            ),
            instrument: instrument.into(),
            leg: Leg::Perp,
            amount,
            ..Default::default()
        };
        let answer = json!({"strategies": [
            {"strategy": "rates", "exposure": {"30Y": {"units": 2.0}},
             "unvalued": [{"what": "hyperliquid/acct xyz:30Y", "why": "no price for its factor 30Y", "units_known": true}]},
            {"strategy": "trend", "exposure": {"BTC": {"units": 0.1, "perp": "5000"}}, "unvalued": []},
        ]});
        let mut units = Units::new();
        add(&mut units, strategy_units(&answer));

        // The book holds and prices both factors.
        let prices: BTreeMap<String, f64> =
            [("30Y".to_string(), 100.0), ("BTC".to_string(), 50_000.0)].into();
        let b = book(
            &[perp("xyz:30Y", 2.0), perp("BTC", 0.1)],
            &prices,
            &Assets::default(),
        );
        assert!(b.unmeasured.is_empty(), "{:?}", b.unmeasured);
        let factors: Vec<String> = b.exposures.keys().cloned().collect();
        let sigma = nalgebra::DMatrix::from_row_slice(2, 2, &[0.0004, 0.00005, 0.00005, 0.0001]);
        let w: Vec<f64> = factors.iter().map(|f| b.exposures[f]).collect();
        let risk = Ok(Risk {
            var_99_usd: var::parametric(&sigma, &w, var::Z99).unwrap(),
            factors,
            sigma,
            ..Risk::default()
        });
        let s = measure(&b, &risk, &prices, &units);
        assert!(s.unmeasured.is_empty(), "{:?}", s.unmeasured);
        assert_eq!(s.rows.len(), 2);
        let var = risk.as_ref().unwrap().var_99_usd;
        let sum: f64 = s.rows.iter().map(|r| r.var_share_usd).sum();
        assert!((sum - var).abs() < 1e-6 * var, "{sum} != {var}");
        assert!(s.rows.iter().all(|r| r.var_alone_usd > 0.0));

        // A book that does not value 30Y still names the strategy.
        let btc_only: BTreeMap<String, f64> = [("BTC".to_string(), 50_000.0)].into();
        let b = book(&[perp("BTC", 0.1)], &btc_only, &Assets::default());
        let sigma = nalgebra::DMatrix::from_element(1, 1, 0.0004);
        let risk = Ok(Risk {
            var_99_usd: var::parametric(&sigma, &[b.exposures["BTC"]], var::Z99).unwrap(),
            factors: vec!["BTC".into()],
            sigma,
            ..Risk::default()
        });
        let s = measure(&b, &risk, &btc_only, &units);
        assert!(s.rows.is_empty());
        assert_eq!(s.unmeasured[0].what, "rates");
        assert_eq!(
            s.unmeasured[0].why,
            "it holds 30Y, which the book does not value"
        );
    }
}
