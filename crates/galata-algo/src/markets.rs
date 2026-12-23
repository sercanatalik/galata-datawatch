//! **galata-markets, as an algo reaches it**: its orders on its paper
//! account, the newest signals, and its instruments' terms. Nothing else is
//! granted to it.
//!
//! A send that gets no answer is sent again with the same client id, and
//! galata-markets answers the second as a repeat of the first: an order is
//! placed once however often it is sent.

use std::collections::BTreeMap;
use std::time::Duration;

use reqwest::StatusCode;
use serde_json::{Value, json};

use crate::algo::{Intent, Order, Pricing, SignalAsk, SignalRow, TimeInForce};

/// How often a send with no answer is tried in all.
pub const TRIES: u32 = 3;

/// How long one request may take.
const TIMEOUT: Duration = Duration::from_secs(20);

/// How long an instrument's terms may take: galata-markets reads them from
/// its tape, which for a busy instrument takes longer than [`TIMEOUT`].
const TERMS_TIMEOUT: Duration = Duration::from_secs(60);

/// What galata-markets answered a send.
#[derive(Debug, Clone, PartialEq)]
pub enum Answer {
    /// Accepted and handed to the paper order stream.
    Accepted {
        /// A repeat of a send it had already accepted.
        duplicate: bool,
    },
    /// Refused, with its reason.
    Refused {
        /// The status it answered with.
        status: u16,
        /// Its reason.
        reason: String,
    },
}

/// **An algo's client of galata-markets.**
#[derive(Clone)]
pub struct Markets {
    base: String,
    token: String,
    http: reqwest::Client,
}

impl std::fmt::Debug for Markets {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Markets")
            .field("base", &self.base)
            .finish_non_exhaustive()
    }
}

impl Markets {
    /// galata-markets at `base`, as the algo whose token this is.
    pub fn new(base: &str, token: &str) -> Result<Markets, String> {
        // The workspace's reqwest brings no crypto provider; ring's, once.
        let _ = rustls::crypto::ring::default_provider().install_default();
        // galata-markets is plain HTTP on the tailnet: no certificate is
        // needed, and an image with none must still build a client, as
        // galata-risk's does.
        let http = reqwest::Client::builder()
            .tls_certs_only(Vec::new())
            .timeout(TIMEOUT)
            .build()
            .map_err(|e| format!("an HTTP client could not be made: {e}"))?;
        Ok(Markets {
            base: base.trim_end_matches('/').to_string(),
            token: token.to_string(),
            http,
        })
    }

    fn request(&self, method: reqwest::Method, path: &str) -> reqwest::RequestBuilder {
        self.http
            .request(method, format!("{}{path}", self.base))
            .bearer_auth(&self.token)
    }

    /// Read this token's last verified controller recovery. A missing snapshot
    /// does not authorize submitting a replacement order.
    pub async fn recovered_controllers(
        &self,
        venue: &str,
        alias: &str,
    ) -> Result<Option<galata_wire::execution::RecoveredControllers>, String> {
        let venue = galata_wire::Venue::new(venue).map_err(|e| e.to_string())?;
        let alias = galata_wire::Account::new(alias).map_err(|e| e.to_string())?;
        let answer = self
            .request(
                reqwest::Method::GET,
                &format!("/v1/exec/{venue}/{alias}/recovered-controllers"),
            )
            .send()
            .await
            .map_err(|e| e.to_string())?;
        if answer.status() == StatusCode::NO_CONTENT {
            return Ok(None);
        }
        let report = answer
            .error_for_status()
            .map_err(|e| e.to_string())?
            .json::<galata_wire::execution::RecoveredControllers>()
            .await
            .map_err(|e| e.to_string())?;
        if !report.matches_assignment(
            venue.as_str(),
            alias.as_str(),
            &report.strategy,
            report.number,
        ) {
            return Err("invalid recovered controller scope".into());
        }
        Ok(Some(report))
    }

    /// **Ask galata-markets to follow an option for the algo `name`**
    /// (`add-derive-algo-execution`): `Ok` once it is on the watchlist,
    /// added now or already; else galata-markets' reason.
    pub async fn follow(&self, name: &str, venue: &str, ticker: &str) -> Result<(), String> {
        let answer = self
            .request(reqwest::Method::POST, &format!("/v1/algos/{name}/follow"))
            .json(&serde_json::json!({ "venue": venue, "ticker": ticker }))
            .send()
            .await
            .map_err(|e| format!("galata-markets did not answer the follow: {e}"))?;
        let status = answer.status();
        if status.is_success() {
            return Ok(());
        }
        let body: Value = answer.json().await.unwrap_or_default();
        Err(body["error"]
            .as_str()
            .map(str::to_string)
            .unwrap_or_else(|| format!("galata-markets answered {status} to the follow")))
    }

    /// **The options each of the algo's chains admits now**, by chain
    /// `(venue, underlying)`, as galata-markets reads the venues' listings.
    pub async fn chains(
        &self,
        name: &str,
    ) -> Result<BTreeMap<(String, String), Vec<crate::algo::ListedOption>>, String> {
        let answer = self
            .request(reqwest::Method::GET, &format!("/v1/algos/{name}/chains"))
            .send()
            .await
            .map_err(|e| format!("galata-markets did not answer for the chains: {e}"))?;
        let status = answer.status();
        if !status.is_success() {
            return Err(format!("galata-markets answered {status} for the chains"));
        }
        let body: Value = answer.json().await.map_err(|e| e.to_string())?;
        let mut out = BTreeMap::new();
        for chain in body["chains"].as_array().into_iter().flatten() {
            let (Some(venue), Some(underlying)) =
                (chain["venue"].as_str(), chain["underlying"].as_str())
            else {
                continue;
            };
            let options: Vec<crate::algo::ListedOption> =
                serde_json::from_value(chain["options"].clone())
                    .map_err(|e| format!("the chains could not be read: {e}"))?;
            out.insert((venue.to_string(), underlying.to_string()), options);
        }
        Ok(out)
    }

    /// **Whether galata-markets takes this token**: refused by name where it
    /// does not, so a runner never runs as nobody.
    pub async fn check_token(&self) -> Result<(), String> {
        let answer = self
            .request(reqwest::Method::GET, "/v1/signals/latest")
            .query(&[("signal", "-"), ("horizon", "-")])
            .send()
            .await
            .map_err(|e| format!("galata-markets at {} did not answer: {e}", self.base))?;
        if answer.status() == StatusCode::UNAUTHORIZED {
            return Err(
                "galata-markets refused this algo's token: its record holds another digest, or \
                 none"
                    .into(),
            );
        }
        Ok(())
    }

    /// **Send one intent** on `alias` under `strategy`, tried again on no
    /// answer with the same body.
    pub async fn send(
        &self,
        venue: &str,
        alias: &str,
        strategy: &str,
        intent: &Intent,
    ) -> Result<Answer, String> {
        if venue != galata_broker::PAPER_VENUE
            && let Intent::Place { order, .. } = intent
            && order.pricing == Pricing::Market
        {
            // The venue takes a limit alone: a market order is a limit at its
            // worst price, which the algo states.
            return Ok(Answer::Refused {
                status: 422,
                reason: "a market order on a real account names its worst price: send a limit, \
                         ioc"
                .into(),
            });
        }
        let mut last = String::new();
        for attempt in 0..TRIES {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(500 * u64::from(attempt))).await;
            }
            match self.send_once(venue, alias, strategy, intent).await {
                Ok(answer) => return Ok(answer),
                Err(e) => last = e,
            }
        }
        Err(format!(
            "galata-markets did not answer {TRIES} tries: {last}"
        ))
    }

    async fn send_once(
        &self,
        venue: &str,
        alias: &str,
        strategy: &str,
        intent: &Intent,
    ) -> Result<Answer, String> {
        let real = venue != galata_broker::PAPER_VENUE;
        let orders = if real {
            format!("/v1/exec/{venue}/{alias}/orders")
        } else {
            format!("/v1/paper/accounts/{alias}/orders")
        };
        let request = match intent {
            Intent::Place {
                client_order_id,
                order,
            } => self.request(reqwest::Method::POST, &orders).json(&if real {
                exec_body(client_order_id, order, strategy)
            } else {
                order_body(client_order_id, order, strategy)
            }),
            Intent::Amend {
                client_order_id,
                price,
                size,
            } => self
                .request(
                    reqwest::Method::PATCH,
                    &format!("{orders}/{client_order_id}"),
                )
                .json(&json!({
                    "price": price.map(|p| p.to_string()),
                    "size": size.map(|s| s.to_string()),
                })),
            Intent::Cancel { client_order_id } => self.request(
                reqwest::Method::DELETE,
                &format!("{orders}/{client_order_id}"),
            ),
            Intent::CancelAll => self.request(reqwest::Method::DELETE, &orders),
        };
        let response = request.send().await.map_err(|e| e.to_string())?;
        let status = response.status();
        let body: Value = response.json().await.unwrap_or(Value::Null);
        // No answer from the broker behind it: worth asking again.
        if status == StatusCode::SERVICE_UNAVAILABLE {
            return Err(reason(&body, status));
        }
        if status.is_success() {
            return Ok(Answer::Accepted {
                duplicate: body["duplicate"].as_bool().unwrap_or(false),
            });
        }
        Ok(Answer::Refused {
            status: status.as_u16(),
            reason: reason(&body, status),
        })
    }

    /// **The newest rows of one signal**; none where it has none.
    pub async fn signals(&self, ask: &SignalAsk) -> Result<Vec<SignalRow>, String> {
        let mut query = vec![
            ("signal", ask.signal.clone()),
            ("horizon", ask.horizon.clone()),
        ];
        if let Some(m) = &ask.measure {
            query.push(("measure", m.clone()));
        }
        if let Some(t) = &ask.ticker {
            query.push(("ticker", t.clone()));
        }
        let response = self
            .request(reqwest::Method::GET, "/v1/signals/latest")
            .query(&query)
            .send()
            .await
            .map_err(|e| e.to_string())?;
        match response.status() {
            StatusCode::NOT_FOUND => Ok(Vec::new()),
            status if status.is_success() => {
                let body: Value = response.json().await.map_err(|e| e.to_string())?;
                serde_json::from_value(body["rows"].clone()).map_err(|e| e.to_string())
            }
            status => Err(format!("galata-markets answered {status} for signals")),
        }
    }
}

impl Markets {
    /// **An instrument's terms** (`add-algo-instrument-terms`, design D2): its size
    /// step, minimums and tick, as galata-markets last read them from the
    /// venue's reference data. `None` where it knows the instrument but no
    /// terms, or not the instrument at all.
    ///
    /// Read from the venue's list, `/v1/instruments?venue=`, not the one
    /// instrument's route: that route also works out what the tape holds for
    /// the instrument, which can take tens of seconds and is not needed here.
    pub async fn terms(
        &self,
        venue: &str,
        ticker: &str,
    ) -> Result<Option<galata_wire::Instrument>, String> {
        let response = self
            .request(reqwest::Method::GET, "/v1/instruments")
            .query(&[("venue", venue)])
            .timeout(TERMS_TIMEOUT)
            .send()
            .await
            .map_err(|e| e.to_string())?;
        let status = response.status();
        if !status.is_success() {
            return Err(format!(
                "galata-markets answered {status} for {venue} {ticker}'s terms"
            ));
        }
        let body: Value = response.json().await.map_err(|e| e.to_string())?;
        let Some(listed) = body.as_array() else {
            return Err(format!(
                "galata-markets listed {venue}'s instruments as no list"
            ));
        };
        let Some(found) = listed
            .iter()
            .find(|i| i["venue"] == venue && i["ticker"] == ticker)
        else {
            return Ok(None);
        };
        if found["reference"].is_null() {
            return Ok(None);
        }
        serde_json::from_value(found["reference"].clone())
            .map(Some)
            .map_err(|e| format!("{venue} {ticker}'s terms could not be read: {e}"))
    }
}

fn reason(body: &Value, status: StatusCode) -> String {
    body["error"]
        .as_str()
        .map(str::to_string)
        .unwrap_or_else(|| format!("galata-markets answered {status}"))
}

/// **An order on a real account as galata-markets takes it**
/// (`add-hyperliquid-algo-execution`): always a limit, the dex apart.
pub fn exec_body(client_order_id: &str, order: &Order, strategy: &str) -> Value {
    let price = match order.pricing {
        Pricing::Limit(price) => price.to_string(),
        Pricing::Market => String::new(),
    };
    json!({
        "client_order_id": client_order_id,
        "ticker": order.instrument.ticker,
        "side": match order.side {
            galata_wire::Side::Bid => "buy",
            galata_wire::Side::Ask => "sell",
        },
        "size": order.size.to_string(),
        "price": price,
        "time_in_force": match order.time_in_force {
            TimeInForce::Gtc => "gtc",
            TimeInForce::Ioc => "ioc",
            TimeInForce::Alo => "alo",
        },
        "reduce_only": order.reduce_only,
        "strategy": strategy,
    })
}

/// **An order as galata-markets takes it**, under the record's strategy.
pub fn order_body(client_order_id: &str, order: &Order, strategy: &str) -> Value {
    let (kind, limit_price) = match order.pricing {
        Pricing::Market => ("market", None),
        Pricing::Limit(price) => ("limit", Some(price.to_string())),
    };
    json!({
        "client_order_id": client_order_id,
        "venue": order.instrument.venue,
        "ticker": order.instrument.ticker,
        "side": match order.side {
            galata_wire::Side::Bid => "buy",
            galata_wire::Side::Ask => "sell",
        },
        "size": order.size.to_string(),
        "type": kind,
        "limit_price": limit_price,
        "time_in_force": match order.time_in_force {
            TimeInForce::Gtc => "gtc",
            TimeInForce::Ioc => "ioc",
            TimeInForce::Alo => "alo",
        },
        "reduce_only": order.reduce_only,
        "strategy": strategy,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::str::FromStr;
    use std::sync::{Arc, Mutex};

    use axum::Router;
    use axum::extract::State;
    use axum::http::StatusCode as Http;
    use axum::routing::post;

    fn n(s: &str) -> galata_wire::Num {
        galata_wire::Num::from_str(s).unwrap()
    }

    #[test]
    fn an_order_is_sent_under_the_records_strategy_with_amounts_as_text() {
        let mut order = Order::limit_buy("hyperliquid", "BTC", n("0.05"), n("900"));
        order.strategy = Some("manual".into());
        let body = order_body("a1-x-1", &order, "s1");
        assert_eq!(body["strategy"], "s1");
        assert_eq!(body["size"], "0.05");
        assert_eq!(body["limit_price"], "900");
        assert_eq!(body["side"], "buy");
        assert_eq!(body["type"], "limit");
        assert_eq!(body["time_in_force"], "gtc");
    }

    /// A stand-in galata-markets: its first answer is lost, the next says
    /// the order is a repeat, as the real one does for a client id it holds.
    #[tokio::test]
    async fn a_send_with_no_answer_is_tried_again_with_the_same_id() {
        #[derive(Default)]
        struct Seen {
            ids: Vec<String>,
        }
        let seen = Arc::new(Mutex::new(Seen::default()));
        async fn place(
            State(seen): State<Arc<Mutex<Seen>>>,
            axum::Json(body): axum::Json<Value>,
        ) -> (Http, axum::Json<Value>) {
            let mut seen = seen.lock().unwrap();
            seen.ids
                .push(body["client_order_id"].as_str().unwrap().into());
            if seen.ids.len() == 1 {
                return (
                    Http::SERVICE_UNAVAILABLE,
                    axum::Json(json!({"error": "not placed: the broker did not answer in time"})),
                );
            }
            (
                Http::ACCEPTED,
                axum::Json(json!({"order_id": body["client_order_id"], "duplicate": true})),
            )
        }
        let app = Router::new()
            .route("/v1/paper/accounts/p1/orders", post(place))
            .with_state(seen.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let markets = Markets::new(&format!("http://{addr}"), "t").unwrap();
        let intent = Intent::Place {
            client_order_id: "a1-x-1".into(),
            order: Order::limit_buy("hyperliquid", "BTC", n("0.05"), n("900")),
        };
        let answer = markets.send("paper", "p1", "s1", &intent).await.unwrap();
        assert_eq!(answer, Answer::Accepted { duplicate: true });
        assert_eq!(seen.lock().unwrap().ids, vec!["a1-x-1", "a1-x-1"]);
    }

    #[tokio::test]
    async fn recovery_reports_use_the_runner_bearer_and_bound_account() {
        async fn snapshot(headers: axum::http::HeaderMap) -> axum::Json<serde_json::Value> {
            assert_eq!(headers["authorization"], "Bearer test-only");
            axum::Json(json!({
                "venue":"hyperliquid", "alias":"acct", "number":7,
                "strategy":"maker", "controllers":{"goal":[]}, "revision":42
            }))
        }
        let app = Router::new()
            .route(
                "/v1/exec/hyperliquid/acct/recovered-controllers",
                axum::routing::get(snapshot),
            )
            .route(
                "/v1/exec/hyperliquid/absent/recovered-controllers",
                axum::routing::get(|| async { StatusCode::NO_CONTENT }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let markets = Markets::new(&format!("http://{addr}"), "test-only").unwrap();
        let report = markets
            .recovered_controllers("hyperliquid", "acct")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(report.revision, 42);
        assert!(
            markets
                .recovered_controllers("hyperliquid", "unknown")
                .await
                .is_err()
        );
        assert!(
            markets
                .recovered_controllers("hyperliquid", "absent")
                .await
                .unwrap()
                .is_none()
        );
    }

    /// A stand-in galata-markets listing HYPE with terms and BTC with none,
    /// and another venue's HYPE, which is not asked for.
    #[tokio::test]
    async fn an_instruments_terms_are_read_and_an_unknown_one_has_none() {
        use axum::extract::Query;
        use axum::routing::get;
        async fn list(Query(q): Query<HashMap<String, String>>) -> axum::Json<Value> {
            let hype = |venue: &str, lot: &str| {
                json!({"venue": venue, "ticker": "HYPE", "datasets": [], "reference": {
                    "tick_size": "0.0001", "lot_size": lot, "min_size": "0.01",
                    "contract_type": "perp", "base": "HYPE", "quote": "USDC",
                    "hours": "continuous", "active": true, "observed_at": 1,
                    "min_notional": "10"
                }})
            };
            let all = vec![
                hype("hyperliquid", "0.01"),
                json!({"venue": "hyperliquid", "ticker": "BTC", "datasets": [], "reference": null}),
                hype("elsewhere", "5"),
            ];
            let venue = q.get("venue").cloned();
            axum::Json(Value::Array(
                all.into_iter()
                    .filter(|i| venue.as_deref().is_none_or(|v| i["venue"] == v))
                    .collect(),
            ))
        }
        let app = Router::new().route("/v1/instruments", get(list));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let markets = Markets::new(&format!("http://{addr}"), "t").unwrap();

        let hype = markets.terms("hyperliquid", "HYPE").await.unwrap().unwrap();
        assert_eq!(hype.lot_size, n("0.01"));
        assert_eq!(hype.min_notional, Some(n("10")));
        assert_eq!(markets.terms("hyperliquid", "BTC").await.unwrap(), None);
        assert_eq!(markets.terms("hyperliquid", "NOPE").await.unwrap(), None);
    }
}
