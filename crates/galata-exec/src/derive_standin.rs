//! **A stand-in for Derive** in galata-exec's tests (`add-derive-algo-execution`,
//! task 7.11), answering as the venue answers (`design/measured.md`,
//! 2026-11-27 and 2026-12-09):
//!
//! - the wallet's subaccounts and session keys, and each subaccount's and
//!   instrument's risk universe, with the venue's universe names;
//! - MMP settings, read per subaccount and currency;
//! - order, replace, cancel and `cancel_all`, refused where the key is not
//!   held, has lapsed or does not cover the subaccount, or the nonce is not
//!   a decimal string (`State::takes`);
//! - signature expiry: an open order is `expired` once its signature lapses
//!   by the stand-in's clock, and an expired or cancelled MMP order leaves
//!   no record, as on the venue;
//! - open orders, order and trade history, tickers and instruments.
//!
//! It checks no signature: the signing is pinned by the venue's own hashes
//! (`derive_sign`).

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use serde_json::{Value, json};

use crate::derive::DeriveVenue;
use crate::venue::VenueError;

/// The stand-in key's address.
pub const KEY_ADDRESS: &str = "0x2c7536e3605d9c16a7a3d7b1898e529396a65c23";

/// What the stand-in holds.
#[derive(Debug, Default)]
pub struct State {
    /// The wallet's subaccount ids.
    pub subaccounts: Vec<u64>,
    /// Whether the venue registers the key to the wallet.
    pub key_on_wallet: bool,
    /// The wallet's session keys, as `private/session_keys` lists them.
    pub keys: Vec<Value>,
    /// Whether every private request goes unanswered.
    pub unanswered: bool,
    /// Each subaccount's `risk_universe_id`, by id.
    pub universes: BTreeMap<u64, u64>,
    /// Each listed instrument's `risk_universe_id`, by name.
    pub instruments: BTreeMap<String, u64>,
    /// Every method asked, in order.
    pub asked: Vec<&'static str>,
    /// Each subaccount's MMP settings, as `private/get_mmp_config` lists
    /// them, by id.
    pub mmp: BTreeMap<u64, Vec<Value>>,
    /// Every order placed, as the venue states it, oldest first.
    pub orders: Vec<Value>,
    /// The venue's clock, unix seconds: an open order whose signature
    /// expiry is not after it is `expired`, as the venue drops it.
    pub now_s: u64,
    /// Why every `private/replace` is refused, where it is.
    pub refuse_replace: Option<String>,
    /// Why every `private/order` is refused, where it is.
    pub refuse_order: Option<String>,
    /// Each instrument's ticker, as `public/get_ticker` answers it.
    pub tickers: BTreeMap<String, Value>,
    /// The wallet's trades, as `private/get_trade_history` lists them.
    pub trades: Vec<Value>,
    /// Position rows returned by private/get_positions for each subaccount.
    pub positions: BTreeMap<u64, Vec<Value>>,
    /// The subaccounts whose `private/cancel_all` is refused, and why.
    pub refuse_cancel_all: BTreeMap<u64, String>,
    /// **How long the venue takes to answer**, by method, where it is slow:
    /// the answer comes after the delay, as a slow venue's does
    /// (`bound-exec-routine-reads`).
    pub delays: BTreeMap<&'static str, std::time::Duration>,
}

impl State {
    /// Set a currency's MMP on a subaccount, as the owner would: a delta
    /// and an amount limit over ten seconds.
    pub fn set_mmp(&mut self, subaccount: u64, currency: &str, frozen: bool) {
        let rows = self.mmp.entry(subaccount).or_default();
        rows.retain(|r| r["currency"] != currency);
        rows.push(json!({
            "currency": currency,
            "is_frozen": frozen,
            "mmp_amount_limit": "1",
            "mmp_delta_limit": "1",
            "mmp_frozen_time": 0,
            "mmp_interval": 10_000,
            "mmp_unfreeze_time": 0,
        }));
    }

    /// Drop every open order whose signature has lapsed by the clock.
    pub fn lapse(&mut self) {
        let now = self.now_s;
        for o in &mut self.orders {
            if o["order_status"] == "open" && o["signature_expiry_sec"].as_u64().unwrap_or(0) <= now
            {
                o["order_status"] = json!("expired");
            }
        }
    }

    /// An order an earlier run left resting on `subaccount`, with `label`.
    pub fn rest(&mut self, subaccount: u64, instrument: &str, label: &str) {
        let order = json!({
            "order_id": format!("order-{}", self.orders.len() + 1),
            "subaccount_id": subaccount,
            "instrument_name": instrument,
            "direction": "buy",
            "label": label,
            "signature_expiry_sec": self.now_s + 120,
            "mmp": true,
            "order_status": "open",
        });
        self.orders.push(order);
    }

    /// The open orders on `subaccount`.
    pub fn open_on(&self, subaccount: u64) -> Vec<Value> {
        self.orders
            .iter()
            .filter(|o| o["order_status"] == "open" && o["subaccount_id"] == subaccount)
            .cloned()
            .collect()
    }

    /// How many orders and replacements were sent: what was signed.
    pub fn signed(&self) -> usize {
        self.asked
            .iter()
            .filter(|m| matches!(**m, "private/order" | "private/replace"))
            .count()
    }

    /// The open orders with `label`.
    pub fn open_with(&self, label: &str) -> Vec<Value> {
        self.orders
            .iter()
            .filter(|o| o["order_status"] == "open" && o["label"] == label)
            .cloned()
            .collect()
    }

    /// Whether the venue takes `method`, which changes orders, from the
    /// stand-in key: the venue's refusal where it does not. Only where the
    /// key is registered (`set_key`); a stand-in with no key checks none.
    ///
    /// - A key the wallet does not hold, or one whose expiry has passed:
    ///   14026 "Session key not found". Measured for a key never registered
    ///   (`design/measured.md`, 2026-11-27); a lapsed key is taken to answer
    ///   the same, as the venue drops it.
    /// - A subaccount outside the key's `subaccount_ids`: 14020, measured
    ///   (2026-12-09).
    /// - A nonce that is not a decimal string: -32602, measured (2026-12-09).
    fn takes(&self, method: &str, params: &Value) -> Result<(), String> {
        let Some(key) = self
            .keys
            .iter()
            .find(|k| k["public_session_key"] == KEY_ADDRESS)
        else {
            return Ok(());
        };
        let lapsed = key["expiry_sec"].as_u64().unwrap_or(0) <= self.now_s;
        if !self.key_on_wallet || lapsed {
            return Err("code 14026: Session key not found".into());
        }
        if let (Some(ids), Some(id)) = (
            key["subaccount_ids"].as_array(),
            params["subaccount_id"].as_u64(),
        ) && !ids.iter().any(|i| i.as_u64() == Some(id))
        {
            return Err("code 14020: The X-DeriveWallet header does not match the \
                        requested subaccount_id or wallet"
                .into());
        }
        if matches!(method, "private/order" | "private/replace") && !params["nonce"].is_string() {
            return Err("code -32602: expected a nonce as a decimal string".into());
        }
        Ok(())
    }

    /// An order as the venue states it, from its request.
    fn placed(&mut self, params: &Value) -> Value {
        let order = json!({
            "order_id": format!("order-{}", self.orders.len() + 1),
            "subaccount_id": params["subaccount_id"],
            "instrument_name": params["instrument_name"],
            "direction": params["direction"],
            "label": params["label"],
            "amount": params["amount"],
            "limit_price": params["limit_price"],
            "time_in_force": params["time_in_force"],
            "signature_expiry_sec": params["signature_expiry_sec"],
            "nonce": params["nonce"],
            // The venue's default is a plain order.
            "mmp": params["mmp"].as_bool().unwrap_or(false),
            "order_status": "open",
        });
        self.orders.push(order.clone());
        order
    }
}

/// The venue's universes, as `public/get_all_currencies` names them
/// (measured 2026-12-09): a collateral currency lists a manager in several,
/// an underlying in one.
fn currencies() -> Value {
    let manager =
        |id: u64, name: &str| json!({"risk_universe_id": id, "risk_universe_name": name, "sm": id});
    json!([
        {"currency": "BTC", "managers": [manager(1, "PRIME")]},
        {"currency": "ETH", "managers": [manager(1, "PRIME"), manager(2, "MIDCAP"), manager(3, "ALT"), manager(4, "RWA")]},
        {"currency": "HYPE", "managers": [manager(2, "MIDCAP")]},
        {"currency": "SOL", "managers": [manager(3, "ALT")]},
        {"currency": "NVDA", "managers": [manager(4, "RWA")]},
        {"currency": "USDC", "managers": [manager(0, "FALLBACK")]},
    ])
}

impl State {
    /// Register the stand-in key, replacing its registration: `subaccounts`
    /// `None` leaves the field out.
    pub fn set_key(
        &mut self,
        protocol: &[&str],
        offchain: &[&str],
        subaccounts: Option<&[u64]>,
        expiry_sec: u64,
    ) {
        self.key_on_wallet = true;
        let mut key = json!({
            "public_session_key": KEY_ADDRESS,
            "protocol_scopes": protocol,
            "offchain_scopes": offchain,
            "expiry_sec": expiry_sec,
            "label": "galata-exec",
        });
        if let Some(ids) = subaccounts {
            key["subaccount_ids"] = json!(ids);
        }
        self.keys = vec![
            // Another key of the wallet's, which galata-exec must not read as
            // its own.
            json!({
                "public_session_key": "0x0002000200020002000200020002000200020002",
                "protocol_scopes": ["admin"],
                "offchain_scopes": [],
                "expiry_sec": expiry_sec,
            }),
            key,
        ];
    }
}

/// The stand-in.
#[derive(Debug, Default, Clone)]
pub struct DeriveStandin {
    state: Arc<Mutex<State>>,
}

impl DeriveStandin {
    /// Change what it holds.
    pub fn with<T>(&self, f: impl FnOnce(&mut State) -> T) -> T {
        f(&mut self.state.lock().unwrap_or_else(|p| p.into_inner()))
    }
}

impl DeriveVenue for DeriveStandin {
    async fn key_on_wallet(&self) -> Result<bool, VenueError> {
        Ok(self.with(|s| s.key_on_wallet))
    }

    async fn private(&self, method: &'static str, params: Value) -> Result<Value, VenueError> {
        // Asked as it is sent: a read abandoned while the venue is slow was
        // still asked.
        if let Some(delay) = self.with(|s| {
            s.asked.push(method);
            s.delays.get(method).copied()
        }) {
            tokio::time::sleep(delay).await;
        }
        self.with(|s| {
            s.lapse();
            if s.unanswered {
                return Err(VenueError {
                    what: method.into(),
                    why: "timed out".into(),
                });
            }
            if matches!(
                method,
                "private/order" | "private/replace" | "private/cancel" | "private/cancel_all"
            ) && let Err(why) = s.takes(method, &params)
            {
                return Err(VenueError {
                    what: method.into(),
                    why,
                });
            }
            match method {
                "private/get_subaccounts" => Ok(json!({ "subaccount_ids": s.subaccounts })),
                "private/session_keys" => Ok(json!({ "public_session_keys": s.keys })),
                "private/get_subaccount" => {
                    let id = params["subaccount_id"].as_u64().unwrap_or_default();
                    match s.universes.get(&id) {
                        Some(u) => Ok(json!({
                            "subaccount_id": id,
                            "margin_type": "PM2",
                            "risk_universe_id": u,
                        })),
                        None => Err(VenueError {
                            what: method.into(),
                            why: "code 14001: Subaccount does not exist".into(),
                        }),
                    }
                }
                "private/get_mmp_config" => {
                    let id = params["subaccount_id"].as_u64().unwrap_or_default();
                    let rows = s.mmp.get(&id).cloned().unwrap_or_default();
                    Ok(Value::Array(
                        rows.into_iter()
                            .filter(|r| {
                                params["currency"].is_null() || r["currency"] == params["currency"]
                            })
                            .collect(),
                    ))
                }
                "private/order" => match &s.refuse_order {
                    Some(why) => Err(VenueError {
                        what: method.into(),
                        why: why.clone(),
                    }),
                    None => Ok(json!({ "order": s.placed(&params) })),
                },
                "private/get_trade_history" => {
                    let id = params["subaccount_id"].clone();
                    let size = params["page_size"].as_u64().unwrap_or(100).max(1) as usize;
                    let page = params["page"].as_u64().unwrap_or(1).max(1) as usize;
                    let mine: Vec<Value> = s
                        .trades
                        .iter()
                        .filter(|t| t["subaccount_id"] == id)
                        .cloned()
                        .collect();
                    let pages = mine.len().div_ceil(size).max(1);
                    let shown: Vec<Value> = mine
                        .into_iter()
                        .skip((page - 1) * size)
                        .take(size)
                        .collect();
                    Ok(json!({ "trades": shown, "pagination": { "num_pages": pages } }))
                }
                "private/get_order" => {
                    let id = params["order_id"].clone();
                    // A cancelled or expired MMP order is gone (11006).
                    s.orders
                        .iter()
                        .find(|o| {
                            o["order_id"] == id
                                && !(o["mmp"] == true
                                    && matches!(
                                        o["order_status"].as_str(),
                                        Some("cancelled" | "expired")
                                    ))
                        })
                        .cloned()
                        .ok_or_else(|| VenueError {
                            what: method.into(),
                            why: "code 11006: Does not exist".into(),
                        })
                }
                "private/cancel" => {
                    let id = params["order_id"].clone();
                    match s
                        .orders
                        .iter_mut()
                        .find(|o| o["order_id"] == id && o["order_status"] == "open")
                    {
                        Some(o) => {
                            o["order_status"] = json!("cancelled");
                            Ok(o.clone())
                        }
                        None => Err(VenueError {
                            what: method.into(),
                            why: "code 11006: Does not exist".into(),
                        }),
                    }
                }
                "private/cancel_all" => {
                    let id = params["subaccount_id"].clone();
                    if let Some(why) = id.as_u64().and_then(|i| s.refuse_cancel_all.get(&i)) {
                        return Err(VenueError {
                            what: method.into(),
                            why: why.clone(),
                        });
                    }
                    for o in s.orders.iter_mut() {
                        if o["order_status"] == "open" && o["subaccount_id"] == id {
                            o["order_status"] = json!("cancelled");
                        }
                    }
                    Ok(json!("ok"))
                }
                "private/get_order_history" => {
                    // A cancelled or expired MMP order leaves no record
                    // (measured 2026-12-09).
                    let id = params["subaccount_id"].clone();
                    let kept: Vec<Value> = s
                        .orders
                        .iter()
                        .filter(|o| {
                            o["subaccount_id"] == id
                                && !(o["mmp"] == true
                                    && matches!(
                                        o["order_status"].as_str(),
                                        Some("cancelled" | "expired")
                                    ))
                        })
                        .cloned()
                        .collect();
                    Ok(json!({ "orders": kept }))
                }
                "private/get_positions" => {
                    let id = params["subaccount_id"].as_u64().unwrap_or_default();
                    let positions = s.positions.get(&id).map(Vec::as_slice).unwrap_or_default();
                    Ok(json!({"subaccount_id":id, "positions":positions}))
                }
                "private/get_open_orders" => {
                    let id = params["subaccount_id"].clone();
                    let open: Vec<Value> = s
                        .orders
                        .iter()
                        .filter(|o| o["order_status"] == "open" && o["subaccount_id"] == id)
                        .cloned()
                        .collect();
                    Ok(json!({ "subaccount_id": id, "orders": open }))
                }
                "private/replace" => {
                    if let Some(why) = &s.refuse_replace {
                        return Err(VenueError {
                            what: method.into(),
                            why: why.clone(),
                        });
                    }
                    let old = params["order_id_to_cancel"].clone();
                    let Some(i) = s
                        .orders
                        .iter()
                        .position(|o| o["order_id"] == old && o["order_status"] == "open")
                    else {
                        return Err(VenueError {
                            what: method.into(),
                            why: "code 11006: Does not exist".into(),
                        });
                    };
                    s.orders[i]["order_status"] = json!("cancelled");
                    let cancelled = s.orders[i].clone();
                    Ok(json!({ "order": s.placed(&params), "cancelled_order": cancelled }))
                }
                other => Err(VenueError {
                    what: other.into(),
                    why: "code -32601: the stand-in does not answer it".into(),
                }),
            }
        })
    }

    async fn public(&self, method: &'static str, params: Value) -> Result<Value, VenueError> {
        self.with(|s| {
            s.asked.push(method);
            match method {
                "public/get_all_currencies" => Ok(currencies()),
                "public/get_instrument" => {
                    let name = params["instrument_name"].as_str().unwrap_or_default();
                    match s.instruments.get(name) {
                        Some(u) => Ok(json!({
                            "instrument_name": name,
                            "risk_universe_id": u,
                            "base_asset_address": "0x3333333333333333333333333333333333333333",
                            "base_asset_sub_id": "0",
                            "tick_size": "0.01",
                            "minimum_amount": "0.1",
                            "amount_step": "0.01",
                            "taker_fee_rate": "0.0003",
                            "maker_fee_rate": "0.0001",
                            "base_fee": "0.01",
                        })),
                        None => Err(VenueError {
                            what: method.into(),
                            why: "code -32602: Invalid params".into(),
                        }),
                    }
                }
                "public/get_ticker" => {
                    let name = params["instrument_name"].as_str().unwrap_or_default();
                    s.tickers.get(name).cloned().ok_or_else(|| VenueError {
                        what: method.into(),
                        why: "code -32602: Invalid params".into(),
                    })
                }
                other => Err(VenueError {
                    what: other.into(),
                    why: "code -32601: the stand-in does not answer it".into(),
                }),
            }
        })
    }

    fn key_address(&self) -> String {
        KEY_ADDRESS.into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const S4: u64 = 125_903;
    const S5: u64 = 125_904;
    const NOW: u64 = 1_796_000_000;

    #[tokio::test(start_paused = true)]
    async fn a_delayed_method_answers_after_its_delay_and_the_others_at_once() {
        let v = DeriveStandin::default();
        v.with(|s| {
            s.subaccounts = vec![S4];
            s.delays
                .insert("private/get_open_orders", std::time::Duration::from_secs(6));
        });
        let began = tokio::time::Instant::now();
        v.private("private/get_subaccounts", json!({}))
            .await
            .unwrap();
        assert_eq!(began.elapsed(), std::time::Duration::ZERO);
        v.private("private/get_open_orders", json!({"subaccount_id": S4}))
            .await
            .unwrap();
        assert_eq!(began.elapsed(), std::time::Duration::from_secs(6));
    }

    fn order(sub: u64, nonce: Value) -> Value {
        json!({
            "subaccount_id": sub,
            "instrument_name": "ETH-PERP",
            "direction": "buy",
            "label": "s1-a",
            "signature_expiry_sec": NOW + 120,
            "nonce": nonce,
            "mmp": true,
        })
    }

    fn venue() -> DeriveStandin {
        let v = DeriveStandin::default();
        v.with(|s| {
            s.now_s = NOW;
            s.set_key(&["trade:orderbook:all"], &[], Some(&[S4]), NOW + 86_400);
        });
        v
    }

    async fn why(v: &DeriveStandin, method: &'static str, params: Value) -> String {
        v.private(method, params).await.unwrap_err().why
    }

    #[tokio::test]
    async fn the_venue_takes_an_order_from_the_registered_key_on_its_subaccount() {
        let v = venue();
        let placed = v
            .private("private/order", order(S4, json!("1796000000000000001")))
            .await
            .unwrap();
        assert_eq!(placed["order"]["order_status"], "open");
    }

    #[tokio::test]
    async fn a_numeric_nonce_is_refused_as_the_venue_refuses_it() {
        let v = venue();
        let w = why(
            &v,
            "private/order",
            order(S4, json!(1_796_000_000_000_000_001_u64)),
        )
        .await;
        assert!(w.contains("-32602"), "{w}");
        assert!(v.with(|s| s.orders.is_empty()));
    }

    #[tokio::test]
    async fn a_subaccount_outside_the_key_is_refused_for_every_order_change() {
        let v = venue();
        v.with(|s| s.rest(S5, "ETH-PERP", "s1-b"));
        for (method, params) in [
            ("private/order", order(S5, json!("1"))),
            (
                "private/cancel",
                json!({"subaccount_id": S5, "order_id": "order-1"}),
            ),
            ("private/cancel_all", json!({"subaccount_id": S5})),
        ] {
            let w = why(&v, method, params).await;
            assert!(w.contains("14020"), "{method}: {w}");
        }
        assert_eq!(v.with(|s| s.open_on(S5)).len(), 1);
    }

    #[tokio::test]
    async fn a_key_lapsed_or_not_held_is_not_found() {
        let v = venue();
        v.with(|s| s.now_s = NOW + 86_400);
        let w = why(&v, "private/cancel_all", json!({"subaccount_id": S4})).await;
        assert!(w.contains("14026"), "{w}");
        v.with(|s| {
            s.now_s = NOW;
            s.key_on_wallet = false;
        });
        let w = why(&v, "private/order", order(S4, json!("1"))).await;
        assert!(w.contains("14026"), "{w}");
    }

    #[tokio::test]
    async fn an_order_lapses_with_its_signature_and_leaves_no_record() {
        let v = venue();
        v.private("private/order", order(S4, json!("1")))
            .await
            .unwrap();
        v.with(|s| s.now_s = NOW + 120);
        let open = v
            .private("private/get_open_orders", json!({"subaccount_id": S4}))
            .await
            .unwrap();
        assert_eq!(open["orders"], json!([]));
        let w = why(&v, "private/get_order", json!({"order_id": "order-1"})).await;
        assert!(w.contains("11006"), "{w}");
        let history = v
            .private("private/get_order_history", json!({"subaccount_id": S4}))
            .await
            .unwrap();
        assert_eq!(history["orders"], json!([]));
    }
}
