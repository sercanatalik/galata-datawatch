//! **A stand-in venue** for galata-exec's tests: the master's sub-accounts,
//! its approved API wallets, each sub-account's open orders, and the answers
//! Hyperliquid gives to what galata-exec sends. It checks no signature: the
//! signing is pinned by the venue's own vectors and was proven on mainnet
//! (`design/measured.md`, 2026-12-02).
//!
//! **A request with no `vaultAddress` is the master's**
//! (`add-exec-shared-accounts`): the stand-in acts on the account at
//! [`State::master`], as the venue acts on the account that approved the
//! API wallet. With no master set, such a request is refused, as the venue
//! refuses a wallet no account approved.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use serde_json::{Value, json};

use crate::venue::{Venue, VenueError};

/// The coin of an asset the stand-in lists: BTC and ETH on the main dex,
/// `xyz:XYZ100` on `xyz`, the second dex `perpDexs` names
/// (`100000 + 1 x 10000 + 0`).
fn coin_of(asset: u32) -> &'static str {
    match asset {
        1 => "ETH",
        110_000 => "xyz:XYZ100",
        _ => "BTC",
    }
}

/// The dex a coin is on: `""` for the main one.
fn dex_of(coin: &str) -> &str {
    coin.split_once(':').map_or("", |(dex, _)| dex)
}

/// One resting order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Resting {
    /// The venue's id.
    pub oid: u64,
    /// Its client id.
    pub cloid: Option<String>,
    /// Its asset.
    pub asset: u32,
    /// Whether the listing says it is a trigger order; `None` where the
    /// listing does not say.
    pub is_trigger: Option<bool>,
    /// Whether the listing says it is reduce-only; `None` where it does not
    /// say.
    pub reduce_only: Option<bool>,
}

/// What the stand-in holds.
#[derive(Debug, Default)]
pub struct State {
    /// The master's sub-accounts, by address text.
    pub subs: Vec<String>,
    /// Approved API wallets: address text, name, valid until (ms).
    pub agents: Vec<(String, String, u64)>,
    /// Open orders, by sub-account address text.
    pub open: BTreeMap<String, Vec<Resting>>,
    /// Each sub-account's mode.
    pub modes: BTreeMap<String, String>,
    /// Each sub-account's spot USDC.
    pub spot_usdc: BTreeMap<String, String>,
    /// Whether `scheduleCancel` is refused for want of volume.
    pub deadline_refused: bool,
    /// The deadline set, by sub-account.
    pub deadlines: BTreeMap<String, Option<u64>>,
    /// Every exchange request received, in order.
    pub sent: Vec<Value>,
    /// The type of every info request answered, in order.
    pub asked: Vec<String>,
    /// Whether the venue is down.
    pub down: bool,
    /// Each sub-account's fill history, as `userFillsByTime` answers it.
    pub fills: BTreeMap<String, Vec<Value>>,
    /// The master's address text: where a request naming no vault lands.
    pub master: Option<String>,
    /// Each account's positions, by address text: coin and signed size, as
    /// `clearinghouseState` answers them.
    pub positions: BTreeMap<String, Vec<(String, String)>>,
    /// The venue's time, as `clearinghouseState` states it; 0 states none.
    pub time_ms: u64,
    /// Why the venue refuses every new order, while set: the order's own
    /// status carries it, as the venue's does.
    pub refusing: Option<String>,
    /// Whether each new order fills at once: its placement is answered
    /// `filled`, and it is never open.
    pub filling: bool,
    /// The orders that filled at once, by sub-account address text.
    pub filled: BTreeMap<String, Vec<Resting>>,
    /// The info reads the venue does not answer, by type, while the rest of
    /// it is up.
    pub silent: Vec<String>,
    /// **Running TWAPs** (`twap-orders`), by account address text: each one's
    /// TWAP id and asset.
    pub twaps: BTreeMap<String, Vec<(u64, u32)>>,
    /// What `userTwapSliceFills` answers.
    pub twap_slice_fills: Vec<Value>,
    /// **How long the venue takes to answer**, by info type or by exchange
    /// action type (`order`, `cancel`, ...), where it is slow: the answer
    /// comes after the delay, as a slow venue's does (`bound-exec-routine-reads`).
    pub delays: BTreeMap<String, std::time::Duration>,
    next_oid: u64,
}

/// The stand-in, shared by clones.
#[derive(Debug, Clone, Default)]
pub struct Standin(pub Arc<Mutex<State>>);

impl Standin {
    /// Read or change what it holds.
    pub fn with<R>(&self, f: impl FnOnce(&mut State) -> R) -> R {
        f(&mut self.0.lock().unwrap_or_else(|p| p.into_inner()))
    }

    /// Wait as long as the venue is set to take to answer `kind`.
    async fn slow(&self, kind: &str) {
        if let Some(delay) = self.with(|s| s.delays.get(kind).copied()) {
            tokio::time::sleep(delay).await;
        }
    }

    /// Rest an order on `sub` as if an earlier run had placed it.
    pub fn rest(&self, sub: &str, cloid: Option<&str>) -> u64 {
        self.rest_on(sub, cloid, 0)
    }

    /// The same, on the `xyz` dex (`xyz:XYZ100`).
    pub fn rest_xyz(&self, sub: &str, cloid: Option<&str>) -> u64 {
        self.rest_on(sub, cloid, 110_000)
    }

    /// **Rest a stop placed from the desk**: a trigger order, which the desk
    /// places with no client id. To galata-exec it is an open order like any
    /// other, and never one of its own.
    pub fn rest_stop(&self, sub: &str) -> u64 {
        self.rest_as(sub, None, 0, Some(true), Some(true))
    }

    /// **Rest a reduce-only trigger bearing `cloid`**: a take-profit or a
    /// stop-loss as the venue lists one placed with a client id.
    pub fn rest_trigger(&self, sub: &str, cloid: &str) -> u64 {
        self.rest_as(sub, Some(cloid), 0, Some(true), Some(true))
    }

    /// The same, on the `xyz` dex.
    pub fn rest_trigger_xyz(&self, sub: &str, cloid: &str) -> u64 {
        self.rest_as(sub, Some(cloid), 110_000, Some(true), Some(true))
    }

    /// **Rest an order whose kind the listing does not state**: neither
    /// whether it is a trigger nor whether it is reduce-only.
    pub fn rest_unstated(&self, sub: &str, cloid: &str) -> u64 {
        self.rest_as(sub, Some(cloid), 0, None, None)
    }

    fn rest_on(&self, sub: &str, cloid: Option<&str>, asset: u32) -> u64 {
        self.rest_as(sub, cloid, asset, Some(false), Some(false))
    }

    fn rest_as(
        &self,
        sub: &str,
        cloid: Option<&str>,
        asset: u32,
        is_trigger: Option<bool>,
        reduce_only: Option<bool>,
    ) -> u64 {
        self.with(|s| {
            s.next_oid += 1;
            let oid = 1_000 + s.next_oid;
            s.open.entry(sub.to_string()).or_default().push(Resting {
                oid,
                cloid: cloid.map(str::to_string),
                asset,
                is_trigger,
                reduce_only,
            });
            oid
        })
    }

    /// The open orders on `sub`.
    pub fn open_on(&self, sub: &str) -> Vec<Resting> {
        self.with(|s| s.open.get(sub).cloned().unwrap_or_default())
    }

    fn down(&self, what: &str) -> Result<(), VenueError> {
        if self.with(|s| s.down || s.silent.iter().any(|kind| kind == what)) {
            Err(VenueError {
                what: what.into(),
                why: "connection refused".into(),
            })
        } else {
            Ok(())
        }
    }
}

impl Venue for Standin {
    async fn info(&self, body: Value) -> Result<Value, VenueError> {
        let kind = body["type"].as_str().unwrap_or_default().to_string();
        // Asked as it is sent: a read abandoned while the venue is slow was
        // still asked.
        self.down(&kind)?;
        self.with(|s| s.asked.push(kind.clone()));
        self.slow(&kind).await;
        let user = body["user"].as_str().unwrap_or_default().to_lowercase();
        Ok(self.with(|s| match kind.as_str() {
            "subAccounts" => Value::Array(
                s.subs
                    .iter()
                    .map(|a| json!({"subAccountUser": a, "master": user, "name": "sub-1"}))
                    .collect(),
            ),
            "extraAgents" => Value::Array(
                s.agents
                    .iter()
                    .map(|(a, n, until)| json!({"address": a, "name": n, "validUntil": until}))
                    .collect(),
            ),
            // The fuller listing states each order's kind; the plain one
            // does not.
            kind @ ("openOrders" | "frontendOpenOrders") => {
                // As the venue answers: one dex, the main one unless named.
                let dex = body["dex"].as_str().unwrap_or_default();
                let fuller = kind == "frontendOpenOrders";
                Value::Array(
                    s.open
                        .get(&user)
                        .into_iter()
                        .flatten()
                        .filter(|o| dex_of(coin_of(o.asset)) == dex)
                        .map(|o| {
                            let mut row = json!({
                                "oid": o.oid, "cloid": o.cloid, "coin": coin_of(o.asset)});
                            if fuller {
                                if let Some(is) = o.is_trigger {
                                    row["isTrigger"] = json!(is);
                                }
                                if let Some(is) = o.reduce_only {
                                    row["reduceOnly"] = json!(is);
                                }
                            }
                            row
                        })
                        .collect(),
                )
            }
            "userAbstraction" => json!(s.modes.get(&user).cloned().unwrap_or("default".into())),
            "spotClearinghouseState" => json!({"balances": [{
                "coin": "USDC",
                "total": s.spot_usdc.get(&user).cloned().unwrap_or("0.0".into()),
            }]}),
            "clearinghouseState" => {
                // As the venue answers: one dex, the main one unless named.
                let dex = body["dex"].as_str().unwrap_or_default();
                let held: Vec<Value> = s
                    .positions
                    .get(&user)
                    .into_iter()
                    .flatten()
                    .filter(|(coin, _)| dex_of(coin) == dex)
                    .map(|(coin, size)| json!({"position": {"coin": coin, "szi": size}}))
                    .collect();
                let mut state = json!({"withdrawable": "0.0", "assetPositions": held});
                if s.time_ms != 0 {
                    state["time"] = json!(s.time_ms);
                }
                state
            }
            "meta" if body["dex"].as_str().unwrap_or_default() == "xyz" => json!({"universe": [
                {"name": "xyz:XYZ100", "szDecimals": 4},
            ]}),
            "meta" => json!({"universe": [
                {"name": "BTC", "szDecimals": 5},
                {"name": "ETH", "szDecimals": 4},
            ]}),
            "perpDexs" => json!([null, {"name": "xyz"}]),
            "userTwapSliceFills" => Value::Array(s.twap_slice_fills.clone()),
            "userFillsByTime" => {
                let from = body["startTime"].as_u64().unwrap_or(0);
                Value::Array(
                    s.fills
                        .get(&user)
                        .into_iter()
                        .flatten()
                        .filter(|f| f["time"].as_u64().unwrap_or(0) >= from)
                        .take(2_000)
                        .cloned()
                        .collect(),
                )
            }
            "orderStatus" => {
                let wanted = body["oid"].clone();
                let known = s.open.values().flatten().any(|o| {
                    o.cloid.as_deref().map(Value::from) == Some(wanted.clone())
                        || wanted.as_u64() == Some(o.oid)
                }) || s.sent.iter().any(|b| {
                    b["action"]["orders"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .any(|o| o["c"] == wanted)
                });
                // By the venue's own id: the order as the venue states it,
                // its client id included where it bears one.
                let by_oid = |orders: &BTreeMap<String, Vec<Resting>>| {
                    orders
                        .values()
                        .flatten()
                        .find(|o| wanted.as_u64() == Some(o.oid))
                        .cloned()
                };
                if let Some((o, status)) = by_oid(&s.open)
                    .map(|o| (o, "open"))
                    .or_else(|| by_oid(&s.filled).map(|o| (o, "filled")))
                {
                    json!({"status": "order", "order": {
                        "order": {"oid": o.oid, "cloid": o.cloid},
                        "status": status,
                    }})
                } else if known {
                    json!({"status": "order", "order": {"status": "open"}})
                } else {
                    json!({"status": "unknownOid"})
                }
            }
            _ => Value::Null,
        }))
    }

    async fn exchange(&self, body: Value) -> Result<Value, VenueError> {
        let kind = body["action"]["type"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        self.slow(&kind).await;
        self.down(&kind)?;
        Ok(self.with(|s| {
            s.sent.push(body.clone());
            // No vault named: the account that approved the wallet.
            let vault = match body["vaultAddress"].as_str() {
                Some(vault) => vault.to_lowercase(),
                None => match &s.master {
                    Some(master) => master.to_lowercase(),
                    None => {
                        return json!({
                            "status": "err",
                            "response": "User or API Wallet does not exist.",
                        });
                    }
                },
            };
            match kind.as_str() {
                "order" => {
                    let mut statuses = Vec::new();
                    for order in body["action"]["orders"].as_array().into_iter().flatten() {
                        if let Some(why) = &s.refusing {
                            statuses.push(json!({"error": why}));
                            continue;
                        }
                        s.next_oid += 1;
                        let oid = 1_000 + s.next_oid;
                        let made = Resting {
                            oid,
                            cloid: order["c"].as_str().map(str::to_string),
                            asset: order["a"].as_u64().unwrap_or(0) as u32,
                            is_trigger: Some(order["t"].get("trigger").is_some()),
                            reduce_only: Some(order["r"] == true),
                        };
                        if s.filling {
                            s.filled.entry(vault.clone()).or_default().push(made);
                            statuses.push(json!({"filled": {
                                "oid": oid, "totalSz": order["s"], "avgPx": order["p"],
                            }}));
                            continue;
                        }
                        let trigger = made.is_trigger == Some(true);
                        s.open.entry(vault.clone()).or_default().push(made);
                        // As the venue answers: a trigger with the word
                        // alone, a limit order with its id.
                        statuses.push(if trigger {
                            json!("waitingForTrigger")
                        } else {
                            json!({"resting": {"oid": oid, "cloid": order["c"]}})
                        });
                    }
                    json!({"status": "ok", "response": {"type": "order",
                           "data": {"statuses": statuses}}})
                }
                "cancel" => {
                    let mut statuses = Vec::new();
                    for c in body["action"]["cancels"].as_array().into_iter().flatten() {
                        let oid = c["o"].as_u64().unwrap_or(0);
                        let open = s.open.entry(vault.clone()).or_default();
                        let before = open.len();
                        open.retain(|o| o.oid != oid);
                        statuses.push(if open.len() < before {
                            json!("success")
                        } else {
                            json!({"error": "Order was never placed, already canceled, or filled."})
                        });
                    }
                    json!({"status": "ok", "response": {"type": "cancel",
                           "data": {"statuses": statuses}}})
                }
                "cancelByCloid" => {
                    let mut statuses = Vec::new();
                    for c in body["action"]["cancels"].as_array().into_iter().flatten() {
                        let open = s.open.entry(vault.clone()).or_default();
                        let before = open.len();
                        open.retain(|o| o.cloid.as_deref() != c["cloid"].as_str());
                        statuses.push(if open.len() < before {
                            json!("success")
                        } else {
                            json!({"error": "Order was never placed, already canceled, or filled."})
                        });
                    }
                    json!({"status": "ok", "response": {"type": "cancel",
                           "data": {"statuses": statuses}}})
                }
                "batchModify" => {
                    let n = body["action"]["modifies"].as_array().map_or(0, Vec::len);
                    json!({"status": "ok", "response": {"type": "order",
                           "data": {"statuses": vec![json!({"resting": {"oid": 1}}); n]}}})
                }
                "twapOrder" => {
                    if let Some(why) = &s.refusing {
                        return json!({"status": "ok", "response": {"type": "twapOrder",
                            "data": {"status": {"error": why}}}});
                    }
                    s.next_oid += 1;
                    let id = 70_000 + s.next_oid;
                    let asset = body["action"]["twap"]["a"].as_u64().unwrap_or(0) as u32;
                    s.twaps.entry(vault.clone()).or_default().push((id, asset));
                    json!({"status": "ok", "response": {"type": "twapOrder",
                        "data": {"status": {"running": {"twapId": id}}}}})
                }
                "twapCancel" => {
                    let id = body["action"]["t"].as_u64().unwrap_or(0);
                    let running = s.twaps.entry(vault.clone()).or_default();
                    let before = running.len();
                    running.retain(|(t, _)| *t != id);
                    if running.len() < before {
                        json!({"status": "ok", "response": {"type": "twapCancel",
                            "data": {"status": "success"}}})
                    } else {
                        json!({"status": "ok", "response": {"type": "twapCancel",
                            "data": {"status": {"error":
                                "TWAP was never placed, already canceled, or filled."}}}})
                    }
                }
                "scheduleCancel" if s.deadline_refused => json!({
                    "status": "err",
                    "response": "Cannot set scheduled cancel time until enough volume traded. \
                                 Required: $1000000. Traded: $0.",
                }),
                "scheduleCancel" => {
                    s.deadlines
                        .insert(vault.clone(), body["action"]["time"].as_u64());
                    json!({"status": "ok", "response": {"type": "default"}})
                }
                _ => json!({"status": "err", "response": format!("unknown action {kind}")}),
            }
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test(start_paused = true)]
    async fn a_delayed_read_answers_after_its_delay_and_the_others_at_once() {
        let v = Standin::default();
        v.with(|s| {
            s.delays
                .insert("clearinghouseState".into(), Duration::from_secs(6));
        });
        let began = tokio::time::Instant::now();
        v.info(serde_json::json!({"type": "openOrders", "user": "0xa"}))
            .await
            .unwrap();
        assert_eq!(began.elapsed(), Duration::ZERO);
        v.info(serde_json::json!({"type": "clearinghouseState", "user": "0xa"}))
            .await
            .unwrap();
        assert_eq!(began.elapsed(), Duration::from_secs(6));
    }
}
