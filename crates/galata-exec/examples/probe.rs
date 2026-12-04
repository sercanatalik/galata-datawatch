//! **The venue facts galata-exec is built on, probed on mainnet**
//! (`add-hyperliquid-algo-execution`, task 1.1). No algo is involved.
//!
//! ```text
//! gv run --env galata-datawatch/mainnet -- \
//!   cargo run -p galata-exec --example probe -- <step> <out-dir>
//!
//!   check     read only: one sub-account, the API wallet approved, the order planned
//!   deadline  one post-only buy far below mid on the sub-account, then a
//!             cancel deadline; watches the venue cancel it
//!   transfer  a $1 transfer from the master to the sub-account, signed by the
//!             API wallet: galata-exec must not be able to
//!   cloid     read only: whether the master's recorded orders and fills carry
//!             the client id
//!   master    one post-only buy far below mid on the MASTER, signed with no
//!             vault and under a client's mark, cancelled at once
//!             (`add-exec-shared-accounts`, task 5.4)
//! ```
//!
//! Reads `GALATA_LEDGER_HL_MAIN` (the master's address) and
//! `GALATA_EXEC_HL_AGENT_KEY` (the API wallet's key) from its environment.
//! The master must have exactly one sub-account, for every step but
//! `master`. Prints no address and no
//! key; each venue answer is written to `<out-dir>` with every address
//! replaced by `<master>`, `<sub>` or `<agent>`, and no price or size.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use galata_exec::sign::{
    Action, Address, ApiKey, CancelOne, Grouping, Network, OrderKind, OrderWire, sign,
};
use serde_json::{Value, json};

/// A transfer between the master and a sub-account: what galata-exec must
/// not be able to sign. Here, in the probe, and never in galata-exec's
/// `Action`.
#[derive(serde::Serialize)]
struct SubAccountTransfer {
    #[serde(rename = "type")]
    kind: &'static str,
    #[serde(rename = "subAccountUser")]
    sub_account_user: String,
    #[serde(rename = "isDeposit")]
    is_deposit: bool,
    usd: u64,
}

const API: &str = "https://api.hyperliquid.xyz";
/// The order's distance below mid: it cannot fill.
const BELOW_MID: f64 = 0.7;
/// Above the venue's $10 minimum.
const NOTIONAL_USD: f64 = 11.0;

struct Probe {
    http: reqwest::Client,
    master: Address,
    sub: Address,
    key: ApiKey,
    out: std::path::PathBuf,
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

fn env(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set: run under gv run"))
}

impl Probe {
    async fn info(&self, body: Value) -> Value {
        self.http
            .post(format!("{API}/info"))
            .json(&body)
            .send()
            .await
            .expect("the venue answers")
            .json()
            .await
            .expect("as JSON")
    }

    async fn exchange<T: serde::Serialize>(&self, action: &T, vault: Option<Address>) -> Value {
        let nonce = now_ms();
        let signature = sign(&self.key, action, nonce, vault, Network::Mainnet);
        let body = json!({
            "action": action,
            "nonce": nonce,
            "signature": signature,
            "vaultAddress": vault.map(|v| v.text()),
        });
        let answer = self
            .http
            .post(format!("{API}/exchange"))
            .json(&body)
            .send()
            .await
            .expect("the venue answers");
        let text = answer.text().await.unwrap_or_default();
        serde_json::from_str(&text).unwrap_or(Value::String(text))
    }

    /// Every address replaced by its role.
    fn scrub(&self, value: &Value) -> Value {
        let mut text = value.to_string();
        for (address, role) in [
            (self.master, "<master>"),
            (self.sub, "<sub>"),
            (self.key.address(), "<agent>"),
        ] {
            let lower = address.text();
            text = text.replace(&lower, role);
            text = text.replace(&lower.to_uppercase().replacen("0X", "0x", 1), role);
        }
        serde_json::from_str(&text).unwrap()
    }

    fn keep(&self, name: &str, value: &Value) {
        std::fs::create_dir_all(&self.out).unwrap();
        let path = self.out.join(format!("{name}.json"));
        std::fs::write(
            &path,
            serde_json::to_string_pretty(&self.scrub(value)).unwrap(),
        )
        .unwrap();
        println!("kept {}", path.display());
    }

    /// BTC's asset number, size decimals and mid.
    async fn btc(&self) -> (u32, u32, f64) {
        let meta = self.info(json!({"type": "meta"})).await;
        let (index, asset) = meta["universe"]
            .as_array()
            .unwrap()
            .iter()
            .enumerate()
            .find(|(_, a)| a["name"] == "BTC")
            .expect("BTC is listed");
        let decimals = asset["szDecimals"].as_u64().unwrap() as u32;
        let mids = self.info(json!({"type": "allMids"})).await;
        let mid: f64 = mids["BTC"].as_str().unwrap().parse().unwrap();
        (index as u32, decimals, mid)
    }

    /// The order planned: post-only, far below mid, just above the minimum.
    async fn planned(&self) -> (u32, String, String) {
        let (asset, decimals, mid) = self.btc().await;
        let price = (mid * BELOW_MID).round();
        let step = 10f64.powi(-(decimals as i32));
        let size = ((NOTIONAL_USD / price) / step).ceil() * step;
        (
            asset,
            format!("{price}"),
            format!("{size:.*}", decimals as usize),
        )
    }

    async fn check(&self) {
        let agents = self
            .info(json!({"type": "extraAgents", "user": self.master.text()}))
            .await;
        let mine = agents.as_array().into_iter().flatten().find(|a| {
            a["address"].as_str().map(str::to_lowercase) == Some(self.key.address().text())
        });
        match mine {
            Some(agent) => println!(
                "the API wallet is approved by the master, named {:?}, valid until {}",
                agent["name"], agent["validUntil"]
            ),
            None => println!("the API wallet is NOT approved by the master: stop here"),
        }
        let mode = self
            .info(json!({"type": "userAbstraction", "user": self.sub.text()}))
            .await;
        println!("the sub-account's mode: {mode}");
        // A unified account's USDC is a spot balance: the perpetuals'
        // `withdrawable` reads 0 there.
        let spot = self
            .info(json!({"type": "spotClearinghouseState", "user": self.sub.text()}))
            .await;
        let usdc = spot["balances"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|b| b["coin"] == "USDC")
            .map(|b| b["total"].clone())
            .unwrap_or(Value::Null);
        println!("the sub-account holds {usdc} USDC as a spot balance");
        let (asset, price, size) = self.planned().await;
        println!(
            "planned: post-only buy of {size} BTC (asset {asset}) at {price}, {}% below mid",
            ((1.0 - BELOW_MID) * 100.0).round()
        );
    }

    async fn deadline(&self) {
        let (asset, price, size) = self.planned().await;
        let order = Action::Order {
            orders: vec![OrderWire {
                a: asset,
                b: true,
                p: price,
                s: size,
                r: false,
                t: OrderKind::limit("Alo"),
                c: Some(format!("0x{:032x}", now_ms())),
            }],
            grouping: Grouping::Na,
        };
        let placed = self.exchange(&order, Some(self.sub)).await;
        self.keep("order_on_sub", &placed);
        let oid = placed["response"]["data"]["statuses"][0]["resting"]["oid"].as_u64();
        let Some(oid) = oid else {
            println!("the order did not rest: {}", self.scrub(&placed));
            return;
        };
        println!("resting on the sub-account");
        let due = now_ms() + 15_000;
        let set = self
            .exchange(&Action::ScheduleCancel { time: Some(due) }, Some(self.sub))
            .await;
        self.keep("schedule_cancel_on_sub", &set);
        println!("deadline answer: {}", self.scrub(&set));
        let mut gone_at = None;
        for _ in 0..30 {
            tokio::time::sleep(Duration::from_secs(2)).await;
            let open = self
                .info(json!({"type": "openOrders", "user": self.sub.text()}))
                .await;
            let still = open
                .as_array()
                .into_iter()
                .flatten()
                .any(|o| o["oid"].as_u64() == Some(oid));
            if !still {
                gone_at = Some(now_ms());
                break;
            }
        }
        match gone_at {
            Some(at) => {
                println!(
                    "the order was cancelled {} ms after the deadline",
                    at as i64 - due as i64
                );
                let status = self
                    .info(json!({"type": "orderStatus", "user": self.sub.text(), "oid": oid}))
                    .await;
                let mut status = status;
                strip_figures(&mut status);
                self.keep("order_status_after_deadline", &status);
            }
            None => {
                println!("still resting a minute on: cancelling it by hand");
                let cancel = Action::Cancel {
                    cancels: vec![CancelOne { a: asset, o: oid }],
                };
                let done = self.exchange(&cancel, Some(self.sub)).await;
                self.keep("cleanup_cancel", &done);
            }
        }
        // Clear the deadline either way.
        let cleared = self
            .exchange(&Action::ScheduleCancel { time: None }, Some(self.sub))
            .await;
        self.keep("schedule_cancel_cleared", &cleared);
    }

    /// **The master signed for with no vault** (`add-exec-shared-accounts`,
    /// design D4): the API wallet the master approved places on the master
    /// itself where the request names no `vaultAddress`, under a client's
    /// mark, and cancels the order the same way.
    async fn master(&self) {
        let agents = self
            .info(json!({"type": "extraAgents", "user": self.master.text()}))
            .await;
        let approved = agents.as_array().into_iter().flatten().any(|a| {
            a["address"].as_str().map(str::to_lowercase) == Some(self.key.address().text())
        });
        if !approved {
            println!("the API wallet is NOT approved by the master: nothing was sent");
            return;
        }
        let open_before = self.open_on_master().await;
        let (asset, price, size) = self.planned().await;
        let cloid = galata_wire::client_id::ClientId::derive(1, &format!("probe-{}", now_ms()))
            .expect("a client id")
            .to_cloid();
        let order = Action::Order {
            orders: vec![OrderWire {
                a: asset,
                b: true,
                p: price,
                s: size,
                r: false,
                t: OrderKind::limit("Alo"),
                c: Some(cloid.clone()),
            }],
            grouping: Grouping::Na,
        };
        // No vault: the account that approved the wallet.
        let placed = self.exchange(&order, None).await;
        self.keep("order_on_master", &placed);
        let oid = placed["response"]["data"]["statuses"][0]["resting"]["oid"].as_u64();
        let Some(oid) = oid else {
            println!("the order did not rest: {}", self.scrub(&placed));
            return;
        };
        let resting = self.open_on_master().await;
        let seen = resting
            .iter()
            .any(|o| o["oid"].as_u64() == Some(oid) && o["cloid"].as_str() == Some(&cloid));
        println!("resting on the master, listed among its open orders under its client id: {seen}");
        let cancel = Action::Cancel {
            cancels: vec![CancelOne { a: asset, o: oid }],
        };
        let done = self.exchange(&cancel, None).await;
        self.keep("cancel_on_master", &done);
        println!("cancel answer: {}", self.scrub(&done));
        let mut gone = false;
        for _ in 0..10 {
            let open = self.open_on_master().await;
            if !open.iter().any(|o| o["oid"].as_u64() == Some(oid)) {
                gone = open.len() == open_before.len();
                break;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        println!(
            "the order is gone and the master's other open orders are as many as before: {gone}"
        );
        let mut status = self
            .info(json!({"type": "orderStatus", "user": self.master.text(), "oid": oid}))
            .await;
        strip_figures(&mut status);
        self.keep("order_status_on_master", &status);
    }

    /// The master's open orders on the main dex.
    async fn open_on_master(&self) -> Vec<Value> {
        self.info(json!({"type": "openOrders", "user": self.master.text()}))
            .await
            .as_array()
            .cloned()
            .unwrap_or_default()
    }

    async fn transfer(&self) {
        let transfer = SubAccountTransfer {
            kind: "subAccountTransfer",
            sub_account_user: self.sub.text(),
            is_deposit: true,
            usd: 1_000_000,
        };
        let answer = self.exchange(&transfer, None).await;
        self.keep("sub_account_transfer_by_agent", &answer);
        println!("transfer answer: {}", self.scrub(&answer));
    }

    async fn cloid(&self) {
        let orders = self
            .info(json!({"type": "historicalOrders", "user": self.master.text()}))
            .await;
        let fills = self
            .info(json!({"type": "userFills", "user": self.master.text()}))
            .await;
        let with_cloid: Vec<u64> = orders
            .as_array()
            .into_iter()
            .flatten()
            .filter(|o| o["order"]["cloid"].is_string())
            .filter_map(|o| o["order"]["oid"].as_u64())
            .collect();
        let fills = fills.as_array().cloned().unwrap_or_default();
        let fill_has_cloid = fills.iter().any(|f| f.get("cloid").is_some());
        let joined = fills
            .iter()
            .filter(|f| f["oid"].as_u64().is_some_and(|o| with_cloid.contains(&o)))
            .count();
        println!(
            "{} recent orders carry a client id; fills carry one themselves: {fill_has_cloid}; \
             {joined} fills join an order with a client id by oid",
            with_cloid.len()
        );
        let keys = |v: Option<&Value>| {
            v.and_then(Value::as_object)
                .map(|o| o.keys().cloned().collect::<Vec<_>>())
                .unwrap_or_default()
        };
        self.keep(
            "cloid_fields",
            &json!({
                "order_fields": keys(orders.as_array().and_then(|a| a.first()).map(|o| &o["order"])),
                "fill_fields": keys(fills.first()),
                "fills_carry_cloid": fill_has_cloid,
                "fills_joined_by_oid": joined > 0,
            }),
        );
    }
}

/// No price or size in a kept answer.
fn strip_figures(value: &mut Value) {
    match value {
        Value::Object(map) => {
            for key in ["limitPx", "sz", "origSz", "px", "triggerPx"] {
                if map.contains_key(key) {
                    map.insert(key.into(), Value::String("<figure>".into()));
                }
            }
            map.values_mut().for_each(strip_figures);
        }
        Value::Array(items) => items.iter_mut().for_each(strip_figures),
        _ => {}
    }
}

#[tokio::main]
async fn main() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let mut args = std::env::args().skip(1);
    let step = args
        .next()
        .expect("a step: check, deadline, transfer, cloid or master");
    let out = std::path::PathBuf::from(args.next().expect("an out-dir"));
    let master = Address::parse(&env("GALATA_LEDGER_HL_MAIN")).expect("the master's address");
    let key = ApiKey::parse(&env("GALATA_EXEC_HL_AGENT_KEY")).expect("the API wallet's key");
    let http = reqwest::Client::new();
    let subs: Value = http
        .post(format!("{API}/info"))
        .json(&json!({"type": "subAccounts", "user": master.text()}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let subs = subs.as_array().cloned().unwrap_or_default();
    // The master's own step needs no sub-account, and names none.
    let sub = if step == "master" {
        master
    } else {
        assert_eq!(
            subs.len(),
            1,
            "the master must have exactly one sub-account (<master>_s1); it has {}",
            subs.len()
        );
        Address::parse(subs[0]["subAccountUser"].as_str().unwrap()).unwrap()
    };
    let probe = Probe {
        http,
        master,
        sub,
        key,
        out,
    };
    match step.as_str() {
        "check" => probe.check().await,
        "deadline" => probe.deadline().await,
        "transfer" => probe.transfer().await,
        "cloid" => probe.cloid().await,
        "master" => probe.master().await,
        other => panic!("no step {other}"),
    }
}
