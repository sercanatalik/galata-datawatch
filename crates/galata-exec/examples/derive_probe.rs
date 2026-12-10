//! **Derive's venue facts, probed on mainnet** (`add-derive-algo-execution`,
//! task 6.1, design D12). Not shipped: run by hand, each step that places an
//! order only with the owner's go-ahead.
//!
//! ```text
//! gv run --only DERIVE_WALLET,FP_KEY,EXEC_KEY,GUARD_KEY,PROBE_KEY -- \
//!   cargo run -p galata-exec --example derive_probe -- <step> <ledger root> <wallet alias> <alias>
//!
//!   keys    each key's scopes, subaccounts (by alias) and expiry, as the venue
//!           states them                                      places nothing
//!   debug    an ETH-PERP buy at the lowest price the venue takes, signed
//!            here, and the hashes the venue computes for it
//!            (private/order_debug)                            places nothing
//!   place    the same order, post-only as an MMP order, then cancelled at
//!            once; what rests after is counted        one order, owner's go-ahead
//!   replace  one such order, replaced once, then cancelled          go-ahead
//!   expiry   one such order signed for 30 s, watched until it is gone go-ahead
//!   guard    one such order from the exec key, cancel_all from the guard's
//!                                                                    go-ahead
//!   scope    one such order on a subaccount the exec key is not limited to
//!            (LEDGER_KEY reads that subaccount's id)                 go-ahead
//!   cod      cancel-on-disconnect on with the probe key, an MMP and a plain
//!            order over a socket that then drops                     go-ahead
//!   mmp      a small ETH MMP amount limit, one taker buy at minimum size,
//!            the position closed after                    TRADES, go-ahead
//!   check    galata-exec's start check (`galata_exec::derive`) with the exec
//!            and guard keys; `<alias>` is the declared aliases, comma-separated
//!                                                             places nothing
//!   subaccount  each declared subaccount's manager and universe, as the
//!            venue states them; `<alias>` comma-separated     places nothing
//!   mmp-state  each subaccount's MMP settings, as the exec key reads
//!            them; `<alias>` comma-separated              places nothing
//!   positions  what the subaccount holds and has open        places nothing
//!   history  the probe's orders and trades on the subaccount, saved to
//!            `$PROBE_OUT` with only allowlisted fields       places nothing
//! ```
//!
//! **Nothing private is printed**: no wallet, no subaccount id, no key and no
//! signature; subaccounts by the ledger's aliases, keys by their public
//! addresses.

use std::collections::BTreeMap;
use std::str::FromStr;

use galata_datawatch::adapters::derive_xyz::sign::SessionKey;
use galata_datawatch::config::Secret;
use galata_datawatch::ledger::accounts::{Bindings, FingerprintKey, fingerprint};
use galata_exec::derive_sign::{
    self, Action, Chain, OrderKey, TRADE_MODULE, TradeOrder, parse_address, to_hex,
};
use galata_wire::Account;
use rust_decimal::Decimal;
use serde_json::{Value, json};

const REST: &str = "https://api.derive.xyz/v3";
const INSTRUMENT: &str = "ETH-PERP";

fn env(name: &str) -> Result<String, String> {
    std::env::var(name).map_err(|_| format!("{name} is not set"))
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

/// A request signed as the ledger's are: the wallet, the time in ms, and the
/// session key's EIP-191 signature of that time.
async fn private(
    http: &reqwest::Client,
    method: &str,
    wallet: &str,
    key: &SessionKey,
    body: Value,
) -> Result<Value, String> {
    let time = now_ms().to_string();
    let answer = http
        .post(format!("{REST}/{method}"))
        .header("X-DeriveWallet", wallet)
        .header("X-DeriveTimestamp", &time)
        .header("X-DeriveSignature", key.sign(&time))
        .json(&body)
        .send()
        .await
        .map_err(|e| format!("{method}: {}", e.without_url()))?;
    let status = answer.status();
    let value: Value = answer.json().await.map_err(|e| format!("{method}: {e}"))?;
    if let Some(error) = value.get("error") {
        return Err(format!(
            "{method} refused ({status}): code {} {} {}",
            error["code"], error["message"], error["data"]
        ));
    }
    Ok(value["result"].clone())
}

async fn public(http: &reqwest::Client, method: &str, body: Value) -> Result<Value, String> {
    let value: Value = http
        .post(format!("{REST}/{method}"))
        .json(&body)
        .send()
        .await
        .map_err(|e| format!("{method}: {}", e.without_url()))?
        .json()
        .await
        .map_err(|e| format!("{method}: {e}"))?;
    Ok(value["result"].clone())
}

/// **The wallet's subaccount ids, by the ledger's aliases.**
async fn aliases(
    http: &reqwest::Client,
    master: &str,
    wallet: &str,
    key: &SessionKey,
    fp: &FingerprintKey,
    bindings: &Bindings,
) -> Result<BTreeMap<String, u64>, String> {
    let master = Account::new(master.to_string()).map_err(|e| e.to_string())?;
    let result = private(
        http,
        "private/get_subaccounts",
        wallet,
        key,
        json!({ "wallet": wallet }),
    )
    .await?;
    let mut out = BTreeMap::new();
    for id in result["subaccount_ids"].as_array().into_iter().flatten() {
        let Some(id) = id.as_u64() else { continue };
        if let Some(alias) = bindings.alias_of(&master, &fingerprint(fp, &id.to_string())) {
            out.insert(alias.as_str().to_string(), id);
        }
    }
    Ok(out)
}

fn session(var: &str) -> Result<SessionKey, String> {
    SessionKey::from_secret(&Secret::new(env(var)?)).map_err(|e| format!("{var}: {e}"))
}

async fn keys(
    http: &reqwest::Client,
    wallet: &str,
    by_alias: &BTreeMap<String, u64>,
) -> Result<(), String> {
    let exec = session("EXEC_KEY")?;
    let result = private(
        http,
        "private/session_keys",
        wallet,
        &exec,
        json!({ "wallet": wallet }),
    )
    .await?;
    let alias_of: BTreeMap<u64, &String> = by_alias.iter().map(|(a, id)| (*id, a)).collect();
    for var in ["EXEC_KEY", "GUARD_KEY", "PROBE_KEY"] {
        let address = session(var)?.address().to_ascii_lowercase();
        let Some(k) = result["public_session_keys"].as_array().and_then(|keys| {
            keys.iter().find(|k| {
                k["public_session_key"]
                    .as_str()
                    .is_some_and(|p| p.to_ascii_lowercase() == address)
            })
        }) else {
            println!("{var} {address}: NOT REGISTERED on the wallet");
            continue;
        };
        let subaccounts: Vec<String> = k["subaccount_ids"]
            .as_array()
            .map(|ids| {
                ids.iter()
                    .map(|id| {
                        id.as_u64()
                            .and_then(|id| alias_of.get(&id).map(|a| a.to_string()))
                            .unwrap_or_else(|| "a subaccount the ledger has no alias for".into())
                    })
                    .collect()
            })
            .unwrap_or_else(|| vec!["(not limited: every subaccount)".into()]);
        let days = k["expiry_sec"]
            .as_i64()
            .map(|e| (e - now_ms() / 1000) / 86_400);
        println!(
            "{var} {address}: protocol {} offchain {} subaccounts {subaccounts:?} expires in {days:?} days",
            k["protocol_scopes"], k["offchain_scopes"]
        );
    }
    Ok(())
}

async fn debug(
    http: &reqwest::Client,
    wallet: &str,
    by_alias: &BTreeMap<String, u64>,
    alias: &str,
    place: bool,
) -> Result<(), String> {
    let subaccount_id = *by_alias
        .get(alias)
        .ok_or_else(|| format!("the ledger binds no {alias}"))?;
    let instrument = public(
        http,
        "public/get_instrument",
        json!({ "instrument_name": INSTRUMENT }),
    )
    .await?;
    let ticker = public(
        http,
        "public/get_ticker",
        json!({ "instrument_name": INSTRUMENT }),
    )
    .await?;
    let num = |v: &Value| Decimal::from_str(v.as_str().unwrap_or("0")).unwrap_or_default();
    let tick = num(&instrument["tick_size"]);
    let amount = num(&instrument["minimum_amount"]);
    // The v3 ticker's short names: `I` the index, `minp` the lowest price
    // the venue takes now.
    let index = num(&ticker["I"]);
    let lowest = num(&ticker["minp"]);
    // As far below the market as the venue takes, on the tick: post-only,
    // it cannot fill.
    let price = (lowest / tick).ceil() * tick;
    if price <= Decimal::ZERO || index <= Decimal::ZERO {
        return Err(format!(
            "{INSTRUMENT}'s ticker states no index or lowest price"
        ));
    }
    let asset = parse_address(instrument["base_asset_address"].as_str().unwrap_or(""))
        .ok_or("no base asset address")?;
    let sub_id = u128::from_str(instrument["base_asset_sub_id"].as_str().unwrap_or("0"))
        .map_err(|e| e.to_string())?;
    let key = OrderKey::from_hex(&env("EXEC_KEY")?).map_err(|e| e.to_string())?;
    let owner = parse_address(wallet).ok_or("the wallet is not an address")?;
    let max_fee = Decimal::from(100);
    let order = TradeOrder {
        asset,
        sub_id,
        limit_price: price,
        amount,
        max_fee,
        recipient_id: subaccount_id,
        is_bid: true,
    };
    let data = derive_sign::trade_data(&order).map_err(|e| e.to_string())?;
    let ms = now_ms() as u64;
    let action = Action {
        subaccount_id,
        nonce: ms * 1_000_000 + (ms % 1000) * 1000,
        module: TRADE_MODULE,
        data: data.clone(),
        expiry: ms / 1000 + 600,
        owner,
        signer: key.address(),
    };
    let digest = derive_sign::digest(Chain::Mainnet, &action);
    let signature = key.sign(&digest);
    let session = session("EXEC_KEY")?;
    let body = json!({
        "subaccount_id": subaccount_id,
        "instrument_name": INSTRUMENT,
        "direction": "buy",
        "limit_price": price.to_string(),
        "amount": amount.normalize().to_string(),
        "max_fee": max_fee.to_string(),
        "nonce": action.nonce.to_string(),
        "signature_expiry_sec": action.expiry,
        "signer": to_hex(&action.signer),
        "signature": to_hex(&signature),
        "order_type": "limit",
        "time_in_force": "post_only",
        "mmp": true,
        "label": if place { "probe-place" } else { "probe-debug" },
    });
    if place {
        return place_and_cancel(http, wallet, &session, subaccount_id, body, &price, index).await;
    }
    let result = private(http, "private/order_debug", wallet, &session, body).await?;
    let ours = BTreeMap::from([
        ("encoded_data", to_hex(&data)),
        ("encoded_data_hashed", to_hex(&sha3_keccak(&data))),
        ("action_hash", to_hex(&derive_sign::action_hash(&action))),
        ("typed_data_hash", to_hex(&digest)),
    ]);
    println!("{INSTRUMENT} buy {amount} at {price} (index {index}) on {alias}:");
    for (field, mine) in &ours {
        let venue = result[*field]
            .as_str()
            .unwrap_or("(not stated)")
            .to_ascii_lowercase();
        let same = venue == *mine;
        println!("  {field:<20} {}", if same { "same" } else { "DIFFERENT" });
    }
    let signer = |f: &str| result[f].as_str().unwrap_or("").to_ascii_lowercase();
    let ours = to_hex(&key.address());
    let wallet_lc = wallet.to_ascii_lowercase();
    println!(
        "  recovered_signer as stated: {}",
        match &result["recovered_signer"] {
            Value::Null => "null".to_string(),
            Value::String(_) => "a string".to_string(),
            other => format!("{other}"),
        }
    );
    for f in ["expected_signer", "recovered_signer"] {
        let s = signer(f);
        let who = if s == ours {
            "our exec key".to_string()
        } else if s == wallet_lc {
            "the wallet".to_string()
        } else if s.is_empty() {
            "(not stated)".to_string()
        } else {
            format!("another address {s}")
        };
        println!("  {f:<20} {who}");
    }
    println!(
        "  recovered signer     {}",
        if !signer("recovered_signer").is_empty()
            && signer("recovered_signer") == signer("expected_signer")
        {
            "the expected one"
        } else {
            "NOT the expected one"
        }
    );
    Ok(())
}

/// **Place the order, then cancel it at once**, and confirm nothing rests.
async fn place_and_cancel(
    http: &reqwest::Client,
    wallet: &str,
    session: &SessionKey,
    subaccount_id: u64,
    body: Value,
    price: &Decimal,
    index: Decimal,
) -> Result<(), String> {
    println!("{INSTRUMENT} post-only MMP buy 0.1 at {price} (index {index}):");
    let placed = private(http, "private/order", wallet, session, body).await;
    let order = match placed {
        Ok(result) => result["order"].clone(),
        Err(why) => {
            println!("  placed               REFUSED: {why}");
            return Ok(());
        }
    };
    println!(
        "  placed               accepted, status {}, filled {}, label {}, mmp {}",
        order["order_status"], order["filled_amount"], order["label"], order["mmp"]
    );
    let order_id = order["order_id"].as_str().unwrap_or_default().to_string();
    let cancelled = private(
        http,
        "private/cancel",
        wallet,
        session,
        json!({ "subaccount_id": subaccount_id, "instrument_name": INSTRUMENT, "order_id": order_id }),
    )
    .await;
    match cancelled {
        Ok(result) => println!("  cancelled            status {}", result["order_status"]),
        Err(why) => println!("  cancelled            REFUSED: {why}"),
    }
    let open = private(
        http,
        "private/get_open_orders",
        wallet,
        session,
        json!({ "subaccount_id": subaccount_id }),
    )
    .await?;
    let resting = open["orders"].as_array().map_or(0, Vec::len);
    println!("  open orders after    {resting}");
    Ok(())
}

// ---- the remaining venue facts (task 6.1) -----------------------------------

static NONCE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// ETH-PERP as the venue states it now, and the subaccount probed.
struct Market {
    subaccount_id: u64,
    asset: derive_sign::Address,
    sub_id: u128,
    tick: Decimal,
    amount: Decimal,
    index: Decimal,
    lowest: Decimal,
    highest: Decimal,
    bid: Decimal,
    ask: Decimal,
}

async fn market(http: &reqwest::Client, subaccount_id: u64) -> Result<Market, String> {
    let instrument = public(
        http,
        "public/get_instrument",
        json!({ "instrument_name": INSTRUMENT }),
    )
    .await?;
    let ticker = public(
        http,
        "public/get_ticker",
        json!({ "instrument_name": INSTRUMENT }),
    )
    .await?;
    let num = |v: &Value| Decimal::from_str(v.as_str().unwrap_or("0")).unwrap_or_default();
    Ok(Market {
        subaccount_id,
        asset: parse_address(instrument["base_asset_address"].as_str().unwrap_or(""))
            .ok_or("no base asset address")?,
        sub_id: u128::from_str(instrument["base_asset_sub_id"].as_str().unwrap_or("0"))
            .map_err(|e| e.to_string())?,
        tick: num(&instrument["tick_size"]),
        amount: num(&instrument["minimum_amount"]),
        index: num(&ticker["I"]),
        lowest: num(&ticker["minp"]),
        highest: num(&ticker["maxp"]),
        bid: num(&ticker["b"]),
        ask: num(&ticker["a"]),
    })
}

impl Market {
    /// The lowest price the venue takes, on the tick: a buy there cannot fill.
    fn far_bid(&self) -> Decimal {
        (self.lowest / self.tick).ceil() * self.tick
    }
}

/// **A signed order's body**, by the key in `key_var`.
#[allow(clippy::too_many_arguments)]
fn order_body(
    wallet: &str,
    key_var: &str,
    m: &Market,
    is_bid: bool,
    price: Decimal,
    tif: &str,
    mmp: bool,
    lifetime_secs: u64,
    label: &str,
) -> Result<Value, String> {
    let key = OrderKey::from_hex(&env(key_var)?).map_err(|e| e.to_string())?;
    let max_fee = Decimal::from(100);
    let data = derive_sign::trade_data(&TradeOrder {
        asset: m.asset,
        sub_id: m.sub_id,
        limit_price: price,
        amount: m.amount,
        max_fee,
        recipient_id: m.subaccount_id,
        is_bid,
    })
    .map_err(|e| e.to_string())?;
    let ms = now_ms() as u64;
    let n = NONCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let action = Action {
        subaccount_id: m.subaccount_id,
        nonce: ms * 1_000_000 + (n % 1_000_000),
        module: TRADE_MODULE,
        data,
        expiry: ms / 1000 + lifetime_secs,
        owner: parse_address(wallet).ok_or("the wallet is not an address")?,
        signer: key.address(),
    };
    let signature = key.sign(&derive_sign::digest(Chain::Mainnet, &action));
    Ok(json!({
        "subaccount_id": m.subaccount_id,
        "instrument_name": INSTRUMENT,
        "direction": if is_bid { "buy" } else { "sell" },
        "limit_price": price.to_string(),
        "amount": m.amount.normalize().to_string(),
        "max_fee": max_fee.to_string(),
        "nonce": action.nonce.to_string(),
        "signature_expiry_sec": action.expiry,
        "signer": to_hex(&action.signer),
        "signature": to_hex(&signature),
        "order_type": "limit",
        "time_in_force": tif,
        "mmp": mmp,
        "label": label,
    }))
}

async fn open_labels(
    http: &reqwest::Client,
    wallet: &str,
    key: &SessionKey,
    subaccount_id: u64,
) -> Result<Vec<String>, String> {
    let open = private(
        http,
        "private/get_open_orders",
        wallet,
        key,
        json!({ "subaccount_id": subaccount_id }),
    )
    .await?;
    Ok(open["orders"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|o| o["label"].as_str().unwrap_or("").to_string())
        .collect())
}

async fn cancel_all(
    http: &reqwest::Client,
    wallet: &str,
    key: &SessionKey,
    subaccount_id: u64,
) -> Result<(), String> {
    private(
        http,
        "private/cancel_all",
        wallet,
        key,
        json!({ "subaccount_id": subaccount_id }),
    )
    .await?;
    Ok(())
}

/// 2. `private/replace` keeps the label.
async fn replace(http: &reqwest::Client, wallet: &str, m: &Market) -> Result<(), String> {
    let exec = session("EXEC_KEY")?;
    let first = private(
        http,
        "private/order",
        wallet,
        &exec,
        order_body(
            wallet,
            "EXEC_KEY",
            m,
            true,
            m.far_bid(),
            "post_only",
            true,
            600,
            "probe-replace",
        )?,
    )
    .await?;
    let id = first["order"]["order_id"]
        .as_str()
        .unwrap_or_default()
        .to_string();
    println!(
        "  placed               status {}, label {}",
        first["order"]["order_status"], first["order"]["label"]
    );
    let mut body = order_body(
        wallet,
        "EXEC_KEY",
        m,
        true,
        m.far_bid() + m.tick,
        "post_only",
        true,
        600,
        "probe-replace",
    )?;
    body["order_id_to_cancel"] = json!(id);
    match private(http, "private/replace", wallet, &exec, body).await {
        Ok(r) => println!(
            "  replaced             new status {}, new label {}, price {}; the old one {}",
            r["order"]["order_status"],
            r["order"]["label"],
            r["order"]["limit_price"],
            r["cancelled_order"]["order_status"]
        ),
        Err(why) => println!("  replaced             REFUSED: {why}"),
    }
    cancel_all(http, wallet, &exec, m.subaccount_id).await?;
    println!(
        "  open after           {:?}",
        open_labels(http, wallet, &exec, m.subaccount_id).await?
    );
    Ok(())
}

/// 3. An MMP order is gone once its signature lapses.
async fn expiry(http: &reqwest::Client, wallet: &str, m: &Market) -> Result<(), String> {
    let exec = session("EXEC_KEY")?;
    let lifetime = 30;
    let placed = private(
        http,
        "private/order",
        wallet,
        &exec,
        order_body(
            wallet,
            "EXEC_KEY",
            m,
            true,
            m.far_bid(),
            "post_only",
            true,
            lifetime,
            "probe-expiry",
        )?,
    )
    .await?;
    let id = placed["order"]["order_id"]
        .as_str()
        .unwrap_or_default()
        .to_string();
    println!(
        "  placed               status {}, signature lapses in {lifetime} s",
        placed["order"]["order_status"]
    );
    let start = std::time::Instant::now();
    loop {
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
        let open = open_labels(http, wallet, &exec, m.subaccount_id).await?;
        let waited = start.elapsed().as_secs();
        if !open.iter().any(|l| l == "probe-expiry") {
            let order = private(
                http,
                "private/get_order",
                wallet,
                &exec,
                json!({ "subaccount_id": m.subaccount_id, "order_id": id }),
            )
            .await;
            let status = order
                .map(|o| o["order_status"].to_string())
                .unwrap_or_else(|e| e);
            println!("  gone after           {waited} s, status {status}");
            return Ok(());
        }
        if waited > 180 {
            println!("  STILL OPEN after     {waited} s: cancelling it");
            cancel_all(http, wallet, &exec, m.subaccount_id).await?;
            return Ok(());
        }
    }
}

/// 6. The guard's `cancel_all` cancels exec's orders.
async fn guard(http: &reqwest::Client, wallet: &str, m: &Market) -> Result<(), String> {
    let exec = session("EXEC_KEY")?;
    private(
        http,
        "private/order",
        wallet,
        &exec,
        order_body(
            wallet,
            "EXEC_KEY",
            m,
            true,
            m.far_bid(),
            "post_only",
            true,
            600,
            "probe-guard",
        )?,
    )
    .await?;
    println!(
        "  placed by exec       open {:?}",
        open_labels(http, wallet, &exec, m.subaccount_id).await?
    );
    cancel_all(http, wallet, &session("GUARD_KEY")?, m.subaccount_id).await?;
    let open = open_labels(http, wallet, &exec, m.subaccount_id).await?;
    println!("  after guard's cancel_all  open {open:?}");
    if !open.is_empty() {
        cancel_all(http, wallet, &exec, m.subaccount_id).await?;
    }
    Ok(())
}

/// 7. A key limited to two subaccounts is refused on a third.
async fn scope(
    http: &reqwest::Client,
    wallet: &str,
    other_id: u64,
    m: &Market,
) -> Result<(), String> {
    let exec = session("EXEC_KEY")?;
    let other = Market {
        subaccount_id: other_id,
        ..market(http, other_id).await?
    };
    let _ = m;
    match private(
        http,
        "private/order",
        wallet,
        &exec,
        order_body(
            wallet,
            "EXEC_KEY",
            &other,
            true,
            other.far_bid(),
            "post_only",
            true,
            600,
            "probe-scope",
        )?,
    )
    .await
    {
        Ok(r) => {
            println!(
                "  ACCEPTED on the other subaccount, status {}: cancelling",
                r["order"]["order_status"]
            );
            cancel_all(http, wallet, &exec, other_id).await?;
        }
        Err(why) => println!("  refused              {why}"),
    }
    Ok(())
}

/// Check 4, cancel-on-disconnect: on, then an MMP and a plain order over a
/// socket that is dropped.
async fn cod(http: &reqwest::Client, wallet: &str, m: &Market) -> Result<(), String> {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message;
    // On, over a socket logged in with the probe key: the setting is the
    // wallet's, and taken over the socket.
    {
        let probe = session("PROBE_KEY")?;
        let (mut ws, _) = tokio_tungstenite::connect_async("wss://api.derive.xyz/v3/ws")
            .await
            .map_err(|e| format!("the socket: {e}"))?;
        let time = now_ms().to_string();
        let msg = |id: u64, method: &str, params: Value| {
            Message::Text(
                json!({ "id": id, "method": method, "params": params })
                    .to_string()
                    .into(),
            )
        };
        ws.send(msg(
            1,
            "public/login",
            json!({ "wallet": wallet, "timestamp": time, "signature": probe.sign(&time) }),
        ))
        .await
        .map_err(|e| e.to_string())?;
        ws.send(msg(
            2,
            "private/set_cancel_on_disconnect",
            json!({ "wallet": wallet, "enabled": true }),
        ))
        .await
        .map_err(|e| e.to_string())?;
        let mut answered = 0;
        while answered < 2 {
            let Some(Ok(Message::Text(text))) = ws.next().await else {
                break;
            };
            let v: Value = serde_json::from_str(&text).unwrap_or_default();
            if let Some(id) = v["id"].as_u64() {
                answered += 1;
                let what = match v.get("error") {
                    Some(e) => format!("REFUSED {e}"),
                    None => format!("ok {}", v["result"]),
                };
                println!("  probe socket #{id}      {what}");
            }
        }
        drop(ws);
    }
    let (mut ws, _) = tokio_tungstenite::connect_async("wss://api.derive.xyz/v3/ws")
        .await
        .map_err(|e| format!("the socket: {e}"))?;
    let exec = session("EXEC_KEY")?;
    let time = now_ms().to_string();
    let send = |id: u64, method: &str, params: Value| {
        Message::Text(
            json!({ "id": id, "method": method, "params": params })
                .to_string()
                .into(),
        )
    };
    ws.send(send(
        1,
        "public/login",
        json!({ "wallet": wallet, "timestamp": time, "signature": exec.sign(&time) }),
    ))
    .await
    .map_err(|e| e.to_string())?;
    ws.send(send(
        2,
        "private/order",
        order_body(
            wallet,
            "EXEC_KEY",
            m,
            true,
            m.far_bid(),
            "post_only",
            true,
            600,
            "probe-cod-mmp",
        )?,
    ))
    .await
    .map_err(|e| e.to_string())?;
    ws.send(send(
        3,
        "private/order",
        order_body(
            wallet,
            "EXEC_KEY",
            m,
            true,
            m.far_bid(),
            "post_only",
            false,
            600,
            "probe-cod-plain",
        )?,
    ))
    .await
    .map_err(|e| e.to_string())?;
    let mut answered = 0;
    while answered < 3 {
        let Some(Ok(Message::Text(text))) = ws.next().await else {
            break;
        };
        let v: Value = serde_json::from_str(&text).unwrap_or_default();
        if let Some(id) = v["id"].as_u64() {
            answered += 1;
            let what = if v.get("error").is_some() {
                format!("REFUSED {}", v["error"])
            } else {
                "ok".into()
            };
            println!("  over the socket #{id}   {what}");
        }
    }
    println!(
        "  open before the drop {:?}",
        open_labels(http, wallet, &exec, m.subaccount_id).await?
    );
    drop(ws);
    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    println!(
        "  open after the drop  {:?}",
        open_labels(http, wallet, &exec, m.subaccount_id).await?
    );
    cancel_all(http, wallet, &exec, m.subaccount_id).await?;
    println!(
        "  open after cleanup   {:?}",
        open_labels(http, wallet, &exec, m.subaccount_id).await?
    );
    Ok(())
}

fn without_ids(v: &Value) -> Value {
    match v {
        Value::Object(o) => Value::Object(
            o.iter()
                .filter(|(k, _)| !k.contains("subaccount") && *k != "wallet")
                .map(|(k, v)| (k.clone(), without_ids(v)))
                .collect(),
        ),
        Value::Array(a) => Value::Array(a.iter().map(without_ids).collect()),
        other => other.clone(),
    }
}

/// Check 5, an MMP amount-limit trip freezes ETH: one minimum-size buy, then
/// the position closed.
async fn mmp(http: &reqwest::Client, wallet: &str, m: &Market) -> Result<(), String> {
    let probe = session("PROBE_KEY")?;
    let exec = session("EXEC_KEY")?;
    let set = |amount: &str, delta: &str| {
        json!({
            "subaccount_id": m.subaccount_id, "currency": "ETH",
            "mmp_frozen_time": 0, "mmp_interval": 10_000,
            "mmp_amount_limit": amount, "mmp_delta_limit": delta,
        })
    };
    private(
        http,
        "private/set_mmp_config",
        wallet,
        &probe,
        set("0.05", "0"),
    )
    .await?;
    let config = private(
        http,
        "private/get_mmp_config",
        wallet,
        &probe,
        json!({ "subaccount_id": m.subaccount_id, "currency": "ETH" }),
    )
    .await?;
    println!("  mmp set              {}", without_ids(&config));
    // A taker buy at a little over the ask: it fills, and trips the limit.
    let price = ((m.ask * Decimal::new(1005, 3)) / m.tick).ceil() * m.tick;
    let price = price.min(m.highest);
    let bought = private(
        http,
        "private/order",
        wallet,
        &exec,
        order_body(
            wallet,
            "EXEC_KEY",
            m,
            true,
            price,
            "ioc",
            true,
            600,
            "probe-mmp-buy",
        )?,
    )
    .await;
    match &bought {
        Ok(r) => println!(
            "  bought               status {}, filled {} at {}",
            r["order"]["order_status"], r["order"]["filled_amount"], r["order"]["average_price"]
        ),
        Err(e) => println!("  buy REFUSED          {e}"),
    }
    let after = private(
        http,
        "private/get_mmp_config",
        wallet,
        &probe,
        json!({ "subaccount_id": m.subaccount_id, "currency": "ETH" }),
    )
    .await?;
    println!("  mmp after the fill   {}", without_ids(&after));
    // A further MMP order: refused while frozen.
    match private(
        http,
        "private/order",
        wallet,
        &exec,
        order_body(
            wallet,
            "EXEC_KEY",
            m,
            true,
            m.far_bid(),
            "post_only",
            true,
            600,
            "probe-mmp-frozen",
        )?,
    )
    .await
    {
        Ok(r) => {
            println!(
                "  an MMP order while frozen: ACCEPTED, status {}",
                r["order"]["order_status"]
            );
            cancel_all(http, wallet, &exec, m.subaccount_id).await?;
        }
        Err(e) => println!("  an MMP order while frozen: refused {e}"),
    }
    let reset = private(
        http,
        "private/reset_mmp",
        wallet,
        &probe,
        json!({ "subaccount_id": m.subaccount_id, "currency": "ETH" }),
    )
    .await;
    println!(
        "  reset                {}",
        match &reset {
            Ok(r) => r.to_string(),
            Err(e) => e.clone(),
        }
    );
    // Close: a plain taker sell of what was bought.
    if bought.as_ref().is_ok_and(|r| {
        r["order"]["filled_amount"]
            .as_str()
            .is_some_and(|f| f != "0")
    }) {
        let fresh = market(http, m.subaccount_id).await?;
        let price =
            (((fresh.bid * Decimal::new(995, 3)) / m.tick).floor() * m.tick).max(fresh.lowest);
        let sold = private(
            http,
            "private/order",
            wallet,
            &exec,
            order_body(
                wallet,
                "EXEC_KEY",
                &fresh,
                false,
                price,
                "ioc",
                false,
                600,
                "probe-mmp-close",
            )?,
        )
        .await;
        match sold {
            Ok(r) => println!(
                "  closed               status {}, filled {} at {}",
                r["order"]["order_status"],
                r["order"]["filled_amount"],
                r["order"]["average_price"]
            ),
            Err(e) => println!("  close REFUSED        {e}  -- the 0.1 ETH-PERP long stands"),
        }
    }
    // Operating limits, for the owner to change: 1 ETH traded or 1 ETH of
    // net delta within ten seconds freezes ETH until reset.
    private(
        http,
        "private/set_mmp_config",
        wallet,
        &probe,
        set("1", "1"),
    )
    .await?;
    let last = private(
        http,
        "private/get_mmp_config",
        wallet,
        &probe,
        json!({ "subaccount_id": m.subaccount_id, "currency": "ETH" }),
    )
    .await?;
    println!("  mmp left at          {}", without_ids(&last));
    Ok(())
}

/// The fields a saved answer keeps: what the venue did with each order, and
/// when. No id, address, signature, nonce, price, size or fee.
const KEPT: [&str; 14] = [
    "instrument_name",
    "direction",
    "order_type",
    "time_in_force",
    "mmp",
    "label",
    "order_status",
    "cancel_reason",
    "creation_timestamp",
    "last_update_timestamp",
    "signature_expiry_sec",
    "liquidity_role",
    "timestamp",
    "trade_status",
];

fn kept(row: &Value) -> Value {
    Value::Object(
        KEPT.iter()
            .filter_map(|k| row.get(*k).map(|v| (k.to_string(), v.clone())))
            .collect(),
    )
}

/// The probe's orders and trades on the subaccount, as the venue states
/// them, kept to [`KEPT`] and written under `$PROBE_OUT`.
async fn history(http: &reqwest::Client, wallet: &str, subaccount_id: u64) -> Result<(), String> {
    let exec = session("EXEC_KEY")?;
    let out = std::path::PathBuf::from(env("PROBE_OUT")?);
    let to = now_ms() as u64;
    let from = to - 24 * 3600 * 1000;
    let window = json!({ "subaccount_id": subaccount_id, "from_timestamp": from, "to_timestamp": to, "page_size": 1000 });
    let orders = private(
        http,
        "private/get_order_history",
        wallet,
        &exec,
        window.clone(),
    )
    .await?;
    let mut by_status = BTreeMap::<String, usize>::new();
    for o in orders["orders"].as_array().into_iter().flatten() {
        *by_status
            .entry(format!("{} mmp {}", o["order_status"], o["mmp"]))
            .or_default() += 1;
    }
    println!(
        "  history answer: {by_status:?}, pagination {}",
        orders["pagination"]
    );
    let probe = |row: &&Value| {
        row["label"]
            .as_str()
            .is_some_and(|l| l.starts_with("probe-"))
    };
    let mut rows: Vec<Value> = orders["orders"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(probe)
        .map(kept)
        .collect();
    rows.sort_by_key(|r| r["creation_timestamp"].as_u64().unwrap_or(0));
    let trades = private(http, "private/get_trade_history", wallet, &exec, window).await?;
    let mut fills: Vec<Value> = trades["trades"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(probe)
        .map(kept)
        .collect();
    fills.sort_by_key(|r| r["timestamp"].as_u64().unwrap_or(0));
    for (name, rows) in [("probe_orders.json", &rows), ("probe_trades.json", &fills)] {
        let text = serde_json::to_string_pretty(rows).map_err(|e| e.to_string())? + "\n";
        std::fs::write(out.join(name), text).map_err(|e| format!("{name}: {e}"))?;
    }
    for r in &rows {
        let lived = r["last_update_timestamp"].as_u64().unwrap_or(0) as i64
            - r["creation_timestamp"].as_u64().unwrap_or(0) as i64;
        let signed_for = r["signature_expiry_sec"].as_i64().unwrap_or(0) * 1000
            - r["creation_timestamp"].as_u64().unwrap_or(0) as i64;
        println!(
            "  {:<18} {:<10} {:<10} mmp {:<5} {} lived {:.1} s of {:.0} s signed",
            r["label"].as_str().unwrap_or(""),
            r["order_status"].as_str().unwrap_or(""),
            r["time_in_force"].as_str().unwrap_or(""),
            r["mmp"],
            r["cancel_reason"].as_str().unwrap_or("-"),
            lived as f64 / 1000.0,
            signed_for as f64 / 1000.0,
        );
    }
    println!("  {} orders, {} trades kept", rows.len(), fills.len());
    Ok(())
}

fn sha3_keccak(bytes: &[u8]) -> [u8; 32] {
    use sha3::Digest;
    sha3::Keccak256::digest(bytes).into()
}

#[tokio::main]
async fn main() -> std::process::ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let run = async {
        let [step, root, master, alias] = args.as_slice() else {
            return Err(
                "usage: derive_probe <keys|debug|place> <ledger root> <wallet alias> <alias>"
                    .to_string(),
            );
        };
        let _ = rustls::crypto::ring::default_provider().install_default();
        let http = reqwest::Client::new();
        let wallet = env("DERIVE_WALLET")?;
        let fp = FingerprintKey::new(Secret::new(env("FP_KEY")?));
        let bindings =
            Bindings::read(std::path::Path::new(root), "derive-xyz").map_err(|e| e.to_string())?;
        let by_alias = aliases(
            &http,
            master,
            &wallet,
            &session("EXEC_KEY")?,
            &fp,
            &bindings,
        )
        .await?;
        println!(
            "subaccounts the ledger binds: {:?}",
            by_alias.keys().collect::<Vec<_>>()
        );
        match step.as_str() {
            "keys" => keys(&http, &wallet, &by_alias).await,
            "check" => {
                // galata-exec's own start check (task 7.3), with each key it
                // holds: `<alias>` lists the declared aliases, comma-separated.
                // `alias=UNIVERSE` also checks the universes (task 7.4).
                let universes: BTreeMap<String, String> = alias
                    .split(',')
                    .filter_map(|a| a.split_once('='))
                    .map(|(a, u)| (a.to_string(), u.to_string()))
                    .collect();
                let declared: Vec<String> = alias
                    .split(',')
                    .map(|a| a.split('=').next().unwrap_or(a).to_string())
                    .collect();
                let master = Account::new(master.clone()).map_err(|e| e.to_string())?;
                for var in ["EXEC_KEY", "GUARD_KEY"] {
                    let venue = galata_exec::derive::Http::new(
                        REST,
                        Secret::new(wallet.clone()),
                        session(var)?,
                    );
                    let outcome = async {
                        let subs = galata_exec::derive::resolve(
                            &venue, &master, &fp, &bindings, &declared,
                        )
                        .await?;
                        galata_exec::derive::check_key(&venue, &subs, now_ms() as u64, 14)
                            .await
                            .map(|s| (s, subs))
                    }
                    .await;
                    match outcome {
                        Ok((standing, subs)) => {
                            println!(
                                "{var}: passes, {:?} days left, warn {}",
                                standing.days_left, standing.warn
                            );
                            if universes.is_empty() || var != "EXEC_KEY" {
                                continue;
                            }
                            match galata_exec::derive::check_universes(&venue, &subs, &universes)
                                .await
                            {
                                Err(refusal) => println!("  universes: refused: {refusal}"),
                                Ok(u) => {
                                    println!("  universes: pass");
                                    for a in universes.keys() {
                                        for i in ["ETH-PERP", "NVDA-PERP"] {
                                            match u.admit(&venue, a, i).await {
                                                Ok(()) => println!("  {i} on {a}: admitted"),
                                                Err(r) => println!("  {i} on {a}: refused: {r}"),
                                            }
                                        }
                                    }
                                }
                            }
                        }
                        Err(refusal) => println!("{var}: refused: {refusal}"),
                    }
                }
                Ok(())
            }
            "debug" => debug(&http, &wallet, &by_alias, alias, false).await,
            "place" => debug(&http, &wallet, &by_alias, alias, true).await,
            step @ ("replace" | "expiry" | "guard" | "cod" | "mmp") => {
                let id = *by_alias
                    .get(alias)
                    .ok_or_else(|| format!("the ledger binds no {alias}"))?;
                let m = market(&http, id).await?;
                println!(
                    "{step} on {alias}, {INSTRUMENT} index {} band {}..{}:",
                    m.index, m.lowest, m.highest
                );
                match step {
                    "replace" => replace(&http, &wallet, &m).await,
                    "expiry" => expiry(&http, &wallet, &m).await,
                    "guard" => guard(&http, &wallet, &m).await,
                    "cod" => cod(&http, &wallet, &m).await,
                    _ => mmp(&http, &wallet, &m).await,
                }
            }
            "history" => {
                let id = *by_alias
                    .get(alias)
                    .ok_or_else(|| format!("the ledger binds no {alias}"))?;
                history(&http, &wallet, id).await
            }
            "subaccount" => {
                // What the venue states of each declared subaccount's manager
                // and universe (task 7.4): field names, and those values alone.
                let exec = session("EXEC_KEY")?;
                for alias in alias.split(',') {
                    let id = *by_alias
                        .get(alias)
                        .ok_or_else(|| format!("the ledger binds no {alias}"))?;
                    let s = private(
                        &http,
                        "private/get_subaccount",
                        &wallet,
                        &exec,
                        json!({ "subaccount_id": id }),
                    )
                    .await?;
                    let fields: Vec<&String> = s
                        .as_object()
                        .map(|o| o.keys().collect())
                        .unwrap_or_default();
                    println!("{alias}: fields {fields:?}");
                    for (k, v) in s.as_object().into_iter().flatten() {
                        if k.contains("manager") || k.contains("universe") || k == "margin_type" {
                            println!("  {k} = {v}");
                        }
                    }
                }
                Ok(())
            }
            "mmp-state" => {
                // Each subaccount's MMP settings, as galata-exec's own key
                // reads them, then galata-exec's start check (task 7.5) for
                // `alias=CCY+CCY,...`: without ids or figures.
                let exec = session("EXEC_KEY")?;
                let mut traded = BTreeMap::new();
                for declared in alias.split(',') {
                    let (alias, currencies) = declared.split_once('=').unwrap_or((declared, ""));
                    let id = *by_alias
                        .get(alias)
                        .ok_or_else(|| format!("the ledger binds no {alias}"))?;
                    let answer = private(
                        &http,
                        "private/get_mmp_config",
                        &wallet,
                        &exec,
                        json!({ "subaccount_id": id }),
                    )
                    .await?;
                    for row in answer.as_array().into_iter().flatten() {
                        println!(
                            "{alias}: {} frozen {} interval set {} limits set {}/{}",
                            row["currency"],
                            row["is_frozen"],
                            row["mmp_interval"].as_u64().unwrap_or(0) > 0,
                            row["mmp_amount_limit"] != "0",
                            row["mmp_delta_limit"] != "0",
                        );
                    }
                    traded.insert(
                        alias.to_string(),
                        currencies
                            .split('+')
                            .filter(|c| !c.is_empty())
                            .map(str::to_string)
                            .collect::<std::collections::BTreeSet<_>>(),
                    );
                }
                let subs = galata_exec::derive::Subaccounts(
                    traded.keys().map(|a| (a.clone(), by_alias[a])).collect(),
                );
                let venue = galata_exec::derive::Http::new(REST, Secret::new(wallet.clone()), exec);
                match galata_exec::derive_mmp::check_mmp(&venue, &subs, &traded).await {
                    Ok(states) => println!("check: passes {states:?}"),
                    Err(refusal) => println!("check: refused: {refusal}"),
                }
                Ok(())
            }
            "positions" => {
                let id = *by_alias
                    .get(alias)
                    .ok_or_else(|| format!("the ledger binds no {alias}"))?;
                let exec = session("EXEC_KEY")?;
                let p = private(
                    &http,
                    "private/get_positions",
                    &wallet,
                    &exec,
                    json!({ "subaccount_id": id }),
                )
                .await?;
                for row in p["positions"].as_array().into_iter().flatten() {
                    println!("  {} {}", row["instrument_name"], row["amount"]);
                }
                println!(
                    "  open orders {:?}",
                    open_labels(&http, &wallet, &exec, id).await?
                );
                Ok(())
            }
            "scope" => {
                // The other subaccount's id, read with the ledger's key, which
                // spans the wallet; the order is the exec key's.
                let ledger = session("LEDGER_KEY")?;
                let every = aliases(&http, master, &wallet, &ledger, &fp, &bindings).await?;
                let other = *every
                    .get(alias)
                    .ok_or_else(|| format!("the ledger binds no {alias}"))?;
                let own = *by_alias
                    .values()
                    .next()
                    .ok_or("the exec key reaches no subaccount")?;
                println!("scope: the exec key on {alias}, which it is not limited to:");
                scope(&http, &wallet, other, &market(&http, own).await?).await
            }
            other => Err(format!("{other} is no step")),
        }
    };
    match run.await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(why) => {
            eprintln!("derive_probe: {why}");
            std::process::ExitCode::FAILURE
        }
    }
}
