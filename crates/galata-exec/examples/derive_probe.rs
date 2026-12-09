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
//!   debug   an ETH-PERP buy at half the index, signed here, and the hashes the
//!           venue computes for it (private/order_debug)       places nothing
//!   place   the same order, placed post-only as an MMP order, then cancelled at
//!           once; what rests after is counted          one order, owner's go-ahead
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
            "debug" => debug(&http, &wallet, &by_alias, alias, false).await,
            "place" => debug(&http, &wallet, &by_alias, alias, true).await,
            other => Err(format!("{other} is no step: keys, debug or place")),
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
