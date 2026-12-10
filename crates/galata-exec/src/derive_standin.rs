//! **A stand-in for Derive** in galata-exec's tests (`add-derive-algo-execution`,
//! task 7.11 grows it): the wallet's subaccounts and the session key's
//! registration, answered as the venue answers them (measured 2026-12-09,
//! `design/measured.md`), each subaccount's and instrument's risk universe,
//! and the venue's universe names. It checks no signature: the signing is
//! pinned by the venue's own hashes (`derive_sign`).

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
        self.with(|s| {
            s.asked.push(method);
            if s.unanswered {
                return Err(VenueError {
                    what: method.into(),
                    why: "timed out".into(),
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
                        Some(u) => Ok(json!({"instrument_name": name, "risk_universe_id": u})),
                        None => Err(VenueError {
                            what: method.into(),
                            why: "code -32602: Invalid params".into(),
                        }),
                    }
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
