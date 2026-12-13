//! **Signing an action the way Hyperliquid checks it**, for a sub-account.
//!
//! The venue does not see the key. It recovers the signer from an EIP-712
//! signature over a small `Agent` struct whose `connectionId` is the hash of
//! the action: the action as MessagePack, the nonce, then a byte saying
//! whether a vault (a sub-account) is named, followed by its 20 bytes when
//! one is. One wrong byte does not fail loudly: the venue recovers another
//! address and answers that the wallet does not exist. So the encoding is
//! pinned by vectors made with the venue's own SDK
//! (`tests/fixtures/signing_vectors.json`, shared with galata-desk), and the
//! sub-account's tail is pinned by its byte layout.
//!
//! Ported from galata-desk's `trade::sign`, which signs with no vault.
//! Nothing here does I/O.

use std::fmt;

use k256::ecdsa::SigningKey;
use serde::Serialize;
use sha3::{Digest, Keccak256};

/// Which network a signature is for: the source byte that stops a signature
/// for one being replayed on the other.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Network {
    /// `a`.
    Mainnet,
    /// `b`.
    Testnet,
}

/// A 20-byte address.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Address(pub [u8; 20]);

impl Address {
    /// `0x` and 40 hex digits, any case.
    pub fn parse(text: &str) -> Option<Address> {
        let digits = text.trim().strip_prefix("0x")?;
        let bytes = unhex(digits)?;
        Some(Address(bytes.try_into().ok()?))
    }

    /// The address of a public key: the last 20 bytes of the keccak of its
    /// uncompressed point.
    pub fn of(key: &k256::ecdsa::VerifyingKey) -> Address {
        let point = key.to_encoded_point(false);
        let hash = keccak(&point.as_bytes()[1..]);
        let mut out = [0u8; 20];
        out.copy_from_slice(&hash[12..]);
        Address(out)
    }

    /// Lowercase `0x` and 40 hex digits, as the venue writes it.
    pub fn text(&self) -> String {
        format!("0x{}", hex(&self.0))
    }
}

/// Never printed in full: an address is a secret of the deployment's.
impl fmt::Debug for Address {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Address(..)")
    }
}

/// An API wallet's private key. Never printed; cleared when dropped.
pub struct ApiKey(SigningKey);

impl ApiKey {
    /// 64 hex digits, with or without `0x`.
    pub fn parse(text: &str) -> Option<ApiKey> {
        let text = text.trim();
        let digits = text.strip_prefix("0x").unwrap_or(text);
        if digits.len() != 64 {
            return None;
        }
        SigningKey::from_slice(&unhex(digits)?).ok().map(ApiKey)
    }

    /// The API wallet's address.
    pub fn address(&self) -> Address {
        Address::of(self.0.verifying_key())
    }
}

impl fmt::Debug for ApiKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ApiKey(..)")
    }
}

/// One order to cancel: the market's asset number and the order's id.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CancelOne {
    /// Asset number.
    pub a: u32,
    /// Order id.
    pub o: u64,
}

/// An order as the venue takes it. Field order is the venue's and is part of
/// what is signed: do not reorder.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct OrderWire {
    /// Asset number.
    pub a: u32,
    /// Buy.
    pub b: bool,
    /// Price, as text.
    pub p: String,
    /// Size, as text.
    pub s: String,
    /// Reduce-only. Always false for an algo's order (`algo-pretrade-checks`).
    pub r: bool,
    /// What kind of order.
    pub t: OrderKind,
    /// The client id, last, and absent when there is none.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub c: Option<String>,
}

/// A limit order's time in force, as a map of one entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum OrderKind {
    /// Rests or crosses at its price.
    Limit(Limit),
    /// Waits for a trigger.
    Trigger(Trigger),
}

impl OrderKind {
    /// A limit order with this time in force: `Gtc`, `Alo`, `Ioc`.
    pub fn limit(tif: impl Into<String>) -> Self {
        OrderKind::Limit(Limit { tif: tif.into() })
    }
}

/// A limit's time in force.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Limit {
    /// `Gtc`, `Alo`, `Ioc`.
    pub tif: String,
}

/// A take-profit or stop-loss. Field order is the venue's.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Trigger {
    /// Close at market when triggered.
    pub is_market: bool,
    /// The trigger price, as text.
    pub trigger_px: String,
    /// Which.
    pub tpsl: Tpsl,
}

/// Take-profit or stop-loss.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Tpsl {
    /// Take-profit.
    Tp,
    /// Stop-loss.
    Sl,
}

/// How the orders of one `order` action relate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum Grouping {
    /// Independent orders.
    Na,
    /// A position's take-profit and stop-loss.
    PositionTpsl,
    /// An entry with its own take-profit and stop-loss.
    NormalTpsl,
}

/// An order named by the venue's id or by its client id, as the venue's
/// SDK writes either in the same field.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(untagged)]
pub enum Oid {
    /// The venue's id.
    Id(u64),
    /// The client id, `0x` and 32 hex digits.
    Cloid(String),
}

/// One order to cancel by its client id.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CancelByCloid {
    /// Asset number.
    pub asset: u32,
    /// The client id.
    pub cloid: String,
}

/// **A TWAP order as the venue takes it** (`twap-orders`): its keys in the
/// venue's order, which the signature covers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TwapWire {
    /// Asset number.
    pub a: u32,
    /// Whether it buys.
    pub b: bool,
    /// Its total size, as the venue's decimal text.
    pub s: String,
    /// Whether it is reduce-only.
    pub r: bool,
    /// Its length in minutes.
    pub m: u32,
    /// Whether its slices are randomised: always `false` here.
    pub t: bool,
}

/// One order to replace with another.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Modify {
    /// The order replaced.
    pub oid: Oid,
    /// Its replacement.
    pub order: OrderWire,
}

/// **What galata-exec may ask the venue to do** (`execution-gateway`): orders,
/// cancels, amendments and the cancel deadline, and nothing that moves funds.
/// Serialising one gives exactly what is signed and what is sent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum Action {
    /// Place orders.
    Order {
        /// The orders.
        orders: Vec<OrderWire>,
        /// How they relate.
        grouping: Grouping,
    },
    /// Cancel orders by id.
    Cancel {
        /// The orders.
        cancels: Vec<CancelOne>,
    },
    /// Cancel orders by client id.
    CancelByCloid {
        /// The orders.
        cancels: Vec<CancelByCloid>,
    },
    /// Replace orders.
    BatchModify {
        /// The replacements.
        modifies: Vec<Modify>,
    },
    /// The venue-side deadline at which every open order of the account is
    /// cancelled; none clears it.
    ScheduleCancel {
        /// When, in milliseconds since the epoch.
        #[serde(skip_serializing_if = "Option::is_none")]
        time: Option<u64>,
    },
    /// **Start a TWAP order** (`twap-orders`): the venue slices it.
    TwapOrder {
        /// The order.
        twap: TwapWire,
    },
    /// **Stop a running TWAP order** (`twap-orders`). It places nothing,
    /// so the guard may sign it.
    TwapCancel {
        /// Asset number.
        a: u32,
        /// The venue's TWAP id.
        t: u64,
    },
}

/// A signature in the venue's form.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Signature {
    /// `0x` and the number in hex.
    pub r: String,
    /// `0x` and the number in hex.
    pub s: String,
    /// 27 or 28.
    pub v: u8,
}

/// Anything signed as an L1 action, as MessagePack, maps keyed by name.
pub fn encode<T: Serialize>(action: &T) -> Vec<u8> {
    rmp_serde::to_vec_named(action).expect("an action of plain fields encodes")
}

/// **The connection id**: the action, the nonce, and `0` for no vault or `1`
/// and the vault's 20 bytes.
pub fn action_hash<T: Serialize>(action: &T, nonce: u64, vault: Option<Address>) -> [u8; 32] {
    let mut hasher = Keccak256::new();
    hasher.update(encode(action));
    hasher.update(nonce.to_be_bytes());
    match vault {
        None => hasher.update([0u8]),
        Some(vault) => {
            hasher.update([1u8]);
            hasher.update(vault.0);
        }
    }
    hasher.finalize().into()
}

fn keccak(bytes: &[u8]) -> [u8; 32] {
    Keccak256::digest(bytes).into()
}

/// The EIP-712 digest of `Agent { source, connectionId }` in the venue's
/// `Exchange` domain.
fn digest(connection_id: &[u8; 32], network: Network) -> [u8; 32] {
    let mut domain = Vec::with_capacity(5 * 32);
    domain.extend(keccak(
        b"EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)",
    ));
    domain.extend(keccak(b"Exchange"));
    domain.extend(keccak(b"1"));
    let mut chain = [0u8; 32];
    chain[24..].copy_from_slice(&1337u64.to_be_bytes());
    domain.extend(chain);
    domain.extend([0u8; 32]);

    let source: &[u8] = match network {
        Network::Mainnet => b"a",
        Network::Testnet => b"b",
    };
    let mut agent = Vec::with_capacity(3 * 32);
    agent.extend(keccak(b"Agent(string source,bytes32 connectionId)"));
    agent.extend(keccak(source));
    agent.extend(connection_id);

    let mut hasher = Keccak256::new();
    hasher.update([0x19, 0x01]);
    hasher.update(keccak(&domain));
    hasher.update(keccak(&agent));
    hasher.finalize().into()
}

/// `0x` and the number without leading zeros, as the venue's SDK writes it.
fn quantity(bytes: &[u8]) -> String {
    let hex = hex(bytes);
    let trimmed = hex.trim_start_matches('0');
    format!("0x{}", if trimmed.is_empty() { "0" } else { trimmed })
}

/// **Sign `action` for `network`** with `key`, for `vault` when one is named.
pub fn sign<T: Serialize>(
    key: &ApiKey,
    action: &T,
    nonce: u64,
    vault: Option<Address>,
    network: Network,
) -> Signature {
    let digest = digest(&action_hash(action, nonce, vault), network);
    let (signature, recovery) = key
        .0
        .sign_prehash_recoverable(&digest)
        .expect("signing a 32-byte digest succeeds");
    let bytes = signature.to_bytes();
    Signature {
        r: quantity(&bytes[..32]),
        s: quantity(&bytes[32..]),
        v: 27 + recovery.to_byte(),
    }
}

/// Lowercase hex.
pub fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

fn unhex(digits: &str) -> Option<Vec<u8>> {
    if !digits.len().is_multiple_of(2) || !digits.is_ascii() {
        return None;
    }
    (0..digits.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&digits[i..i + 2], 16).ok())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    fn vectors() -> Value {
        serde_json::from_str(include_str!("../tests/fixtures/signing_vectors.json")).unwrap()
    }

    fn order_wire(o: &Value) -> OrderWire {
        let t = &o["t"];
        let kind = if let Some(limit) = t.get("limit") {
            OrderKind::limit(limit["tif"].as_str().unwrap())
        } else {
            let trigger = &t["trigger"];
            OrderKind::Trigger(Trigger {
                is_market: trigger["isMarket"].as_bool().unwrap(),
                trigger_px: trigger["triggerPx"].as_str().unwrap().into(),
                tpsl: match trigger["tpsl"].as_str().unwrap() {
                    "tp" => Tpsl::Tp,
                    _ => Tpsl::Sl,
                },
            })
        };
        OrderWire {
            a: o["a"].as_u64().unwrap() as u32,
            b: o["b"].as_bool().unwrap(),
            p: o["p"].as_str().unwrap().into(),
            s: o["s"].as_str().unwrap().into(),
            r: o["r"].as_bool().unwrap(),
            t: kind,
            c: o["c"].as_str().map(str::to_string),
        }
    }

    fn action(json: &Value) -> Action {
        match json["type"].as_str().unwrap() {
            "order" => Action::Order {
                orders: json["orders"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(order_wire)
                    .collect(),
                grouping: match json["grouping"].as_str().unwrap() {
                    "na" => Grouping::Na,
                    "positionTpsl" => Grouping::PositionTpsl,
                    _ => Grouping::NormalTpsl,
                },
            },
            "cancel" => Action::Cancel {
                cancels: json["cancels"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|c| CancelOne {
                        a: c["a"].as_u64().unwrap() as u32,
                        o: c["o"].as_u64().unwrap(),
                    })
                    .collect(),
            },
            "batchModify" => Action::BatchModify {
                modifies: json["modifies"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|m| Modify {
                        oid: Oid::Id(m["oid"].as_u64().unwrap()),
                        order: order_wire(&m["order"]),
                    })
                    .collect(),
            },
            "twapOrder" => {
                let t = &json["twap"];
                Action::TwapOrder {
                    twap: TwapWire {
                        a: t["a"].as_u64().unwrap() as u32,
                        b: t["b"].as_bool().unwrap(),
                        s: t["s"].as_str().unwrap().into(),
                        r: t["r"].as_bool().unwrap(),
                        m: t["m"].as_u64().unwrap() as u32,
                        t: t["t"].as_bool().unwrap(),
                    },
                }
            }
            "twapCancel" => Action::TwapCancel {
                a: json["a"].as_u64().unwrap() as u32,
                t: json["t"].as_u64().unwrap(),
            },
            other => panic!("no such action: {other}"),
        }
    }

    fn network(v: &Value) -> Network {
        if v["mainnet"].as_bool().unwrap() {
            Network::Mainnet
        } else {
            Network::Testnet
        }
    }

    #[test]
    fn with_no_vault_every_sdk_vector_still_signs_the_same() {
        let all = vectors();
        let key = ApiKey::parse(all["key"].as_str().unwrap()).unwrap();
        assert_eq!(key.address().text(), all["address"].as_str().unwrap());
        let nonce = all["nonce"].as_u64().unwrap();
        let mut seen = 0;
        for v in all["vectors"].as_array().unwrap() {
            let a = action(&v["action"]);
            assert_eq!(
                hex(&encode(&a)),
                v["msgpack"].as_str().unwrap(),
                "{}",
                v["name"]
            );
            assert_eq!(
                hex(&action_hash(&a, nonce, None)),
                v["hash"].as_str().unwrap(),
                "{}",
                v["name"]
            );
            let signed = sign(&key, &a, nonce, None, network(v));
            assert_eq!(signed.r, v["r"].as_str().unwrap(), "{}", v["name"]);
            assert_eq!(signed.s, v["s"].as_str().unwrap(), "{}", v["name"]);
            assert_eq!(
                u64::from(signed.v),
                v["v"].as_u64().unwrap(),
                "{}",
                v["name"]
            );
            seen += 1;
        }
        // 24 from before, and the TWAP order and cancel (`add-exec-twap-orders`).
        assert_eq!(seen, 30);
    }

    #[test]
    fn a_vault_is_a_one_byte_and_its_twenty_bytes_after_the_nonce() {
        let a = Action::Cancel {
            cancels: vec![CancelOne { a: 0, o: 1 }],
        };
        let vault = Address([0xab; 20]);
        let mut by_hand = encode(&a);
        by_hand.extend(7u64.to_be_bytes());
        by_hand.push(1);
        by_hand.extend([0xab; 20]);
        assert_eq!(action_hash(&a, 7, Some(vault)), keccak(&by_hand));
        assert_ne!(action_hash(&a, 7, Some(vault)), action_hash(&a, 7, None));
    }

    #[test]
    fn the_deadline_encodes_as_the_venue_names_it() {
        let deadline = serde_json::to_value(Action::ScheduleCancel { time: Some(5) }).unwrap();
        assert_eq!(
            deadline,
            serde_json::json!({"type": "scheduleCancel", "time": 5})
        );
        let cleared = serde_json::to_value(Action::ScheduleCancel { time: None }).unwrap();
        assert_eq!(cleared, serde_json::json!({"type": "scheduleCancel"}));
    }

    #[test]
    fn a_cancel_and_an_amendment_by_client_id_encode_as_the_venue_names_them() {
        let cloid = "0x67610007000000010000000000000029".to_string();
        let cancel = Action::CancelByCloid {
            cancels: vec![CancelByCloid {
                asset: 3,
                cloid: cloid.clone(),
            }],
        };
        assert_eq!(
            serde_json::to_value(&cancel).unwrap(),
            serde_json::json!({"type": "cancelByCloid", "cancels": [{"asset": 3, "cloid": cloid}]})
        );
        let modify = Action::BatchModify {
            modifies: vec![Modify {
                oid: Oid::Cloid(cloid.clone()),
                order: OrderWire {
                    a: 3,
                    b: true,
                    p: "1".into(),
                    s: "2".into(),
                    r: false,
                    t: OrderKind::limit("Alo"),
                    c: Some(cloid.clone()),
                },
            }],
        };
        assert_eq!(
            serde_json::to_value(&modify).unwrap()["modifies"][0]["oid"],
            cloid
        );
    }

    #[test]
    fn neither_a_key_nor_an_address_prints() {
        let key = ApiKey::parse(&"ab".repeat(32)).unwrap();
        assert_eq!(format!("{key:?}"), "ApiKey(..)");
        assert_eq!(format!("{:?}", key.address()), "Address(..)");
    }
}
