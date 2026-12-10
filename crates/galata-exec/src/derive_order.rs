//! **A Derive order as galata-exec sends it** (`add-derive-algo-execution`,
//! task 7.5): the signed trade-module action (`derive_sign`) and the request
//! that carries it, over REST.
//!
//! **Every order and every renewal is an MMP order** (D5): `mmp` is not a
//! field of [`OrderRequest`], so no caller can send one without it. Nothing
//! here turns on cancel-on-disconnect, and nothing relies on a connection.

use std::sync::atomic::{AtomicU64, Ordering};

use serde_json::{Value, json};

use crate::derive::DeriveVenue;
use crate::derive_sign::{self, Action, Chain, OrderKey, TRADE_MODULE, TradeOrder, to_hex};
use crate::venue::VenueError;

/// **One order, signed**: its terms, the action that carries them, and what
/// the request states besides.
#[derive(Clone, PartialEq, Eq)]
pub struct OrderRequest {
    /// The instrument, by the venue's name.
    pub instrument: String,
    /// The terms the signature covers.
    pub order: TradeOrder,
    /// The action signed.
    pub action: Action,
    /// The signature over the action.
    pub signature: [u8; 65],
    /// The venue's time in force: `gtc`, `post_only`, `ioc` or `fok`.
    pub time_in_force: &'static str,
    /// The label the venue keeps with the order and its replacements: the
    /// algo's client id.
    pub label: String,
}

/// Never printed with its subaccount id, its addresses or its signature.
impl std::fmt::Debug for OrderRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OrderRequest")
            .field("instrument", &self.instrument)
            .field("label", &self.label)
            .field("expiry", &self.action.expiry)
            .finish_non_exhaustive()
    }
}

impl OrderRequest {
    /// **Sign `order`** for `subaccount_id` of `owner` with `key`, at
    /// `nonce`, its signature lapsing at `expiry` (unix seconds).
    #[allow(clippy::too_many_arguments)]
    pub fn sign(
        key: &OrderKey,
        chain: Chain,
        owner: derive_sign::Address,
        subaccount_id: u64,
        instrument: &str,
        order: TradeOrder,
        nonce: u64,
        expiry: u64,
        time_in_force: &'static str,
        label: &str,
    ) -> Result<OrderRequest, derive_sign::SignError> {
        let action = Action {
            subaccount_id,
            nonce,
            module: TRADE_MODULE,
            data: derive_sign::trade_data(&order)?,
            expiry,
            owner,
            signer: key.address(),
        };
        let signature = key.sign(&derive_sign::digest(chain, &action));
        Ok(OrderRequest {
            instrument: instrument.to_string(),
            order,
            action,
            signature,
            time_in_force,
            label: label.to_string(),
        })
    }

    /// The `private/order` parameters: **always `mmp: true`**.
    pub fn params(&self) -> Value {
        json!({
            "subaccount_id": self.action.subaccount_id,
            "instrument_name": self.instrument,
            "direction": if self.order.is_bid { "buy" } else { "sell" },
            "limit_price": self.order.limit_price.normalize().to_string(),
            "amount": self.order.amount.normalize().to_string(),
            "max_fee": self.order.max_fee.normalize().to_string(),
            // A decimal string: a number is refused (measured, -32602).
            "nonce": self.action.nonce.to_string(),
            "signature_expiry_sec": self.action.expiry,
            "signer": to_hex(&self.action.signer),
            "signature": to_hex(&self.signature),
            "order_type": "limit",
            "time_in_force": self.time_in_force,
            "mmp": true,
            "label": self.label,
        })
    }

    /// The `private/replace` parameters, replacing the venue's order
    /// `order_id`: the same as a new order's, so also `mmp: true`.
    pub fn replace_params(&self, order_id: &str) -> Value {
        let mut params = self.params();
        params["order_id_to_cancel"] = json!(order_id);
        params
    }
}

/// **What an order keeps across its renewals**: everything it is signed
/// for but its nonce and expiry.
#[derive(Clone, PartialEq, Eq)]
pub struct Terms {
    /// The subaccount it rests on.
    pub subaccount_id: u64,
    /// The instrument, by the venue's name.
    pub instrument: String,
    /// The trade's terms.
    pub order: TradeOrder,
    /// The venue's time in force.
    pub time_in_force: &'static str,
    /// The label: the algo's client id, kept by every renewal.
    pub label: String,
}

/// Never printed with its subaccount id.
impl std::fmt::Debug for Terms {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Terms")
            .field("instrument", &self.instrument)
            .field("label", &self.label)
            .finish_non_exhaustive()
    }
}

/// **galata-exec's order signer**: its key, the network and the wallet, and
/// the nonce's sequence.
pub struct Signer {
    key: OrderKey,
    chain: Chain,
    owner: derive_sign::Address,
    sequence: AtomicU64,
}

/// Never printed with its key or wallet.
impl std::fmt::Debug for Signer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Signer")
            .field("chain", &self.chain)
            .finish_non_exhaustive()
    }
}

impl Signer {
    /// A signer for `owner`'s subaccounts on `chain`, with `key`.
    pub fn new(key: OrderKey, chain: Chain, owner: derive_sign::Address) -> Signer {
        Signer {
            key,
            chain,
            owner,
            sequence: AtomicU64::new(0),
        }
    }

    /// A nonce at `now_ms`: the milliseconds times a million plus a
    /// sequence, so two in one millisecond differ.
    pub fn nonce(&self, now_ms: u64) -> u64 {
        let n = self.sequence.fetch_add(1, Ordering::Relaxed) % 1_000_000;
        now_ms.saturating_mul(1_000_000).saturating_add(n)
    }

    /// **Sign `terms`** at `now_ms`, the signature lapsing at `expiry`
    /// (unix seconds).
    pub fn sign(
        &self,
        terms: &Terms,
        now_ms: u64,
        expiry: u64,
    ) -> Result<OrderRequest, derive_sign::SignError> {
        OrderRequest::sign(
            &self.key,
            self.chain,
            self.owner,
            terms.subaccount_id,
            &terms.instrument,
            terms.order.clone(),
            self.nonce(now_ms),
            expiry,
            terms.time_in_force,
            &terms.label,
        )
    }
}

/// **Send a new order**: the venue's `order` as it states it.
pub async fn send<V: DeriveVenue>(venue: &V, request: &OrderRequest) -> Result<Value, VenueError> {
    Ok(venue.private("private/order", request.params()).await?["order"].take())
}

/// **Renew a resting order** by replacing it with `request`, which keeps its
/// label: the venue's new `order` as it states it.
pub async fn renew<V: DeriveVenue>(
    venue: &V,
    order_id: &str,
    request: &OrderRequest,
) -> Result<Value, VenueError> {
    Ok(venue
        .private("private/replace", request.replace_params(order_id))
        .await?["order"]
        .take())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::derive_standin::DeriveStandin;
    use rust_decimal::Decimal;

    const S4: u64 = 125_903;

    fn request(price: &str, label: &str, expiry: u64) -> OrderRequest {
        let key = OrderKey::from_hex(&format!("0x{}", "11".repeat(32))).unwrap();
        OrderRequest::sign(
            &key,
            Chain::Mainnet,
            [0x22; 20],
            S4,
            "ETH-PERP",
            TradeOrder {
                asset: [0x33; 20],
                sub_id: 0,
                limit_price: Decimal::from_str_exact(price).unwrap(),
                amount: Decimal::from_str_exact("0.1").unwrap(),
                max_fee: Decimal::from(100),
                recipient_id: S4,
                is_bid: true,
            },
            1_796_000_000_000_000_001,
            expiry,
            "post_only",
            label,
        )
        .unwrap()
    }

    /// derive-execution, "An order sent": the order and its renewal are both
    /// MMP orders as the venue states them, and the renewal keeps the label.
    #[tokio::test]
    async fn an_order_and_its_renewal_are_both_mmp_orders() {
        let v = DeriveStandin::default();
        let first = request("2000", "0x00010002000300040005000600070008", 1_796_000_120);
        assert_eq!(first.params()["mmp"], true);
        let placed = send(&v, &first).await.unwrap();
        assert_eq!(
            (placed["mmp"].as_bool(), placed["order_status"].as_str()),
            (Some(true), Some("open"))
        );

        let renewal = request("2000", "0x00010002000300040005000600070008", 1_796_000_200);
        assert_eq!(renewal.replace_params("order-1")["mmp"], true);
        let renewed = renew(&v, placed["order_id"].as_str().unwrap(), &renewal)
            .await
            .unwrap();
        assert_eq!(renewed["mmp"], true);
        assert_eq!(renewed["label"], placed["label"]);
        let states: Vec<_> =
            v.with(|s| s.orders.iter().map(|o| o["order_status"].clone()).collect());
        assert_eq!(states, ["cancelled", "open"]);
        // A renewal of an order gone is the venue's refusal.
        assert!(renew(&v, "order-1", &renewal).await.is_err());
    }

    #[test]
    fn a_request_is_never_printed_with_its_ids_or_signature() {
        let r = request("2000", "probe", 1_796_000_120);
        let shown = format!("{r:?}");
        assert!(
            !shown.contains(&S4.to_string()) && !shown.contains("signature"),
            "{shown}"
        );
        // The venue's nonce is a decimal string.
        assert_eq!(r.params()["nonce"], "1796000000000000001");
    }
}
