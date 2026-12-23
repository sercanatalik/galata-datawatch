//! **A Derive order's lifetime** (`add-derive-algo-execution`, task 7.6,
//! design D5): every signature lapses at most the declared lifetime after it
//! is signed, and an order the algo still keeps is renewed before then.
//!
//! ```text
//!   signed at t, expiry t + L          (L: order_lifetime_secs, 60..=300)
//!   at t + 2L/3: private/replace       same label, a new nonce and expiry
//!        accepted -> the new venue order id, learnt by the window as the
//!                    same client id: both fold into one algo order
//!        refused  -> no retry: it lapses at its expiry
//!   not open at the venue -> gone; past its expiry -> a lapse, reported
//! ```
//!
//! **A lapse is learnt from the venue's open orders, never from its order
//! history**, which keeps no record of a cancelled or expired MMP order
//! (measured, `design/measured.md`). Nothing here depends on galata-exec
//! staying up: when it stops, the venue drops each order at its expiry.
//!
//! Times are passed in, so the tests run on a clock of their own.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;

use crate::derive::DeriveVenue;
use crate::derive_order::{self, OrderRequest, Signer, Terms};

/// **One algo order resting on the venue**, as galata-exec keeps it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Resting {
    /// The subaccount's alias.
    pub alias: String,
    /// What it is signed for, kept by its renewals.
    pub terms: Terms,
    /// The venue's id of the order now resting.
    pub order_id: String,
    /// When its signature was made, ms.
    pub signed_ms: u64,
    /// When its signature lapses, unix seconds.
    pub expiry: u64,
    /// Why its renewal was refused: it is left to lapse.
    pub refused: Option<String>,
    /// Whether its renewal waits for budget (`derive_pace`): not due again
    /// meanwhile.
    pub queued: bool,
}

/// **An algo order no longer resting**, for the strategy window and the
/// status.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Gone {
    /// The subaccount's alias.
    pub alias: String,
    /// Its label: the algo's client id.
    pub label: String,
    /// The instrument.
    pub instrument: String,
    /// The venue's id of its last order.
    pub order_id: String,
    /// When galata-exec learnt it, ms.
    pub at_ms: u64,
    /// Whether it lapsed at its expiry, rather than went before it (filled,
    /// or cancelled at the venue).
    pub lapsed: bool,
    /// Why its renewal was refused, where it was.
    pub refused: Option<String>,
}

/// What a renewal did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Renewal {
    /// Replaced: the window learns `new` as the same client id.
    Renewed {
        /// The label.
        label: String,
        /// The venue's id of the order replaced.
        old: String,
        /// The venue's id of the order now resting.
        new: String,
    },
    /// Refused: the order is left to lapse at its expiry.
    Refused {
        /// The label.
        label: String,
        /// Why, in the venue's or the signer's words.
        why: String,
    },
}

/// **Every algo order resting on Derive**, by label, and when each is
/// renewed.
#[derive(Debug, Clone)]
pub struct Lifetimes {
    lifetime_secs: u64,
    resting: BTreeMap<String, Resting>,
    last_lapse: Option<Gone>,
}

impl Lifetimes {
    /// For a declared lifetime, in seconds.
    pub fn new(lifetime_secs: u64) -> Lifetimes {
        Lifetimes {
            lifetime_secs,
            resting: BTreeMap::new(),
            last_lapse: None,
        }
    }

    /// **The expiry of a signature made at `now_ms`**: no later than the
    /// lifetime after it.
    pub fn expiry(&self, now_ms: u64) -> u64 {
        now_ms / 1000 + self.lifetime_secs
    }

    /// When an order signed at `signed_ms` is renewed: at two-thirds of its
    /// lifetime.
    fn renew_at_ms(&self, signed_ms: u64) -> u64 {
        signed_ms + self.lifetime_secs * 1000 * 2 / 3
    }

    /// **Keep an order the venue accepted** as resting.
    pub fn rests(&mut self, alias: &str, request: &OrderRequest, order_id: &str, signed_ms: u64) {
        self.resting.insert(
            request.label.clone(),
            Resting {
                alias: alias.to_string(),
                terms: Terms {
                    subaccount_id: request.action.subaccount_id,
                    instrument: request.instrument.clone(),
                    order: request.order.clone(),
                    time_in_force: request.time_in_force,
                    label: request.label.clone(),
                },
                order_id: order_id.to_string(),
                signed_ms,
                expiry: request.action.expiry,
                refused: None,
                queued: false,
            },
        );
    }

    /// **No longer keep `label`**: the algo cancelled it, or it filled.
    pub fn release(&mut self, label: &str) -> Option<Resting> {
        self.resting.remove(label)
    }

    /// The orders resting, by label.
    pub fn resting(&self) -> &BTreeMap<String, Resting> {
        &self.resting
    }

    /// The last order that lapsed, for the status.
    pub fn last_lapse(&self) -> Option<&Gone> {
        self.last_lapse.as_ref()
    }

    /// The labels due a renewal at `now_ms`: past two-thirds of their
    /// lifetime, not refused, and not yet expired (a lapsed signature cannot
    /// be replaced).
    pub fn due(&self, now_ms: u64) -> Vec<String> {
        self.resting
            .iter()
            .filter(|(_, r)| {
                r.refused.is_none()
                    && !r.queued
                    && self.renew_at_ms(r.signed_ms) <= now_ms
                    && now_ms < r.expiry * 1000
            })
            .map(|(label, _)| label.clone())
            .collect()
    }

    /// Mark `label`'s renewal as waiting for budget.
    pub fn queued(&mut self, label: &str) {
        if let Some(r) = self.resting.get_mut(label) {
            r.queued = true;
        }
    }

    /// **Refuse `label`'s renewal** (rate-limited, or not sent in time): it
    /// is left to lapse at its expiry.
    pub fn refuse(&mut self, label: &str, why: &str) {
        if let Some(r) = self.resting.get_mut(label) {
            r.refused = Some(why.to_string());
            r.queued = false;
        }
    }

    /// **Learn from the venue's open orders on `alias`**, read at
    /// `as_of_ms`: an order kept here and not among them is gone, a lapse
    /// where its expiry has passed. An order signed after the read is not
    /// judged by it.
    pub fn settle(
        &mut self,
        alias: &str,
        open: &BTreeSet<String>,
        as_of_ms: u64,
        now_ms: u64,
    ) -> Vec<Gone> {
        let gone: Vec<String> = self
            .resting
            .iter()
            .filter(|(_, r)| {
                r.alias == alias && r.signed_ms <= as_of_ms && !open.contains(&r.order_id)
            })
            .map(|(label, _)| label.clone())
            .collect();
        gone.into_iter()
            .filter_map(|label| {
                self.drop_as_gone(&label, as_of_ms >= self.expiry_ms(&label)?, now_ms)
            })
            .collect()
    }

    /// **Drop every order whose signature has lapsed by `now_ms`**, open
    /// orders read or not: the venue cannot keep it past its expiry.
    pub fn lapse_expired(&mut self, now_ms: u64) -> Vec<Gone> {
        let expired: Vec<String> = self
            .resting
            .iter()
            .filter(|(_, r)| r.expiry * 1000 <= now_ms)
            .map(|(label, _)| label.clone())
            .collect();
        expired
            .into_iter()
            .filter_map(|label| self.drop_as_gone(&label, true, now_ms))
            .collect()
    }

    fn expiry_ms(&self, label: &str) -> Option<u64> {
        self.resting.get(label).map(|r| r.expiry * 1000)
    }

    fn drop_as_gone(&mut self, label: &str, lapsed: bool, now_ms: u64) -> Option<Gone> {
        let r = self.resting.remove(label)?;
        let gone = Gone {
            alias: r.alias,
            label: label.to_string(),
            instrument: r.terms.instrument,
            order_id: r.order_id,
            at_ms: now_ms,
            lapsed,
            refused: r.refused,
        };
        if lapsed {
            self.last_lapse = Some(gone.clone());
        }
        Some(gone)
    }
}

/// **The venue's open orders on a subaccount**, by order id.
pub async fn open_ids<V: DeriveVenue>(
    venue: &V,
    subaccount_id: u64,
) -> Result<BTreeSet<String>, crate::venue::VenueError> {
    let answer = venue
        .private(
            "private/get_open_orders",
            serde_json::json!({ "subaccount_id": subaccount_id }),
        )
        .await?;
    Ok(answer["orders"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|o| o["order_id"].as_str().map(str::to_string))
        .collect())
}

/// **Renew every order due at `now_ms`** by `private/replace`, each signed
/// afresh for the declared lifetime with its label kept, unpaced. A refusal
/// is not retried: the order lapses at its expiry.
pub async fn renew_due<V: DeriveVenue>(
    venue: &V,
    signer: &Signer,
    lifetimes: &mut Lifetimes,
    now_ms: u64,
) -> Vec<Renewal> {
    let mut out = Vec::new();
    for label in lifetimes.due(now_ms) {
        out.extend(renew_one(venue, signer, lifetimes, &label, now_ms).await);
    }
    out
}

/// **Renew `label`** at `now_ms`, as the pacer lets it go. `None` where it is
/// no longer kept; refused where its signature has lapsed meanwhile.
pub async fn renew_one<V: DeriveVenue>(
    venue: &V,
    signer: &Signer,
    lifetimes: &mut Lifetimes,
    label: &str,
    now_ms: u64,
) -> Option<Renewal> {
    replace(venue, signer, lifetimes, label, now_ms, false).await
}

pub(crate) async fn renew_checked<V: DeriveVenue>(
    venue: &V,
    signer: &Signer,
    lifetimes: &mut Lifetimes,
    label: &str,
    now_ms: u64,
) -> Option<Renewal> {
    replace(venue, signer, lifetimes, label, now_ms, true).await
}

async fn replace<V: DeriveVenue>(
    venue: &V,
    signer: &Signer,
    lifetimes: &mut Lifetimes,
    label: &str,
    now_ms: u64,
    checked: bool,
) -> Option<Renewal> {
    let r = lifetimes.resting.get(label).cloned()?;
    let expiry = lifetimes.expiry(now_ms);
    let sent = if now_ms >= r.expiry * 1000 {
        Err("not sent before its expiry".to_string())
    } else {
        match signer.sign(&r.terms, now_ms, expiry) {
            Ok(request) if checked => venue
                .private("private/replace", request.replace_params(&r.order_id))
                .await
                .map_err(|e| e.to_string())
                .and_then(|reply| {
                    let old = &reply["cancelled_order"];
                    let new = &reply["order"];
                    let matches = |o: &Value| {
                        o["subaccount_id"].as_u64() == Some(r.terms.subaccount_id)
                            && o["label"].as_str() == Some(label)
                            && o["instrument_name"] == r.terms.instrument
                            && o["direction"] == if r.terms.order.is_bid { "buy" } else { "sell" }
                            && serde_json::from_value::<galata_wire::Num>(o["amount"].clone()).ok()
                                == Some(r.terms.order.amount)
                            && serde_json::from_value::<galata_wire::Num>(o["limit_price"].clone())
                                .ok()
                                == Some(r.terms.order.limit_price)
                    };
                    if !matches(old)
                        || !matches(new)
                        || old["order_id"] != r.order_id
                        || old["order_status"] != "cancelled"
                        || new["order_status"] != "open"
                        || !new["order_id"]
                            .as_str()
                            .is_some_and(|id| !id.is_empty() && id != r.order_id)
                    {
                        return Err("inconsistent replacement evidence".into());
                    }
                    Ok(new.clone())
                }),
            Ok(request) => derive_order::renew(venue, &r.order_id, &request)
                .await
                .map_err(|e| e.to_string()),
            Err(e) => Err(e.to_string()),
        }
    };
    let new = sent.and_then(|order: Value| {
        order["order_id"]
            .as_str()
            .map(str::to_string)
            .ok_or_else(|| "the venue's replacement stated no order id".to_string())
    });
    match new {
        Ok(new) => {
            let kept = lifetimes.resting.get_mut(label)?;
            kept.order_id = new.clone();
            kept.signed_ms = now_ms;
            kept.expiry = expiry;
            kept.queued = false;
            Some(Renewal::Renewed {
                label: label.to_string(),
                old: r.order_id,
                new,
            })
        }
        Err(why) => {
            lifetimes.refuse(label, &why);
            Some(Renewal::Refused {
                label: label.to_string(),
                why,
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::derive_sign::{Chain, OrderKey, TradeOrder};
    use crate::derive_standin::DeriveStandin;
    use crate::window::{FillIn, Window, strategy_by_number};
    use galata_wire::Side;
    use galata_wire::algo_id::AlgoId;
    use rust_decimal::Decimal;

    const S4: u64 = 125_903;
    const T0: u64 = 1_796_000_000_000;
    const SECOND: u64 = 1000;

    fn label() -> String {
        AlgoId {
            number: 7,
            run: 1_796_000_000,
            seq: 3,
        }
        .to_cloid()
    }

    fn signer() -> Signer {
        let key = OrderKey::from_hex(&format!("0x{}", "11".repeat(32))).unwrap();
        Signer::new(key, Chain::Mainnet, [0x22; 20])
    }

    fn terms() -> Terms {
        Terms {
            subaccount_id: S4,
            instrument: "ETH-20261225-4000-C".into(),
            order: TradeOrder {
                asset: [0x33; 20],
                sub_id: 7,
                limit_price: Decimal::from(5),
                amount: Decimal::from(1),
                max_fee: Decimal::from(10),
                recipient_id: S4,
                is_bid: true,
            },
            time_in_force: "post_only",
            label: label(),
        }
    }

    /// One option order placed at `T0` on purse_s4, kept.
    async fn placed(v: &DeriveStandin, s: &Signer, l: &mut Lifetimes) -> String {
        v.with(|st| st.now_s = T0 / SECOND);
        let request = s.sign(&terms(), T0, l.expiry(T0)).unwrap();
        let order = derive_order::send(v, &request).await.unwrap();
        let id = order["order_id"].as_str().unwrap().to_string();
        l.rests("purse_s4", &request, &id, T0);
        id
    }

    /// derive-execution, "A resting order kept for an hour".
    #[tokio::test]
    async fn an_order_kept_for_an_hour_is_renewed_before_each_expiry_and_never_lapses() {
        let (v, s, mut l) = (DeriveStandin::default(), signer(), Lifetimes::new(120));
        let mut window = Window::default();
        window.learn(&placed(&v, &s, &mut l).await, &label());
        let mut renewals = 0;
        for now in (T0..=T0 + 3600 * SECOND).step_by(SECOND as usize) {
            v.with(|st| st.now_s = now / SECOND);
            for r in renew_due(&v, &s, &mut l, now).await {
                match r {
                    Renewal::Renewed { label, new, .. } => {
                        window.learn(&new, &label);
                        renewals += 1;
                    }
                    Renewal::Refused { why, .. } => panic!("refused: {why}"),
                }
            }
            let open = v.with(|st| {
                st.lapse();
                st.open_with(&label())
            });
            assert_eq!(open.len(), 1, "at {} s: {open:?}", (now - T0) / SECOND);
        }
        // At two-thirds of 120 s: every 80 s.
        assert_eq!(renewals, 3600 / 80);
        let orders = v.with(|st| st.orders.clone());
        assert_eq!(orders.len(), renewals + 1);
        for o in &orders {
            let signed_s =
                o["nonce"].as_str().unwrap().parse::<u64>().unwrap() / 1_000_000 / SECOND;
            let expiry = o["signature_expiry_sec"].as_u64().unwrap();
            assert!(expiry > signed_s && expiry - signed_s <= 120, "{o}");
            assert_eq!(
                (o["label"].as_str(), o["mmp"].as_bool()),
                (Some(label().as_str()), Some(true))
            );
        }
        // Every venue order folds into the one algo order.
        assert!(orders.iter().all(|o| window.cloid_of(o["order_id"].as_str().unwrap()) == Some(label().as_str())));
    }

    /// derive-execution, "galata-exec and its guard both stop": the venue
    /// drops the order at its expiry, with nothing of galata-exec's running.
    #[tokio::test]
    async fn an_order_left_alone_is_gone_within_its_lifetime() {
        let (v, s, mut l) = (DeriveStandin::default(), signer(), Lifetimes::new(120));
        placed(&v, &s, &mut l).await;
        v.with(|st| {
            st.now_s = T0 / SECOND + 120;
            st.lapse();
            assert!(st.open_with(&label()).is_empty());
        });
    }

    /// derive-execution, "A renewal refused".
    #[tokio::test]
    async fn a_refused_renewal_lapses_at_its_expiry_and_is_reported() {
        let (v, s, mut l) = (DeriveStandin::default(), signer(), Lifetimes::new(120));
        let id = placed(&v, &s, &mut l).await;
        v.with(|st| st.refuse_replace = Some("code 11000: Insufficient funds".into()));

        let at = T0 + 80 * SECOND;
        v.with(|st| st.now_s = at / SECOND);
        let r = renew_due(&v, &s, &mut l, at).await;
        assert!(
            matches!(&r[..], [Renewal::Refused { why, .. }] if why.contains("11000")),
            "{r:?}"
        );
        // Not retried: it waits to lapse, still resting until then.
        assert!(renew_due(&v, &s, &mut l, at + 10 * SECOND).await.is_empty());
        let open = open_ids(&v, S4).await.unwrap();
        assert!(
            l.settle("purse_s4", &open, at + 10 * SECOND, at + 10 * SECOND)
                .is_empty()
        );
        assert!(l.resting().contains_key(&label()));

        // At its expiry the venue drops it, and its open orders say so.
        let after = T0 + 121 * SECOND;
        v.with(|st| st.now_s = after / SECOND);
        let open = open_ids(&v, S4).await.unwrap();
        let gone = l.settle("purse_s4", &open, after, after);
        assert_eq!(gone.len(), 1);
        assert!(gone[0].lapsed && gone[0].order_id == id && gone[0].label == label());
        assert!(
            gone[0]
                .refused
                .as_deref()
                .is_some_and(|w| w.contains("11000"))
        );
        // The strategy no longer has it resting, and the status states it.
        assert!(l.resting().is_empty());
        assert_eq!(l.last_lapse(), Some(&gone[0]));
    }

    #[tokio::test]
    async fn an_order_gone_before_its_expiry_is_no_lapse_and_a_read_older_than_it_judges_nothing() {
        let (v, s, mut l) = (DeriveStandin::default(), signer(), Lifetimes::new(120));
        placed(&v, &s, &mut l).await;
        // A read made before the order was signed does not drop it.
        assert!(
            l.settle("purse_s4", &BTreeSet::new(), T0 - 1, T0 + SECOND)
                .is_empty()
        );
        // Cancelled at the venue (an MMP trip, the guard): gone, not lapsed.
        v.with(|st| st.orders[0]["order_status"] = serde_json::json!("cancelled"));
        let open = open_ids(&v, S4).await.unwrap();
        let gone = l.settle("purse_s4", &open, T0 + 30 * SECOND, T0 + 30 * SECOND);
        assert!(gone.len() == 1 && !gone[0].lapsed, "{gone:?}");
        assert_eq!(l.last_lapse(), None);

        // With no read at all, an expired signature is a lapse all the same.
        let mut l = Lifetimes::new(60);
        placed(&v, &s, &mut l).await;
        assert!(l.lapse_expired(T0 + 59 * SECOND).is_empty());
        assert!(l.lapse_expired(T0 + 60 * SECOND)[0].lapsed);
    }

    #[tokio::test]
    async fn a_renewal_not_sent_before_the_expiry_is_not_sent_after_it() {
        let (v, s, mut l) = (DeriveStandin::default(), signer(), Lifetimes::new(120));
        placed(&v, &s, &mut l).await;
        assert_eq!(l.due(T0 + 79 * SECOND), Vec::<String>::new());
        assert_eq!(l.due(T0 + 80 * SECOND), [label()]);
        assert!(l.due(T0 + 120 * SECOND).is_empty());
    }

    /// algo-client-ids, "A re-placed order fills": the fill of the second
    /// venue order decodes to the first's algo, run and sequence.
    #[tokio::test]
    async fn a_fill_of_the_renewed_order_is_the_same_algo_orders() {
        let (v, s, mut l) = (DeriveStandin::default(), signer(), Lifetimes::new(120));
        let mut window = Window::default();
        let first = placed(&v, &s, &mut l).await;
        window.learn(&first, &label());
        let at = T0 + 80 * SECOND;
        v.with(|st| st.now_s = at / SECOND);
        let [Renewal::Renewed { new, .. }] = &renew_due(&v, &s, &mut l, at).await[..] else {
            panic!("not renewed");
        };
        assert_ne!(new, &first);
        window.learn(new, &label());

        let numbers = std::collections::BTreeMap::from([("s1".to_string(), 7)]);
        let fill = FillIn {
            coin: terms().instrument,
            side: Side::Bid,
            size: Decimal::from(1),
            price: Decimal::from(5),
            order_id: new.clone(),
            cloid: None,
            trade_id: "t1".into(),
            time_ms: at + SECOND,
            fee: None,
        };
        let (strategy, published) = window.take(fill, strategy_by_number(&numbers)).unwrap();
        assert_eq!(strategy.as_deref(), Some("s1"));
        assert_eq!(AlgoId::decode(&published.cloid), AlgoId::decode(&label()));
        // The renewal released when the algo cancels or the order fills.
        assert!(l.release(&label()).is_some_and(|r| &r.order_id == new));
    }

    /// derive-execution, pacing: a renewal waits behind a cancel, and one
    /// held past the bound is refused as rate-limited and lapses.
    #[tokio::test]
    async fn a_paced_renewal_goes_after_a_cancel_and_one_held_too_long_lapses() {
        use crate::derive_pace::{Kind, Pacer};
        let (v, s, mut l) = (DeriveStandin::default(), signer(), Lifetimes::new(120));
        placed(&v, &s, &mut l).await;
        let at = T0 + 80 * SECOND;
        v.with(|st| st.now_s = at / SECOND);
        let mut pacer: Pacer<String> = Pacer::new(0.5, 0.5, 5, T0);
        for label in l.due(at) {
            pacer.push(Kind::Renewal, &terms().instrument, label.clone(), at);
            l.queued(&label);
        }
        assert!(l.due(at + SECOND).is_empty(), "queued once");
        pacer.push(Kind::Cancel, "BTC-PERP", "a cancel".into(), at);
        let first = pacer.next(at).unwrap();
        assert_eq!(first.kind, Kind::Cancel);
        let second = pacer.next(at).unwrap();
        let r = renew_one(&v, &s, &mut l, &second.item, at).await;
        assert!(matches!(r, Some(Renewal::Renewed { .. })), "{r:?}");
        assert!(!l.resting()[&label()].queued);

        // The next one waits past the bound: refused, and left to lapse.
        let at = at + 80 * SECOND;
        for label in l.due(at) {
            pacer.push(Kind::Renewal, &terms().instrument, label.clone(), at);
            l.queued(&label);
        }
        for _ in 0..10 {
            pacer.push(Kind::Cancel, "BTC-PERP", "a cancel".into(), at);
        }
        let late = pacer.overdue(at + 6 * SECOND);
        assert_eq!(late.len(), 1);
        l.refuse(&late[0].0.item, &late[0].1.to_string());
        assert!(l.due(at + 7 * SECOND).is_empty());
        let gone = l.lapse_expired(at + 41 * SECOND);
        assert!(
            gone[0].lapsed
                && gone[0]
                    .refused
                    .as_deref()
                    .is_some_and(|w| w.starts_with("rate-limited"))
        );
    }
}
