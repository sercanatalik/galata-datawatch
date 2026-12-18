//! **A client order's venue client id** (`shared-account-orders`).
//!
//! A client order is a real order a granted client places by hand on a shared
//! account, one the owner also trades outside galata. Its `cloid` says so:
//!
//! ```text
//!   byte  0..1   2..3       4..15
//!         mark   client #   derived from the client's own order id
//!         "gc"   1..65535   FNV-1a 128 of its bytes, folded to 96 bits
//! ```
//!
//! The mark differs from an algo's ([`crate::algo_id::MARK`]), so an order on
//! a shared account is told apart three ways without a stored table: an
//! algo's, a client's, or neither, which is an order placed by hand. The last
//! twelve bytes are a function of the client's order id alone, so a retry
//! derives the same id and the venue's answer to it can be matched.
//!
//! The derivation is pinned by a test: an id already at the venue must decode
//! the same under every later release.

use std::fmt;

use crate::algo_id::AlgoId;

/// The two bytes every client order's id starts with: `gc`.
pub const MARK: [u8; 2] = *b"gc";

/// **The clients granted real orders, each with its number.** Fixed here, in
/// the one crate galata-markets and galata-exec both link. A number is never
/// reused: an order at the venue names its client by it for good.
/// `desk` is the owner's desk app, admitted by tailnet login
/// (`admit-desk-by-tailnet-login`). `telegram` is the backend of the owner's
/// Telegram app (`add-telegram-app`).
pub const ORDER_CLIENTS: [(&str, u16); 3] = [("mcp", 1), ("desk", 2), ("telegram", 3)];

/// The number of the client `name`, where it is granted real orders.
pub fn number_of(name: &str) -> Option<u16> {
    ORDER_CLIENTS
        .iter()
        .find(|(n, _)| *n == name)
        .map(|(_, number)| *number)
}

/// The client a number names, where it names one.
pub fn name_of(number: u16) -> Option<&'static str> {
    ORDER_CLIENTS
        .iter()
        .find(|(_, n)| *n == number)
        .map(|(name, _)| *name)
}

/// **Whether an open order is protective** (`protective-orders`, design D1
/// and D2): a client's take-profit or stop-loss, which the start cancel, a
/// halt and the guard leave resting on a shared account.
///
/// It is so on the venue's word, never on galata's label: the order bears a
/// client's mark with a number galata gave a client, AND the venue's own
/// listing says it is a trigger AND reduce-only. Such an order can only
/// shrink a position, so leaving it while nobody watches adds no risk.
///
/// **A flag the listing did not state is not a yes.** An order whose kind
/// could not be read is not protective and is cancelled with the rest: an
/// unknown order left resting may be a limit order, and a limit order left
/// unattended is what the three cancels exist to stop.
///
/// One function, so galata-exec and its guard cannot disagree.
pub fn is_protective(
    cloid: Option<&str>,
    is_trigger: Option<bool>,
    reduce_only: Option<bool>,
    is_client: impl Fn(u16) -> bool,
) -> bool {
    matches!(Placed::of(cloid), Placed::Client(id) if is_client(id.number))
        && is_trigger == Some(true)
        && reduce_only == Some(true)
}

/// What a client's name on the strategy window starts with: `client-<name>`.
/// Reserved: refused as a strategy's name wherever one is named, so a
/// client's orders are never read as a strategy's.
pub const WINDOW_PREFIX: &str = "client-";

/// **The name a client's orders are published under** on the strategy window:
/// `strategies.<venue>.<alias>.client-<name>.<kind>`.
pub fn window_name(client: &str) -> String {
    format!("{WINDOW_PREFIX}{client}")
}

/// Whether `strategy` is spelled as a client's window name is, whoever the
/// client: what a strategy may never be called.
pub fn is_window_name(strategy: &str) -> bool {
    strategy.starts_with(WINDOW_PREFIX)
}

/// A client order's id, decoded.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ClientId {
    /// The client's number, as the table beside the clients gives it. Never 0.
    pub number: u16,
    /// What the client's own order id derives to.
    pub tail: [u8; 12],
}

/// Why a client's order id cannot become a venue client id.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ClientIdError {
    /// Number 0 is no client's.
    #[error("0 is no client's number")]
    NoNumber,
    /// The client sent no order id.
    #[error("a client order needs an order id of its own")]
    NoOrderId,
}

/// Who placed an order, as its venue client id says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Placed {
    /// An algo, by its number, run and sequence.
    Algo(AlgoId),
    /// A granted client, by its number.
    Client(ClientId),
    /// Neither: an order placed outside galata, or one with no client id.
    Neither,
}

impl Placed {
    /// Whose `cloid` is. An absent id is neither's.
    pub fn of(cloid: Option<&str>) -> Placed {
        let Some(cloid) = cloid else {
            return Placed::Neither;
        };
        if let Some(id) = AlgoId::decode(cloid) {
            return Placed::Algo(id);
        }
        match ClientId::decode(cloid) {
            Some(id) => Placed::Client(id),
            None => Placed::Neither,
        }
    }

    /// **Whether the order is galata's**: it bears a mark, and the number
    /// behind the mark is one galata gave out. An order placed by hand whose
    /// random id happens to start with a mark names a number at random, so
    /// the number is asked for as well.
    pub fn is_galatas(
        &self,
        algo_known: impl Fn(u16) -> bool,
        client_known: impl Fn(u16) -> bool,
    ) -> bool {
        match self {
            Placed::Algo(id) => algo_known(id.number),
            Placed::Client(id) => client_known(id.number),
            Placed::Neither => false,
        }
    }
}

impl ClientId {
    /// The id of the order the client `number` calls `client_order_id`.
    pub fn derive(number: u16, client_order_id: &str) -> Result<ClientId, ClientIdError> {
        if number == 0 {
            return Err(ClientIdError::NoNumber);
        }
        if client_order_id.is_empty() {
            return Err(ClientIdError::NoOrderId);
        }
        Ok(ClientId {
            number,
            tail: fold(fnv1a_128(client_order_id.as_bytes())),
        })
    }

    /// **The id of the take-profit or stop-loss an entry carries**
    /// (`protective-orders`): the same client, and a tail that is a function
    /// of the entry's own id and the kind alone. So galata-exec, which signs
    /// the child, and anything that later reads it derive the same id with
    /// no stored table, and a child bears its client's mark as the entry
    /// does: that mark is half of what makes it protective.
    pub fn child(self, kind: crate::exec::TriggerKind) -> ClientId {
        let mut bytes = Vec::with_capacity(12 + 12);
        bytes.extend_from_slice(&self.tail);
        bytes.extend_from_slice(match kind {
            crate::exec::TriggerKind::TakeProfit => b"/take_profit",
            crate::exec::TriggerKind::StopLoss => b"/stop_loss",
        });
        ClientId {
            number: self.number,
            tail: fold(fnv1a_128(&bytes)),
        }
    }

    /// The 16 bytes.
    pub fn to_bytes(self) -> [u8; 16] {
        let mut b = [0u8; 16];
        b[0..2].copy_from_slice(&MARK);
        b[2..4].copy_from_slice(&self.number.to_be_bytes());
        b[4..16].copy_from_slice(&self.tail);
        b
    }

    /// The venue's form: `0x` and 32 lowercase hex digits.
    pub fn to_cloid(self) -> String {
        let mut s = String::with_capacity(34);
        s.push_str("0x");
        for byte in self.to_bytes() {
            s.push_str(&format!("{byte:02x}"));
        }
        s
    }

    /// A client order's id, when `cloid` is in the venue's form, bears the
    /// client mark and names a number. Anything else is no client's.
    pub fn decode(cloid: &str) -> Option<ClientId> {
        let hex = cloid.strip_prefix("0x")?;
        if hex.len() != 32 || !hex.is_ascii() {
            return None;
        }
        let mut b = [0u8; 16];
        for (i, byte) in b.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).ok()?;
        }
        if b[0..2] != MARK {
            return None;
        }
        let number = u16::from_be_bytes([b[2], b[3]]);
        if number == 0 {
            return None;
        }
        Some(ClientId {
            number,
            tail: b[4..16].try_into().expect("12 bytes"),
        })
    }
}

impl fmt::Display for ClientId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_cloid())
    }
}

/// FNV-1a over 128 bits: written here because this crate links no hashing
/// crate, and the standard library's hasher is not promised to stay the same.
fn fnv1a_128(bytes: &[u8]) -> u128 {
    const OFFSET: u128 = 0x6c62_272e_07bb_0142_62b8_2175_6295_c58d;
    const PRIME: u128 = 0x0000_0000_0100_0000_0000_0000_0000_013b;
    let mut hash = OFFSET;
    for byte in bytes {
        hash ^= u128::from(*byte);
        hash = hash.wrapping_mul(PRIME);
    }
    hash
}

/// 128 bits folded to 96, the high 32 over the low, as FNV is shortened.
fn fold(hash: u128) -> [u8; 12] {
    let folded = (hash >> 96) ^ (hash & ((1u128 << 96) - 1));
    folded.to_be_bytes()[4..16].try_into().expect("12 bytes")
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The ids `mcp`'s entry `o-1` gives its take-profit and its stop-loss.
    const PINNED_TP: &str = "0x67630001291eac5edc203a0c14425ad9";
    const PINNED_SL: &str = "0x6763000176d7b62f96213b30103b820b";

    #[test]
    fn every_order_client_has_a_number_of_its_own() {
        let mut numbers: Vec<u16> = ORDER_CLIENTS.iter().map(|(_, n)| *n).collect();
        numbers.sort_unstable();
        numbers.dedup();
        assert_eq!(numbers.len(), ORDER_CLIENTS.len(), "a number named twice");
        assert!(!numbers.contains(&0), "0 is no client's");
        // Pinned: an order at the venue names `mcp` by 1 for good.
        assert_eq!(number_of("mcp"), Some(1));
        assert_eq!(name_of(1), Some("mcp"));
        // And `desk` by 2 (admit-desk-by-tailnet-login).
        assert_eq!(number_of("desk"), Some(2));
        assert_eq!(name_of(2), Some("desk"));
        // And `telegram` by 3 (add-telegram-app).
        assert_eq!(number_of("telegram"), Some(3));
        assert_eq!(name_of(3), Some("telegram"));
        assert_eq!(number_of("operator"), None);
        assert_eq!(name_of(4), None);
    }

    #[test]
    fn a_clients_window_name_is_reserved() {
        assert_eq!(window_name("mcp"), "client-mcp");
        assert!(is_window_name("client-mcp"));
        assert!(is_window_name("client-anything"), "whoever the client");
        assert!(!is_window_name("s1"));
        assert!(!is_window_name("clients"));
    }

    #[test]
    fn the_hash_is_fnv1a_128_as_published() {
        assert_eq!(fnv1a_128(b""), 0x6c62_272e_07bb_0142_62b8_2175_6295_c58d);
        assert_eq!(fnv1a_128(b"a"), 0xd228_cb69_6f1a_8caf_7891_2b70_4e4a_8964);
    }

    /// An id at the venue must decode the same for good: this value is fixed.
    #[test]
    fn the_derivation_is_pinned() {
        let id = ClientId::derive(1, "o-1").unwrap();
        assert_eq!(id.to_cloid(), "0x67630001d08b5822836dbc79c3582dbb");
    }

    #[test]
    fn the_same_order_id_always_derives_the_same_cloid() {
        let first = ClientId::derive(1, "o-1").unwrap();
        let retry = ClientId::derive(1, "o-1").unwrap();
        assert_eq!(first, retry);
        assert_eq!(first.to_cloid().len(), 34);
        assert_ne!(first, ClientId::derive(1, "o-2").unwrap());
        // Another client's same order id is another order.
        assert_ne!(first, ClientId::derive(2, "o-1").unwrap());
        assert_eq!(ClientId::decode(&first.to_cloid()), Some(first));
    }

    #[test]
    fn a_missing_number_or_order_id_is_refused() {
        assert_eq!(ClientId::derive(0, "o-1"), Err(ClientIdError::NoNumber));
        assert_eq!(ClientId::derive(1, ""), Err(ClientIdError::NoOrderId));
    }

    #[test]
    fn protective_is_a_clients_reduce_only_trigger_on_the_venues_word() {
        let client = ClientId::derive(1, "a-stop").unwrap().to_cloid();
        let unknown_client = ClientId::derive(900, "a-stop").unwrap().to_cloid();
        let algo = "0x67610007000000010000000000000029";
        let known = |n: u16| name_of(n).is_some();
        // (what it is, client id, is a trigger, reduce-only, protective)
        /// What it is, its client id, the venue's two flags, and whether
        /// it is protective.
        type Case<'a> = (&'a str, Option<&'a str>, Option<bool>, Option<bool>, bool);
        let cases: [Case; 10] = [
            (
                "a client's stop or take-profit",
                Some(&client),
                Some(true),
                Some(true),
                true,
            ),
            (
                "a client's limit order",
                Some(&client),
                Some(false),
                Some(false),
                false,
            ),
            (
                "a client's reduce-only limit",
                Some(&client),
                Some(false),
                Some(true),
                false,
            ),
            (
                "a client's trigger that may open",
                Some(&client),
                Some(true),
                Some(false),
                false,
            ),
            (
                "an algo's order, whatever it says",
                Some(algo),
                Some(true),
                Some(true),
                false,
            ),
            (
                "an order with no mark",
                Some("0x00000000000000000000000000000001"),
                Some(true),
                Some(true),
                false,
            ),
            (
                "an order with no client id",
                None,
                Some(true),
                Some(true),
                false,
            ),
            (
                "a mark with a number given to no client",
                Some(&unknown_client),
                Some(true),
                Some(true),
                false,
            ),
            (
                "a listing that does not say trigger",
                Some(&client),
                None,
                Some(true),
                false,
            ),
            (
                "a listing that does not say reduce-only",
                Some(&client),
                Some(true),
                None,
                false,
            ),
        ];
        for (what, cloid, is_trigger, reduce_only, expected) in cases {
            assert_eq!(
                is_protective(cloid, is_trigger, reduce_only, known),
                expected,
                "{what}"
            );
        }
    }

    #[test]
    fn an_entrys_children_are_its_clients_and_each_has_an_id_of_its_own() {
        use crate::exec::TriggerKind;
        let entry = ClientId::derive(1, "o-1").unwrap();
        let (tp, sl) = (
            entry.child(TriggerKind::TakeProfit),
            entry.child(TriggerKind::StopLoss),
        );
        assert_eq!((tp.number, sl.number), (1, 1), "the entry's client");
        assert!(tp != sl && tp != entry && sl != entry);
        // The same entry always derives the same children.
        assert_eq!(tp, entry.child(TriggerKind::TakeProfit));
        // Another entry's are others.
        let other = ClientId::derive(1, "o-2").unwrap();
        assert_ne!(tp, other.child(TriggerKind::TakeProfit));
        // A child decodes as a client's order, as the venue hands it back.
        assert_eq!(ClientId::decode(&sl.to_cloid()), Some(sl));
        // Pinned: an id already at the venue must derive the same for good.
        assert_eq!(tp.to_cloid(), PINNED_TP);
        assert_eq!(sl.to_cloid(), PINNED_SL);
    }

    #[test]
    fn an_algos_id_and_a_random_id_are_no_clients() {
        let algo = AlgoId {
            number: 7,
            run: 1_795_900_000,
            seq: 41,
        };
        assert_eq!(ClientId::decode(&algo.to_cloid()), None);
        // A desk order's random cloid.
        assert_eq!(ClientId::decode("0x9f3c00000000000000000000000000ab"), None);
        // The mark with number 0, and what is not the venue's form.
        assert_eq!(ClientId::decode("0x67630000000000000000000000000001"), None);
        assert_eq!(ClientId::decode("0x6763"), None);
        assert_eq!(ClientId::decode("o-1"), None);
    }

    #[test]
    fn the_venues_uppercase_hex_still_decodes() {
        let id = ClientId::derive(1, "o-1").unwrap();
        assert_eq!(
            ClientId::decode(&id.to_cloid().to_uppercase().replacen("0X", "0x", 1)),
            Some(id)
        );
    }

    #[test]
    fn an_id_says_whether_an_algo_a_client_or_neither_placed_it() {
        let algo = AlgoId {
            number: 7,
            run: 1_795_900_000,
            seq: 41,
        };
        let client = ClientId::derive(1, "o-1").unwrap();
        assert_eq!(Placed::of(Some(&algo.to_cloid())), Placed::Algo(algo));
        assert_eq!(Placed::of(Some(&client.to_cloid())), Placed::Client(client));
        assert_eq!(
            Placed::of(Some("0x9f3c00000000000000000000000000ab")),
            Placed::Neither
        );
        assert_eq!(Placed::of(None), Placed::Neither);
        // An algo's id is never a client's, nor the reverse.
        assert_eq!(AlgoId::decode(&client.to_cloid()), None);
    }

    #[test]
    fn a_mark_with_a_number_galata_never_gave_is_not_galatas() {
        let client = Placed::of(Some(&ClientId::derive(1, "o-1").unwrap().to_cloid()));
        assert!(client.is_galatas(|_| false, |n| n == 1));
        assert!(
            !client.is_galatas(|_| true, |n| n == 2),
            "an unknown client"
        );
        let algo = Placed::of(Some(
            &AlgoId {
                number: 7,
                run: 1,
                seq: 1,
            }
            .to_cloid(),
        ));
        assert!(algo.is_galatas(|n| n == 7, |_| false));
        assert!(!algo.is_galatas(|n| n == 8, |_| true), "an unknown algo");
        assert!(!Placed::Neither.is_galatas(|_| true, |_| true));
    }
}
