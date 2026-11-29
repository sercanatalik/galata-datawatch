//! **Each venue's base fee rule** (`add-paper-trading`, design D7), read from
//! the venue's own pages on the date stated. A paper fill is charged the base
//! tier: no volume discount, no staking discount, no rebate.
//!
//! | venue | rule | source, read 2026-11-29 |
//! |---|---|---|
//! | hyperliquid | perpetuals 0.045% taker, 0.015% maker | <https://hyperliquid.gitbook.io/hyperliquid-docs/trading/fees>, tier 0 |
//! | derive-xyz | 0.03% taker plus $0.50 a taker fill, 0.01% maker; an option's rate on the underlying's notional, capped at 12.5% of its premium | <https://docs.derive.xyz/reference/fees>; <https://docs.derive.xyz/docs/institutional-trading-rewards-program> |
//! | rh-crypto | none charged: see below | <https://robinhood.com/us/en/support/articles/crypto-fee-tiers> |
//!
//! **Derive's pages disagree on the taker's base charge**: the API reference
//! states $0.50, the help centre $0.10 for perpetuals. The API reference is
//! taken, as the venue's own contract.
//!
//! **Robinhood Crypto's fee depends on the account's tier**, set by its own
//! 30-day volume on the API's v2 orders, and none of that is on the bus. Paper
//! fills there are charged nothing and say so by a fee of zero: the spread,
//! which the touch fill already pays, is the cost modelled.

use std::collections::BTreeMap;

use galata_wire::Num;

use crate::core::Fees;
use crate::core::market::{DERIVE, HYPERLIQUID, RH_CRYPTO};

/// The schedule the engine charges.
pub fn schedule() -> BTreeMap<String, Fees> {
    BTreeMap::from([
        (
            HYPERLIQUID.to_string(),
            Fees::rates(Num::new(45, 5), Num::new(15, 5)),
        ),
        (
            DERIVE.to_string(),
            Fees {
                taker: Num::new(3, 4),
                maker: Num::new(1, 4),
                taker_base: Num::new(5, 1),
                option_on_index: true,
                option_cap: Some(Num::new(125, 3)),
            },
        ),
        (RH_CRYPTO.to_string(), Fees::rates(Num::ZERO, Num::ZERO)),
    ])
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    fn n(v: &str) -> Num {
        Num::from_str(v).unwrap()
    }

    #[test]
    fn a_taker_and_a_maker_fill_on_each_venue() {
        let s = schedule();
        let hl = s["hyperliquid"];
        assert_eq!(hl.charge(n("1"), n("10000"), false, None), n("4.5"));
        assert_eq!(hl.charge(n("1"), n("10000"), true, None), n("1.5"));
        let derive = s["derive-xyz"];
        // A perpetual: 0.03% of 10,000 plus 0.50; 0.01% as maker.
        assert_eq!(derive.charge(n("1"), n("10000"), false, None), n("3.5"));
        assert_eq!(derive.charge(n("1"), n("10000"), true, None), n("1"));
        // An option: on the index, capped at 12.5% of the premium.
        assert_eq!(
            derive.charge(n("1"), n("1000"), false, Some(n("90000"))),
            n("27.5")
        );
        assert_eq!(
            derive.charge(n("1"), n("100"), true, Some(n("90000"))),
            n("9")
        );
        let rh = s["rh-crypto"];
        assert_eq!(rh.charge(n("1"), n("3000"), false, None), Num::ZERO);
        assert_eq!(rh.charge(n("1"), n("3000"), true, None), Num::ZERO);
    }
}
