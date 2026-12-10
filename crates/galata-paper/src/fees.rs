//! **Each venue's base fee rule** (`add-paper-trading`, design D7): what a
//! paper fill is charged.
//!
//! The rule and its table live in [`galata_wire::costs`]
//! (`add-algo-market-helpers`), with each venue's figures and their sources,
//! so that the fee an algo estimates from the rule it reads and the fee this
//! venue charges are computed by the same code from the same table.

pub use galata_wire::costs::schedule;

#[cfg(test)]
mod tests {
    use super::*;

    /// One rule, read by both: a rate changed in the table changes what paper
    /// charges and what an algo reads, with nothing else edited.
    #[test]
    fn paper_charges_the_table_an_algo_reads() {
        assert_eq!(schedule(), galata_wire::costs::schedule());
        for venue in ["hyperliquid", "derive-xyz", "rh-crypto"] {
            assert!(schedule().contains_key(venue), "{venue} has a rule");
        }
    }
}
