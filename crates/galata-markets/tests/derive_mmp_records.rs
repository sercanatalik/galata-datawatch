//! **galata-exec reads the algo records galata-markets keeps**
//! (`add-derive-algo-execution`, task 8.1): the currencies whose MMP
//! galata-exec requires on a Derive subaccount come from each record's
//! `venue` and `alias`, as galata-markets writes them to the bucket. A test
//! that built records by hand once named a field no record has, and every
//! Derive record then counted as trading nothing.

use std::collections::BTreeMap;

use galata_exec::derive_mmp::traded_currencies;
use galata_markets::algos::Record;
use serde_json::{Value, json};

/// A record as the bucket holds it, through galata-markets' own type.
fn kept(record: Value) -> Value {
    let record: Record = serde_json::from_value(record).expect("a record galata-markets reads");
    serde_json::to_value(record).expect("as it writes it")
}

#[test]
fn a_derive_record_counts_its_chain_and_perpetual_on_its_alias() {
    let records = BTreeMap::from([
        (
            "probe".to_string(),
            kept(json!({
                "strategy": "probe", "venue": "derive-xyz", "alias": "purse_s4",
                "token_sha256": "00", "enabled": false,
                "changed_by": "operator", "changed_at": 0,
                "scope": [
                    {"venue": "derive-xyz", "chain": "ETH", "max_days": 30},
                    {"venue": "derive-xyz", "ticker": "ETH-PERP"},
                ],
            })),
        ),
        (
            "on-paper".to_string(),
            kept(json!({
                "strategy": "on-paper", "venue": "paper", "alias": "purse_s4",
                "token_sha256": "00", "enabled": true,
                "changed_by": "operator", "changed_at": 0,
                "scope": [{"venue": "derive-xyz", "ticker": "BTC-PERP"}],
            })),
        ),
    ]);
    let traded = traded_currencies(&records, &["purse_s4".into(), "purse_s5".into()]);
    assert_eq!(
        traded["purse_s4"].iter().collect::<Vec<_>>(),
        ["ETH"],
        "the Derive record's currency, and nothing from the paper one"
    );
    assert!(traded["purse_s5"].is_empty());
}
