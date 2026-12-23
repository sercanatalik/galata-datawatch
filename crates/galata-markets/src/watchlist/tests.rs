//! `watchlist-api`'s decisions, without a bus: what an add makes or why not,
//! and how the list is ordered.

use super::*;
use galata_wire::watchlist::Listed;

const NOW: i64 = 1_796_000_000_000_000;
/// 2026-12-25 08:00 UTC, as Derive states BTC's expiry.
const XMAS: i64 = 1_798_185_600_000_000;

fn perp(ticker: &str, active: bool) -> Listed {
    Listed {
        name: ticker.into(),
        ticker: ticker.into(),
        contract: Contract::Perpetual,
        active,
    }
}

fn option(name: &str, underlying: &str, strike: &str, right: Right, expiry: i64) -> Listed {
    Listed {
        name: name.into(),
        ticker: name.into(),
        contract: Contract::Option(OptionTerms {
            underlying: underlying.into(),
            strike: strike.into(),
            expiry_micros: expiry,
            right,
        }),
        active: true,
    }
}

fn listing(venue: &str, part: &str, read_at: i64, instruments: Vec<Listed>) -> Listing {
    Listing {
        venue: venue.into(),
        part: part.into(),
        dex: (venue == "hyperliquid" && part != MAIN_DEX).then(|| part.to_string()),
        read_at_micros: read_at,
        refresh_secs: 300,
        quote: None,
        instruments,
    }
}

fn hyperliquid() -> BTreeMap<String, Listing> {
    BTreeMap::from([
        (
            "main".into(),
            listing(
                "hyperliquid",
                "main",
                NOW,
                vec![perp("BTC", true), perp("SOL", true), perp("OLD", false)],
            ),
        ),
        (
            "xyz".into(),
            listing(
                "hyperliquid",
                "xyz",
                NOW,
                vec![perp("TSLA", true), perp("NVDA", true)],
            ),
        ),
    ])
}

fn derive() -> BTreeMap<String, Listing> {
    BTreeMap::from([
        (
            "BTC".into(),
            listing(
                "derive-xyz",
                "BTC",
                NOW,
                vec![
                    option("BTC-20261225-60000-P", "BTC", "60000", Right::Put, XMAS),
                    option("BTC-20261225-60000-C", "BTC", "60000", Right::Call, XMAS),
                    option("BTC-20261225-100000-C", "BTC", "100000", Right::Call, XMAS),
                    option("BTC-20261225-9500-C", "BTC", "9500", Right::Call, XMAS),
                ],
            ),
        ),
        (
            "ADA".into(),
            listing(
                "derive-xyz",
                "ADA",
                NOW,
                vec![option(
                    "ADA-20261127-0_15-C",
                    "ADA",
                    "0.15",
                    Right::Call,
                    NOW + 1,
                )],
            ),
        ),
    ])
}

fn ask(body: serde_json::Value) -> Ask {
    Ask::parse(&body).unwrap()
}

#[test]
fn a_builder_dex_perpetual_is_added_under_its_dex() {
    let entry = decide(
        &ask(serde_json::json!({"venue": "hyperliquid", "dex": "xyz", "ticker": "TSLA"})),
        &hyperliquid(),
        "controlboard",
        NOW,
    )
    .unwrap();
    assert_eq!(entry.key(), "hyperliquid.xyz.TSLA");
    assert_eq!(entry.added_by, "controlboard");
    assert_eq!(entry.added_at_micros, NOW);
}

#[test]
fn a_ticker_the_venue_does_not_list_or_has_delisted_is_refused_by_name() {
    let unlisted = decide(
        &ask(serde_json::json!({"venue": "hyperliquid", "ticker": "FOO"})),
        &hyperliquid(),
        "operator",
        NOW,
    );
    assert!(matches!(unlisted, Err(Refusal::Invalid(e)) if e.contains("FOO")));
    let delisted = decide(
        &ask(serde_json::json!({"venue": "hyperliquid", "ticker": "OLD"})),
        &hyperliquid(),
        "operator",
        NOW,
    );
    assert!(matches!(delisted, Err(Refusal::Invalid(e)) if e.contains("delisted")));
}

#[test]
fn an_option_is_added_by_its_terms_under_the_venues_name() {
    let entry = decide(
        &ask(serde_json::json!({
            "venue": "derive-xyz", "underlying": "ADA", "expiry": "2026-11-27",
            "strike": "0.15", "right": "call"
        })),
        &derive(),
        "controlboard",
        NOW,
    )
    .unwrap();
    assert_eq!(entry.venue_name, "ADA-20261127-0_15-C");
    assert_eq!(entry.key(), "derive-xyz.main.ADA-20261127-0_15-C");
    match entry.contract {
        Contract::Option(terms) => {
            assert_eq!(terms.strike, "0.15");
            assert_eq!(terms.expiry_micros, NOW + 1, "the venue's own expiry");
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn an_option_with_no_such_terms_lists_the_strikes_listed_that_day() {
    let refused = decide(
        &ask(serde_json::json!({
            "venue": "derive-xyz", "underlying": "BTC", "expiry": "2026-12-25",
            "strike": "61000", "right": "put"
        })),
        &derive(),
        "controlboard",
        NOW,
    );
    match refused {
        Err(Refusal::Invalid(e)) => {
            assert!(e.contains("9500, 60000, 100000"), "in strike order: {e}");
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn an_expired_option_is_refused() {
    let refused = decide(
        &ask(serde_json::json!({
            "venue": "derive-xyz", "underlying": "ADA", "expiry": "2026-11-27",
            "strike": "0.15", "right": "call"
        })),
        &derive(),
        "controlboard",
        NOW + 2,
    );
    assert!(matches!(refused, Err(Refusal::Invalid(e)) if e.contains("expired")));
}

#[test]
fn a_strike_sent_as_a_number_is_refused() {
    let refused = Ask::parse(&serde_json::json!({
        "venue": "derive-xyz", "underlying": "ADA", "expiry": "2026-11-27",
        "strike": 0.15, "right": "call"
    }));
    assert!(matches!(refused, Err(Refusal::Invalid(e)) if e.contains("strike")));
}

#[test]
fn a_venue_that_takes_no_watchlist_is_refused() {
    let refused = Ask::parse(&serde_json::json!({"venue": "rh-chain", "ticker": "TSLA"}));
    assert!(matches!(refused, Err(Refusal::Invalid(e)) if e.contains("does not take a watchlist")));
}

#[test]
fn a_listing_that_is_not_current_or_never_read_is_unavailable() {
    let mut stale = hyperliquid();
    for listing in stale.values_mut() {
        listing.read_at_micros = NOW - 601 * 1_000_000;
    }
    let asked = ask(serde_json::json!({"venue": "hyperliquid", "ticker": "SOL"}));
    assert!(matches!(
        decide(&asked, &stale, "operator", NOW),
        Err(Refusal::Unavailable(_))
    ));
    assert!(matches!(
        decide(&asked, &BTreeMap::new(), "operator", NOW),
        Err(Refusal::Unavailable(_))
    ));
}

#[test]
fn the_list_is_pinned_first_in_declared_order_then_by_time_added() {
    let pinned = vec![
        Pinned {
            venue: "hyperliquid".into(),
            dex: None,
            ticker: "BTC".into(),
        },
        Pinned {
            venue: "hyperliquid".into(),
            dex: None,
            ticker: "ETH".into(),
        },
    ];
    let added = |ticker: &str, dex: Option<&str>, at: i64| Entry {
        venue: "hyperliquid".into(),
        dex: dex.map(str::to_string),
        ticker: ticker.into(),
        venue_name: ticker.into(),
        contract: Contract::Perpetual,
        added_at_micros: at,
        added_by: "operator".into(),
    };
    let entries = vec![
        added("NVDA", Some("xyz"), 20),
        added("SOL", None, 10),
        // Added and also pinned: shown once, as pinned.
        added("BTC", None, 5),
    ];
    let listed = rows(&pinned, &entries, &Listings::default(), NOW);
    let keys: Vec<(&str, bool)> = listed
        .iter()
        .map(|r| (r.ticker.as_str(), r.pinned))
        .collect();
    assert_eq!(
        keys,
        [
            ("BTC", true),
            ("ETH", true),
            ("SOL", false),
            ("NVDA", false)
        ]
    );
    assert_eq!(listed[3].dex.as_deref(), Some("xyz"));
}

#[test]
fn an_options_row_carries_its_terms_and_reads_expired_once_past() {
    let entry = Entry {
        venue: "derive-xyz".into(),
        dex: None,
        ticker: "BTC-20261225-60000-P".into(),
        venue_name: "BTC-20261225-60000-P".into(),
        contract: Contract::Option(OptionTerms {
            underlying: "BTC".into(),
            strike: "60000".into(),
            expiry_micros: XMAS,
            right: Right::Put,
        }),
        added_at_micros: 1,
        added_by: "controlboard".into(),
    };
    let live = Row::of_entry(&entry, XMAS - 1);
    assert_eq!(live.kind, "option");
    assert_eq!(live.underlying.as_deref(), Some("BTC"));
    assert_eq!(live.strike.as_deref(), Some("60000"));
    assert!(!live.expired);
    assert!(Row::of_entry(&entry, XMAS).expired);
    let json = serde_json::to_value(&live).unwrap();
    assert_eq!(json["right"], "put");
}

#[test]
fn strikes_are_ordered_as_decimals_without_a_float() {
    let mut strikes = vec!["100000", "9500", "0.15", "60000", "0.2", "1.7"];
    strikes.sort_by_key(|s| StrikeOrder::of(s));
    assert_eq!(strikes, ["0.15", "0.2", "1.7", "9500", "60000", "100000"]);
}

#[test]
fn a_held_instrument_finds_its_watchlist_key() {
    // A builder dex by its prefix, or by the row's dex; the main one bare.
    assert_eq!(
        key_of("hyperliquid", None, "xyz:NVDA"),
        "hyperliquid.xyz.NVDA"
    );
    assert_eq!(
        key_of("hyperliquid", Some("xyz"), "NVDA"),
        "hyperliquid.xyz.NVDA"
    );
    assert_eq!(
        key_of("hyperliquid", Some("xyz"), "xyz:NVDA"),
        "hyperliquid.xyz.NVDA"
    );
    assert_eq!(key_of("hyperliquid", None, "BTC"), "hyperliquid.main.BTC");
    assert_eq!(
        key_of("hyperliquid", Some(""), "BTC"),
        "hyperliquid.main.BTC"
    );
    // A Derive name is taken whole.
    assert_eq!(
        key_of("derive-xyz", None, "ETH-20270326-4000-C"),
        "derive-xyz.main.ETH-20270326-4000-C"
    );
}

#[test]
fn only_perpetual_and_option_legs_held_are_positions() {
    let measurement = serde_json::json!({"breakdown": [
        {"factor": "HYPE", "legs": [
            {"venue": "hyperliquid", "account": "a", "instrument": "HYPE", "leg": "spot", "units": 100.0},
            {"venue": "hyperliquid", "account": "a", "instrument": "xyz:HYPE", "leg": "perp", "units": 0.0},
        ]},
        {"factor": "ETH", "legs": [
            {"venue": "hyperliquid", "account": "a", "instrument": "ETH", "leg": "perp", "units": -2.0},
            {"venue": "derive-xyz", "account": "b", "instrument": "ETH-20270326-4000-C", "leg": "option", "units": 3.0},
        ]},
    ]});
    let held: Vec<String> = positions_in(&measurement).into_iter().collect();
    assert_eq!(
        held,
        [
            "derive-xyz.main.ETH-20270326-4000-C",
            "hyperliquid.main.ETH"
        ]
    );
}

#[test]
fn an_accounts_open_orders_name_their_keys() {
    let now = serde_json::json!({"kinds": {"orders": {"rows": [
        {"dex": "xyz", "ticker": "GOLD"},
        {"dex": null, "ticker": "SOL"},
    ]}}});
    let keys: Vec<String> = orders_in("hyperliquid", &now).into_iter().collect();
    assert_eq!(keys, ["hyperliquid.main.SOL", "hyperliquid.xyz.GOLD"]);
    assert!(orders_in("hyperliquid", &serde_json::json!({"kinds": {}})).is_empty());
}
