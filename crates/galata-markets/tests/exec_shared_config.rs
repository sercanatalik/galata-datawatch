//! **One document, two services, one answer** (`add-exec-shared-accounts`,
//! task 2.2): galata-markets checks a client's order before it publishes it
//! and galata-exec checks it again before it signs, each against the limits
//! `[exec.<venue>.clients.<name>]` states. Both hand the tables to
//! `galata_wire::shared`; this loads one document through each service's own
//! loader and holds them to the same shared accounts and the same limits.

use galata_datawatch::config::{Adapters, Config, Origin};
use galata_exec::config::ExecVenue;
use galata_markets::{exec_accounts_of, exec_shared_of};

struct Any;
impl Adapters for Any {
    fn supplies(&self, _: &str, _: galata_wire::Series) -> bool {
        true
    }
    fn known(&self, _: &str) -> bool {
        true
    }
    fn known_names(&self) -> Vec<&'static str> {
        vec!["hyperliquid", "derive-xyz"]
    }
}

/// The committed configuration with what a machine's overlay adds: a ledger,
/// and `[exec.hyperliquid]` with `extra` after its required keys.
fn document(extra: &str) -> Config {
    let committed = include_str!("../../../config/datawatch.toml");
    let doc = format!(
        r#"{committed}
[ledger]
root = "var/ledger"
snapshot_secs = 300
discover_secs = 600
ledger_share = 0.25
fingerprint_key_var = "FP"

[ledger.account.acct]
venue = "hyperliquid"
address_var = "ADDR_MAIN"
dexes = [""]

[exec.hyperliquid]
network = "mainnet"
allow_mainnet = true
master = "acct"
agent_key_var = "EXEC_KEY"
exec_share = 0.25
guard_key_var = "GUARD_KEY"
{extra}"#
    );
    Config::load_from_str(&doc, Origin::File("test".into()), &Any).expect("the document loads")
}

const SHARED: &str = r#"accounts = ["acct_s1"]
shared = ["acct", "acct_s2"]

[exec.hyperliquid.clients.mcp]
accounts = ["acct"]
order_usd = "1000"
instrument_usd = "5000.50"
price_band_pct = "2.5"
orders_per_minute = 7
"#;

#[test]
fn both_services_derive_the_same_shared_accounts_and_limits() {
    let config = document(SHARED);
    let exec = ExecVenue::from_config(&config, "hyperliquid")
        .unwrap()
        .shared("hyperliquid")
        .unwrap();
    let markets = exec_shared_of(config.exec.as_ref()).unwrap();
    assert_eq!(markets["hyperliquid"], exec);

    // And the answer is the document's, not two matching defaults.
    assert!(exec.is_shared("acct") && exec.is_shared("acct_s2"));
    assert!(!exec.is_shared("acct_s1"));
    let rules = exec.rules("mcp", "acct").expect("named for the master");
    assert_eq!(rules.limits.order_usd.unwrap().to_string(), "1000");
    assert_eq!(rules.limits.instrument_usd.unwrap().to_string(), "5000.50");
    assert_eq!(rules.price_band_pct.to_string(), "2.5");
    assert_eq!(rules.orders_per_minute, 7);
    assert!(
        exec.rules("mcp", "acct_s2").is_none(),
        "shared, and not named for the client"
    );

    // The algo accounts stay the algo accounts alone, at both.
    let algo = exec_accounts_of(config.exec.as_ref()).unwrap();
    let declared = ExecVenue::from_config(&config, "hyperliquid").unwrap();
    assert_eq!(
        algo["hyperliquid"].iter().cloned().collect::<Vec<_>>(),
        declared.accounts
    );
}

#[test]
fn a_document_with_neither_key_gives_both_no_shared_account() {
    let config = document("accounts = [\"acct_s1\"]\n");
    let exec = ExecVenue::from_config(&config, "hyperliquid")
        .unwrap()
        .shared("hyperliquid")
        .unwrap();
    let markets = exec_shared_of(config.exec.as_ref()).unwrap();
    assert_eq!(markets["hyperliquid"], exec);
    assert!(exec.accounts.is_empty() && exec.clients.is_empty());
}

#[test]
fn a_malformed_limit_refuses_both_naming_it() {
    let config = document(&SHARED.replace(r#""5000.50""#, r#""five""#));
    let exec = ExecVenue::from_config(&config, "hyperliquid")
        .unwrap_err()
        .to_string();
    let markets = exec_shared_of(config.exec.as_ref()).unwrap_err();
    assert_eq!(exec, markets, "the same refusal, from the same parser");
    assert!(
        markets.contains("[exec.hyperliquid.clients.mcp] instrument_usd = \"five\""),
        "{markets}"
    );
}

#[test]
fn an_alias_under_both_lists_refuses_both() {
    let config = document(&SHARED.replace(r#"["acct", "acct_s2"]"#, r#"["acct", "acct_s1"]"#));
    let exec = ExecVenue::from_config(&config, "hyperliquid")
        .unwrap_err()
        .to_string();
    let markets = exec_shared_of(config.exec.as_ref()).unwrap_err();
    assert_eq!(exec, markets);
    assert!(markets.contains("`acct_s1` under both"), "{markets}");
}

/// **The committed configuration's own example** (task 2.3): the commented
/// `[exec.hyperliquid]` block of `config/datawatch.toml`, uncommented as an
/// operator would write it into an overlay, with a figure in place of each
/// `<USD>`, loads at both services. An example that stopped loading would
/// be copied into an overlay before anyone found out.
/// **Every configuration snippet `docs/execution.md` shows loads**
/// (`add-exec-shared-accounts`, task 3.9), at galata-exec and at
/// galata-markets, once its placeholder limits are given a value: a document
/// an operator copies must not be one a start refuses.
#[test]
fn every_configuration_snippet_in_the_execution_doc_loads_at_both_services() {
    let doc = include_str!("../../../docs/execution.md");
    let committed = include_str!("../../../config/datawatch.toml");
    let mut snippets = Vec::new();
    let mut rest = doc;
    while let Some(start) = rest.find("```toml\n") {
        let body = &rest[start + "```toml\n".len()..];
        let end = body.find("```").expect("a closed fence");
        snippets.push(&body[..end]);
        rest = &body[end + 3..];
    }
    assert_eq!(
        snippets.len(),
        3,
        "the algo accounts' snippet, the shared one and Derive's"
    );
    let derive = snippets.pop().expect("three");
    assert!(
        derive.contains("[exec.derive-xyz]"),
        "the third is Derive's"
    );
    assert!(
        snippets[1].contains("shared = ["),
        "the second is the shared one"
    );
    // No limit value is committed in a public document: each is the placeholder.
    for limit in ["order_usd", "instrument_usd"] {
        assert!(
            snippets[1].contains(&format!("{limit} = \"<USD>\"")),
            "the doc states {limit} as a figure, or not at all"
        );
    }
    assert!(
        !doc.contains("vaultAddress\": "),
        "no request is documented here"
    );

    let mut loaded = Vec::new();
    for snippet in &snippets {
        let overlay = snippet.replace("\"<USD>\"", "\"100\"");
        let document = format!(
            r#"{committed}
[ledger]
root = "var/ledger"
snapshot_secs = 300
discover_secs = 600
ledger_share = 0.25
fingerprint_key_var = "FP"

[ledger.account.example]
venue = "hyperliquid"
address_var = "ADDR_MAIN"
dexes = [""]

{overlay}"#
        );
        let config = Config::load_from_str(&document, Origin::File("test".into()), &Any)
            .unwrap_or_else(|e| panic!("a documented snippet does not load: {e}\n{snippet}"));
        let exec = ExecVenue::from_config(&config, "hyperliquid")
            .unwrap_or_else(|e| panic!("galata-exec refuses a documented snippet: {e}"));
        let at_exec = exec.shared("hyperliquid").unwrap();
        let at_markets = exec_shared_of(config.exec.as_ref()).unwrap();
        assert_eq!(
            at_markets.get("hyperliquid").cloned().unwrap_or_default(),
            at_exec
        );
        assert_eq!(exec.accounts, vec!["example_s1".to_string()]);
        loaded.push(at_exec);
    }

    // The first is the algo accounts' alone: nothing shared, as before.
    assert!(loaded[0].accounts.is_empty() && loaded[0].clients.is_empty());
    // The second declares the master shared, with the client named for it.
    let shared = &loaded[1];
    assert!(shared.is_shared("example") && !shared.is_shared("example_s1"));
    let rules = shared
        .rules("mcp", "example")
        .expect("named for the master");
    assert_eq!(rules.limits.order_usd.unwrap().to_string(), "100");
    assert_eq!(rules.orders_per_minute, 10);

    // Derive's (add-derive-algo-execution): loads at galata-exec as written,
    // with the ledger declaring the wallet it names.
    let document = format!(
        r#"{committed}
[ledger]
root = "var/ledger"
snapshot_secs = 300
discover_secs = 600
ledger_share = 0.25
fingerprint_key_var = "FP"

[ledger.account.purse]
venue = "derive-xyz"
address_var = "WALLET"
session_key_var = "LEDGER_KEY"

{derive}"#
    );
    let config = Config::load_from_str(&document, Origin::File("test".into()), &Any)
        .unwrap_or_else(|e| panic!("Derive's documented snippet does not load: {e}\n{derive}"));
    let exec = ExecVenue::from_config(&config, "derive-xyz")
        .unwrap_or_else(|e| panic!("galata-exec refuses Derive's documented snippet: {e}"));
    assert_eq!(exec.universe_of("purse_s4"), Some("PRIME"));
    assert_ne!(exec.agent_key_var, exec.guard_key_var);
}

#[test]
fn the_committed_examples_exec_block_loads_at_both_services() {
    let committed = include_str!("../../../config/datawatch.toml");
    let start = committed
        .find("#   [exec.hyperliquid]")
        .expect("the committed file documents [exec.hyperliquid]");
    let block: String = committed[start..]
        .lines()
        .take_while(|line| line.starts_with('#'))
        .map(|line| line.strip_prefix("#   ").unwrap_or("").to_string() + "\n")
        .collect();
    for key in [
        "accounts = [",
        "shared = [",
        "[exec.hyperliquid.clients.mcp]",
    ] {
        assert!(block.contains(key), "the example states no `{key}`");
    }
    // No limit value is committed: each is the placeholder.
    for limit in ["order_usd", "instrument_usd"] {
        assert!(
            block.contains(&format!("{limit} = \"<USD>\"\n")),
            "the example states {limit} as a figure, or not at all"
        );
    }
    let overlay = block.replace("\"<USD>\"", "\"100\"");
    let doc = format!(
        r#"{committed}
[ledger]
root = "var/ledger"
snapshot_secs = 300
discover_secs = 600
ledger_share = 0.25
fingerprint_key_var = "FP"

[ledger.account.example]
venue = "hyperliquid"
address_var = "ADDR_MAIN"
dexes = [""]

{overlay}"#
    );
    let config =
        Config::load_from_str(&doc, Origin::File("test".into()), &Any).expect("the example loads");
    let exec = ExecVenue::from_config(&config, "hyperliquid").expect("galata-exec takes it");
    assert_eq!(exec.accounts, vec!["example_s1"]);
    assert_eq!(exec.shared, vec!["example"]);
    let shared = exec.shared("hyperliquid").unwrap();
    assert_eq!(
        exec_shared_of(config.exec.as_ref()).unwrap()["hyperliquid"],
        shared
    );
    assert!(shared.rules("mcp", "example").is_some());
}
