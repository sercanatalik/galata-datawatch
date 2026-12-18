//! **What an admitted login is granted** (`tailnet-admission`, "An admitted
//! login can read what it is granted").
//!
//! `GET /v1/grants`, on the admitted listener alone, answers the client the
//! request is served as with each grant it holds: its reads, its writes,
//! switching algos, halting and resuming an execution account, and the shared
//! accounts it may place real orders on. Every answer is read from the same
//! lists and configuration the routes check ([`crate::access`],
//! [`crate::algos::SWITCH_CLIENTS`], the halt check in `crate::exec`,
//! [`crate::Markets::client_rules`]), so it cannot state a grant a route
//! would refuse. It states no limit, token, host or address: the limits are
//! `/v1/exec/accounts`' to state, to a client granted real orders.

use axum::Extension;
use axum::extract::State;
use axum::response::{IntoResponse, Response};
use serde_json::{Value, json};

use crate::Shared;
use crate::access::{self, Client, granted};

/// The answer for `who`, from the lists the routes check.
pub fn of(markets: &Shared, who: &Client) -> Value {
    let real_orders: Vec<Value> = match access::order_client(who) {
        None => Vec::new(),
        Some((client, _)) => markets
            .exec_shared
            .iter()
            .flat_map(|(venue, shared)| {
                shared
                    .accounts
                    .iter()
                    .filter(|alias| shared.rules(client, alias).is_some())
                    .map(move |alias| json!({"venue": venue, "alias": alias}))
            })
            .collect(),
    };
    json!({
        "client": who.name(),
        "reads": {
            // Every client served reads the markets: prices, candles, tapes,
            // instruments, signals.
            "markets": true,
            "accounts": granted(&access::ACCOUNT_CLIENTS, who),
            "risk": granted(&access::RISK_CLIENTS, who),
            "paper": granted(&access::PAPER_READ_CLIENTS, who),
        },
        "writes": {
            "watchlist": granted(&access::WATCHLIST_CLIENTS, who),
            "strategies": granted(&access::STRATEGY_CLIENTS, who),
            "paper": granted(&access::PAPER_WRITE_CLIENTS, who),
            "conviction": granted(&crate::conviction::CONVICTION_CLIENTS, who),
        },
        "algos": {
            "switch": granted(&crate::algos::SWITCH_CLIENTS, who),
        },
        "execution": {
            "halt": crate::exec::may_halt(who, true),
            "resume": crate::exec::may_halt(who, false),
            // Any non-algo order of the shared accounts in `real_orders`,
            // by the venue's id (`add-telegram-app`, design D7).
            "owner_orders": granted(&galata_wire::exec::OWNER_CLIENTS, who)
                && !real_orders.is_empty(),
        },
        "real_orders": real_orders,
    })
}

/// `GET /v1/grants`.
pub async fn route(State(markets): State<Shared>, Extension(who): Extension<Client>) -> Response {
    axum::Json(of(&markets, &who)).into_response()
}

#[cfg(test)]
pub(crate) mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use super::*;

    /// `acct` named for `desk`, and the shared `acct_s3` named for nobody.
    /// Every figure is synthetic.
    pub(crate) fn markets_naming_desk(named: bool) -> Shared {
        use galata_wire::shared::{ClientTable, Written};
        let mut clients = BTreeMap::new();
        if named {
            clients.insert(
                "desk".to_string(),
                ClientTable {
                    accounts: vec!["acct".into()],
                    order_usd: Some("1000".into()),
                    instrument_usd: Some("5000".into()),
                    twap_usd: None,
                    price_band_pct: Written::Whole(5),
                    orders_per_minute: 30,
                },
            );
        }
        let shared = galata_wire::shared::Shared::resolve(
            "hyperliquid",
            &["acct_s2".to_string()],
            &["acct".to_string(), "acct_s3".to_string()],
            &clients,
        )
        .unwrap();
        let root = std::env::temp_dir();
        let mut markets = crate::Markets::over(root);
        markets.exec_shared = BTreeMap::from([("hyperliquid".to_string(), shared)]);
        Arc::new(markets)
    }

    #[test]
    fn the_desk_is_told_its_reads_algo_switching_halt_and_its_accounts() {
        let answer = of(&markets_naming_desk(true), &Client::named(access::DESK));
        assert_eq!(answer["client"], "desk");
        for read in ["markets", "accounts", "risk", "paper"] {
            assert_eq!(answer["reads"][read], true, "{read}");
        }
        assert_eq!(answer["algos"]["switch"], true);
        assert_eq!(answer["execution"]["halt"], true);
        assert_eq!(answer["execution"]["resume"], false);
        assert_eq!(
            answer["real_orders"],
            json!([{"venue": "hyperliquid", "alias": "acct"}])
        );
        // No limit, token, host or address.
        let text = answer.to_string();
        for absent in ["1000", "5000", "usd", "token", "http"] {
            assert!(!text.contains(absent), "{absent} in {text}");
        }
    }

    #[test]
    fn with_no_shared_account_named_it_lists_none_and_still_its_reads() {
        let answer = of(&markets_naming_desk(false), &Client::named(access::DESK));
        assert_eq!(answer["real_orders"], json!([]));
        assert_eq!(answer["reads"]["accounts"], true);
    }

    #[test]
    fn the_answer_is_each_list_the_routes_check() {
        // For every client, each grant the answer states is the one the
        // route's own check gives: a change to a list changes both.
        let markets = markets_naming_desk(true);
        for name in access::CLIENTS.iter().chain(access::LOGIN_CLIENTS.iter()) {
            let who = Client::named(name);
            let answer = of(&markets, &who);
            let pairs: [(&Value, bool); 9] = [
                (
                    &answer["reads"]["accounts"],
                    granted(&access::ACCOUNT_CLIENTS, &who),
                ),
                (
                    &answer["reads"]["risk"],
                    granted(&access::RISK_CLIENTS, &who),
                ),
                (
                    &answer["reads"]["paper"],
                    granted(&access::PAPER_READ_CLIENTS, &who),
                ),
                (
                    &answer["writes"]["watchlist"],
                    granted(&access::WATCHLIST_CLIENTS, &who),
                ),
                (
                    &answer["writes"]["strategies"],
                    granted(&access::STRATEGY_CLIENTS, &who),
                ),
                (
                    &answer["writes"]["paper"],
                    granted(&access::PAPER_WRITE_CLIENTS, &who),
                ),
                (
                    &answer["algos"]["switch"],
                    granted(&crate::algos::SWITCH_CLIENTS, &who),
                ),
                (
                    &answer["execution"]["halt"],
                    crate::exec::may_halt(&who, true),
                ),
                (
                    &answer["execution"]["resume"],
                    crate::exec::may_halt(&who, false),
                ),
            ];
            for (stated, checked) in pairs {
                assert_eq!(stated, &Value::Bool(checked), "{name}");
            }
            // Real orders only where the client is granted them and named.
            let listed = answer["real_orders"].as_array().unwrap();
            for account in listed {
                let (venue, alias) = (
                    account["venue"].as_str().unwrap(),
                    account["alias"].as_str().unwrap(),
                );
                let (client, _) = access::order_client(&who).expect("an order client");
                assert!(markets.client_rules(venue, alias, client).is_some());
            }
        }
    }
}
