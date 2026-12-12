//! **The venue, as galata-exec reaches it**: an info read and a signed
//! exchange request, over HTTP or, in tests, a stand-in
//! ([`crate::standin`]). Nonces are galata-exec's alone: it is the only
//! signer of its API wallet, so each is the current millisecond, one more
//! than the last whenever two would be equal (design D2).

use std::future::Future;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};

use crate::sign::{Action, Address, ApiKey, Network, sign};

/// Why a request got no answer to read.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("the venue did not answer {what}: {why}")]
pub struct VenueError {
    /// Which request, by its type: never its body.
    pub what: String,
    /// What happened, with no address in it.
    pub why: String,
}

/// What galata-exec asks of a venue.
pub trait Venue: Send + Sync {
    /// An info read.
    fn info(&self, body: Value) -> impl Future<Output = Result<Value, VenueError>> + Send;
    /// A signed exchange request, as the venue takes it.
    fn exchange(&self, body: Value) -> impl Future<Output = Result<Value, VenueError>> + Send;
    /// **Its caller now serves a loop** (`execution-gateway`, "Its share of
    /// the venue budget is declared"): from here a request that would wait
    /// long for the budget fails in place of waiting. Nothing, for a venue
    /// that is not metered.
    fn serving(&self) {}
    /// How many requests it has failed for the budget since it started.
    fn budget_refused(&self) -> u64 {
        0
    }
}

/// Hyperliquid over HTTPS.
#[derive(Debug, Clone)]
pub struct Http {
    client: reqwest::Client,
    root: String,
}

impl Http {
    /// The network's API root.
    pub fn new(network: Network) -> Http {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let root = match network {
            Network::Mainnet => "https://api.hyperliquid.xyz",
            Network::Testnet => "https://api.hyperliquid-testnet.xyz",
        };
        Http {
            client: reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(10))
                .build()
                .expect("an HTTP client builds"),
            root: root.into(),
        }
    }

    async fn post(&self, path: &str, body: Value, what: String) -> Result<Value, VenueError> {
        let failed = |why: String| VenueError {
            what: what.clone(),
            why,
        };
        let answer = self
            .client
            .post(format!("{}/{path}", self.root))
            .json(&body)
            .send()
            .await
            // The error's text can carry the URL and nothing of the body.
            .map_err(|e| failed(e.without_url().to_string()))?;
        let status = answer.status();
        let text = answer
            .text()
            .await
            .map_err(|e| failed(e.without_url().to_string()))?;
        match serde_json::from_str(&text) {
            Ok(value) => Ok(value),
            Err(_) if !status.is_success() => Err(failed(format!("{status}"))),
            Err(_) => Ok(Value::String(text)),
        }
    }
}

fn what_of(body: &Value, field: &str) -> String {
    body[field]["type"]
        .as_str()
        .or_else(|| body["type"].as_str())
        .unwrap_or("a request")
        .to_string()
}

impl Venue for Http {
    async fn info(&self, body: Value) -> Result<Value, VenueError> {
        let what = what_of(&body, "");
        self.post("info", body, what).await
    }

    async fn exchange(&self, body: Value) -> Result<Value, VenueError> {
        let what = what_of(&body, "action");
        self.post("exchange", body, what).await
    }
}

/// **galata-exec's signer**: its key, its network, and its nonces.
pub struct Signer {
    key: ApiKey,
    network: Network,
    last: Mutex<u64>,
}

impl Signer {
    /// Sign with `key` on `network`.
    pub fn new(key: ApiKey, network: Network) -> Signer {
        Signer {
            key,
            network,
            last: Mutex::new(0),
        }
    }

    /// The API wallet's address.
    pub fn address(&self) -> Address {
        self.key.address()
    }

    /// The next nonce: now in milliseconds, above every earlier one.
    pub fn nonce(&self, now_ms: u64) -> u64 {
        let mut last = self.last.lock().unwrap_or_else(|p| p.into_inner());
        let next = now_ms.max(*last + 1);
        *last = next;
        next
    }

    /// **The request for `action` on the sub-account `vault`**, signed now.
    /// Every sub-account's request names it, an algo account's and a shared
    /// sub-account's alike (`execution-gateway`).
    pub fn request(&self, action: &Action, vault: Address) -> Value {
        let nonce = self.nonce(now_ms());
        let signature = sign(&self.key, action, nonce, Some(vault), self.network);
        json!({
            "action": action,
            "nonce": nonce,
            "signature": signature,
            "vaultAddress": vault.text(),
        })
    }

    /// **The request for `action` on the master itself**, signed now with no
    /// vault: the API wallet acts for the account that approved it. Built
    /// only where the configuration declares the master a shared account
    /// ([`Signing`]); the venue is sent a null `vaultAddress`, the form
    /// galata-desk's orders on the master are sent in.
    pub fn request_master(&self, action: &Action) -> Value {
        let nonce = self.nonce(now_ms());
        let signature = sign(&self.key, action, nonce, None, self.network);
        json!({
            "action": action,
            "nonce": nonce,
            "signature": signature,
            "vaultAddress": Value::Null,
        })
    }

    /// The request for `action` on an account signed for as `how`.
    pub fn request_as(&self, action: &Action, how: Signing) -> Value {
        match how {
            Signing::Vault(sub) => self.request(action, sub),
            Signing::Master => self.request_master(action),
        }
    }
}

/// **How an account's requests are signed.**
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Signing {
    /// A sub-account: named as the request's `vaultAddress`.
    Vault(Address),
    /// The master itself, declared shared: no `vaultAddress`.
    Master,
}

/// **How `alias` is signed for**: as the master only where `master` names it,
/// which a start sets only for a master declared shared; as the sub-account
/// at `address` otherwise. So a master that is not declared shared has no
/// way to be signed for: it resolves to no address at all.
pub fn signing_of(alias: &str, address: Address, master: Option<&str>) -> Signing {
    if master == Some(alias) {
        Signing::Master
    } else {
        Signing::Vault(address)
    }
}

/// Now, in milliseconds since the epoch.
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sign::CancelOne;

    #[test]
    fn nonces_only_rise_even_when_the_clock_does_not() {
        let signer = Signer::new(ApiKey::parse(&"ab".repeat(32)).unwrap(), Network::Mainnet);
        assert_eq!(signer.nonce(1_000), 1_000);
        assert_eq!(signer.nonce(1_000), 1_001, "the same millisecond");
        assert_eq!(signer.nonce(900), 1_002, "a clock stepped back");
        assert_eq!(signer.nonce(5_000), 5_000);
    }

    #[test]
    fn a_request_names_its_vault_and_holds_no_key() {
        let signer = Signer::new(ApiKey::parse(&"ab".repeat(32)).unwrap(), Network::Mainnet);
        let vault = Address([0x11; 20]);
        let action = Action::Cancel {
            cancels: vec![CancelOne { a: 0, o: 1 }],
        };
        let request = signer.request(&action, vault);
        assert_eq!(request["vaultAddress"], vault.text());
        assert_eq!(request["action"]["type"], "cancel");
        assert!(!request.to_string().contains(&"ab".repeat(32)));
    }

    fn cancel() -> Action {
        Action::Cancel {
            cancels: vec![CancelOne { a: 0, o: 1 }],
        }
    }

    /// The address a signature recovers to is the venue's test of it; here,
    /// that the digest signed is the one with, or without, the vault.
    fn signed_over(request: &Value, vault: Option<Address>) -> bool {
        let signer = Signer::new(ApiKey::parse(&"ab".repeat(32)).unwrap(), Network::Mainnet);
        let nonce = request["nonce"].as_u64().unwrap();
        let again = sign(&signer.key, &cancel(), nonce, vault, Network::Mainnet);
        serde_json::to_value(again).unwrap() == request["signature"]
    }

    #[test]
    fn a_shared_masters_request_carries_no_vault_and_is_signed_with_none() {
        let signer = Signer::new(ApiKey::parse(&"ab".repeat(32)).unwrap(), Network::Mainnet);
        let request = signer.request_master(&cancel());
        assert!(request["vaultAddress"].is_null(), "{request}");
        assert_eq!(request["action"]["type"], "cancel");
        assert!(signed_over(&request, None), "signed with no vault");
        assert!(
            !signed_over(&request, Some(Address([0x11; 20]))),
            "not the signature of a sub-account's request"
        );
        assert!(!request.to_string().contains(&"ab".repeat(32)));
    }

    #[test]
    fn an_algo_accounts_request_is_unchanged() {
        let signer = Signer::new(ApiKey::parse(&"ab".repeat(32)).unwrap(), Network::Mainnet);
        let vault = Address([0x11; 20]);
        let request = signer.request_as(&cancel(), Signing::Vault(vault));
        assert_eq!(request["vaultAddress"], vault.text());
        assert!(signed_over(&request, Some(vault)), "signed for its vault");
        assert!(!signed_over(&request, None));
        // The same four keys as before, and no other.
        let keys: Vec<&String> = request.as_object().unwrap().keys().collect();
        assert_eq!(keys, ["action", "nonce", "signature", "vaultAddress"]);
    }

    #[test]
    fn only_a_master_declared_shared_is_signed_for_with_no_vault() {
        let address = Address([0x11; 20]);
        // Declared shared: the start names it as the master to sign for.
        assert_eq!(signing_of("acct", address, Some("acct")), Signing::Master);
        // Its sub-accounts, shared or not, are always named.
        assert_eq!(
            signing_of("acct_s1", address, Some("acct")),
            Signing::Vault(address)
        );
        // Not declared shared: no alias is ever signed for as the master.
        assert_eq!(signing_of("acct", address, None), Signing::Vault(address));
        assert_eq!(
            signing_of("acct_s1", address, None),
            Signing::Vault(address)
        );
    }
}
