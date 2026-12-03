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
    /// There is no request without a sub-account: galata-exec never acts
    /// on the master (`execution-gateway`).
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
}
