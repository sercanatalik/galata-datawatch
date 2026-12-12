//! **The desk's watcher and voice requests, forwarded** (`tailnet-admission`,
//! design D9).
//!
//! The desk holds no token, so it cannot ask the watcher or the voice service
//! itself: each takes one bearer token. Two prefixes on the listener admitted
//! by tailnet login pass its requests on, with a token galata-markets reads
//! for each, and hand the answer back as it came:
//!
//! ```text
//! /v1/watcher/<path>   ->   [markets.forward] watcher, <path>
//! /v1/voice/<path>     ->   [markets.forward] voice,   <path>
//! ```
//!
//! **For `desk` alone, to those two addresses alone.** The token port serves
//! neither prefix: a client with a token there is not the owner's device, and
//! the upstream's token is the owner's reach into it.
//!
//! **What crosses is listed, not everything.** Of a request: its method, path,
//! query, body, and the headers that say what the body is and which version a
//! write is against. Of an answer: its status, body, and the headers that say
//! what the body is and which version it is. So no login, no forwarding
//! address and no cookie reaches an upstream, and nothing an upstream sets
//! beyond those reaches the desk.
//!
//! **An upstream that is away is never galata-markets being away.** The
//! client is its own, a connection is given three seconds and an answer's
//! first byte eight, and nothing is tried twice. One that refuses the token
//! is said to have refused *galata-markets'* token: the desk presented none,
//! so a bare 401 would tell it to sign in again, which would change nothing.

use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::extract::{Path, Request, State};
use axum::http::{HeaderMap, HeaderName, Method, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json, Router};
use galata_datawatch::config::{Secret, SecretSource};
use hyper_util::client::legacy::Client as HttpClient;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;

use crate::access::{Client, DESK};

/// The variable holding the token galata-markets presents to the watcher.
pub const WATCHER_TOKEN: &str = "GALATA_MARKETS_UPSTREAM_WATCHER";
/// The variable holding the token galata-markets presents to the voice
/// service.
pub const VOICE_TOKEN: &str = "GALATA_MARKETS_UPSTREAM_VOICE";

/// A connection to an upstream is given this long.
const CONNECT: Duration = Duration::from_secs(3);
/// An upstream's answer is given this long to begin. The desk gives a request
/// ten seconds in all.
const ANSWER: Duration = Duration::from_secs(8);
/// The largest body forwarded: the watcher takes a configuration of at most
/// 1 MiB, and nothing either service takes is larger.
const LARGEST_BODY: usize = 2 << 20;

/// What of a request is passed on, beside its method, path, query and body.
const REQUEST_HEADERS: [HeaderName; 4] = [
    header::ACCEPT,
    header::CONTENT_TYPE,
    header::IF_MATCH,
    header::IF_NONE_MATCH,
];
/// What of an answer is handed back, beside its status and body.
const ANSWER_HEADERS: [HeaderName; 3] = [header::CONTENT_TYPE, header::ETAG, header::CACHE_CONTROL];

/// One service requests are forwarded to.
struct Upstream {
    /// `host:port`, as `[markets.forward]` states it after `http://`.
    authority: String,
    token: Secret,
}

/// Where the desk's watcher and voice requests go, and with what.
pub struct Forwarding {
    watcher: Option<Upstream>,
    voice: Option<Upstream>,
    client: HttpClient<HttpConnector, Body>,
}

impl std::fmt::Debug for Forwarding {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Forwarding")
            .field("watcher", &self.watcher.is_some())
            .field("voice", &self.voice.is_some())
            .finish()
    }
}

/// `http://host:port` and nothing more, as an authority.
fn authority_of(key: &str, stated: &toml::Value) -> Result<String, String> {
    let shape = format!(
        "[markets.forward] {key}: http://<host>:<port>, with no path; both services answer plain HTTP on the tailnet"
    );
    let text = stated.as_str().ok_or_else(|| shape.clone())?.trim();
    let authority = text.strip_prefix("http://").ok_or_else(|| shape.clone())?;
    let authority = authority.strip_suffix('/').unwrap_or(authority);
    let named = authority.split_once(':').is_some_and(|(host, port)| {
        !host.is_empty()
            && host
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-'))
            && port.parse::<u16>().is_ok_and(|p| p != 0)
    });
    if !named {
        return Err(shape);
    }
    Ok(authority.to_ascii_lowercase())
}

impl Forwarding {
    /// `[markets.forward]` and the two tokens.
    ///
    /// An address with no token, and a token with no address, forward nothing
    /// for that service: the start goes on, and [`Forwarding::said`] names
    /// which. An address that is not one refuses the start.
    pub fn from_config(
        markets: Option<&toml::Table>,
        secrets: &dyn SecretSource,
    ) -> Result<Forwarding, String> {
        let table = match markets.and_then(|m| m.get("forward")) {
            None => None,
            Some(table) => Some(table.as_table().ok_or("[markets.forward] is not a table")?),
        };
        if let Some(table) = table {
            for key in table.keys() {
                if !["watcher", "voice"].contains(&key.as_str()) {
                    return Err(format!("[markets.forward] {key}: not a setting of it"));
                }
            }
        }
        let upstream = |key: &str, variable: &str| -> Result<Option<Upstream>, String> {
            let Some(stated) = table.and_then(|t| t.get(key)) else {
                return Ok(None);
            };
            let authority = authority_of(key, stated)?;
            Ok(secrets
                .secret(variable)
                .ok()
                .filter(|token| !token.expose().trim().is_empty())
                .map(|token| Upstream { authority, token }))
        };
        let mut connector = HttpConnector::new();
        connector.set_connect_timeout(Some(CONNECT));
        connector.set_nodelay(true);
        Ok(Forwarding {
            watcher: upstream("watcher", WATCHER_TOKEN)?,
            voice: upstream("voice", VOICE_TOKEN)?,
            client: HttpClient::builder(TokioExecutor::new()).build(connector),
        })
    }

    /// Which of the two are forwarded to, for the start's log line.
    pub fn said(&self) -> (bool, bool) {
        (self.watcher.is_some(), self.voice.is_some())
    }
}

/// Which service a prefix forwards to, and what it is called in an answer.
#[derive(Clone, Copy)]
enum To {
    Watcher,
    Voice,
}

impl To {
    fn called(self) -> &'static str {
        match self {
            To::Watcher => "the watcher",
            To::Voice => "the voice service",
        }
    }
}

fn said(status: StatusCode, what: String) -> Response {
    (status, Json(serde_json::json!({ "error": what }))).into_response()
}

async fn forward(
    forwarding: Arc<Forwarding>,
    to: To,
    who: Client,
    path: String,
    request: Request,
) -> Response {
    if who.name() != DESK {
        return said(
            StatusCode::FORBIDDEN,
            "this client is not forwarded to the watcher or the voice service".into(),
        );
    }
    let called = to.called();
    let upstream = match to {
        To::Watcher => forwarding.watcher.as_ref(),
        To::Voice => forwarding.voice.as_ref(),
    };
    let Some(upstream) = upstream else {
        return said(
            StatusCode::SERVICE_UNAVAILABLE,
            format!("{called} is not configured in this environment"),
        );
    };
    if ![Method::GET, Method::PUT, Method::POST].contains(request.method()) {
        return said(
            StatusCode::METHOD_NOT_ALLOWED,
            format!("{called} is asked with GET, PUT or POST"),
        );
    }
    let query = request
        .uri()
        .query()
        .map(|q| format!("?{q}"))
        .unwrap_or_default();
    let Ok(uri) = format!("http://{}/{path}{query}", upstream.authority).parse::<Uri>() else {
        return said(StatusCode::BAD_REQUEST, "that path is not one".into());
    };
    let (parts, body) = request.into_parts();
    let Ok(body) = axum::body::to_bytes(body, LARGEST_BODY).await else {
        return said(
            StatusCode::PAYLOAD_TOO_LARGE,
            format!("a body forwarded to {called} is at most {LARGEST_BODY} bytes"),
        );
    };
    let mut asked = axum::http::Request::builder().method(parts.method).uri(uri);
    for name in REQUEST_HEADERS {
        if let Some(value) = parts.headers.get(&name) {
            asked = asked.header(name, value);
        }
    }
    let asked = asked
        .header(
            header::AUTHORIZATION,
            format!("Bearer {}", upstream.token.expose().trim()),
        )
        .body(Body::from(body));
    let Ok(asked) = asked else {
        return said(StatusCode::BAD_REQUEST, "that request is not one".into());
    };
    let away = || {
        said(
            StatusCode::BAD_GATEWAY,
            format!("{called} is not answering"),
        )
    };
    let answer = match tokio::time::timeout(ANSWER, forwarding.client.request(asked)).await {
        Ok(Ok(answer)) => answer,
        Ok(Err(_)) | Err(_) => return away(),
    };
    if matches!(
        answer.status(),
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN
    ) {
        tracing::warn!(
            upstream = called,
            "an upstream refused galata-markets' token"
        );
        return said(
            StatusCode::BAD_GATEWAY,
            format!("{called} refused galata-markets' token"),
        );
    }
    let (parts, body) = answer.into_parts();
    let mut headers = HeaderMap::new();
    for name in ANSWER_HEADERS {
        if let Some(value) = parts.headers.get(&name) {
            headers.insert(name, value.clone());
        }
    }
    (parts.status, headers, Body::new(body)).into_response()
}

async fn watcher_route(
    State(forwarding): State<Arc<Forwarding>>,
    Extension(who): Extension<Client>,
    Path(path): Path<String>,
    request: Request,
) -> Response {
    forward(forwarding, To::Watcher, who, path, request).await
}

async fn voice_route(
    State(forwarding): State<Arc<Forwarding>>,
    Extension(who): Extension<Client>,
    Path(path): Path<String>,
    request: Request,
) -> Response {
    forward(forwarding, To::Voice, who, path, request).await
}

/// The two prefixes, for the admitted listener alone.
pub fn routes(forwarding: Arc<Forwarding>) -> Router {
    Router::new()
        .route("/v1/watcher/{*path}", axum::routing::any(watcher_route))
        .route("/v1/voice/{*path}", axum::routing::any(voice_route))
        .with_state(forwarding)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use galata_datawatch::config::ConfigError;
    use std::collections::BTreeMap;

    pub(crate) struct Held(pub BTreeMap<String, String>);

    impl SecretSource for Held {
        fn secret(&self, name: &str) -> Result<Secret, ConfigError> {
            self.0
                .get(name)
                .map(|v| Secret::new(v.clone()))
                .ok_or_else(|| ConfigError::SecretAbsent {
                    name: name.to_string(),
                })
        }
    }

    pub(crate) fn held(pairs: &[(&str, &str)]) -> Held {
        Held(
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        )
    }

    fn table(text: &str) -> toml::Table {
        toml::from_str(text).unwrap()
    }

    #[test]
    fn with_no_table_nothing_is_forwarded_and_the_start_goes_on() {
        let none = Forwarding::from_config(None, &held(&[])).unwrap();
        assert_eq!(none.said(), (false, false));
        let bare =
            Forwarding::from_config(Some(&table("algo_orders_per_minute = 5\n")), &held(&[]))
                .unwrap();
        assert_eq!(bare.said(), (false, false));
    }

    #[test]
    fn a_service_is_forwarded_to_only_with_both_its_address_and_its_token() {
        let both = table(
            "[forward]\nwatcher = \"http://host.example.ts.net:8790\"\nvoice = \"http://host.example.ts.net:8795/\"\n",
        );
        // An address and no token: the start goes on, and says which.
        let one = Forwarding::from_config(Some(&both), &held(&[(WATCHER_TOKEN, "w")])).unwrap();
        assert_eq!(one.said(), (true, false));
        // A token that is blank is no token.
        let blank = Forwarding::from_config(
            Some(&both),
            &held(&[(WATCHER_TOKEN, "w"), (VOICE_TOKEN, "  ")]),
        )
        .unwrap();
        assert_eq!(blank.said(), (true, false));
        // A token and no address forwards nothing.
        let unaddressed = Forwarding::from_config(
            Some(&table("[forward]\nvoice = \"http://127.0.0.1:8795\"\n")),
            &held(&[(WATCHER_TOKEN, "w"), (VOICE_TOKEN, "v")]),
        )
        .unwrap();
        assert_eq!(unaddressed.said(), (false, true));
        assert_eq!(
            unaddressed.voice.as_ref().unwrap().authority,
            "127.0.0.1:8795"
        );
    }

    #[test]
    fn an_address_that_is_not_one_refuses_the_start_by_name() {
        for bad in [
            "watcher = \"https://host.example.ts.net:8790\"",
            "watcher = \"http://host.example.ts.net\"",
            "watcher = \"http://host.example.ts.net:8790/api\"",
            "watcher = \"http://user@host.example.ts.net:8790\"",
            "watcher = \"http://host.example.ts.net:0\"",
            "watcher = 8790",
            "voice = \"host.example.ts.net:8795\"",
        ] {
            let refusal = Forwarding::from_config(
                Some(&table(&format!("[forward]\n{bad}\n"))),
                &held(&[(WATCHER_TOKEN, "w"), (VOICE_TOKEN, "v")]),
            )
            .unwrap_err();
            assert!(refusal.contains("[markets.forward]"), "{bad}: {refusal}");
        }
        let unknown = Forwarding::from_config(
            Some(&table("[forward]\nrisk = \"http://127.0.0.1:1\"\n")),
            &held(&[]),
        )
        .unwrap_err();
        assert!(unknown.contains("risk"), "{unknown}");
    }

    #[test]
    fn no_token_is_shown_by_debug() {
        let forwarding = Forwarding::from_config(
            Some(&table("[forward]\nwatcher = \"http://127.0.0.1:8790\"\n")),
            &held(&[(WATCHER_TOKEN, "not-to-be-shown")]),
        )
        .unwrap();
        assert!(!format!("{forwarding:?}").contains("not-to-be-shown"));
    }
}
