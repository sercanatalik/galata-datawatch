//! **Who may ask without a token** (`tailnet-admission`).
//!
//! galata-markets serves a second listener beside its token port. Tailscale
//! Serve fronts it at the host's tailnet name over HTTPS, and states for each
//! request the login of the device that made it. A request whose stated login
//! the configuration lists is served as the client `desk`
//! ([`crate::access::DESK`]); every other request is refused.
//!
//! ```text
//!   device on the tailnet --HTTPS--> Tailscale Serve --loopback--> this listener
//!                                     (states the login)            (admits or refuses)
//! ```
//!
//! **Nothing the caller sends is its identity.** Serve writes the identity
//! headers itself, over anything the caller put there. So what this listener
//! must be sure of is that a request came through Serve, which is why the
//! container publishes it on the host's loopback alone, where only Serve and
//! processes run under the host's own account can reach it. A process run
//! under that account can write the headers itself and is treated as the
//! owner: that account already reads the vault. A container on the host
//! cannot reach the listener, and a check at each deploy holds that.
//!
//! **A request is judged in a fixed order**, each step refusing before the
//! next is read:
//!
//! 1. it bears the headers Serve adds, or it did not come through Serve;
//! 2. the address it names is this listener's, and so is its origin if it
//!    states one, or it was meant for something else (a page of another
//!    origin, a name pointed here);
//! 3. it presents no token: a token is a way in on the token port alone;
//! 4. it states a login: a tagged device has none;
//! 5. the login is listed.
//!
//! `/health` alone is open, and states the environment so that a desk can
//! list environments before it is admitted ([`Environment`]).

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::sync::Arc;

use axum::extract::{Request, State};
use axum::http::{HeaderMap, Method, StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};

use crate::access::{Client, DESK};

/// The headers Tailscale Serve adds to what it forwards. A request bearing
/// none of them was made straight to the listener.
const SERVE_HEADERS: [&str; 3] = ["x-forwarded-for", "x-forwarded-host", "x-forwarded-proto"];

/// The header Serve states a device's login in. Absent for a tagged device.
const LOGIN_HEADER: &str = "tailscale-user-login";

tokio::task_local! {
    /// **The admitted login a request was served for**, for as long as it
    /// is served (`algo-registry`, "A change made by an admitted login names
    /// the login"): what a change the request makes records beside `desk`.
    /// On the token port it is set only for `telegram`, from the login its
    /// request states it acts for (`telegram-client`).
    pub static LOGIN: String;
}

/// The admitted login the current request was served for, where it came
/// through the admitted listener.
pub fn current_login() -> Option<String> {
    LOGIN.try_with(Clone::clone).ok()
}

/// The longest login that is compared or recorded: an address of a person.
const MAX_LOGIN: usize = 254;

/// **The admitted listener's settings**, from `[markets.admitted]`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Admitted {
    /// Where it listens inside the container; the launcher publishes it on
    /// the host's loopback.
    pub listen: SocketAddr,
    /// The address Serve is asked under: the host's tailnet name and the
    /// HTTPS port, lower-cased. A request naming another is refused.
    pub address: String,
    /// The logins served as `desk`, lower-cased. Empty: everyone is refused.
    pub logins: BTreeSet<String>,
}

impl Admitted {
    /// From `[markets]`, as the configuration holds it. `None` where no
    /// `[markets.admitted]` is declared: no second listener is served.
    pub fn from_config(markets: Option<&toml::Table>) -> Result<Option<Admitted>, String> {
        let Some(table) = markets.and_then(|m| m.get("admitted")) else {
            return Ok(None);
        };
        let table = table
            .as_table()
            .ok_or("[markets.admitted] is not a table")?;
        for key in table.keys() {
            if !["listen", "address", "logins"].contains(&key.as_str()) {
                return Err(format!("[markets.admitted] {key}: not a setting of it"));
            }
        }
        let text = |key: &str| {
            table
                .get(key)
                .ok_or(format!("[markets.admitted] {key} is not set"))?
                .as_str()
                .ok_or(format!("[markets.admitted] {key} is not text"))
        };
        let listen: SocketAddr = text("listen")?
            .parse()
            .map_err(|e| format!("[markets.admitted] listen: {e}"))?;
        let address = text("address")?.trim().to_ascii_lowercase();
        let named = !address.is_empty()
            && address
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | ':'));
        if !named {
            return Err(
                "[markets.admitted] address: a host name, and a port where Serve is asked on one, with no scheme or path".into(),
            );
        }
        let mut logins = BTreeSet::new();
        match table.get("logins") {
            None => {}
            Some(toml::Value::Array(listed)) => {
                for login in listed {
                    let login = login
                        .as_str()
                        .ok_or("[markets.admitted] logins: each is text")?
                        .trim()
                        .to_ascii_lowercase();
                    if !is_login(&login) {
                        return Err(
                            "[markets.admitted] logins: each is a login as Tailscale states it, such as a mail address".into(),
                        );
                    }
                    logins.insert(login);
                }
            }
            Some(_) => return Err("[markets.admitted] logins is not a list".into()),
        }
        Ok(Some(Admitted {
            listen,
            address,
            logins,
        }))
    }
}

/// Whether text is spelled as a login is: printable, no space, of a length a
/// login has. What is compared with the list, and all that is ever recorded.
pub(crate) fn is_login(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= MAX_LOGIN
        && text
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '@' | '.' | '-' | '_' | '+'))
}

/// **What the open health check states** (`tailnet-admission`): which
/// environment this is and whether it trades real accounts, and nothing else.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Environment {
    /// `[markets.environment] name`; `None` where the configuration names none.
    pub name: Option<String>,
    /// Whether any execution account is declared on a venue's main network.
    /// Computed, never set: an environment is what it does.
    pub trades_real_accounts: bool,
}

/// The network a venue's execution accounts are on where `[exec.<venue>]`
/// states none, as galata-exec reads it.
const DEFAULT_NETWORK: &str = "mainnet";

impl Environment {
    /// From `[markets]` and `[exec]`, as the configuration holds them.
    pub fn from_config(
        markets: Option<&toml::Table>,
        exec: Option<&toml::Table>,
    ) -> Result<Environment, String> {
        let name = match markets.and_then(|m| m.get("environment")) {
            None => None,
            Some(table) => {
                let table = table
                    .as_table()
                    .ok_or("[markets.environment] is not a table")?;
                for key in table.keys() {
                    if key != "name" {
                        return Err(format!(
                            "[markets.environment] {key}: not a setting of it; whether an environment trades real accounts is read from [exec]"
                        ));
                    }
                }
                match table.get("name") {
                    None => None,
                    Some(name) => {
                        let name = name
                            .as_str()
                            .ok_or("[markets.environment] name is not text")?
                            .trim();
                        let plain = !name.is_empty()
                            && name.len() <= 32
                            && name
                                .chars()
                                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'));
                        if !plain {
                            return Err(
                                "[markets.environment] name: up to 32 letters, digits, - and _"
                                    .into(),
                            );
                        }
                        Some(name.to_string())
                    }
                }
            }
        };
        let mut trades_real_accounts = false;
        for (_, venue) in exec.into_iter().flatten() {
            let Some(venue) = venue.as_table() else {
                continue;
            };
            let network = venue
                .get("network")
                .and_then(toml::Value::as_str)
                .unwrap_or(DEFAULT_NETWORK);
            let declares = ["accounts", "shared"].iter().any(|list| {
                venue
                    .get(*list)
                    .and_then(toml::Value::as_array)
                    .is_some_and(|aliases| !aliases.is_empty())
            });
            // Anything that is not plainly a test network is real: a network
            // this does not know is not assumed to be harmless.
            if declares && !network.eq_ignore_ascii_case("testnet") {
                trades_real_accounts = true;
            }
        }
        Ok(Environment {
            name,
            trades_real_accounts,
        })
    }

    /// The health check's answer: three fields and no more.
    pub fn stated(&self) -> serde_json::Value {
        serde_json::json!({
            "service": "galata-markets",
            "environment": self.name,
            "trades_real_accounts": self.trades_real_accounts,
        })
    }
}

/// Why a request was refused. What the answer says, and what is recorded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refusal {
    /// It bore none of Serve's headers.
    NotThroughServe,
    /// It named an address this listener is not asked under.
    Misdirected,
    /// It stated an origin that is not this listener's.
    ForeignOrigin,
    /// It presented a token.
    Token,
    /// It stated no login: a tagged device.
    NoLogin,
    /// Its login is not listed.
    NotAdmitted,
}

impl Refusal {
    fn status(self) -> StatusCode {
        match self {
            Refusal::Misdirected => StatusCode::MISDIRECTED_REQUEST,
            _ => StatusCode::FORBIDDEN,
        }
    }

    /// What the caller is told. It names no login that is admitted.
    pub fn reason(self) -> &'static str {
        match self {
            Refusal::NotThroughServe => {
                "this listener answers only through Tailscale Serve, at the host's tailnet name"
            }
            Refusal::Misdirected => "this request names an address galata-markets does not answer",
            Refusal::ForeignOrigin => "a page of another origin may not call galata-markets",
            Refusal::Token => {
                "a token is not taken here: a client with a token asks the token port"
            }
            Refusal::NoLogin => {
                "no login was stated for this request: a tagged device has none, and is not admitted"
            }
            Refusal::NotAdmitted => "this login is not admitted",
        }
    }

    fn word(self) -> &'static str {
        match self {
            Refusal::NotThroughServe => "not_through_serve",
            Refusal::Misdirected => "misdirected",
            Refusal::ForeignOrigin => "foreign_origin",
            Refusal::Token => "token",
            Refusal::NoLogin => "no_login",
            Refusal::NotAdmitted => "not_admitted",
        }
    }
}

fn text<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name)?.to_str().ok()
}

/// The login a request states, lower-cased, where it is spelled as one. A
/// value that is not is no login: it is neither compared nor recorded.
pub fn stated_login(headers: &HeaderMap) -> Option<String> {
    let login = text(headers, LOGIN_HEADER)?.trim().to_ascii_lowercase();
    is_login(&login).then_some(login)
}

/// The tailnet address Serve says a request came from. Serve appends it, so
/// only the last address of the header is its own; anything that is not the
/// text of an address is not recorded.
pub fn stated_address(headers: &HeaderMap) -> Option<String> {
    let last = text(headers, "x-forwarded-for")?.rsplit(',').next()?.trim();
    let plain = !last.is_empty()
        && last.len() <= 45
        && last
            .chars()
            .all(|c| c.is_ascii_hexdigit() || c == '.' || c == ':');
    plain.then(|| last.to_string())
}

/// **Whether a request is admitted**, in the order the module states. `Ok`
/// with the login it is admitted under.
pub fn admit(headers: &HeaderMap, admitted: &Admitted) -> Result<String, Refusal> {
    if !SERVE_HEADERS.iter().any(|name| headers.contains_key(*name)) {
        return Err(Refusal::NotThroughServe);
    }
    let host = text(headers, "host").unwrap_or("").to_ascii_lowercase();
    if host != admitted.address {
        return Err(Refusal::Misdirected);
    }
    if let Some(origin) = text(headers, "origin")
        && !origin.eq_ignore_ascii_case(&format!("https://{}", admitted.address))
    {
        return Err(Refusal::ForeignOrigin);
    }
    if headers.contains_key(header::AUTHORIZATION) {
        return Err(Refusal::Token);
    }
    let Some(login) = stated_login(headers) else {
        return Err(Refusal::NoLogin);
    };
    if !admitted.logins.contains(&login) {
        return Err(Refusal::NotAdmitted);
    }
    Ok(login)
}

/// Whether a request changes something: what is recorded when it is taken.
pub(crate) fn writes(method: &Method) -> bool {
    !matches!(*method, Method::GET | Method::HEAD | Method::OPTIONS)
}

/// The layer every route of the admitted listener but `/health` is behind:
/// an admitted login is served as `desk`, anything else refused.
///
/// **Each refusal, and each write an admitted login asks for, is recorded**
/// (before its grant is checked, so one the route then refuses is in the
/// record too): the login stated, the
/// address Serve stated, the method and the path. Never the query, a body or
/// a header: an order's size and price are in none of what is written.
pub async fn require_login(
    State(admitted): State<Arc<Admitted>>,
    mut request: Request,
    next: Next,
) -> Response {
    let from = stated_address(request.headers());
    let from = from.as_deref().unwrap_or("an address Serve did not state");
    match admit(request.headers(), &admitted) {
        Ok(login) => {
            if writes(request.method()) {
                tracing::info!(
                    login,
                    from,
                    method = %request.method(),
                    route = request.uri().path(),
                    "a write asked by an admitted login"
                );
            }
            request.extensions_mut().insert(Client::named(DESK));
            LOGIN.scope(login, next.run(request)).await
        }
        Err(refusal) => {
            let login = stated_login(request.headers());
            tracing::warn!(
                login = login.as_deref().unwrap_or("none stated"),
                from,
                method = %request.method(),
                route = request.uri().path(),
                refusal = refusal.word(),
                "a request to the admitted listener refused"
            );
            (
                refusal.status(),
                axum::Json(serde_json::json!({ "error": refusal.reason() })),
            )
                .into_response()
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use axum::http::HeaderValue;

    pub(crate) const ADDRESS: &str = "host.example.ts.net:8443";
    pub(crate) const OWNER: &str = "owner@example.com";

    pub(crate) fn stand_in() -> Admitted {
        Admitted {
            listen: "127.0.0.1:0".parse().unwrap(),
            address: ADDRESS.into(),
            logins: BTreeSet::from([OWNER.to_string()]),
        }
    }

    /// A request as Serve forwards one from a device signed in as `login`.
    pub(crate) fn through_serve(login: Option<&str>) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert("host", HeaderValue::from_static(ADDRESS));
        headers.insert("x-forwarded-for", HeaderValue::from_static("100.64.0.7"));
        headers.insert("x-forwarded-host", HeaderValue::from_static(ADDRESS));
        headers.insert("x-forwarded-proto", HeaderValue::from_static("https"));
        if let Some(login) = login {
            headers.insert(LOGIN_HEADER, HeaderValue::from_str(login).unwrap());
        }
        headers
    }

    fn table(text: &str) -> toml::Table {
        toml::from_str(text).unwrap()
    }

    #[tokio::test]
    async fn a_change_through_the_desk_names_its_login_and_one_by_operator_does_not() {
        use axum::body::Body;
        use axum::http::Request;
        use tower::ServiceExt;
        // The admitted listener holds the login for the request it serves.
        let app = axum::Router::new()
            .route(
                "/probe",
                axum::routing::post(|| async {
                    let desk = crate::algos::change_body(
                        "a1",
                        "enable",
                        None,
                        None,
                        DESK,
                        7,
                        &serde_json::json!({}),
                    );
                    let operator = crate::algos::change_body(
                        "a1",
                        "enable",
                        None,
                        None,
                        "operator",
                        7,
                        &serde_json::json!({}),
                    );
                    axum::Json(serde_json::json!([desk, operator]))
                }),
            )
            .layer(axum::middleware::from_fn_with_state(
                Arc::new(stand_in()),
                require_login,
            ));
        let mut request = Request::post("/probe").body(Body::empty()).unwrap();
        for (name, value) in through_serve(Some(OWNER)).iter() {
            request.headers_mut().insert(name, value.clone());
        }
        let response = app.oneshot(request).await.unwrap();
        let body = axum::body::to_bytes(response.into_body(), 1 << 16)
            .await
            .unwrap();
        let both: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(both[0]["by"], "desk");
        assert_eq!(both[0]["login"], OWNER);
        assert_eq!(both[1]["by"], "operator");
        assert!(both[1].get("login").is_none(), "{}", both[1]);
        // Outside a request through the listener, no login is known.
        assert_eq!(current_login(), None);
    }

    #[test]
    fn a_listed_login_is_admitted_whatever_its_case() {
        let admitted = stand_in();
        assert_eq!(
            admit(&through_serve(Some(OWNER)), &admitted),
            Ok(OWNER.to_string())
        );
        assert_eq!(
            admit(&through_serve(Some("Owner@Example.com")), &admitted),
            Ok(OWNER.to_string())
        );
    }

    #[test]
    fn a_tagged_device_states_no_login_and_is_refused() {
        assert_eq!(
            admit(&through_serve(None), &stand_in()),
            Err(Refusal::NoLogin)
        );
    }

    #[test]
    fn another_users_login_is_refused_and_told_no_admitted_login() {
        let refusal = admit(&through_serve(Some("other@example.com")), &stand_in()).unwrap_err();
        assert_eq!(refusal, Refusal::NotAdmitted);
        assert!(!refusal.reason().contains(OWNER));
        assert!(!refusal.reason().contains('@'));
    }

    #[test]
    fn a_request_made_straight_to_the_listener_is_refused_even_with_a_login() {
        // What a process on the host could send without Serve: the login
        // header alone is not Serve's.
        let mut headers = HeaderMap::new();
        headers.insert("host", HeaderValue::from_static(ADDRESS));
        headers.insert(LOGIN_HEADER, HeaderValue::from_static(OWNER));
        assert_eq!(admit(&headers, &stand_in()), Err(Refusal::NotThroughServe));
    }

    #[test]
    fn a_token_is_refused_whatever_login_it_arrives_with() {
        let mut headers = through_serve(Some(OWNER));
        headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer stand-in-token-for-mcp"),
        );
        assert_eq!(admit(&headers, &stand_in()), Err(Refusal::Token));
    }

    #[test]
    fn another_address_and_another_origin_are_refused() {
        let mut headers = through_serve(Some(OWNER));
        headers.insert("host", HeaderValue::from_static("elsewhere.example:8443"));
        assert_eq!(admit(&headers, &stand_in()), Err(Refusal::Misdirected));

        let mut headers = through_serve(Some(OWNER));
        headers.insert("origin", HeaderValue::from_static("https://a.page.example"));
        assert_eq!(admit(&headers, &stand_in()), Err(Refusal::ForeignOrigin));

        let mut headers = through_serve(Some(OWNER));
        headers.insert(
            "origin",
            HeaderValue::from_static("https://host.example.ts.net:8443"),
        );
        assert!(admit(&headers, &stand_in()).is_ok());
    }

    #[test]
    fn no_listed_login_refuses_everyone() {
        let mut admitted = stand_in();
        admitted.logins.clear();
        assert_eq!(
            admit(&through_serve(Some(OWNER)), &admitted),
            Err(Refusal::NotAdmitted)
        );
    }

    #[test]
    fn a_login_that_is_not_spelled_as_one_is_no_login() {
        for odd in ["", "a b@example.com", "x\u{7f}@example.com"] {
            let mut headers = through_serve(None);
            if let Ok(value) = HeaderValue::from_str(odd) {
                headers.insert(LOGIN_HEADER, value);
            }
            assert_eq!(
                admit(&headers, &stand_in()),
                Err(Refusal::NoLogin),
                "{odd:?}"
            );
            assert_eq!(stated_login(&headers), None, "{odd:?}");
        }
        let long = format!("{}@example.com", "a".repeat(MAX_LOGIN));
        assert_eq!(stated_login(&through_serve(Some(&long))), None);
    }

    #[test]
    fn only_the_last_forwarded_address_is_serves_and_only_an_address_is_kept() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "x-forwarded-for",
            HeaderValue::from_static("203.0.113.9, 100.64.0.7"),
        );
        assert_eq!(stated_address(&headers).as_deref(), Some("100.64.0.7"));
        headers.insert(
            "x-forwarded-for",
            HeaderValue::from_static("100.64.0.7, size=5 price=100000"),
        );
        assert_eq!(stated_address(&headers), None);
    }

    #[test]
    fn the_settings_are_read_and_a_wrong_one_is_refused_by_name() {
        assert_eq!(Admitted::from_config(None), Ok(None));
        assert_eq!(Admitted::from_config(Some(&table("x = 1"))), Ok(None));

        let read = Admitted::from_config(Some(&table(
            "[admitted]\nlisten = \"0.0.0.0:9000\"\naddress = \"Host.Example.ts.net:8443\"\nlogins = [\"Owner@Example.com\"]\n",
        )))
        .unwrap()
        .unwrap();
        assert_eq!(read.listen, "0.0.0.0:9000".parse().unwrap());
        assert_eq!(read.address, ADDRESS);
        assert_eq!(read.logins, BTreeSet::from([OWNER.to_string()]));

        // No list, or an empty one, parses: everyone is then refused.
        let none = Admitted::from_config(Some(&table(
            "[admitted]\nlisten = \"0.0.0.0:9000\"\naddress = \"host.example.ts.net\"\n",
        )))
        .unwrap()
        .unwrap();
        assert!(none.logins.is_empty());

        for (wrong, names) in [
            ("[admitted]\naddress = \"a.example\"\n", "listen"),
            ("[admitted]\nlisten = \"0.0.0.0:9000\"\n", "address"),
            (
                "[admitted]\nlisten = \"nowhere\"\naddress = \"a.example\"\n",
                "listen",
            ),
            (
                "[admitted]\nlisten = \"0.0.0.0:9000\"\naddress = \"https://a.example/\"\n",
                "address",
            ),
            (
                "[admitted]\nlisten = \"0.0.0.0:9000\"\naddress = \"a.example\"\nlogins = \"x@example.com\"\n",
                "logins",
            ),
            (
                "[admitted]\nlisten = \"0.0.0.0:9000\"\naddress = \"a.example\"\nlogins = [\"not a login\"]\n",
                "logins",
            ),
            (
                "[admitted]\nlisten = \"0.0.0.0:9000\"\naddress = \"a.example\"\ntoken = \"x\"\n",
                "token",
            ),
        ] {
            let refusal = Admitted::from_config(Some(&table(wrong))).unwrap_err();
            assert!(refusal.contains(names), "{wrong}: {refusal}");
        }
    }

    #[test]
    fn the_environment_is_named_by_configuration_and_unnamed_without() {
        assert_eq!(
            Environment::from_config(None, None).unwrap(),
            Environment {
                name: None,
                trades_real_accounts: false
            }
        );
        let named = Environment::from_config(
            Some(&table("[environment]\nname = \"development\"\n")),
            None,
        )
        .unwrap();
        assert_eq!(named.name.as_deref(), Some("development"));
        assert!(!named.trades_real_accounts);
        assert!(
            Environment::from_config(Some(&table("[environment]\nname = \"a name!\"\n")), None)
                .is_err()
        );
    }

    #[test]
    fn whether_it_trades_real_accounts_is_read_from_exec_and_cannot_be_set() {
        // Named development, and it declares a real execution account.
        let markets = table("[environment]\nname = \"development\"\n");
        for real in [
            "[hyperliquid]\nnetwork = \"mainnet\"\naccounts = [\"acct_s2\"]\n",
            "[hyperliquid]\nshared = [\"acct\"]\n",
            "[somewhere]\nnetwork = \"a-network-not-known\"\naccounts = [\"acct\"]\n",
        ] {
            let stated = Environment::from_config(Some(&markets), Some(&table(real))).unwrap();
            assert!(stated.trades_real_accounts, "{real}");
        }
        for not in [
            "[hyperliquid]\nnetwork = \"testnet\"\naccounts = [\"acct_s2\"]\n",
            "[hyperliquid]\nnetwork = \"mainnet\"\naccounts = []\n",
            "[hyperliquid]\nnetwork = \"mainnet\"\n",
        ] {
            let stated = Environment::from_config(Some(&markets), Some(&table(not))).unwrap();
            assert!(!stated.trades_real_accounts, "{not}");
        }
        // It is not a setting.
        let refusal = Environment::from_config(
            Some(&table(
                "[environment]\nname = \"development\"\ntrades_real_accounts = false\n",
            )),
            None,
        )
        .unwrap_err();
        assert!(refusal.contains("trades_real_accounts"), "{refusal}");
    }

    #[test]
    fn the_health_answer_holds_three_fields_and_no_more() {
        let stated = Environment {
            name: Some("production".into()),
            trades_real_accounts: true,
        }
        .stated();
        let fields: Vec<&String> = stated.as_object().unwrap().keys().collect();
        assert_eq!(fields, ["environment", "service", "trades_real_accounts"]);
        assert_eq!(stated["service"], "galata-markets");
        assert_eq!(stated["environment"], "production");
        assert_eq!(
            Environment::default().stated()["environment"],
            serde_json::Value::Null
        );
    }
}
