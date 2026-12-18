//! **Who may ask** (`market-data-access`, design D9).
//!
//! Every client is named in [`CLIENTS`] and holds a token of its own, read
//! from the vault through the one door secrets are read by and delivered on
//! standard input, as a broker password is. A request carries it as
//! `Authorization: Bearer <token>`; a request without one, or with one not
//! issued, is refused alike, and the refusal names no client.
//!
//! **The token is the only identity** on the token port. A port published on
//! the Mac's tailnet address sees every caller as the container gateway, so
//! no address tells callers apart, and no header that states a login is read
//! here. `/health` alone is open, and says nothing but that the service
//! answers.
//!
//! The one other way in is the listener admitted by tailnet login
//! ([`crate::admit`]), which serves the client `desk` and takes no token.
//!
//! **One header is read beside the token**: [`ACTING_FOR`], from `telegram`
//! alone (`telegram-client`). The Telegram app's backend admits the owner
//! itself, by Telegram's signature and the login Tailscale states to it, and
//! names that login on each write. galata-markets takes `telegram`'s word
//! for it, as it takes its token, and refuses a write that names no login on
//! the admitted list. From any other client the header is not read.

use std::collections::BTreeSet;
use std::sync::Arc;

use axum::extract::{Request, State};
use axum::http::{StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use galata_datawatch::config::{ConfigError, Secret, SecretSource};

/// The clients galata-markets serves. `mcp` is the owner's own assistant
/// (`add-exec-shared-accounts`, design D11): it reads what the desk reads, and
/// is granted real orders ([`ORDER_CLIENTS`]). `telegram` is the backend of
/// the owner's Telegram app (`add-telegram-app`, `telegram-client`): it reads
/// what the desk reads, and its writes only stop things, trade on its shared
/// accounts, and keep the watchlist.
pub const CLIENTS: [&str; 6] = [
    "controlboard",
    "watcher",
    "operator",
    "risk",
    "mcp",
    "telegram",
];

/// The Telegram app's backend (`telegram-client`).
pub const TELEGRAM: &str = "telegram";

/// **The clients admitted by tailnet login** (`tailnet-admission`), which
/// hold no token: `desk`, the owner's desk app. No token names one of them,
/// and none is in [`CLIENTS`], so the vault, the launcher and token minting
/// never hear of it. A grant list names it as it names any client.
pub const LOGIN_CLIENTS: [&str; 1] = ["desk"];

/// The client the desk is served as.
pub const DESK: &str = "desk";

/// **The clients granted real orders** (`shared-account-orders`): they place,
/// amend and cancel by hand on the shared accounts the deployment's
/// configuration names for them, within the limits it states, and nowhere
/// else. Never an algo account: only its algos place there. Each has a number
/// that marks its orders' venue client ids, fixed in
/// [`galata_wire::client_id::ORDER_CLIENTS`] and never reused; a test holds
/// the two lists the same.
pub const ORDER_CLIENTS: [&str; 3] = ["mcp", "desk", "telegram"];

/// The client granted real orders that `client` is, with the number its
/// orders' client ids carry; `None` for every other client, an algo included.
pub fn order_client(client: &Client) -> Option<(&'static str, u16)> {
    let name = ORDER_CLIENTS
        .iter()
        .copied()
        .find(|named| *named == client.name())?;
    Some((name, galata_wire::client_id::number_of(name)?))
}

/// **The clients granted account data** (`add-markets-accounts`, design D2):
/// the owner's amounts, positions and orders, served by alias. Checked after
/// the token, by [`require_account_grant`], on the account routes alone. The
/// watcher is the first to call them; controlboard and operator are granted
/// now so that their own changes need none here.
/// galata-risk is granted it too (`add-risk-controls`): it measures the book
/// from the positions.
/// `mcp` reads them for the owner (`add-exec-shared-accounts`).
/// `desk` holds every grant controlboard holds (`tailnet-admission`).
/// `telegram` reads what `desk` reads (`telegram-client`).
pub const ACCOUNT_CLIENTS: [&str; 7] = [
    "watcher",
    "controlboard",
    "operator",
    "risk",
    "mcp",
    "desk",
    "telegram",
];

/// **The clients granted risk data** (`add-risk-controls`, `risk-data-access`):
/// the book's figures and limit states, which say how large the book is. The
/// watcher alerts on them, controlboard shows them, and galata-risk reads its
/// own last states back at its start.
/// `mcp` reads them for the owner (`add-exec-shared-accounts`).
pub const RISK_CLIENTS: [&str; 7] = [
    "watcher",
    "controlboard",
    "operator",
    "risk",
    "mcp",
    "desk",
    "telegram",
];

/// The clients a risk route answers: [`RISK_CLIENTS`] on the service, a
/// narrower list in a test that needs a client without the grant.
#[derive(Debug, Clone, Copy)]
pub struct RiskGrant(pub &'static [&'static str]);

impl Default for RiskGrant {
    fn default() -> RiskGrant {
        RiskGrant(&RISK_CLIENTS)
    }
}

/// The layer on the risk routes, inside [`require_token`].
pub async fn require_risk_grant(
    State(grant): State<RiskGrant>,
    request: Request,
    next: Next,
) -> Response {
    match request.extensions().get::<Client>() {
        Some(client) if granted(grant.0, client) => next.run(request).await,
        _ => (
            StatusCode::FORBIDDEN,
            "this client is not granted risk data\n",
        )
            .into_response(),
    }
}

/// **The clients granted watchlist writes** (`watchlist-api`): adding to and
/// removing from the shared watchlist. galata-desk (`controlboard`), the
/// operator, and galata-risk (`risk`), which adds every option the book holds
/// so capture follows it (`option-risk`) and never removes one; the watcher
/// only reads it. The Telegram app (`telegram`) adds and removes for the owner.
pub const WATCHLIST_CLIENTS: [&str; 5] = ["controlboard", "operator", "risk", "desk", "telegram"];

/// **The clients granted strategy writes** (`add-strategy-attribution`):
/// moving an order to another strategy, renaming one, clearing an override.
/// Reading the drill-down needs only the account (and paper) grant.
pub const STRATEGY_CLIENTS: [&str; 3] = ["controlboard", "operator", "desk"];

/// **The clients granted a strategy's PnL start** (`add-strategy-pnl-start`):
/// setting and clearing where a strategy's PnL counts from. It changes what
/// is reported and nothing that trades, so `mcp` is granted it for the
/// owner, beside every client granted strategy writes.
pub const PNL_START_CLIENTS: [&str; 4] = ["controlboard", "operator", "desk", "mcp"];

/// **The clients granted paper reads** (`add-paper-trading`, design D10;
/// `add-strategy-risk`, design D3): they see paper accounts. galata-risk reads
/// them to measure each as a book of its own, and keeps every one out of the
/// real book. The watcher reads them to tell the owner what each algo trades
/// (`add-algo-trade-alerts`), and alerts on no other paper account. To every
/// other client a paper account does not exist. `mcp` reads them, and
/// writes them, for the owner (`add-exec-shared-accounts`).
pub const PAPER_READ_CLIENTS: [&str; 7] = [
    "controlboard",
    "operator",
    "risk",
    "watcher",
    "mcp",
    "desk",
    "telegram",
];

/// **The clients granted paper writes**: they create and reset paper
/// accounts, and place, amend and cancel paper orders. A paper read is not a
/// paper write: galata-risk reads and never writes.
pub const PAPER_WRITE_CLIENTS: [&str; 4] = ["controlboard", "operator", "mcp", "desk"];

/// The clients a watchlist write answers: [`WATCHLIST_CLIENTS`] on the
/// service, a narrower list in a test.
#[derive(Debug, Clone, Copy)]
pub struct WatchlistGrant(pub &'static [&'static str]);

impl Default for WatchlistGrant {
    fn default() -> WatchlistGrant {
        WatchlistGrant(&WATCHLIST_CLIENTS)
    }
}

/// The layer on the watchlist's writes, inside [`require_token`]: a client
/// not granted them is refused as forbidden, and nothing changes.
pub async fn require_watchlist_grant(
    State(grant): State<WatchlistGrant>,
    request: Request,
    next: Next,
) -> Response {
    match request.extensions().get::<Client>() {
        Some(client) if granted(grant.0, client) => next.run(request).await,
        _ => (
            StatusCode::FORBIDDEN,
            axum::Json(serde_json::json!({
                "error": "this client is not granted watchlist writes"
            })),
        )
            .into_response(),
    }
}

/// The clients an account route answers: [`ACCOUNT_CLIENTS`] on the service,
/// a narrower list in a test that needs a client without the grant.
#[derive(Debug, Clone, Copy)]
pub struct AccountGrant(pub &'static [&'static str]);

impl Default for AccountGrant {
    fn default() -> AccountGrant {
        AccountGrant(&ACCOUNT_CLIENTS)
    }
}

/// **The refusal of a client without the grant**: forbidden, naming no
/// account, no client and nothing about what exists.
pub fn not_granted() -> Response {
    (
        StatusCode::FORBIDDEN,
        "this client is not granted account data\n",
    )
        .into_response()
}

/// The layer on the account routes, inside [`require_token`]: the client
/// that token named must be granted account data. A request that reached it
/// without a client named is refused alike.
pub async fn require_account_grant(
    State(grant): State<AccountGrant>,
    request: Request,
    next: Next,
) -> Response {
    match request.extensions().get::<Client>() {
        Some(client) if granted(grant.0, client) => next.run(request).await,
        _ => not_granted(),
    }
}

/// The variable holding one client's token: `GALATA_MARKETS_TOKEN_<CLIENT>`.
pub fn token_var(client: &str) -> String {
    format!(
        "GALATA_MARKETS_TOKEN_{}",
        client.replace('-', "_").to_uppercase()
    )
}

/// Whether a grant list names this client.
pub fn granted(list: &[&str], client: &Client) -> bool {
    list.iter().any(|named| *named == client.name())
}

/// The client a request was served to, for the handlers that log or count by
/// it: one of [`CLIENTS`], or an algo as `algo:<name>` (`add-algo-runner`),
/// whose name is known only once the registry holds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Client(pub Arc<str>);

impl Client {
    /// A client by its name.
    pub fn named(name: &str) -> Client {
        Client(Arc::from(name))
    }

    /// Its name, as a grant list or a record names it.
    pub fn name(&self) -> &str {
        &self.0
    }
}

/// Every client's token, and the algo registry an algo's token is looked up
/// in (`add-algo-runner`, design D4).
#[derive(Clone)]
pub struct Tokens {
    clients: Arc<Vec<(&'static str, Secret)>>,
    algos: Option<crate::algos::Registry>,
    /// The logins `telegram` may act for: the admitted listener's list.
    /// Empty: every `telegram` write is refused.
    logins: Arc<BTreeSet<String>>,
}

/// **The header `telegram` names the login it acts for in**
/// (`telegram-client`). Read from `telegram`'s requests alone.
pub const ACTING_FOR: &str = "galata-acting-for";

impl std::fmt::Debug for Tokens {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let clients: Vec<&str> = self.clients.iter().map(|(client, _)| *client).collect();
        f.debug_tuple("Tokens").field(&clients).finish()
    }
}

impl Tokens {
    /// Every client's token from the source, **an unset one refused by
    /// name**: a client the table names and the vault does not is a
    /// deployment that would turn a client away for no reason it could see.
    pub fn from_source(source: &dyn SecretSource) -> Result<Tokens, ConfigError> {
        let mut tokens = Vec::with_capacity(CLIENTS.len());
        for client in CLIENTS {
            tokens.push((client, source.secret(&token_var(client))?));
        }
        Ok(Tokens {
            clients: Arc::new(tokens),
            algos: None,
            logins: Arc::new(BTreeSet::new()),
        })
    }

    /// **And the logins `telegram` may act for**: the admitted listener's
    /// list (`[markets.admitted] logins`), lower-cased as it holds them.
    pub fn with_logins(mut self, logins: BTreeSet<String>) -> Tokens {
        self.logins = Arc::new(logins);
        self
    }

    /// **And every algo the registry holds**: a token that is no static
    /// client's is hashed and looked up there, as the registry stands at the
    /// request. Nothing about galata-markets' start changes with it.
    pub fn with_algos(mut self, algos: crate::algos::Registry) -> Tokens {
        self.algos = Some(algos);
        self
    }

    /// The client a presented token names: a static client's, else an algo's
    /// as `algo:<name>`.
    pub fn named(&self, presented: &[u8]) -> Option<Client> {
        if let Some(client) = self.client_of(presented) {
            return Some(Client::named(client));
        }
        let name = self.algos.as_ref()?.algo_of_token(presented)?;
        Some(Client::named(&crate::algos::client_name(&name)))
    }

    /// The client a presented token was issued to.
    ///
    /// **In constant time**: every client's token is compared, every byte of
    /// each, whether or not one has already matched, so how long a refusal
    /// takes says nothing about how close a guess came.
    pub fn client_of(&self, presented: &[u8]) -> Option<&'static str> {
        let mut found = None;
        for (client, token) in self.clients.iter() {
            if same(presented, token.expose().as_bytes()) {
                found = Some(*client);
            }
        }
        found
    }
}

/// Whether two byte strings are equal, looking at every byte of the longer.
fn same(a: &[u8], b: &[u8]) -> bool {
    let mut differ = u8::from(a.len() != b.len());
    for i in 0..a.len().max(b.len()) {
        differ |= a.get(i).copied().unwrap_or(0) ^ b.get(i).copied().unwrap_or(0);
    }
    differ == 0
}

/// **The refusal**, the same for no token and for one not issued.
pub fn refused() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        [(header::WWW_AUTHENTICATE, "Bearer")],
        "a token issued to a client of galata-markets is required\n",
    )
        .into_response()
}

/// The middleware every route but `/health` is behind.
pub async fn require_token(
    State(tokens): State<Tokens>,
    mut request: Request,
    next: Next,
) -> Response {
    let presented = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "));
    let Some(client) = presented.and_then(|token| tokens.named(token.as_bytes())) else {
        return refused();
    };
    if client.name() != TELEGRAM {
        request.extensions_mut().insert(client);
        return next.run(request).await;
    }
    // telegram: the login it acts for, judged before any grant.
    let stated = request
        .headers()
        .get(ACTING_FOR)
        .and_then(|value| value.to_str().ok())
        .map(|login| login.trim().to_ascii_lowercase());
    let admitted = stated
        .as_deref()
        .filter(|login| crate::admit::is_login(login) && tokens.logins.contains(*login))
        .map(str::to_string);
    let writes = crate::admit::writes(request.method());
    if writes {
        tracing::info!(
            login = stated.as_deref().unwrap_or("none stated"),
            admitted = admitted.is_some(),
            method = %request.method(),
            route = request.uri().path(),
            "a write asked by telegram"
        );
    }
    request.extensions_mut().insert(client);
    match admitted {
        Some(login) => crate::admit::LOGIN.scope(login, next.run(request)).await,
        None if writes => not_acting_for_anyone(),
        None => next.run(request).await,
    }
}

/// **A `telegram` write that names no admitted login**: forbidden, and
/// nothing is changed.
pub fn not_acting_for_anyone() -> Response {
    (
        StatusCode::FORBIDDEN,
        axum::Json(serde_json::json!({
            "error": "the Telegram app's write names no admitted login it acts for"
        })),
    )
        .into_response()
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::collections::BTreeMap;

    /// A source of stand-in tokens made for the test, printed nowhere.
    struct Stand(BTreeMap<String, String>);

    impl SecretSource for Stand {
        fn secret(&self, name: &str) -> Result<Secret, ConfigError> {
            self.0
                .get(name)
                .map(|v| Secret::new(v.clone()))
                .ok_or_else(|| ConfigError::SecretAbsent {
                    name: name.to_string(),
                })
        }
    }

    pub(crate) fn stand_in() -> Tokens {
        let source = Stand(
            CLIENTS
                .iter()
                .map(|c| (token_var(c), format!("stand-in-token-for-{c}")))
                .collect(),
        );
        Tokens::from_source(&source).unwrap()
    }

    #[test]
    fn each_client_is_named_by_its_own_token_and_no_other() {
        let tokens = stand_in();
        assert_eq!(
            tokens.client_of(b"stand-in-token-for-watcher"),
            Some("watcher")
        );
        assert_eq!(tokens.client_of(b"stand-in-token-for-watche"), None);
        assert_eq!(tokens.client_of(b"stand-in-token-for-watcherr"), None);
        assert_eq!(tokens.client_of(b""), None);
    }

    #[test]
    fn a_client_with_no_token_in_the_vault_refuses_the_start_by_name() {
        let mut held: BTreeMap<String, String> = CLIENTS
            .iter()
            .map(|c| (token_var(c), "x".repeat(32)))
            .collect();
        held.remove("GALATA_MARKETS_TOKEN_WATCHER");
        let refusal = Tokens::from_source(&Stand(held)).unwrap_err().to_string();
        assert!(
            refusal.contains("GALATA_MARKETS_TOKEN_WATCHER"),
            "{refusal}"
        );
    }

    #[test]
    fn galata_markets_does_not_start_without_mcps_token() {
        let mut held: BTreeMap<String, String> = CLIENTS
            .iter()
            .map(|c| (token_var(c), "x".repeat(32)))
            .collect();
        assert!(Tokens::from_source(&Stand(held.clone())).is_ok());
        held.remove("GALATA_MARKETS_TOKEN_MCP");
        let refusal = Tokens::from_source(&Stand(held)).unwrap_err().to_string();
        assert!(refusal.contains("GALATA_MARKETS_TOKEN_MCP"), "{refusal}");
    }

    #[test]
    fn mcp_is_granted_what_the_design_grants_it_and_nothing_else() {
        // add-exec-shared-accounts, design D11.
        for list in [
            &CLIENTS[..],
            &ACCOUNT_CLIENTS[..],
            &RISK_CLIENTS[..],
            &PAPER_READ_CLIENTS[..],
            &PAPER_WRITE_CLIENTS[..],
            &ORDER_CLIENTS[..],
        ] {
            assert!(list.contains(&"mcp"), "{list:?}");
        }
        // No watchlist, strategy or algo grant, and no halt.
        for list in [
            &WATCHLIST_CLIENTS[..],
            &STRATEGY_CLIENTS[..],
            &crate::algos::RECORD_CLIENTS[..],
            &crate::algos::SWITCH_CLIENTS[..],
            &crate::exec::HALT_CLIENTS[..],
        ] {
            assert!(!list.contains(&"mcp"), "{list:?}");
        }
        // It sets and clears a strategy's PnL start, which trades nothing,
        // beside every client granted strategy writes.
        assert!(PNL_START_CLIENTS.contains(&"mcp"));
        for client in STRATEGY_CLIENTS {
            assert!(PNL_START_CLIENTS.contains(&client), "{client}");
        }
        // It stops an algo, and never enables one (add-mcp-algo-switches):
        // stopping is its own list, beside every client that switches.
        assert!(crate::algos::STOP_CLIENTS.contains(&"mcp"));
        assert!(crate::algos::PAPER_RESUME_CLIENTS.contains(&"mcp"));
        for client in crate::algos::SWITCH_CLIENTS {
            assert!(crate::algos::STOP_CLIENTS.contains(&client), "{client}");
        }
    }

    #[test]
    fn the_clients_granted_real_orders_are_the_ones_given_a_number() {
        // galata-wire fixes each one's number, which marks its orders' client
        // ids; the service names who they are. A client in one and not the
        // other places orders nobody can tell are galata's, or holds a
        // number nobody uses.
        let numbered: Vec<&str> = galata_wire::client_id::ORDER_CLIENTS
            .iter()
            .map(|(name, _)| *name)
            .collect();
        assert_eq!(numbered, ORDER_CLIENTS);
        for client in ORDER_CLIENTS {
            assert!(
                CLIENTS.contains(&client) || LOGIN_CLIENTS.contains(&client),
                "{client} is no client"
            );
            let (name, number) = order_client(&Client::named(client)).unwrap();
            assert_eq!(name, client);
            assert_eq!(galata_wire::client_id::name_of(number), Some(client));
        }
        // Nobody else, and no algo, is one.
        for other in ["controlboard", "operator", "watcher", "risk", "algo:mcp"] {
            assert_eq!(order_client(&Client::named(other)), None, "{other}");
        }
    }

    #[test]
    fn desk_holds_every_grant_controlboard_holds_and_real_orders() {
        // tailnet-admission: "desk holds the control room's grants, real
        // orders and halt".
        let lists: [(&str, &[&str]); 11] = [
            ("account", &ACCOUNT_CLIENTS),
            ("risk", &RISK_CLIENTS),
            ("watchlist", &WATCHLIST_CLIENTS),
            ("strategy", &STRATEGY_CLIENTS),
            ("paper read", &PAPER_READ_CLIENTS),
            ("paper write", &PAPER_WRITE_CLIENTS),
            ("order", &ORDER_CLIENTS),
            ("algo record", &crate::algos::RECORD_CLIENTS),
            ("algo switch", &crate::algos::SWITCH_CLIENTS),
            ("algo stop", &crate::algos::STOP_CLIENTS),
            ("halt and resume", &crate::exec::HALT_CLIENTS),
        ];
        for (grant, list) in lists {
            if list.contains(&"controlboard") {
                assert!(list.contains(&DESK), "desk lacks the {grant} grant");
            }
        }
        assert!(ORDER_CLIENTS.contains(&DESK));
        // It halts and does not resume: resuming stays the operator's.
        assert!(crate::exec::HALT_ONLY_CLIENTS.contains(&DESK));
        assert!(!crate::exec::HALT_CLIENTS.contains(&DESK));
        let desk = Client::named(DESK);
        assert!(crate::exec::may_halt(&desk, true));
        assert!(!crate::exec::may_halt(&desk, false));
        // The operator does both, as before; nobody else does either.
        let operator = Client::named("operator");
        assert!(crate::exec::may_halt(&operator, true));
        assert!(crate::exec::may_halt(&operator, false));
        for other in ["controlboard", "mcp", "watcher", "risk", "algo:desk"] {
            assert!(
                !crate::exec::may_halt(&Client::named(other), true),
                "{other}"
            );
            assert!(
                !crate::exec::may_halt(&Client::named(other), false),
                "{other}"
            );
        }
    }

    #[test]
    fn telegram_reads_what_desk_reads_and_writes_only_what_it_is_granted() {
        // telegram-client: "telegram is a token client of its own".
        assert!(CLIENTS.contains(&TELEGRAM));
        assert!(!LOGIN_CLIENTS.contains(&TELEGRAM));
        for (grant, list) in [
            ("account", &ACCOUNT_CLIENTS[..]),
            ("risk", &RISK_CLIENTS[..]),
            ("paper read", &PAPER_READ_CLIENTS[..]),
        ] {
            assert!(list.contains(&DESK), "{grant}");
            assert!(list.contains(&TELEGRAM), "telegram lacks the {grant} read");
        }
        // "telegram writes the watchlist and conviction": watchlist here,
        // conviction with its own grant; and real orders on its accounts.
        assert!(WATCHLIST_CLIENTS.contains(&TELEGRAM));
        assert!(crate::conviction::CONVICTION_CLIENTS.contains(&TELEGRAM));
        assert!(crate::conviction::CONVICTION_CLIENTS.contains(&DESK));
        assert!(!crate::conviction::CONVICTION_CLIENTS.contains(&"mcp"));
        assert!(ORDER_CLIENTS.contains(&TELEGRAM));
        let (name, number) = order_client(&Client::named(TELEGRAM)).unwrap();
        assert_eq!((name, number), (TELEGRAM, 3));
        // No other write: strategies, paper, PnL starts, algo records,
        // enabling or resuming any algo, resuming an account.
        for (grant, list) in [
            ("strategy", &STRATEGY_CLIENTS[..]),
            ("paper write", &PAPER_WRITE_CLIENTS[..]),
            ("PnL start", &PNL_START_CLIENTS[..]),
            ("algo record", &crate::algos::RECORD_CLIENTS[..]),
            ("algo switch", &crate::algos::SWITCH_CLIENTS[..]),
            ("halt and resume", &crate::exec::HALT_CLIENTS[..]),
            ("outcomes", &crate::exec_client::OUTCOME_CLIENTS[..]),
        ] {
            assert!(
                !list.contains(&TELEGRAM),
                "telegram holds the {grant} grant"
            );
        }
        // "telegram stops algos and never starts them".
        assert!(crate::algos::STOP_CLIENTS.contains(&TELEGRAM));
        assert!(crate::algos::PAPER_RESUME_CLIENTS.contains(&TELEGRAM));
        // "telegram halts accounts and never resumes them".
        let telegram = Client::named(TELEGRAM);
        assert!(crate::exec::may_halt(&telegram, true));
        assert!(!crate::exec::may_halt(&telegram, false));
    }

    /// A route behind [`require_token`] that answers who it was served to
    /// and the login it was served for.
    fn behind_tokens(logins: &[&str]) -> axum::Router {
        use axum::routing::get;
        let tokens = stand_in().with_logins(logins.iter().map(|l| l.to_string()).collect());
        let probe = |axum::Extension(who): axum::Extension<Client>| async move {
            format!(
                "{} {}",
                who.name(),
                crate::admit::current_login().unwrap_or_else(|| "-".into())
            )
        };
        axum::Router::new()
            .route("/probe", get(probe).post(probe))
            .layer(axum::middleware::from_fn_with_state(tokens, require_token))
    }

    async fn ask(
        app: &axum::Router,
        method: &str,
        client: &str,
        acting_for: Option<&str>,
    ) -> (StatusCode, String) {
        use tower::ServiceExt;
        let mut request = axum::http::Request::builder()
            .method(method)
            .uri("/probe")
            .header(
                header::AUTHORIZATION,
                format!("Bearer stand-in-token-for-{client}"),
            );
        if let Some(login) = acting_for {
            request = request.header(ACTING_FOR, login);
        }
        let response = app
            .clone()
            .oneshot(request.body(axum::body::Body::empty()).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), 1 << 16)
            .await
            .unwrap();
        (status, String::from_utf8_lossy(&body).into_owned())
    }

    #[tokio::test]
    async fn a_telegram_write_names_an_admitted_login_or_is_refused() {
        // telegram-client: "Every telegram write names the person it is for".
        let app = behind_tokens(&["owner@example.com"]);
        let (status, body) = ask(&app, "POST", "telegram", None).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
        assert!(body.contains("names no admitted login"), "{body}");
        let (status, _) = ask(&app, "POST", "telegram", Some("someone@example.com")).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        let (status, _) = ask(&app, "POST", "telegram", Some("owner example")).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        // The login is compared lower-cased, as the list holds it, and the
        // change it asks for is made for it.
        let (status, body) = ask(&app, "POST", "telegram", Some(" Owner@Example.com ")).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body, "telegram owner@example.com");
        // A read needs no login.
        let (status, body) = ask(&app, "GET", "telegram", None).await;
        assert_eq!((status, body.as_str()), (StatusCode::OK, "telegram -"));
        // With no admitted list, telegram writes nothing.
        let none = behind_tokens(&[]);
        let (status, _) = ask(&none, "POST", "telegram", Some("owner@example.com")).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn no_other_client_is_read_as_acting_for_anyone() {
        // telegram-client: "Another client states a login".
        let app = behind_tokens(&["owner@example.com"]);
        for client in ["mcp", "controlboard", "operator"] {
            let (status, body) = ask(&app, "POST", client, Some("owner@example.com")).await;
            assert_eq!(status, StatusCode::OK, "{client}: {body}");
            assert_eq!(body, format!("{client} -"), "{client}");
        }
    }

    #[test]
    fn no_token_names_a_client_admitted_by_login() {
        // A login client has no token: none is read for it at start, and
        // nothing presented on the token port is served as it.
        for client in LOGIN_CLIENTS {
            assert!(
                !CLIENTS.contains(&client),
                "{client} would be given a token"
            );
        }
        let tokens = stand_in();
        assert_eq!(tokens.client_of(b"stand-in-token-for-desk"), None);
        assert_eq!(tokens.named(b"desk"), None);
        assert_eq!(tokens.named(b""), None);
        // A vault that holds a token under the desk's name is not read for it.
        let mut held: BTreeMap<String, String> = CLIENTS
            .iter()
            .map(|c| (token_var(c), format!("stand-in-token-for-{c}")))
            .collect();
        held.insert(token_var(DESK), "a-token-nobody-should-honour".into());
        let tokens = Tokens::from_source(&Stand(held)).unwrap();
        assert_eq!(tokens.named(b"a-token-nobody-should-honour"), None);
    }

    #[test]
    fn tokens_never_print() {
        let shown = format!("{:?}", stand_in());
        assert!(!shown.contains("stand-in-token"), "{shown}");
        assert!(shown.contains("controlboard"));
    }

    #[test]
    fn the_scripts_and_the_service_name_the_same_clients() {
        // The launcher, the secrets template and token minting read
        // scripts/lib/markets-clients; the service reads CLIENTS. A client in
        // one and not the other is a token minted for nobody, or a client
        // that cannot start the service.
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../scripts/lib/markets-clients");
        let listed: Vec<String> = std::fs::read_to_string(&path)
            .unwrap()
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty() && !l.starts_with('#'))
            .map(str::to_string)
            .collect();
        assert_eq!(listed, CLIENTS);
    }

    #[test]
    fn every_client_granted_account_data_is_a_client() {
        for client in ACCOUNT_CLIENTS {
            assert!(
                CLIENTS.contains(&client) || LOGIN_CLIENTS.contains(&client),
                "{client} is no client"
            );
        }
        assert!(
            ACCOUNT_CLIENTS.contains(&"watcher"),
            "the first client to call the account routes"
        );
    }

    #[test]
    fn the_comparison_looks_at_every_byte() {
        assert!(same(b"abc", b"abc"));
        assert!(!same(b"abc", b"abd"));
        assert!(!same(b"abc", b"abcd"));
        assert!(!same(b"", b"a"));
        assert!(same(b"", b""));
    }
}
