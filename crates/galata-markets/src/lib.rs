//! **galata-markets: the one door for market data** (`add-galata-markets`).
//!
//! History from the tape as Arrow IPC, candles at a period, the live window
//! as server-sent events with every declared hole filled from the record, and
//! the facts about what exists — over HTTP, to clients that never connect to
//! the bus. It reads the tape and the archive and never writes either, reads
//! the bus as `markets` and publishes nothing but the shared watchlist's
//! entries (`watchlist-api`), and links no venue transport.
//!
//! **And account data** (`add-markets-accounts`), to the clients granted it:
//! the accounts held, each one's state now, its history and its live stream,
//! by alias, from the ledger's projection and the account stream, never
//! changing either.

pub mod access;
pub mod accounts;
pub mod admit;
pub mod algo_activity;
pub mod algo_params;
pub mod algo_status;
pub mod algos;
pub mod allocator;
pub mod asset_class;
pub mod conviction;
pub mod exec;
pub mod exec_client;
pub mod fill;
pub mod forward;
pub mod grants;
pub mod health;
pub mod history;
pub mod live;
pub mod metadata;
pub mod paper;
pub mod periods;
pub mod placed;
pub mod prices;
pub mod risk;
pub mod rows;
pub mod signals;
pub mod spot;
pub mod state;
pub mod status;
pub mod status_file;
pub mod strategies;
pub mod tape;
pub mod watchlist;

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;

use axum::Router;
use axum::routing::get;

/// What every handler reads from.
#[derive(Debug, Clone)]
pub struct Markets {
    /// The tape's root, read-only.
    pub tape: PathBuf,
    /// The archive's root, read-only: where a declared hole is filled from.
    pub archive: PathBuf,
    /// The bus, as `markets`; `None` until it is reached.
    pub bus: Option<async_nats::Client>,
    /// How many events wait for a live client before it is called behind.
    pub queue: usize,
    /// Each venue's normaliser, for filling a declared hole from the record.
    pub normalisers: fill::Normalisers,
    /// Fills, by venue and span.
    pub fills: fill::FillCache,
    /// How long a fill waits for the record, and how large one may be.
    pub fill_limits: fill::FillLimits,
    /// How much one answer may hold.
    pub limits: history::Limits,
    /// Each venue's latest status, followed from the bus.
    pub statuses: status::Statuses,
    /// What is held per instrument, kept a while.
    pub held: metadata::HeldCache,
    /// Where the deployment's health is read from, and what to expect.
    pub health: health::Sources,
    /// The ledger's projection (`[ledger] tape`), read-only; `None` where the
    /// deployment declares none, and account history then comes from the
    /// stream alone.
    pub ledger_tape: Option<PathBuf>,
    /// How much one account answer may hold.
    pub account_limits: accounts::Limits,
    /// Every venue's latest listing, followed from the bus
    /// (`venue-listings`): what a watchlist add is checked against.
    pub listings: watchlist::Listings,
    /// The declared set of the venues that follow the watchlist: shown first,
    /// never removed through it.
    pub pinned: Vec<watchlist::Pinned>,
    /// galata-paper's projection, read-only: paper accounts' history up to
    /// its bound (`add-paper-trading`). `None` where none is mounted.
    pub paper_tape: Option<PathBuf>,
    /// The clients that see paper accounts and place paper orders
    /// ([`access::PAPER_READ_CLIENTS`]; narrower in a test).
    pub paper_clients: &'static [&'static str],
    /// The clients that create, reset and place, amend and cancel on paper
    /// accounts ([`access::PAPER_WRITE_CLIENTS`]).
    pub paper_writers: &'static [&'static str],
    /// Each account's strategy drill-down, as last folded, by account and
    /// epoch (`add-strategy-attribution`, design D3).
    pub strategies: strategies::Cache,
    /// What instruments are, for bookings, as last read
    /// (`add-normalized-trade-model`).
    pub references: strategies::booked::References,
    /// The accounts whose strategies are answered from bookings
    /// (`[markets] bookings`): `<venue>/<alias>`, or `<venue>/*`.
    pub bookings: BTreeSet<String>,
    /// How assets are named, from the committed `[risk_assets]`, as
    /// galata-risk names them (`consolidate-valuation`).
    pub assets: galata_book::assets::Assets,
    /// Every algo's record, following the `ALGOS` bucket (`add-algo-runner`):
    /// who an algo's token is, and what it may trade.
    pub algos: algos::Registry,
    /// How many placements and amendments one algo may make in a minute
    /// (`[markets] algo_orders_per_minute`, design D10).
    pub algo_orders_per_minute: u32,
    /// How long after its last report a runner's status still reads fresh
    /// (`[markets] algo_report_allowance_secs`, `add-controlroom-algos`).
    pub algo_report_allowance_secs: u64,
    /// Each algo's runner report and start record, as last read.
    pub algo_status: algo_status::Cache,
    /// What each algo did, counted (`add-controlroom-algos`); counting
    /// nothing until a log is opened.
    pub algo_activity: algo_activity::Activity,
    /// Each algo's newest declared params (`add-algo-params`), kept so that a
    /// change is checked against them while its runner is down.
    pub algo_params: algo_params::Declarations,
    /// The newest signals, folded from the tape (`add-algo-runner`, design D9).
    pub signals: signals::Signals,
    /// The real accounts galata-exec trades, by venue, from `[exec.<venue>]
    /// accounts` (`add-hyperliquid-algo-execution`): the only real accounts an
    /// algo's record may name.
    pub exec_accounts: BTreeMap<String, BTreeSet<String>>,
    /// The shared accounts galata-exec trades and the clients granted real
    /// orders on them, by venue, from `[exec.<venue>] shared` and
    /// `[exec.<venue>.clients.<name>]` (`shared-account-orders`): read by the
    /// parser galata-exec reads them with, so the two hold the same limits.
    pub exec_shared: BTreeMap<String, galata_wire::shared::Shared>,
    /// The asset classes the deployment declares (`[markets.asset_classes]`),
    /// applied where the venue states none.
    pub asset_classes: asset_class::Declared,
    /// Where each galata-exec account's books begin, micros, by venue and
    /// alias, from `[exec.<venue>] books_from_ms`: a real account's strategy
    /// drill-down folds its fills from there, as galata-exec counts them
    /// (`exec-books-reset`). None: the account's whole history.
    pub books_from: BTreeMap<(String, String), i64>,
    /// The instrument of each order routed to galata-exec lately, by client
    /// id: a cancel names the order alone, and one placed a moment ago is
    /// not in the strategy's window yet.
    pub routed: exec::Routed,
    /// Each granted client's placements and amendments in the last minute
    /// (`shared-account-orders`): its rate is its configuration's.
    pub client_rates: exec_client::Rates,
    /// Where every change to the broker's authoritative buckets is kept
    /// (`add-state-backup`); `None` where none is open, as in a test.
    pub state: Option<state::StateLog>,
    /// What the start made of it: seeded, rebuilt, differing.
    pub state_sync: Option<state::Sync>,
    /// Each status document as last read from the status folder, kept a
    /// moment for a read that fails (`keep-last-status-read`).
    pub status_files: status_file::Kept,
}

impl Markets {
    /// Over a tape, with the default limits and nothing yet heard.
    pub fn over(tape: PathBuf) -> Markets {
        Markets {
            archive: tape.clone(),
            tape,
            bus: None,
            queue: live::QUEUE,
            normalisers: fill::Normalisers::default(),
            fills: fill::FillCache::default(),
            fill_limits: fill::FillLimits::default(),
            limits: history::Limits::default(),
            statuses: status::Statuses::default(),
            held: metadata::HeldCache::default(),
            health: health::Sources::default(),
            ledger_tape: None,
            account_limits: accounts::Limits::default(),
            listings: watchlist::Listings::default(),
            pinned: Vec::new(),
            paper_tape: None,
            paper_clients: &access::PAPER_READ_CLIENTS,
            paper_writers: &access::PAPER_WRITE_CLIENTS,
            strategies: strategies::Cache::default(),
            assets: galata_book::assets::Assets::default(),
            references: strategies::booked::References::default(),
            bookings: BTreeSet::new(),
            algos: algos::Registry::default(),
            algo_orders_per_minute: algos::ORDERS_PER_MINUTE,
            algo_report_allowance_secs: algo_status::ALLOWANCE_SECS,
            algo_status: algo_status::Cache::default(),
            algo_activity: algo_activity::Activity::default(),
            algo_params: algo_params::Declarations::default(),
            signals: signals::Signals::default(),
            exec_accounts: BTreeMap::new(),
            exec_shared: BTreeMap::new(),
            asset_classes: asset_class::Declared::default(),
            books_from: BTreeMap::new(),
            routed: exec::Routed::default(),
            client_rates: exec_client::Rates::default(),
            state: None,
            state_sync: None,
            status_files: status_file::Kept::default(),
        }
    }

    /// Whether an account's strategies are to be answered from bookings.
    pub fn on_bookings(&self, venue: &str, alias: &str) -> bool {
        self.bookings.contains(&format!("{venue}/{alias}"))
            || self.bookings.contains(&format!("{venue}/*"))
    }

    /// Whether galata-exec trades `venue`/`alias`.
    pub fn executes(&self, venue: &str, alias: &str) -> bool {
        self.exec_accounts
            .get(venue)
            .is_some_and(|aliases| aliases.contains(alias))
    }

    /// Whether galata-exec places on `venue`/`alias` at all: an algo account
    /// or a shared one. What a halt names.
    pub fn trades(&self, venue: &str, alias: &str) -> bool {
        self.executes(venue, alias) || self.shared_account(venue, alias)
    }

    /// Whether `venue`/`alias` is a shared account: one the owner also trades
    /// by hand, which takes a granted client's orders and never an algo's.
    pub fn shared_account(&self, venue: &str, alias: &str) -> bool {
        self.exec_shared
            .get(venue)
            .is_some_and(|shared| shared.is_shared(alias))
    }

    /// The rules of `client` on the shared account `venue`/`alias`, where the
    /// configuration names it for that account.
    pub fn client_rules(
        &self,
        venue: &str,
        alias: &str,
        client: &str,
    ) -> Option<&galata_wire::shared::ClientRules> {
        self.exec_shared.get(venue)?.rules(client, alias)
    }
}

/// **The real accounts galata-exec trades**, from `[exec.<venue>] accounts`:
/// each venue's list of aliases, each a token. A table that is not one, or an
/// alias that is not a token, is refused naming it; the rest of `[exec]` is
/// galata-exec's to check.
pub fn exec_accounts_of(
    table: Option<&toml::Table>,
) -> Result<BTreeMap<String, BTreeSet<String>>, String> {
    let mut out = BTreeMap::new();
    let Some(table) = table else {
        return Ok(out);
    };
    for (venue, value) in table {
        let venue_table = value
            .as_table()
            .ok_or_else(|| format!("[exec.{venue}] is not a table"))?;
        let Some(accounts) = venue_table.get("accounts") else {
            out.insert(venue.clone(), BTreeSet::new());
            continue;
        };
        let accounts = accounts
            .as_array()
            .ok_or_else(|| format!("[exec.{venue}] accounts is not a list of aliases"))?;
        let mut aliases = BTreeSet::new();
        for alias in accounts {
            let alias = alias
                .as_str()
                .filter(|a| {
                    !a.is_empty()
                        && a.len() <= 64
                        && a.chars()
                            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
                })
                .ok_or_else(|| format!("[exec.{venue}] accounts holds {alias}, not an alias"))?;
            aliases.insert(alias.to_string());
        }
        out.insert(venue.clone(), aliases);
    }
    Ok(out)
}

/// **Where galata-exec's books begin**, from `[exec.<venue>] books_from_ms`,
/// for each of that venue's `accounts`, in micros (`exec-books-reset`). A
/// value that is not a whole number of milliseconds is refused.
pub fn books_from_of(
    table: Option<&toml::Table>,
) -> Result<BTreeMap<(String, String), i64>, String> {
    let mut out = BTreeMap::new();
    let accounts = exec_accounts_of(table)?;
    let Some(table) = table else { return Ok(out) };
    for (venue, aliases) in accounts {
        let Some(v) = table.get(&venue).and_then(|t| t.get("books_from_ms")) else {
            continue;
        };
        let ms = v
            .as_integer()
            .filter(|ms| *ms > 0)
            .ok_or_else(|| format!("[exec.{venue}] books_from_ms is not a time in milliseconds"))?;
        for alias in aliases {
            out.insert((venue.clone(), alias), ms.saturating_mul(1_000));
        }
    }
    Ok(out)
}

/// **The shared accounts and their clients**, from `[exec.<venue>] shared` and
/// `[exec.<venue>.clients.<name>]`, by venue: handed to `galata_wire::shared`,
/// the one parser galata-exec reads them with, so a limit cannot differ
/// between the service that checks an order first and the one that signs it.
/// A malformed limit, an alias under both lists or a client named for an
/// account that is not shared is refused, naming it.
pub fn exec_shared_of(
    table: Option<&toml::Table>,
) -> Result<BTreeMap<String, galata_wire::shared::Shared>, String> {
    use galata_wire::shared::{ClientTable, Shared};
    let algo_accounts = exec_accounts_of(table)?;
    let mut out = BTreeMap::new();
    let Some(table) = table else {
        return Ok(out);
    };
    for (venue, value) in table {
        let venue_table = value
            .as_table()
            .ok_or_else(|| format!("[exec.{venue}] is not a table"))?;
        let shared: Vec<String> = match venue_table.get("shared") {
            None => Vec::new(),
            Some(list) => list
                .clone()
                .try_into()
                .map_err(|_| format!("[exec.{venue}] shared is not a list of aliases"))?,
        };
        let clients: BTreeMap<String, ClientTable> = match venue_table.get("clients") {
            None => BTreeMap::new(),
            Some(tables) => tables
                .clone()
                .try_into()
                .map_err(|e: toml::de::Error| format!("[exec.{venue}.clients]: {}", e.message()))?,
        };
        let accounts: Vec<String> = algo_accounts
            .get(venue)
            .into_iter()
            .flatten()
            .cloned()
            .collect();
        let resolved =
            Shared::resolve(venue, &accounts, &shared, &clients).map_err(|e| e.to_string())?;
        out.insert(venue.clone(), resolved);
    }
    Ok(out)
}

/// **How assets are named**, from the configuration's `[risk_assets]`, parsed
/// by the table's one parser (galata-book), as galata-risk reads it: none
/// means the built-in stablecoins and no alias; a malformed one is refused,
/// naming the problem, so galata-markets does not start naming holdings
/// differently from the book's risk.
pub fn assets_of(table: Option<&toml::Table>) -> Result<galata_book::assets::Assets, String> {
    galata_book::assets::Assets::parse(table).map_err(|e| format!("[risk_assets]: {e}"))
}

/// **galata-markets' own settings**, from the configuration's `[markets]`
/// (`add-algo-runner`): none means every default.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Settings {
    /// How many placements and amendments one algo may make in a minute
    /// (design D10).
    pub algo_orders_per_minute: u32,
    /// How long after its last report a runner's status still reads fresh,
    /// in seconds (`add-controlroom-algos`): longer than the 10 s at which a
    /// live runner writes one.
    pub algo_report_allowance_secs: u64,
    /// How many days back the newest signals are looked for (design D9).
    pub signals_lookback_days: u32,
    /// How often the signals cache reads the tape's new segments, in seconds.
    pub signals_refresh_secs: u64,
    /// The state folder (`add-state-backup`): `[markets] state`, `var/state`
    /// where absent. Declared here, not in `[paths]`, which the capture and
    /// ledger images refuse a key of they do not know.
    pub state: std::path::PathBuf,
    /// The accounts answered from bookings (`add-normalized-trade-model`):
    /// `<venue>/<alias>`, or `<venue>/*` for a venue's every account. None
    /// where absent.
    pub bookings: BTreeSet<String>,
}

impl Default for Settings {
    fn default() -> Settings {
        Settings {
            algo_orders_per_minute: algos::ORDERS_PER_MINUTE,
            algo_report_allowance_secs: algo_status::ALLOWANCE_SECS,
            signals_lookback_days: 7,
            signals_refresh_secs: 30,
            state: std::path::PathBuf::from("var/state"),
            bookings: BTreeSet::new(),
        }
    }
}

/// **`[markets]`, parsed strictly**: an unknown key, or a value out of its
/// bounds, is refused naming it, so galata-markets does not start with a
/// setting it would ignore.
pub fn settings_of(table: Option<&toml::Table>) -> Result<Settings, String> {
    let mut settings = Settings::default();
    let Some(table) = table else {
        return Ok(settings);
    };
    let whole = |key: &str, value: &toml::Value, low: i64, high: i64| -> Result<i64, String> {
        match value.as_integer() {
            Some(n) if (low..=high).contains(&n) => Ok(n),
            _ => Err(format!(
                "[markets] {key} must be a whole number from {low} to {high}, not {value}"
            )),
        }
    };
    for (key, value) in table {
        match key.as_str() {
            "algo_orders_per_minute" => {
                settings.algo_orders_per_minute = whole(key, value, 1, 6_000)? as u32;
            }
            "algo_report_allowance_secs" => {
                settings.algo_report_allowance_secs = whole(key, value, 11, 3_600)? as u64;
            }
            "signals_lookback_days" => {
                settings.signals_lookback_days = whole(key, value, 1, 90)? as u32;
            }
            "signals_refresh_secs" => {
                settings.signals_refresh_secs = whole(key, value, 1, 3_600)? as u64;
            }
            "state" => {
                settings.state = value
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .map(std::path::PathBuf::from)
                    .ok_or_else(|| {
                        format!("[markets] state must be a folder's path, not {value}")
                    })?;
            }
            "bookings" => {
                let list = value
                    .as_array()
                    .ok_or("[markets] bookings is not a list of accounts")?;
                for account in list {
                    let name = |s: &str| {
                        !s.is_empty()
                            && s.chars()
                                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
                    };
                    let account = account
                        .as_str()
                        .filter(|a| {
                            a.split_once('/')
                                .is_some_and(|(v, a)| name(v) && (a == "*" || name(a)))
                        })
                        .ok_or_else(|| {
                            format!(
                                "[markets] bookings holds {account}, not <venue>/<alias> or \
                                 <venue>/*"
                            )
                        })?;
                    settings.bookings.insert(account.to_string());
                }
            }
            // The listener admitted by tailnet login and the environment's
            // name, each a table of its own with a strict reader of its own
            // ([`admit::Admitted::from_config`], [`admit::Environment::from_config`]),
            // and where the desk's watcher and voice requests are forwarded
            // ([`forward::Forwarding::from_config`]).
            // The declared asset classes, read by [`asset_class::Declared::from_config`].
            "admitted" | "environment" | "forward" | "asset_classes" => {}
            other => {
                return Err(format!(
                    "[markets] {other} is not a setting galata-markets reads; it reads \
                     algo_orders_per_minute, algo_report_allowance_secs, \
                     signals_lookback_days, signals_refresh_secs, state, bookings, and the tables \
                     admitted, environment, forward and asset_classes"
                ));
            }
        }
    }
    Ok(settings)
}

/// **The one clock read** of the service: now, in micros since the epoch.
pub fn now_micros() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
}

/// The state every handler shares.
pub type Shared = Arc<Markets>;

/// **Every route behind a token**, on their state: the account routes behind
/// the grant of account data as well.
pub fn routes(markets: Shared) -> Router {
    routes_granting(markets, access::AccountGrant::default())
}

/// [`routes`], the account routes answering the clients `grant` names: a test
/// narrows it to have a client without the grant.
pub fn routes_granting(markets: Shared, grant: access::AccountGrant) -> Router {
    let accounts = accounts::routes(markets.clone(), grant);
    let risk = risk::routes(markets.clone(), access::RiskGrant::default());
    let watchlist = watchlist::routes(markets.clone(), access::WatchlistGrant::default())
        .merge(conviction::routes(markets.clone()));
    let paper = paper::routes(markets.clone());
    let strategies = strategies::routes(markets.clone(), grant);
    let algos = algos::routes(markets.clone(), grant);
    let exec = exec::routes(markets.clone());
    Router::new()
        .route("/v1/tape/{kind}", get(history::tape))
        .route("/v1/candles", get(periods::candles))
        .route("/v1/prices", get(prices::prices_route))
        .route("/v1/signals/latest", get(signals::latest_route))
        .route("/v1/live", get(live::live))
        .route("/v1/venues", get(metadata::venues_route))
        .route("/v1/instruments", get(metadata::instruments_route))
        .route("/v1/spot-pairs/{venue}", get(spot::spot_pairs_route))
        .route(
            "/v1/instruments/{venue}/{ticker}",
            get(metadata::instrument_route),
        )
        .with_state(markets)
        .merge(accounts)
        .merge(risk)
        .merge(watchlist)
        .merge(paper)
        .merge(strategies)
        .merge(algos)
        .merge(exec)
}

/// **The service as it is served**: `/health` and `/v1/health` open, every
/// other route behind a client's token. `/v1/health` is a health check, which
/// `market-data-access` lets answer without one (`add-service-health-monitoring`,
/// design D9).
pub fn service(tokens: access::Tokens, markets: Shared) -> Router {
    let tokens = tokens.with_algos(markets.algos.clone());
    app(tokens, routes(markets.clone())).merge(
        Router::new()
            .route("/v1/health", get(health::health_route))
            .with_state(markets),
    )
}

/// **The service's routes**: `/health` open, every other route behind a
/// client's token.
pub fn app(tokens: access::Tokens, guarded: Router) -> Router {
    Router::new()
        .route("/health", get(|| async { "ok\n" }))
        .merge(guarded.layer(axum::middleware::from_fn_with_state(
            tokens,
            access::require_token,
        )))
}

/// **The service as the admitted listener serves it** (`tailnet-admission`):
/// the same routes, each behind an admitted login in place of a token, and
/// served as the client `desk`. `/health` alone is open, and states the
/// environment. `/v1/health`, open on the token port, is behind the login
/// here: its findings are the deployment's, and this listener tells a caller
/// it has not admitted nothing but which environment it is.
pub fn admitted_service(
    admitted: Arc<admit::Admitted>,
    environment: &admit::Environment,
    forwarding: Arc<forward::Forwarding>,
    markets: Shared,
) -> Router {
    let stated = environment.stated();
    // The watcher's and the voice service's prefixes are this listener's
    // alone: the token port's router ([`service`]) has neither.
    // `/v1/grants` is this listener's alone too: on the token port each
    // client's grants are its token's, and stated nowhere.
    let guarded = routes(markets.clone())
        .merge(
            Router::new()
                .route("/v1/health", get(health::health_route))
                .route("/v1/grants", get(grants::route))
                .with_state(markets),
        )
        .merge(forward::routes(forwarding));
    Router::new()
        .route(
            "/health",
            get(move || {
                let stated = stated.clone();
                async move { axum::Json(stated) }
            }),
        )
        .merge(guarded.layer(axum::middleware::from_fn_with_state(
            admitted,
            admit::require_login,
        )))
}

#[cfg(test)]
mod tests {
    #[test]
    fn exec_accounts_are_read_per_venue_and_a_bad_alias_refused() {
        let table: toml::Table =
            toml::from_str("[hyperliquid]\nnetwork = \"mainnet\"\naccounts = [\"acct_s2\"]\n")
                .unwrap();
        let read = super::exec_accounts_of(Some(&table)).unwrap();
        assert!(read["hyperliquid"].contains("acct_s2"));
        assert!(super::exec_accounts_of(None).unwrap().is_empty());
        let bad: toml::Table = toml::from_str("[hyperliquid]\naccounts = [\"acct.s2\"]\n").unwrap();
        assert!(
            super::exec_accounts_of(Some(&bad))
                .unwrap_err()
                .contains("acct.s2")
        );
    }
    #[test]
    fn books_from_is_read_for_each_exec_account_in_micros() {
        let table: toml::Table = toml::from_str(
            "[hyperliquid]\naccounts = [\"acct_s2\"]\nbooks_from_ms = 1700000000000\n",
        )
        .unwrap();
        let read = super::books_from_of(Some(&table)).unwrap();
        assert_eq!(
            read[&("hyperliquid".to_string(), "acct_s2".to_string())],
            1_700_000_000_000_000
        );
        let none: toml::Table =
            toml::from_str("[hyperliquid]\naccounts = [\"acct_s2\"]\n").unwrap();
        assert!(super::books_from_of(Some(&none)).unwrap().is_empty());
        let bad: toml::Table =
            toml::from_str("[hyperliquid]\naccounts = [\"a\"]\nbooks_from_ms = \"x\"\n").unwrap();
        assert!(super::books_from_of(Some(&bad)).is_err());
    }

    #[test]
    fn shared_accounts_and_clients_are_read_per_venue() {
        let table: toml::Table = toml::from_str(
            r#"
[hyperliquid]
network = "mainnet"
accounts = ["acct_s1"]
shared = ["acct"]

[hyperliquid.clients.mcp]
accounts = ["acct"]
order_usd = "1000"
instrument_usd = "5000"
price_band_pct = "2.5"
orders_per_minute = 10
"#,
        )
        .unwrap();
        let read = super::exec_shared_of(Some(&table)).unwrap();
        let shared = &read["hyperliquid"];
        assert!(shared.is_shared("acct") && !shared.is_shared("acct_s1"));
        let rules = shared.rules("mcp", "acct").unwrap();
        assert_eq!(rules.price_band_pct.to_string(), "2.5");
        assert_eq!(rules.limits.order_usd.unwrap().to_string(), "1000");
        // The algo accounts are still the algo accounts alone.
        let algo = super::exec_accounts_of(Some(&table)).unwrap();
        assert!(algo["hyperliquid"].contains("acct_s1"));
        assert!(!algo["hyperliquid"].contains("acct"));
        // Neither key: no shared account, as before the keys existed.
        let before: toml::Table =
            toml::from_str("[hyperliquid]\naccounts = [\"acct_s1\"]\n").unwrap();
        assert_eq!(
            super::exec_shared_of(Some(&before)).unwrap()["hyperliquid"],
            galata_wire::shared::Shared::default()
        );
        assert!(super::exec_shared_of(None).unwrap().is_empty());
    }

    #[test]
    fn a_malformed_limit_refuses_the_start_naming_it() {
        let doc = |limit: &str| -> toml::Table {
            toml::from_str(&format!(
                "[hyperliquid]\naccounts = []\nshared = [\"acct\"]\n\
                 [hyperliquid.clients.mcp]\naccounts = [\"acct\"]\n{limit}\n\
                 instrument_usd = \"5000\"\nprice_band_pct = 5\norders_per_minute = 10\n"
            ))
            .unwrap()
        };
        let e = super::exec_shared_of(Some(&doc("order_usd = \"1e\""))).unwrap_err();
        assert!(e.contains("order_usd") && e.contains("1e"), "{e}");
        assert!(e.contains("[exec.hyperliquid.clients.mcp]"), "{e}");
        // Money is text: a number is refused where the table is read.
        let e = super::exec_shared_of(Some(&doc("order_usd = 1000"))).unwrap_err();
        assert!(e.contains("[exec.hyperliquid.clients]"), "{e}");
        // A limit left out loads: each order is then refused, naming it.
        assert!(super::exec_shared_of(Some(&doc(""))).is_ok());
        let both: toml::Table =
            toml::from_str("[hyperliquid]\naccounts = [\"acct_s1\"]\nshared = [\"acct_s1\"]\n")
                .unwrap();
        let e = super::exec_shared_of(Some(&both)).unwrap_err();
        assert!(e.contains("`acct_s1` under both"), "{e}");
    }

    use super::*;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    /// A route behind the token, answering with the client it was served to.
    fn probe() -> Router {
        Router::new().route(
            "/v1/probe",
            get(
                |axum::Extension(client): axum::Extension<access::Client>| async move {
                    client.0.to_string()
                },
            ),
        )
    }

    async fn ask(path: &str, token: Option<&str>) -> (StatusCode, String) {
        let app = app(access::tests::stand_in(), probe());
        let mut request = Request::get(path);
        if let Some(token) = token {
            request = request.header("Authorization", format!("Bearer {token}"));
        }
        let response = app
            .oneshot(request.body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        (status, String::from_utf8(body.to_vec()).unwrap())
    }

    #[tokio::test]
    async fn no_token_and_an_unknown_token_are_refused_alike_naming_no_client() {
        let none = ask("/v1/probe", None).await;
        let unknown = ask("/v1/probe", Some("not-a-token-anybody-was-issued")).await;
        assert_eq!(none.0, StatusCode::UNAUTHORIZED);
        assert_eq!(none, unknown, "the same refusal, whatever was presented");
        for client in access::CLIENTS {
            assert!(!none.1.contains(client), "{}", none.1);
        }
    }

    #[tokio::test]
    async fn a_known_token_is_served_and_named_to_the_handler() {
        assert_eq!(
            ask("/v1/probe", Some("stand-in-token-for-operator")).await,
            (StatusCode::OK, "operator".to_string())
        );
    }

    #[tokio::test]
    async fn the_tape_route_answers_arrow_behind_the_token() {
        let root = tempfile::tempdir().unwrap();
        let markets = Arc::new(Markets::over(root.path().to_path_buf()));
        let app = app(access::tests::stand_in(), routes(markets));
        let path = "/v1/tape/funding?venue=hyperliquid&ticker=BTC&from=0&to=3600000000";
        let refused = app
            .clone()
            .oneshot(Request::get(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(refused.status(), StatusCode::UNAUTHORIZED);
        let served = app
            .oneshot(
                Request::get(path)
                    .header("Authorization", "Bearer stand-in-token-for-operator")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(served.status(), StatusCode::OK);
        assert_eq!(served.headers()["content-type"], history::ARROW_STREAM);
    }

    async fn tape_as(format: &str) -> axum::response::Response {
        let root = tempfile::tempdir().unwrap();
        let markets = Arc::new(Markets::over(root.path().to_path_buf()));
        let path = format!(
            "/v1/tape/funding?venue=hyperliquid&ticker=BTC&from=0&to=3600000000&format={format}"
        );
        app(access::tests::stand_in(), routes(markets))
            .oneshot(
                Request::get(path)
                    .header("Authorization", "Bearer stand-in-token-for-operator")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn the_tape_route_answers_json_when_asked() {
        let served = tape_as("json").await;
        assert_eq!(served.status(), StatusCode::OK);
        assert_eq!(served.headers()["content-type"], "application/json");
        let body = axum::body::to_bytes(served.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["kind"], "funding");
        assert_eq!(json["rows"], serde_json::json!([]));
        assert!(json["bound"].is_null());

        let arrow = tape_as("arrow").await;
        assert_eq!(arrow.headers()["content-type"], history::ARROW_STREAM);
    }

    #[tokio::test]
    async fn the_tape_route_refuses_a_format_it_does_not_offer() {
        let refused = tape_as("csv").await;
        assert_eq!(refused.status(), StatusCode::BAD_REQUEST);
        let body = axum::body::to_bytes(refused.into_body(), usize::MAX)
            .await
            .unwrap();
        let said = String::from_utf8_lossy(&body);
        assert!(
            said.contains("json") && said.contains("Arrow IPC"),
            "{said}"
        );
    }

    #[tokio::test]
    async fn the_static_clients_are_served_alike_with_and_without_algos() {
        // add-algo-runner, algo-deployment: an algo is added with no change to
        // galata-markets' start, and the static clients see no difference.
        let ask_as = |markets: Shared, token: &'static str| async move {
            let app = service(access::tests::stand_in(), markets).merge(Router::new());
            let response = app
                .oneshot(
                    Request::get("/v1/venues")
                        .header("Authorization", format!("Bearer {token}"))
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            response.status()
        };
        let root = tempfile::tempdir().unwrap();
        let without = Arc::new(Markets::over(root.path().to_path_buf()));
        let with = Markets::over(root.path().to_path_buf());
        with.algos.take(
            "a1",
            Some(algos::Record {
                strategy: "s1".into(),
                venue: "paper".into(),
                alias: "p1".into(),
                number: Some(1),
                limits: None,
                token_sha256: algos::digest(b"algo-token-a1"),
                scope: Vec::new(),
                enabled: false,
                paused: false,
                params: Default::default(),
                changed_by: "operator".into(),
                changed_at: 0,
            }),
        );
        let with = Arc::new(with);
        for token in ["stand-in-token-for-operator", "stand-in-token-for-watcher"] {
            assert_eq!(ask_as(without.clone(), token).await, StatusCode::OK);
            assert_eq!(ask_as(with.clone(), token).await, StatusCode::OK);
        }
        assert_eq!(
            ask_as(without.clone(), "algo-token-a1").await,
            StatusCode::UNAUTHORIZED,
            "no record, no algo"
        );
        assert_eq!(
            ask_as(with.clone(), "algo-token-a1").await,
            StatusCode::OK,
            "its record makes the token algo:a1, with no restart"
        );
    }

    fn nothing_forwarded() -> Arc<forward::Forwarding> {
        Arc::new(forward::Forwarding::from_config(None, &forward::tests::held(&[])).unwrap())
    }

    /// A stand-in for the watcher or the voice service, on a port of its own.
    /// It takes one token, and answers what it was asked with.
    async fn upstream() -> std::net::SocketAddr {
        use axum::http::HeaderMap;
        use axum::response::{IntoResponse, Response};
        use axum::routing::{get, put};
        async fn told(headers: HeaderMap, uri: axum::http::Uri, body: String) -> Response {
            if headers.get("authorization").and_then(|v| v.to_str().ok())
                != Some("Bearer the-upstream-token")
            {
                return StatusCode::UNAUTHORIZED.into_response();
            }
            let names: Vec<&str> = headers.keys().map(|k| k.as_str()).collect();
            (
                [("etag", "\"7\""), ("set-cookie", "kept=by-the-upstream")],
                axum::Json(serde_json::json!({
                    "path": uri.path(),
                    "query": uri.query(),
                    "headers": names,
                    "if_match": headers.get("if-match").and_then(|v| v.to_str().ok()),
                    "body": body,
                })),
            )
                .into_response()
        }
        let app = Router::new()
            .route("/config", get(told).put(told))
            .route("/alerts", get(told))
            .route(
                "/stale",
                put(|| async { (StatusCode::PRECONDITION_FAILED, [("etag", "\"9\"")]) }),
            )
            // A clip, sent in two parts with a pause between them.
            .route(
                "/clips/{seq}",
                get(|| async {
                    let parts = futures_util::stream::unfold(0u8, |sent| async move {
                        match sent {
                            0 => Some((Ok::<_, std::io::Error>("first,"), 1)),
                            1 => {
                                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                                Some((Ok("second"), 2))
                            }
                            _ => None,
                        }
                    });
                    ([("content-type", "audio/mp4")], Body::from_stream(parts))
                }),
            )
            // One that takes the request and never answers.
            .route(
                "/held",
                get(|| async {
                    tokio::time::sleep(std::time::Duration::from_secs(600)).await;
                    StatusCode::OK
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        addr
    }

    /// Forwarding to `watcher` and `voice`, each with `token`.
    fn forwarding_to(
        watcher: Option<std::net::SocketAddr>,
        voice: Option<std::net::SocketAddr>,
        token: &str,
    ) -> Arc<forward::Forwarding> {
        let mut text = String::from("[forward]\n");
        if let Some(addr) = watcher {
            text.push_str(&format!("watcher = \"http://{addr}\"\n"));
        }
        if let Some(addr) = voice {
            text.push_str(&format!("voice = \"http://{addr}\"\n"));
        }
        let table: toml::Table = toml::from_str(&text).unwrap();
        Arc::new(
            forward::Forwarding::from_config(
                Some(&table),
                &forward::tests::held(&[
                    (forward::WATCHER_TOKEN, token),
                    (forward::VOICE_TOKEN, token),
                ]),
            )
            .unwrap(),
        )
    }

    /// One request through the admitted listener as the owner's device, with
    /// `forwarding` behind it.
    async fn ask_forwarded(
        forwarding: Arc<forward::Forwarding>,
        request: axum::http::request::Builder,
        body: &'static str,
    ) -> (StatusCode, axum::http::HeaderMap, String) {
        let root = tempfile::tempdir().unwrap();
        let markets: Shared = Arc::new(Markets::over(root.path().to_path_buf()));
        let mut request = request.body(Body::from(body)).unwrap();
        for (name, value) in admit::tests::through_serve(Some(admit::tests::OWNER)).iter() {
            request.headers_mut().insert(name, value.clone());
        }
        let app = admitted_service(
            Arc::new(admit::tests::stand_in()),
            &admit::Environment::default(),
            forwarding,
            markets,
        );
        let response = app.oneshot(request).await.unwrap();
        let status = response.status();
        let headers = response.headers().clone();
        let body = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap();
        (status, headers, String::from_utf8_lossy(&body).into_owned())
    }

    #[tokio::test]
    async fn the_desk_reads_its_grants_and_a_resume_it_is_told_it_lacks_is_refused() {
        let markets = grants::tests::markets_naming_desk(true);
        let (status, body) = ask_admitted(
            markets.clone(),
            Request::get("/v1/grants"),
            Some(admit::tests::OWNER),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let answer: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(answer["client"], "desk");
        assert_eq!(answer["execution"]["resume"], false);
        // The route agrees: a resume from the desk is refused as forbidden.
        let (status, _) = ask_admitted(
            markets,
            Request::post("/v1/exec/hyperliquid/acct/resume"),
            Some(admit::tests::OWNER),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn the_grants_are_refused_without_an_admitted_login_and_absent_on_the_token_port() {
        let markets = grants::tests::markets_naming_desk(true);
        let (status, body) = ask_admitted(markets.clone(), Request::get("/v1/grants"), None).await;
        assert_ne!(status, StatusCode::OK);
        assert!(!body.contains("real_orders"), "{body}");
        // The token port has no such route, whatever the token.
        let response = service(access::tests::stand_in(), markets)
            .oneshot(
                Request::get("/v1/grants")
                    .header("Authorization", "Bearer stand-in-token-for-operator")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn the_desk_reads_the_watcher_with_no_token_of_its_own() {
        let forwarding = forwarding_to(Some(upstream().await), None, "the-upstream-token");
        let (status, headers, body) = ask_forwarded(
            forwarding,
            Request::get("/v1/watcher/alerts?since=5").header("cookie", "the-desk's"),
            "",
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let told: serde_json::Value = serde_json::from_str(&body).unwrap();
        // The path after the prefix and the query, as asked.
        assert_eq!(told["path"], "/alerts");
        assert_eq!(told["query"], "since=5");
        // Nothing of who asked reaches the upstream: no login, no address
        // Serve stated, no cookie.
        let passed: Vec<&str> = told["headers"]
            .as_array()
            .unwrap()
            .iter()
            .map(|h| h.as_str().unwrap())
            .collect();
        for kept in [
            "tailscale-user-login",
            "x-forwarded-for",
            "x-forwarded-host",
            "cookie",
        ] {
            assert!(!passed.contains(&kept), "{kept} was passed on: {passed:?}");
        }
        // The version comes back; what else the upstream set does not.
        assert_eq!(headers.get("etag").unwrap(), "\"7\"");
        assert!(headers.get("set-cookie").is_none());
    }

    #[tokio::test]
    async fn a_write_carries_its_body_and_the_version_it_is_against() {
        let forwarding = forwarding_to(Some(upstream().await), None, "the-upstream-token");
        let (status, _, body) = ask_forwarded(
            forwarding.clone(),
            Request::put("/v1/watcher/config")
                .header("if-match", "\"6\"")
                .header("content-type", "application/json"),
            "{\"quiet\":true}",
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let told: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(told["if_match"], "\"6\"");
        assert_eq!(told["body"], "{\"quiet\":true}");
        // An upstream's own refusal is handed back as it came, version and all.
        let (status, headers, _) =
            ask_forwarded(forwarding.clone(), Request::put("/v1/watcher/stale"), "{}").await;
        assert_eq!(status, StatusCode::PRECONDITION_FAILED);
        assert_eq!(headers.get("etag").unwrap(), "\"9\"");
        // A method neither service takes is not passed on.
        let (status, _, _) =
            ask_forwarded(forwarding, Request::delete("/v1/watcher/config"), "").await;
        assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
    }

    #[tokio::test]
    async fn an_answer_sent_in_parts_arrives_whole_and_as_what_it_is() {
        let forwarding = forwarding_to(None, Some(upstream().await), "the-upstream-token");
        let (status, headers, body) =
            ask_forwarded(forwarding, Request::get("/v1/voice/clips/12"), "").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(headers.get("content-type").unwrap(), "audio/mp4");
        assert_eq!(body, "first,second");
    }

    #[tokio::test]
    async fn a_service_that_is_away_or_not_configured_is_named() {
        // Nothing listens where the voice service is said to be.
        let gone = {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            listener.local_addr().unwrap()
        };
        let forwarding = forwarding_to(None, Some(gone), "the-upstream-token");
        let (status, _, body) =
            ask_forwarded(forwarding.clone(), Request::get("/v1/voice/clips/1"), "").await;
        assert_eq!(status, StatusCode::BAD_GATEWAY);
        assert!(
            body.contains("the voice service is not answering"),
            "{body}"
        );
        // The watcher has no address here.
        let (status, _, body) =
            ask_forwarded(forwarding, Request::get("/v1/watcher/config"), "").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(body.contains("the watcher is not configured"), "{body}");
        // An upstream that refuses galata-markets' token: said as that, never
        // as the desk being unauthorised.
        let forwarding = forwarding_to(Some(upstream().await), None, "another-token");
        let (status, _, body) =
            ask_forwarded(forwarding, Request::get("/v1/watcher/config"), "").await;
        assert_eq!(status, StatusCode::BAD_GATEWAY);
        assert!(body.contains("refused galata-markets' token"), "{body}");
    }

    #[tokio::test]
    async fn the_token_port_forwards_for_no_one() {
        let root = tempfile::tempdir().unwrap();
        let markets: Shared = Arc::new(Markets::over(root.path().to_path_buf()));
        for (client, path) in [
            ("controlboard", "/v1/watcher/config"),
            ("operator", "/v1/voice/feed"),
            ("mcp", "/v1/watcher/alerts"),
        ] {
            let response = service(access::tests::stand_in(), markets.clone())
                .oneshot(
                    Request::get(path)
                        .header(
                            "Authorization",
                            format!("Bearer stand-in-token-for-{client}"),
                        )
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::NOT_FOUND, "{client} {path}");
        }
    }

    #[tokio::test]
    async fn an_upstream_that_holds_a_request_does_not_hold_galata_markets() {
        let forwarding = forwarding_to(Some(upstream().await), None, "the-upstream-token");
        let root = tempfile::tempdir().unwrap();
        let markets: Shared = Arc::new(Markets::over(root.path().to_path_buf()));
        let app = admitted_service(
            Arc::new(admit::tests::stand_in()),
            &admit::Environment::default(),
            forwarding,
            markets,
        );
        let through = |path: &str| {
            let mut request = Request::get(path).body(Body::empty()).unwrap();
            for (name, value) in admit::tests::through_serve(Some(admit::tests::OWNER)).iter() {
                request.headers_mut().insert(name, value.clone());
            }
            request
        };
        // A request the watcher never answers, left waiting.
        let held = tokio::spawn(app.clone().oneshot(through("/v1/watcher/held")));
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        // galata-markets' own routes answer meanwhile, at once.
        let began = std::time::Instant::now();
        for _ in 0..20 {
            let response = app.clone().oneshot(through("/v1/venues")).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
        }
        assert!(
            began.elapsed() < std::time::Duration::from_secs(1),
            "twenty reads took {:?} beside a held upstream",
            began.elapsed()
        );
        assert!(!held.is_finished(), "the held request answered");
        held.abort();
    }

    /// One request to the admitted listener, as Serve forwards it from a
    /// device signed in as `login`, with whatever else `more` adds.
    async fn ask_admitted(
        markets: Shared,
        request: axum::http::request::Builder,
        login: Option<&str>,
    ) -> (StatusCode, String) {
        let mut request = request.body(Body::empty()).unwrap();
        for (name, value) in admit::tests::through_serve(login).iter() {
            if !request.headers().contains_key(name) {
                request.headers_mut().insert(name, value.clone());
            }
        }
        let app = admitted_service(
            Arc::new(admit::tests::stand_in()),
            &admit::Environment {
                name: Some("development".into()),
                trades_real_accounts: false,
            },
            nothing_forwarded(),
            markets,
        );
        let response = app.oneshot(request).await.unwrap();
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap();
        (status, String::from_utf8_lossy(&body).into_owned())
    }

    #[test]
    fn the_markets_table_holds_the_admitted_listener_and_the_environment() {
        // settings_of refuses a key it does not know; the two tables are
        // read by admit's own strict readers, and a wrong key inside one is
        // refused there.
        let table: toml::Table = toml::from_str(
            "algo_orders_per_minute = 60\n\
             [environment]\nname = \"development\"\n\
             [admitted]\nlisten = \"0.0.0.0:9000\"\naddress = \"host.example.ts.net:8443\"\n\
             logins = [\"owner@example.com\"]\n",
        )
        .unwrap();
        assert!(settings_of(Some(&table)).is_ok());
        assert!(
            admit::Admitted::from_config(Some(&table))
                .unwrap()
                .is_some()
        );
        assert_eq!(
            admit::Environment::from_config(Some(&table), None)
                .unwrap()
                .name
                .as_deref(),
            Some("development")
        );
        let unknown: toml::Table = toml::from_str("admited = 1\n").unwrap();
        assert!(settings_of(Some(&unknown)).unwrap_err().contains("admited"));
    }

    #[tokio::test]
    async fn an_admitted_login_is_served_the_same_routes_with_no_token() {
        let root = tempfile::tempdir().unwrap();
        let markets: Shared = Arc::new(Markets::over(root.path().to_path_buf()));
        let (status, body) = ask_admitted(
            markets.clone(),
            Request::get("/v1/venues"),
            Some(admit::tests::OWNER),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        // The same question on the token port, with a token.
        let by_token = service(access::tests::stand_in(), markets.clone())
            .oneshot(
                Request::get("/v1/venues")
                    .header("Authorization", "Bearer stand-in-token-for-operator")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let by_token = axum::body::to_bytes(by_token.into_body(), 1 << 20)
            .await
            .unwrap();
        assert_eq!(body.as_bytes(), &by_token[..]);
        // And it is served as desk: a route only an order client reaches
        // does not turn it away as it turns the watcher away.
        let (status, body) = ask_admitted(
            markets,
            Request::get("/v1/exec/hyperliquid/acct/orders"),
            Some(admit::tests::OWNER),
        )
        .await;
        assert_ne!(status, StatusCode::UNAUTHORIZED, "{body}");
        assert_ne!(status, StatusCode::FORBIDDEN, "{body}");
    }

    #[tokio::test]
    async fn the_admitted_listener_refuses_every_other_caller() {
        let root = tempfile::tempdir().unwrap();
        let markets: Shared = Arc::new(Markets::over(root.path().to_path_buf()));
        // A tagged device, and another user's.
        for (login, says) in [
            (None, "no login"),
            (Some("other@example.com"), "not admitted"),
        ] {
            let (status, body) =
                ask_admitted(markets.clone(), Request::get("/v1/venues"), login).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
            assert!(body.contains(says), "{body}");
            assert!(!body.contains(admit::tests::OWNER), "{body}");
        }
        // A token, from an admitted login.
        let (status, body) = ask_admitted(
            markets.clone(),
            Request::get("/v1/venues")
                .header("Authorization", "Bearer stand-in-token-for-operator"),
            Some(admit::tests::OWNER),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
        assert!(body.contains("a token is not taken here"), "{body}");
        // The deployment's health findings too: only /health is open.
        let (status, _) = ask_admitted(markets.clone(), Request::get("/v1/health"), None).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        // Straight to the listener, with the login header written by hand.
        let app = admitted_service(
            Arc::new(admit::tests::stand_in()),
            &admit::Environment::default(),
            nothing_forwarded(),
            markets,
        );
        let response = app
            .oneshot(
                Request::get("/v1/venues")
                    .header("host", admit::tests::ADDRESS)
                    .header("tailscale-user-login", admit::tests::OWNER)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn the_admitted_health_check_states_the_environment_to_anyone() {
        let root = tempfile::tempdir().unwrap();
        let markets: Shared = Arc::new(Markets::over(root.path().to_path_buf()));
        // A tagged device, before any admission.
        let (status, body) = ask_admitted(markets.clone(), Request::get("/health"), None).await;
        assert_eq!(status, StatusCode::OK);
        let stated: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(
            stated,
            serde_json::json!({
                "service": "galata-markets",
                "environment": "development",
                "trades_real_accounts": false,
            })
        );
        // The token port's health check is what it was.
        let response = service(access::tests::stand_in(), markets)
            .oneshot(Request::get("/health").body(Body::empty()).unwrap())
            .await
            .unwrap();
        let body = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap();
        assert_eq!(&body[..], b"ok\n");
    }

    #[tokio::test]
    async fn the_token_port_reads_no_login() {
        let root = tempfile::tempdir().unwrap();
        let markets: Shared = Arc::new(Markets::over(root.path().to_path_buf()));
        let ask = |request: axum::http::request::Builder| {
            let markets = markets.clone();
            async move {
                let mut request = request.body(Body::empty()).unwrap();
                for (name, value) in admit::tests::through_serve(Some(admit::tests::OWNER)).iter() {
                    request.headers_mut().insert(name, value.clone());
                }
                service(access::tests::stand_in(), markets)
                    .oneshot(request)
                    .await
                    .unwrap()
                    .status()
            }
        };
        // The owner's login and no token: unauthorised, as with no header.
        assert_eq!(
            ask(Request::get("/v1/venues")).await,
            StatusCode::UNAUTHORIZED
        );
        // A token is served as its own client, whatever login is written
        // beside it: the watcher is not granted orders, and the login does
        // not make it the desk.
        assert_eq!(
            ask(Request::get("/v1/venues")
                .header("Authorization", "Bearer stand-in-token-for-watcher"))
            .await,
            StatusCode::OK
        );
        assert_eq!(
            ask(Request::get("/v1/exec/hyperliquid/acct/orders")
                .header("Authorization", "Bearer stand-in-token-for-watcher"))
            .await,
            StatusCode::FORBIDDEN
        );
    }

    #[tokio::test]
    async fn the_newest_signals_are_answered_from_memory_to_any_token() {
        use signals::tests::{Given, commit};
        const DAY: i64 = 86_400_000_000;
        let root = tempfile::tempdir().unwrap();
        let now = now_micros();
        let pair = |value: f64, asof: i64| Given {
            signal: "varcov",
            horizon: "1d",
            measure: "correlation",
            ticker_i: "BTC",
            ticker_j: Some("ETH"),
            value: Some(value),
            absent: None,
            asof,
        };
        commit(
            root.path(),
            now - 7_200_000_000,
            "r1",
            &[pair(0.5, now - DAY)],
        );
        commit(
            root.path(),
            now - 3_600_000_000,
            "r2",
            &[pair(0.6, now - DAY)],
        );
        commit(
            root.path(),
            now - 3_600_000_000 + 1,
            "r3",
            &[Given {
                signal: "realvol",
                horizon: "1d",
                measure: "forecast",
                ticker_i: "SOL",
                ticker_j: None,
                value: None,
                absent: Some("too_few_bars"),
                asof: now - DAY,
            }],
        );
        let markets = Markets::over(root.path().to_path_buf());
        markets.signals.refresh(root.path(), 7, now);
        markets.algos.take(
            "a1",
            Some(algos::Record {
                strategy: "s1".into(),
                venue: "paper".into(),
                alias: "p1".into(),
                number: Some(1),
                limits: None,
                token_sha256: algos::digest(b"algo-token-a1"),
                scope: Vec::new(),
                enabled: false,
                paused: false,
                params: Default::default(),
                changed_by: "operator".into(),
                changed_at: 0,
            }),
        );
        let markets = Arc::new(markets);
        let ask = |path: &'static str, token: Option<&'static str>| {
            let markets = markets.clone();
            async move {
                let app = service(access::tests::stand_in(), markets);
                let mut request = Request::get(path);
                if let Some(token) = token {
                    request = request.header("Authorization", format!("Bearer {token}"));
                }
                let response = app
                    .oneshot(request.body(Body::empty()).unwrap())
                    .await
                    .unwrap();
                let status = response.status();
                let bytes = response.into_body().collect().await.unwrap().to_bytes();
                (
                    status,
                    serde_json::from_slice::<serde_json::Value>(&bytes).unwrap_or_default(),
                )
            }
        };
        let read = markets.signals.files_read();
        let (status, body) = ask(
            "/v1/signals/latest?signal=varcov&horizon=1d",
            Some("algo-token-a1"),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "an algo reads signals: {body}");
        assert_eq!(body["rows"].as_array().unwrap().len(), 1);
        assert_eq!(body["rows"][0]["value"], 0.6, "the later computation");
        assert_eq!(body["rows"][0]["run_id"], "r2");
        let (status, body) = ask(
            "/v1/signals/latest?signal=realvol&horizon=1d&ticker=SOL",
            Some("stand-in-token-for-watcher"),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["rows"][0]["value"], serde_json::Value::Null);
        assert_eq!(body["rows"][0]["absent"], "too_few_bars");
        let (status, body) = ask(
            "/v1/signals/latest?signal=nosuch&horizon=1d",
            Some("stand-in-token-for-operator"),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert!(
            body["error"].as_str().unwrap().contains("nosuch 1d"),
            "{body}"
        );
        let (status, _) = ask("/v1/signals/latest?signal=varcov&horizon=1d", None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_eq!(markets.signals.files_read(), read, "no answer read a file");
    }

    #[tokio::test]
    async fn health_needs_no_token() {
        assert_eq!(
            ask("/health", None).await,
            (StatusCode::OK, "ok\n".to_string())
        );
    }

    #[test]
    fn the_asset_table_is_read_as_galata_risk_reads_it() {
        let table: toml::Table = toml::from_str("aliases = { UBTC = \"BTC\" }").unwrap();
        let assets = assets_of(Some(&table)).unwrap();
        assert_eq!(
            assets.kind("UBTC"),
            galata_book::assets::Kind::Factor("BTC".into())
        );
        assert_eq!(
            assets_of(None).unwrap(),
            galata_book::assets::Assets::default()
        );
    }

    #[test]
    fn the_accounts_on_bookings_are_named_one_by_one_or_by_venue() {
        let bookings = |text: &str| {
            let table: toml::Table = toml::from_str(text).unwrap();
            settings_of(Some(&table)).map(|s| s.bookings)
        };
        let mut markets = Markets::over("tape".into());
        assert!(!markets.on_bookings("paper", "alpha"), "none by default");
        markets.bookings = bookings(r#"bookings = ["paper/*", "hyperliquid/acct"]"#).unwrap();
        assert!(markets.on_bookings("paper", "alpha"));
        assert!(markets.on_bookings("hyperliquid", "acct"));
        assert!(!markets.on_bookings("hyperliquid", "acct2"));
        assert!(!markets.on_bookings("derive-xyz", "acct"));
        for wrong in [
            r#"bookings = "paper/*""#,
            r#"bookings = ["paper"]"#,
            r#"bookings = ["*/acct"]"#,
            r#"bookings = ["paper/"]"#,
            r#"bookings = [1]"#,
        ] {
            assert!(bookings(wrong).is_err(), "{wrong}");
        }
    }

    #[test]
    fn the_markets_settings_default_and_are_read_strictly() {
        assert_eq!(settings_of(None).unwrap(), Settings::default());
        assert_eq!(Settings::default().algo_orders_per_minute, 60);
        assert_eq!(Settings::default().algo_report_allowance_secs, 30);
        let allowance = |text: &str| {
            let table: toml::Table = toml::from_str(text).unwrap();
            settings_of(Some(&table)).map(|s| s.algo_report_allowance_secs)
        };
        assert_eq!(allowance("algo_report_allowance_secs = 45"), Ok(45));
        assert!(
            allowance("algo_report_allowance_secs = 10").is_err(),
            "no longer than a runner's own interval"
        );
        assert_eq!(Settings::default().signals_lookback_days, 7);
        assert_eq!(Settings::default().signals_refresh_secs, 30);
        let table: toml::Table = toml::from_str(
            "algo_orders_per_minute = 30\nsignals_lookback_days = 3\nsignals_refresh_secs = 10",
        )
        .unwrap();
        let read = settings_of(Some(&table)).unwrap();
        assert_eq!(read.algo_orders_per_minute, 30);
        assert_eq!(read.signals_lookback_days, 3);
        assert_eq!(read.signals_refresh_secs, 10);
        let unknown: toml::Table = toml::from_str("algo_orders = 30").unwrap();
        assert!(
            settings_of(Some(&unknown))
                .unwrap_err()
                .contains("algo_orders")
        );
        let zero: toml::Table = toml::from_str("algo_orders_per_minute = 0").unwrap();
        assert!(
            settings_of(Some(&zero))
                .unwrap_err()
                .contains("whole number")
        );
    }

    #[test]
    fn a_malformed_asset_table_stops_the_start_naming_it() {
        let table: toml::Table = toml::from_str("stables = []").unwrap();
        let why = assets_of(Some(&table)).unwrap_err();
        assert!(why.starts_with("[risk_assets]"), "{why}");
    }
}
