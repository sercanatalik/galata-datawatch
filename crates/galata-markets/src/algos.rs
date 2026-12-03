//! **The algo registry** (`add-algo-runner`, `algo-registry`).
//!
//! ```text
//!   GET    /v1/algos                          every record       account grant
//!   GET    /v1/algos/{name}                   one record         account grant
//!   GET    /v1/algos/{name}/changes           its changes        account grant
//!   PUT    /v1/algos/{name}  {strategy, alias, token_sha256}     operator, while disabled
//!   DELETE /v1/algos/{name}                                      operator, while disabled
//!   POST   /v1/algos/{name}/enable                               controlboard, operator
//!   POST   /v1/algos/{name}/disable   -> {cancelled: n}          controlboard, operator
//! ```
//!
//! **One record per algo** in the `ALGOS` bucket: the strategy it trades
//! under, the paper account it trades on, the SHA-256 of its galata-markets
//! token, and whether it is enabled. A strategy, an account and a digest each
//! belong to one algo. A new record is disabled.
//!
//! **Every change is kept** on `algos.changes.<name>` (`ALGO_CHANGES`), never
//! expired, with the record before and after it, who made it and when. No
//! answer and no change carries the digest.
//!
//! **The record is the algo's identity and its switch** (design D4): a
//! request whose token is no static client's is hashed and looked up here,
//! and an algo's order is checked against the record as it stands. The copy
//! held here follows the bucket, and a write made here is applied to it
//! before the write is answered, so a disable holds from the moment it is
//! answered even if the watch lags.
//!
//! **Disabling cancels the algo's resting orders** in the same request and
//! closes nothing (design D3): the flag is written first, so an order racing
//! the disable is refused, then each open order of the account placed under
//! the algo's strategy is cancelled through the paper order stream.

// A refusal here IS the answer, built once and returned once, as in `paper`.
#![allow(clippy::result_large_err)]

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use async_nats::jetstream::{self, consumer::DeliverPolicy, consumer::pull::OrderedConfig, kv};
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Extension, Json, Router};
use futures_util::StreamExt;
use galata_broker::streams::{ALGO_CHANGES_STREAM, ALGOS_BUCKET, algo_changes_subject};
use galata_wire::paper::Command;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::Shared;
use crate::access::{AccountGrant, Client, require_account_grant};
use crate::accounts::{self, PAPER};

/// The prefix an algo's client name carries: `algo:<name>`.
pub const CLIENT_PREFIX: &str = "algo:";

/// The clients that create, change and delete records.
pub const RECORD_CLIENTS: [&str; 1] = ["operator"];

/// The clients that enable and disable an algo.
pub const SWITCH_CLIENTS: [&str; 2] = ["controlboard", "operator"];

/// The longest name an algo may have: its order ids are
/// `<name>-<run>-<seq>`, and a galata token is at most 64 characters.
pub const NAME_MAX: usize = 40;

/// The default of `[markets] algo_orders_per_minute` (design D10).
/// **Proposed until a real algo's rate is seen.**
pub const ORDERS_PER_MINUTE: u32 = 60;

const MINUTE_MICROS: i64 = 60_000_000;

/// **One instrument an algo may trade** (`add-algo-scope`, design D2): the
/// venue and galata's ticker a paper order names, and the dex where the venue
/// has more than one. The dex only tells the watchlist where to list it; an
/// order is matched on venue and ticker, as paper trading names instruments.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ScopeEntry {
    /// The venue.
    pub venue: String,
    /// galata's ticker.
    pub ticker: String,
    /// The dex, where the venue has more than one and it is not the main.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dex: Option<String>,
}

impl ScopeEntry {
    /// `<venue>:<ticker>`, as a refusal names it.
    pub fn label(&self) -> String {
        format!("{}:{}", self.venue, self.ticker)
    }
}

/// A scope as it is stored: sorted, each entry once, so equal scopes compare
/// equal.
pub fn normalised(mut scope: Vec<ScopeEntry>) -> Vec<ScopeEntry> {
    scope.sort();
    scope.dedup();
    scope
}

/// One algo's record, as the bucket holds it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Record {
    /// The strategy every order it places is under.
    pub strategy: String,
    /// The paper account it trades on, by alias.
    pub alias: String,
    /// The SHA-256 of its galata-markets token, lowercase hex.
    pub token_sha256: String,
    /// The instruments it may trade, possibly none. A record kept before
    /// scopes existed reads as having none.
    #[serde(default)]
    pub scope: Vec<ScopeEntry>,
    /// Whether it may trade.
    pub enabled: bool,
    /// The client that made the last change.
    pub changed_by: String,
    /// When, in micros since the epoch.
    pub changed_at: i64,
}

impl Record {
    /// What an answer or a change shows of it: never the digest.
    pub fn view(&self, name: &str) -> Value {
        json!({
            "name": name,
            "strategy": self.strategy,
            "alias": self.alias,
            "scope": self.scope,
            "enabled": self.enabled,
            "changed_by": self.changed_by,
            "changed_at": self.changed_at,
        })
    }
}

/// The client name of an algo: `algo:<name>`.
pub fn client_name(name: &str) -> String {
    format!("{CLIENT_PREFIX}{name}")
}

/// The algo a client is, where it is one.
pub fn algo_of(client: &Client) -> Option<&str> {
    client.name().strip_prefix(CLIENT_PREFIX)
}

/// The lowercase hex SHA-256 of a presented token.
pub fn digest(token: &[u8]) -> String {
    let mut out = String::with_capacity(64);
    for byte in Sha256::digest(token) {
        out.push_str(&format!("{byte:02x}"));
    }
    out
}

/// What the registry holds, and how well it follows the bucket.
#[derive(Debug, Default)]
struct Held {
    records: BTreeMap<String, Record>,
    /// Whether the watch has read the bucket through and follows it.
    following: bool,
    /// Since when that has been so; `None` before the watch first started.
    since_micros: Option<i64>,
    /// Each algo's placements and amendments in the last minute.
    rates: HashMap<String, VecDeque<i64>>,
}

/// **The registry's copy**, shared by every handler and the token check.
#[derive(Debug, Clone, Default)]
pub struct Registry {
    state: Arc<RwLock<Held>>,
    /// One write at a time, so uniqueness is checked against what is written.
    write: Arc<tokio::sync::Mutex<()>>,
}

impl Registry {
    fn read(&self) -> std::sync::RwLockReadGuard<'_, Held> {
        self.state.read().unwrap_or_else(|p| p.into_inner())
    }

    fn write_state(&self) -> std::sync::RwLockWriteGuard<'_, Held> {
        self.state.write().unwrap_or_else(|p| p.into_inner())
    }

    /// One algo's record.
    pub fn record(&self, name: &str) -> Option<Record> {
        self.read().records.get(name).cloned()
    }

    /// Every record, by name.
    pub fn all(&self) -> BTreeMap<String, Record> {
        self.read().records.clone()
    }

    /// Take one record as it now stands, or its removal.
    pub fn take(&self, name: &str, record: Option<Record>) {
        let mut state = self.write_state();
        match record {
            Some(record) => {
                state.records.insert(name.to_string(), record);
            }
            None => {
                state.records.remove(name);
                state.rates.remove(name);
            }
        }
    }

    /// **The algo a presented token is**, by its digest, looking at every
    /// record's digest, every byte of each, whether or not one has matched.
    pub fn algo_of_token(&self, presented: &[u8]) -> Option<String> {
        let presented = digest(presented);
        let mut found = None;
        for (name, record) in &self.read().records {
            if same(presented.as_bytes(), record.token_sha256.as_bytes()) {
                found = Some(name.clone());
            }
        }
        found
    }

    /// **Admit one placement or amendment** of `name` at `now`, unless it has
    /// had `limit` in the last minute. Cancels are never counted.
    pub fn admit(&self, name: &str, now: i64, limit: u32) -> bool {
        let mut state = self.write_state();
        let window = state.rates.entry(name.to_string()).or_default();
        while window.front().is_some_and(|t| *t <= now - MINUTE_MICROS) {
            window.pop_front();
        }
        if window.len() >= limit as usize {
            return false;
        }
        window.push_back(now);
        true
    }

    /// How the bucket is followed, for the deployment's health: `None`
    /// before the watch first started.
    pub fn following(&self) -> Option<galata_datawatch::health::AlgoRecords> {
        let state = self.read();
        state
            .since_micros
            .map(|since| galata_datawatch::health::AlgoRecords {
                following: state.following,
                since_micros: since,
            })
    }

    /// Say whether the bucket is followed, as of `now`.
    fn followed(&self, following: bool, now: i64) {
        let mut state = self.write_state();
        if state.since_micros.is_none() || state.following != following {
            state.following = following;
            state.since_micros = Some(now);
        }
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

// ---- following the bucket ------------------------------------------------------

/// **Follow the bucket for good**: every record as it stands, then each
/// change, into `registry`; asked again a second after the watch ends.
pub async fn follow(client: async_nats::Client, registry: Registry) {
    let js = jetstream::new(client);
    let mut said = false;
    registry.followed(false, crate::now_micros());
    loop {
        let watched = watch(&js, &registry).await;
        registry.followed(false, crate::now_micros());
        match watched {
            Ok(()) => said = false,
            Err(error) if !said => {
                tracing::warn!(%error, "the algo records are not being followed; asking again");
                said = true;
            }
            Err(_) => {}
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

async fn watch(js: &jetstream::Context, registry: &Registry) -> Result<(), String> {
    let store = js
        .get_key_value(ALGOS_BUCKET)
        .await
        .map_err(|e| e.to_string())?;
    let mut entries = store
        .watch_with_history(">")
        .await
        .map_err(|e| e.to_string())?;
    // An empty bucket delivers nothing to say it is empty: it is read through
    // once the watch is open and nothing is pending.
    if store
        .status()
        .await
        .map(|s| s.info.state.messages == 0)
        .unwrap_or(false)
    {
        registry.followed(true, crate::now_micros());
    }
    while let Some(entry) = entries.next().await {
        let entry = entry.map_err(|e| e.to_string())?;
        let record = match entry.operation {
            kv::Operation::Put => serde_json::from_slice::<Record>(&entry.value).ok(),
            kv::Operation::Delete | kv::Operation::Purge => None,
        };
        registry.take(&entry.key, record);
        if entry.delta == 0 {
            registry.followed(true, crate::now_micros());
        }
    }
    Ok(())
}

// ---- the routes ------------------------------------------------------------------

/// The routes: reads behind the account grant, writes checked by client.
pub fn routes(markets: Shared, grant: AccountGrant) -> Router {
    let reads = Router::new()
        .route("/v1/algos", get(list_route))
        .route("/v1/algos/{name}/changes", get(changes_route))
        .layer(axum::middleware::from_fn_with_state(
            grant,
            require_account_grant,
        ))
        .with_state(markets.clone());
    let one = Router::new()
        .route(
            "/v1/algos/{name}",
            get(one_route).put(put_route).delete(delete_route),
        )
        .route("/v1/algos/{name}/enable", post(enable_route))
        .route("/v1/algos/{name}/disable", post(disable_route))
        .with_state(markets);
    reads.merge(one).layer(Extension(grant))
}

fn refuse(status: StatusCode, error: impl Into<String>) -> Response {
    (status, Json(json!({ "error": error.into() }))).into_response()
}

fn invalid(error: impl Into<String>) -> Response {
    refuse(StatusCode::UNPROCESSABLE_ENTITY, error)
}

fn forbidden(what: &str) -> Response {
    refuse(
        StatusCode::FORBIDDEN,
        format!("this client is not granted {what}"),
    )
}

/// A galata token: letters, digits, `-` and `_`, at most 64.
fn token(field: &str, value: &str) -> Result<(), Response> {
    let ok = !value.is_empty()
        && value.len() <= 64
        && value
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_');
    if ok {
        Ok(())
    } else {
        Err(invalid(format!(
            "{field} {value:?} is not a token: letters, digits, '-' and '_', at most 64"
        )))
    }
}

/// An algo's name: a token of at most [`NAME_MAX`].
/// **A scope as a record may hold it** (design D2): each entry on a venue
/// that takes paper orders, with a ticker paper trading takes and a dex that
/// is a token; sorted, each once. The first entry that is not refuses it,
/// naming the entry.
pub fn scope_ok(scope: Vec<ScopeEntry>) -> Result<Vec<ScopeEntry>, Response> {
    for entry in &scope {
        if !crate::paper::VENUES.contains(&entry.venue.as_str()) {
            return Err(invalid(format!(
                "the scope's {} is on a venue that takes no paper orders; paper orders are taken \
                 on {}",
                entry.label(),
                crate::paper::VENUES.join(", ")
            )));
        }
        if galata_wire::Ticker::new(entry.ticker.clone()).is_err() {
            return Err(invalid(format!(
                "the scope's {} names a ticker paper trading does not take",
                entry.label()
            )));
        }
        if let Some(dex) = &entry.dex {
            token("the scope's dex", dex)?;
        }
    }
    Ok(normalised(scope))
}

fn name_ok(name: &str) -> Result<(), Response> {
    token("the name", name)?;
    if name.len() > NAME_MAX {
        return Err(invalid(format!(
            "the name {name:?} is longer than {NAME_MAX}: an algo's order ids are \
             <name>-<run>-<seq>, and must stay a token"
        )));
    }
    Ok(())
}

fn granted(list: &[&str], client: &Client) -> bool {
    crate::access::granted(list, client)
}

fn not_recorded(name: &str) -> Response {
    refuse(StatusCode::NOT_FOUND, format!("no algo {name} is recorded"))
}

async fn bucket(markets: &Shared) -> Result<kv::Store, Response> {
    let bus = markets.bus.clone().ok_or_else(|| {
        refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            "galata-markets is not connected to the bus",
        )
    })?;
    jetstream::new(bus)
        .get_key_value(ALGOS_BUCKET)
        .await
        .map_err(|e| {
            refuse(
                StatusCode::SERVICE_UNAVAILABLE,
                format!("the algos bucket: {e}"),
            )
        })
}

/// **Write one record, or remove it**, on the revision the bucket holds,
/// then apply it to the copy here before anything is answered.
async fn store(markets: &Shared, name: &str, record: Option<&Record>) -> Result<(), Response> {
    let bucket = bucket(markets).await?;
    let failed = |e: String| {
        refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            format!("the record of {name} was not written: {e}"),
        )
    };
    let bytes = record.map(|r| serde_json::to_vec(r).expect("serialises"));
    // Kept on the host first: a change not recorded is not made
    // (`add-state-backup`).
    let by = record.map_or("operator", |r| r.changed_by.as_str());
    let seq = crate::state::before(markets, ALGOS_BUCKET, name, bytes.as_deref(), by)
        .map_err(|e| refuse(StatusCode::SERVICE_UNAVAILABLE, e))?;
    let written = async {
        match bytes {
            Some(bytes) => {
                let bytes = axum::body::Bytes::from(bytes);
                let revision = bucket
                    .entry(name)
                    .await
                    .map_err(|e| e.to_string())?
                    .filter(|e| e.operation == kv::Operation::Put)
                    .map(|e| e.revision);
                match revision {
                    Some(r) => bucket
                        .update(name, bytes, r)
                        .await
                        .map(|_| ())
                        .map_err(|e| e.to_string()),
                    None => bucket
                        .put(name, bytes)
                        .await
                        .map(|_| ())
                        .map_err(|e| e.to_string()),
                }
            }
            None => bucket.delete(name).await.map_err(|e| e.to_string()),
        }
    }
    .await;
    if let Err(e) = written {
        crate::state::failed(markets, ALGOS_BUCKET, name, seq, by);
        return Err(failed(e));
    }
    markets.algos.take(name, record.cloned());
    Ok(())
}

/// **Keep one change** on `algos.changes.<name>`, acknowledged by the broker.
#[allow(clippy::too_many_arguments)]
async fn keep_change(
    markets: &Shared,
    name: &str,
    action: &str,
    before: Option<&Record>,
    after: Option<&Record>,
    by: &str,
    at: i64,
    extra: Value,
) -> Result<(), Response> {
    let bus = markets.bus.clone().ok_or_else(|| {
        refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            "galata-markets is not connected to the bus",
        )
    })?;
    let mut change = json!({
        "name": name,
        "action": action,
        "before": before.map(|r| r.view(name)),
        "after": after.map(|r| r.view(name)),
        "by": by,
        "at": at,
    });
    if let (Some(change), Some(extra)) = (change.as_object_mut(), extra.as_object()) {
        for (k, v) in extra {
            change.insert(k.clone(), v.clone());
        }
    }
    let payload = serde_json::to_vec(&change).expect("serialises");
    let stored = async {
        jetstream::new(bus)
            .publish(algo_changes_subject(name), payload.into())
            .await
            .map_err(|e| e.to_string())?
            .await
            .map_err(|e| e.to_string())
    };
    match tokio::time::timeout(Duration::from_secs(5), stored).await {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(e)) => Err(refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            format!("the change to {name} was made and not kept: {e}"),
        )),
        Err(_) => Err(refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            format!("the change to {name} was made and not kept: the broker did not answer"),
        )),
    }
}

/// `GET /v1/algos`.
pub async fn list_route(State(markets): State<Shared>) -> Response {
    let algos: Vec<Value> = markets
        .algos
        .all()
        .iter()
        .map(|(name, record)| record.view(name))
        .collect();
    Json(json!({ "algos": algos })).into_response()
}

/// `GET /v1/algos/{name}`, behind the account grant.
pub async fn one_route(
    State(markets): State<Shared>,
    Extension(grant): Extension<AccountGrant>,
    Extension(client): Extension<Client>,
    Path(name): Path<String>,
) -> Response {
    if !granted(grant.0, &client) {
        return crate::access::not_granted();
    }
    if let Err(r) = name_ok(&name) {
        return r;
    }
    match markets.algos.record(&name) {
        Some(record) => Json(record.view(&name)).into_response(),
        None => not_recorded(&name),
    }
}

/// `GET /v1/algos/{name}/changes`: every change, in order, deleted records'
/// included.
pub async fn changes_route(State(markets): State<Shared>, Path(name): Path<String>) -> Response {
    if let Err(r) = name_ok(&name) {
        return r;
    }
    let Some(bus) = markets.bus.clone() else {
        return refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            "galata-markets is not connected to the bus",
        );
    };
    let read = async {
        let consumer = jetstream::new(bus)
            .get_stream(ALGO_CHANGES_STREAM)
            .await
            .map_err(|e| e.to_string())?
            .create_consumer(OrderedConfig {
                filter_subject: algo_changes_subject(&name),
                deliver_policy: DeliverPolicy::All,
                ..Default::default()
            })
            .await
            .map_err(|e| e.to_string())?;
        let mut pending = consumer.cached_info().num_pending;
        let mut changes = Vec::new();
        if pending == 0 {
            return Ok::<_, String>(changes);
        }
        let mut messages = consumer.messages().await.map_err(|e| e.to_string())?;
        while pending > 0 {
            let Some(message) = messages.next().await else {
                break;
            };
            let message = message.map_err(|e| e.to_string())?;
            if let Ok(change) = serde_json::from_slice::<Value>(&message.payload) {
                changes.push(change);
            }
            pending = message.info().map(|i| i.pending).unwrap_or(0);
        }
        Ok(changes)
    };
    match tokio::time::timeout(Duration::from_secs(10), read).await {
        Ok(Ok(changes)) => Json(json!({ "name": name, "changes": changes })).into_response(),
        Ok(Err(e)) => refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            format!("the changes of {name} could not be read: {e}"),
        ),
        Err(_) => refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            format!("the changes of {name} could not be read in time"),
        ),
    }
}

/// The body of a create or change.
#[derive(Debug, Deserialize)]
pub struct PutBody {
    /// The strategy.
    pub strategy: String,
    /// The paper account's alias.
    pub alias: String,
    /// The SHA-256 of the algo's token, lowercase hex.
    pub token_sha256: String,
    /// The instruments it may trade; none where absent.
    #[serde(default)]
    pub scope: Vec<ScopeEntry>,
}

/// `PUT /v1/algos/{name}`: create a record, disabled, or change a disabled
/// one's strategy, account or digest. The operator's alone.
pub async fn put_route(
    State(markets): State<Shared>,
    Extension(client): Extension<Client>,
    Path(name): Path<String>,
    Json(body): Json<PutBody>,
) -> Response {
    match put(&markets, &client, &name, body).await {
        Ok(r) | Err(r) => r,
    }
}

async fn put(
    markets: &Shared,
    client: &Client,
    name: &str,
    body: PutBody,
) -> Result<Response, Response> {
    if !granted(&RECORD_CLIENTS, client) {
        return Err(forbidden("algo records"));
    }
    name_ok(name)?;
    token("the strategy", &body.strategy)?;
    token("the alias", &body.alias)?;
    let scope = scope_ok(body.scope)?;
    let digest = body.token_sha256.to_ascii_lowercase();
    if digest.len() != 64 || !digest.chars().all(|c| c.is_ascii_hexdigit()) {
        return Err(invalid(
            "token_sha256 must be the token's SHA-256, 64 hex digits",
        ));
    }
    let _one_at_a_time = markets.algos.write.lock().await;
    let records = markets.algos.all();
    let before = records.get(name).cloned();
    if before.as_ref().is_some_and(|r| r.enabled) {
        return Err(refuse(
            StatusCode::CONFLICT,
            format!("{name} is enabled: it must be disabled first"),
        ));
    }
    for (other, record) in records.iter().filter(|(other, _)| *other != name) {
        if record.strategy == body.strategy {
            return Err(refuse(
                StatusCode::CONFLICT,
                format!("the strategy {} is held by {other}", body.strategy),
            ));
        }
        if record.alias == body.alias {
            return Err(refuse(
                StatusCode::CONFLICT,
                format!("paper/{} is held by {other}", body.alias),
            ));
        }
        if same(record.token_sha256.as_bytes(), digest.as_bytes()) {
            return Err(refuse(
                StatusCode::CONFLICT,
                format!("that token's digest is held by {other}"),
            ));
        }
    }
    let epochs = accounts::epochs(markets, &body.alias)
        .await
        .map_err(IntoResponse::into_response)?;
    if epochs.is_empty() {
        return Err(refuse(
            StatusCode::UNPROCESSABLE_ENTITY,
            format!("paper/{} does not exist: create it first", body.alias),
        ));
    }
    // Each instrument of its scope followed before the record is kept
    // (design D3): one the watchlist refuses refuses the change.
    for entry in &scope {
        if crate::paper::follow(
            markets,
            &entry.venue,
            &entry.ticker,
            entry.dex.clone(),
            client.name(),
        )
        .await?
        {
            tracing::info!(
                algo = name,
                instrument = entry.label(),
                "its scope added it to the watchlist"
            );
        }
    }
    let at = crate::now_micros();
    let record = Record {
        strategy: body.strategy,
        alias: body.alias,
        token_sha256: digest,
        scope,
        enabled: false,
        changed_by: client.name().to_string(),
        changed_at: at,
    };
    store(markets, name, Some(&record)).await?;
    let action = if before.is_some() { "change" } else { "create" };
    keep_change(
        markets,
        name,
        action,
        before.as_ref(),
        Some(&record),
        client.name(),
        at,
        json!({}),
    )
    .await?;
    let status = if before.is_some() {
        StatusCode::OK
    } else {
        StatusCode::CREATED
    };
    Ok((status, Json(record.view(name))).into_response())
}

/// `DELETE /v1/algos/{name}`: the operator's alone, while disabled. Its token
/// is refused from then on, and its changes stay readable.
pub async fn delete_route(
    State(markets): State<Shared>,
    Extension(client): Extension<Client>,
    Path(name): Path<String>,
) -> Response {
    let deleted = async {
        if !granted(&RECORD_CLIENTS, &client) {
            return Err(forbidden("algo records"));
        }
        name_ok(&name)?;
        let _one_at_a_time = markets.algos.write.lock().await;
        let before = markets
            .algos
            .record(&name)
            .ok_or_else(|| not_recorded(&name))?;
        if before.enabled {
            return Err(refuse(
                StatusCode::CONFLICT,
                format!("{name} is enabled: it must be disabled first"),
            ));
        }
        store(&markets, &name, None).await?;
        keep_change(
            &markets,
            &name,
            "delete",
            Some(&before),
            None,
            client.name(),
            crate::now_micros(),
            json!({}),
        )
        .await?;
        Ok(Json(json!({ "name": name, "deleted": true })).into_response())
    };
    match deleted.await {
        Ok(r) | Err(r) => r,
    }
}

/// `POST /v1/algos/{name}/enable`.
pub async fn enable_route(
    State(markets): State<Shared>,
    Extension(client): Extension<Client>,
    Path(name): Path<String>,
) -> Response {
    match switch(&markets, &client, &name, true).await {
        Ok(r) | Err(r) => r,
    }
}

/// `POST /v1/algos/{name}/disable`: the flag first, then the algo's resting
/// orders cancelled; nothing closed.
pub async fn disable_route(
    State(markets): State<Shared>,
    Extension(client): Extension<Client>,
    Path(name): Path<String>,
) -> Response {
    match switch(&markets, &client, &name, false).await {
        Ok(r) | Err(r) => r,
    }
}

async fn switch(
    markets: &Shared,
    client: &Client,
    name: &str,
    enable: bool,
) -> Result<Response, Response> {
    if !granted(&SWITCH_CLIENTS, client) {
        return Err(forbidden("algo switches"));
    }
    name_ok(name)?;
    let _one_at_a_time = markets.algos.write.lock().await;
    let before = markets
        .algos
        .record(name)
        .ok_or_else(|| not_recorded(name))?;
    if before.enabled == enable {
        let state = if enable { "enabled" } else { "disabled" };
        return Ok(Json(json!({
            "name": name,
            "enabled": enable,
            "changed": false,
            "note": format!("{name} is already {state}; nothing changed"),
        }))
        .into_response());
    }
    let at = crate::now_micros();
    let after = Record {
        enabled: enable,
        changed_by: client.name().to_string(),
        changed_at: at,
        ..before.clone()
    };
    // The flag first: from here an order of the algo's is refused.
    store(markets, name, Some(&after)).await?;
    if enable {
        keep_change(
            markets,
            name,
            "enable",
            Some(&before),
            Some(&after),
            client.name(),
            at,
            json!({}),
        )
        .await?;
        return Ok(Json(json!({ "name": name, "enabled": true, "changed": true })).into_response());
    }
    let (cancelled, unacknowledged) = cancel_resting(markets, client.name(), &after).await;
    keep_change(
        markets,
        name,
        "disable",
        Some(&before),
        Some(&after),
        client.name(),
        at,
        json!({ "cancelled": cancelled, "unacknowledged": unacknowledged }),
    )
    .await?;
    Ok(Json(json!({
        "name": name,
        "enabled": false,
        "changed": true,
        "cancelled": cancelled,
        "unacknowledged": unacknowledged,
    }))
    .into_response())
}

// ---- an algo's paper orders -------------------------------------------------

/// **What an algo client may do on a paper account** (`paper-orders-api`,
/// "An algo trades only its own account and strategy" and "A disabled
/// algo's orders are refused"): `None` for a client that is no algo; the
/// algo's record where it is recorded, enabled and on this account; and the
/// refusal otherwise, as the record stands now.
pub fn admitted(
    markets: &crate::Markets,
    client: &Client,
    alias: &str,
) -> Result<Option<Record>, Response> {
    let Some(name) = algo_of(client) else {
        return Ok(None);
    };
    let disabled = || {
        refuse(
            StatusCode::FORBIDDEN,
            format!("algo {name} is disabled: nothing it sends is placed"),
        )
    };
    let record = markets.algos.record(name).ok_or_else(disabled)?;
    if !record.enabled {
        return Err(disabled());
    }
    if record.alias != alias {
        return Err(refuse(
            StatusCode::FORBIDDEN,
            format!("algo {name} trades on paper/{} alone", record.alias),
        ));
    }
    Ok(Some(record))
}

/// The strategy an algo's order is placed under: its record's, which an
/// order naming another may not change.
pub fn strategy_of(record: &Record, named: Option<&str>) -> Result<String, Response> {
    match named {
        None => Ok(record.strategy.clone()),
        Some(s) if s == record.strategy => Ok(record.strategy.clone()),
        Some(s) => Err(refuse(
            StatusCode::FORBIDDEN,
            format!(
                "this algo places under the strategy {} alone, not {s}",
                record.strategy
            ),
        )),
    }
}

/// **An algo's placement on an instrument of its scope**, or the refusal
/// `out_of_scope` naming it (`add-algo-scope`, design D4). An empty scope
/// refuses every one.
pub fn in_scope(record: &Record, name: &str, venue: &str, ticker: &str) -> Result<(), Response> {
    if record
        .scope
        .iter()
        .any(|e| e.venue == venue && e.ticker == ticker)
    {
        return Ok(());
    }
    Err(refuse(
        StatusCode::FORBIDDEN,
        format!("out_of_scope: {venue}:{ticker} is not in algo {name}'s scope"),
    ))
}

/// **An amendment of an order whose row names no venue**, by ticker alone:
/// one placed before paper rows named their instrument's venue (design D9).
/// Every newer order is checked by [`in_scope`], venue and ticker.
pub fn ticker_in_scope(record: &Record, name: &str, ticker: &str) -> Result<(), Response> {
    if record.scope.iter().any(|e| e.ticker == ticker) {
        return Ok(());
    }
    Err(refuse(
        StatusCode::FORBIDDEN,
        format!("out_of_scope: {ticker} is not in algo {name}'s scope"),
    ))
}

/// **Count one placement or amendment** of an algo against its rate, or
/// refuse it as `rate_limited` (design D10). Cancels are never counted.
pub fn within_rate(markets: &crate::Markets, client: &Client) -> Result<(), Response> {
    let Some(name) = algo_of(client) else {
        return Ok(());
    };
    let limit = markets.algo_orders_per_minute;
    if markets.algos.admit(name, crate::now_micros(), limit) {
        Ok(())
    } else {
        Err(refuse(
            StatusCode::TOO_MANY_REQUESTS,
            format!(
                "rate_limited: algo {name} has placed or amended {limit} orders in the last                  minute; cancels are not limited"
            ),
        ))
    }
}

/// An order an algo may change or read: one placed under its strategy.
pub fn owns(record: &Record, order: &Value, order_id: &str) -> Result<(), Response> {
    if order["strategy"].as_str() == Some(record.strategy.as_str()) {
        Ok(())
    } else {
        Err(refuse(
            StatusCode::FORBIDDEN,
            format!(
                "order {order_id} was not placed under {}: this algo may not touch it",
                record.strategy
            ),
        ))
    }
}

/// **Cancel each resting order an algo placed** on its account, one cancel
/// each, leaving every other order: an algo's "cancel all". How many the
/// broker stored, and the ids it did not.
pub async fn cancel_own(markets: &Shared, by: &str, record: &Record) -> (usize, Vec<String>) {
    cancel_resting(markets, by, record).await
}

/// The order ids open on an algo's account under its strategy, from the
/// account's newest set of orders.
pub async fn resting(
    markets: &Shared,
    alias: &str,
    strategy: &str,
) -> Result<Vec<String>, Response> {
    let now = accounts::now(markets, PAPER, alias)
        .await
        .map_err(IntoResponse::into_response)?;
    let rows = now["kinds"]["orders"]["rows"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    Ok(rows
        .iter()
        .filter(|row| row["strategy"].as_str() == Some(strategy))
        .filter_map(|row| row["order_id"].as_str().map(str::to_string))
        .collect())
}

/// **Cancel each resting order of the algo**, through the paper order
/// stream: how many the broker stored, and the ids it did not.
async fn cancel_resting(markets: &Shared, by: &str, record: &Record) -> (usize, Vec<String>) {
    let ids = match resting(markets, &record.alias, &record.strategy).await {
        Ok(ids) => ids,
        Err(_) => {
            tracing::warn!(
                alias = record.alias,
                "an algo was disabled and its resting orders could not be read"
            );
            return (0, vec!["<the account's orders could not be read>".into()]);
        }
    };
    let mut cancelled = 0;
    let mut unacknowledged = Vec::new();
    for id in ids {
        let command = Command::Cancel {
            order_id: id.clone(),
        };
        let message_id = format!("{}:cancel:{id}", record.alias);
        match crate::paper::publish(markets, by, &record.alias, &message_id, command).await {
            Ok(_) => cancelled += 1,
            Err(_) => unacknowledged.push(id),
        }
    }
    (cancelled, unacknowledged)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(strategy: &str, alias: &str, token: &str) -> Record {
        Record {
            strategy: strategy.into(),
            alias: alias.into(),
            token_sha256: digest(token.as_bytes()),
            scope: Vec::new(),
            enabled: false,
            changed_by: "operator".into(),
            changed_at: 0,
        }
    }

    #[test]
    fn a_record_without_a_scope_reads_as_empty_and_its_view_lists_one() {
        let old = json!({
            "strategy": "s1", "alias": "p1", "token_sha256": digest(b"t"),
            "enabled": false, "changed_by": "operator", "changed_at": 0,
        });
        let read: Record = serde_json::from_value(old).unwrap();
        assert!(read.scope.is_empty());
        let mut scoped = record("s1", "p1", "t");
        scoped.scope = normalised(vec![
            ScopeEntry {
                venue: "hyperliquid".into(),
                ticker: "HYPE".into(),
                dex: None,
            },
            ScopeEntry {
                venue: "derive-xyz".into(),
                ticker: "HYPE-20261225-40-C".into(),
                dex: None,
            },
            ScopeEntry {
                venue: "hyperliquid".into(),
                ticker: "HYPE".into(),
                dex: None,
            },
        ]);
        assert_eq!(scoped.scope.len(), 2, "a repeated entry is kept once");
        let view = scoped.view("a1");
        assert_eq!(
            view["scope"][1],
            json!({"venue": "hyperliquid", "ticker": "HYPE"})
        );
        assert_eq!(view["scope"][0]["venue"], "derive-xyz");
        assert!(view.get("token_sha256").is_none());
    }

    fn entry(venue: &str, ticker: &str) -> ScopeEntry {
        ScopeEntry {
            venue: venue.into(),
            ticker: ticker.into(),
            dex: None,
        }
    }

    #[test]
    fn a_scope_is_refused_by_its_first_bad_entry_and_may_be_empty() {
        assert_eq!(scope_ok(Vec::new()).unwrap(), Vec::new());
        let refused =
            scope_ok(vec![entry("hyperliquid", "HYPE"), entry("nowhere", "HYPE")]).unwrap_err();
        assert_eq!(refused.status(), StatusCode::UNPROCESSABLE_ENTITY);
        let refused = scope_ok(vec![entry("hyperliquid", "PURR/USDC")]).unwrap_err();
        assert_eq!(refused.status(), StatusCode::UNPROCESSABLE_ENTITY);
        let mut with_dex = entry("hyperliquid", "CL");
        with_dex.dex = Some("x.y".into());
        assert!(scope_ok(vec![with_dex]).is_err(), "a dex is a token");
        let kept = scope_ok(vec![
            entry("hyperliquid", "HYPE"),
            entry("derive-xyz", "HYPE-20261225-40-C"),
            entry("hyperliquid", "HYPE"),
        ])
        .unwrap();
        assert_eq!(kept.len(), 2);
    }

    #[test]
    fn an_order_is_in_scope_by_venue_and_ticker_and_an_empty_scope_takes_none() {
        let mut r = record("s1", "p1", "t");
        assert_eq!(
            in_scope(&r, "a1", "hyperliquid", "HYPE")
                .unwrap_err()
                .status(),
            StatusCode::FORBIDDEN
        );
        r.scope = vec![entry("hyperliquid", "HYPE")];
        assert!(in_scope(&r, "a1", "hyperliquid", "HYPE").is_ok());
        assert!(in_scope(&r, "a1", "hyperliquid", "BTC").is_err());
        assert!(
            in_scope(&r, "a1", "derive-xyz", "HYPE").is_err(),
            "the venue counts"
        );
    }

    #[test]
    fn a_token_is_its_algo_by_digest_and_no_other() {
        let registry = Registry::default();
        registry.take("a1", Some(record("s1", "p1", "token-one")));
        registry.take("a2", Some(record("s2", "p2", "token-two")));
        assert_eq!(registry.algo_of_token(b"token-one").as_deref(), Some("a1"));
        assert_eq!(registry.algo_of_token(b"token-two").as_deref(), Some("a2"));
        assert_eq!(registry.algo_of_token(b"token-on"), None);
        registry.take("a1", None);
        assert_eq!(
            registry.algo_of_token(b"token-one"),
            None,
            "deleted, refused"
        );
    }

    #[test]
    fn a_digest_is_lowercase_hex_sha256() {
        assert_eq!(
            digest(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn no_view_carries_the_digest() {
        let r = record("s1", "p1", "secret-token");
        let shown = r.view("a1").to_string();
        assert!(!shown.contains(&r.token_sha256), "{shown}");
        assert!(!shown.contains("token"), "{shown}");
    }

    #[test]
    fn the_rate_counts_a_rolling_minute_per_algo() {
        let registry = Registry::default();
        let t0 = 1_000 * MINUTE_MICROS;
        for i in 0..3 {
            assert!(registry.admit("a1", t0 + i, 3));
        }
        assert!(
            !registry.admit("a1", t0 + 10, 3),
            "the fourth in the minute"
        );
        assert!(
            registry.admit("a2", t0 + 10, 3),
            "another algo is not slowed"
        );
        assert!(
            registry.admit("a1", t0 + MINUTE_MICROS + 1, 3),
            "a minute on, the first has left the window"
        );
    }

    #[test]
    fn an_algo_client_is_named_with_its_prefix() {
        let client = Client::named(&client_name("a1"));
        assert_eq!(algo_of(&client), Some("a1"));
        assert_eq!(algo_of(&Client::named("operator")), None);
    }
}
