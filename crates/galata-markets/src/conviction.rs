//! **Conviction: a signal a person sets by hand** (`add-telegram-app`,
//! `conviction-signal`).
//!
//! ```text
//!   GET    /v1/conviction                                 every current conviction
//!   PUT    /v1/conviction/{venue}/{dex}/{name}  {value, days?}   set one, desk and telegram
//!   DELETE /v1/conviction/{venue}/{dex}/{name}            remove one, desk and telegram
//!   GET    /v1/conviction/{venue}/{dex}/{name}/history    every change kept, newest last
//! ```
//!
//! A conviction is a value from −1 to +1 in steps of 0.1, on one watched
//! instrument, named as the watchlist names it (`main` is the main dex). It
//! is entered with its time, an expiry (1 day, 1 week or 1 month from then;
//! 1 week when none is asked) and who entered it. **Past its expiry, or
//! removed, there is no conviction**, which is not conviction 0: a reader
//! tells "the owner says neutral" from "the owner said nothing".
//!
//! It is kept in the `CONVICTION` bucket, one key per instrument (its
//! watchlist key), and a removal is a value too, so the bucket's history of
//! a key says who set and removed what, and when. Every change is kept in
//! the state folder first, as the other buckets' are.
//!
//! **It is read as a signal**: `/v1/signals/latest?signal=conviction&horizon=static`
//! answers one row per instrument holding a current conviction, so an algo
//! reads it as it reads any signal ([`signal_rows`]).

// A route's refusal is its answer, as in the crate's other route modules.
#![allow(clippy::result_large_err)]

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, put};
use axum::{Extension, Json, Router};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::Shared;
use crate::access::{Client, granted};

/// **The clients granted conviction writes**: the desk and the Telegram app,
/// for the owner. Reading needs a token alone.
pub const CONVICTION_CLIENTS: [&str; 2] = ["desk", "telegram"];

/// The durations a conviction may be asked to last, in days.
pub const DAYS: [i64; 3] = [1, 7, 30];

/// How long a conviction lasts when no duration is asked: a week.
pub const DEFAULT_DAYS: i64 = 7;

/// The signal and horizon conviction is read under.
pub const SIGNAL: &str = "conviction";
/// See [`SIGNAL`].
pub const HORIZON: &str = "static";

const DAY_MICROS: i64 = 86_400_000_000;

/// **One change of an instrument's conviction**, as the bucket keeps it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Change {
    /// The instrument's watchlist key.
    pub key: String,
    /// Its venue.
    pub venue: String,
    /// Its dex, where not the main one.
    pub dex: Option<String>,
    /// Its name, as the watchlist names it.
    pub name: String,
    /// The value, in tenths' text (`"0.6"`, `"-1.0"`); `None` for a removal.
    pub value: Option<String>,
    /// When it was entered or removed.
    pub at_micros: i64,
    /// When it stops counting; `None` for a removal.
    pub expires_micros: Option<i64>,
    /// The client that made the change.
    pub by: String,
    /// The login it was made for, where a desk or the Telegram app stated one.
    pub login: Option<String>,
}

impl Change {
    /// Whether it is a conviction that counts at `now`.
    pub fn current(&self, now: i64) -> bool {
        self.value.is_some() && self.expires_micros.is_some_and(|e| e > now)
    }

    /// Its value as a number, for the signal row.
    pub fn number(&self) -> Option<f64> {
        let tenths = tenths(self.value.as_deref()?).ok()?;
        Some(f64::from(tenths) / 10.0)
    }
}

/// **A value's tenths**, from −10 to 10: decimal text with at most one
/// fractional digit, signed or not. Anything else is refused, saying why.
pub fn tenths(text: &str) -> Result<i32, String> {
    let refused = || {
        format!(
            "{text:?} is not a conviction: a value from -1 to 1 in steps of 0.1, as text, \
             such as \"0.6\" or \"-1\""
        )
    };
    let (negative, unsigned) = match text.trim().strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text.trim().strip_prefix('+').unwrap_or(text.trim())),
    };
    let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, "0"));
    let digits = |s: &str| !s.is_empty() && s.chars().all(|c| c.is_ascii_digit());
    if !digits(whole) || !digits(fraction) || whole.len() > 2 {
        return Err(refused());
    }
    // One fractional digit, and any more only zeros: `0.60` is 0.6.
    let (tenth, rest) = fraction.split_at(1);
    if rest.chars().any(|c| c != '0') {
        return Err(refused());
    }
    let whole: i32 = whole.parse().map_err(|_| refused())?;
    let value = whole * 10 + tenth.parse::<i32>().map_err(|_| refused())?;
    if value > 10 {
        return Err(refused());
    }
    Ok(if negative { -value } else { value })
}

/// Tenths as the text kept: `6` is `"0.6"`, `-10` is `"-1.0"`.
pub fn text_of(tenths: i32) -> String {
    let sign = if tenths < 0 { "-" } else { "" };
    format!("{sign}{}.{}", tenths.abs() / 10, tenths.abs() % 10)
}

/// The routes.
pub fn routes(markets: Shared) -> Router {
    Router::new()
        .route("/v1/conviction", get(list_route))
        .route(
            "/v1/conviction/{venue}/{dex}/{name}",
            put(set_route).delete(remove_route),
        )
        .route(
            "/v1/conviction/{venue}/{dex}/{name}/history",
            get(history_route),
        )
        .with_state(markets)
}

fn refuse(status: StatusCode, error: impl Into<String>) -> Response {
    (status, Json(json!({ "error": error.into() }))).into_response()
}

fn unavailable(error: impl std::fmt::Display) -> Response {
    refuse(
        StatusCode::SERVICE_UNAVAILABLE,
        format!("conviction could not be read or written: {error}"),
    )
}

async fn bucket(markets: &Shared) -> Result<async_nats::jetstream::kv::Store, Response> {
    let client = markets
        .bus
        .clone()
        .ok_or_else(|| unavailable("galata-markets is not connected to the bus"))?;
    async_nats::jetstream::new(client)
        .get_key_value(galata_broker::streams::CONVICTION_BUCKET)
        .await
        .map_err(unavailable)
}

/// The newest change of every key the bucket holds.
async fn newest(store: &async_nats::jetstream::kv::Store) -> Result<Vec<Change>, Response> {
    let mut keys = store.keys().await.map_err(unavailable)?;
    let mut out = Vec::new();
    while let Some(key) = keys.next().await {
        let key = key.map_err(unavailable)?;
        if let Some(value) = store.get(&key).await.map_err(unavailable)?
            && let Ok(change) = serde_json::from_slice::<Change>(&value)
        {
            out.push(change);
        }
    }
    Ok(out)
}

/// **Every current conviction**, at `now`.
pub async fn current(markets: &Shared, now: i64) -> Result<Vec<Change>, Response> {
    let store = bucket(markets).await?;
    Ok(newest(&store)
        .await?
        .into_iter()
        .filter(|c| c.current(now))
        .collect())
}

/// `GET /v1/conviction`.
pub async fn list_route(State(markets): State<Shared>) -> Response {
    match current(&markets, crate::now_micros()).await {
        Ok(convictions) => Json(json!({ "convictions": convictions })).into_response(),
        Err(refused) => refused,
    }
}

/// What a set asks for.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SetBody {
    /// The value, as text: `"0.6"`, `"-1"`.
    pub value: String,
    /// How long it lasts, in days: 1, 7 or 30; a week when left out.
    pub days: Option<i64>,
}

/// The key and parts of `{venue}/{dex}/{name}`.
fn named(venue: &str, dex: &str, name: &str) -> (String, Option<String>) {
    let dex = (dex != galata_wire::watchlist::MAIN_DEX).then(|| dex.to_string());
    (
        galata_wire::watchlist::key(venue, dex.as_deref(), name),
        dex,
    )
}

fn forbidden() -> Response {
    refuse(
        StatusCode::FORBIDDEN,
        "this client is not granted conviction writes",
    )
}

/// Write one change, kept in the state folder first.
async fn write(markets: &Shared, change: &Change, client: &str) -> Result<(), Response> {
    let store = bucket(markets).await?;
    let bytes = serde_json::to_vec(change).expect("serialises");
    let name = galata_broker::streams::CONVICTION_BUCKET;
    let seq = crate::state::before(markets, name, &change.key, Some(&bytes), client)
        .map_err(unavailable)?;
    if let Err(e) = store.put(change.key.as_str(), bytes.into()).await {
        crate::state::failed(markets, name, &change.key, seq, client);
        return Err(unavailable(e));
    }
    tracing::info!(
        key = change.key,
        value = change.value.as_deref().unwrap_or("removed"),
        client,
        "conviction changed"
    );
    Ok(())
}

/// `PUT /v1/conviction/{venue}/{dex}/{name}`.
pub async fn set_route(
    State(markets): State<Shared>,
    Extension(who): Extension<Client>,
    Path((venue, dex, name)): Path<(String, String, String)>,
    body: Result<Json<SetBody>, axum::extract::rejection::JsonRejection>,
) -> Response {
    if !granted(&CONVICTION_CLIENTS, &who) {
        return forbidden();
    }
    let Json(body) = match body {
        Ok(body) => body,
        Err(e) => return refuse(StatusCode::UNPROCESSABLE_ENTITY, e.body_text()),
    };
    let tenths = match tenths(&body.value) {
        Ok(t) => t,
        Err(why) => return refuse(StatusCode::UNPROCESSABLE_ENTITY, why),
    };
    let days = body.days.unwrap_or(DEFAULT_DAYS);
    if !DAYS.contains(&days) {
        return refuse(
            StatusCode::UNPROCESSABLE_ENTITY,
            format!("a conviction lasts 1, 7 or 30 days, not {days}"),
        );
    }
    let (key, dex) = named(&venue, &dex, &name);
    if !crate::watchlist::watched_keys(&markets)
        .await
        .contains(&key)
    {
        return refuse(
            StatusCode::UNPROCESSABLE_ENTITY,
            format!("{key} is not watched: a conviction is set on a watched instrument"),
        );
    }
    let at = crate::now_micros();
    let change = Change {
        key,
        venue,
        dex,
        name,
        value: Some(text_of(tenths)),
        at_micros: at,
        expires_micros: Some(at + days * DAY_MICROS),
        by: who.name().to_string(),
        login: crate::admit::current_login(),
    };
    match write(&markets, &change, who.name()).await {
        Ok(()) => Json(json!({ "conviction": change })).into_response(),
        Err(refused) => refused,
    }
}

/// `DELETE /v1/conviction/{venue}/{dex}/{name}`: none current changes
/// nothing and says so.
pub async fn remove_route(
    State(markets): State<Shared>,
    Extension(who): Extension<Client>,
    Path((venue, dex, name)): Path<(String, String, String)>,
) -> Response {
    if !granted(&CONVICTION_CLIENTS, &who) {
        return forbidden();
    }
    let (key, dex) = named(&venue, &dex, &name);
    let store = match bucket(&markets).await {
        Ok(store) => store,
        Err(refused) => return refused,
    };
    let at = crate::now_micros();
    let held = match store.get(&key).await {
        Ok(value) => value
            .and_then(|v| serde_json::from_slice::<Change>(&v).ok())
            .is_some_and(|c| c.current(at)),
        Err(e) => return unavailable(e),
    };
    if !held {
        return Json(json!({ "removed": false, "key": key })).into_response();
    }
    let change = Change {
        key: key.clone(),
        venue,
        dex,
        name,
        value: None,
        at_micros: at,
        expires_micros: None,
        by: who.name().to_string(),
        login: crate::admit::current_login(),
    };
    match write(&markets, &change, who.name()).await {
        Ok(()) => Json(json!({ "removed": true, "key": key })).into_response(),
        Err(refused) => refused,
    }
}

/// `GET /v1/conviction/{venue}/{dex}/{name}/history`.
pub async fn history_route(
    State(markets): State<Shared>,
    Path((venue, dex, name)): Path<(String, String, String)>,
) -> Response {
    let (key, _) = named(&venue, &dex, &name);
    let store = match bucket(&markets).await {
        Ok(store) => store,
        Err(refused) => return refused,
    };
    let mut changes = Vec::new();
    // A key never written has no history, and async-nats' history of one
    // waits for a first message that never comes: a removal is a value, so a
    // key with none was never written.
    match store.get(&key).await {
        Ok(None) => return Json(json!({ "key": key, "changes": changes })).into_response(),
        Ok(Some(_)) => {}
        Err(e) => return unavailable(e),
    }
    match store.history(&key).await {
        Ok(mut entries) => {
            while let Some(entry) = entries.next().await {
                match entry {
                    Ok(entry) => {
                        if let Ok(change) = serde_json::from_slice::<Change>(&entry.value) {
                            changes.push(change);
                        }
                    }
                    Err(e) => return unavailable(e),
                }
            }
        }
        Err(e) => return unavailable(e),
    }
    Json(json!({ "key": key, "changes": changes })).into_response()
}

/// **Conviction as signal rows** (`conviction-signal`, "Conviction is read
/// as a signal"): one per current conviction, its time entered as its
/// `asof`, its expiry as its target, and its venue, dex, expiry and who
/// entered it in its parameters. `ticker` narrows to one instrument name.
pub fn signal_rows(convictions: &[Change], ticker: Option<&str>) -> Vec<crate::signals::Row> {
    convictions
        .iter()
        .filter(|c| ticker.is_none_or(|t| t == c.name))
        .filter_map(|c| {
            Some(crate::signals::Row {
                signal: SIGNAL.into(),
                horizon: HORIZON.into(),
                measure: "score".into(),
                ticker_i: c.name.clone(),
                ticker_j: None,
                h: 0,
                value: Some(c.number()?),
                absent: None,
                n_eff: None,
                asof_micros: c.at_micros,
                target_micros: c.expires_micros?,
                computed_micros: c.at_micros,
                model: "hand".into(),
                after_gap: false,
                run_id: String::new(),
                params: json!({
                    "venue": c.venue,
                    "dex": c.dex,
                    "key": c.key,
                    "value": c.value,
                    "expires_micros": c.expires_micros,
                    "by": c.by,
                    "login": c.login,
                }),
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_value_is_tenths_from_minus_one_to_one() {
        for (text, want) in [
            ("0.6", 6),
            ("-1", -10),
            ("1.0", 10),
            ("+0.3", 3),
            ("0", 0),
            ("-0.1", -1),
            ("0.60", 6),
            (" 0.5 ", 5),
        ] {
            assert_eq!(tenths(text), Ok(want), "{text}");
        }
        for text in [
            "0.65", "1.1", "2", "-1.5", "abc", "", ".5", "1.", "--1", "1e0", "100",
        ] {
            assert!(tenths(text).is_err(), "{text}");
        }
        assert_eq!(text_of(6), "0.6");
        assert_eq!(text_of(-10), "-1.0");
        assert_eq!(text_of(0), "0.0");
        assert_eq!(text_of(-1), "-0.1");
    }

    fn change(value: Option<&str>, at: i64, expires: Option<i64>) -> Change {
        Change {
            key: "hyperliquid.main.ETH".into(),
            venue: "hyperliquid".into(),
            dex: None,
            name: "ETH".into(),
            value: value.map(str::to_string),
            at_micros: at,
            expires_micros: expires,
            by: "telegram".into(),
            login: Some("owner@example.com".into()),
        }
    }

    #[test]
    fn removed_or_expired_is_no_conviction_and_zero_is_one() {
        assert!(change(Some("0.7"), 100, Some(200)).current(150));
        assert!(
            !change(Some("0.7"), 100, Some(200)).current(200),
            "at expiry"
        );
        assert!(!change(None, 100, None).current(150), "removed");
        assert!(
            change(Some("0.0"), 100, Some(200)).current(150),
            "neutral counts"
        );
    }

    #[test]
    fn a_current_conviction_reads_as_a_signal_row() {
        let rows = signal_rows(&[change(Some("-0.4"), 100, Some(200))], None);
        assert_eq!(rows.len(), 1);
        let row = &rows[0];
        assert_eq!(
            (row.signal.as_str(), row.horizon.as_str()),
            (SIGNAL, HORIZON)
        );
        assert_eq!(row.ticker_i, "ETH");
        assert_eq!(row.value, Some(-0.4));
        assert_eq!((row.asof_micros, row.target_micros), (100, 200));
        assert_eq!(row.params["by"], "telegram");
        assert_eq!(row.params["login"], "owner@example.com");
        assert!(signal_rows(&[change(Some("0.1"), 1, Some(2))], Some("BTC")).is_empty());
    }
}
