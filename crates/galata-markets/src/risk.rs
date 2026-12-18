//! **The book's risk** (`add-risk-controls`, `risk-data-access`), served to
//! the clients granted risk data.
//!
//! galata-risk measures the book and publishes each measurement under
//! `risk.book.figures` and each change of a limit's state under
//! `risk.book.limits`, on the `RISK` stream. galata-markets computes nothing:
//!
//! - `GET /v1/risk`: the newest measurement, as published, with its stream
//!   position — the last message on `risk.book.figures`;
//! - `GET /v1/risk/paper/{alias}`: a paper account's newest measurement,
//!   the last message on `risk.paper.<alias>.figures` (`add-strategy-risk`),
//!   to a client granted paper data as well; to any other, the account does
//!   not exist;
//! - `GET /v1/risk/live`: every measurement and limit change, as server-sent
//!   events whose ids are stream positions, resumable by `Last-Event-ID`
//!   (or `?after=` a position, or `?from=` a moment), within the stream's
//!   window. Only the book's: a paper account's measurement is never on it.
//!
//! Neither acts on anything. A position older than the window is refused,
//! naming the oldest still held, rather than resumed with a silent gap.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_nats::jetstream::{self, consumer::DeliverPolicy, consumer::pull::OrderedConfig};
use axum::Router;
use axum::extract::{Extension, Path, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::sse::{KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use futures_util::StreamExt;
use galata_broker::streams::RISK_STREAM;
use serde::Deserialize;

use crate::Shared;
use crate::access::{Client, RiskGrant, require_risk_grant};
use crate::live::Sent;

/// The subject each measurement is published under.
pub const FIGURES: &str = "risk.book.figures";

fn refused(status: StatusCode, why: impl std::fmt::Display) -> Response {
    (status, format!("{why}\n")).into_response()
}

fn bus(error: impl std::fmt::Display) -> Response {
    refused(
        StatusCode::SERVICE_UNAVAILABLE,
        format!("the risk stream cannot be read: {error}"),
    )
}

/// **The risk routes**, behind the grant of risk data. The token is checked
/// outside them, by [`crate::app`].
pub fn routes(markets: Shared, grant: RiskGrant) -> Router {
    Router::new()
        .route("/v1/risk", get(now_route))
        .route("/v1/risk/paper/{alias}", get(paper_route))
        .route("/v1/risk/live", get(live_route))
        .layer(axum::middleware::from_fn_with_state(
            grant,
            require_risk_grant,
        ))
        .with_state(markets)
}

/// A paper account's measurement's subject.
pub fn paper_figures(alias: &str) -> String {
    format!("risk.paper.{alias}.figures")
}

/// `GET /v1/risk`: `{"position": <stream position>, "measurement": <as published>}`.
pub async fn now_route(State(markets): State<Shared>) -> Response {
    newest(&markets, FIGURES, "the book has not been measured yet").await
}

/// `GET /v1/risk/paper/{alias}`: as `/v1/risk`, for one paper account.
pub async fn paper_route(
    State(markets): State<Shared>,
    Extension(Client(ref client)): Extension<Client>,
    Path(alias): Path<String>,
) -> Response {
    let named = !alias.is_empty()
        && alias
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_');
    if !named || !crate::accounts::sees_paper(&markets, client) {
        return refused(
            StatusCode::NOT_FOUND,
            format!("no account paper/{alias} is held"),
        );
    }
    newest(
        &markets,
        &paper_figures(&alias),
        &format!("paper/{alias} has not been measured yet"),
    )
    .await
}

/// The newest message on `subject`, with its stream position.
async fn newest(markets: &Shared, subject: &str, unmeasured: &str) -> Response {
    let Some(client) = markets.bus.clone() else {
        return refused(
            StatusCode::SERVICE_UNAVAILABLE,
            "galata-markets is not connected to the bus",
        );
    };
    let stream = match jetstream::new(client).get_stream(RISK_STREAM).await {
        Ok(stream) => stream,
        Err(error) => return bus(error),
    };
    match stream.get_last_raw_message_by_subject(subject).await {
        Ok(message) => {
            let Ok(measurement) = serde_json::from_slice::<serde_json::Value>(&message.payload)
            else {
                return bus(format!("position {} is not JSON", message.sequence));
            };
            let body =
                serde_json::json!({ "position": message.sequence, "measurement": measurement });
            (
                [(header::CONTENT_TYPE, "application/json")],
                body.to_string(),
            )
                .into_response()
        }
        Err(error)
            if error.kind() == jetstream::stream::LastRawMessageErrorKind::NoMessageFound =>
        {
            refused(StatusCode::NOT_FOUND, unmeasured)
        }
        Err(error) => bus(error),
    }
}

/// **How old a measurement may be** for an algo's VaR budget
/// (`add-algo-var-budget`): galata-risk measures at least every five minutes,
/// so one older than this is a galata-risk that has stopped.
pub const BUDGET_FRESH_MICROS: i64 = 15 * 60 * 1_000_000;

/// **A strategy's own VaR in the newest measurement** (`add-algo-var-budget`):
/// its 1-day 99% VaR measured alone, in US dollars; 0 where the measurement
/// holds no part of it (it holds nothing). The reason it cannot be read
/// otherwise: no measurement, one older than [`BUDGET_FRESH_MICROS`], or its
/// account or a book unmeasured.
pub async fn strategy_var(markets: &Shared, account: &str, strategy: &str) -> Result<f64, String> {
    let client = markets
        .bus
        .clone()
        .ok_or("galata-markets is not connected to the bus")?;
    let stream = jetstream::new(client)
        .get_stream(RISK_STREAM)
        .await
        .map_err(|e| format!("the risk stream cannot be read: {e}"))?;
    let message = stream
        .get_last_raw_message_by_subject(FIGURES)
        .await
        .map_err(|e| format!("the book's measurement cannot be read: {e}"))?;
    let measurement = serde_json::from_slice::<serde_json::Value>(&message.payload)
        .map_err(|_| "the book's measurement is not JSON".to_string())?;
    var_of(&measurement, account, strategy, crate::now_micros())
}

/// **The book's newest measurement, fresh** (`add-telegram-app`, the
/// watchlist's removal check): `Ok(None)` where none was ever published,
/// and the reason where it cannot be read or is older than
/// [`BUDGET_FRESH_MICROS`].
pub async fn newest_fresh(markets: &Shared) -> Result<Option<serde_json::Value>, String> {
    let client = markets
        .bus
        .clone()
        .ok_or("galata-markets is not connected to the bus")?;
    let stream = jetstream::new(client)
        .get_stream(RISK_STREAM)
        .await
        .map_err(|e| format!("the risk stream cannot be read: {e}"))?;
    let message = match stream.get_last_raw_message_by_subject(FIGURES).await {
        Ok(message) => message,
        Err(e) if e.kind() == jetstream::stream::LastRawMessageErrorKind::NoMessageFound => {
            return Ok(None);
        }
        Err(e) => return Err(format!("the book's measurement cannot be read: {e}")),
    };
    let measurement = serde_json::from_slice::<serde_json::Value>(&message.payload)
        .map_err(|_| "the book's measurement is not JSON".to_string())?;
    let at = measurement["measured_at"]
        .as_i64()
        .ok_or("the book's measurement states no time")?;
    let age = crate::now_micros() - at;
    if age > BUDGET_FRESH_MICROS {
        return Err(format!(
            "the book was last measured {} minutes ago",
            age / 60_000_000
        ));
    }
    Ok(Some(measurement))
}

/// [`strategy_var`]'s reading of one measurement, at `now` (micros).
pub fn var_of(
    measurement: &serde_json::Value,
    account: &str,
    strategy: &str,
    now: i64,
) -> Result<f64, String> {
    let at = measurement["measured_at"]
        .as_i64()
        .ok_or("the book's measurement states no time")?;
    if now - at > BUDGET_FRESH_MICROS {
        return Err(format!(
            "the book was last measured {} minutes ago",
            (now - at) / 60_000_000
        ));
    }
    let mentions = |list: &serde_json::Value| {
        list.as_array().is_some_and(|items| {
            // The account whole: `"<account>"` or `"<account> <instrument>"`,
            // never another account it is the start of.
            let (whole, first) = (format!("\"{account}\""), format!("\"{account} "));
            items.iter().any(|i| {
                let text = i.to_string();
                text.contains(&whole) || text.contains(&first)
            })
        })
    };
    for list in ["unmeasured", "books_unmeasured", "strategies_unmeasured"] {
        if mentions(&measurement[list]) {
            return Err(format!("{account} is not fully measured ({list})"));
        }
    }
    let books = measurement["books"].as_array().cloned().unwrap_or_default();
    for part in books
        .iter()
        .flat_map(|b| b["parts"].as_array().cloned().unwrap_or_default())
    {
        if part["account"] == account && part["strategy"] == strategy {
            return part["var_alone_usd"]
                .as_f64()
                .ok_or_else(|| format!("{strategy}'s VaR on {account} is not measured"));
        }
    }
    Ok(0.0)
}

/// `GET /v1/risk/live`'s query.
#[derive(Debug, Deserialize, Default)]
pub struct LiveQuery {
    /// A position, to continue after.
    pub after: Option<u64>,
    /// A moment in the stream, micros, to start from.
    pub from: Option<i64>,
}

async fn policy(
    js: &jetstream::Context,
    last: Option<&str>,
    query: &LiveQuery,
) -> Result<DeliverPolicy, Box<Response>> {
    let after = match (last, query.after, query.from) {
        (Some(id), _, _) => Some(id.trim().parse::<u64>().map_err(|_| {
            Box::new(refused(
                StatusCode::BAD_REQUEST,
                format!("Last-Event-ID {id:?} is not a position"),
            ))
        })?),
        (None, Some(_), Some(_)) => {
            return Err(Box::new(refused(
                StatusCode::BAD_REQUEST,
                "ask after a position or from a moment, not both",
            )));
        }
        (None, Some(after), None) => Some(after),
        (None, None, Some(from)) => {
            let at = time::OffsetDateTime::from_unix_timestamp_nanos(i128::from(from) * 1_000)
                .map_err(|_| {
                    Box::new(refused(
                        StatusCode::BAD_REQUEST,
                        format!("from={from} is not a moment"),
                    ))
                })?;
            return Ok(DeliverPolicy::ByStartTime { start_time: at });
        }
        (None, None, None) => None,
    };
    let Some(after) = after else {
        return Ok(DeliverPolicy::New);
    };
    let mut stream = js
        .get_stream(RISK_STREAM)
        .await
        .map_err(|e| Box::new(bus(e)))?;
    let oldest = stream
        .info()
        .await
        .map_err(|e| Box::new(bus(e)))?
        .state
        .first_sequence;
    if after.saturating_add(1) < oldest {
        return Err(Box::new(refused(
            StatusCode::GONE,
            format!("position {after} is older than the window, which starts at {oldest}"),
        )));
    }
    Ok(DeliverPolicy::ByStartSequence {
        start_sequence: after + 1,
    })
}

async fn pump(
    js: jetstream::Context,
    deliver_policy: DeliverPolicy,
    queue: tokio::sync::mpsc::Sender<Sent>,
    behind: Arc<AtomicBool>,
) {
    let opened = async {
        js.get_stream(RISK_STREAM)
            .await?
            .create_consumer(OrderedConfig {
                filter_subject: "risk.book.>".into(),
                deliver_policy,
                ..Default::default()
            })
            .await?
            .messages()
            .await
            .map_err(Into::into)
    };
    let mut messages = match opened.await {
        Ok(messages) => messages,
        Err::<_, Box<dyn std::error::Error + Send + Sync>>(error) => {
            tracing::warn!(%error, "a risk stream could not open its consumer");
            return;
        }
    };
    while let Some(message) = messages.next().await {
        let Ok(message) = message else { break };
        let Ok(info) = message.info() else { continue };
        let sent = Sent::Event {
            id: info.stream_sequence,
            data: String::from_utf8_lossy(&message.payload).into_owned(),
        };
        match queue.try_send(sent) {
            Ok(()) => {}
            Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {
                behind.store(true, Ordering::SeqCst);
                return;
            }
            Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => return,
        }
    }
}

/// `GET /v1/risk/live`.
pub async fn live_route(
    State(markets): State<Shared>,
    headers: HeaderMap,
    Query(query): Query<LiveQuery>,
) -> Response {
    let Some(client) = markets.bus.clone() else {
        return refused(
            StatusCode::SERVICE_UNAVAILABLE,
            "galata-markets is not connected to the bus",
        );
    };
    let js = jetstream::new(client);
    let last = headers.get("last-event-id").and_then(|v| v.to_str().ok());
    let deliver = match policy(&js, last, &query).await {
        Ok(deliver) => deliver,
        Err(response) => return *response,
    };
    let (queue, receiver) = tokio::sync::mpsc::channel(markets.queue);
    let behind = Arc::new(AtomicBool::new(false));
    tokio::spawn(pump(js, deliver, queue, behind.clone()));
    Sse::new(crate::live::events(receiver, behind))
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const NOW: i64 = 1_800_000_000_000_000;

    fn measured(age_micros: i64, unmeasured: serde_json::Value) -> serde_json::Value {
        json!({
            "measured_at": NOW - age_micros,
            "unmeasured": [],
            "books_unmeasured": [],
            "strategies_unmeasured": unmeasured,
            "books": [
                {"name": "Main", "parts": [
                    {"account": "venue/acct", "strategy": "manual", "var_alone_usd": 20.5}
                ]},
                {"name": "Algo", "parts": [
                    {"account": "venue/acct_s1", "strategy": "algo1", "var_alone_usd": 1194.7}
                ]}
            ]
        })
    }

    #[test]
    fn a_strategys_var_is_its_part_measured_alone() {
        let m = measured(60_000_000, json!([]));
        assert_eq!(var_of(&m, "venue/acct_s1", "algo1", NOW), Ok(1194.7));
        assert_eq!(var_of(&m, "venue/acct", "manual", NOW), Ok(20.5));
    }

    #[test]
    fn a_strategy_holding_nothing_has_none() {
        let m = measured(0, json!([]));
        assert_eq!(var_of(&m, "venue/acct_s1", "algo2", NOW), Ok(0.0));
    }

    #[test]
    fn a_stale_measurement_is_no_reading() {
        let m = measured(BUDGET_FRESH_MICROS + 1, json!([]));
        let why = var_of(&m, "venue/acct_s1", "algo1", NOW).unwrap_err();
        assert!(why.contains("minutes ago"), "{why}");
    }

    #[test]
    fn an_unmeasured_position_of_its_account_is_no_reading_and_anothers_is() {
        let other = measured(0, json!([{"what": "venue/acct_s1 XYZ", "why": "no price"}]));
        // acct is the start of acct_s1's name, and not the same account.
        assert_eq!(var_of(&other, "venue/acct", "manual", NOW), Ok(20.5));
        let why = var_of(&other, "venue/acct_s1", "algo1", NOW).unwrap_err();
        assert!(why.contains("not fully measured"), "{why}");
    }
}
