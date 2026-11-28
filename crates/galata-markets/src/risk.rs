//! **The book's risk** (`add-risk-controls`, `risk-data-access`), served to
//! the clients granted risk data.
//!
//! galata-risk measures the book and publishes each measurement under
//! `risk.book.figures` and each change of a limit's state under
//! `risk.book.limits`, on the `RISK` stream. galata-markets computes nothing:
//!
//! - `GET /v1/risk`: the newest measurement, as published, with its stream
//!   position — the last message on `risk.book.figures`;
//! - `GET /v1/risk/live`: every measurement and limit change, as server-sent
//!   events whose ids are stream positions, resumable by `Last-Event-ID`
//!   (or `?after=` a position, or `?from=` a moment), within the stream's
//!   window.
//!
//! Neither acts on anything. A position older than the window is refused,
//! naming the oldest still held, rather than resumed with a silent gap.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_nats::jetstream::{self, consumer::DeliverPolicy, consumer::pull::OrderedConfig};
use axum::Router;
use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::sse::{KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use futures_util::StreamExt;
use galata_broker::streams::RISK_STREAM;
use serde::Deserialize;

use crate::Shared;
use crate::access::{RiskGrant, require_risk_grant};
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
        .route("/v1/risk/live", get(live_route))
        .layer(axum::middleware::from_fn_with_state(
            grant,
            require_risk_grant,
        ))
        .with_state(markets)
}

/// `GET /v1/risk`: `{"position": <stream position>, "measurement": <as published>}`.
pub async fn now_route(State(markets): State<Shared>) -> Response {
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
    match stream.get_last_raw_message_by_subject(FIGURES).await {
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
            refused(StatusCode::NOT_FOUND, "the book has not been measured yet")
        }
        Err(error) => bus(error),
    }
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
