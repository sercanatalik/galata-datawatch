//! Shared command path. Each process supplies its own admission and pacing.
use crate::{
    adapter::Delivery,
    bus::send,
    exec::{Outcome, too_old},
    venue::now_ms,
    window::Window,
};
use async_nats::jetstream;
use galata_broker::streams::strategy_subject;
use galata_exec_core::Adapter;
use galata_wire::{
    client_id,
    exec::{Message, window::Refusal},
};

pub(crate) async fn receive(message: jetstream::Message) -> Result<Delivery, serde_json::Error> {
    let redelivered = message.info().map(|i| i.delivered > 1).unwrap_or(false);
    // Preserve legacy at-most-once timing pending durable cutover.
    let _ = message.ack().await;
    Ok(Delivery {
        message: serde_json::from_slice(&message.payload)?,
        redelivered,
    })
}

pub(crate) async fn dispatch<A: Adapter<Input = Delivery, Output = Outcome>>(
    adapter: &mut A,
    d: Delivery,
    now: i64,
) -> Outcome {
    if let Some(refusal) = too_old(&d.message, now) {
        return refusal;
    }
    adapter.dispatch(d).await
}

fn refusal(outcome: &Outcome) -> Option<(&'static str, &str)> {
    match outcome {
        Outcome::Refused(why) => Some(("exec", why)),
        Outcome::VenueRefused(why) => Some(("venue", why)),
        Outcome::Failed(_) | Outcome::Sent(_) | Outcome::Repeat => None,
    }
}

pub(crate) async fn publish(
    js: &jetstream::Context,
    venue: &str,
    m: &Message,
    outcome: &Outcome,
) -> String {
    let name = m
        .client
        .as_deref()
        .map(client_id::window_name)
        .unwrap_or_else(|| m.strategy.clone());
    if let Outcome::Failed(reason) = outcome {
        tracing::warn!(
            id = m.message_id(),
            reason,
            "unknown execution outcome, reconcile before retry"
        );
    }
    if let Some((by, reason)) = refusal(outcome) {
        tracing::warn!(id = m.message_id(), by, reason, "not placed");
        let value = Refusal {
            cloid: m.command.cloid().map(str::to_string),
            by: by.into(),
            reason: reason.into(),
            at_ms: now_ms(),
        };
        send(
            js,
            strategy_subject(venue, m.alias.as_str(), &name, "refusals"),
            &value,
        )
        .await;
    }
    name
}

pub(crate) fn learn(window: &mut Window, learned: &[(String, String)]) {
    for (id, label) in learned {
        window.learn(id, label);
    }
}

#[test]
fn lost_response_is_not_a_venue_rejection() {
    assert_eq!(refusal(&Outcome::Failed("timeout".into())), None);
    assert_eq!(
        refusal(&Outcome::VenueRefused("invalid".into())),
        Some(("venue", "invalid"))
    );
}
