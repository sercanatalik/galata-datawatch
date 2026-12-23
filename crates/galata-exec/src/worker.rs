//! Shared command path. Each process supplies its own admission and pacing.
use crate::{
    adapter::Delivery,
    bus::send,
    checkpoint::{Claim, withdrawals::Admission},
    exec::{Outcome, too_old},
    live_checkpoint::Released,
    venue::now_ms,
    window::Window,
};
use async_nats::jetstream;
use galata_broker::streams::{exec_orders_subject, strategy_subject};
use galata_exec_core::Adapter;
use galata_wire::{
    client_id,
    exec::{Command, Message, window::Refusal},
};

fn micros() -> i64 {
    i64::try_from(now_ms())
        .unwrap_or(i64::MAX)
        .saturating_mul(1000)
}

/// Both venues consume, validate the subject binding, prepare and publish
/// through this path. Recheck age after any venue-specific pacing delay.
pub(crate) async fn process<A: crate::adapter::LiveAdapter>(
    js: &jetstream::Context,
    venue: &str,
    adapter: &mut A,
    message: jetstream::Message,
    journal_placements: bool,
    prepare: impl AsyncFnOnce(&mut A, &Message) -> Result<(), Outcome>,
) -> Option<(Message, Outcome, String, Vec<(String, String)>)> {
    let redelivered = message.info().map(|i| i.delivered > 1).unwrap_or(false);
    let command = match serde_json::from_slice::<Message>(&message.payload) {
        Ok(m)
            if m.venue.as_str() == venue
                && message.subject.as_str() == exec_orders_subject(venue, m.alias.as_str()) =>
        {
            m
        }
        _ => {
            let _ = message.ack().await;
            tracing::warn!("discarded invalid execution delivery or account mismatch");
            return None;
        }
    };
    if command.command.adds() && adapter.recovery_blocked(command.alias.as_str()) {
        let outcome = Outcome::Refused("account checkpoint requires reconciliation".into());
        let name = publish(js, venue, &command, &outcome).await;
        let _ = message.ack().await;
        return Some((command, outcome, name, Vec::new()));
    }
    let alias = command.alias.as_str();
    let enrolled = command.command.adds() && adapter.session(alias).is_some();
    if enrolled && !crate::live_checkpoint::Session::supported(&command) {
        let outcome = Outcome::Refused("unsupported for a checkpointed account".into());
        let name = publish(js, venue, &command, &outcome).await;
        let _ = message.ack().await;
        return Some((command, outcome, name, Vec::new()));
    }
    let durable =
        journal_placements && matches!(command.command, Command::Place(_) | Command::PlaceTwap(_));
    let track = matches!(command.command, Command::Cancel { .. })
        && adapter
            .session(alias)
            .is_some_and(|s| s.state.managed.is_some());
    let claim = if durable {
        if let Err(why) = command.schema_read() {
            let _ = message.ack().await;
            let outcome = Outcome::Refused(why);
            let name = publish(js, venue, &command, &outcome).await;
            return Some((command, outcome, name, Vec::new()));
        }
        match Claim::begin(js, &command).await {
            Ok(claim) => Some(claim),
            Err(outcome) => {
                if enrolled && matches!(outcome, Outcome::Failed(_)) {
                    adapter.block(alias, "uncertain placement claim");
                }
                // No send on this branch, including an uncertain earlier claim.
                let name = publish(js, venue, &command, &outcome).await;
                let _ = message.ack().await;
                return Some((command, outcome, name, Vec::new()));
            }
        }
    } else {
        if !track {
            let _ = message.ack().await;
        }
        None
    };
    if enrolled
        && let Some(session) = adapter.session(alias)
        && let Err(why) = session.reserve(&command).await
    {
        adapter.block(alias, why);
        let outcome = Outcome::Refused("account checkpoint reservation failed".into());
        // No send. The placement claim remains pending for reconciliation.
        let name = publish(js, venue, &command, &outcome).await;
        let _ = message.ack().await;
        return Some((command, outcome, name, Vec::new()));
    }
    let mut tracked = false;
    let outcome = if let Some(why) = too_old(&command, micros()) {
        why
    } else if let Err(why) = prepare(adapter, &command).await {
        why
    } else if enrolled && adapter.recovery_blocked(alias) {
        // The pacer may have attempted a renewal while preparing this command.
        Outcome::Refused("account checkpoint blocked during preparation".into())
    } else {
        if track && let Some(session) = adapter.session(alias) {
            match session.track_cancel(&command, now_ms()).await {
                Ok(Admission::Registered) => tracked = true,
                Ok(Admission::Direct) => (),
                Ok(Admission::Outstanding) => {
                    let _ = message.ack().await;
                    return None;
                }
                Err(why) => adapter.block(alias, why),
            }
        }
        dispatch(
            adapter,
            Delivery {
                message: command.clone(),
                redelivered,
            },
            micros(),
        )
        .await
    };
    if tracked
        && let Some(session) = adapter.session(alias)
        && let Err(why) = session
            .cancel_result(command.command.cloid().expect("tracked cancel"), &outcome)
            .await
    {
        adapter.block(alias, why);
    }
    if tracked
        && !adapter.recovery_blocked(alias)
        && matches!(outcome, Outcome::Sent(_) | Outcome::Failed(_))
    {
        let notice = serde_json::json!({
            "by":"exec", "status":"withdrawal_owned",
            "cloid":command.command.cloid(), "at_ms":now_ms()
        });
        send(
            js,
            strategy_subject(venue, alias, &command.strategy, "order_updates"),
            &notice,
        )
        .await;
    }
    if track {
        let _ = message.ack().await;
    }
    let learned = adapter.mappings();
    if enrolled
        && let Some(session) = adapter.session(alias)
        && let Err(why) = session.finish(&command, &outcome, &learned).await
    {
        adapter.block(alias, why);
    }
    if let Some(claim) = claim {
        if let Err(error) = claim.complete(&command, &outcome, &learned).await {
            if enrolled {
                adapter.block(alias, "placement result write failed");
            }
            // The initial claim remains the barrier to another submission.
            tracing::error!(
                id = command.message_id(),
                error,
                "placement result requires reconciliation"
            );
        }
        let _ = message.ack().await;
    }
    let name = publish(js, venue, &command, &outcome).await;
    Some((command, outcome, name, learned))
}

/// Give each withdrawal of a blocked account back to its strategy, which
/// resumes its own cancellation timer. Not a refusal: a strategy reads a
/// refused cancel as an order that is gone, and this one may still rest.
pub(crate) async fn release<A: crate::adapter::LiveAdapter>(
    js: &jetstream::Context,
    venue: &str,
    adapter: &mut A,
) {
    flush_releases(adapter.released(), |r| {
        let subject = strategy_subject(venue, &r.alias, &r.strategy, "order_updates");
        let notice = serde_json::json!({
            "by":"exec", "status":"withdrawal_released",
            "cloid":r.cloid, "at_ms":now_ms()
        });
        let payload = serde_json::to_vec(&notice).expect("serialises");
        async move {
            match js.publish(subject, payload.into()).await {
                Ok(ack) => ack.await.is_ok(),
                Err(_) => false,
            }
        }
    })
    .await;
}

// Keep ownership notices until JetStream confirms storage. Bound the whole
// batch, including queueing, so a stalled broker cannot starve heartbeats.
async fn flush_releases<F: Future<Output = bool>>(
    pending: &mut Vec<Released>,
    publish: impl Fn(&Released) -> F,
) {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(250);
    while let Some(r) = pending.last() {
        if !matches!(
            tokio::time::timeout_at(deadline, publish(r)).await,
            Ok(true)
        ) {
            tracing::warn!(
                alias = r.alias,
                strategy = r.strategy,
                cloid = r.cloid,
                "withdrawal release unconfirmed, retrying next tick"
            );
            // A single bad subject must not permanently block other owners.
            pending.rotate_right(1);
            break;
        }
        pending.pop();
        if tokio::time::Instant::now() >= deadline {
            break;
        }
    }
}

#[tokio::test]
async fn release_retries_only_unconfirmed_notices_without_starving_another_owner() {
    let notice = |id: &str| Released {
        alias: "acct".into(),
        strategy: id.into(),
        cloid: id.into(),
    };
    let mut pending = vec![notice("a"), notice("b")];
    flush_releases(&mut pending, |_| std::future::ready(false)).await;
    assert_eq!(pending, [notice("b"), notice("a")]);
    flush_releases(&mut pending, |r| std::future::ready(r.cloid == "a")).await;
    assert_eq!(pending, [notice("b")]);
    flush_releases(&mut pending, |_| std::future::pending()).await;
    assert_eq!(pending, [notice("b")]);
    flush_releases(&mut pending, |_| std::future::ready(true)).await;
    assert!(pending.is_empty());
}

/// At most one withdrawal per tick. No placement can enter this path.
pub(crate) async fn retry_due<A: crate::adapter::LiveAdapter>(
    js: &jetstream::Context,
    venue: &str,
    adapter: &mut A,
    prepare: impl AsyncFnOnce(&mut A, &Message) -> Result<(), Outcome>,
) {
    let now = now_ms();
    let Some((_, alias, id)) = adapter
        .sessions_and_report()
        .0
        .iter()
        .filter_map(|(alias, s)| s.due().map(|(at, id)| (at, alias.clone(), id)))
        .filter(|(at, _, _)| *at <= now)
        .min()
    else {
        return;
    };
    let command = match adapter
        .session(&alias)
        .expect("selected session")
        .reserve_retry(&id, now)
        .await
    {
        Ok(m) => m,
        Err(why) => {
            adapter.block(&alias, why);
            return;
        }
    };
    let outcome = match prepare(adapter, &command).await {
        Err(reason) => reason,
        Ok(()) if adapter.recovery_blocked(&alias) => return,
        Ok(()) => {
            dispatch(
                adapter,
                Delivery {
                    message: command.clone(),
                    redelivered: false,
                },
                micros(),
            )
            .await
        }
    };
    if let Some(session) = adapter.session(&alias)
        && let Err(why) = session.cancel_result(&id, &outcome).await
    {
        adapter.block(&alias, why);
    }
    publish(js, venue, &command, &outcome).await;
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
        // Shared-account clients already receive the adapter's enriched update.
        if m.client.is_none()
            && let Some(update) = crate::bus::exec_update(&m.command, outcome)
        {
            send(
                js,
                strategy_subject(venue, m.alias.as_str(), &name, "order_updates"),
                &update,
            )
            .await;
        }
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
