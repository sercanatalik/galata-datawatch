//! One already verified account. Never refresh the revision on conflict.
use crate::{
    checkpoint::{
        Checkpoint,
        withdrawals::{AccountState, Withdrawals},
    },
    exec::Outcome,
};
use async_nats::jetstream::kv;
use galata_exec_core::{
    Child, Effect, Event, Operation,
    recovery::{Fact, Observation},
};
use galata_wire::{
    Envelope, Ticker,
    exec::{Command, Message},
    execution::{Mode, Owner, Permission, Scoped},
};
use std::time::Duration;

pub(crate) struct Session {
    pub bucket: kv::Store,
    pub revision: u64,
    pub state: AccountState,
}

/// A cancellation the executor no longer retries, and whose it is again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Released {
    pub alias: String,
    pub strategy: String,
    pub cloid: String,
}

impl Session {
    pub(crate) async fn save(&mut self, mut candidate: AccountState) -> Result<(), &'static str> {
        Withdrawals::reconcile(&mut candidate);
        let key = Checkpoint::new(
            &self.bucket,
            self.state.venue.clone(),
            self.state.alias.clone(),
        );
        self.revision = tokio::time::timeout(
            Duration::from_secs(1),
            key.commit(self.revision, &candidate),
        )
        .await
        .map_err(|_| "account write timeout")?
        .map_err(|_| "account write conflict or failure")?;
        self.state = candidate;
        Ok(())
    }

    pub fn supported(m: &Message) -> bool {
        matches!(&m.command, Command::Place(p) if !p.bears_trigger() && p.dex.is_none()
            && m.client.is_none())
    }

    pub async fn begin_renewal(
        &mut self,
        label: &str,
        old: &str,
        at: u64,
    ) -> Result<(), &'static str> {
        let mut next = self.state.clone();
        next.begin_renewal(label, old, at as i64)
            .map_err(|_| "order cannot be renewed at its original size")?;
        self.save(next).await
    }

    pub async fn confirm_renewal(
        &mut self,
        label: &str,
        old: &str,
        new: &str,
        at: u64,
    ) -> Result<(), &'static str> {
        let mut next = self.state.clone();
        next.confirm_renewal(label, old, new, at as i64)
            .map_err(|_| "conflicting renewal confirmation")?;
        self.save(next).await
    }

    pub async fn reserve(&mut self, m: &Message) -> Result<(), &'static str> {
        let Command::Place(p) = &m.command else {
            return Err("unsupported placement");
        };
        let child = Child::new(
            Scoped {
                venue: m.venue.clone(),
                alias: m.alias.clone(),
                ticker: p.ticker.clone(),
                owner: Owner::Strategy(m.strategy.clone()),
                intent_id: m.message_id(),
                logical_id: p.cloid.clone(),
                permission: Permission::NativeOnly,
                value: p.size,
            },
            p.cloid.clone(),
            p.cloid.clone(),
            Mode::Native,
        )
        .map_err(|_| "invalid child")?;
        let mut candidate = self.state.clone();
        candidate
            .reserve_directed(child, p.side)
            .map_err(|_| "conflicting child")?;
        let effect = candidate
            .stage(
                &p.cloid,
                m.received_micros / 1000,
                Event::Request(1, Operation::Place),
            )
            .map_err(|_| "cannot stage placement")?;
        if effect != Effect::Send(1, Operation::Place) {
            return Err("placement already staged");
        }
        self.save(candidate).await
    }

    pub async fn finish(
        &mut self,
        m: &Message,
        result: &Outcome,
        mappings: &[(String, String)],
    ) -> Result<(), &'static str> {
        let Command::Place(p) = &m.command else {
            return Err("unsupported placement");
        };
        let at = crate::venue::now_ms() as i64;
        let mut next = self.state.clone();
        match (result, mappings) {
            (Outcome::Sent(_), [(order, client)]) if client == &p.cloid => {
                next = next
                    .observe([Observation {
                        venue: m.venue.clone(),
                        alias: m.alias.clone(),
                        ticker: p.ticker.clone(),
                        client: client.clone(),
                        order: order.clone(),
                        at,
                        fact: Fact::Placed(1),
                    }])
                    .map_err(|_| "conflicting venue confirmation")?;
            }
            (Outcome::Refused(_) | Outcome::VenueRefused(_), []) => {
                next.stage(&p.cloid, at, Event::Refused(1))
                    .map_err(|_| "invalid refusal")?;
            }
            _ => {
                next.stage(&p.cloid, at, Event::Lost(1))
                    .map_err(|_| "invalid uncertain placement")?;
                self.save(next).await?;
                return Err("unresolved placement");
            }
        }
        self.save(next).await
    }

    pub async fn ledger(&mut self, frame: &Envelope) -> Result<(), &'static str> {
        if frame.venue() != Some(&self.state.venue) || frame.account() != Some(&self.state.alias) {
            return Err("foreign account frame");
        }
        let (order, market, stated, fact) = match &frame.event {
            galata_wire::Event::Fill(f)
                if f.dex.is_none() && f.instrument_venue.is_none() && f.twap_id.is_none() =>
            {
                (
                    &f.order_id,
                    &f.market,
                    None,
                    Fact::Trade(f.trade_id.clone(), f.side, f.size),
                )
            }
            galata_wire::Event::Fill(_) => return Err("unsupported fill"),
            galata_wire::Event::OrderUpdate(o)
                if matches!(o.status.as_deref(), Some("canceled" | "cancelled")) =>
            {
                if o.dex.is_some() || o.instrument_venue.is_some() {
                    return Err("foreign cancellation");
                }
                (
                    &o.order_id,
                    &o.market,
                    o.client_id.as_deref(),
                    Fact::Cancelled,
                )
            }
            _ => return Ok(()),
        };
        let client = self
            .state
            .client_for_order(order)
            .ok_or("unmapped venue order")?;
        if stated.is_some_and(|id| id != client) {
            return Err("conflicting cancellation");
        }
        let observation = Observation {
            venue: self.state.venue.clone(),
            alias: self.state.alias.clone(),
            ticker: Ticker::new(market).map_err(|_| "invalid ledger ticker")?,
            client: client.to_owned(),
            order: order.clone(),
            at: frame.at_micros.unwrap_or(frame.recv_micros) / 1000,
            fact,
        };
        let next = self
            .state
            .clone()
            .observe([observation])
            .map_err(|_| "conflicting ledger event")?;
        self.save(next).await?;
        if self.state.renewal_race() {
            return Err("execution on a predecessor requires reconciliation");
        }
        Ok(())
    }
}
