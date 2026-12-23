//! Reconstruct a fenced account from inputs independent of its controller snapshot.
use super::{Checkpoint, Command, DispatchState, Envelope, Owner, Placement};
use galata_exec_core::recovery::controllers::{Binding, ChildBinding, Kind, Roster};
use galata_wire::{
    algo_id::AlgoId,
    execution::{Permission, Scoped},
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Relationship admitted by the executor. Prices and venue IDs come only from the journal.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Declaration {
    /// Name in the authenticated algo registry.
    pub algo: String,
    /// Original controller type.
    pub kind: Kind,
    /// Client ID to child ID, including retained orders.
    pub children: BTreeMap<String, String>,
}

/// Complete declarations for one account, keyed by logical ID.
pub type Declarations = BTreeMap<String, Scoped<Declaration>>;

impl Checkpoint<'_> {
    fn index_key(&self) -> String {
        format!("v1.declarations.{}.{}", self.venue, self.alias)
    }

    /// Save already authenticated managed relationships under the exclusive writer.
    /// A crash between index and checkpoint writes prevents recovery on mismatch.
    pub async fn declare(&self, expected: u64, declarations: &Declarations) -> Result<u64, String> {
        for (id, d) in declarations {
            if id.is_empty()
                || *id != d.logical_id
                || d.intent_id.is_empty()
                || d.venue != self.venue
                || d.alias != self.alias
                || d.permission != Permission::AllowManaged
                || !matches!(&d.owner,Owner::Strategy(name) if !name.is_empty())
                || d.value.algo.is_empty()
            {
                return Err("invalid declaration".into());
            }
        }
        let bytes = serde_json::to_vec(&Envelope::V1(declarations)).map_err(|e| e.to_string())?;
        self.bucket
            .update(self.index_key(), bytes.into(), expected)
            .await
            .map_err(|e| e.to_string())
    }

    /// Collect while admission is frozen. Require a stable registry and declaration revision.
    pub async fn collect_roster(
        &self,
        js: &async_nats::jetstream::Context,
        expected: u64,
    ) -> Result<Roster, String> {
        let index = self.index_key();
        let entry = self
            .bucket
            .entry(&index)
            .await
            .map_err(|e| e.to_string())?
            .ok_or("missing declaration index")?;
        if entry.revision != expected {
            return Err("stale declarations".into());
        }
        let Envelope::V1(declarations): Envelope<Declarations> =
            serde_json::from_slice(&entry.value).map_err(|e| e.to_string())?;
        let registry = js
            .get_key_value(galata_broker::streams::ALGOS_BUCKET)
            .await
            .map_err(|e| e.to_string())?;
        let mut checked = BTreeMap::new();
        let mut roster = Roster::new();
        for (id, d) in declarations {
            let Owner::Strategy(strategy) = &d.owner else {
                return Err("strategy required".into());
            };
            let algo = d.value.algo;
            let record = registry
                .entry(&algo)
                .await
                .map_err(|e| e.to_string())?
                .ok_or("missing strategy")?;
            if checked
                .insert(algo.clone(), record.revision)
                .is_some_and(|old| old != record.revision)
            {
                return Err("registry changed".into());
            }
            let r: serde_json::Value =
                serde_json::from_slice(&record.value).map_err(|e| e.to_string())?;
            let number = r["number"]
                .as_u64()
                .and_then(|n| u16::try_from(n).ok())
                .filter(|n| *n > 0)
                .ok_or("invalid permanent number")?;
            if r["strategy"] != strategy.as_str()
                || r["alias"] != self.alias.as_str()
                || r["venue"] != self.venue.as_str()
                || d.venue != self.venue
                || d.alias != self.alias
                || d.logical_id != id
                || d.permission != Permission::AllowManaged
            {
                return Err("strategy assignment conflict".into());
            }
            let mut children = BTreeMap::new();
            for (client, child) in d.value.children {
                if AlgoId::decode(&client).is_none_or(|a| a.number != number) || child.is_empty() {
                    return Err("invalid child assignment".into());
                }
                let key = format!(
                    "v1.{}.{}.{}",
                    self.venue,
                    self.alias,
                    client.to_ascii_lowercase()
                );
                let bytes = self
                    .bucket
                    .get(key)
                    .await
                    .map_err(|e| e.to_string())?
                    .ok_or("missing placement")?;
                let Envelope::V1(placement): Envelope<Placement> =
                    serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
                let m = placement.command;
                m.schema_read()?;
                let Command::Place(p) = m.command else {
                    return Err("expected limit".into());
                };
                if !matches!(placement.state, DispatchState::Sent)
                    || m.venue != self.venue
                    || m.alias != self.alias
                    || m.algo != algo
                    || m.strategy != *strategy
                    || m.client.is_some()
                    || p.cloid != client
                    || p.ticker != d.ticker
                    || p.trigger.is_some()
                    || p.attached.is_some()
                    || p.venue_reduce_only
                    || p.price <= galata_wire::Num::ZERO
                {
                    return Err("unconfirmed or conflicting placement".into());
                }
                let mut matches = placement.mappings.into_iter().filter(|(_, c)| *c == client);
                let (venue_id, _) = matches.next().ok_or("missing venue mapping")?;
                if matches.next().is_some() || venue_id.is_empty() {
                    return Err("ambiguous venue mapping".into());
                }
                children.insert(
                    client,
                    ChildBinding {
                        id: child,
                        venue_id,
                        side: p.side,
                        size: p.size,
                        price: Some(p.price),
                        reduce_only: p.reduce_only,
                    },
                );
            }
            roster.insert(
                id,
                Scoped {
                    venue: d.venue,
                    alias: d.alias,
                    ticker: d.ticker,
                    owner: d.owner,
                    intent_id: d.intent_id,
                    logical_id: d.logical_id,
                    permission: d.permission,
                    value: Binding {
                        algo_number: Some(number),
                        kind: d.value.kind,
                        children,
                    },
                },
            );
        }
        for (name, rev) in checked {
            if registry
                .entry(name)
                .await
                .map_err(|e| e.to_string())?
                .map(|r| r.revision)
                != Some(rev)
            {
                return Err("strategy changed during recovery".into());
            }
        }
        if self
            .bucket
            .entry(index)
            .await
            .map_err(|e| e.to_string())?
            .map(|r| r.revision)
            != Some(expected)
        {
            return Err("declarations changed during recovery".into());
        }
        Ok(roster)
    }
}

impl Checkpoint<'_> {
    /// Fenced startup entry point. The venue supplies inventory, never controller bindings.
    pub async fn recover_registered(
        &self,
        js: &async_nats::jetstream::Context,
        checkpoint_revision: u64,
        declaration_revision: u64,
        venue: &galata_exec_core::recovery::Inventory<()>,
        frames: &[galata_wire::Envelope],
    ) -> Result<
        (
            u64,
            galata_exec_core::recovery::Snapshot<super::Controllers>,
        ),
        String,
    > {
        let inventory = self
            .registered_inventory(js, declaration_revision, venue)
            .await?;
        self.restore_controllers(checkpoint_revision, &inventory, frames)
            .await
    }

    /// Retry a partial report publication while admission remains frozen.
    /// Read the committed revision before collecting fresh venue evidence.
    /// This operation cannot advance the checkpoint or replay any frames.
    pub async fn republish_registered(
        &self,
        js: &async_nats::jetstream::Context,
        checkpoint_revision: u64,
        declaration_revision: u64,
        venue: &galata_exec_core::recovery::Inventory<()>,
    ) -> Result<(), String> {
        let inventory = self
            .registered_inventory(js, declaration_revision, venue)
            .await?;
        let (revision, snapshot) = self
            .read::<super::Controllers>()
            .await?
            .ok_or("missing managed checkpoint")?;
        if revision != checkpoint_revision {
            return Err("stale managed checkpoint".into());
        }
        let verified = snapshot
            .restore_controllers(&inventory, &[])
            .map_err(|_| "unreconciled managed account")?;
        self.publish_controllers(revision, &verified, &inventory.managed)
            .await
    }

    async fn registered_inventory(
        &self,
        js: &async_nats::jetstream::Context,
        declaration_revision: u64,
        venue: &galata_exec_core::recovery::Inventory<()>,
    ) -> Result<galata_exec_core::recovery::Inventory<Roster>, String> {
        Ok(galata_exec_core::recovery::Inventory {
            venue: venue.venue.clone(),
            alias: venue.alias.clone(),
            open: venue.open.clone(),
            positions: venue.positions.clone(),
            managed: self.collect_roster(js, declaration_revision).await?,
        })
    }
}
