//! CAS store for the versioned execution path. No fallback to unconditional writes.
use async_nats::jetstream::kv;
use galata_exec_core::recovery::Snapshot;
use galata_wire::{Account, Venue, execution::Envelope};
use serde::{Serialize, de::DeserializeOwned};

/// A single account key. The caller supplies a private, persistent KV bucket.
pub struct Checkpoint<'a> {
    bucket: &'a kv::Store,
    key: String,
    venue: Venue,
    alias: Account,
}
impl<'a> Checkpoint<'a> {
    /// Length-prefix the venue to disambiguate token boundaries.
    pub fn new(bucket: &'a kv::Store, venue: Venue, alias: Account) -> Self {
        let key = format!("v1.{}.{}.{}", venue.as_str().len(), venue, alias);
        Self {
            bucket,
            key,
            venue,
            alias,
        }
    }
    /// Missing and unreadable state require separate recovery decisions.
    pub async fn read<T: DeserializeOwned>(&self) -> Result<Option<(u64, Snapshot<T>)>, String> {
        let Some(e) = self
            .bucket
            .entry(self.key.clone())
            .await
            .map_err(|e| e.to_string())?
        else {
            return Ok(None);
        };
        let Envelope::V1(s): Envelope<Snapshot<T>> =
            serde_json::from_slice(&e.value).map_err(|e| e.to_string())?;
        self.check(&s)?;
        Ok(Some((e.revision, s)))
    }
    fn check<T>(&self, s: &Snapshot<T>) -> Result<(), String> {
        if self.venue != s.venue || self.alias != s.alias {
            return Err("account mismatch".into());
        }
        Ok(())
    }
    /// Use zero only on first creation. On any failure discard staged effects.
    pub async fn commit<T: Serialize>(
        &self,
        expected: u64,
        s: &Snapshot<T>,
    ) -> Result<u64, String> {
        self.check(s)?;
        let data = serde_json::to_vec(&Envelope::V1(s)).map_err(|e| e.to_string())?;
        self.bucket
            .update(&self.key, data.into(), expected)
            .await
            .map_err(|e| e.to_string())
    }
}

impl Checkpoint<'_> {
    /// Claim an already fenced account using the revision read before collecting
    /// inventory. On conflict discard the inventory and repeat both reads.
    pub async fn handover<T: Serialize + DeserializeOwned + PartialEq>(
        &self,
        expected_revision: u64,
        observed: &galata_exec_core::recovery::Inventory<T>,
    ) -> Result<(u64, Snapshot<T>), String> {
        let previous = self.read().await?.ok_or("missing execution checkpoint")?;
        if previous.0 != expected_revision {
            return Err("checkpoint changed during inventory collection".into());
        }
        self.recover(previous, observed, std::iter::empty()).await
    }

    /// Replay authoritative evidence without emitting commands. A failed
    /// comparison discards the whole batch, including any validated prefix.
    pub async fn recover<T: Serialize + PartialEq>(
        &self,
        previous: (u64, Snapshot<T>),
        observed: &galata_exec_core::recovery::Inventory<T>,
        facts: impl IntoIterator<Item = galata_exec_core::recovery::Observation>,
    ) -> Result<(u64, Snapshot<T>), String> {
        let (rev, s) = previous;
        if rev == 0 {
            return Err("missing execution checkpoint".into());
        }
        let s = s
            .recover(facts, observed)
            .map_err(|_| "unreconciled account")?;
        let claimed = self.commit(rev, &s).await?;
        Ok((claimed, s))
    }

    /// Consume the previous state to prevent accidental reuse on a CAS
    /// failure. Only return send effects after the decision is durable.
    pub async fn transition<T: Serialize>(
        &self,
        previous: (u64, Snapshot<T>),
        id: &str,
        at: i64,
        event: galata_exec_core::Event,
    ) -> Result<((u64, Snapshot<T>), galata_exec_core::Effect), String> {
        let (rev, mut snapshot) = previous;
        let effect = snapshot
            .stage(id, at, event)
            .map_err(|e| format!("invalid transition {e:?}"))?;
        let revision = self.commit(rev, &snapshot).await?;
        Ok(((revision, snapshot), effect))
    }
}

// The durable dispatch boundary is narrower than an account snapshot. A
// placement can be claimed without fabricating a reconciled venue inventory.
use crate::exec::Outcome;
use galata_wire::exec::{Command, Message};
use serde::Deserialize;
use std::time::Duration;
use tokio::time::timeout;

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum DispatchState {
    Pending,
    Sent,
    Repeat,
    Refused,
    VenueRefused,
    Unknown,
}

#[derive(Serialize, Deserialize)]
struct Placement {
    command: Message,
    state: DispatchState,
    // (venue order ID, client order ID). Older claims have no mapping.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    mappings: Vec<(String, String)>,
}

pub(crate) struct Claim {
    bucket: kv::Store,
    key: String,
    revision: u64,
}

// Bound time spent waiting in the same loop that observes protective cancels.
const WRITE_LIMIT: Duration = Duration::from_secs(1);
const UNCERTAIN: &str = "placement outstanding or journal unavailable, reconcile before retry";

impl Claim {
    pub(crate) async fn begin(
        js: &async_nats::jetstream::Context,
        m: &Message,
    ) -> Result<Self, Outcome> {
        timeout(WRITE_LIMIT, Self::reserve(js, m))
            .await
            .unwrap_or_else(|_| Err(Outcome::Failed(UNCERTAIN.into())))
    }

    async fn reserve(js: &async_nats::jetstream::Context, m: &Message) -> Result<Self, Outcome> {
        let cloid = match &m.command {
            Command::Place(p) => &p.cloid,
            Command::PlaceTwap(t) => &t.cloid,
            _ => return Err(Outcome::Refused("not a placement".into())),
        };
        if !cloid
            .strip_prefix("0x")
            .is_some_and(|s| s.len() == 32 && s.bytes().all(|b| b.is_ascii_hexdigit()))
        {
            return Err(Outcome::Refused("invalid placement client id".into()));
        }
        let key = format!("v1.{}.{}.{}", m.venue, m.alias, cloid.to_ascii_lowercase());
        let unknown = || Outcome::Failed(UNCERTAIN.into());
        let bucket = js
            .get_key_value(galata_broker::streams::PLACEMENTS_BUCKET)
            .await
            .map_err(|_| unknown())?;
        let pending = Envelope::V1(Placement {
            command: m.clone(),
            state: DispatchState::Pending,
            mappings: Vec::new(),
        });
        let bytes = serde_json::to_vec(&pending).map_err(|_| unknown())?;
        match bucket.update(&key, bytes.into(), 0).await {
            Ok(revision) => Ok(Self {
                bucket,
                key,
                revision,
            }),
            Err(_) => {
                // Never treat a failed CAS as authorization to resend, even
                // when a direct read is stale or an acknowledgement was lost.
                let entry = bucket
                    .entry(key)
                    .await
                    .map_err(|_| unknown())?
                    .ok_or_else(unknown)?;
                let Envelope::V1(previous): Envelope<Placement> =
                    serde_json::from_slice(&entry.value).map_err(|_| unknown())?;
                let old = previous.command;
                if old.venue != m.venue
                    || old.alias != m.alias
                    || old.algo != m.algo
                    || old.client != m.client
                    || old.strategy != m.strategy
                    || old.command != m.command
                {
                    return Err(Outcome::Failed(
                        "placement identity conflict, reconcile before retry".into(),
                    ));
                }
                Err(match previous.state {
                    DispatchState::Pending | DispatchState::Unknown => unknown(),
                    DispatchState::Sent | DispatchState::Repeat => Outcome::Repeat,
                    DispatchState::Refused => {
                        Outcome::Refused("previously refused by executor".into())
                    }
                    DispatchState::VenueRefused => {
                        Outcome::VenueRefused("previously refused by venue".into())
                    }
                })
            }
        }
    }

    pub(crate) async fn complete(
        self,
        m: &Message,
        outcome: &Outcome,
        mappings: &[(String, String)],
    ) -> Result<(), String> {
        let state = match outcome {
            Outcome::Sent(_) => DispatchState::Sent,
            Outcome::Repeat => DispatchState::Repeat,
            Outcome::Failed(_) => DispatchState::Unknown,
            Outcome::Refused(_) => DispatchState::Refused,
            Outcome::VenueRefused(_) => DispatchState::VenueRefused,
        };
        let bytes = serde_json::to_vec(&Envelope::V1(Placement {
            command: m.clone(),
            state,
            mappings: mappings.to_vec(),
        }))
        .map_err(|e| e.to_string())?;
        timeout(
            WRITE_LIMIT,
            self.bucket.update(self.key, bytes.into(), self.revision),
        )
        .await
        .map_err(|_| "placement result write timed out".to_string())?
        .map_err(|e| e.to_string())?;
        Ok(())
    }
}

use galata_exec_core::recovery::controllers::{Controllers, Roster};
use galata_wire::execution::{Owner, RecoveredControllers};

impl Checkpoint<'_> {
    /// Restore an already fenced controller set from an independently checked
    /// roster and venue inventory. The supplied revision must predate the read.
    /// Recovery cannot call a strategy, schedule retries or send venue orders.
    pub async fn restore_controllers(
        &self,
        expected: u64,
        inventory: &galata_exec_core::recovery::Inventory<Roster>,
        frames: &[galata_wire::Envelope],
    ) -> Result<(u64, Snapshot<Controllers>), String> {
        let (revision, state) = self
            .read::<Controllers>()
            .await?
            .ok_or("missing managed checkpoint")?;
        if revision != expected || expected == 0 {
            return Err("stale managed checkpoint".into());
        }
        let candidate = state
            .restore_controllers(inventory, frames)
            .map_err(|_| "unreconciled managed account")?;
        let claimed = self.commit(expected, &candidate).await?;
        self.publish_controllers(claimed, &candidate, &inventory.managed)
            .await?;
        Ok((claimed, candidate))
    }

    async fn publish_controllers(
        &self,
        claimed: u64,
        candidate: &Snapshot<Controllers>,
        roster: &Roster,
    ) -> Result<(), String> {
        let mut published = std::collections::BTreeSet::new();
        for scope in roster.values() {
            let (Owner::Strategy(strategy), Some(number)) = (&scope.owner, scope.value.algo_number)
            else {
                continue;
            };
            if !published.insert(number) {
                continue;
            }
            let report = RecoveredControllers {
                venue: self.venue.clone(),
                alias: self.alias.clone(),
                strategy: strategy.clone(),
                number,
                revision: claimed,
                controllers: candidate.controller_reports(&scope.owner),
            };
            self.publish_recovery(&report).await.map_err(|why| {
                format!("managed checkpoint {claimed} committed, report publication failed: {why}")
            })?;
        }
        Ok(())
    }
}

impl Checkpoint<'_> {
    // A slow publisher must never replace a newer recovery with an earlier one.
    async fn publish_recovery(&self, report: &RecoveredControllers) -> Result<(), String> {
        let key = galata_broker::streams::recovery_report_key(
            self.venue.as_str(),
            self.alias.as_str(),
            report.number,
        );
        if !report.matches_assignment(
            self.venue.as_str(),
            self.alias.as_str(),
            &report.strategy,
            report.number,
        ) {
            return Err("invalid report scope".into());
        }
        let bytes = serde_json::to_vec(&Envelope::V1(report)).map_err(|e| e.to_string())?;
        for _ in 0..3 {
            let expected = match self.bucket.entry(&key).await.map_err(|e| e.to_string())? {
                None => 0,
                Some(e) => {
                    let Envelope::V1(old): Envelope<RecoveredControllers> =
                        serde_json::from_slice(&e.value).map_err(|e| e.to_string())?;
                    if old.revision == report.revision && &old != report {
                        return Err("conflicting controller report at the same revision".into());
                    }
                    if old.revision >= report.revision {
                        return Ok(());
                    }
                    e.revision
                }
            };
            if self
                .bucket
                .update(&key, bytes.clone().into(), expected)
                .await
                .is_ok()
            {
                return Ok(());
            }
        }
        Err("report could not be stored".into())
    }
}

/// Non-expiring interlock for cooperating journaled signers on one broker.
/// Drop deliberately retains the claim. Only a stopped signer may release.
#[must_use]
pub struct SignerClaim {
    bucket: kv::Store,
    key: String,
    revision: u64,
}

impl SignerClaim {
    /// Acquire before reading key material. Never steal on timeout.
    pub async fn acquire(client: async_nats::Client, venue: &str) -> Result<Self, String> {
        use async_nats::jetstream::stream::{DiscardPolicy, RetentionPolicy, StorageType};
        let venue = Venue::new(venue).map_err(|e| e.to_string())?;
        let bucket = async_nats::jetstream::new(client)
            .get_key_value(galata_broker::streams::PLACEMENTS_BUCKET)
            .await
            .map_err(|e| e.to_string())?;
        let config = bucket
            .status()
            .await
            .map_err(|e| e.to_string())?
            .info
            .config;
        if config.storage != StorageType::File
            || config.discard != DiscardPolicy::New
            || config.retention != RetentionPolicy::Limits
            || !config.max_age.is_zero()
        {
            return Err("unsafe placement store for signer ownership".into());
        }
        let key = format!("v1.signer.{venue}");
        let note = format!(
            "pid={} started_ms={}",
            std::process::id(),
            crate::venue::now_ms()
        );
        let revision = bucket
            .create(&key, note.into())
            .await
            .map_err(|e| format!("cannot claim {key}, verify prior signer shutdown: {e}"))?;
        tracing::info!(%key, revision, "acquired executor signer claim");
        Ok(Self {
            bucket,
            key,
            revision,
        })
    }

    /// Refuse to remove any successor's claim.
    pub async fn release(self) -> Result<(), String> {
        self.bucket
            .delete_expect_revision(&self.key, Some(self.revision))
            .await
            .map_err(|e| {
                format!(
                    "cannot release {} revision {}: {e}",
                    self.key, self.revision
                )
            })
    }
}
pub mod roster;

/// Single-order withdrawal ownership.
pub mod withdrawals;
