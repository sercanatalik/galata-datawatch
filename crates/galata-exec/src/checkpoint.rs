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
    /// Atomically claim an already fenced account. A stale read cannot win
    /// against a writer that has advanced the revision. This is not signer fencing.
    pub async fn handover<T: Serialize + DeserializeOwned + PartialEq>(
        &self,
        observed: &galata_exec_core::recovery::Inventory<T>,
    ) -> Result<(u64, Snapshot<T>), String> {
        let (rev, s) = self.read().await?.ok_or("missing execution checkpoint")?;
        if !s.ready_for_handover(Some(observed)) {
            return Err("unreconciled account".into());
        }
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
