//! Live adapters retain their own signers, account gates and venue state.
use crate::{
    derive::DeriveVenue,
    derive_exec::DeriveExec,
    exec::{Exec, Outcome},
    live_checkpoint::Released,
    venue::Venue,
};
use galata_exec_core::Adapter;
use galata_wire::exec::Message;

/// A stream delivery, including the evidence needed for duplicate checks.
pub struct Delivery {
    /// Validated by the receiving executor before signing.
    pub message: Message,
    /// The stream delivered this command previously.
    pub redelivered: bool,
}

impl<V: Venue> Adapter for Exec<V> {
    type Input = Delivery;
    type Output = Outcome;
    async fn dispatch(&mut self, d: Delivery) -> Outcome {
        self.handle(&d.message, d.redelivered).await
    }
}
impl<V: DeriveVenue> Adapter for DeriveExec<V> {
    type Input = Delivery;
    type Output = Outcome;
    async fn dispatch(&mut self, d: Delivery) -> Outcome {
        self.handle(&d.message, d.redelivered).await
    }
}

type Sessions = std::collections::BTreeMap<String, crate::live_checkpoint::Session>;

/// Consume the mappings once, before acknowledging the dispatch result.
pub(crate) trait LiveAdapter: Adapter<Input = Delivery, Output = Outcome> {
    fn mappings(&mut self) -> Vec<(String, String)>;
    fn recovery_blocked(&self, alias: &str) -> bool;
    fn session(&mut self, alias: &str) -> Option<&mut crate::live_checkpoint::Session> {
        self.sessions_and_report().0.get_mut(alias)
    }
    fn sessions_and_report(&mut self) -> (&mut Sessions, &mut crate::exec::Report);
    /// Withdrawals given up with a blocked account, not yet told to their
    /// strategies.
    fn released(&mut self) -> &mut Vec<Released>;
    fn block(&mut self, alias: &str, why: &'static str) {
        tracing::error!(alias, why, "account checkpoint requires reconciliation");
        let (sessions, report) = self.sessions_and_report();
        let given_up = sessions.remove(alias).map(|s| s.withdrawals());
        report
            .accounts
            .entry(alias.to_owned())
            .or_default()
            .recovery_blocked = true;
        // Nothing here retries them any more: their strategies must.
        self.released().extend(
            given_up
                .into_iter()
                .flatten()
                .map(|(strategy, cloid)| Released {
                    alias: alias.to_owned(),
                    strategy,
                    cloid,
                }),
        );
    }

    async fn observe_account(&mut self, alias: &str, frame: &galata_wire::Envelope) {
        if let Some(s) = self.session(alias)
            && let Err(why) = s.ledger(frame).await
        {
            self.block(alias, why);
        }
    }
}
impl<V: Venue> LiveAdapter for Exec<V> {
    fn sessions_and_report(&mut self) -> (&mut Sessions, &mut crate::exec::Report) {
        (&mut self.sessions, &mut self.report)
    }
    fn released(&mut self) -> &mut Vec<Released> {
        &mut self.released
    }
    fn recovery_blocked(&self, alias: &str) -> bool {
        self.report
            .accounts
            .get(alias)
            .is_some_and(|a| a.recovery_blocked)
    }
    fn mappings(&mut self) -> Vec<(String, String)> {
        self.take_learned()
    }
}
impl<V: DeriveVenue> LiveAdapter for DeriveExec<V> {
    fn sessions_and_report(&mut self) -> (&mut Sessions, &mut crate::exec::Report) {
        (&mut self.sessions, &mut self.report)
    }
    fn released(&mut self) -> &mut Vec<Released> {
        &mut self.released
    }
    fn recovery_blocked(&self, alias: &str) -> bool {
        self.report
            .accounts
            .get(alias)
            .is_some_and(|a| a.recovery_blocked)
    }
    fn mappings(&mut self) -> Vec<(String, String)> {
        self.take_learned()
    }
}
