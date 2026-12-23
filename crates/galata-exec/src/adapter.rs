//! Live adapters retain their own signers, account gates and venue state.
use crate::{
    derive::DeriveVenue,
    derive_exec::DeriveExec,
    exec::{Exec, Outcome},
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

/// Consume the mappings once, before acknowledging the dispatch result.
pub(crate) trait LiveAdapter: Adapter<Input = Delivery, Output = Outcome> {
    fn mappings(&mut self) -> Vec<(String, String)>;
    fn recovery_blocked(&self, alias: &str) -> bool;
}
impl<V: Venue> LiveAdapter for Exec<V> {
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
