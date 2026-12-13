//! **The engine between its two streams and its record** (design D4), with no
//! I/O of the bus's: the async shell hands it each market message and each
//! command with their stream positions, and publishes what it returns.
//!
//! ```text
//!   start      the checkpoint (or a new engine), and the journal after it
//!   market     replays journaled commands that followed earlier market
//!              messages, then folds this one
//!   command    journals it (synced), then folds it
//!   outputs    numbered from the checkpoint's count: the same inputs number
//!              the same outputs, so the publication cursor can skip those
//!              already acknowledged
//! ```

use std::collections::VecDeque;

use galata_wire::Envelope;

use crate::core::command::Message;
use crate::core::{Config, Engine, Input};
use crate::store::{Checkpoint, Entry, Store, StoreError};

/// What one input came to, its outputs numbered.
#[derive(Debug, Default, PartialEq)]
pub struct Outputs {
    /// Each output with its number, in order.
    pub numbered: Vec<(u64, Envelope)>,
    /// Commands that changed nothing, and why.
    pub refusals: Vec<String>,
}

/// The engine, its stream positions, and its record.
pub struct Runner {
    engine: Engine,
    store: Store,
    market_seq: u64,
    order_seq: u64,
    outputs: u64,
    pending: VecDeque<Entry>,
    checkpointed_at: i64,
    checkpoint_micros: i64,
    started_fresh: bool,
}

impl Runner {
    /// Start from the record: the newest checkpoint, and every command
    /// journaled after it, to be put back as the market window is replayed.
    pub fn start(
        config: Config,
        store: Store,
        checkpoint_micros: i64,
    ) -> Result<Runner, StoreError> {
        let checkpoint = store.last_checkpoint()?;
        let started_fresh = checkpoint.is_none();
        let (engine, market_seq, order_seq, outputs) = match checkpoint {
            Some(c) => (
                Engine::restore(config, c.snapshot),
                c.market_seq,
                c.order_seq,
                c.outputs,
            ),
            None => (Engine::new(config), 0, 0, 0),
        };
        let pending: VecDeque<Entry> = store
            .journaled()?
            .into_iter()
            .filter(|e| e.order_seq > order_seq)
            .collect();
        let checkpointed_at = engine.now();
        Ok(Runner {
            engine,
            store,
            market_seq,
            order_seq,
            outputs,
            pending,
            checkpointed_at,
            checkpoint_micros,
            started_fresh,
        })
    }

    /// Whether there was no checkpoint: the market window is then read from
    /// each subject's last message, to know every instrument's newest state.
    pub fn started_fresh(&self) -> bool {
        self.started_fresh
    }

    /// The market-window sequence to read from.
    pub fn market_from(&self) -> u64 {
        self.market_seq + 1
    }

    /// The paper order sequence to read live commands from: after every one
    /// journaled.
    pub fn orders_from(&self) -> u64 {
        self.pending
            .back()
            .map_or(self.order_seq, |e| e.order_seq)
            .max(self.order_seq)
            + 1
    }

    /// Whether journaled commands are still waiting for the replay to reach
    /// them.
    pub fn replaying(&self) -> bool {
        !self.pending.is_empty()
    }

    /// The engine, to read.
    pub fn engine(&self) -> &Engine {
        &self.engine
    }

    /// The newest market sequence folded in.
    pub fn market_seq(&self) -> u64 {
        self.market_seq
    }

    /// The newest paper order sequence applied.
    pub fn order_seq(&self) -> u64 {
        self.order_seq
    }

    /// How many outputs the engine has produced.
    pub fn outputs(&self) -> u64 {
        self.outputs
    }

    /// One market message, at its sequence.
    pub fn market(&mut self, seq: u64, envelope: Envelope) -> Result<Outputs, StoreError> {
        let mut out = Outputs::default();
        while self
            .pending
            .front()
            .is_some_and(|e| e.after_market_seq < seq)
        {
            let entry = self.pending.pop_front().expect("front");
            self.apply(entry, &mut out);
        }
        let step = self.engine.fold(Input::Market(Box::new(envelope)));
        self.market_seq = seq;
        self.number(step, &mut out);
        self.maybe_checkpoint()?;
        Ok(out)
    }

    /// The replay has reached the window's end: put back what the journal
    /// holds after the last market message.
    pub fn caught_up(&mut self) -> Outputs {
        let mut out = Outputs::default();
        while let Some(entry) = self.pending.pop_front() {
            self.apply(entry, &mut out);
        }
        out
    }

    /// One live command, at its sequence: journaled and synced, then applied.
    /// One already journaled is not applied again.
    pub fn command(&mut self, order_seq: u64, message: Message) -> Result<Outputs, StoreError> {
        let mut out = Outputs::default();
        if order_seq < self.orders_from() {
            return Ok(out);
        }
        let entry = Entry {
            order_seq,
            after_market_seq: self.market_seq,
            message,
        };
        self.store.journal(&entry)?;
        self.apply(entry, &mut out);
        self.maybe_checkpoint()?;
        Ok(out)
    }

    /// Write a checkpoint now.
    pub fn checkpoint(&mut self) -> Result<(), StoreError> {
        // The skip starts with the checkpoint that records it, never between
        // two, so a replay from any checkpoint numbers outputs as they were.
        self.engine.skip_unchanged_sets();
        self.store.checkpoint(&Checkpoint {
            market_seq: self.market_seq,
            order_seq: self.order_seq,
            outputs: self.outputs,
            snapshot: self.engine.snapshot(),
        })?;
        self.checkpointed_at = self.engine.now();
        Ok(())
    }

    fn apply(&mut self, entry: Entry, out: &mut Outputs) {
        let step = self.engine.fold(Input::Command {
            seq: entry.order_seq,
            message: Box::new(entry.message),
        });
        self.order_seq = entry.order_seq;
        self.number(step, out);
    }

    fn number(&mut self, step: crate::core::Step, out: &mut Outputs) {
        for envelope in step.envelopes {
            self.outputs += 1;
            out.numbered.push((self.outputs, envelope));
        }
        out.refusals.extend(step.refusals);
    }

    fn maybe_checkpoint(&mut self) -> Result<(), StoreError> {
        if self.engine.now() - self.checkpointed_at >= self.checkpoint_micros
            && self.pending.is_empty()
        {
            self.checkpoint()?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::command::{Command, OrderType, Place, SCHEMA, TimeInForce};
    use galata_wire::{Account, Event, Instrument, Num, Quote, Side, Ticker, Trade, Venue};
    use std::str::FromStr;

    const SEC: i64 = 1_000_000;

    fn n(v: &str) -> Num {
        Num::from_str(v).unwrap()
    }

    fn market(at: i64, event: Event) -> Envelope {
        Envelope::new(
            Venue::new("hyperliquid").unwrap(),
            Ticker::new("BTC").unwrap(),
            Some(at),
            at,
            event,
        )
    }

    fn quote(at: i64, bid: &str, ask: &str) -> Envelope {
        market(
            at,
            Event::Quote(Quote {
                bid_px: Some(n(bid)),
                ask_px: Some(n(ask)),
                bid_sz: Some(n("5")),
                ask_sz: Some(n("5")),
                bid_spread: None,
                ask_spread: None,
            }),
        )
    }

    fn instrument(at: i64) -> Envelope {
        market(
            at,
            Event::Instrument(Instrument {
                tick_size: n("0.1"),
                lot_size: n("0.001"),
                min_size: n("0.001"),
                contract_type: "perp".into(),
                base: "BTC".into(),
                quote: "USDC".into(),
                hours: "24/7".into(),
                active: true,
                venue_index: None,
                ui_multiplier: None,
                observed_at: 0,
                strike: None,
                expiry_micros: None,
                right: None,
                venue_symbol: None,
                dex: None,
                price_figures: None,
                min_notional: None,
                max_leverage: Some(40),
                isolated_only: None,
                asset_class: None,
                asset_class_source: None,
            }),
        )
    }

    fn message(at: i64, command: Command) -> Message {
        Message {
            schema: SCHEMA,
            alias: Account::new("alpha").unwrap(),
            client: "operator".into(),
            received_micros: at,
            command,
        }
    }

    fn limit(id: &str, price: &str) -> Command {
        Command::Place(Place {
            order_id: id.into(),
            client_order_id: format!("c-{id}"),
            venue: Venue::new("hyperliquid").unwrap(),
            ticker: Ticker::new("BTC").unwrap(),
            side: Side::Bid,
            size: n("1"),
            order_type: OrderType::Limit,
            limit_price: Some(n(price)),
            time_in_force: TimeInForce::Gtc,
            reduce_only: false,
            strategy: "hyperliquid".into(),
        })
    }

    /// The market stream: sequence and envelope.
    fn window() -> Vec<(u64, Envelope)> {
        let mut w = vec![(1, instrument(SEC)), (2, quote(2 * SEC, "100", "101"))];
        for i in 3..40u64 {
            let at = i as i64 * 60 * SEC;
            w.push((i, quote(at, "100", "101")));
            if i % 5 == 0 {
                w.push((
                    i * 1000,
                    market(
                        at + 1,
                        Event::Trade(Trade {
                            price: n("99"),
                            size: n("0.3"),
                            aggressor: Side::Ask,
                            trade_id: None,
                        }),
                    ),
                ));
            }
        }
        w.sort_by_key(|(_, e)| e.recv_micros);
        // Sequences in delivery order.
        w.into_iter()
            .enumerate()
            .map(|(i, (_, e))| (i as u64 + 1, e))
            .collect()
    }

    /// Commands arriving after the market message at the given index.
    fn commands() -> Vec<(usize, u64, Command)> {
        vec![
            (1, 1, Command::Create { cash: n("1000") }),
            (3, 2, limit("a", "100")),
            (20, 3, limit("b", "100")),
            (
                30,
                4,
                Command::Cancel {
                    order_id: "b".into(),
                },
            ),
        ]
    }

    /// Run the whole window live, crashing (dropping the runner) after the
    /// market message at `crash_at`, then starting again from the record.
    fn run(crash_at: Option<usize>) -> Vec<(u64, String)> {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("paper");
        let mut published: Vec<(u64, String)> = Vec::new();
        let keep = |out: Outputs, published: &mut Vec<(u64, String)>| {
            for (n, e) in out.numbered {
                if published.last().is_none_or(|(last, _)| n > *last) {
                    published.push((n, serde_json::to_string(&e).unwrap()));
                }
            }
        };
        let window = window();
        let commands = commands();
        let mut runner =
            Runner::start(Config::default(), Store::open(&root).unwrap(), 5 * 60 * SEC).unwrap();
        let mut i = 0;
        while i < window.len() {
            let (seq, envelope) = window[i].clone();
            let out = runner.market(seq, envelope).unwrap();
            keep(out, &mut published);
            for (after, order_seq, command) in &commands {
                if *after == i {
                    let at = window[i].1.recv_micros;
                    let out = runner
                        .command(*order_seq, message(at, command.clone()))
                        .unwrap();
                    // Crashing here: journaled and synced, never published.
                    if crash_at != Some(i) {
                        keep(out, &mut published);
                    }
                }
            }
            if crash_at == Some(i) {
                // The process dies. Start again: replay the window from the
                // checkpoint, putting back the journal; the publication
                // cursor skips what was already published.
                drop(runner);
                runner =
                    Runner::start(Config::default(), Store::open(&root).unwrap(), 5 * 60 * SEC)
                        .unwrap();
                let from = runner.market_from();
                let mut j = window
                    .iter()
                    .position(|(s, _)| *s >= from)
                    .unwrap_or(window.len());
                while j <= i {
                    let (seq, envelope) = window[j].clone();
                    let out = runner.market(seq, envelope).unwrap();
                    keep(out, &mut published);
                    j += 1;
                }
                keep(runner.caught_up(), &mut published);
                assert!(!runner.replaying());
            }
            i += 1;
        }
        published
    }

    #[test]
    fn a_restart_publishes_nothing_twice_and_misses_nothing() {
        let straight = run(None);
        assert!(
            straight.iter().any(|(_, e)| e.contains("trade_through")),
            "the window fills orders"
        );
        // 3 and 20 are where commands arrive: the crash falls between the
        // journal and the publication.
        for crash in [2, 3, 4, 12, 20, 21, 25, 30, 31, 40] {
            assert_eq!(
                run(Some(crash)),
                straight,
                "crash after market message {crash}"
            );
        }
    }

    #[test]
    fn a_command_already_journaled_is_not_applied_twice() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("paper")).unwrap();
        let mut runner = Runner::start(Config::default(), store, SEC).unwrap();
        let first = runner
            .command(1, message(1, Command::Create { cash: n("1") }))
            .unwrap();
        assert!(!first.numbered.is_empty());
        let again = runner
            .command(1, message(1, Command::Create { cash: n("1") }))
            .unwrap();
        assert!(again.numbered.is_empty() && again.refusals.is_empty());
        assert_eq!(runner.orders_from(), 2);
    }
}
