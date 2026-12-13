//! What the broker keeps, **declared beside who may publish it**.
//!
//! ```text
//!   grants::table()     who may publish and subscribe to what
//!   streams::table()    what the broker stores, and for how long
//! ```
//!
//! Streams cut by subject root, because the roots want different things
//! kept:
//!
//! ```text
//!   MARKETS       markets.>          two hours, within a byte cap    lossy; holes declared
//!   ACCOUNTS      accounts.>         seven days, within a byte cap   complete; acknowledged
//!   RISK          risk.>             seven days, within a byte cap   complete; acknowledged
//!   STATUS        status.>           the last message per subject    each venue's latest
//!   LISTINGS      listings.>         the last message per subject    what each venue lists
//!   KV_WATCHLIST  $KV.WATCHLIST.>    a key-value bucket              what is watched
//!   KV_STRATEGIES $KV.STRATEGIES.>   a key-value bucket, history 64  each order's strategy override
//!   PAPER_ORDERS  paper.orders.>     seven days, duplicates refused  paper orders; acknowledged
//!   KV_ALGOS      $KV.ALGOS.>        a key-value bucket              each algo's record
//!   ALGO_CHANGES  algos.changes.>    kept, no limit                  every change to a record
//!   EXEC_ORDERS   exec.orders.>      seven days, duplicates refused  real algo orders; acknowledged
//!   STRATEGY_WINDOW strategies.>     seven days                      each strategy's own book
//!   KV_EXEC       $KV.EXEC.>         a key-value bucket, history 64  each execution account's halt
//! ```
//!
//! **Real algo orders are a log of commands** (`add-hyperliquid-algo-execution`),
//! as paper orders are: galata-markets alone publishes them, each with a
//! message id, and galata-exec alone reads them, in order, once each. Its
//! outcome is the strategy window, which galata-exec alone publishes: each
//! strategy's fills, orders and positions on a shared real account, the newest
//! complete set of each kind the last message on its subject.
//!
//! **An algo's record is a bucket, its changes a log** (`add-algo-runner`,
//! design D2): the bucket holds what an algo is now — its strategy, its paper
//! account, whether it is enabled — and the runner and galata-markets watch
//! it; the log keeps every change for good, because a bucket's history is
//! capped and the registry's history must not be. galata-markets alone writes
//! both.
//!
//! **Paper orders are a log of commands** (`add-paper-trading`, design D2):
//! galata-markets alone publishes them, each with a message id, so a retried
//! request within the duplicate window is stored once; galata-paper reads them
//! in order. The stream is transport, not the durable log: galata-paper
//! journals each command it applies.
//!
//! **The watchlist is a bucket** (`dynamic-watchlist-on-bus`, design D1): one
//! key per entry, `<venue>.<dex>.<name>`, its latest value and a short history
//! of its changes, kept until removed. galata-markets alone writes it; each
//! capture watches its own venue's keys.
//!
//! **The market window only has to reach back to where the tape ends.** The
//! tape is projected hourly at :40, so it trails "now" by up to about 65
//! minutes; two hours leaves room for a late or failed projection. Its holes
//! are not prevented but declared: capture sends a gap with the cause
//! `unpublished` for every span it archived and could not publish, and a
//! consumer fetches that span from history.
//!
//! **Account data is complete**: a fill missed is a wrong position. The broker
//! acknowledges each message only once stored, and its publisher republishes
//! what was not acknowledged from its own record.
//!
//! **Every stream fits the broker's file store** (`cap-bus-streams`). A stream
//! with no byte cap is bounded only by the store, and a full store refuses
//! account messages as readily as market ones. On 2026-12-05 `ACCOUNTS`,
//! uncapped, held 3.02 GB of the 4 GiB store, twelve times its projected
//! week. So the large streams carry a byte cap beside their age, the oldest
//! removed at whichever limit comes first, and [`FILE_STORE_BYTES`] is
//! budgeted: the caps and a stated allowance for each small uncapped stream
//! ([`UNCAPPED_ALLOWANCE`]) leave a quarter of the store free. The ledger's record, not
//! the stream, is the complete history; a read from before what the stream
//! holds is refused as aged.
//!
//! **Applied by the broker's start, and by nothing else** (`galata-bus`), with
//! the one identity that may create, update and read streams
//! ([`crate::grants::BUS_ADMIN`]). A producer publishes into a stream and can
//! neither change nor delete one.

use std::time::Duration;

use async_nats::jetstream::stream::{Config, DiscardPolicy, RetentionPolicy, StorageType};

/// How long the market window keeps a message.
pub const MARKET_WINDOW: Duration = Duration::from_secs(2 * 60 * 60);

const MIB: i64 = 1024 * 1024;

/// The market window's byte cap: age, not size, is what should remove a
/// message. Two hours of fifty instruments is about 1.04 GB, as measured on
/// the deployment with nine (`design/measured.md`, "The bus's window, full"):
/// a message stored is about 330 bytes and an instrument about nine messages a
/// second. 1 GiB is about that, and more than twice the 0.43 GB the window
/// held on 2026-12-05 with today's instruments, inside the store's budget
/// (`cap-bus-streams`).
pub const MARKET_WINDOW_BYTES: i64 = 1024 * MIB;

/// How long account data is kept.
pub const ACCOUNTS_KEPT: Duration = Duration::from_secs(7 * 24 * 60 * 60);

/// The account stream's byte cap, beside its seven days: about 3.5 days at the
/// 0.43 GB a day it gained in the week to 2026-12-05 (`design/measured.md`,
/// "What fills the account stream"), and about six times the week projected
/// for it before a paper account held positions.
pub const ACCOUNTS_BYTES: i64 = 1536 * MIB;

/// The risk stream's byte cap, beside its seven days: about 2.7 times the
/// 95 MB it held on 2026-12-05.
pub const RISK_BYTES: i64 = 256 * MIB;

/// The broker's file store, `max_file_store` in `config/nats-server.conf`
/// (the server reads `4GB` as GiB).
pub const FILE_STORE_BYTES: i64 = 4096 * MIB;

/// **What each stream with no byte cap is allowed in the budget**: bounded by
/// message count or small by nature, each named so that a new uncapped stream
/// must be sized before it is deployed.
pub const UNCAPPED_ALLOWANCE: [(&str, i64); 11] = [
    (STATUS_STREAM, MIB),
    (LISTINGS_STREAM, 16 * MIB),
    (WATCHLIST_STREAM, MIB),
    (STRATEGIES_STREAM, 16 * MIB),
    (PAPER_ORDER_STREAM, 64 * MIB),
    (ALGOS_STREAM, MIB),
    (ALGO_CHANGES_STREAM, 16 * MIB),
    (EXEC_ORDER_STREAM, 64 * MIB),
    (STRATEGY_WINDOW_STREAM, 64 * MIB),
    (EXEC_STREAM, MIB),
    // A few hundred bytes a TWAP, one key each, history one.
    (EXEC_TWAPS_STREAM, 4 * MIB),
];

/// The bytes the table may come to: each cap, and each uncapped stream's
/// allowance, or `Err` naming a stream with neither.
pub fn budgeted(streams: &[Stream]) -> Result<i64, String> {
    let mut total = 0;
    for stream in streams {
        total += if stream.max_bytes > 0 {
            stream.max_bytes
        } else {
            UNCAPPED_ALLOWANCE
                .iter()
                .find(|(name, _)| *name == stream.name)
                .map(|(_, bytes)| *bytes)
                .ok_or_else(|| format!("{} has no byte cap and no allowance", stream.name))?
        };
    }
    Ok(total)
}

/// How long the paper order stream refuses a message id it already stored:
/// longer than any client's retry of one request.
pub const PAPER_ORDERS_DEDUP: Duration = Duration::from_secs(10 * 60);

/// How many changes the watchlist keeps per key: enough to say when an entry
/// was added and when it was removed.
pub const WATCHLIST_HISTORY: i64 = 5;

/// What a stream is for, which decides the settings a key-value bucket needs
/// beyond its limits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// A window or a log: the oldest is discarded at a limit.
    Log,
    /// A key-value bucket, as `async-nats` and the `nats` tooling open one by
    /// its bucket name: new writes refused rather than old keys dropped at a
    /// limit, a key's history rolled up, the stream itself never deleted
    /// through a message, and a key read directly.
    KeyValue,
}

/// One stream the broker keeps.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stream {
    /// A log or a key-value bucket.
    pub kind: Kind,
    /// Its name, which is also how its management subjects are spelled.
    pub name: &'static str,
    /// The subjects it stores.
    pub subjects: Vec<String>,
    /// How long a message is kept; zero is "no age limit".
    pub max_age: Duration,
    /// Its byte cap; `-1` is "no cap".
    pub max_bytes: i64,
    /// How many messages each subject keeps; `-1` is "no limit".
    pub max_messages_per_subject: i64,
    /// How long a message id already stored is refused; zero is the broker's
    /// default.
    pub duplicate_window: Duration,
}

impl Stream {
    /// The configuration the broker applies, on file storage, discarding the
    /// oldest when a limit is reached.
    pub fn config(&self) -> Config {
        let key_value = self.kind == Kind::KeyValue;
        Config {
            name: self.name.to_string(),
            subjects: self.subjects.clone(),
            max_age: self.max_age,
            max_bytes: self.max_bytes,
            max_messages_per_subject: self.max_messages_per_subject,
            storage: StorageType::File,
            retention: RetentionPolicy::Limits,
            discard: if key_value {
                DiscardPolicy::New
            } else {
                DiscardPolicy::Old
            },
            allow_rollup: key_value,
            deny_delete: key_value,
            allow_direct: key_value,
            num_replicas: 1,
            duplicate_window: self.duplicate_window,
            ..Default::default()
        }
    }
}

/// What applying one stream came to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Applied {
    /// Created or updated to the table's settings; what it holds now.
    Held {
        /// The stream.
        name: &'static str,
        /// Messages it holds.
        messages: u64,
        /// Bytes it holds.
        bytes: u64,
    },
    /// Not applied, and why — said by name, because the broker serves on
    /// without it and nothing else would say so.
    Failed {
        /// The stream.
        name: &'static str,
        /// What the broker said.
        reason: String,
    },
}

/// A client connected as [`crate::grants::BUS_ADMIN`] ([`connect_admin`]).
pub type AdminClient = async_nats::Client;

/// What a stream holds — its messages and bytes — or `None` where the broker
/// has no such stream, or will not say.
pub async fn held(client: &AdminClient, name: &str) -> Option<(u64, u64)> {
    let jetstream = async_nats::jetstream::new(client.clone());
    let mut stream = jetstream.get_stream(name).await.ok()?;
    let state = &stream.info().await.ok()?.state;
    Some((state.messages, state.bytes))
}

/// Connect as [`crate::grants::BUS_ADMIN`], on its own inbox prefix — the only
/// one its grants let it hear replies on.
///
/// Classified as every connect here is: a refusal of the identity will not fix
/// itself, and a broker that does not answer yet may.
pub async fn connect_admin(
    addr: &str,
    password: &str,
) -> Result<AdminClient, crate::ConnectRefusal> {
    let identity = crate::BrokerIdentity::new(
        crate::grants::BUS_ADMIN,
        password,
        crate::password_var(crate::grants::BUS_ADMIN),
    );
    async_nats::ConnectOptions::with_user_and_password(
        crate::grants::BUS_ADMIN.to_string(),
        password.to_string(),
    )
    .custom_inbox_prefix(crate::grants::BUS_ADMIN_INBOX)
    .connection_timeout(std::time::Duration::from_secs(2))
    .connect(addr)
    .await
    .map_err(|e| crate::ConnectRefusal::classify(addr, &identity, &e))
}

/// Apply the table through a client connected as [`crate::grants::BUS_ADMIN`]:
/// each stream created where missing and updated where its settings differ,
/// leaving what it holds alone.
///
/// **Every stream is attempted**, and each one's outcome is reported: one that
/// fails does not stop the others, and none stops the broker serving.
pub async fn apply(client: &AdminClient) -> Vec<Applied> {
    let jetstream = async_nats::jetstream::new(client.clone());
    let mut outcomes = Vec::new();
    for stream in table() {
        outcomes.push(
            match jetstream.create_or_update_stream(stream.config()).await {
                Ok(info) => Applied::Held {
                    name: stream.name,
                    messages: info.state.messages,
                    bytes: info.state.bytes,
                },
                Err(error) => Applied::Failed {
                    name: stream.name,
                    reason: error.to_string(),
                },
            },
        );
    }
    outcomes
}

/// **The backup host's consumers** (`add-state-backup`, design D3): one
/// durable pull consumer named [`BACKUP_CONSUMER`] on each stream whose
/// messages are the deployment's authoritative state. The broker's start
/// creates them; the `backup` identity may only fetch from them and
/// acknowledge, so the broker remembers how far the backup host's copy is.
pub const BACKUP_CONSUMER: &str = "backup";

/// The streams the backup host follows.
pub const BACKED_UP: [&str; 6] = [
    ALGOS_STREAM,
    STRATEGIES_STREAM,
    WATCHLIST_STREAM,
    ALGO_CHANGES_STREAM,
    // The execution halts (add-hyperliquid-algo-execution).
    EXEC_STREAM,
    // The TWAP records (add-exec-twap-orders): attribution rests on them.
    EXEC_TWAPS_STREAM,
];

/// The backup consumer's settings: every message from the first, each
/// acknowledged once the backup host has written it.
pub fn backup_consumer() -> async_nats::jetstream::consumer::pull::Config {
    async_nats::jetstream::consumer::pull::Config {
        durable_name: Some(BACKUP_CONSUMER.to_string()),
        description: Some("the backup host's copy (add-state-backup)".into()),
        deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
        ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
        ack_wait: Duration::from_secs(60),
        max_ack_pending: 1_000,
        ..Default::default()
    }
}

/// **Create the backup consumers** where missing, through a client connected
/// as [`crate::grants::BUS_ADMIN`]: each stream's outcome, a failure said by
/// name and stopping none of the others.
pub async fn apply_consumers(client: &AdminClient) -> Vec<(&'static str, Result<(), String>)> {
    let jetstream = async_nats::jetstream::new(client.clone());
    let mut out = Vec::new();
    for name in BACKED_UP {
        let made = async {
            let stream = jetstream
                .get_stream(name)
                .await
                .map_err(|e| e.to_string())?;
            stream
                .get_or_create_consumer(BACKUP_CONSUMER, backup_consumer())
                .await
                .map(|_| ())
                .map_err(|e| e.to_string())
        }
        .await;
        out.push((name, made));
    }
    out
}

/// The market window's name.
pub const MARKET_STREAM: &str = "MARKETS";

/// The status stream's name: each venue's latest status.
pub const STATUS_STREAM: &str = "STATUS";

/// The account stream's name: every ledger's accounts, complete.
pub const ACCOUNT_STREAM: &str = "ACCOUNTS";

/// The book's risk (`add-risk-controls`): every measurement and limit change
/// galata-risk publishes, kept as account data is.
pub const RISK_STREAM: &str = "RISK";

/// What each venue's capture says the venue lists (`venue-listings`): the
/// latest per `listings.<venue>.<part>`.
pub const LISTINGS_STREAM: &str = "LISTINGS";

/// The watchlist's bucket name, as a key-value client opens it.
pub const WATCHLIST_BUCKET: &str = "WATCHLIST";

/// The stream behind [`WATCHLIST_BUCKET`]: a bucket `B` is the stream `KV_B`.
pub const WATCHLIST_STREAM: &str = "KV_WATCHLIST";

/// The strategy overrides' bucket name (`add-strategy-attribution`, design
/// D1): one key per overridden order, `<venue>.<alias>.<order_id>`.
pub const STRATEGIES_BUCKET: &str = "STRATEGIES";

/// The stream behind [`STRATEGIES_BUCKET`].
pub const STRATEGIES_STREAM: &str = "KV_STRATEGIES";

/// How many changes each order's override keeps: who moved it, from what and
/// when, as far back as anyone will ask.
pub const STRATEGIES_HISTORY: i64 = 64;

/// The paper order stream's name (`add-paper-trading`).
pub const PAPER_ORDER_STREAM: &str = "PAPER_ORDERS";

/// The algo registry's bucket (`add-algo-runner`): one key per algo.
pub const ALGOS_BUCKET: &str = "ALGOS";

/// The stream behind [`ALGOS_BUCKET`].
pub const ALGOS_STREAM: &str = "KV_ALGOS";

/// How many versions of a record the bucket keeps: the record is read for
/// what it is now, and [`ALGO_CHANGES_STREAM`] keeps every change.
pub const ALGOS_HISTORY: i64 = 5;

/// The algo registry's change log (`add-algo-runner`): every change to a
/// record, under `algos.changes.<name>`, never expired.
pub const ALGO_CHANGES_STREAM: &str = "ALGO_CHANGES";

/// How long the execution order stream refuses a message id it already
/// stored: as for paper orders, longer than any client's retry.
pub const EXEC_ORDERS_DEDUP: Duration = Duration::from_secs(10 * 60);

/// The real algo order stream (`add-hyperliquid-algo-execution`):
/// `exec.orders.<venue>.<alias>`.
pub const EXEC_ORDER_STREAM: &str = "EXEC_ORDERS";

/// The subject one execution account's commands are published under.
pub fn exec_orders_subject(venue: &str, alias: &str) -> String {
    format!("exec.orders.{venue}.{alias}")
}

/// Each strategy's own book on a shared real account
/// (`add-hyperliquid-algo-execution`):
/// `strategies.<venue>.<alias>.<strategy>.<kind>`.
pub const STRATEGY_WINDOW_STREAM: &str = "STRATEGY_WINDOW";

/// The subject of one strategy's messages of one kind.
pub fn strategy_subject(venue: &str, alias: &str, strategy: &str, kind: &str) -> String {
    format!("strategies.{venue}.{alias}.{strategy}.{kind}")
}

/// The execution accounts' halts (`add-hyperliquid-algo-execution`): one key
/// per account, `<venue>.<alias>`.
pub const EXEC_BUCKET: &str = "EXEC";

/// The stream behind [`EXEC_BUCKET`].
pub const EXEC_STREAM: &str = "KV_EXEC";

/// How many changes each account's halt keeps: who halted and resumed it,
/// and when, as far back as anyone will ask.
pub const EXEC_HISTORY: i64 = 64;

/// **galata's record of each TWAP it started** (`twap-orders`, design D2): one
/// key per TWAP, `<venue>.<alias>.<twap id>`, written by galata-exec alone and
/// kept without age, since a slice's fill is attributed through it for as
/// long as fills are read.
pub const EXEC_TWAPS_BUCKET: &str = "EXEC_TWAPS";

/// The stream behind [`EXEC_TWAPS_BUCKET`].
pub const EXEC_TWAPS_STREAM: &str = "KV_EXEC_TWAPS";

/// The subject one algo's changes are published under.
pub fn algo_changes_subject(name: &str) -> String {
    format!("algos.changes.{name}")
}

/// The streams, in the order the broker's start applies them.
pub fn table() -> Vec<Stream> {
    vec![
        Stream {
            kind: Kind::Log,
            name: MARKET_STREAM,
            subjects: vec!["markets.>".into()],
            max_age: MARKET_WINDOW,
            max_bytes: MARKET_WINDOW_BYTES,
            max_messages_per_subject: -1,
            duplicate_window: Duration::ZERO,
        },
        Stream {
            kind: Kind::Log,
            name: ACCOUNT_STREAM,
            subjects: vec!["accounts.>".into()],
            max_age: ACCOUNTS_KEPT,
            max_bytes: ACCOUNTS_BYTES,
            max_messages_per_subject: -1,
            duplicate_window: Duration::ZERO,
        },
        Stream {
            kind: Kind::Log,
            name: RISK_STREAM,
            subjects: vec!["risk.>".into()],
            max_age: ACCOUNTS_KEPT,
            max_bytes: RISK_BYTES,
            max_messages_per_subject: -1,
            duplicate_window: Duration::ZERO,
        },
        Stream {
            kind: Kind::Log,
            name: STATUS_STREAM,
            subjects: vec!["status.>".into()],
            max_age: Duration::ZERO,
            max_bytes: -1,
            max_messages_per_subject: 1,
            duplicate_window: Duration::ZERO,
        },
        Stream {
            kind: Kind::Log,
            name: LISTINGS_STREAM,
            subjects: vec!["listings.>".into()],
            max_age: Duration::ZERO,
            max_bytes: -1,
            max_messages_per_subject: 1,
            duplicate_window: Duration::ZERO,
        },
        Stream {
            kind: Kind::KeyValue,
            name: WATCHLIST_STREAM,
            subjects: vec![format!("$KV.{WATCHLIST_BUCKET}.>")],
            max_age: Duration::ZERO,
            max_bytes: -1,
            max_messages_per_subject: WATCHLIST_HISTORY,
            duplicate_window: Duration::ZERO,
        },
        Stream {
            kind: Kind::KeyValue,
            name: STRATEGIES_STREAM,
            subjects: vec![format!("$KV.{STRATEGIES_BUCKET}.>")],
            max_age: Duration::ZERO,
            max_bytes: -1,
            max_messages_per_subject: STRATEGIES_HISTORY,
            duplicate_window: Duration::ZERO,
        },
        Stream {
            kind: Kind::Log,
            name: PAPER_ORDER_STREAM,
            subjects: vec!["paper.orders.>".into()],
            max_age: ACCOUNTS_KEPT,
            max_bytes: -1,
            max_messages_per_subject: -1,
            duplicate_window: PAPER_ORDERS_DEDUP,
        },
        Stream {
            kind: Kind::KeyValue,
            name: ALGOS_STREAM,
            subjects: vec![format!("$KV.{ALGOS_BUCKET}.>")],
            max_age: Duration::ZERO,
            max_bytes: -1,
            max_messages_per_subject: ALGOS_HISTORY,
            duplicate_window: Duration::ZERO,
        },
        Stream {
            kind: Kind::Log,
            name: ALGO_CHANGES_STREAM,
            subjects: vec!["algos.changes.>".into()],
            max_age: Duration::ZERO,
            max_bytes: -1,
            max_messages_per_subject: -1,
            duplicate_window: Duration::ZERO,
        },
        Stream {
            kind: Kind::Log,
            name: EXEC_ORDER_STREAM,
            subjects: vec!["exec.orders.>".into()],
            max_age: ACCOUNTS_KEPT,
            max_bytes: -1,
            max_messages_per_subject: -1,
            duplicate_window: EXEC_ORDERS_DEDUP,
        },
        Stream {
            kind: Kind::Log,
            name: STRATEGY_WINDOW_STREAM,
            subjects: vec!["strategies.>".into()],
            max_age: ACCOUNTS_KEPT,
            max_bytes: -1,
            max_messages_per_subject: -1,
            duplicate_window: Duration::ZERO,
        },
        Stream {
            kind: Kind::KeyValue,
            name: EXEC_STREAM,
            subjects: vec![format!("$KV.{EXEC_BUCKET}.>")],
            max_age: Duration::ZERO,
            max_bytes: -1,
            max_messages_per_subject: EXEC_HISTORY,
            duplicate_window: Duration::ZERO,
        },
        Stream {
            kind: Kind::KeyValue,
            name: EXEC_TWAPS_STREAM,
            subjects: vec![format!("$KV.{EXEC_TWAPS_BUCKET}.>")],
            max_age: Duration::ZERO,
            max_bytes: -1,
            max_messages_per_subject: 1,
            duplicate_window: Duration::ZERO,
        },
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn named(name: &str) -> Stream {
        table().into_iter().find(|s| s.name == name).unwrap()
    }

    #[test]
    fn the_market_window_keeps_two_hours_within_a_cap() {
        let markets = named("MARKETS");
        assert_eq!(markets.subjects, vec!["markets.>"]);
        assert_eq!(markets.max_age, Duration::from_secs(7_200));
        assert!(
            markets.max_bytes > 0,
            "a window with no cap could fill the disk"
        );
        assert_eq!(markets.max_messages_per_subject, -1);
    }

    #[test]
    fn account_data_is_kept_seven_days_within_a_cap() {
        let accounts = named("ACCOUNTS");
        assert_eq!(accounts.subjects, vec!["accounts.>"]);
        assert_eq!(accounts.max_age, Duration::from_secs(7 * 86_400));
        assert_eq!(accounts.max_bytes, ACCOUNTS_BYTES);
        assert_eq!(named("RISK").max_bytes, RISK_BYTES);
    }

    #[test]
    fn the_streams_leave_a_quarter_of_the_file_store_free() {
        let total = budgeted(&table()).unwrap();
        assert!(
            total * 4 <= FILE_STORE_BYTES * 3,
            "the streams may hold {} MiB of a {} MiB store",
            total / MIB,
            FILE_STORE_BYTES / MIB
        );
    }

    #[test]
    fn a_cap_raised_past_the_budget_is_refused() {
        let mut streams = table();
        streams[0].max_bytes = 3 * 1024 * MIB;
        let total = budgeted(&streams).unwrap();
        assert!(total * 4 > FILE_STORE_BYTES * 3, "{total}");
        streams.push(Stream {
            name: "NEW",
            max_bytes: -1,
            ..streams[1].clone()
        });
        assert_eq!(
            budgeted(&streams),
            Err("NEW has no byte cap and no allowance".into())
        );
    }

    #[test]
    fn the_budgeted_store_is_the_deployed_one() {
        let conf = include_str!("../../../config/nats-server.conf");
        let line = conf
            .lines()
            .map(str::trim)
            .find(|l| l.starts_with("max_file_store:"))
            .expect("the deployed store states its cap");
        let value = line.trim_start_matches("max_file_store:").trim();
        let gib: i64 = value
            .strip_suffix("GB")
            .and_then(|n| n.parse().ok())
            .unwrap_or_else(|| panic!("{value} is not N GB"));
        assert_eq!(gib * 1024 * MIB, FILE_STORE_BYTES);
    }

    #[test]
    fn status_keeps_each_venues_latest() {
        let status = named("STATUS");
        assert_eq!(status.subjects, vec!["status.>"]);
        assert_eq!(status.max_messages_per_subject, 1);
        assert_eq!(
            status.max_age,
            Duration::ZERO,
            "the latest is kept however old"
        );
    }

    #[test]
    fn no_two_streams_claim_a_subject() {
        // The broker refuses a second stream over a subject one already
        // stores; the roots keep them apart.
        let roots: Vec<String> = table().into_iter().flat_map(|s| s.subjects).collect();
        let mut sorted = roots.clone();
        sorted.sort();
        sorted.dedup();
        assert_eq!(sorted.len(), roots.len());
        for (i, a) in roots.iter().enumerate() {
            for b in roots.iter().skip(i + 1) {
                let (a, b) = (a.trim_end_matches('>'), b.trim_end_matches('>'));
                assert!(
                    !a.starts_with(b) && !b.starts_with(a),
                    "{a} and {b} overlap"
                );
            }
        }
    }

    #[test]
    fn every_log_is_stored_on_file_and_discards_the_oldest() {
        for stream in table().into_iter().filter(|s| s.kind == Kind::Log) {
            let config = stream.config();
            assert_eq!(config.name, stream.name);
            assert_eq!(config.storage, StorageType::File, "{}", stream.name);
            assert_eq!(config.retention, RetentionPolicy::Limits, "{}", stream.name);
            assert_eq!(config.discard, DiscardPolicy::Old, "{}", stream.name);
            assert!(!config.allow_rollup && !config.deny_delete);
            assert_eq!(config.num_replicas, 1);
        }
    }

    #[test]
    fn listings_keep_each_venue_parts_latest() {
        let listings = named("LISTINGS");
        assert_eq!(listings.subjects, vec!["listings.>"]);
        assert_eq!(listings.max_messages_per_subject, 1);
        assert_eq!(listings.max_age, Duration::ZERO);
    }

    #[test]
    fn the_watchlist_is_a_bucket_kept_until_removed() {
        let watchlist = named("KV_WATCHLIST");
        assert_eq!(watchlist.kind, Kind::KeyValue);
        assert_eq!(watchlist.subjects, vec!["$KV.WATCHLIST.>"]);
        assert_eq!(
            watchlist.max_age,
            Duration::ZERO,
            "an entry stays until removed"
        );
        assert_eq!(watchlist.max_messages_per_subject, WATCHLIST_HISTORY);
        let config = watchlist.config();
        assert_eq!(config.storage, StorageType::File, "a restart keeps it");
        assert_eq!(config.discard, DiscardPolicy::New);
        assert!(config.allow_rollup && config.deny_delete && config.allow_direct);
    }

    #[test]
    fn paper_orders_are_kept_as_accounts_are_and_refuse_a_repeated_id() {
        let paper = named("PAPER_ORDERS");
        assert_eq!(paper.kind, Kind::Log);
        assert_eq!(paper.subjects, vec!["paper.orders.>"]);
        assert_eq!(paper.max_age, ACCOUNTS_KEPT);
        assert_eq!(paper.max_messages_per_subject, -1);
        assert_eq!(paper.config().duplicate_window, PAPER_ORDERS_DEDUP);
    }

    #[test]
    fn strategy_overrides_are_a_bucket_that_keeps_each_orders_history() {
        let strategies = named("KV_STRATEGIES");
        assert_eq!(strategies.kind, Kind::KeyValue);
        assert_eq!(strategies.subjects, vec!["$KV.STRATEGIES.>"]);
        assert_eq!(strategies.max_age, Duration::ZERO, "kept until cleared");
        assert!(strategies.max_messages_per_subject >= 64);
        let config = strategies.config();
        assert_eq!(config.storage, StorageType::File, "a restart keeps it");
        assert!(config.allow_rollup && config.deny_delete && config.allow_direct);
    }

    #[test]
    fn algo_records_are_a_bucket_kept_until_removed() {
        let algos = named("KV_ALGOS");
        assert_eq!(algos.kind, Kind::KeyValue);
        assert_eq!(algos.subjects, vec!["$KV.ALGOS.>"]);
        assert_eq!(
            algos.max_age,
            Duration::ZERO,
            "a record stays until deleted"
        );
        assert_eq!(algos.max_messages_per_subject, ALGOS_HISTORY);
        let config = algos.config();
        assert_eq!(config.storage, StorageType::File, "a restart keeps it");
        assert_eq!(config.discard, DiscardPolicy::New);
        assert!(config.allow_rollup && config.deny_delete && config.allow_direct);
    }

    #[test]
    fn real_algo_orders_are_kept_as_accounts_are_and_refuse_a_repeated_id() {
        let exec = named("EXEC_ORDERS");
        assert_eq!(exec.kind, Kind::Log);
        assert_eq!(exec.subjects, vec!["exec.orders.>"]);
        assert_eq!(exec.max_age, ACCOUNTS_KEPT);
        assert_eq!(exec.config().duplicate_window, EXEC_ORDERS_DEDUP);
        assert_eq!(
            exec_orders_subject("hyperliquid", "acct_s2"),
            "exec.orders.hyperliquid.acct_s2"
        );
    }

    #[test]
    fn the_backup_host_follows_the_six_authoritative_streams_from_the_first_message() {
        let names: Vec<&str> = table().iter().map(|s| s.name).collect();
        for stream in BACKED_UP {
            assert!(names.contains(&stream), "{stream} is declared");
        }
        assert_eq!(
            BACKED_UP,
            [
                "KV_ALGOS",
                "KV_STRATEGIES",
                "KV_WATCHLIST",
                "ALGO_CHANGES",
                "KV_EXEC",
                "KV_EXEC_TWAPS"
            ]
        );
        let c = backup_consumer();
        assert_eq!(c.durable_name.as_deref(), Some("backup"));
        assert_eq!(
            c.deliver_policy,
            async_nats::jetstream::consumer::DeliverPolicy::All
        );
        assert_eq!(
            c.ack_policy,
            async_nats::jetstream::consumer::AckPolicy::Explicit
        );
    }

    #[test]
    fn the_strategy_window_is_kept_as_accounts_are() {
        let window = named("STRATEGY_WINDOW");
        assert_eq!(window.kind, Kind::Log);
        assert_eq!(window.subjects, vec!["strategies.>"]);
        assert_eq!(window.max_age, ACCOUNTS_KEPT);
        assert_eq!(
            strategy_subject("hyperliquid", "acct_s2", "s1", "positions"),
            "strategies.hyperliquid.acct_s2.s1.positions"
        );
    }

    #[test]
    fn execution_halts_are_a_bucket_that_keeps_each_accounts_history() {
        let exec = named("KV_EXEC");
        assert_eq!(exec.kind, Kind::KeyValue);
        assert_eq!(exec.subjects, vec!["$KV.EXEC.>"]);
        assert_eq!(exec.max_age, Duration::ZERO);
        assert_eq!(exec.max_messages_per_subject, EXEC_HISTORY);
        let config = exec.config();
        assert_eq!(config.storage, StorageType::File, "a restart keeps it");
        assert!(config.allow_rollup && config.deny_delete && config.allow_direct);
    }

    #[test]
    fn algo_changes_are_a_log_kept_for_good() {
        let changes = named("ALGO_CHANGES");
        assert_eq!(changes.kind, Kind::Log);
        assert_eq!(changes.subjects, vec!["algos.changes.>"]);
        assert_eq!(changes.max_age, Duration::ZERO, "no change is ever expired");
        assert_eq!(changes.max_bytes, -1);
        assert_eq!(
            changes.max_messages_per_subject, -1,
            "every change to one algo is kept, not its latest few"
        );
        assert_eq!(algo_changes_subject("a1"), "algos.changes.a1");
    }
}
