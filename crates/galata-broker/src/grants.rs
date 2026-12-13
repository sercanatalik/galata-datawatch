//! Who may publish and subscribe to what, **enforced by the server**.
//!
//! ```text
//!   grants::table(venues, ledgers)   the declaration
//!   grants::to_nats_config()   the server's own fragment
//! ```
//!
//! A component holding the wrong identity is refused by `nats-server` — not
//! discouraged by review, and refused in whatever language it was written in.
//!
//! # Why this lives beside capture when a venue credential does not
//!
//! ```text
//!   A VENUE KEY        authority in itself. Held by anyone, anywhere, it moves
//!                      money at a venue that never heard of this system.
//!
//!   A BROKER PASSWORD  inert on its own. It selects a row in a table the
//!                      SERVER holds. Holding one granted
//!                      `markets.hyperliquid.>` is strictly LESS authority than
//!                      connecting anonymously — which is what every process
//!                      does without a table.
//! ```
//!
//! One widens what its holder can do; the other narrows it.

use std::fmt::Write as _;

/// The roots this system addresses. **Every one must be granted to somebody**,
/// which `scripts/check-grant-coverage.sh` holds — so adding one forces a
/// decision about who may read it, at the moment it is added.
///
/// `accounts.` arrived with the ledger's publication
/// (`add-realtime-account-ledger`): each venue's ledger publishes its own
/// accounts there, and nobody else publishes under it.
///
/// `risk.` arrived with the book's risk (`add-risk-controls`): galata-risk
/// publishes each measurement of the book there, and nobody else does.
///
/// `listings.` arrived with the shared watchlist (`dynamic-watchlist-on-bus`):
/// each capture publishes what its venue lists there, and galata-markets reads
/// it to decide whether an instrument can be watched.
///
/// `paper.` arrived with paper trading (`add-paper-trading`): galata-markets
/// publishes each accepted paper order there, and galata-paper reads them.
///
/// `algos.` arrived with the algo registry (`add-algo-runner`): galata-markets
/// publishes every change to an algo's record under `algos.changes.<name>`,
/// and nobody else publishes under it.
///
/// `exec.` and `strategies.` arrived with real algo execution
/// (`add-hyperliquid-algo-execution`): galata-markets alone publishes each
/// accepted real algo order under `exec.orders.<venue>.<alias>`, which
/// galata-exec alone reads; galata-exec alone publishes each strategy's own
/// book under `strategies.<venue>.<alias>.<strategy>.<kind>`.
pub const ROOTS: [&str; 9] = [
    "markets.",
    "status.",
    "accounts.",
    "risk.",
    "listings.",
    "paper.",
    "algos.",
    "exec.",
    "strategies.",
];

/// One identity's authority.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Grant {
    /// Who.
    pub identity: String,
    /// What it may publish. **Empty means nothing**, rendered as a denial.
    pub publish: Vec<String>,
    /// What it may subscribe to.
    ///
    /// **Enumerated, never `>`.** *"This component reads only market data"* is
    /// a subscribe restriction and nothing else; a table that enumerates
    /// publish and leaves subscribe open has written down the easy half.
    pub subscribe: Vec<String>,
    /// **Admitted on the leaf port alone** (`feed-dev-from-production-markets`):
    /// rendered as `allowed_connection_types: ["LEAFNODE"]`, so the identity
    /// can never connect as a client. The server applies its publish and
    /// subscribe to the leaf connection: subscribe is what this broker
    /// delivers to the leaf, publish what the leaf may send in.
    pub leaf_only: bool,
}

/// The whole table.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Grants(Vec<Grant>);

impl Grants {
    /// Every grant, in declaration order.
    pub fn iter(&self) -> impl Iterator<Item = &Grant> {
        self.0.iter()
    }

    /// Whether any identity is granted a subject under this root.
    pub fn covers(&self, root: &str) -> bool {
        self.0.iter().any(|grant| {
            grant
                .publish
                .iter()
                .chain(grant.subscribe.iter())
                .any(|subject| subject.starts_with(root))
        })
    }
}

/// The table for a set of capturing venues and a set of venues whose ledger
/// publishes.
///
/// **A capture process** publishes its own venue, its own status and its own
/// venue's listings, and subscribes to **no subject**. Its one read is the
/// watchlist bucket (`dynamic-watchlist-on-bus`, design D7), which it watches
/// to know what to capture: the bucket's info, a consumer of its own on it,
/// and the deliveries on its own inbox ([`capture_inbox`]) — never a write
/// to the bucket.
///
/// There is no plain reader. One, `reader`, subscribed to `status.>` for
/// galata-tower's screen; it was removed with the tower on 2026-11-28
/// (`retire-galata-tower`). Status is read through galata-markets, which
/// consumes the STATUS window.
///
/// Beside capture, two services: `bus-admin`, which administers the streams at
/// the broker's start, and galata-markets ([`GALATA_MARKETS`]), which consumes
/// the windows and serves clients over HTTP — so the firehose's one password
/// stays in a container and never reaches an operator.
///
/// And **a ledger per venue** ([`ledger_identity`]): it publishes its own
/// venue's accounts and nothing else, and hears only its own inbox, where the
/// broker's acknowledgements of what it published arrive. It subscribes to no
/// subject, as capture does not.
pub fn table(venues: &[&str], ledgers: &[&str]) -> Grants {
    // `accounts.paper.>` is the paper engine's alone (`add-paper-trading`):
    // a ledger by that name would publish simulated accounts as real ones.
    assert!(
        !ledgers.contains(&PAPER_VENUE),
        "`{PAPER_VENUE}` is the paper engine's venue, never a ledger's"
    );
    let mut grants = Vec::new();
    for venue in venues {
        let mut publish = vec![
            format!("markets.{venue}.>"),
            format!("status.{venue}"),
            format!("listings.{venue}.>"),
        ];
        publish.extend(watchlist_watch());
        grants.push(Grant {
            identity: format!("datawatch-{venue}"),
            publish,
            // Its own inbox alone, where the watchlist's deliveries arrive.
            subscribe: vec![format!("{}.>", capture_inbox(venue))],
            leaf_only: false,
        });
    }
    for venue in ledgers {
        grants.push(Grant {
            identity: ledger_identity(venue),
            publish: vec![format!("accounts.{venue}.>")],
            subscribe: vec![format!("{}.>", ledger_inbox(venue))],
            leaf_only: false,
        });
    }
    // **galata-risk** (`add-risk-controls`, design D1): it publishes the
    // book's measurements and limit changes under `risk.>` and nothing else,
    // subscribes to no subject, and hears only its own inbox, where the
    // broker's acknowledgements arrive — as a ledger does for `accounts.>`.
    grants.push(Grant {
        identity: GALATA_RISK.into(),
        publish: vec!["risk.>".into()],
        subscribe: vec![format!("{GALATA_RISK_INBOX}.>")],
        leaf_only: false,
    });
    // **galata-paper** (`add-paper-trading`, design D1): it publishes paper
    // accounts under `accounts.paper.>` and nothing else, and reads two
    // streams through consumers of its own — the paper orders it executes,
    // acknowledging each, and the market window it executes them against.
    // It hears only its own inbox. It cannot publish a paper order.
    let mut paper = vec![format!("accounts.{PAPER_VENUE}.>")];
    for stream in [
        crate::streams::PAPER_ORDER_STREAM,
        crate::streams::MARKET_STREAM,
    ] {
        paper.push(format!("$JS.API.STREAM.INFO.{stream}"));
        paper.push(format!("$JS.API.CONSUMER.CREATE.{stream}"));
        for verb in ["CREATE", "DELETE", "INFO", "MSG.NEXT"] {
            paper.push(format!("$JS.API.CONSUMER.{verb}.{stream}.>"));
        }
    }
    paper.push(format!("$JS.ACK.{}.>", crate::streams::PAPER_ORDER_STREAM));
    grants.push(Grant {
        identity: GALATA_PAPER.into(),
        publish: paper,
        subscribe: vec![format!("{GALATA_PAPER_INBOX}.>")],
        leaf_only: false,
    });
    // **The one identity that administers streams**, used only by the broker's
    // own start (`galata-bus`) to apply `streams::table`. It may create, update
    // and read the declared streams by name — not delete one, not publish or
    // read data — and it hears replies only on an inbox prefix of its own, so
    // it cannot read another client's.
    let mut admin = Vec::new();
    for stream in crate::streams::table() {
        for verb in ["CREATE", "UPDATE", "INFO"] {
            admin.push(format!("$JS.API.STREAM.{verb}.{}", stream.name));
        }
    }
    // And the backup host's durable consumers (`add-state-backup`, design
    // D3): created and read by name, on the streams they follow alone.
    let consumer = crate::streams::BACKUP_CONSUMER;
    for stream in crate::streams::BACKED_UP {
        admin.push(format!("$JS.API.CONSUMER.CREATE.{stream}.{consumer}"));
        admin.push(format!("$JS.API.CONSUMER.CREATE.{stream}.{consumer}.>"));
        admin.push(format!(
            "$JS.API.CONSUMER.DURABLE.CREATE.{stream}.{consumer}"
        ));
        admin.push(format!("$JS.API.CONSUMER.INFO.{stream}.{consumer}"));
    }
    grants.push(Grant {
        identity: BUS_ADMIN.into(),
        publish: admin,
        subscribe: vec![format!("{BUS_ADMIN_INBOX}.>")],
        leaf_only: false,
    });
    // **galata-markets, the one consumer of the windows** (`add-galata-markets`).
    // It serves every client, so no client holds a bus password: this one
    // lives in the vault and galata-markets' container. It may read the market,
    // status and account streams and run consumers of its own on them —
    // create, read, page and delete — and it hears replies only on an inbox of
    // its own. It publishes nothing to any root, and creates, changes and
    // deletes no stream.
    //
    // **The account stream too** (`add-markets-accounts`, design D6), which it
    // serves to the clients granted account data, and on it alone the
    // stream's own message get: an account's newest set of each kind is the
    // last message on its subject.
    let mut markets = Vec::new();
    for stream in [
        crate::streams::MARKET_STREAM,
        crate::streams::STATUS_STREAM,
        crate::streams::ACCOUNT_STREAM,
        crate::streams::RISK_STREAM,
        crate::streams::LISTINGS_STREAM,
        crate::streams::WATCHLIST_STREAM,
        crate::streams::PAPER_ORDER_STREAM,
        crate::streams::STRATEGIES_STREAM,
        crate::streams::ALGOS_STREAM,
        crate::streams::ALGO_CHANGES_STREAM,
        crate::streams::EXEC_ORDER_STREAM,
        crate::streams::STRATEGY_WINDOW_STREAM,
        crate::streams::EXEC_STREAM,
        crate::streams::EXEC_TWAPS_STREAM,
    ] {
        markets.push(format!("$JS.API.STREAM.INFO.{stream}"));
        // An unnamed consumer — an ordered replay — is created on the stream's
        // own subject, which `.>` does not match (async-nats 0.50).
        markets.push(format!("$JS.API.CONSUMER.CREATE.{stream}"));
        for verb in ["CREATE", "DELETE", "INFO", "MSG.NEXT"] {
            markets.push(format!("$JS.API.CONSUMER.{verb}.{stream}.>"));
        }
    }
    markets.push(format!(
        "$JS.API.STREAM.MSG.GET.{}",
        crate::streams::ACCOUNT_STREAM
    ));
    // And the risk stream's newest measurement (`add-risk-controls`).
    markets.push(format!(
        "$JS.API.STREAM.MSG.GET.{}",
        crate::streams::RISK_STREAM
    ));
    // **The watchlist, its one write** (`dynamic-watchlist-on-bus`, design
    // D7): a put or a delete of one key, and a key's latest read directly.
    // Never the stream's purge or delete, which would empty the bucket.
    markets.push(format!(
        "$JS.API.STREAM.MSG.GET.{}",
        crate::streams::LISTINGS_STREAM
    ));
    markets.push(format!(
        "$JS.API.DIRECT.GET.{}.>",
        crate::streams::WATCHLIST_STREAM
    ));
    markets.push(format!("$JS.FC.{}.>", crate::streams::WATCHLIST_STREAM));
    markets.push(watchlist_keys());
    // **Paper orders, its second write** (`add-paper-trading`, design D2):
    // each accepted order, amendment and cancellation, one account's under
    // `paper.orders.<alias>`. Nobody else publishes one.
    markets.push("paper.orders.>".into());
    // **Strategy overrides, its third write** (`add-strategy-attribution`,
    // design D1): a put or delete of one order's key, a key read directly,
    // never the bucket's purge. Nobody else writes one.
    markets.push(format!(
        "$JS.API.DIRECT.GET.{}.>",
        crate::streams::STRATEGIES_STREAM
    ));
    markets.push(format!("$JS.FC.{}.>", crate::streams::STRATEGIES_STREAM));
    markets.push(format!("$KV.{}.>", crate::streams::STRATEGIES_BUCKET));
    // **Algo records and their changes, its fourth write** (`add-algo-runner`,
    // design D2): a put or delete of one algo's key, a key read directly,
    // never the bucket's purge; and each change appended under
    // `algos.changes.<name>`. Nobody else writes either.
    markets.push(format!(
        "$JS.API.DIRECT.GET.{}.>",
        crate::streams::ALGOS_STREAM
    ));
    markets.push(format!("$JS.FC.{}.>", crate::streams::ALGOS_STREAM));
    markets.push(format!("$KV.{}.>", crate::streams::ALGOS_BUCKET));
    markets.push("algos.changes.>".into());
    // **Real algo orders and halts, its fifth write**
    // (`add-hyperliquid-algo-execution`): each accepted real algo order,
    // amendment and cancel under `exec.orders.<venue>.<alias>`, and a put of
    // one execution account's halt, a key read directly, never the bucket's
    // purge. Nobody else writes either. And a strategy's newest set of each
    // kind, read as an account's is.
    markets.push("exec.orders.>".into());
    markets.push(format!(
        "$JS.API.DIRECT.GET.{}.>",
        crate::streams::EXEC_STREAM
    ));
    markets.push(format!("$JS.FC.{}.>", crate::streams::EXEC_STREAM));
    markets.push(format!("$KV.{}.>", crate::streams::EXEC_BUCKET));
    // **The TWAP records, read only** (`add-exec-twap-orders`, design D2):
    // galata-exec writes them; galata-markets reads a key directly, and
    // watches the bucket through the consumers above.
    markets.push(format!(
        "$JS.API.DIRECT.GET.{}.>",
        crate::streams::EXEC_TWAPS_STREAM
    ));
    markets.push(format!(
        "$JS.API.STREAM.MSG.GET.{}",
        crate::streams::STRATEGY_WINDOW_STREAM
    ));
    // Each backed-up stream's oldest change the live copy has not
    // acknowledged, read by sequence for when it was written
    // (`add-state-backup`): streams galata-markets already writes.
    for stream in crate::streams::BACKED_UP {
        markets.push(format!("$JS.API.STREAM.MSG.GET.{stream}"));
    }
    grants.push(Grant {
        identity: GALATA_MARKETS.into(),
        publish: markets,
        subscribe: vec![format!("{GALATA_MARKETS_INBOX}.>")],
        leaf_only: false,
    });
    // **Every algo runner, one shared identity that only reads**
    // (`add-algo-runner`, design D6). It consumes the market window, the
    // account window and the algo records through ordered consumers of its
    // own, reads an account's newest set of each kind and a record directly,
    // and hears only its own inbox. **It publishes nothing to any root**: an
    // algo's orders go through galata-markets over HTTP, never onto
    // `paper.orders.`, and its record is written by galata-markets alone.
    // One identity for all algos, so no algo's name is in this file.
    grants.push(Grant {
        identity: GALATA_ALGOS.into(),
        publish: algos_reads(),
        subscribe: vec![format!("{GALATA_ALGOS_INBOX}.>")],
        leaf_only: false,
    });
    // **galata-exec, the one holder of a trading key**
    // (`add-hyperliquid-algo-execution`). It reads the real algo orders,
    // acknowledging each, the account window its fills arrive on, the algo
    // records and the halts, through consumers of its own, and publishes each
    // strategy's own book under `strategies.>`, and the TWAP records it
    // alone writes (below). It writes no algo record, no halt and no order:
    // those are galata-markets'.
    let mut exec = vec!["strategies.>".into()];
    for stream in [
        crate::streams::EXEC_ORDER_STREAM,
        crate::streams::ACCOUNT_STREAM,
        crate::streams::ALGOS_STREAM,
        crate::streams::EXEC_STREAM,
        crate::streams::EXEC_TWAPS_STREAM,
    ] {
        exec.push(format!("$JS.API.STREAM.INFO.{stream}"));
        exec.push(format!("$JS.API.CONSUMER.CREATE.{stream}"));
        for verb in ["CREATE", "DELETE", "INFO", "MSG.NEXT"] {
            exec.push(format!("$JS.API.CONSUMER.{verb}.{stream}.>"));
        }
    }
    exec.push(format!("$JS.ACK.{}.>", crate::streams::EXEC_ORDER_STREAM));
    for stream in [crate::streams::ALGOS_STREAM, crate::streams::EXEC_STREAM] {
        exec.push(format!("$JS.FC.{stream}.>"));
        exec.push(format!("$JS.API.DIRECT.GET.{stream}.>"));
    }
    exec.push(format!(
        "$JS.API.STREAM.MSG.GET.{}",
        crate::streams::ACCOUNT_STREAM
    ));
    exec.push(format!(
        "$JS.API.STREAM.INFO.{}",
        crate::streams::STRATEGY_WINDOW_STREAM
    ));
    // **Its one write: the TWAP records** (`add-exec-twap-orders`, design
    // D2): a put of one TWAP's key, a key read directly, never the bucket's
    // purge. Nobody else writes one.
    exec.push(format!(
        "$JS.API.DIRECT.GET.{}.>",
        crate::streams::EXEC_TWAPS_STREAM
    ));
    exec.push(format!("$JS.FC.{}.>", crate::streams::EXEC_TWAPS_STREAM));
    exec.push(format!("$KV.{}.>", crate::streams::EXEC_TWAPS_BUCKET));
    grants.push(Grant {
        identity: GALATA_EXEC.into(),
        publish: exec,
        subscribe: vec![format!("{GALATA_EXEC_INBOX}.>")],
        leaf_only: false,
    });
    // **The backup host** (`add-state-backup`, design D3): it fetches from
    // and acknowledges the durable consumers the broker's start made for it,
    // and nothing else — no data subject, no key, no consumer of its own, no
    // other stream. It hears only its own inbox.
    let mut backup = Vec::new();
    let consumer = crate::streams::BACKUP_CONSUMER;
    for stream in crate::streams::BACKED_UP {
        backup.push(format!("$JS.API.STREAM.INFO.{stream}"));
        backup.push(format!("$JS.API.CONSUMER.INFO.{stream}.{consumer}"));
        backup.push(format!("$JS.API.CONSUMER.MSG.NEXT.{stream}.{consumer}"));
        backup.push(format!("$JS.ACK.{stream}.{consumer}.>"));
    }
    // **The development feed** (`feed-dev-from-production-markets`): a
    // development broker's leaf connection, admitted on the leaf port alone.
    // On a broker with no leaf listener it admits nothing.
    grants.push(dev_feed(venues));
    grants.push(Grant {
        identity: GALATA_BACKUP.into(),
        publish: backup,
        subscribe: vec![format!("{GALATA_BACKUP_INBOX}.>")],
        leaf_only: false,
    });
    // **galata-exec's guard, which only reads the TWAP records**
    // (`add-exec-twap-orders`, design D2): the bucket's stream described, its
    // keys listed through a consumer of its own, a key read directly. No
    // write, no data subject, no other stream.
    let twaps = crate::streams::EXEC_TWAPS_STREAM;
    let mut guard = vec![
        format!("$JS.API.STREAM.INFO.{twaps}"),
        format!("$JS.API.CONSUMER.CREATE.{twaps}"),
    ];
    for verb in ["CREATE", "DELETE", "INFO", "MSG.NEXT"] {
        guard.push(format!("$JS.API.CONSUMER.{verb}.{twaps}.>"));
    }
    guard.push(format!("$JS.API.DIRECT.GET.{twaps}.>"));
    grants.push(Grant {
        identity: GALATA_EXEC_GUARD.into(),
        publish: guard,
        subscribe: vec![format!("{GALATA_EXEC_GUARD_INBOX}.>")],
        leaf_only: false,
    });
    Grants(grants)
}

/// What an algo runner may ask of the broker: consumers of its own on the
/// market, account and algo-record streams, the record watch's flow control, an
/// account's newest message per subject, and a record read directly. No
/// data subject, no write and no stream administration.
fn algos_reads() -> Vec<String> {
    let mut reads = Vec::new();
    for stream in [
        crate::streams::MARKET_STREAM,
        crate::streams::ACCOUNT_STREAM,
        crate::streams::ALGOS_STREAM,
        crate::streams::STRATEGY_WINDOW_STREAM,
    ] {
        reads.push(format!("$JS.API.STREAM.INFO.{stream}"));
        reads.push(format!("$JS.API.CONSUMER.CREATE.{stream}"));
        for verb in ["CREATE", "DELETE", "INFO", "MSG.NEXT"] {
            reads.push(format!("$JS.API.CONSUMER.{verb}.{stream}.>"));
        }
    }
    // The record watch is a push consumer, whose deliveries ask for flow
    // control; the market and account consumers are pulled and ask none.
    reads.push(format!("$JS.FC.{}.>", crate::streams::ALGOS_STREAM));
    reads.push(format!(
        "$JS.API.STREAM.MSG.GET.{}",
        crate::streams::ACCOUNT_STREAM
    ));
    // A strategy's newest set of each kind, on a shared real account
    // (`add-hyperliquid-algo-execution`).
    reads.push(format!(
        "$JS.API.STREAM.MSG.GET.{}",
        crate::streams::STRATEGY_WINDOW_STREAM
    ));
    reads.push(format!(
        "$JS.API.DIRECT.GET.{}.>",
        crate::streams::ALGOS_STREAM
    ));
    reads
}

/// Every key of the watchlist bucket: the subjects a put or delete is
/// published to.
pub fn watchlist_keys() -> String {
    format!("$KV.{}.>", crate::streams::WATCHLIST_BUCKET)
}

/// What watching the watchlist takes, and nothing more: the bucket's info, an
/// ordered consumer of one's own on it, and the flow control its deliveries
/// ask to be answered.
fn watchlist_watch() -> Vec<String> {
    let stream = crate::streams::WATCHLIST_STREAM;
    vec![
        format!("$JS.API.STREAM.INFO.{stream}"),
        format!("$JS.API.CONSUMER.CREATE.{stream}"),
        format!("$JS.API.CONSUMER.CREATE.{stream}.>"),
        format!("$JS.API.CONSUMER.DELETE.{stream}.>"),
        format!("$JS.API.CONSUMER.INFO.{stream}.>"),
        format!("$JS.FC.{stream}.>"),
    ]
}

/// The inbox prefix a venue's capture connects with to watch the watchlist,
/// and the only one it may hear on: `_INBOX_DATAWATCH_HYPERLIQUID`.
pub fn capture_inbox(venue: &str) -> String {
    format!(
        "_INBOX_DATAWATCH_{}",
        venue.replace('-', "_").to_uppercase()
    )
}

/// The identity one venue's ledger publishes its accounts as:
/// `ledger-hyperliquid`, `ledger-derive-xyz`.
pub fn ledger_identity(venue: &str) -> String {
    format!("ledger-{venue}")
}

/// The inbox prefix a venue's ledger connects with, and the only one it may
/// hear on: `_INBOX_LEDGER_DERIVE_XYZ`, as galata-markets has
/// [`GALATA_MARKETS_INBOX`].
pub fn ledger_inbox(venue: &str) -> String {
    format!("_INBOX_LEDGER_{}", venue.replace('-', "_").to_uppercase())
}

/// The identity galata-markets reads the bus as.
pub const GALATA_MARKETS: &str = "markets";

/// The one identity every algo runner reads the bus as (`add-algo-runner`).
pub const GALATA_ALGOS: &str = "algos";

/// The inbox prefix [`GALATA_ALGOS`] connects with, and the only one it may
/// hear on.
pub const GALATA_ALGOS_INBOX: &str = "_INBOX_ALGOS";

/// galata-exec's identity (`add-hyperliquid-algo-execution`): the one reader
/// of `exec.orders.>` and the one publisher of `strategies.>`.
pub const GALATA_EXEC: &str = "exec";

/// The inbox prefix [`GALATA_EXEC`] connects with, and the only one it may
/// hear on.
pub const GALATA_EXEC_INBOX: &str = "_INBOX_EXEC";

/// **galata-exec's guard** (`add-exec-twap-orders`, design D2): it reads
/// galata's TWAP records, to tell galata's running TWAPs from ones placed by
/// hand while galata-exec is down, and nothing else.
pub const GALATA_EXEC_GUARD: &str = "exec-guard";

/// The inbox prefix [`GALATA_EXEC_GUARD`] connects with.
pub const GALATA_EXEC_GUARD_INBOX: &str = "_INBOX_EXEC_GUARD";
/// The backup host's identity (`add-state-backup`): it may only fetch from and
/// acknowledge its own consumers.
pub const GALATA_BACKUP: &str = "backup";

/// The inbox prefix [`GALATA_BACKUP`] connects with, and the only one it may
/// hear on.
pub const GALATA_BACKUP_INBOX: &str = "_INBOX_BACKUP";

/// galata-risk's identity (`add-risk-controls`): the one publisher of `risk.>`.
pub const GALATA_RISK: &str = "risk";

/// The inbox prefix galata-risk connects with, and the only one it may hear on.
pub const GALATA_RISK_INBOX: &str = "_INBOX_RISK";

/// The inbox prefix [`GALATA_MARKETS`] connects with, and the only one it may
/// hear replies — and the messages its consumers deliver — on.
pub const GALATA_MARKETS_INBOX: &str = "_INBOX_MARKETS";

/// The venue paper accounts are published under (`add-paper-trading`):
/// `accounts.paper.<alias>.<kind>`.
pub const PAPER_VENUE: &str = "paper";

/// galata-paper's identity (`add-paper-trading`): the one publisher of
/// `accounts.paper.>`.
pub const GALATA_PAPER: &str = "paper";

/// The inbox prefix galata-paper connects with, and the only one it may hear on.
pub const GALATA_PAPER_INBOX: &str = "_INBOX_PAPER";

/// The identity the broker's start administers its streams as.
pub const BUS_ADMIN: &str = "bus-admin";

/// The inbox prefix [`BUS_ADMIN`] connects with, and the only one it may hear
/// replies on: requests are answered on the asker's inbox, and the default
/// `_INBOX.>` would let it read every client's replies.
pub const BUS_ADMIN_INBOX: &str = "_INBOX_BUS_ADMIN";

/// The environment variable holding one identity's password.
///
/// A reference, never a value: the generated file is committed and read by
/// anyone with the repository. Stated once here so a generator and any script
/// that sets the variables cannot disagree about the spelling.
pub fn password_var(identity: &str) -> String {
    format!(
        "GALATA_BROKER_PASSWORD_{}",
        identity.replace('-', "_").to_uppercase()
    )
}

/// The `authorization` block.
///
/// **No `no_auth_user` and no anonymous default.** A table granting three
/// identities their subjects changes nothing if the server still accepts a
/// connection with no credentials — the fourth, nameless client keeps the
/// unlimited authority every process has without a table.
pub fn to_nats_config(grants: &Grants) -> String {
    let mut out = String::new();
    out.push_str("# Generated. Do not edit.\n#\n");
    out.push_str("# Each identity may publish exactly the subjects it owns and subscribe to\n");
    out.push_str("# exactly the ones it consumes. Both are enumerated: subscribe is not `>`,\n");
    out.push_str("# because \"this component reads only market data\" is a subscribe\n");
    out.push_str("# restriction and nothing else.\n#\n");
    out.push_str("# Passwords are environment references. This file holds no secret.\n#\n");
    out.push_str("# There is no no_auth_user and no anonymous default: a table that only\n");
    out.push_str("# grants leaves the nameless client its unlimited authority.\n");
    out.push_str("authorization {\n  users: [\n");
    for grant in grants.iter() {
        let _ = writeln!(out, "    {{");
        let _ = writeln!(out, "      user: {}", grant.identity);
        let _ = writeln!(out, "      password: ${}", password_var(&grant.identity));
        let _ = writeln!(out, "      permissions: {{");
        let _ = writeln!(out, "        publish: {}", rule(&grant.publish));
        let _ = writeln!(out, "        subscribe: {}", rule(&grant.subscribe));
        let _ = writeln!(out, "      }}");
        if grant.leaf_only {
            let _ = writeln!(out, "      allowed_connection_types: [\"LEAFNODE\"]");
        }
        let _ = writeln!(out, "    }},");
    }
    out.push_str("  ]\n}\n");
    out
}

/// **The leaf identity** (`feed-dev-from-production-markets`): a
/// development broker connects to production's as a leaf node under this
/// name, to receive production's market data without subscribing to any
/// venue itself.
pub const DEV_FEED: &str = "dev-feed";

/// What a development broker may receive from production's, and nothing it
/// may send. It is a user of the main table, admitted on the leaf port alone
/// ([`Grant::leaf_only`]): a leaf-node `authorization {}` block takes no
/// permissions (`nats-server` refuses the field), so the main table is where
/// a leaf's permissions live. In a leaf connection the hub's grant for the
/// leaf's user bounds both directions: **subscribe** is what the hub delivers to the leaf, and
/// **publish** is what the leaf may send into the hub. So publish is empty,
/// a denial of every subject, and subscribe names the market window, the
/// listings and each venue's own capture status, and no other status, so
/// production's exec and algo reports never reach development. No `$JS.`
/// subject is granted either way: neither broker's streams are reachable
/// across the link.
pub fn dev_feed(venues: &[&str]) -> Grant {
    let mut subscribe = vec!["markets.>".to_string(), "listings.>".to_string()];
    subscribe.extend(venues.iter().map(|venue| format!("status.{venue}")));
    Grant {
        identity: DEV_FEED.into(),
        publish: Vec::new(),
        subscribe,
        leaf_only: true,
    }
}

/// One permission rule — and the empty case is **not** an empty allow-list.
///
/// **`allow: []` means ALLOW EVERYTHING in NATS**, not *allow nothing*. It
/// reads as an absent restriction rather than a total one, which is the exact
/// inverse of what a component granted no rights is supposed to have.
///
/// The predecessor shipped that inversion, and records what failed to catch it:
/// review, unit tests, and `nats-server -t`, which called the inverted table
/// **valid**. What caught it was loading the file into a running server and
/// watching a component granted nothing publish anyway.
///
/// So *nothing* is spelled `deny: [">"]`, which denies every subject there is —
/// and the test that proves it runs a real server, because **a generated
/// permission set that has never been loaded into one is a decoration.**
fn rule(subjects: &[String]) -> String {
    if subjects.is_empty() {
        return "{ deny: [\">\"] }".to_string();
    }
    let quoted: Vec<String> = subjects.iter().map(|s| format!("\"{s}\"")).collect();
    format!("{{ allow: [{}] }}", quoted.join(", "))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rendered() -> String {
        to_nats_config(&table(
            &["hyperliquid", "rh-chain"],
            &["hyperliquid", "derive-xyz"],
        ))
    }

    /// The lines the server acts on.
    fn directives(config: &str) -> impl Iterator<Item = &str> {
        config.lines().filter(|l| !l.trim_start().starts_with('#'))
    }

    #[test]
    fn nothing_is_a_denial_and_never_an_empty_allowance() {
        // `allow: []` means ALLOW EVERYTHING. The predecessor shipped that, and
        // review, unit tests and `nats-server -t` all called it valid.
        assert_eq!(rule(&[]), "{ deny: [\">\"] }");
        let cfg = rendered();
        assert!(!cfg.contains("allow: []"), "the inverted rule was rendered");
        // Every identity subscribes to something, so no subscribe is a
        // denial. Every client identity publishes something too; the one
        // granted no publish at all is the leaf identity, whose nothing must
        // render as the denial, never as an empty allowance.
        for grant in table(&["hyperliquid", "rh-chain"], &["hyperliquid", "derive-xyz"]).iter() {
            assert!(!grant.subscribe.is_empty(), "{}", grant.identity);
            if grant.leaf_only {
                assert!(grant.publish.is_empty(), "{}", grant.identity);
            } else {
                assert!(!grant.publish.is_empty(), "{}", grant.identity);
            }
        }
        assert!(
            cfg.contains("publish: { deny: [\">\"] }"),
            "the leaf identity's nothing, as a denial"
        );
    }

    #[test]
    fn a_password_is_a_reference_and_never_a_value() {
        // The file is committed and read by anyone with the repository.
        for line in rendered()
            .lines()
            .filter(|l| l.trim_start().starts_with("password:"))
        {
            assert!(
                line.contains("$GALATA_BROKER_PASSWORD_"),
                "not an environment reference: {line}"
            );
        }
        assert_eq!(
            password_var("datawatch-rh-chain"),
            "GALATA_BROKER_PASSWORD_DATAWATCH_RH_CHAIN"
        );
    }

    #[test]
    fn there_is_no_anonymous_default() {
        // A table granting three identities changes nothing if a fourth,
        // nameless client keeps unlimited authority.
        let cfg = rendered();
        for forbidden in ["no_auth_user", "no_advertise", "allow_all"] {
            assert!(
                !directives(&cfg).any(|l| l.contains(forbidden)),
                "{forbidden} is in the generated table"
            );
        }
    }

    #[test]
    fn capture_publishes_its_venue_and_only_watches_the_watchlist() {
        let grants = table(&["hyperliquid"], &["hyperliquid"]);
        let capture = grants
            .iter()
            .find(|g| g.identity == "datawatch-hyperliquid")
            .unwrap();
        assert_eq!(
            capture.subscribe,
            vec!["_INBOX_DATAWATCH_HYPERLIQUID.>"],
            "its own inbox, and no subject"
        );
        let data: Vec<&String> = capture
            .publish
            .iter()
            .filter(|s| !s.starts_with('$'))
            .collect();
        assert_eq!(
            data,
            vec![
                "markets.hyperliquid.>",
                "status.hyperliquid",
                "listings.hyperliquid.>"
            ]
        );
        for subject in capture.publish.iter().filter(|s| s.starts_with('$')) {
            assert!(
                subject.contains("KV_WATCHLIST"),
                "only the watchlist's stream API: {subject}"
            );
            assert!(
                !subject.starts_with("$KV.") && !subject.contains("PURGE"),
                "it never writes the watchlist: {subject}"
            );
        }
    }

    /// `reader` went with galata-tower (`retire-galata-tower`): its password
    /// is deleted from the vault, so a grant for it would be a user the broker
    /// declares with no password to supply.
    #[test]
    fn the_retired_reader_is_granted_nothing() {
        let grants = table(&["hyperliquid", "rh-chain"], &["hyperliquid", "derive-xyz"]);
        assert!(grants.iter().all(|g| g.identity != "reader"));
    }

    #[test]
    fn risk_publishes_its_root_alone_and_subscribes_to_nothing() {
        let grants = table(&["hyperliquid"], &["hyperliquid"]);
        let risk = grants.iter().find(|g| g.identity == GALATA_RISK).unwrap();
        assert_eq!(risk.publish, vec!["risk.>"]);
        assert_eq!(risk.subscribe, vec![format!("{GALATA_RISK_INBOX}.>")]);
        assert!(
            grants
                .iter()
                .filter(|g| g.identity != GALATA_RISK)
                .all(|g| !g.publish.iter().any(|s| s.starts_with("risk.")))
        );
    }

    #[test]
    fn one_venue_cannot_publish_anothers_subjects() {
        // The whole point: the server refuses it, rather than a reviewer
        // noticing.
        let grants = table(&["hyperliquid", "rh-chain"], &["hyperliquid", "derive-xyz"]);
        let hl = grants
            .iter()
            .find(|g| g.identity == "datawatch-hyperliquid")
            .unwrap();
        assert!(
            !hl.publish.iter().any(|s| s.contains("rh-chain")),
            "{:?}",
            hl.publish
        );
    }

    /// A root with one direction is still a granted root. `markets.` is
    /// published by every capture identity and read by none, which is the
    /// shape this table is for — not an oversight the coverage guard should
    /// start reporting.
    #[test]
    fn every_root_the_code_declares_is_granted_to_somebody() {
        // The guard's rule, asserted here too so a root added without a grant
        // fails a test as well as the build.
        let grants = table(&["hyperliquid"], &["hyperliquid"]);
        for root in ROOTS {
            assert!(grants.covers(root), "{root} is granted to nobody");
        }
    }

    #[test]
    fn a_root_nobody_is_granted_is_visible_as_such() {
        assert!(!table(&["hyperliquid"], &["hyperliquid"]).covers("views."));
    }

    #[test]
    fn the_bus_admin_may_administer_the_streams_and_nothing_else() {
        let grants = table(&["hyperliquid"], &["hyperliquid"]);
        let admin = grants.iter().find(|g| g.identity == BUS_ADMIN).unwrap();
        for stream in ["MARKETS", "ACCOUNTS", "STATUS"] {
            for verb in ["CREATE", "UPDATE", "INFO"] {
                let subject = format!("$JS.API.STREAM.{verb}.{stream}");
                assert!(admin.publish.contains(&subject), "missing {subject}");
            }
        }
        assert!(
            admin
                .publish
                .iter()
                .all(|s| s.starts_with("$JS.API.STREAM.")
                    || s.starts_with("$JS.API.CONSUMER.") && s.contains(".backup")),
            "it publishes no data, and makes the backup consumers alone: {:?}",
            admin.publish
        );
        assert!(
            !admin
                .publish
                .iter()
                .any(|s| s.contains("DELETE") || s.contains("PURGE")),
            "it may not delete or purge a stream"
        );
        assert_eq!(admin.subscribe, vec![format!("{BUS_ADMIN_INBOX}.>")]);
    }

    #[test]
    fn galata_markets_may_consume_the_windows_and_nothing_else() {
        let grants = table(&["hyperliquid"], &["hyperliquid"]);
        let markets = grants
            .iter()
            .find(|g| g.identity == GALATA_MARKETS)
            .unwrap();
        for stream in ["MARKETS", "STATUS", "ACCOUNTS", "RISK"] {
            let info = format!("$JS.API.STREAM.INFO.{stream}");
            assert!(markets.publish.contains(&info), "missing {info}");
            let unnamed = format!("$JS.API.CONSUMER.CREATE.{stream}");
            assert!(markets.publish.contains(&unnamed), "missing {unnamed}");
            for verb in ["CREATE", "DELETE", "INFO", "MSG.NEXT"] {
                let subject = format!("$JS.API.CONSUMER.{verb}.{stream}.>");
                assert!(markets.publish.contains(&subject), "missing {subject}");
            }
        }
        // An account's newest set and the book's newest measurement: the
        // account and risk streams' own message get, and no other stream's.
        let gets = [
            "$JS.API.STREAM.MSG.GET.ACCOUNTS".to_string(),
            "$JS.API.STREAM.MSG.GET.RISK".to_string(),
        ];
        for get in &gets {
            assert!(markets.publish.contains(get), "missing {get}");
        }
        assert!(markets.publish.contains(&"$KV.WATCHLIST.>".to_string()));
        // The TWAP records are galata-exec's to write: it reads them alone.
        assert!(!markets.publish.contains(&"$KV.EXEC_TWAPS.>".to_string()));
        // Its one data subject: the paper orders it has checked
        // (`add-paper-trading`, design D2).
        assert!(markets.publish.contains(&"paper.orders.>".to_string()));
        assert!(
            markets
                .publish
                .contains(&"$JS.API.STREAM.MSG.GET.LISTINGS".to_string())
        );
        for subject in &markets.publish {
            assert!(
                subject.starts_with("$JS.API.CONSUMER.")
                    || subject.starts_with("$JS.API.STREAM.INFO.")
                    || subject.starts_with("$JS.API.STREAM.MSG.GET.")
                    || subject == "$JS.API.DIRECT.GET.KV_WATCHLIST.>"
                    || subject == "$JS.FC.KV_WATCHLIST.>"
                    || subject == "$KV.WATCHLIST.>"
                    || subject == "paper.orders.>"
                    || subject == "$JS.API.DIRECT.GET.KV_STRATEGIES.>"
                    || subject == "$JS.FC.KV_STRATEGIES.>"
                    || subject == "$KV.STRATEGIES.>"
                    || subject == "$JS.API.DIRECT.GET.KV_ALGOS.>"
                    || subject == "$JS.FC.KV_ALGOS.>"
                    || subject == "$KV.ALGOS.>"
                    || subject == "algos.changes.>"
                    || subject == "exec.orders.>"
                    || subject == "$JS.API.DIRECT.GET.KV_EXEC.>"
                    || subject == "$JS.FC.KV_EXEC.>"
                    || subject == "$KV.EXEC.>"
                    || subject == "$JS.API.DIRECT.GET.KV_EXEC_TWAPS.>"
                    || gets.contains(subject),
                "it administers no stream and publishes no data: {subject}"
            );
            assert!(
                !subject.contains("PURGE") && !subject.contains("STREAM.DELETE"),
                "it never empties a stream: {subject}"
            );
            assert!(
                !subject.starts_with("accounts.")
                    && !subject.starts_with("markets.")
                    && !subject.starts_with("risk.")
                    && !subject.starts_with("listings."),
                "it publishes no data: {subject}"
            );
        }
        assert_eq!(markets.subscribe, vec![format!("{GALATA_MARKETS_INBOX}.>")]);
    }

    #[test]
    fn each_ledger_publishes_its_own_venues_accounts_and_nothing_else() {
        let grants = table(&["hyperliquid"], &["hyperliquid", "derive-xyz"]);
        for (venue, other) in [("hyperliquid", "derive-xyz"), ("derive-xyz", "hyperliquid")] {
            let ledger = grants
                .iter()
                .find(|g| g.identity == format!("ledger-{venue}"))
                .unwrap();
            assert_eq!(ledger.publish, vec![format!("accounts.{venue}.>")]);
            assert!(
                !ledger.publish.iter().any(|s| s.contains(other)),
                "{:?}",
                ledger.publish
            );
            // Its own inbox only, where its acknowledgements arrive.
            assert_eq!(ledger.subscribe, vec![format!("{}.>", ledger_inbox(venue))]);
        }
        assert_eq!(ledger_inbox("derive-xyz"), "_INBOX_LEDGER_DERIVE_XYZ");
        assert_eq!(
            password_var(&ledger_identity("derive-xyz")),
            "GALATA_BROKER_PASSWORD_LEDGER_DERIVE_XYZ"
        );
    }

    #[test]
    fn nobody_but_a_ledger_publishes_an_account() {
        let grants = table(
            &["hyperliquid", "derive-xyz"],
            &["hyperliquid", "derive-xyz"],
        );
        for grant in grants.iter() {
            let publishes_accounts = grant.publish.iter().any(|s| s.starts_with("accounts."));
            // A ledger publishes its venue's accounts, and galata-paper the
            // paper accounts (`add-paper-trading`); nobody else.
            assert_eq!(
                publishes_accounts,
                grant.identity.starts_with("ledger-") || grant.identity == GALATA_PAPER,
                "{}: {:?}",
                grant.identity,
                grant.publish
            );
            // And nobody subscribes to one yet: galata-markets' grant arrives
            // with `add-markets-accounts`.
            assert!(
                !grant.subscribe.iter().any(|s| s.starts_with("accounts.")),
                "{}",
                grant.identity
            );
        }
    }

    #[test]
    fn a_venue_without_a_ledger_has_no_ledger_identity() {
        let grants = table(&["hyperliquid", "rh-chain"], &["hyperliquid"]);
        assert!(!grants.iter().any(|g| g.identity == "ledger-rh-chain"));
    }

    #[test]
    fn only_galata_markets_writes_the_watchlist() {
        for grant in table(&["hyperliquid", "derive-xyz"], &["hyperliquid"]).iter() {
            // galata-exec writes one bucket, the TWAP records
            // (`add-exec-twap-orders`), and no other.
            let writes = grant
                .publish
                .iter()
                .any(|s| s.starts_with("$KV.") && s != "$KV.EXEC_TWAPS.>");
            assert_eq!(
                writes,
                grant.identity == GALATA_MARKETS,
                "{}",
                grant.identity
            );
        }
    }

    #[test]
    fn each_capture_publishes_only_its_own_venues_listings() {
        let grants = table(&["hyperliquid", "derive-xyz"], &[]);
        for grant in grants.iter() {
            let listings: Vec<&String> = grant
                .publish
                .iter()
                .filter(|s| s.starts_with("listings."))
                .collect();
            match grant.identity.strip_prefix("datawatch-") {
                Some(venue) => assert_eq!(listings, vec![&format!("listings.{venue}.>")]),
                None => assert!(listings.is_empty(), "{}", grant.identity),
            }
        }
    }

    #[test]
    fn no_other_identity_touches_the_stream_api() {
        for grant in table(&["hyperliquid", "rh-chain"], &["hyperliquid", "derive-xyz"]).iter() {
            // The ones that do, each pinned by a test of its own above.
            if grant.identity == BUS_ADMIN
                || grant.identity == GALATA_MARKETS
                || grant.identity == GALATA_PAPER
                || grant.identity == GALATA_ALGOS
                || grant.identity == GALATA_EXEC
                || grant.identity == GALATA_EXEC_GUARD
                || grant.identity == GALATA_BACKUP
                || grant.identity.starts_with("datawatch-")
            {
                continue;
            }
            assert!(
                !grant
                    .publish
                    .iter()
                    .chain(&grant.subscribe)
                    .any(|s| s.starts_with("$JS")),
                "{} is granted the stream API",
                grant.identity
            );
        }
    }

    #[test]
    fn galata_paper_publishes_paper_accounts_and_reads_its_two_streams() {
        let grants = table(&["hyperliquid"], &["hyperliquid"]);
        let paper = grants.iter().find(|g| g.identity == GALATA_PAPER).unwrap();
        let data: Vec<&String> = paper
            .publish
            .iter()
            .filter(|s| !s.starts_with('$'))
            .collect();
        assert_eq!(data, vec!["accounts.paper.>"], "its one data subject");
        for subject in &paper.publish {
            if subject.starts_with('$') {
                assert!(
                    subject.contains(".PAPER_ORDERS") || subject.contains(".MARKETS"),
                    "only its two streams: {subject}"
                );
                assert!(
                    !subject.contains("STREAM.CREATE")
                        && !subject.contains("STREAM.UPDATE")
                        && !subject.contains("PURGE")
                        && !subject.contains("STREAM.DELETE"),
                    "it administers no stream: {subject}"
                );
            }
        }
        assert!(!paper.publish.iter().any(|s| s.starts_with("paper.")));
        assert_eq!(paper.subscribe, vec![format!("{GALATA_PAPER_INBOX}.>")]);
        // Nobody but galata-markets places a paper order.
        for grant in grants.iter() {
            let places = grant.publish.iter().any(|s| s.starts_with("paper."));
            assert_eq!(
                places,
                grant.identity == GALATA_MARKETS,
                "{}",
                grant.identity
            );
        }
    }

    #[test]
    fn algo_runners_read_their_four_streams_and_publish_nothing() {
        let grants = table(&["hyperliquid"], &["hyperliquid"]);
        let algos = grants.iter().find(|g| g.identity == GALATA_ALGOS).unwrap();
        for subject in &algos.publish {
            assert!(
                subject.starts_with("$JS.API.") || subject.starts_with("$JS.FC."),
                "no data subject and no write: {subject}"
            );
            assert!(
                subject.contains(".MARKETS")
                    || subject.contains(".ACCOUNTS")
                    || subject.contains(".KV_ALGOS")
                    || subject.contains(".STRATEGY_WINDOW"),
                "only its four streams: {subject}"
            );
            for forbidden in ["STREAM.CREATE", "STREAM.UPDATE", "STREAM.DELETE", "PURGE"] {
                assert!(!subject.contains(forbidden), "{subject}");
            }
        }
        assert!(!algos.publish.iter().any(|s| s.starts_with("paper.")));
        assert!(!algos.publish.iter().any(|s| s.starts_with("exec.")));
        assert!(!algos.publish.iter().any(|s| s.starts_with("$KV.")));
        assert_eq!(algos.subscribe, vec![format!("{GALATA_ALGOS_INBOX}.>")]);
    }

    #[test]
    fn galata_exec_reads_its_orders_and_publishes_the_strategy_window_alone() {
        let grants = table(&["hyperliquid"], &["hyperliquid"]);
        let exec = grants.iter().find(|g| g.identity == GALATA_EXEC).unwrap();
        // Its one write to a bucket: the TWAP records.
        let kv: Vec<&String> = exec
            .publish
            .iter()
            .filter(|s| s.starts_with("$KV."))
            .collect();
        assert_eq!(kv, vec!["$KV.EXEC_TWAPS.>"]);
        let data: Vec<&String> = exec
            .publish
            .iter()
            .filter(|s| !s.starts_with('$'))
            .collect();
        assert_eq!(data, vec!["strategies.>"], "its one data subject");
        for subject in exec.publish.iter().filter(|s| s.starts_with('$')) {
            assert!(
                [
                    ".EXEC_ORDERS",
                    ".ACCOUNTS",
                    ".KV_ALGOS",
                    ".KV_EXEC",
                    ".EXEC_TWAPS",
                    ".STRATEGY_WINDOW"
                ]
                .iter()
                .any(|s| subject.contains(s)),
                "only its streams: {subject}"
            );
            for forbidden in ["STREAM.CREATE", "STREAM.UPDATE", "STREAM.DELETE", "PURGE"] {
                assert!(!subject.contains(forbidden), "{subject}");
            }
            assert!(
                !subject.starts_with("$KV.") || subject == "$KV.EXEC_TWAPS.>",
                "it writes no key but a TWAP record: {subject}"
            );
        }
        assert_eq!(exec.subscribe, vec![format!("{GALATA_EXEC_INBOX}.>")]);
        // Nobody but galata-markets places a real order, and nobody but
        // galata-exec publishes the strategy window.
        for grant in grants.iter() {
            let places = grant.publish.iter().any(|s| s.starts_with("exec."));
            assert_eq!(
                places,
                grant.identity == GALATA_MARKETS,
                "{}",
                grant.identity
            );
            let window = grant.publish.iter().any(|s| s.starts_with("strategies."));
            assert_eq!(window, grant.identity == GALATA_EXEC, "{}", grant.identity);
            let halts = grant.publish.iter().any(|s| s.starts_with("$KV.EXEC."));
            assert_eq!(
                halts,
                grant.identity == GALATA_MARKETS,
                "{}",
                grant.identity
            );
            // And nobody but galata-exec records a TWAP.
            let twaps = grant
                .publish
                .iter()
                .any(|s| s.starts_with("$KV.EXEC_TWAPS."));
            assert_eq!(twaps, grant.identity == GALATA_EXEC, "{}", grant.identity);
        }
    }

    #[test]
    fn the_guard_reads_the_twap_records_alone() {
        let grants = table(&["hyperliquid"], &["hyperliquid"]);
        let guard = grants
            .iter()
            .find(|g| g.identity == GALATA_EXEC_GUARD)
            .unwrap();
        for subject in &guard.publish {
            assert!(
                subject.contains(".KV_EXEC_TWAPS"),
                "only the TWAP records: {subject}"
            );
            assert!(
                subject.starts_with("$JS.API."),
                "no data subject, no write: {subject}"
            );
            for forbidden in [
                "STREAM.CREATE",
                "STREAM.UPDATE",
                "STREAM.DELETE",
                "PURGE",
                "MSG.DELETE",
            ] {
                assert!(!subject.contains(forbidden), "{subject}");
            }
        }
        assert!(
            guard
                .publish
                .contains(&"$JS.API.DIRECT.GET.KV_EXEC_TWAPS.>".to_string())
        );
        assert_eq!(
            guard.subscribe,
            vec![format!("{GALATA_EXEC_GUARD_INBOX}.>")]
        );
    }

    #[test]
    fn the_backup_host_fetches_and_acknowledges_its_own_consumers_alone() {
        let grants = table(&["hyperliquid"], &["hyperliquid"]);
        let backup = grants.iter().find(|g| g.identity == GALATA_BACKUP).unwrap();
        for subject in &backup.publish {
            assert!(subject.starts_with('$'), "no data subject: {subject}");
            assert!(
                subject.ends_with(".backup")
                    || subject.contains(".backup.")
                    || subject.starts_with("$JS.API.STREAM.INFO."),
                "its own consumer, or a stream's info: {subject}"
            );
            for forbidden in ["CREATE", "DELETE", "UPDATE", "PURGE", "$KV.", "DIRECT"] {
                assert!(!subject.contains(forbidden), "{subject}");
            }
        }
        assert_eq!(backup.subscribe, vec![format!("{GALATA_BACKUP_INBOX}.>")]);
    }

    #[test]
    fn only_galata_markets_writes_algo_records_and_their_changes() {
        for grant in table(&["hyperliquid", "derive-xyz"], &["hyperliquid"]).iter() {
            let writes = grant
                .publish
                .iter()
                .any(|s| s.starts_with("$KV.ALGOS") || s.starts_with("algos.") || s == "$KV.>");
            assert_eq!(
                writes,
                grant.identity == GALATA_MARKETS,
                "{}",
                grant.identity
            );
        }
    }

    #[test]
    fn only_galata_markets_writes_strategy_overrides() {
        for grant in table(&["hyperliquid", "derive-xyz"], &["hyperliquid"]).iter() {
            let writes = grant
                .publish
                .iter()
                .any(|s| s.starts_with("$KV.STRATEGIES") || s == "$KV.>");
            assert_eq!(
                writes,
                grant.identity == GALATA_MARKETS,
                "{}",
                grant.identity
            );
        }
    }

    #[test]
    fn the_leaf_identity_receives_three_kinds_and_sends_nothing() {
        let grant = dev_feed(&["hyperliquid", "derive-xyz"]);
        assert_eq!(grant.identity, "dev-feed");
        assert!(grant.leaf_only, "admitted on the leaf port alone");
        assert!(
            grant.publish.is_empty(),
            "the leaf publishes nothing into production"
        );
        assert_eq!(
            grant.subscribe,
            vec![
                "markets.>",
                "listings.>",
                "status.hyperliquid",
                "status.derive-xyz"
            ]
        );
        assert!(
            grant
                .subscribe
                .iter()
                .all(|s| !s.starts_with("$JS") && !s.starts_with("$KV") && s != ">"),
            "no stream API and no wildcard of everything"
        );
    }

    #[test]
    fn the_leaf_identity_is_rendered_leaf_only_with_a_denial() {
        let cfg = rendered();
        let block: Vec<&str> = directives(&cfg)
            .skip_while(|l| *l != "      user: dev-feed")
            .take(7)
            .collect();
        assert_eq!(block[0], "      user: dev-feed");
        assert_eq!(block[1], "      password: $GALATA_BROKER_PASSWORD_DEV_FEED");
        assert_eq!(block[3], "        publish: { deny: [\">\"] }");
        assert_eq!(
            block[4],
            "        subscribe: { allow: [\"markets.>\", \"listings.>\", \"status.hyperliquid\", \"status.rh-chain\"] }"
        );
        assert_eq!(block[6], "      allowed_connection_types: [\"LEAFNODE\"]");
    }

    #[test]
    fn no_other_identity_is_leaf_only() {
        let table = table(&["hyperliquid"], &["hyperliquid"]);
        let leaf: Vec<&str> = table
            .iter()
            .filter(|g| g.leaf_only)
            .map(|g| g.identity.as_str())
            .collect();
        assert_eq!(leaf, vec!["dev-feed"]);
    }
}
