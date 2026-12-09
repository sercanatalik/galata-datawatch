//! Which adapter a venue name means.
//!
//! **This is the only module in the crate that names a venue**, which is what
//! `scripts/check-venue-boundary.sh` keeps honest: everything above the seam
//! holds a `dyn Adapter` and cannot tell two venues apart.
//!
//! A venue name appearing elsewhere is a branch that will be wrong for the next
//! venue, and it will be wrong quietly.

#[cfg(feature = "hyperliquid")]
pub mod hyperliquid;

/// Robinhood Chain. The decoder is pure and unconditional; nothing here yet
/// makes a request.
#[cfg(feature = "rh-chain")]
pub mod rh_chain;

/// Robinhood Crypto. Behind the `rh-crypto` feature, which carries the
/// signing dependencies a tape reader has no use for.
#[cfg(feature = "rh-crypto")]
pub mod rh_crypto;

/// Derive: options, from public data. Behind the `derive-xyz` feature.
#[cfg(feature = "derive-xyz")]
pub mod derive_xyz;

#[cfg(feature = "capture")]
use galata_wire::Series;

#[cfg(feature = "capture")]
use crate::capture::Fetch;
#[cfg(feature = "capture")]
use crate::record::Payload;
use crate::venue::{Adapter, ConstructError};

/// Every venue this build can speak to.
///
/// A name absent here is one whose feature is off — which is a configuration a
/// build refuses rather than a venue it silently skips.
pub fn known() -> Vec<&'static str> {
    // A cfg on each element rather than a conditional push: the list is a
    // literal, so what this build speaks is readable at a glance.
    [
        #[cfg(feature = "hyperliquid")]
        hyperliquid::VENUE,
        #[cfg(feature = "rh-chain")]
        rh_chain::VENUE,
        #[cfg(feature = "rh-crypto")]
        rh_crypto::VENUE,
        #[cfg(feature = "derive-xyz")]
        derive_xyz::VENUE,
    ]
    .to_vec()
}

/// What a boot check learned from a venue, for the boot to act on.
///
/// Empty for a venue checked against a listing, which is not a thing the
/// record keeps.
#[cfg(feature = "capture")]
#[derive(Debug, Default)]
pub struct Universe {
    /// The reference answers the check read: the venue's bytes, which the
    /// boot takes through the one path so the record holds what the check
    /// was decided on.
    pub pages: Vec<Payload>,
    /// Instruments the venue does not have, that capture would otherwise
    /// subscribe to because they follow from the declared set, each with the
    /// reason in plain words. The boot retires them before the first
    /// subscribe.
    pub absent: Vec<(galata_wire::Ticker, String)>,
}

/// Why a venue could not be resolved.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ResolveError {
    /// No adapter answers to this name in this build.
    #[error("{name:?} is not a venue this build implements. Compiled in: {known}")]
    Unknown {
        /// The name asked for.
        name: String,
        /// What is available, so a refusal says what to do next.
        known: String,
    },
    /// The adapter refused its configuration.
    #[error("{0}")]
    Construct(#[from] ConstructError),
    /// A named secret could not be read.
    ///
    /// **The variable's name is in the error; its value never is** — the whole
    /// reason `Secret` exists.
    #[error("{0}")]
    Secret(crate::config::ConfigError),
    /// The configuration names something the venue does not list, or the
    /// listing could not be read.
    #[error("{detail}")]
    Universe {
        /// What was wrong.
        detail: String,
    },
}

/// What an adapter is built from, venue-neutrally.
///
/// One variant per venue. Adding a venue adds a variant here and nowhere else,
/// which is what makes the boundary checkable.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum AdapterConfig {
    /// Hyperliquid.
    #[cfg(feature = "hyperliquid")]
    Hyperliquid(hyperliquid::Config),
    /// Robinhood Chain.
    #[cfg(feature = "rh-chain")]
    RhChain(rh_chain::Config),
    /// Robinhood Crypto.
    #[cfg(feature = "rh-crypto")]
    RhCrypto(rh_crypto::Config),
    /// Derive options.
    #[cfg(feature = "derive-xyz")]
    DeriveXyz(derive_xyz::Config),
}

/// Whether a venue supplies a series, by either route.
///
/// Answered from the adapter's own declaration rather than from a second list
/// here: a second implementation of what a venue serves does not fail, it
/// disagrees.
// A build with no adapter feature has no arms here, so the parameters are
// genuinely unused. That build is legitimate — it is what a tape reader takes —
// and the alternative to naming it is a lint nobody can satisfy.
#[cfg_attr(not(feature = "hyperliquid"), allow(unused_variables))]
pub fn supplies(venue: &str, series: galata_wire::Series) -> bool {
    match venue {
        #[cfg(feature = "hyperliquid")]
        hyperliquid::VENUE => declaration_of_hyperliquid()
            .map(|d| d.supplies(series))
            .unwrap_or(false),
        #[cfg(feature = "rh-chain")]
        rh_chain::VENUE => matches!(
            series,
            galata_wire::Series::Transfers | galata_wire::Series::Mints
        ),
        // The venue serves one thing: the current top of book, when asked.
        #[cfg(feature = "rh-crypto")]
        rh_crypto::VENUE => series == galata_wire::Series::Quotes,
        // One channel carries an option's quote, marks and pricing, and
        // `quotes` is the series that subscribes it. **Not `trades`**: the
        // venue has the channel and this capture does not take it, so a
        // configuration naming it is refused rather than accepted and ignored.
        #[cfg(feature = "derive-xyz")]
        derive_xyz::VENUE => series == galata_wire::Series::Quotes,
        _ => false,
    }
}

/// **The venue's own limit on subscriptions**, where it states one
/// (`dynamic-watchlist-on-bus`): a declared set past it is refused when the
/// configuration is loaded. No cap of galata's own is applied — Derive's fifty
/// was one, and is gone.
#[cfg_attr(not(feature = "hyperliquid"), allow(unused_variables))]
pub fn subscription_limit(venue: &str) -> Option<u32> {
    match venue {
        // Halved, as the adapter halves it: a handover holds two connections'
        // subscriptions from one address for a moment.
        #[cfg(feature = "hyperliquid")]
        hyperliquid::VENUE => u32::try_from(hyperliquid::SUBSCRIPTION_LIMIT / 2).ok(),
        _ => None,
    }
}

/// What is wrong with a declared instrument's name, where the venue's names
/// have a form a configuration can be checked against without asking it.
///
/// `None` for a name that fits, and for every venue whose names have no such
/// form: whether one of those exists is the venue's to say, at boot.
#[cfg_attr(not(feature = "derive-xyz"), allow(unused_variables))]
pub fn instrument_problem(venue: &str, ticker: &str) -> Option<String> {
    match venue {
        #[cfg(feature = "derive-xyz")]
        // An option's name, or a perpetual's (`add-derive-algo-execution`).
        derive_xyz::VENUE => match derive_xyz::perpetual_currency(ticker) {
            Some(_) => None,
            None => derive_xyz::OptionName::parse(ticker)
                .err()
                .map(|e| format!("{e}, or a perpetual's name, <CCY>-PERP")),
        },
        _ => None,
    }
}

/// What a venue's ledger costs, in the venue's own request weight — **where
/// this build keeps a ledger for it**. `None` is *no ledger here*, which the
/// configuration refuses by name.
///
/// Hyperliquid's figures were read from its documentation on 2026-09-25
/// (`design/measured.md`, *what Hyperliquid says about an account*): 1,200
/// weight a minute **per IP**, shared with capture's walk; `clearinghouseState`
/// 2; `subAccounts` and `userAbstraction` 20, as *"all other documented info
/// requests"* — the second is not documented at all, so 20 is the documented
/// default assumed, not a figure stated for it.
#[cfg_attr(
    not(all(feature = "hyperliquid", feature = "ledger")),
    allow(unused_variables)
)]
pub fn ledger_cost(venue: &str) -> Option<crate::config::LedgerCost> {
    match venue {
        #[cfg(all(feature = "hyperliquid", feature = "ledger"))]
        hyperliquid::VENUE => Some(crate::config::LedgerCost {
            budget_per_minute: 1_200.0,
            snapshot: 2.0,
            discovery: 20.0,
            mode: 20.0,
            // `userFillsByTime`, `userFunding`, `userNonFundingLedgerUpdates`:
            // 20 each, as "all other documented info requests", plus 1 per
            // 20 items for fills and funding (read 2026-09-25).
            events: 20.0,
            // `spotClearinghouseState` weighs 2; `borrowLendUserState` and
            // `spotMeta` 20, as other documented info requests (read
            // 2026-11-26).
            balances: 2.0,
            borrow_lend: 20.0,
            reference: 20.0,
            // `frontendOpenOrders` per dex each snapshot; `historicalOrders`
            // and `portfolio` each events pass: 20 each, as other documented
            // info requests (`add-account-vocabulary-orders`, design D3).
            open_orders: 20.0,
            history: 40.0,
            // Per dex, by address alone, unauthenticated.
            has_dexes: true,
            reads_with_key: false,
        }),
        // Design D6 of `add-derive-account-ledger`. Reads are limited per
        // wallet, "not per-subaccount or per-session-key": 5 a second for a
        // trader, so 300 a minute, shared with the owner's own use and the
        // margin optimiser's simulations (read 2026-11-26).
        #[cfg(all(feature = "derive-xyz", feature = "ledger"))]
        derive_xyz::VENUE => Some(crate::config::LedgerCost {
            budget_per_minute: 300.0,
            // One `private/get_all_portfolios` per wallet per snapshot,
            // whatever its subaccounts number (design D1); and, at worst, the
            // liquidation history a snapshot that states a liquidation is
            // followed by, once a snapshot
            // (`capture-liquidations-and-transfers`, design D9).
            snapshot: 2.0,
            // `private/get_subaccounts` and `private/session_keys`. The key's
            // lookup, `public/get_wallets_from_session_key`, is unsigned and
            // names no wallet, so it is not the wallet's to pay for.
            discovery: 2.0,
            // No mode, no account-wide reads, no paged events walk.
            mode: 0.0,
            events: 0.0,
            balances: 0.0,
            borrow_lend: 0.0,
            reference: 0.0,
            // The open orders ride the snapshot's answer (design D4 of
            // `add-account-vocabulary-orders`); the order, trade, funding and
            // value history are four wallet-wide windows each events pass,
            // one page each as measured on 2026-11-27. With them, the
            // deposit, withdrawal and transfer histories, three wallet-wide
            // answers without pages, and the liquidation history, one page a
            // subaccount as measured on 2026-12-05. That last is public and
            // unsigned, and is counted against the wallet all the same.
            open_orders: 0.0,
            history: 8.0,
            // A wallet read whole, every request signed by a session key.
            has_dexes: false,
            reads_with_key: true,
        }),
        _ => None,
    }
}

/// What a ledger run is handed, whichever venue it is for.
#[cfg(all(feature = "capture", feature = "ledger"))]
pub struct LedgerParts {
    /// The ledger root's archive.
    pub archive: crate::record::Archive,
    /// Where events go.
    pub sink: Box<dyn crate::sink::Sink>,
    /// The fingerprint key.
    pub key: crate::ledger::FingerprintKey,
    /// How often.
    pub cadences: crate::ledger::run::Cadences,
    /// The declared masters on this venue, resolved and checked.
    pub masters: Vec<crate::ledger::ResolvedAccount>,
    /// The bindings, read back from the ledger root.
    pub bindings: crate::ledger::Bindings,
    /// Where the status surface is written.
    pub status: crate::capture::StatusFile,
    /// Where the fold's report is written, and its tolerances.
    pub fold: (crate::capture::StatusFile, crate::ledger::fold::Tolerances),
    /// Where the ledger is projected, if anywhere (`ledger.tape`).
    pub projection: Option<std::path::PathBuf>,
    /// How far behind an events read the fold takes rows (`settle_secs`), in
    /// microseconds; `None` for the default.
    pub settle_allowance_micros: Option<i64>,
    /// The account segments the start left stating no account, having
    /// restored those it could (`keep-segment-labels-through-compaction`).
    pub unlabelled_segments: u64,
    /// The account stream, where a broker is configured
    /// (`add-realtime-account-ledger`).
    #[cfg(feature = "capture")]
    pub bus: Option<Box<dyn crate::ledger::publish::AccountBus>>,
}

/// Run a venue's ledger until cancelled.
///
/// **Here because it names the venue**: the loop is generic over the venue's
/// [`AccountVenue`](crate::ledger::run::AccountVenue), and choosing which one
/// is the one decision `check-venue-boundary.sh` keeps in this module.
#[cfg(all(feature = "capture", feature = "ledger"))]
#[cfg_attr(not(feature = "hyperliquid"), allow(unused_variables))]
pub async fn run_ledger(
    venue: &str,
    market: &str,
    parts: LedgerParts,
    shutdown: tokio_util::sync::CancellationToken,
) -> Result<(), Box<dyn std::error::Error>> {
    match venue {
        #[cfg(feature = "hyperliquid")]
        hyperliquid::VENUE => {
            let network = hyperliquid::Market::parse(market)?;
            let accounts = hyperliquid::accounts::HyperliquidAccounts::new(network.rest_url())?
                .with_key(parts.key.clone())
                .with_stream(crate::venue::Endpoint::public(network.ws_url()));
            let mut run = crate::ledger::run::LedgerRun::new(
                accounts,
                crate::capture::SystemClock,
                parts.archive,
                parts.sink,
                parts.key,
                parts.cadences,
                parts.masters,
                parts.bindings,
            )
            .with_status_file(parts.status)
            .with_unlabelled_segments(parts.unlabelled_segments)
            .with_fold(parts.fold.0, parts.fold.1)
            .with_projection(parts.projection)
            .with_settle_allowance(parts.settle_allowance_micros);
            if let Some(bus) = parts.bus {
                run = run.with_publication(bus);
            }
            run.run(shutdown).await?;
            Ok(())
        }
        #[cfg(feature = "derive-xyz")]
        derive_xyz::VENUE => {
            let network = derive_xyz::Market::parse(market)?;
            let accounts =
                derive_xyz::accounts::DeriveAccounts::new(network.rest_url(), parts.key.clone())?
                    .with_stream(crate::venue::Endpoint::public(network.ws_url()));
            let mut run = crate::ledger::run::LedgerRun::new(
                accounts,
                crate::capture::SystemClock,
                parts.archive,
                parts.sink,
                parts.key,
                parts.cadences,
                parts.masters,
                parts.bindings,
            )
            .with_status_file(parts.status)
            .with_unlabelled_segments(parts.unlabelled_segments)
            .with_fold(parts.fold.0, parts.fold.1)
            .with_projection(parts.projection)
            .with_settle_allowance(parts.settle_allowance_micros);
            if let Some(bus) = parts.bus {
                run = run.with_publication(bus);
            }
            run.run(shutdown).await?;
            Ok(())
        }
        other => Err(format!("{other} keeps no ledger in this build").into()),
    }
}

#[cfg(feature = "hyperliquid")]
fn declaration_of_hyperliquid() -> Option<crate::venue::Declaration> {
    use crate::venue::{Adapter, Construct};
    // A placeholder instrument: what a venue serves and pages does not depend
    // on which instruments are asked for.
    hyperliquid::Hyperliquid::new(
        hyperliquid::Config {
            market: hyperliquid::Market::Mainnet,
            instruments: vec![hyperliquid::Instrument::main("BTC")],
            candle_interval: "1m".into(),
        },
        None,
    )
    .ok()
    .map(|a| a.declaration().clone())
}

/// Whether resolution may read secrets, or must withhold what needs one.
///
/// Only a keyed venue reads the source: rh-chain's provider key and
/// rh-crypto's API keys. Without either compiled in — galata-markets' and
/// galata-margin's builds, with only the public venues' normalisers — the field is
/// allowed to go unread, and nowhere else.
#[derive(Clone, Copy)]
#[cfg_attr(
    not(any(feature = "rh-chain", feature = "rh-crypto")),
    allow(dead_code)
)]
enum Secrets<'a> {
    /// Capture: every declared secret is read, and an unset one refuses.
    Resolve(&'a dyn crate::config::SecretSource),
    /// Replay: nothing is read. A held endpoint is withheld.
    Withhold,
}

impl AdapterConfig {
    /// The adapter configuration a declared venue block means, **for a tool
    /// that connects** — every declared secret resolved, an unset one refused.
    ///
    /// **The only place a venue's name becomes a variant**, which is what keeps
    /// the boundary checkable.
    pub fn from_declared(
        name: &str,
        venue: &crate::config::VenueConfig,
        secrets: &dyn crate::config::SecretSource,
    ) -> Result<AdapterConfig, ResolveError> {
        AdapterConfig::resolve(name, venue, Secrets::Resolve(secrets))
    }

    /// The same, **for a tool that does not connect**: a replay normalising
    /// archived bytes, where the adapter is built for `normalise` alone.
    ///
    /// Takes no secret source at all, so none can be reached. An endpoint the
    /// configuration declares as held is [`crate::venue::Endpoint::Withheld`]:
    /// named, not resolved, and never the public node in its place. Every
    /// refusal about instruments, contracts and decimals is the same one
    /// capture makes — they are written once, in `resolve`.
    pub fn for_replay(
        name: &str,
        venue: &crate::config::VenueConfig,
    ) -> Result<AdapterConfig, ResolveError> {
        AdapterConfig::resolve(name, venue, Secrets::Withhold)
    }

    /// **A replay's adapter knows what capture followed, not only what was
    /// declared**: `seen` names the instruments the record holds reference
    /// answers for. A venue whose capture follows the shared watchlist
    /// declares few instruments or none; its record holds what the watchlist
    /// named. Derive's adapter recognises only the options it was built
    /// with, so a replay of a capture that pinned none read every payload as
    /// "not an instrument this capture declared" (measured 2026-11-30:
    /// 39,137 rows of quotes, spot and reference unparsed on the tape).
    /// Hyperliquid's drops an undeclared coin without a word: its xyz markets,
    /// followed from the watchlist once they were no longer pinned, vanished
    /// from four days of the tape on the first hourly run that replaced them,
    /// and with their daily history the book's VaR.
    ///
    /// Each seen name the venue would capture is added: a Derive option, or a
    /// Hyperliquid perp (`BTC`, `xyz:BRENTOIL`). [`replay_seen_kind`] says
    /// which of the record's kinds names them.
    #[allow(unused_mut, unused_variables)]
    pub fn with_replayed(mut self, seen: &std::collections::BTreeSet<String>) -> AdapterConfig {
        match &mut self {
            #[cfg(feature = "derive-xyz")]
            AdapterConfig::DeriveXyz(config) => {
                for name in seen {
                    // A perpetual too: one followed with no option of its
                    // underlying is captured as itself, not implied.
                    if !config.instruments.contains(name)
                        && (derive_xyz::OptionName::parse(name).is_ok()
                            || derive_xyz::perpetual_currency(name).is_some())
                    {
                        config.instruments.push(name.clone());
                    }
                }
            }
            #[cfg(feature = "hyperliquid")]
            AdapterConfig::Hyperliquid(config) => {
                for symbol in seen {
                    let instrument = match symbol.split_once(':') {
                        Some((dex, ticker)) => hyperliquid::Instrument::on_dex(ticker, dex),
                        None => hyperliquid::Instrument::main(symbol),
                    };
                    let token =
                        |s: &str| !s.is_empty() && s.chars().all(|c| c.is_ascii_alphanumeric());
                    // A perp's name only: a spot pair (`@107`, `PURR/USDC`)
                    // is never captured, and is not one.
                    let well_formed =
                        token(&instrument.ticker) && instrument.dex.as_deref().is_none_or(token);
                    if well_formed
                        && !config
                            .instruments
                            .iter()
                            .any(|i| i.venue_symbol() == instrument.venue_symbol())
                    {
                        config.instruments.push(instrument);
                    }
                }
            }
            #[allow(unreachable_patterns)]
            _ => {}
        }
        self
    }

    #[cfg_attr(not(feature = "hyperliquid"), allow(unused_variables))]
    #[allow(unused_variables)]
    fn resolve(
        name: &str,
        venue: &crate::config::VenueConfig,
        secrets: Secrets<'_>,
    ) -> Result<AdapterConfig, ResolveError> {
        match name {
            #[cfg(feature = "hyperliquid")]
            hyperliquid::VENUE => Ok(AdapterConfig::Hyperliquid(hyperliquid::Config {
                market: hyperliquid::Market::parse(&venue.market)
                    .map_err(ResolveError::Construct)?,
                instruments: venue
                    .instruments
                    .iter()
                    .map(|i| hyperliquid::Instrument {
                        ticker: i.ticker.clone(),
                        dex: i.dex.clone(),
                    })
                    .collect(),
                // **Required here and nowhere else.** A venue that pushes no
                // bars has no width to declare, so the field is optional in
                // the configuration and this venue, which does, refuses its
                // absence by name.
                candle_interval: venue.candle.clone().ok_or_else(|| ResolveError::Unknown {
                    name: format!(
                        "{name} declares no `candle`. This venue pushes bars, and the width it \
                         is subscribed at is declared rather than defaulted"
                    ),
                    known: known().join(", "),
                })?,
            })),
            #[cfg(feature = "derive-xyz")]
            derive_xyz::VENUE => Ok(AdapterConfig::DeriveXyz(derive_xyz::Config {
                market: derive_xyz::Market::parse(&venue.market)
                    .map_err(ResolveError::Construct)?,
                // The venue's own name is the ticker: it is already a legal
                // token, fractional strike and all.
                instruments: venue.instruments.iter().map(|i| i.ticker.clone()).collect(),
            })),
            #[cfg(feature = "rh-chain")]
            rh_chain::VENUE => Ok(AdapterConfig::RhChain(rh_chain::Config {
                // **Held where one is named, public where none is.** A
                // variable that is named and unset refuses here rather than
                // falling back to the public node — a silent fallback is how a
                // process runs for a week against the wrong provider.
                rpc_url: match (&venue.rpc_url_var, secrets) {
                    (Some(var), Secrets::Resolve(secrets)) => crate::venue::Endpoint::held(
                        var,
                        secrets.secret(var).map_err(ResolveError::Secret)?,
                    ),
                    (Some(var), Secrets::Withhold) => crate::venue::Endpoint::withheld(var),
                    (None, _) => crate::venue::Endpoint::public(rh_chain::PUBLIC_RPC),
                },
                instruments: venue
                    .instruments
                    .iter()
                    .map(|i| {
                        // **Both refused when absent, by name.** A chain
                        // instrument with no contract is unaddressable, and one
                        // with no decimals would be scaled by a guess that is
                        // wrong by a factor of a trillion for half the tokens
                        // on this chain.
                        let contract = i.contract.clone().ok_or_else(|| ResolveError::Unknown {
                            name: format!(
                                "{} declares no `contract`, and a chain instrument is \
                                     addressed by one",
                                i.ticker
                            ),
                            known: known().join(", "),
                        })?;
                        let decimals = i.decimals.ok_or_else(|| ResolveError::Unknown {
                            name: format!(
                                "{} declares no `decimals`. Stock tokens carry 18 and USDG \
                                 carries 6, so there is no default that is not wrong for one \
                                 of them",
                                i.ticker
                            ),
                            known: known().join(", "),
                        })?;
                        Ok(rh_chain::Instrument {
                            ticker: i.ticker.clone(),
                            contract,
                            decimals,
                        })
                    })
                    .collect::<Result<Vec<_>, ResolveError>>()?,
            })),
            #[cfg(feature = "rh-crypto")]
            rh_crypto::VENUE => {
                // **Required, and no default invented.** The venue documents no
                // limit — "undocumented and explicitly variable" — and the
                // interval is also the width of the gap one failure produces.
                let poll_secs = match venue.poll_secs {
                    Some(secs) if secs >= 1 => secs,
                    Some(_) => {
                        return Err(ResolveError::Unknown {
                            name: "rh-crypto declares poll_secs = 0; a poll needs at least a \
                                   second between asks"
                                .into(),
                            known: known().join(", "),
                        });
                    }
                    None => {
                        return Err(ResolveError::Unknown {
                            name: "rh-crypto declares no `poll_secs`. The venue's limits are \
                                   undocumented and variable, and the interval is also the \
                                   width of a gap one failed poll produces, so it is declared \
                                   rather than defaulted"
                                .into(),
                            known: known().join(", "),
                        });
                    }
                };
                let credential = match secrets {
                    // Replay normalises bytes and never asks, so it reads no
                    // key at all — the lane can rebuild this venue's tape.
                    Secrets::Withhold => None,
                    Secrets::Resolve(secrets) => {
                        let named = |field: &str, var: &Option<String>| {
                            var.clone().ok_or_else(|| ResolveError::Unknown {
                                name: format!(
                                    "rh-crypto declares no `{field}`. Every request to this \
                                     venue is signed, market data included, and an unsigned \
                                     one is a 401 that looks exactly like a revoked key"
                                ),
                                known: known().join(", "),
                            })
                        };
                        let api_key_var = named("api_key_var", &venue.api_key_var)?;
                        let private_key_var = named("private_key_var", &venue.private_key_var)?;
                        let api_key = secrets.secret(&api_key_var).map_err(ResolveError::Secret)?;
                        let private_key = secrets
                            .secret(&private_key_var)
                            .map_err(ResolveError::Secret)?;
                        let credential =
                            rh_crypto::sign::Credential::from_secrets(&api_key, &private_key)
                                .map_err(|error| ResolveError::Unknown {
                                    name: format!("{private_key_var}: {error}"),
                                    known: known().join(", "),
                                })?;
                        Some(std::sync::Arc::new(credential))
                    }
                };
                Ok(AdapterConfig::RhCrypto(rh_crypto::Config {
                    tickers: venue.instruments.iter().map(|i| i.ticker.clone()).collect(),
                    poll_secs,
                    credential,
                }))
            }
            other => Err(ResolveError::Unknown {
                name: other.to_string(),
                known: known().join(", "),
            }),
        }
    }
}

/// Check a configuration's declared instruments against what the venue lists,
/// **before anything connects**.
///
/// This lives here rather than in the binary because it is the one place
/// permitted to name a venue — and it is not on the [`Adapter`] trait because
/// that seam's whole claim is that it has no network and needs no runtime.
///
/// **Measured 2026-09-20:** an unlisted coin is answered by a hang-up rather
/// than a refusal, and it takes every other subscription on the socket with
/// it. One request per dex removes the whole failure mode.
///
/// **Returns what it learned**, as a [`Universe`], where checking a venue means
/// reading its reference data: they are the venue's bytes, and the caller
/// takes them through the one path so the record holds what the check was
/// decided on. Empty for a venue checked against a listing, which is not a
/// thing the record keeps.
///
/// `now_micros` is the caller's clock reading, stamped on those answers as
/// their receipt time. Nothing here reads a clock.
#[cfg(feature = "capture")]
#[cfg_attr(not(feature = "derive-xyz"), allow(unused_variables))]
pub async fn check_universe(
    config: &AdapterConfig,
    now_micros: i64,
) -> Result<Universe, ResolveError> {
    // See `History::for_config`: an empty `AdapterConfig` still needs an arm.
    #[cfg(not(any(
        feature = "hyperliquid",
        feature = "rh-chain",
        feature = "rh-crypto",
        feature = "derive-xyz"
    )))]
    {
        let _ = config;
        return Ok(Universe::default());
    }
    #[cfg(any(
        feature = "hyperliquid",
        feature = "rh-chain",
        feature = "rh-crypto",
        feature = "derive-xyz"
    ))]
    match config {
        #[cfg(feature = "hyperliquid")]
        AdapterConfig::Hyperliquid(c) => {
            use crate::venue::{Construct, universe};
            let adapter = hyperliquid::Hyperliquid::new(c.clone(), None)?;
            let client = adapter.client();
            // **The answers are kept**: each dex's `meta` is the reference data
            // of every captured coin on it, so the boot takes them through the
            // one path (`normalise-instrument-reference`).
            let mut pages = Vec::new();
            for dex in adapter.dexes() {
                let page =
                    client
                        .meta(&dex, now_micros)
                        .await
                        .map_err(|e| ResolveError::Universe {
                            detail: e.to_string(),
                        })?;
                let listed =
                    hyperliquid::listed(&page.payload).map_err(|e| ResolveError::Universe {
                        detail: e.to_string(),
                    })?;
                pages.push(page);
                let declared: Vec<String> = adapter
                    .instruments()
                    .iter()
                    .filter(|i| i.dex.clone().unwrap_or_default() == dex)
                    .map(|i| i.venue_symbol())
                    .collect();
                universe::check(hyperliquid::VENUE, &dex, &declared, &listed).map_err(|e| {
                    ResolveError::Universe {
                        detail: e.to_string(),
                    }
                })?;
            }
            Ok(Universe {
                pages,
                absent: Vec::new(),
            })
        }
        // A chain has no instrument universe to check against: a contract
        // either emits logs or it does not, and asking produces an empty
        // answer rather than a refusal. The chain-id check at boot is the
        // equivalent guard, and it lives in the loop because it needs the
        // provider.
        #[cfg(feature = "rh-chain")]
        AdapterConfig::RhChain(_) => Ok(Universe::default()),
        // **Unchecked, and said so.** The listing endpoint is signed like every
        // other, and how the venue answers an unknown symbol has not been
        // observed — no credentials were obtained. The first poll is where an
        // unlisted symbol shows itself, and the archive keeps that answer.
        #[cfg(feature = "rh-crypto")]
        AdapterConfig::RhCrypto(_) => Ok(Universe::default()),
        // **An unknown name refuses the start; an expired one does not.** The
        // venue acknowledges a subscription to either with `ok` and then says
        // nothing (measured 2026-11-24), so this is the only place a mistyped
        // name is caught — and an option that expired yesterday is not a
        // mistake, it is Tuesday. The venue still answers for an expired
        // option, which is what lets the two be told apart.
        #[cfg(feature = "derive-xyz")]
        AdapterConfig::DeriveXyz(c) => {
            use crate::venue::Construct;
            let adapter = derive_xyz::DeriveXyz::new(c.clone(), None)?;
            let client = adapter.client();
            let pace =
                std::time::Duration::from_millis(adapter.declaration().budget.interval_ms(1, 1.0));
            let mut pages = Vec::with_capacity(adapter.options().len());
            let mut standings = Vec::with_capacity(adapter.options().len());
            for (asked, name) in adapter.options().iter().enumerate() {
                if asked > 0 {
                    tokio::time::sleep(pace).await;
                }
                let page = client.instrument(name, now_micros).await.map_err(|e| {
                    ResolveError::Universe {
                        detail: format!(
                            "{}: the venue's instruments could not be read, so nothing can be \
                             checked: {e}",
                            derive_xyz::VENUE
                        ),
                    }
                })?;
                let standing = derive_xyz::standing(name, &page.payload)
                    .map_err(|detail| ResolveError::Universe { detail })?;
                standings.push((name.clone(), standing));
                pages.push(page);
            }
            derive_xyz::judge_set(&standings)
                .map_err(|detail| ResolveError::Universe { detail })?;

            // **The perpetual of each underlying, after the options.** One
            // the venue does not list is no reason to refuse options the
            // operator declared: it is handed back as absent, and the boot
            // retires it before the first subscribe.
            let mut absent = Vec::new();
            for name in adapter.perpetuals() {
                tokio::time::sleep(pace).await;
                let page = client.instrument(&name, now_micros).await.map_err(|e| {
                    ResolveError::Universe {
                        detail: format!(
                            "{}: the venue's instruments could not be read, so nothing can be \
                             checked: {e}",
                            derive_xyz::VENUE
                        ),
                    }
                })?;
                match derive_xyz::perpetual_standing(&name, &page.payload)
                    .map_err(|detail| ResolveError::Universe { detail })?
                {
                    derive_xyz::PerpetualStanding::Absent => {
                        let ticker = galata_wire::Ticker::new(name)
                            .map_err(|e| ResolveError::Construct(e.into()))?;
                        absent.push((ticker, "not listed".to_string()));
                    }
                    // Live, or inactive: the answer says which, and the loop
                    // acts on it when it takes the answer.
                    derive_xyz::PerpetualStanding::Live
                    | derive_xyz::PerpetualStanding::Inactive => pages.push(page),
                }
            }
            Ok(Universe { pages, absent })
        }
    }
}

/// Build the adapter a configuration names.
pub fn build(config: AdapterConfig) -> Result<Box<dyn Adapter>, ResolveError> {
    #[cfg(feature = "hyperliquid")]
    use crate::venue::Construct;
    match config {
        #[cfg(feature = "hyperliquid")]
        AdapterConfig::Hyperliquid(c) => {
            Ok(Box::new(hyperliquid::Hyperliquid::new(c, None)?) as Box<dyn Adapter>)
        }
        #[cfg(feature = "rh-chain")]
        AdapterConfig::RhChain(c) => Ok(Box::new(rh_chain::RhChain::new(c)?) as Box<dyn Adapter>),
        #[cfg(feature = "rh-crypto")]
        AdapterConfig::RhCrypto(c) => {
            Ok(Box::new(rh_crypto::RhCrypto::new(c)?) as Box<dyn Adapter>)
        }
        #[cfg(feature = "derive-xyz")]
        AdapterConfig::DeriveXyz(c) => {
            use crate::venue::Construct;
            Ok(Box::new(derive_xyz::DeriveXyz::new(c, None)?) as Box<dyn Adapter>)
        }
    }
}

/// Where a venue's reference data is asked again while capture runs.
///
/// Beside [`History`] and for its reason: a thing that makes requests is
/// transport, and this is the last place permitted to name the venue it asks.
/// A venue with no reference data to refresh has none: [`for_config`] answers
/// `None` for it.
///
/// **A closure rather than an enum of venues.** An enum with one variant per
/// venue is empty in a build that compiles none of them in, and code that
/// holds a value of an empty type is unreachable — which the compiler says, as
/// warnings, in the build most people take.
///
/// [`for_config`]: ReferenceSource::for_config
#[cfg(feature = "capture")]
#[derive(Clone)]
pub struct ReferenceSource {
    ask: std::sync::Arc<ReferenceAsk>,
}

/// One refresh: the venue's symbols and the caller's clock in, an answer for
/// each symbol out.
#[cfg(feature = "capture")]
type ReferenceAsk = dyn Fn(Vec<String>, ReferenceClock) -> ReferenceAnswers + Send + Sync;

/// The answers of one refresh, still being fetched.
#[cfg(feature = "capture")]
type ReferenceAnswers =
    std::pin::Pin<Box<dyn std::future::Future<Output = Vec<crate::capture::FetchResult>> + Send>>;

/// The caller's clock, read as each reference answer arrives.
#[cfg(feature = "capture")]
pub type ReferenceClock = std::sync::Arc<dyn Fn() -> i64 + Send + Sync>;

#[cfg(feature = "capture")]
impl std::fmt::Debug for ReferenceSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ReferenceSource")
    }
}

#[cfg(feature = "capture")]
impl ReferenceSource {
    /// The source for a configuration, or `None` where the venue has no
    /// reference data it must be asked for again.
    #[allow(unreachable_patterns)]
    pub fn for_config(config: &AdapterConfig) -> Result<Option<ReferenceSource>, ResolveError> {
        match config {
            // One `meta` request per captured dex, each the reference data of
            // every captured coin on it, then one `spotMetaAndAssetCtxs`
            // for the spot listing (`summary-algo-windows-usd-trades`).
            // Three or four at most: no pacing needed within the venue's
            // weight budget.
            #[cfg(feature = "hyperliquid")]
            AdapterConfig::Hyperliquid(c) => {
                use crate::venue::Construct;
                let client = hyperliquid::Hyperliquid::new(c.clone(), None)?.client();
                Ok(Some(ReferenceSource {
                    ask: std::sync::Arc::new(move |dexes, now| {
                        let client = client.clone();
                        Box::pin(async move {
                            let mut answers = Vec::with_capacity(dexes.len());
                            for dex in &dexes {
                                answers.push(client.meta(dex, now()).await.map_err(|e| {
                                    crate::capture::FetchFailure::from(e.to_string())
                                }));
                            }
                            answers.push(
                                client
                                    .spot_meta_and_ctxs(now())
                                    .await
                                    .map_err(|e| crate::capture::FetchFailure::from(e.to_string())),
                            );
                            answers
                        })
                    }),
                }))
            }
            // One request per declared option, paced by the venue's stated
            // budget.
            #[cfg(feature = "derive-xyz")]
            AdapterConfig::DeriveXyz(c) => {
                use crate::venue::Construct;
                let adapter = derive_xyz::DeriveXyz::new(c.clone(), None)?;
                let client = adapter.client();
                let pace = std::time::Duration::from_millis(
                    adapter.declaration().budget.interval_ms(1, 1.0),
                );
                Ok(Some(ReferenceSource {
                    ask: std::sync::Arc::new(move |symbols, now| {
                        let client = client.clone();
                        Box::pin(async move {
                            let mut answers = Vec::with_capacity(symbols.len());
                            for (asked, symbol) in symbols.iter().enumerate() {
                                if asked > 0 {
                                    tokio::time::sleep(pace).await;
                                }
                                answers.push(client.instrument(symbol, now()).await.map_err(|e| {
                                    crate::capture::FetchFailure::from(e.to_string())
                                }));
                            }
                            answers
                        })
                    }),
                }))
            }
            _ => Ok(None),
        }
    }

    /// Ask about each symbol, in turn, and hand back each answer or the reason
    /// there was none. See [`ListingSource`] for the venue's whole listing.
    ///
    /// `now` is read as each answer arrives, because a payload's receipt time
    /// is a fact about when its bytes did. It is the caller's clock: nothing
    /// here reads one.
    pub async fn fetch(
        &self,
        symbols: Vec<String>,
        now: ReferenceClock,
    ) -> Vec<crate::capture::FetchResult> {
        (self.ask)(symbols, now).await
    }
}

/// The historical endpoint for a venue.
///
/// **Behind the `capture` feature**: it makes requests, and a thing that makes
/// requests is transport whatever else it is near.
///
/// Here rather than on the [`Adapter`] trait for the reason that trait states
/// about itself: its methods are facts about a venue, and a fact that needs a
/// runtime to state cannot be asserted in a test. This one needs a network.
///
/// It is also the second and last place permitted to name a venue, which is
/// what keeps [`crate::capture::Capture::walk`] — and the binary — free of one.
#[cfg(feature = "capture")]
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum History {
    /// Hyperliquid's info endpoint.
    #[cfg(feature = "hyperliquid")]
    Hyperliquid(hyperliquid::client::Client),
}

#[cfg(feature = "capture")]
impl History {
    /// The fetcher a configuration names.
    pub fn for_config(config: &AdapterConfig) -> Result<History, ResolveError> {
        use crate::venue::Construct;
        match config {
            #[cfg(feature = "hyperliquid")]
            AdapterConfig::Hyperliquid(c) => {
                let adapter = hyperliquid::Hyperliquid::new(c.clone(), None)?;
                Ok(History::Hyperliquid(adapter.client()))
            }
            // A chain has no *historical walk* separate from its capture: the
            // cursor loop IS the backfill, because asking for old blocks and
            // asking for new ones is the same call at a different position.
            #[cfg(feature = "rh-chain")]
            AdapterConfig::RhChain(_) => Err(ResolveError::Unknown {
                name: "rh-chain has no separate history walk; its cursor loop backfills".into(),
                known: known().join(", "),
            }),
            // The venue serves the current state and nothing before it.
            #[cfg(feature = "rh-crypto")]
            AdapterConfig::RhCrypto(_) => Err(ResolveError::Unknown {
                name: "rh-crypto serves no history; it is polled for the current state".into(),
                known: known().join(", "),
            }),
            // The venue serves trade and settlement history, and this capture
            // walks none of it: its declaration lists no historical series, so
            // the boot never asks for this.
            #[cfg(feature = "derive-xyz")]
            AdapterConfig::DeriveXyz(_) => Err(ResolveError::Unknown {
                name: "derive-xyz has no history this capture walks".into(),
                known: known().join(", "),
            }),
            // **`AdapterConfig` is EMPTY with no venue feature on**, and a
            // match over a reference to an empty enum is not exhaustive on its
            // own — Rust will not infer unreachability through the reference.
            // This arm cannot run, because no value of the type can be built.
            #[cfg(not(any(
                feature = "hyperliquid",
                feature = "rh-chain",
                feature = "rh-crypto",
                feature = "derive-xyz"
            )))]
            _ => Err(ResolveError::Unknown {
                name: "this build compiles in no venue".into(),
                known: String::new(),
            }),
        }
    }

    /// Saved `candleSnapshot` bytes as the payload the walk's own fetch would
    /// have produced, taken at `recv_micros`: for an import of a rescue.
    ///
    /// Through the seam, because building a payload names a venue, and one
    /// constructor per venue so an import and a fetch cannot disagree.
    pub fn candle_page(&self, symbol: &str, bytes: Vec<u8>, recv_micros: i64) -> Payload {
        match self {
            #[cfg(feature = "hyperliquid")]
            History::Hyperliquid(_) => hyperliquid::client::candle_page(symbol, bytes, recv_micros),
            #[cfg(not(feature = "hyperliquid"))]
            _ => {
                let _ = (symbol, bytes, recv_micros);
                unreachable!("History has no variants without a venue feature")
            }
        }
    }

    /// One historical request, returning the bytes **and the moment they
    /// arrived** — the payload the one path then archives verbatim.
    ///
    /// The error says only what the walk acts on: whether the venue refused to
    /// pace, and how long it asked for. Anything else is logged, and the
    /// outcome reports what was reached.
    pub async fn fetch(
        &self,
        request: Fetch,
        now_micros: i64,
    ) -> Result<Payload, crate::capture::FetchFailure> {
        // See `for_config`: with no venue feature on, `History` has no
        // variants and a match through `&History` still needs an arm.
        #[cfg(not(feature = "hyperliquid"))]
        {
            let _ = (request, now_micros);
            return Err("this build compiles in no venue with a history walk".into());
        }
        #[cfg(feature = "hyperliquid")]
        match self {
            #[cfg(feature = "hyperliquid")]
            History::Hyperliquid(client) => match request.series {
                Series::Candles => {
                    let interval = request.interval_label.ok_or_else(|| {
                        crate::capture::FetchFailure::from(format!(
                            "the venue serves no bar of {} micros",
                            request.interval_micros
                        ))
                    })?;
                    client
                        .candles(
                            &request.symbol,
                            &interval,
                            request.from_micros,
                            request.to_micros,
                            now_micros,
                        )
                        .await
                        .map_err(|e| e.into_failure())
                }
                Series::Funding => client
                    .funding(
                        &request.symbol,
                        request.from_micros,
                        request.to_micros,
                        now_micros,
                    )
                    .await
                    .map_err(|e| e.into_failure()),
                // The walk never asks for one the declaration does not list as
                // historical, so reaching this is a defect rather than a venue
                // refusal — and it says so instead of returning empty bytes
                // that would read as "no rows in that range".
                other => Err(format!(
                    "{} is not served historically; the walk should not have asked",
                    other.as_str()
                )
                .into()),
            },
        }
    }
}

#[cfg(all(test, feature = "rh-chain"))]
mod tests {
    use super::*;
    use crate::config::{ConfigError, Secret, SecretSource, VenueConfig};

    /// A secret source that answers one name and refuses the rest.
    struct OneSecret(&'static str, &'static str);

    impl SecretSource for OneSecret {
        fn secret(&self, name: &str) -> Result<Secret, ConfigError> {
            if name == self.0 {
                Ok(Secret::new(self.1))
            } else {
                Err(ConfigError::SecretAbsent {
                    name: name.to_string(),
                })
            }
        }
    }

    fn chain_venue(rpc_url_var: Option<&str>) -> VenueConfig {
        VenueConfig {
            market: "mainnet".into(),
            series: vec![galata_wire::Series::Transfers],
            candle: Some("1m".into()),
            walk_candles: Vec::new(),
            walk_funding_days: None,
            instruments: vec![crate::config::InstrumentDecl {
                ticker: "NVDA".into(),
                dex: None,
                contract: Some("0xd0601ce157db5bdc3162bbac2a2c8af5320d9eec".into()),
                decimals: Some(18),
            }],
            rpc_url_var: rpc_url_var.map(str::to_string),
            poll_secs: None,
            api_key_var: None,
            private_key_var: None,
        }
    }

    #[test]
    fn no_variable_means_the_public_node() {
        let AdapterConfig::RhChain(config) = AdapterConfig::from_declared(
            rh_chain::VENUE,
            &chain_venue(None),
            &OneSecret("UNUSED", "x"),
        )
        .unwrap() else {
            panic!("a chain");
        };
        // A reader with no provider account runs exactly as before.
        assert_eq!(config.rpc_url.to_string(), rh_chain::PUBLIC_RPC);
        assert!(!config.rpc_url.is_held());
    }

    #[test]
    fn a_named_variable_is_held_and_never_printed() {
        let keyed = "https://arb-mainnet.g.alchemy.com/v2/SUPERSECRETKEY";
        let AdapterConfig::RhChain(config) = AdapterConfig::from_declared(
            rh_chain::VENUE,
            &chain_venue(Some("GALATA_RHCHAIN_RPC_URL")),
            &OneSecret("GALATA_RHCHAIN_RPC_URL", keyed),
        )
        .unwrap() else {
            panic!("a chain");
        };
        assert!(config.rpc_url.is_held());
        assert_eq!(config.rpc_url.expose(), keyed);
        assert!(!format!("{:?}", config.rpc_url).contains("SUPERSECRETKEY"));
    }

    #[test]
    fn a_named_variable_that_is_unset_refuses_by_name_and_does_not_fall_back() {
        // **Not the public node.** A silent fallback is how a process runs for
        // a week against a provider nobody chose.
        let error = AdapterConfig::from_declared(
            rh_chain::VENUE,
            &chain_venue(Some("GALATA_RHCHAIN_RPC_URL")),
            &OneSecret("SOMETHING_ELSE", "x"),
        )
        .unwrap_err();
        let said = error.to_string();
        assert!(said.contains("GALATA_RHCHAIN_RPC_URL"), "{said}");
    }

    #[test]
    fn replay_withholds_a_named_provider_without_reading_it() {
        // No secret source is passed because none CAN be: `for_replay` takes
        // none, so the variable's being unset cannot matter.
        let AdapterConfig::RhChain(config) = AdapterConfig::for_replay(
            rh_chain::VENUE,
            &chain_venue(Some("GALATA_RHCHAIN_RPC_URL")),
        )
        .unwrap() else {
            panic!("a chain");
        };
        assert!(config.rpc_url.is_withheld());
        assert!(
            config
                .rpc_url
                .to_string()
                .contains("GALATA_RHCHAIN_RPC_URL")
        );
        // And the adapter builds from it, which is all a replay needs.
        build(AdapterConfig::RhChain(config)).unwrap();
    }

    #[test]
    fn replay_still_refuses_an_instrument_with_no_contract() {
        let mut venue = chain_venue(Some("GALATA_RHCHAIN_RPC_URL"));
        venue.instruments[0].contract = None;
        let said = AdapterConfig::for_replay(rh_chain::VENUE, &venue)
            .unwrap_err()
            .to_string();
        assert!(said.contains("contract"), "{said}");
    }

    /// Two named secrets, for a venue that signs.
    #[cfg(feature = "rh-crypto")]
    struct Keys;

    #[cfg(feature = "rh-crypto")]
    impl SecretSource for Keys {
        fn secret(&self, name: &str) -> Result<Secret, ConfigError> {
            match name {
                "GALATA_RHCRYPTO_API_KEY" => Ok(Secret::new("API-KEY")),
                // A valid base64 32-byte seed.
                "GALATA_RHCRYPTO_PRIVATE_KEY" => {
                    Ok(Secret::new("BwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwc="))
                }
                other => Err(ConfigError::SecretAbsent {
                    name: other.to_string(),
                }),
            }
        }
    }

    #[cfg(feature = "rh-crypto")]
    fn crypto_venue(poll_secs: Option<u32>) -> VenueConfig {
        VenueConfig {
            market: "mainnet".into(),
            series: vec![galata_wire::Series::Quotes],
            candle: Some("1m".into()),
            walk_candles: Vec::new(),
            walk_funding_days: None,
            instruments: vec![crate::config::InstrumentDecl {
                ticker: "BTC".into(),
                dex: None,
                contract: None,
                decimals: None,
            }],
            rpc_url_var: None,
            poll_secs,
            api_key_var: Some("GALATA_RHCRYPTO_API_KEY".into()),
            private_key_var: Some("GALATA_RHCRYPTO_PRIVATE_KEY".into()),
        }
    }

    #[test]
    #[cfg(feature = "rh-crypto")]
    fn rh_crypto_is_declared_with_its_interval() {
        assert!(known().contains(&rh_crypto::VENUE));
        assert!(supplies(rh_crypto::VENUE, galata_wire::Series::Quotes));
        let AdapterConfig::RhCrypto(config) =
            AdapterConfig::from_declared(rh_crypto::VENUE, &crypto_venue(Some(5)), &Keys).unwrap()
        else {
            panic!("rh-crypto");
        };
        assert_eq!(config.poll_secs, 5);
        assert!(config.credential.is_some(), "capture signs");
        let adapter = build(AdapterConfig::RhCrypto(config)).unwrap();
        let crate::venue::Transport::Poll {
            interval_micros,
            signer,
            ..
        } = adapter.transport()
        else {
            panic!("a poll");
        };
        assert_eq!(interval_micros, 5_000_000);
        assert!(signer.is_some());
    }

    #[test]
    #[cfg(feature = "rh-crypto")]
    fn no_interval_is_refused_and_none_invented() {
        for poll_secs in [None, Some(0)] {
            let said =
                AdapterConfig::from_declared(rh_crypto::VENUE, &crypto_venue(poll_secs), &Keys)
                    .unwrap_err()
                    .to_string();
            assert!(said.contains("poll_secs"), "{said}");
        }
    }

    #[test]
    #[cfg(feature = "rh-crypto")]
    fn replay_builds_rh_crypto_with_no_credential() {
        // No secret source exists here to ask, and none is needed.
        let AdapterConfig::RhCrypto(config) =
            AdapterConfig::for_replay(rh_crypto::VENUE, &crypto_venue(Some(5))).unwrap()
        else {
            panic!("rh-crypto");
        };
        assert!(config.credential.is_none());
        build(AdapterConfig::RhCrypto(config)).unwrap();
    }
}

#[cfg(all(test, feature = "hyperliquid"))]
mod candle_tests {
    use super::*;
    use crate::config::{ConfigError, Secret, SecretSource, VenueConfig};

    struct NoSecrets;

    impl SecretSource for NoSecrets {
        fn secret(&self, name: &str) -> Result<Secret, ConfigError> {
            Err(ConfigError::SecretAbsent {
                name: name.to_string(),
            })
        }
    }

    fn venue(candle: Option<&str>) -> VenueConfig {
        VenueConfig {
            market: "mainnet".into(),
            series: vec![galata_wire::Series::Quotes],
            candle: candle.map(str::to_string),
            walk_candles: Vec::new(),
            walk_funding_days: None,
            instruments: vec![crate::config::InstrumentDecl {
                ticker: "BTC".into(),
                dex: None,
                contract: None,
                decimals: None,
            }],
            rpc_url_var: None,
            poll_secs: None,
            api_key_var: None,
            private_key_var: None,
        }
    }

    #[cfg(feature = "hyperliquid")]
    #[test]
    fn a_hyperliquid_replay_knows_the_perps_its_candles_name() {
        // BTC pinned; the xyz markets followed from the watchlist, and named
        // by the record's candles. A spot pair and a malformed name are not
        // perps; BTC is not declared twice.
        let seen: std::collections::BTreeSet<String> =
            ["BTC", "xyz:BRENTOIL", "xyz:CL", "@107", "PURR/USDC", "xyz:"]
                .iter()
                .map(|s| s.to_string())
                .collect();
        let config = AdapterConfig::for_replay(hyperliquid::VENUE, &venue(Some("1m")))
            .unwrap()
            .with_replayed(&seen);
        let AdapterConfig::Hyperliquid(config) = config else {
            panic!("still Hyperliquid's");
        };
        let symbols: Vec<String> = config
            .instruments
            .iter()
            .map(|i| i.venue_symbol())
            .collect();
        assert_eq!(symbols, ["BTC", "xyz:BRENTOIL", "xyz:CL"]);
        assert_eq!(
            replay_seen_kind(hyperliquid::VENUE),
            Some(galata_wire::Kind::Candles)
        );
    }

    #[test]
    fn a_venue_that_pushes_bars_refuses_a_block_with_no_width() {
        // Optional in the configuration, because a venue of options has none.
        // This one subscribes to a width, and a default would be one nobody
        // chose.
        let refusal = AdapterConfig::from_declared(hyperliquid::VENUE, &venue(None), &NoSecrets)
            .unwrap_err()
            .to_string();
        assert!(refusal.contains("candle"), "{refusal}");
        assert!(refusal.contains(hyperliquid::VENUE), "{refusal}");
        assert!(
            AdapterConfig::from_declared(hyperliquid::VENUE, &venue(Some("1m")), &NoSecrets)
                .is_ok()
        );
    }

    #[test]
    fn this_venue_states_its_own_subscription_limit_and_no_name_form() {
        // 1000 per IP, halved for a handover's second connection.
        assert_eq!(subscription_limit(hyperliquid::VENUE), Some(500));
        assert_eq!(instrument_problem(hyperliquid::VENUE, "anything"), None);
    }
}

#[cfg(all(test, feature = "derive-xyz"))]
mod derive_xyz_tests {
    use super::*;
    use crate::config::{ConfigError, Secret, SecretSource, VenueConfig};

    struct NoSecrets;

    impl SecretSource for NoSecrets {
        fn secret(&self, name: &str) -> Result<Secret, ConfigError> {
            Err(ConfigError::SecretAbsent {
                name: name.to_string(),
            })
        }
    }

    fn venue(names: &[&str]) -> VenueConfig {
        VenueConfig {
            market: "mainnet".into(),
            series: vec![galata_wire::Series::Quotes],
            // A venue that pushes no bars states no width.
            candle: None,
            walk_candles: Vec::new(),
            walk_funding_days: None,
            instruments: names
                .iter()
                .map(|name| crate::config::InstrumentDecl {
                    ticker: name.to_string(),
                    dex: None,
                    contract: None,
                    decimals: None,
                })
                .collect(),
            rpc_url_var: None,
            poll_secs: None,
            api_key_var: None,
            private_key_var: None,
        }
    }

    #[test]
    fn the_venue_is_known_supplies_quotes_and_refuses_trades() {
        assert!(known().contains(&derive_xyz::VENUE));
        assert!(supplies(derive_xyz::VENUE, galata_wire::Series::Quotes));
        // The venue has a trades channel and this capture does not take it, so
        // a configuration naming it is refused at load, naming the series.
        for series in [
            galata_wire::Series::Trades,
            galata_wire::Series::Candles,
            galata_wire::Series::Funding,
            galata_wire::Series::Book,
        ] {
            assert!(!supplies(derive_xyz::VENUE, series), "{series}");
        }
    }

    #[test]
    fn no_cap_of_galatas_own_and_the_form_of_a_name_is_the_venues() {
        assert_eq!(subscription_limit(derive_xyz::VENUE), None);
        assert_eq!(
            instrument_problem(derive_xyz::VENUE, "BTC-20261225-60000-P"),
            None
        );
        // A perpetual's name is one the set may hold (`add-derive-algo-execution`).
        assert_eq!(instrument_problem(derive_xyz::VENUE, "BTC-PERP"), None);
        let problem = instrument_problem(derive_xyz::VENUE, "BTC").unwrap();
        assert!(problem.contains("BTC"), "{problem}");
        assert!(
            problem.contains("<CCY>-<YYYYMMDD>-<STRIKE>-<C|P>") && problem.contains("<CCY>-PERP"),
            "{problem}"
        );
    }

    #[test]
    fn a_declared_set_resolves_with_no_secret_and_no_bar_width() {
        let config = AdapterConfig::from_declared(
            derive_xyz::VENUE,
            &venue(&["BTC-20261225-60000-P", "ETH-20261225-2000-C"]),
            &NoSecrets,
        )
        .unwrap();
        let adapter = build(config).unwrap();
        assert_eq!(adapter.venue().as_str(), "derive-xyz");
        assert!(adapter.transport().is_stream());
        // Two options on two underlyings: two indexes and two perpetuals
        // beside them.
        assert_eq!(adapter.implied_subscriptions().len(), 4);
        assert!(adapter.declaration().historical.is_empty());
        assert_eq!(adapter.live_interval_micros(), None);
    }

    #[test]
    fn a_testnet_block_resolves_and_an_unknown_market_is_refused() {
        let mut block = venue(&["BTC-20261225-60000-P"]);
        block.market = "testnet".into();
        assert!(AdapterConfig::from_declared(derive_xyz::VENUE, &block, &NoSecrets).is_ok());
        block.market = "staging".into();
        let refusal = AdapterConfig::from_declared(derive_xyz::VENUE, &block, &NoSecrets)
            .unwrap_err()
            .to_string();
        assert!(refusal.contains("staging"), "{refusal}");
    }
}

/// **The record's kind that names what a venue's capture followed**, for a
/// replay ([`AdapterConfig::with_replayed`]): Derive's reference answers are
/// one per option; Hyperliquid's are one per dex, listing every coin, so its
/// one-minute candles, which every captured perp is subscribed to, name them
/// instead. `None` for a venue whose replay needs none.
pub fn replay_seen_kind(name: &str) -> Option<galata_wire::Kind> {
    match name {
        #[cfg(feature = "derive-xyz")]
        derive_xyz::VENUE => Some(galata_wire::Kind::Instruments),
        #[cfg(feature = "hyperliquid")]
        hyperliquid::VENUE => Some(galata_wire::Kind::Candles),
        _ => None,
    }
}

/// Whether a venue's capture follows the shared watchlist
/// (`venue-instrument-set`): the venues whose instruments can be added while
/// capture runs. A chain or a poll venue's set stays its declaration.
pub fn follows_watchlist(config: &AdapterConfig) -> bool {
    match config {
        #[cfg(feature = "hyperliquid")]
        AdapterConfig::Hyperliquid(_) => true,
        #[cfg(feature = "derive-xyz")]
        AdapterConfig::DeriveXyz(_) => true,
        #[allow(unreachable_patterns)]
        _ => false,
    }
}

/// **How a venue's whole listing is read** (`venue-listings`), where it is not
/// already in its reference answers: Derive's options, by underlying.
///
/// `None` from [`ListingSource::for_config`] for a venue whose reference
/// answers are its listing (Hyperliquid's `meta`), and for one with none.
#[cfg(feature = "capture")]
#[derive(Clone)]
pub struct ListingSource {
    every_micros: i64,
    ask: std::sync::Arc<ListingAsk>,
}

#[cfg(feature = "capture")]
type ListingAsk = dyn Fn(
        ReferenceClock,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Vec<Vec<crate::capture::FetchResult>>> + Send>,
    > + Send
    + Sync;

#[cfg(feature = "capture")]
impl std::fmt::Debug for ListingSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ListingSource")
    }
}

#[cfg(feature = "capture")]
impl ListingSource {
    /// The source for a configuration, or `None` where the venue needs none.
    #[allow(unreachable_patterns)]
    pub fn for_config(config: &AdapterConfig) -> Result<Option<ListingSource>, ResolveError> {
        match config {
            // The currencies, then every page of each one's live options, one
            // request at a time at the venue's stated pace: about nineteen
            // requests each half hour (2026-11-29).
            #[cfg(feature = "derive-xyz")]
            AdapterConfig::DeriveXyz(c) => {
                use crate::venue::{Adapter, Construct};
                let adapter = derive_xyz::DeriveXyz::new(c.clone(), None)?;
                let client = adapter.client();
                let pace = std::time::Duration::from_millis(
                    adapter.declaration().budget.interval_ms(1, 1.0),
                );
                Ok(Some(ListingSource {
                    every_micros: derive_xyz::LISTING_INTERVAL_MICROS,
                    ask: std::sync::Arc::new(move |now| {
                        let client = client.clone();
                        Box::pin(async move { derive_listing(&client, pace, now).await })
                    }),
                }))
            }
            _ => Ok(None),
        }
    }

    /// How often the listing is read again.
    pub fn every_micros(&self) -> i64 {
        self.every_micros
    }

    /// Read the whole listing: each part's pages, grouped by part.
    pub async fn fetch(&self, now: ReferenceClock) -> Vec<Vec<crate::capture::FetchResult>> {
        (self.ask)(now).await
    }
}

/// Derive's whole listing: the currencies as a group of their own, then each
/// currency with options as a group of its pages. A currency whose first page
/// fails is a group of that failure alone; one whose later page fails ends
/// with it, so the part publishes nothing.
#[cfg(all(feature = "capture", feature = "derive-xyz"))]
async fn derive_listing(
    client: &derive_xyz::client::Client,
    pace: std::time::Duration,
    now: ReferenceClock,
) -> Vec<Vec<crate::capture::FetchResult>> {
    let failure =
        |e: derive_xyz::client::FetchError| crate::capture::FetchFailure::from(e.to_string());
    let currencies = match client.currencies(now()).await {
        Ok(page) => page,
        Err(e) => return vec![vec![Err(failure(e))]],
    };
    let with_options =
        serde_json::from_slice::<derive_xyz::wire::CurrenciesAnswer>(&currencies.payload)
            .map(|answer| answer.with_options())
            .unwrap_or_default();
    let mut groups = vec![vec![Ok(currencies)]];
    for currency in with_options {
        let mut pages = Vec::new();
        let mut page = 1;
        loop {
            tokio::time::sleep(pace).await;
            match client.option_page(&currency, page, now()).await {
                Ok(answer) => {
                    let of =
                        serde_json::from_slice::<derive_xyz::wire::ListingAnswer>(&answer.payload)
                            .ok()
                            .and_then(|a| a.result)
                            .map_or(1, |r| r.pagination.num_pages);
                    pages.push(Ok(answer));
                    if page >= of {
                        break;
                    }
                    page += 1;
                }
                Err(e) => {
                    pages.push(Err(failure(e)));
                    break;
                }
            }
        }
        groups.push(pages);
    }
    // **Then the perpetuals**, every underlying's at once, as the part `main`
    // (`add-derive-algo-execution`): what lets the watchlist follow a
    // perpetual as it follows an option.
    let mut pages = Vec::new();
    let mut page = 1;
    loop {
        tokio::time::sleep(pace).await;
        match client.perp_page(page, now()).await {
            Ok(answer) => {
                let of = serde_json::from_slice::<derive_xyz::wire::ListingAnswer>(&answer.payload)
                    .ok()
                    .and_then(|a| a.result)
                    .map_or(1, |r| r.pagination.num_pages);
                pages.push(Ok(answer));
                if page >= of {
                    break;
                }
                page += 1;
            }
            Err(e) => {
                pages.push(Err(failure(e)));
                break;
            }
        }
    }
    groups.push(pages);
    groups
}
