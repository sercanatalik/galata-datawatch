//! Hyperliquid.
//!
//! Market data is public: no secret is loaded to construct this adapter, and a
//! credential is refused rather than ignored.
//!
//! The load-bearing measured fact is the **session lifetime**. With pings every
//! twenty seconds and pongs confirmed, sessions still closed at around ten and a
//! half minutes. A reconnect is therefore not a defect to eliminate; it is a
//! condition to handle, and the way to handle it is to go first — open and
//! subscribe the replacement, *then* close the current one, on a timer set
//! inside the observed lifetime. That is why a rotation publishes no gap: none
//! occurred.
//!
//! **HIP-3.** A builder-deployed perp is spelled `<dex>:<coin>` in every API
//! call. A [`Ticker`](galata_wire::Ticker) may not hold a `:`, so the ticker is
//! the bare coin and the prefix is composed at the seam.

/// **Behind the `capture` feature**: it makes HTTP requests. It sits beside
/// `normalise` because they are about the same venue, and it links separately
/// because a thing that makes requests is transport whatever it is near.
/// The ledger's requests, over `client`. Transport.
#[cfg(all(feature = "capture", feature = "ledger"))]
pub mod accounts;
#[cfg(feature = "capture")]
pub mod client;
/// An account's history: fills, funding payments, ledger updates. Pure.
#[cfg(feature = "ledger")]
pub mod events;
/// Account answers, for the ledger. Pure, like `normalise`.
#[cfg(feature = "ledger")]
pub mod ledger;
pub mod normalise;
pub mod wire;

use std::collections::BTreeMap;

use galata_wire::{Origin, Series, Venue};

use crate::normalise::{Normalise, NormaliseError};
use crate::record::{Payload, PayloadAddress};
use crate::venue::{
    Adapter, Budget, ConnectionPolicy, Construct, ConstructError, Credential, Declaration,
    Endpoint, Keepalive, Paging, RequestCost, Subscription, Symbols,
};

/// The venue's name, as it appears in a partition and on a subject.
pub const VENUE: &str = "hyperliquid";

/// The connection lifetime observed at the venue: 10.4 min without a keepalive
/// and 10.73 min with one. **The tighter figure is used**, and the venue
/// documents neither.
pub const OBSERVED_LIFETIME_SECS: u64 = 10 * 60 + 24;

/// When the handover begins, inside that lifetime.
pub const ROTATE_AFTER_SECS: u64 = 8 * 60;

/// Three messages a minute against a limit of two thousand.
///
/// The keepalive is kept because it removes idle timeout as a variable. It is
/// **not** claimed to fix the session close — sessions closed at the same
/// lifetime with it as without.
pub const PING_INTERVAL_SECS: u64 = 20;

/// How soon the venue answers a ping: with a `{"channel":"pong"}` frame.
///
/// **Ten times what was seen.** Measured on 2026-11-25 over nine instruments
/// (`design/measured.md`): pongs every 20.05 s at the median, and no healthy
/// socket silent between any two frames for longer than 1.51 s. A ping
/// unanswered for this long is a dead connection. Set too short, a slow answer
/// costs a reconnect and a gap over time that may have been covered, which is
/// the safe direction; a true death goes unnoticed for at most
/// `PING_INTERVAL_SECS + PONG_WITHIN_SECS`.
pub const PONG_WITHIN_SECS: u64 = 10;

// Relationships between the constants, checked at COMPILE time. A test
// comparing them asserts nothing at runtime and would pass whatever the values
// became.
const _: () = assert!(
    ROTATE_AFTER_SECS < OBSERVED_LIFETIME_SECS,
    "rotation is later than the venue closes; the handover would not be free"
);
const _: () = assert!(
    OBSERVED_LIFETIME_SECS - ROTATE_AFTER_SECS >= 60,
    "less than a minute of margin inside the venue's observed lifetime"
);
const _: () = assert!(
    PONG_WITHIN_SECS < PING_INTERVAL_SECS,
    "a pong may arrive after the next ping is due, so one answer cannot be told from the next"
);
const _: () = assert!(
    PING_INTERVAL_SECS + PONG_WITHIN_SECS < ROTATE_AFTER_SECS,
    "a dead connection would not be found before the handover it should not be part of"
);
const _: () = assert!(
    ROTATE_AFTER_SECS + PONG_WITHIN_SECS < OBSERVED_LIFETIME_SECS,
    "a handover waiting for the old connection's answer would outlive the venue's lifetime"
);

/// The venue's own limit on websocket subscriptions per IP address, as its
/// documentation states it (read 2026-11-29).
pub const SUBSCRIPTION_LIMIT: usize = 1_000;

/// **How often the venue's universe is read again for reference data**: at
/// capture's start, then this often, as Derive's is
/// (`normalise-instrument-reference`, design D4). One request per captured dex.
pub const REFERENCE_INTERVAL_MICROS: i64 = 5 * 60 * 1_000_000;

/// A dex's `meta` answer, as a payload: recorded under `instruments`, on the
/// venue's own request name, naming no one symbol because it answers for every
/// coin on the dex.
pub fn meta_page(bytes: Vec<u8>, recv_micros: i64) -> Payload {
    Payload {
        seq: 0,
        recv_micros,
        address: PayloadAddress::Venue(VENUE.into()),
        channel: wire::META.to_string(),
        kind: galata_wire::Kind::Instruments.as_str().to_string(),
        symbol: None,
        origin: Origin::Fetched,
        payload: bytes,
    }
}

/// A `spotMetaAndAssetCtxs` answer, as a payload: recorded beside the dexes'
/// `meta`, naming no one symbol.
pub fn spot_page(bytes: Vec<u8>, recv_micros: i64) -> Payload {
    Payload {
        channel: wire::SPOT_META_AND_CTXS.to_string(),
        ..meta_page(bytes, recv_micros)
    }
}

/// The coins a `meta` answer lists, for the universe check.
pub fn listed(bytes: &[u8]) -> Result<Vec<String>, NormaliseError> {
    let meta: wire::Meta =
        serde_json::from_slice(bytes).map_err(|e| NormaliseError::Json(e.to_string()))?;
    Ok(meta.universe.into_iter().map(|a| a.name).collect())
}

/// The venue's label as a bar width. The inverse of
/// [`Hyperliquid::interval_label`], kept beside it so the two cannot drift.
fn interval_micros_of(label: &str) -> Option<i64> {
    Some(match label {
        "1m" => 60_000_000,
        "3m" => 180_000_000,
        "5m" => 300_000_000,
        "15m" => 900_000_000,
        "30m" => 1_800_000_000,
        "1h" => 3_600_000_000,
        "2h" => 7_200_000_000,
        "4h" => 14_400_000_000,
        "8h" => 28_800_000_000,
        "12h" => 43_200_000_000,
        "1d" => 86_400_000_000,
        _ => return None,
    })
}

/// Which Hyperliquid.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Market {
    /// The live one.
    Mainnet,
    /// The test one.
    Testnet,
}

impl Market {
    /// Parse a market name, refusing an unknown one by listing the known.
    pub fn parse(name: &str) -> Result<Market, ConstructError> {
        match name {
            "mainnet" => Ok(Market::Mainnet),
            "testnet" => Ok(Market::Testnet),
            other => Err(ConstructError::Rejected {
                venue: VENUE.into(),
                detail: format!("{other:?} is not a Hyperliquid market. Known: mainnet, testnet"),
            }),
        }
    }

    /// The websocket endpoint. A **code identity**, never configurable.
    pub(crate) fn ws_url(&self) -> &'static str {
        match self {
            Market::Mainnet => "wss://api.hyperliquid.xyz/ws",
            Market::Testnet => "wss://api.hyperliquid-testnet.xyz/ws",
        }
    }

    /// The REST root. Same rule.
    pub(crate) fn rest_url(&self) -> &'static str {
        match self {
            Market::Mainnet => "https://api.hyperliquid.xyz",
            Market::Testnet => "https://api.hyperliquid-testnet.xyz",
        }
    }
}

/// One instrument to capture.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Instrument {
    /// The ticker, which is the venue's bare coin. May not hold a `:`.
    pub ticker: String,
    /// The builder-deployed dex this instrument lives on, where it is not on
    /// the main one. `Some("xyz")` makes the venue symbol `xyz:<ticker>`.
    pub dex: Option<String>,
}

impl Instrument {
    /// An instrument on the main perp dex.
    pub fn main(ticker: &str) -> Instrument {
        Instrument {
            ticker: ticker.to_string(),
            dex: None,
        }
    }

    /// An instrument on a builder-deployed dex.
    pub fn on_dex(ticker: &str, dex: &str) -> Instrument {
        Instrument {
            ticker: ticker.to_string(),
            dex: Some(dex.to_string()),
        }
    }

    /// The venue's own spelling: `<dex>:<coin>`, or the bare coin.
    pub fn venue_symbol(&self) -> String {
        match &self.dex {
            Some(dex) => format!("{dex}:{}", self.ticker),
            None => self.ticker.clone(),
        }
    }
}

/// How the adapter is configured. Nothing here could hold a secret.
#[derive(Debug, Clone)]
pub struct Config {
    /// Which network.
    pub market: Market,
    /// What to capture.
    pub instruments: Vec<Instrument>,
    /// The bar width subscribed live.
    pub candle_interval: String,
}

/// The adapter.
#[derive(Debug)]
pub struct Hyperliquid {
    venue: Venue,
    market: Market,
    declaration: Declaration,
    symbols: Symbols,
    candle_interval: String,
    instruments: Vec<Instrument>,
}

impl Construct for Hyperliquid {
    type Config = Config;

    fn new(config: Config, credential: Option<Credential>) -> Result<Hyperliquid, ConstructError> {
        // Refused rather than ignored: this venue's market data is public, and
        // being handed a key would mean somebody believed otherwise.
        if credential.is_some() {
            return Err(ConstructError::Rejected {
                venue: VENUE.into(),
                detail: "market data here is public; a credential was supplied and nothing would \
                         use it"
                    .into(),
            });
        }

        // HIP-3 is permissionless, so two dexes may each list `GOLD`. Within
        // one venue the ticker is a column rather than a partition, so the two
        // would collide — and choosing silently would make that name mean
        // whichever the iteration order picked.
        let mut seen: BTreeMap<&str, Option<&str>> = BTreeMap::new();
        for instrument in &config.instruments {
            if let Some(first) = seen.insert(&instrument.ticker, instrument.dex.as_deref()) {
                return Err(ConstructError::Rejected {
                    venue: VENUE.into(),
                    detail: format!(
                        "{} is declared twice, on dex {:?} and {:?}. Within one venue a ticker is \
                         a column rather than a partition, so the two would collide",
                        instrument.ticker, first, instrument.dex
                    ),
                });
            }
        }

        let mut symbols = Symbols::new();
        for instrument in &config.instruments {
            symbols.everywhere(&instrument.venue_symbol(), &instrument.ticker)?;
        }

        let declaration = Declaration {
            // The venue pushes all of these.
            streams: vec![
                Series::Trades,
                Series::Quotes,
                Series::Candles,
                Series::Funding,
            ],
            // It hands back candles and funding on request. It will not hand
            // back the book as it stood, at any price.
            historical: vec![Series::Candles, Series::Funding],
            paging: BTreeMap::from([
                (
                    Series::Candles,
                    // **Measured against mainnet and testnet, `candleSnapshot`:**
                    // the venue returns the most recent 5,000 bars per
                    // (coin, interval) whatever range is asked — a 400-day ask
                    // at 1m came back reaching 3.5 days, at 1h 208 days. Not a
                    // documented figure; if the reach the walk reports stops
                    // matching this, re-measure.
                    // **Weight, from the venue's docs** (*Rate limits and
                    // user limits*, read 2026-09-29): 20, plus *"additional
                    // rate limit weight per 60 items returned"* — 104 a full
                    // page.
                    Paging::most_recent(5_000, Some(5_000), None).costing(RequestCost {
                        base: 20,
                        per_rows: 60,
                    }),
                ),
                (
                    Series::Funding,
                    // **Measured, `fundingHistory`:** the oldest 500 hourly rows
                    // at or after `startTime`, paged forward, the venue's whole
                    // history in reach — a 1,500-day ask answered from 2023.
                    // The OPPOSITE direction to candles, on the same venue.
                    // Weight: 20, plus one *"per 20 items returned"* — 45 a
                    // full page. On 2026-09-28 ~48 of these in 30 s met 429.
                    Paging::forward_from_start(500).costing(RequestCost {
                        base: 20,
                        per_rows: 20,
                    }),
                ),
            ]),
            budget: Budget {
                // *"REST requests share an aggregated weight limit of 1200 per
                // minute"*, per IP, shared across every dex. Measured
                // 2026-09-29: the venue took ~1.9x that inside 24 s before a
                // 429 and refused at about the same total a day earlier
                // (`design/measured.md`). The pace is the stated figure, not
                // the observed slack.
                weight_per_minute: 1_200.0,
                min_historical_interval_ms: 100,
            },
            connection: ConnectionPolicy::RotateAhead {
                observed_lifetime_secs: OBSERVED_LIFETIME_SECS,
                rotate_after_secs: ROTATE_AFTER_SECS,
                keepalive_secs: PING_INTERVAL_SECS,
                reply_secs: Some(PONG_WITHIN_SECS),
            },
            ws_url: config.market.ws_url(),
            rest_url: config.market.rest_url(),
            // No cap is stated here. Capping this venue's set belongs to the
            // change that gives the set a door to be edited through.
            max_instruments: None,
        };
        declaration.validate()?;

        Ok(Hyperliquid {
            venue: Venue::new(VENUE)?,
            market: config.market,
            declaration,
            symbols,
            candle_interval: config.candle_interval,
            instruments: config.instruments,
        })
    }
}

impl Hyperliquid {
    /// A client for this venue's REST root.
    ///
    /// **Behind `capture`**, like the `client` module it returns: this venue's
    /// `wire` and `normalise` are pure functions of bytes and stay available
    /// without a runtime, and a constructor for something that makes requests
    /// does not.
    #[cfg(feature = "capture")]
    pub fn client(&self) -> client::Client {
        client::Client::new(self.declaration.rest_url)
    }

    /// Every dex this configuration names, including the main one as `""`.
    ///
    /// The universe is asked **once per dex**, not once per instrument.
    pub fn dexes(&self) -> Vec<String> {
        let mut out: Vec<String> = self
            .instruments
            .iter()
            .map(|i| i.dex.clone().unwrap_or_default())
            .collect();
        out.sort();
        out.dedup();
        out
    }

    /// The instruments this adapter was told to capture.
    pub fn instruments(&self) -> &[Instrument] {
        &self.instruments
    }

    /// Which network this adapter speaks to.
    pub fn market(&self) -> Market {
        self.market
    }

    /// The symbol resolver.
    pub fn symbols(&self) -> &Symbols {
        &self.symbols
    }
}

impl Normalise for Hyperliquid {
    fn normalise(&self, payload: &Payload) -> Result<Vec<galata_wire::Envelope>, NormaliseError> {
        normalise::normalise(&self.venue, &self.symbols, payload)
    }

    fn venue(&self) -> &Venue {
        &self.venue
    }
}

impl Adapter for Hyperliquid {
    fn declaration(&self) -> &Declaration {
        &self.declaration
    }

    fn streaming(&self) -> Option<&dyn crate::venue::Streaming> {
        Some(self)
    }

    fn transport(&self) -> crate::venue::Transport {
        crate::venue::Transport::Stream {
            ws_url: Endpoint::public(self.declaration.ws_url),
            // A protocol Ping is refused by this venue as a bad message; it
            // wants a JSON frame of its own.
            keepalive: Keepalive::Frame(wire::ping_frame().to_string()),
        }
    }

    fn series_of_channel(&self, channel: &str) -> Option<Series> {
        wire::series_of_channel(channel)
    }

    fn venue_symbol(&self, ticker: &galata_wire::Ticker) -> Option<String> {
        self.symbols.venue_symbol_for(ticker).map(str::to_string)
    }

    fn interval_label(&self, interval_micros: i64) -> Option<String> {
        // The venue's own set. Refused rather than rounded: asking for `1h`
        // where `1m` was wanted covers sixty times too little and says nothing.
        Some(
            match interval_micros {
                60_000_000 => "1m",
                180_000_000 => "3m",
                300_000_000 => "5m",
                900_000_000 => "15m",
                1_800_000_000 => "30m",
                3_600_000_000 => "1h",
                7_200_000_000 => "2h",
                14_400_000_000 => "4h",
                28_800_000_000 => "8h",
                43_200_000_000 => "12h",
                86_400_000_000 => "1d",
                _ => return None,
            }
            .to_string(),
        )
    }

    fn interval_micros(&self, label: &str) -> Option<i64> {
        interval_micros_of(label)
    }

    fn live_interval_micros(&self) -> Option<i64> {
        // The width this adapter subscribed. Everything else the walk asks for
        // must state its own need.
        interval_micros_of(&self.candle_interval)
    }

    fn page_end(&self, payload: &Payload) -> Option<crate::venue::PageEnd> {
        // Funding alone pages forward here; a candle page is planned by spans
        // and needs no end read out of it.
        match payload.channel.as_str() {
            // **Behind `capture` only because the reader lives beside the
            // client**, not because it needs a runtime — it reads bytes. A
            // build with no transport walks nothing, so it never asks.
            #[cfg(feature = "capture")]
            "fundingHistory" => client::funding_page_end(&payload.payload),
            _ => None,
        }
    }

    fn venue_ticker(&self, channel: &str, venue_symbol: &str) -> Option<galata_wire::Ticker> {
        self.symbols.resolve(channel, venue_symbol).cloned()
    }

    /// **The venue's stated limit**: *"Maximum of 1000 websocket
    /// subscriptions"* per IP address
    /// (<https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/rate-limits-and-user-limits>,
    /// read 2026-11-29). Per IP, so a handover's second connection counts
    /// too: capture keeps half of it for the replacement.
    fn subscription_limit(&self) -> Option<usize> {
        Some(SUBSCRIPTION_LIMIT / 2)
    }

    /// **One dex's whole universe as a listing** (`venue-listings`): every
    /// perpetual on it, captured or not, each active unless the venue says it
    /// is delisted. The dex is read from the coins' own `<dex>:` prefix, since
    /// a `meta` answer does not repeat the dex it was asked about; an empty
    /// universe names no dex and lists nothing.
    fn listing(&self, payload: &Payload) -> Option<galata_wire::watchlist::Listing> {
        use galata_wire::watchlist::{Contract, Listed, Listing, MAIN_DEX};
        if payload.channel != wire::META {
            return None;
        }
        let meta: wire::Meta = serde_json::from_slice(&payload.payload).ok()?;
        let first = meta.universe.first()?;
        let dex = first.name.split_once(':').map(|(dex, _)| dex.to_string());
        let instruments = meta
            .universe
            .iter()
            .map(|asset| Listed {
                name: asset.name.clone(),
                ticker: asset
                    .name
                    .split_once(':')
                    .map_or(asset.name.as_str(), |(_, coin)| coin)
                    .to_string(),
                contract: Contract::Perpetual,
                active: !asset.is_delisted.unwrap_or(false),
            })
            .collect();
        Some(Listing {
            venue: VENUE.to_string(),
            part: dex.clone().unwrap_or_else(|| MAIN_DEX.to_string()),
            dex,
            read_at_micros: payload.recv_micros,
            refresh_secs: u64::try_from(REFERENCE_INTERVAL_MICROS / 1_000_000).unwrap_or(300),
            quote: wire::collateral_name(meta.collateral_token).map(str::to_string),
            instruments,
        })
    }

    /// **Every spot pair as a spot listing** (`summary-algo-windows-usd-trades`):
    /// its name, its base and quote tokens by name, and its mark as printed.
    /// A pair naming a token the answer does not is left out; one with no
    /// context, or a context with no mark, is listed with its mark absent.
    /// The venue marks no pair delisted, so every pair listed is active.
    fn spot_listing(&self, payload: &Payload) -> Option<galata_wire::watchlist::SpotListing> {
        use galata_wire::watchlist::{SpotListing, SpotPair};
        if payload.channel != wire::SPOT_META_AND_CTXS {
            return None;
        }
        let wire::SpotMetaAndCtxs(meta, ctxs) = serde_json::from_slice(&payload.payload).ok()?;
        let token = |i: u32| {
            meta.tokens
                .iter()
                .find(|t| t.index == i)
                .map(|t| t.name.clone())
        };
        let mark = |name: &str| {
            ctxs.iter()
                .find(|c| c.coin == name)
                .and_then(|c| c.mark_px.clone())
        };
        let pairs: Vec<SpotPair> = meta
            .universe
            .iter()
            .filter_map(|pair| {
                let [base, quote] = pair.tokens[..] else {
                    return None;
                };
                Some(SpotPair {
                    name: pair.name.clone(),
                    base: token(base)?,
                    quote: token(quote)?,
                    active: true,
                    mark: mark(&pair.name),
                })
            })
            .collect();
        (!pairs.is_empty()).then(|| SpotListing {
            venue: VENUE.to_string(),
            read_at_micros: payload.recv_micros,
            refresh_secs: u64::try_from(REFERENCE_INTERVAL_MICROS / 1_000_000).unwrap_or(300),
            pairs,
        })
    }

    /// Every `info` read capture makes outside the paged series (`meta`,
    /// `spotMetaAndAssetCtxs`, the outcome listings) is in the venue's
    /// 20-weight class; only a handful of reads capture never makes weigh 2.
    fn read_weight(&self, _channel: &str) -> u32 {
        20
    }

    /// **Each captured dex's universe, every five minutes**, for reference
    /// data. The symbols asked about are the dexes, the main one as `""`;
    /// one answer covers every captured coin on its dex.
    fn reference(&self) -> Option<crate::venue::Reference> {
        Some(crate::venue::Reference {
            interval_micros: REFERENCE_INTERVAL_MICROS,
            symbols: self.dexes(),
        })
    }

    /// A dex's universe is asked by its name, the main dex's as `""`. A part
    /// that cannot be a dex's name is not asked about.
    fn reference_symbol_of_part(&self, part: &str) -> Option<String> {
        if part == galata_wire::watchlist::MAIN_DEX {
            return Some(String::new());
        }
        (!part.is_empty() && part.chars().all(|c| c.is_ascii_alphanumeric()))
            .then(|| part.to_string())
    }

    fn classify(&self, bytes: &[u8], recv_micros: i64) -> Payload {
        let (channel, symbol) = wire::envelope_of(bytes);
        Payload {
            seq: 0,
            recv_micros,
            address: PayloadAddress::Venue(VENUE.into()),
            kind: wire::series_of_channel(&channel)
                .map(|s| s.as_str().to_string())
                // A frame carrying no observation still arrived, and the record
                // records arrivals. It partitions under the venue's own channel
                // name rather than being dropped.
                .unwrap_or_else(|| channel.clone()),
            channel,
            symbol,
            origin: Origin::Streamed,
            payload: bytes.to_vec(),
        }
    }
}

/// **The subscribing half**, which only a streaming venue has.
///
/// A cursor venue implements none of this rather than implementing it emptily.
impl crate::venue::Streaming for Hyperliquid {
    fn channel_of(&self, subscription: &Subscription) -> String {
        wire::channel_of(subscription.series)
            .unwrap_or("unknown")
            .to_string()
    }

    /// One frame per subscription: this venue takes a single `coin` per
    /// subscription message.
    fn subscribe_frames(&self, subscriptions: &[Subscription]) -> Vec<String> {
        subscriptions
            .iter()
            .filter_map(|s| {
                let symbol = self.symbols.venue_symbol_for(&s.ticker)?;
                wire::subscribe_frame(s.series, symbol, &self.candle_interval)
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(instruments: Vec<Instrument>) -> Config {
        Config {
            market: Market::Mainnet,
            instruments,
            candle_interval: "1m".into(),
        }
    }

    fn shipped() -> Hyperliquid {
        Hyperliquid::new(
            config(vec![
                Instrument::main("BTC"),
                Instrument::main("ETH"),
                Instrument::main("HYPE"),
                Instrument::on_dex("WTIOIL", "xyz"),
                Instrument::on_dex("XYZ100", "xyz"),
                Instrument::on_dex("GOLD", "xyz"),
            ]),
            None,
        )
        .expect("the shipped configuration must construct")
    }

    #[test]
    fn the_venue_declares_how_soon_it_answers_a_ping() {
        // What lets capture tell a dead connection from a quiet market. The
        // relationships between these are compile-time assertions above; this
        // is that the declaration a capture reads carries them.
        let connection = shipped().declaration().connection;
        assert_eq!(connection.keepalive_secs(), PING_INTERVAL_SECS);
        assert_eq!(connection.reply_secs(), Some(PONG_WITHIN_SECS));
        assert_eq!(connection.rotate_after_secs(), Some(ROTATE_AFTER_SECS));
    }

    #[test]
    fn a_credential_is_refused_rather_than_ignored() {
        let refused = Hyperliquid::new(
            config(vec![Instrument::main("BTC")]),
            Some(Credential::Endpoint {
                url: "https://example.invalid".into(),
            }),
        )
        .unwrap_err();
        assert!(refused.to_string().contains("public"), "{refused}");
    }

    #[test]
    fn a_dex_prefixed_symbol_yields_an_unprefixed_ticker() {
        let hl = shipped();
        let ticker = hl.symbols().resolve("bbo", "xyz:XYZ100").unwrap();
        assert_eq!(ticker.as_str(), "XYZ100");
        assert_eq!(hl.symbols().venue_symbol_for(ticker), Some("xyz:XYZ100"));
    }

    #[test]
    fn an_instrument_with_no_dex_is_unprefixed() {
        let hl = shipped();
        let ticker = hl.symbols().resolve("bbo", "BTC").unwrap();
        assert_eq!(hl.symbols().venue_symbol_for(ticker), Some("BTC"));
    }

    #[test]
    fn two_dexes_listing_one_ticker_are_refused() {
        // HIP-3 is permissionless. Both would answer to `GOLD`, and choosing
        // silently would make it mean whichever the iteration order picked.
        let refused = Hyperliquid::new(
            config(vec![
                Instrument::on_dex("GOLD", "xyz"),
                Instrument::on_dex("GOLD", "other"),
            ]),
            None,
        )
        .unwrap_err();
        let message = refused.to_string();
        assert!(message.contains("GOLD"), "{message}");
        assert!(
            message.contains("xyz") && message.contains("other"),
            "{message}"
        );
    }

    #[test]
    fn the_subscribe_frame_carries_the_prefix() {
        use crate::venue::Streaming;
        use galata_wire::Ticker;
        let hl = shipped();
        let frames = hl.subscribe_frames(&[
            Subscription {
                ticker: Ticker::new("XYZ100").unwrap(),
                series: Series::Quotes,
            },
            Subscription {
                ticker: Ticker::new("BTC").unwrap(),
                series: Series::Quotes,
            },
        ]);
        assert!(
            frames[0].contains(r#""coin":"xyz:XYZ100""#),
            "{}",
            frames[0]
        );
        assert!(frames[1].contains(r#""coin":"BTC""#), "{}", frames[1]);
    }

    #[test]
    fn the_bytes_are_unchanged_by_classification() {
        let hl = shipped();
        let frame = br#"{"channel":"bbo","data":{"coin":"BTC","time":1,"levels":[[],[]]}}"#;
        let payload = hl.classify(frame, 42);
        assert_eq!(payload.payload, frame.to_vec());
        assert_eq!(payload.channel, "bbo");
        assert_eq!(payload.kind, "quotes");
        assert_eq!(payload.recv_micros, 42);
    }

    #[test]
    fn an_unrecognised_channel_partitions_under_its_own_name() {
        let hl = shipped();
        let payload = hl.classify(br#"{"channel":"somethingNew","data":{}}"#, 0);
        assert_eq!(payload.kind, "somethingNew");
    }

    #[test]
    fn the_book_is_not_served_historically() {
        // The venue will hand back candles. It will not hand back the book as
        // it stood, at any price — so a walk attempts only what it serves and
        // the rest stay gaps.
        let hl = shipped();
        assert!(!hl.declaration().serves_historically(Series::Book));
        assert!(hl.declaration().serves_historically(Series::Candles));
    }

    #[test]
    fn the_candle_reach_is_a_row_count() {
        const MINUTE: i64 = 60_000_000;
        let hl = shipped();
        let at_1m = hl
            .declaration()
            .reach_micros(Series::Candles, MINUTE)
            .unwrap();
        let at_1h = hl
            .declaration()
            .reach_micros(Series::Candles, 60 * MINUTE)
            .unwrap();
        assert_eq!(at_1h, at_1m * 60, "the reach scales with the bar width");
    }

    #[test]
    fn funding_pages_the_other_way() {
        use crate::venue::PageDirection;
        let hl = shipped();
        assert_eq!(
            hl.declaration().paging(Series::Funding).unwrap().direction,
            PageDirection::ForwardFromStart
        );
        assert_eq!(
            hl.declaration().paging(Series::Candles).unwrap().direction,
            PageDirection::MostRecent
        );
    }

    /// Finality of each candle a frame carried, in order.
    fn finality(hl: &Hyperliquid, payload: &Payload) -> Vec<bool> {
        hl.normalise(payload)
            .unwrap()
            .into_iter()
            .map(|e| match e.event {
                galata_wire::Event::Candle(c) => c.is_final,
                other => panic!("not a candle: {other:?}"),
            })
            .collect()
    }

    /// A streamed 1m bar opening at 60 000 ms, closing at 119 999 ms.
    const LIVE_BAR: &[u8] = br#"{"channel":"candle","data":{"t":60000,"T":119999,"s":"BTC","i":"1m","o":"1","c":"2","h":"3","l":"0","v":"5","n":7}}"#;

    #[test]
    fn a_streamed_bar_is_forming_until_its_close() {
        let hl = shipped();
        assert_eq!(finality(&hl, &hl.classify(LIVE_BAR, 100_000_000)), [false]);
    }

    #[test]
    fn a_streamed_bar_heard_at_or_after_its_close_is_final() {
        let hl = shipped();
        assert_eq!(finality(&hl, &hl.classify(LIVE_BAR, 119_999_000)), [true]);
    }

    #[test]
    fn a_walked_pages_open_bar_is_forming() {
        // Measured 2026-09-25: the walk's newest page reaches the present, and
        // legacy's "a walked bar is final" filed its open bar as a close.
        let hl = shipped();
        let page = br#"[{"t":0,"T":59999,"s":"BTC","i":"1m","o":"1","c":"2","h":"3","l":"0","v":"5","n":7},{"t":60000,"T":119999,"s":"BTC","i":"1m","o":"2","c":"2","h":"2","l":"2","v":"1","n":1}]"#;
        let payload = client::candle_page("BTC", page.to_vec(), 90_000_000);
        assert_eq!(finality(&hl, &payload), [true, false]);
    }

    #[test]
    fn a_candle_without_its_close_is_refused() {
        let hl = shipped();
        let frame = br#"{"channel":"candle","data":{"t":60000,"s":"BTC","i":"1m","o":"1","c":"2","h":"3","l":"0","v":"5","n":7}}"#;
        assert!(hl.normalise(&hl.classify(frame, 1)).is_err());
    }

    /// A BTC asset context as the archive holds it (2026-09-20 21:14:27).
    const ASSET_CTX: &[u8] = br#"{"channel":"activeAssetCtx","data":{"coin":"BTC","ctx":{"funding":"0.0000125","openInterest":"41659.3892199999","prevDayPx":"81027.0","dayNtlVlm":"1473316310.7910747528","premium":"0.0001981351","oraclePx":"80753.0","markPx":"80769.0","midPx":"80769.5","impactPxs":["80769.0","80770.0"],"dayBaseVlm":"18235.92574"}}}"#;

    fn the_mark(hl: &Hyperliquid) -> galata_wire::Mark {
        let payload = hl.classify(ASSET_CTX, 1_789_938_867_857_190);
        hl.normalise(&payload)
            .unwrap()
            .into_iter()
            .find_map(|e| match e.event {
                galata_wire::Event::Mark(m) => Some(m),
                _ => None,
            })
            .expect("an asset context carries a mark")
    }

    #[test]
    fn the_midpoint_is_not_filed_as_the_index() {
        // This channel prints `midPx` and no index. Filed as the index, every
        // mark-to-index basis silently measured mark against the book's mid.
        let mark = the_mark(&shipped());
        assert_eq!(mark.index, None);
        assert_eq!(mark.mid, Some("80769.5".parse().unwrap()));
    }

    #[test]
    fn the_premium_funding_is_computed_from_is_carried() {
        let mark = the_mark(&shipped());
        assert_eq!(mark.premium, Some("0.0001981351".parse().unwrap()));
        assert_eq!(mark.mark, Some("80769.0".parse().unwrap()));
        assert_eq!(mark.oracle, Some("80753.0".parse().unwrap()));
    }

    /// A walked `fundingHistory` page, as the client archives one.
    fn funding_page(bytes: &[u8]) -> crate::record::Payload {
        crate::record::Payload {
            seq: 0,
            recv_micros: 1_790_000_000_000_000,
            address: crate::record::PayloadAddress::Venue(VENUE.into()),
            channel: "fundingHistory".into(),
            kind: "funding".into(),
            symbol: Some("BTC".into()),
            origin: galata_wire::Origin::Fetched,
            payload: bytes.to_vec(),
        }
    }

    fn fundings(hl: &Hyperliquid, payload: &crate::record::Payload) -> Vec<galata_wire::Funding> {
        hl.normalise(payload)
            .unwrap()
            .into_iter()
            .filter_map(|e| match e.event {
                galata_wire::Event::Funding(f) => Some(f),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn a_settled_row_carries_its_premium_exactly() {
        // While the clamp does not bind the rate is the interest floor: the
        // premium is the only thing that says how far the perp traded from
        // its oracle, and the rate cannot give it back.
        let hl = shipped();
        let page = br#"[{"coin":"BTC","fundingRate":"0.0000125","premium":"-0.0000586636","time":1790395200000}]"#;
        let f = fundings(&hl, &funding_page(page));
        assert_eq!(f.len(), 1);
        assert_eq!(f[0].rate, "0.0000125".parse().unwrap());
        assert_eq!(f[0].premium, Some("-0.0000586636".parse().unwrap()));
    }

    #[test]
    fn a_row_without_premium_carries_none() {
        let hl = shipped();
        let page = br#"[{"coin":"BTC","fundingRate":"0.0000125","time":1790395200000}]"#;
        assert_eq!(
            fundings(&hl, &funding_page(page))[0].premium,
            None,
            "absent, not zero"
        );
    }

    #[test]
    fn the_live_funding_carries_the_premium_printed_beside_it() {
        let hl = shipped();
        let payload = hl.classify(ASSET_CTX, 1_789_938_867_857_190);
        let f = fundings(&hl, &payload);
        assert_eq!(f[0].premium, Some("0.0001981351".parse().unwrap()));
    }

    #[test]
    fn an_envelope_from_before_premium_still_reads() {
        let old = r#"{"rate":"0.0000125","next_micros":null}"#;
        let f: galata_wire::Funding = serde_json::from_str(old).unwrap();
        assert_eq!(f.premium, None);
    }

    #[test]
    fn an_unknown_market_is_refused_by_listing_the_known() {
        let err = Market::parse("devnet").unwrap_err().to_string();
        assert!(err.contains("mainnet") && err.contains("testnet"), "{err}");
    }

    // ---- reference data (`normalise-instrument-reference`) ----------------

    /// A recorded reply, 2026-11-26: `meta` for the main dex and for `xyz` in
    /// full, and `spotMeta` cut to its first three tokens.
    fn fixture(name: &str) -> Vec<u8> {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/hyperliquid")
            .join(name);
        std::fs::read(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
    }

    /// The deployment's nine, as `var/datawatch.local.toml` declares them.
    fn deployed() -> Hyperliquid {
        let mut instruments: Vec<Instrument> = ["BTC", "ETH", "HYPE"]
            .into_iter()
            .map(Instrument::main)
            .collect();
        for coin in ["CL", "XYZ100", "GOLD", "NVDA", "SILVER", "ANT"] {
            instruments.push(Instrument::on_dex(coin, "xyz"));
        }
        Hyperliquid::new(config(instruments), None).unwrap()
    }

    /// The reference rows a `meta` reply normalises into, by ticker.
    fn reference(
        adapter: &Hyperliquid,
        bytes: Vec<u8>,
    ) -> BTreeMap<String, galata_wire::Instrument> {
        let page = meta_page(bytes, 7_000);
        assert_eq!(page.kind, "instruments");
        assert_eq!(page.channel, wire::META);
        adapter
            .normalise(&page)
            .unwrap()
            .into_iter()
            .map(|e| {
                assert_eq!(e.at_micros, None, "the venue states no time for it");
                assert_eq!(e.recv_micros, 7_000);
                let ticker = e.ticker().unwrap().as_str().to_string();
                match e.event {
                    galata_wire::Event::Instrument(i) => (ticker, i),
                    other => panic!("{other:?}"),
                }
            })
            .collect()
    }

    /// A recorded `spotMetaAndAssetCtxs` reply, 2026-12-01, cut to two pairs,
    /// their three tokens, their contexts and one context of a pair not kept.
    #[test]
    fn the_spot_answer_is_a_spot_listing_named_by_token_with_each_pairs_mark() {
        let adapter = deployed();
        let page = spot_page(fixture("spot_meta_and_asset_ctxs.json"), 7);
        let listing = adapter.spot_listing(&page).expect("a spot listing");
        assert_eq!(
            (
                listing.venue.as_str(),
                listing.read_at_micros,
                listing.refresh_secs
            ),
            ("hyperliquid", 7, 300)
        );
        let pair = |name: &str| {
            listing
                .pairs
                .iter()
                .find(|p| p.name == name)
                .unwrap_or_else(|| panic!("{name} listed"))
        };
        let hype = pair("@107");
        assert_eq!(
            (
                hype.base.as_str(),
                hype.quote.as_str(),
                hype.active,
                hype.mark.as_deref()
            ),
            ("HYPE", "USDC", true, Some("68.816"))
        );
        assert_eq!(pair("PURR/USDC").base, "PURR");
        assert_eq!(
            listing.pairs.len(),
            2,
            "a context of a pair not listed lists nothing"
        );
        // It is nothing to normalise, and no perpetual listing.
        assert_eq!(adapter.normalise(&page).unwrap(), Vec::new());
        assert!(adapter.listing(&page).is_none());
        assert!(
            adapter
                .spot_listing(&meta_page(fixture("meta_main.json"), 7))
                .is_none()
        );
    }

    #[test]
    fn a_spot_pair_without_a_mark_is_listed_with_none() {
        let mut answer: serde_json::Value =
            serde_json::from_slice(&fixture("spot_meta_and_asset_ctxs.json")).unwrap();
        for ctx in answer[1].as_array_mut().unwrap() {
            ctx.as_object_mut().unwrap().remove("markPx");
        }
        let page = spot_page(serde_json::to_vec(&answer).unwrap(), 7);
        let listing = deployed().spot_listing(&page).unwrap();
        assert!(
            listing.pairs.iter().all(|p| p.mark.is_none()),
            "{listing:?}"
        );
    }

    #[test]
    fn a_dexs_meta_is_its_whole_listing() {
        use galata_wire::watchlist::Contract;
        let adapter = shipped();
        let main = meta_page(
            include_bytes!("../../../tests/fixtures/hyperliquid/meta_main.json").to_vec(),
            7,
        );
        let listing = adapter.listing(&main).expect("a listing");
        assert_eq!(
            (listing.venue.as_str(), listing.part.as_str()),
            ("hyperliquid", "main")
        );
        assert_eq!(listing.dex, None);
        assert_eq!(listing.quote.as_deref(), Some("USDC"));
        assert_eq!(listing.read_at_micros, 7);
        assert_eq!(listing.refresh_secs, 300);
        assert!(
            listing.instruments.len() > 100,
            "every coin, not the captured one"
        );
        let eth = listing
            .instruments
            .iter()
            .find(|i| i.ticker == "ETH")
            .unwrap();
        assert!(eth.active && eth.contract == Contract::Perpetual);

        let xyz = meta_page(
            include_bytes!("../../../tests/fixtures/hyperliquid/meta_xyz.json").to_vec(),
            7,
        );
        let listing = adapter.listing(&xyz).expect("a listing");
        assert_eq!(listing.part, "xyz");
        assert_eq!(listing.dex.as_deref(), Some("xyz"));
        let nvda = listing
            .instruments
            .iter()
            .find(|i| i.ticker == "NVDA")
            .unwrap();
        assert_eq!(nvda.name, "xyz:NVDA");
    }

    #[test]
    fn the_limit_is_the_venues_own_halved_for_a_handover() {
        // One per series streamed: bbo, the asset context and the bar.
        let adapter = shipped();
        assert_eq!(adapter.subscription_limit(), Some(500));
        assert_eq!(
            adapter.subscriptions_per_instrument(),
            adapter.declaration().streams.len()
        );
    }

    #[test]
    fn a_delisted_coin_is_listed_inactive_and_another_channel_lists_nothing() {
        let adapter = shipped();
        let page = meta_page(
            br#"{"universe":[{"name":"FOO","szDecimals":1,"isDelisted":true}]}"#.to_vec(),
            1,
        );
        let listing = adapter.listing(&page).unwrap();
        assert!(!listing.instruments[0].active);
        let mut other = page.clone();
        other.channel = "bbo".into();
        assert!(adapter.listing(&other).is_none());
        let empty = meta_page(br#"{"universe":[]}"#.to_vec(), 1);
        assert!(adapter.listing(&empty).is_none());
    }

    fn num(s: &str) -> galata_wire::Num {
        s.parse().unwrap()
    }

    #[test]
    fn a_meta_reply_states_what_reference_data_is_built_from() {
        let main: wire::Meta = serde_json::from_slice(&fixture("meta_main.json")).unwrap();
        assert_eq!(main.collateral_token, Some(0));
        let btc = main.universe.iter().find(|a| a.name == "BTC").unwrap();
        assert_eq!(btc.sz_decimals, 5);
        assert_eq!(btc.max_leverage, Some(40));
        assert_eq!(btc.only_isolated, None, "omitted where false");
        let matic = main.universe.iter().find(|a| a.name == "MATIC").unwrap();
        assert_eq!(matic.is_delisted, Some(true));

        let xyz: wire::Meta = serde_json::from_slice(&fixture("meta_xyz.json")).unwrap();
        assert_eq!(xyz.collateral_token, Some(0));
        let uranium = xyz
            .universe
            .iter()
            .find(|a| a.name == "xyz:URANIUM")
            .unwrap();
        assert_eq!(uranium.only_isolated, Some(true));
        assert_eq!(uranium.is_delisted, Some(true));
        assert!(
            listed(&fixture("meta_xyz.json"))
                .unwrap()
                .contains(&"xyz:GOLD".into())
        );
        assert!(listed(b"{\"not\":\"a universe\"}").is_err());
    }

    #[test]
    fn the_collateral_table_agrees_with_the_venues_tokens() {
        // `meta` names its collateral by index; the name is `spotMeta`'s.
        let spot: serde_json::Value =
            serde_json::from_slice(&fixture("spot_meta_tokens.json")).unwrap();
        for (index, name) in wire::COLLATERAL {
            let token = spot["tokens"]
                .as_array()
                .unwrap()
                .iter()
                .find(|t| t["index"] == *index)
                .unwrap();
            assert_eq!(token["name"], *name);
        }
        assert_eq!(wire::collateral_name(Some(0)), Some("USDC"));
        assert_eq!(wire::collateral_name(Some(999)), None);
        assert_eq!(wire::collateral_name(None), None);
    }

    #[test]
    fn each_dexs_reply_becomes_one_row_per_captured_coin_on_it() {
        let adapter = deployed();
        let main = reference(&adapter, fixture("meta_main.json"));
        assert_eq!(
            main.keys().map(String::as_str).collect::<Vec<_>>(),
            ["BTC", "ETH", "HYPE"],
            "the 232 coins nobody declared yield nothing"
        );
        let xyz = reference(&adapter, fixture("meta_xyz.json"));
        assert_eq!(
            xyz.keys().map(String::as_str).collect::<Vec<_>>(),
            ["ANT", "CL", "GOLD", "NVDA", "SILVER", "XYZ100"]
        );
    }

    #[test]
    fn a_builder_dex_coin_states_the_class_its_category_gives_and_one_without_states_none() {
        // instrument-reference: "The venue states a category", "Neither states
        // it". The recorded xyz universe, with the venue's own categories
        // composed in as capture records them.
        let categories: Vec<(String, String)> =
            serde_json::from_slice(&fixture("perp_categories.json")).unwrap();
        let composed =
            super::client::compose_categories(&fixture("meta_xyz.json"), "xyz", categories)
                .unwrap();
        let xyz = reference(&deployed(), composed);
        let class = |coin: &str| {
            let i = &xyz[coin];
            (i.asset_class.as_deref(), i.asset_class_source.as_deref())
        };
        assert_eq!(class("NVDA"), (Some("equity"), Some("venue")));
        assert_eq!(class("GOLD"), (Some("commodity"), Some("venue")));
        assert_eq!(class("XYZ100"), (Some("index"), Some("venue")));
        // A coin the venue states no category for: no class, never a guess.
        assert_eq!(class("ANT"), (None, None));
        // Another dex's entry is not this dex's.
        let text = String::from_utf8(
            super::client::compose_categories(
                &fixture("meta_xyz.json"),
                "xyz",
                serde_json::from_slice(&fixture("perp_categories.json")).unwrap(),
            )
            .unwrap(),
        )
        .unwrap();
        assert!(!text.contains("flx:GOLD"), "only this dex's coins");
        // The main dex, and an answer recorded before the categories: none.
        let main = reference(&deployed(), fixture("meta_main.json"));
        assert_eq!(main["BTC"].asset_class, None);
        let before = reference(&deployed(), fixture("meta_xyz.json"));
        assert_eq!(before["NVDA"].asset_class, None);
    }

    #[test]
    fn a_main_dex_perp_states_the_venues_rules_in_the_one_format() {
        let btc = reference(&deployed(), fixture("meta_main.json"))
            .remove("BTC")
            .unwrap();
        // szDecimals 5: one decimal place for a price, five for a size.
        assert_eq!(btc.tick_size, num("0.1"));
        assert_eq!(btc.price_figures, Some(5));
        assert_eq!(btc.lot_size, num("0.00001"));
        assert_eq!(btc.min_size, num("0.00001"));
        assert_eq!(btc.min_notional, Some(num("10")));
        assert_eq!(btc.max_leverage, Some(40));
        assert_eq!(btc.isolated_only, Some(false));
        assert_eq!(btc.contract_type, "perp");
        assert_eq!((btc.base.as_str(), btc.quote.as_str()), ("BTC", "USDC"));
        assert_eq!(btc.hours, "continuous");
        assert!(btc.active);
        assert_eq!(btc.venue_symbol.as_deref(), Some("BTC"));
        assert_eq!(btc.dex, None);
        assert_eq!(btc.venue_index, Some(0), "its place in the main dex's list");
        assert_eq!(btc.observed_at, 7_000);
        // The spec's scenario, on the row itself.
        assert!(btc.price_is_valid(num("60710")));
        assert!(!btc.price_is_valid(num("60710.5")));
    }

    #[test]
    fn a_hip3_perp_names_its_dex_and_the_venues_symbol() {
        let gold = reference(&deployed(), fixture("meta_xyz.json"))
            .remove("GOLD")
            .unwrap();
        assert_eq!(gold.venue_symbol.as_deref(), Some("xyz:GOLD"));
        assert_eq!(gold.dex.as_deref(), Some("xyz"));
        assert_eq!(gold.base, "GOLD");
        // szDecimals 4: two decimal places for a price.
        assert_eq!(gold.tick_size, num("0.01"));
        assert_eq!(gold.lot_size, num("0.0001"));
        assert_eq!(gold.max_leverage, Some(25));
    }

    #[test]
    fn a_delisted_isolated_only_coin_is_stated_inactive_and_isolated() {
        let mut instruments = deployed().instruments().to_vec();
        instruments.push(Instrument::on_dex("URANIUM", "xyz"));
        let adapter = Hyperliquid::new(config(instruments), None).unwrap();
        let uranium = reference(&adapter, fixture("meta_xyz.json"))
            .remove("URANIUM")
            .unwrap();
        assert!(!uranium.active);
        assert_eq!(uranium.isolated_only, Some(true));
    }

    #[test]
    fn a_collateral_not_held_here_leaves_the_quote_empty() {
        let bytes = String::from_utf8(fixture("meta_main.json"))
            .unwrap()
            .replace("\"collateralToken\":0", "\"collateralToken\":360")
            .into_bytes();
        let btc = reference(&deployed(), bytes).remove("BTC").unwrap();
        assert_eq!(btc.quote, "", "absent rather than guessed");
    }

    #[test]
    fn the_universe_is_read_again_per_dex_every_five_minutes() {
        let reference = deployed().reference().unwrap();
        assert_eq!(reference.interval_micros, 5 * 60 * 1_000_000);
        assert_eq!(reference.symbols, ["", "xyz"]);
    }
}
