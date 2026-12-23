//! **A watchlist-only venue's restart is a gap in the record**
//! (record-restart-gaps-for-watched-pairs).
//!
//! Measured on 2026-12-01 at 20:14 UTC: `derive-xyz`, which declares no
//! instruments and follows the watchlist, was restarted, and its four pairs'
//! 20 s of silence left no gap. The restart window was taken before the
//! watchlist was read, when the set was empty. This runs the real loop twice
//! on one record, against a local server that streams only what it was
//! subscribed to: the first run follows BTC from the watchlist; the second,
//! after a clean stop, follows BTC and ETH, ETH added while it was down.
//!
//! No external network is touched.

#![cfg(feature = "capture")]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use galata_datawatch::capture::clock::SystemClock;
use galata_datawatch::capture::run::{Capture, Rebuild, Wiring};
use galata_datawatch::config::InstrumentDecl;
use galata_datawatch::record::{Payload, PayloadAddress};
use galata_datawatch::sink::testing::RecordingSink;
use galata_datawatch::venue::{
    Adapter, Budget, ConnectionPolicy, Declaration, Endpoint, Keepalive, Streaming, Subscription,
    Transport,
};
use galata_datawatch::{Normalise, NormaliseError};
use galata_wire::watchlist::{Change, Contract, Entry, Listed, Listing, MAIN_DEX};
use galata_wire::{Clipped, Envelope, Event, GapCause, Num, Origin, Quote, Series, Ticker, Venue};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message;

const VENUE: &str = "watchwood";

/// galata's ticker and the venue's symbol for each instrument it lists.
const INSTRUMENTS: [(&str, &str); 2] = [("BTC", "XBT"), ("ETH", "XET")];

fn symbol_of(ticker: &str) -> Option<&'static str> {
    INSTRUMENTS
        .iter()
        .find(|(t, _)| *t == ticker)
        .map(|(_, s)| *s)
}

fn ticker_of(symbol: &str) -> Option<&'static str> {
    INSTRUMENTS
        .iter()
        .find(|(_, s)| *s == symbol)
        .map(|(t, _)| *t)
}

/// A venue whose frames are `top|<symbol>|<bid>|<ask>`, and whose listing is
/// one page, `listing`, naming both instruments as active perpetuals.
struct Watchwood {
    venue: Venue,
    declaration: Declaration,
}

impl Watchwood {
    fn at(ws_url: &'static str) -> Watchwood {
        Watchwood {
            venue: Venue::new(VENUE).expect("a legal venue name"),
            declaration: Declaration {
                streams: vec![Series::Quotes],
                historical: Vec::new(),
                paging: BTreeMap::new(),
                budget: Budget {
                    weight_per_minute: 60.0,
                    min_historical_interval_ms: 1_000,
                },
                connection: ConnectionPolicy::KeepAliveOnly {
                    keepalive_secs: 5,
                    reply_secs: None,
                },
                ws_url,
                rest_url: "http://watchwood.invalid",
                max_instruments: None,
            },
        }
    }
}

impl Normalise for Watchwood {
    fn venue(&self) -> &Venue {
        &self.venue
    }

    fn normalise(&self, payload: &Payload) -> Result<Vec<Envelope>, NormaliseError> {
        let text = std::str::from_utf8(&payload.payload).unwrap_or_default();
        let parts: Vec<&str> = text.split('|').collect();
        let ["top", symbol, bid, ask] = parts.as_slice() else {
            // The listing page: recorded, and nothing to normalise.
            return Ok(Vec::new());
        };
        let Some(ticker) = ticker_of(symbol) else {
            return Ok(Vec::new());
        };
        Ok(vec![Envelope::new(
            self.venue.clone(),
            Ticker::new(ticker).expect("legal"),
            None,
            payload.recv_micros,
            Event::Quote(Quote {
                bid_px: bid.parse::<Num>().ok(),
                ask_px: ask.parse::<Num>().ok(),
                bid_sz: None,
                ask_sz: None,
                bid_spread: None,
                ask_spread: None,
            }),
        )])
    }
}

impl Adapter for Watchwood {
    fn declaration(&self) -> &Declaration {
        &self.declaration
    }

    fn transport(&self) -> Transport {
        Transport::Stream {
            ws_url: Endpoint::public(self.declaration.ws_url),
            keepalive: Keepalive::Protocol,
        }
    }

    fn streaming(&self) -> Option<&dyn Streaming> {
        Some(self)
    }

    fn series_of_channel(&self, channel: &str) -> Option<Series> {
        (channel == "top").then_some(Series::Quotes)
    }

    fn classify(&self, bytes: &[u8], recv_micros: i64) -> Payload {
        let text = std::str::from_utf8(bytes).unwrap_or_default();
        let (channel, kind, symbol) = match text.split('|').collect::<Vec<_>>().as_slice() {
            ["top", symbol, ..] => ("top", Series::Quotes.as_str(), Some(symbol.to_string())),
            _ => ("listing", "listing", None),
        };
        Payload {
            seq: 0,
            recv_micros,
            address: PayloadAddress::Venue(VENUE.into()),
            channel: channel.into(),
            kind: kind.into(),
            symbol,
            origin: Origin::Streamed,
            payload: bytes.to_vec(),
        }
    }

    fn venue_symbol(&self, ticker: &Ticker) -> Option<String> {
        symbol_of(ticker.as_str()).map(str::to_string)
    }

    fn interval_label(&self, _interval_micros: i64) -> Option<String> {
        None
    }

    fn venue_ticker(&self, _channel: &str, venue_symbol: &str) -> Option<Ticker> {
        ticker_of(venue_symbol).and_then(|t| Ticker::new(t).ok())
    }

    fn listing(&self, payload: &Payload) -> Option<Listing> {
        (payload.channel == "listing").then(|| Listing {
            venue: VENUE.into(),
            part: MAIN_DEX.into(),
            dex: None,
            read_at_micros: payload.recv_micros,
            refresh_secs: 300,
            quote: None,
            instruments: INSTRUMENTS
                .iter()
                .map(|(ticker, symbol)| Listed {
                    name: (*symbol).into(),
                    ticker: (*ticker).into(),
                    contract: Contract::Perpetual,
                    active: true,
                })
                .collect(),
        })
    }
}

impl Streaming for Watchwood {
    fn channel_of(&self, _subscription: &Subscription) -> String {
        "top".into()
    }

    /// `sub|XBT,XET`: the server streams exactly what it was asked for.
    fn subscribe_frames(&self, subscriptions: &[Subscription]) -> Vec<String> {
        let symbols: Vec<&str> = subscriptions
            .iter()
            .filter_map(|s| symbol_of(s.ticker.as_str()))
            .collect();
        vec![format!("sub|{}", symbols.join(","))]
    }
}

/// Serve every connection: stream a quote, every 100 ms, for each symbol the
/// connection subscribed to, and nothing else.
async fn serve(listener: TcpListener) {
    loop {
        let Ok((tcp, _)) = listener.accept().await else {
            return;
        };
        let Ok(mut ws) = tokio_tungstenite::accept_async(tcp).await else {
            continue;
        };
        tokio::spawn(async move {
            let mut symbols: Vec<String> = Vec::new();
            loop {
                match tokio::time::timeout(Duration::from_millis(100), ws.next()).await {
                    Ok(Some(Ok(Message::Text(text)))) => {
                        if let Some(list) = text.strip_prefix("sub|") {
                            symbols = list
                                .split(',')
                                .filter(|s| !s.is_empty())
                                .map(str::to_string)
                                .collect();
                        }
                    }
                    Ok(Some(Ok(_))) | Err(_) => {}
                    Ok(None) | Ok(Some(Err(_))) => return,
                }
                for symbol in &symbols {
                    let frame = format!("top|{symbol}|100.0|100.5");
                    if ws.send(Message::Text(frame.into())).await.is_err() {
                        return;
                    }
                }
            }
        });
    }
}

fn entry(ticker: &str) -> Entry {
    Entry {
        venue: VENUE.into(),
        dex: None,
        ticker: ticker.into(),
        venue_name: symbol_of(ticker).expect("listed").into(),
        contract: Contract::Perpetual,
        added_at_micros: 1,
        added_by: "operator".into(),
    }
}

fn rebuild(url: &'static str) -> Rebuild {
    Box::new(move |set: &[InstrumentDecl]| {
        let subscriptions = set
            .iter()
            .map(|d| {
                Ok(Subscription {
                    ticker: Ticker::new(&d.ticker).map_err(|e| e.to_string())?,
                    series: Series::Quotes,
                })
            })
            .collect::<Result<Vec<_>, String>>()?;
        Ok((
            Box::new(Watchwood::at(url)) as Box<dyn Adapter>,
            subscriptions,
        ))
    })
}

/// One run of capture on `root`: no instrument declared, the listing read,
/// the watchlist's snapshot `watched` taken at the start, as `boot` does; run
/// for `for_how_long`, then stopped cleanly. Returns the restart gaps the start
/// published and every gap the sink was handed.
async fn one_run(
    root: &std::path::Path,
    url: &'static str,
    watched: &[&str],
    late: bool,
    for_how_long: Duration,
) -> (usize, Vec<(String, galata_wire::Gap)>) {
    let sink = Arc::new(RecordingSink::default());
    let mut capture = Capture::new(Wiring {
        adapter: Box::new(Watchwood::at(url)),
        sink: sink.clone(),
        clock: Arc::new(SystemClock),
        archive_root: root.join("archive"),
        status_dir: root.join("status"),
        flush_secs: 1,
        status_secs: 1,
        declared: Vec::new(),
        clipped: Clipped::Continuous,
        config_hash: "test".into(),
        staging: None,
    });
    let declared_gaps = capture.report_restart_gap();
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    capture.follow_watchlist(rx, rebuild(url), Vec::new());
    let page = Watchwood::at(url).classify(b"listing", capture.now());
    capture.take(page).expect("the listing page");
    let snapshot = Change::Snapshot(watched.iter().map(|t| entry(t)).collect());
    // At the start, as `boot` does when the watch answers at once; or `late`,
    // a second into the run, as on 2026-12-01 when it answered 16 s after the
    // start and the pairs joined through a handover.
    let late_snapshot = if late {
        Some(snapshot)
    } else {
        capture.watchlist_at_start(snapshot);
        None
    };

    let shutdown = tokio_util::sync::CancellationToken::new();
    let stop = shutdown.clone();
    let (ran, ()) = tokio::join!(capture.run(shutdown), async move {
        if let Some(snapshot) = late_snapshot {
            tokio::time::sleep(Duration::from_secs(1)).await;
            tx.send(snapshot).expect("the watch");
        }
        tokio::time::sleep(for_how_long).await;
        stop.cancel();
    });
    ran.expect("capture ran and stopped cleanly");
    let gaps = sink
        .emitted()
        .into_iter()
        .filter_map(|e| match (&e.event, e.ticker()) {
            (Event::Gap(g), Some(t)) => Some((t.as_str().to_string(), g.clone())),
            _ => None,
        })
        .collect();
    (declared_gaps, gaps)
}

/// The gaps the record holds: `(ticker, cause, from, to)` from the archive's
/// `kind=gaps`, decoded from the envelopes capture generated.
fn recorded_gaps(root: &std::path::Path) -> Vec<(String, String, i64, i64)> {
    let mut out = Vec::new();
    let dir = root
        .join("archive")
        .join(format!("venue={VENUE}"))
        .join("kind=gaps");
    for day in std::fs::read_dir(&dir).into_iter().flatten().flatten() {
        for (_, path) in galata_segments::list_segments(&day.path()) {
            for batch in galata_segments::read_segment(&path).expect("a readable segment") {
                let payloads = batch
                    .column_by_name("payload")
                    .and_then(|c| c.as_any().downcast_ref::<arrow::array::BinaryArray>())
                    .expect("a payload column")
                    .clone();
                for i in 0..batch.num_rows() {
                    let v: serde_json::Value =
                        serde_json::from_slice(payloads.value(i)).expect("json");
                    let env = &v["envelope"];
                    let gap = &env["event"]["Gap"];
                    out.push((
                        env["address"]["Venue"]["ticker"]
                            .as_str()
                            .unwrap_or_default()
                            .to_string(),
                        gap["cause"].as_str().unwrap_or_default().to_string(),
                        gap["from_micros"].as_i64().unwrap_or_default(),
                        gap["to_micros"].as_i64().unwrap_or_default(),
                    ));
                }
            }
        }
    }
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_watchlist_only_venues_restart_is_a_gap_for_what_it_followed() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a local port");
    let port = listener.local_addr().expect("bound").port();
    let url: &'static str = Box::leak(format!("ws://127.0.0.1:{port}").into_boxed_str());
    tokio::spawn(serve(listener));
    let root = tempfile::tempdir().expect("a scratch root");

    // The first run: BTC from the watchlist, recorded, then stopped cleanly.
    let (first_declared, _) =
        one_run(root.path(), url, &["BTC"], false, Duration::from_secs(3)).await;
    assert_eq!(
        first_declared, 0,
        "a first-ever start publishes no restart gap"
    );
    assert!(
        recorded_gaps(root.path()).is_empty(),
        "nothing lost in the first run"
    );

    // Down for a second; ETH is added to the watchlist meanwhile.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let (second_declared, emitted) = one_run(
        root.path(),
        url,
        &["BTC", "ETH"],
        false,
        Duration::from_secs(3),
    )
    .await;
    assert_eq!(
        second_declared, 0,
        "no instrument is declared: the start has none to gap"
    );

    let recorded = recorded_gaps(root.path());
    let btc: Vec<_> = recorded.iter().filter(|g| g.0 == "BTC").collect();
    assert!(
        btc.iter().any(|g| g.1 == GapCause::Downtime.as_str()),
        "BTC, followed before the restart, has its downtime in the record: {recorded:?}"
    );
    let (_, _, from, to) = btc
        .iter()
        .find(|g| g.1 == GapCause::Downtime.as_str())
        .unwrap();
    assert!(
        to - from >= 1_000_000,
        "the gap spans the second capture was down: {from}..{to}"
    );
    assert!(
        recorded.iter().all(|g| g.0 != "ETH"),
        "ETH, added while capture was down, starts at its add: {recorded:?}"
    );
    assert!(
        emitted.iter().any(|(t, g)| t == "BTC"
            && g.cause == GapCause::Downtime
            && g.series == Series::Quotes),
        "and it was published as well as recorded: {emitted:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_watchlist_read_after_the_start_leaves_no_unmarked_time_before_the_handover() {
    // The shape of 2026-12-01 22:09: the watchlist answered after the start,
    // so the pairs joined through a handover. The restart gap ran to the
    // start; the time from the start to the handover's subscription must be a
    // gap too, not coverage the takeover claimed.
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a local port");
    let port = listener.local_addr().expect("bound").port();
    let url: &'static str = Box::leak(format!("ws://127.0.0.1:{port}").into_boxed_str());
    tokio::spawn(serve(listener));
    let root = tempfile::tempdir().expect("a scratch root");

    one_run(root.path(), url, &["BTC"], false, Duration::from_secs(3)).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    one_run(root.path(), url, &["BTC"], true, Duration::from_secs(6)).await;

    let mut btc: Vec<_> = recorded_gaps(root.path())
        .into_iter()
        .filter(|g| g.0 == "BTC")
        .collect();
    btc.sort_by_key(|g| g.2);
    assert!(btc.len() >= 2, "the restart gap and its tail: {btc:?}");
    let (restart, tail) = (&btc[0], &btc[1]);
    assert_eq!(restart.1, GapCause::Downtime.as_str());
    assert_eq!(
        tail.2, restart.3,
        "the tail starts where the restart gap ends: {btc:?}"
    );
    assert!(
        tail.3 - tail.2 >= 1_000_000,
        "the tail runs to the handover's subscription, a second or more after the start: {btc:?}"
    );
}
