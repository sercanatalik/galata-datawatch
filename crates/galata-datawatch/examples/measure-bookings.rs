//! **What does the record hold that a booking must state?** The measurements
//! `add-normalized-trade-model` asks for before anything is converted (tasks
//! 1.1 to 1.3). Run it where the record is.
//!
//! ```text
//! # Tasks 1.2 and 1.3: the recorded history. No credential, no request.
//! cargo run --release --example measure-bookings --features derive-xyz -- \
//!     history <the ledger's tape> <the tape>
//!
//! # Task 1.1: Derive's option settlements, signed with the ledger's key.
//! gv run --only GALATA_LEDGER_DERIVE_WALLET,GALATA_LEDGER_DERIVE_SESSION_KEY -- \
//!     cargo run --release --example measure-bookings --features derive-xyz -- \
//!     settlements
//! ```
//!
//! **It only reads.** `history` opens Parquet files; `settlements` calls four
//! of Derive's read methods. Nothing is written, placed or moved.
//!
//! **It prints no address, account, instrument, identifier or amount**: field
//! names, kinds, products, currencies, counts, ratios, expiry dates and
//! verdicts. So its output can go into `design/measured.md` as it is. A venue's
//! error is told by its method, status and code.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use arrow::array::Array;
use arrow::record_batch::RecordBatch;
use arrow::util::display::array_value_to_string;
use galata_datawatch::adapters::derive_xyz::private::{self, PrivateClient};
use galata_datawatch::adapters::derive_xyz::sign::SessionKey;
use galata_datawatch::adapters::derive_xyz::{Market, OptionName, Right};
use galata_datawatch::config::Secret;
use galata_datawatch::ledger::accounts::utc;
use galata_datawatch::ledger::project;
use galata_wire::{Kind, Num};
use serde_json::Value;

type Failure = Box<dyn std::error::Error>;

const USAGE: &str = "usage: measure-bookings history <the ledger's tape> <the tape>\n       \
                     measure-bookings settlements";
const SETTLEMENTS: &str = "private/get_option_settlement_history";
const WALLET_VAR: &str = "GALATA_LEDGER_DERIVE_WALLET";
const KEY_VAR: &str = "GALATA_LEDGER_DERIVE_SESSION_KEY";
/// How far back the trades compared with the settlements are asked for.
const TRADE_DAYS: i64 = 365;
/// Between requests, as every earlier probe of this venue waited.
const PAUSE: std::time::Duration = std::time::Duration::from_millis(400);

#[tokio::main]
async fn main() -> Result<(), Failure> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let lines = match args.as_slice() {
        ["history", ledger, tape] => history(Path::new(ledger), Path::new(tape))?,
        ["settlements"] => {
            // Named, never shown: a missing variable's message is its name.
            let read = |name: &str| std::env::var(name).map_err(|_| format!("{name} is not set"));
            let wallet = Secret::new(read(WALLET_VAR)?);
            let key = SessionKey::from_secret(&Secret::new(read(KEY_VAR)?))
                .map_err(|_| format!("{KEY_VAR} is not a session key"))?;
            let client = venue(Market::Mainnet.rest_url());
            settlements(&client, &key, &wallet, now_micros()).await?
        }
        _ => return Err(USAGE.into()),
    };
    for line in lines {
        println!("{line}");
    }
    Ok(())
}

/// A client, with the TLS provider the binaries install at boot. Installing it
/// twice is refused and ignored.
fn venue(rest_url: &str) -> PrivateClient {
    let _ = rustls::crypto::ring::default_provider().install_default();
    PrivateClient::new(rest_url)
}

fn now_micros() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_micros() as i64)
}

fn verdict(ok: bool) -> &'static str {
    if ok { "PASS" } else { "FAIL" }
}

// ---- 1.2 and 1.3: the recorded history --------------------------------------

/// A batch read by column name, as text: a measurement, not a hot path.
struct Table(RecordBatch);

impl Table {
    fn rows(&self) -> usize {
        self.0.num_rows()
    }

    fn text(&self, name: &str, row: usize) -> Option<String> {
        let column = self.0.column_by_name(name)?;
        if column.is_null(row) {
            return None;
        }
        array_value_to_string(column, row)
            .ok()
            .filter(|s| !s.is_empty())
    }

    fn num(&self, name: &str, row: usize) -> Option<Num> {
        self.text(name, row)?.parse().ok()
    }
}

/// `<name>=<value>` directories under `root`, by value.
fn parts(root: &Path, name: &str) -> Result<Vec<String>, Failure> {
    let mut out = Vec::new();
    for entry in std::fs::read_dir(root)? {
        let entry = entry?.file_name();
        if let Some(value) = entry.to_str().and_then(|e| e.strip_prefix(name)) {
            out.push(value.to_string());
        }
    }
    out.sort();
    Ok(out)
}

fn parquet_under(root: &Path, out: &mut Vec<PathBuf>) -> std::io::Result<()> {
    if !root.is_dir() {
        return Ok(());
    }
    for entry in std::fs::read_dir(root)? {
        let path = entry?.path();
        if path.is_dir() {
            parquet_under(&path, out)?;
        } else if path.extension().is_some_and(|e| e == "parquet") {
            out.push(path);
        }
    }
    Ok(())
}

/// A dex, and the contract type stated there.
type Stated = (Option<String>, String);

/// Every product the reference data ever stated for a venue's instrument.
#[derive(Default)]
struct Reference {
    /// By venue and ticker: each dex and contract type stated.
    held: BTreeMap<(String, String), BTreeSet<Stated>>,
    /// Options stated without a strike, a right or an expiry.
    options_incomplete: BTreeSet<(String, String)>,
}

impl Reference {
    fn read(tape: &Path) -> Result<Reference, Failure> {
        let mut files = Vec::new();
        parquet_under(&tape.join("kind=instruments"), &mut files)?;
        let mut out = Reference::default();
        for file in files {
            for batch in galata_segments::read_segment(&file)? {
                let t = Table(batch);
                for r in 0..t.rows() {
                    let (Some(venue), Some(ticker), Some(kind)) = (
                        t.text("venue", r),
                        t.text("ticker", r),
                        t.text("contract_type", r),
                    ) else {
                        continue;
                    };
                    let key = (venue, ticker);
                    if kind == "option"
                        && ["strike", "right", "expiry_micros"]
                            .iter()
                            .any(|f| t.text(f, r).is_none())
                    {
                        out.options_incomplete.insert(key.clone());
                    }
                    out.held
                        .entry(key)
                        .or_default()
                        .insert((t.text("dex", r), kind));
                }
            }
        }
        Ok(out)
    }

    /// The product stated for a row's instrument, or why none can be told.
    fn product(&self, venue: &str, dex: Option<&str>, name: Option<&str>) -> String {
        let Some(name) = name else {
            return "no instrument named".into();
        };
        let Some(stated) = self.held.get(&(venue.to_string(), name.to_string())) else {
            let shape = if name.starts_with('@') || name.contains('/') {
                "a spot pair"
            } else if OptionName::parse(name).is_ok() {
                "an option"
            } else {
                "other"
            };
            return format!("NO REFERENCE ({shape} by its name)");
        };
        let of = |dex: Option<&str>| -> BTreeSet<&str> {
            stated
                .iter()
                .filter(|(d, _)| d.as_deref() == dex)
                .map(|(_, kind)| kind.as_str())
                .collect()
        };
        let exact = of(dex);
        // Rows from before the reference stated a dex name none.
        let (kinds, note) = if !exact.is_empty() {
            (exact, "")
        } else if dex.is_some() && !of(None).is_empty() {
            (of(None), ", its dex not stated")
        } else {
            return "NO REFERENCE (listed on another dex)".into();
        };
        let kinds: Vec<&str> = kinds.into_iter().collect();
        if kinds.len() > 1 {
            return format!("AMBIGUOUS ({}{note})", kinds.join(", "));
        }
        format!("{}{note}", kinds[0])
    }
}

/// Implied multipliers of one venue's product.
#[derive(Default)]
struct Implied {
    tested: usize,
    untested: usize,
    near_one: usize,
    least: Option<Num>,
    most: Option<Num>,
}

impl Implied {
    /// `value` is what the venue recorded, `plain` the same at a multiplier
    /// of one. A row that states too little is counted and not judged.
    fn take(&mut self, value: Option<Num>, plain: Option<Num>) {
        let ratio = value
            .zip(plain)
            .filter(|(_, p)| !p.is_zero())
            .and_then(|(v, p)| v.checked_div(p));
        let Some(ratio) = ratio else {
            self.untested += 1;
            return;
        };
        self.tested += 1;
        // One in a hundred: the venue rounds the prices it states.
        if (ratio - Num::ONE).abs() <= Num::new(1, 2) {
            self.near_one += 1;
        }
        self.least = Some(self.least.map_or(ratio, |l| l.min(ratio)));
        self.most = Some(self.most.map_or(ratio, |m| m.max(ratio)));
    }

    fn line(&self, what: &str) -> String {
        let show = |n: Option<Num>| n.map_or("-".into(), |n| n.round_dp(4).to_string());
        let said = if self.tested == 0 {
            "NOT TESTED"
        } else {
            verdict(self.near_one == self.tested)
        };
        format!(
            "  {said}  {what}: {} of {} rows imply one; the ratios run {} to {}; {} rows state too little",
            self.near_one,
            self.tested,
            show(self.least),
            show(self.most),
            self.untested
        )
    }
}

/// The kinds a booking is made from.
const EVENTS: [Kind; 6] = [
    Kind::Fills,
    Kind::FillRevisions,
    Kind::FundingPayments,
    Kind::LedgerUpdates,
    Kind::Liquidations,
    Kind::OptionSettlements,
];

fn history(ledger: &Path, tape: &Path) -> Result<Vec<String>, Failure> {
    let reference = Reference::read(tape)?;
    let mut out = vec![format!(
        "reference data: {} instruments, {} options missing a strike, right or expiry",
        reference.held.len(),
        reference.options_incomplete.len()
    )];
    let mut groups: BTreeMap<(String, &'static str, String, String), usize> = BTreeMap::new();
    let mut read: BTreeMap<&'static str, usize> = BTreeMap::new();
    let mut unread: BTreeMap<&'static str, usize> = BTreeMap::new();
    let mut repeated: BTreeMap<(String, &'static str), (usize, usize)> = BTreeMap::new();
    let mut untimed: BTreeMap<(String, &'static str), usize> = BTreeMap::new();
    let mut implied: BTreeMap<String, Implied> = BTreeMap::new();
    let mut shared: BTreeMap<String, Shared> = BTreeMap::new();
    let mut spot = Spot::default();
    let mut accounts = 0;

    for venue in parts(ledger, "venue=")? {
        for account in parts(&ledger.join(format!("venue={venue}")), "account=")? {
            accounts += 1;
            let table = |kind: Kind| -> Result<Option<Table>, Failure> {
                Ok(project::read(ledger, &venue, &account, kind)?.map(Table))
            };
            for kind in EVENTS {
                let Some(t) = table(kind)? else {
                    *unread.entry(kind.as_str()).or_default() += 1;
                    continue;
                };
                let mut keys: BTreeSet<Vec<Option<String>>> = BTreeSet::new();
                for r in 0..t.rows() {
                    let listed = t
                        .text("instrument_venue", r)
                        .unwrap_or_else(|| venue.clone());
                    let product = || {
                        let dex = t.text("dex", r);
                        let name = t.text("ticker", r);
                        reference.product(&listed, dex.as_deref(), name.as_deref())
                    };
                    let field = |f: &str| t.text(f, r).unwrap_or_else(|| "not stated".into());
                    let fee = || match (t.text("fee", r), t.text("fee_token", r)) {
                        (None, _) => "fee not stated".to_string(),
                        (Some(_), None) => "fee in a currency not stated".to_string(),
                        (Some(_), Some(token)) => format!("fee in {token}"),
                    };
                    // What each row is, and what would identify it.
                    let (product, detail, key) = match kind {
                        Kind::Fills => (
                            product(),
                            format!(
                                "{}, {}{}",
                                t.text("fill_model", r).unwrap_or_else(|| "venue".into()),
                                fee(),
                                if t.text("builder_fee", r).is_some() {
                                    ", builder fee stated"
                                } else {
                                    ""
                                }
                            ),
                            vec!["trade_id", "order_id"],
                        ),
                        Kind::FundingPayments => {
                            (product(), String::new(), vec!["dex", "ticker", "at_micros"])
                        }
                        Kind::LedgerUpdates => (
                            field("update_kind"),
                            format!(
                                "effect known {}, direction {}, {}",
                                field("effect_known"),
                                field("direction"),
                                if t.text("fee", r).is_some() {
                                    "fee stated"
                                } else {
                                    "fee not stated"
                                }
                            ),
                            vec![
                                "at_micros",
                                "update_kind",
                                "dex",
                                "effect_usdc",
                                "token",
                                "amount",
                                "direction",
                                "counterparty",
                            ],
                        ),
                        _ => (
                            field("phase"),
                            format!("method {}, entry {}", field("method"), field("entry")),
                            vec!["phase", "id", "entry", "dex", "ticker"],
                        ),
                    };
                    *groups
                        .entry((venue.clone(), kind.as_str(), product, detail))
                        .or_default() += 1;
                    if t.text("at_micros", r).is_none() {
                        *untimed.entry((venue.clone(), kind.as_str())).or_default() += 1;
                    }
                    keys.insert(key.iter().map(|f| t.text(f, r)).collect());
                }
                *read.entry(kind.as_str()).or_default() += t.rows();
                let seen = repeated.entry((venue.clone(), kind.as_str())).or_default();
                seen.0 += t.rows();
                seen.1 += keys.len();
            }

            if let Some(t) = table(Kind::FundingPayments)? {
                shared.entry(venue.clone()).or_default().take(&t);
            }
            if let Some(t) = table(Kind::Fills)? {
                spot.take(&t);
            }

            // 1.3: value less unrealised P&L is quantity × entry × multiplier,
            // so no mark is needed and none is assumed.
            if let Some(t) = table(Kind::Positions)? {
                for r in 0..t.rows() {
                    let listed = t
                        .text("instrument_venue", r)
                        .unwrap_or_else(|| venue.clone());
                    let (dex, name) = (t.text("dex", r), t.text("ticker", r));
                    let product = reference.product(&listed, dex.as_deref(), name.as_deref());
                    let size = t.num("size", r);
                    let value = size
                        .zip(t.num("position_value", r))
                        .zip(t.num("unrealised_pnl", r))
                        .map(|((s, v), u)| if s < Num::ZERO { -v - u } else { v - u });
                    let plain = size
                        .zip(t.num("entry_price", r))
                        .and_then(|(s, e)| s.checked_mul(e));
                    implied
                        .entry(format!(
                            "{venue} on {listed}, {product}, value less unrealised"
                        ))
                        .or_default()
                        .take(value, plain);
                }
            }
            for (kind, of) in [
                (Kind::PositionState, "instrument_type"),
                (Kind::Collateral, "asset_type"),
            ] {
                let Some(t) = table(kind)? else { continue };
                for r in 0..t.rows() {
                    let what = t.text(of, r).unwrap_or_else(|| "type not stated".into());
                    let plain = t
                        .num("amount", r)
                        .zip(t.num("mark_price", r))
                        .and_then(|(a, m)| a.checked_mul(m));
                    implied
                        .entry(format!("{venue}, {what}, marked value"))
                        .or_default()
                        .take(t.num("mark_value", r), plain);
                    if kind != Kind::PositionState {
                        continue;
                    }
                    let moved = t
                        .num("mark_price", r)
                        .zip(t.num("average_price", r))
                        .zip(t.num("amount", r))
                        .and_then(|((m, a), q)| (m - a).checked_mul(q));
                    implied
                        .entry(format!("{venue}, {what}, unrealised P&L"))
                        .or_default()
                        .take(t.num("unrealised_pnl", r), moved);
                    implied
                        .entry(format!("{venue}, {what}, marked value over unrealised P&L"))
                        .or_default()
                        .take(t.num("mark_value", r), t.num("unrealised_pnl", r));
                }
            }
        }
    }

    out.push(format!("accounts read: {accounts}"));
    out.push("1.2 rows by venue | kind | product | detail".into());
    let mut grouped: BTreeMap<&str, usize> = BTreeMap::new();
    let mut without = 0;
    for ((venue, kind, product, detail), rows) in &groups {
        out.push(format!(
            "  {rows:>8}  {venue} | {kind} | {product} | {detail}"
        ));
        *grouped.entry(kind).or_default() += rows;
        if product.starts_with("NO REFERENCE") || product.starts_with("AMBIGUOUS") {
            without += rows;
        }
    }
    for (kind, rows) in &read {
        let counted = grouped.get(kind).copied().unwrap_or_default();
        out.push(format!(
            "  {}  {kind}: {counted} rows listed of {rows} read",
            verdict(counted == *rows)
        ));
    }
    out.push(format!(
        "  rows whose product the reference data does not settle: {without}"
    ));
    for (kind, n) in &unread {
        out.push(format!(
            "  {kind}: no file was ever written for {n} accounts"
        ));
    }
    for ((venue, kind), n) in &untimed {
        out.push(format!("  {venue} {kind}: {n} rows state no venue time"));
    }
    out.push("identity: rows against distinct booking ids, account by account".into());
    for ((venue, kind), (rows, ids)) in &repeated {
        out.push(format!(
            "  {}  {venue} {kind}: {rows} rows, {ids} ids",
            verdict(rows == ids)
        ));
    }
    out.extend(shared.iter().map(|(venue, s)| s.line(venue)));
    out.push("1.3 the multiplier each recorded value implies".into());
    out.extend(implied.iter().map(|(what, i)| i.line(what)));
    out.push(format!(
        "  spot fills that end, in tokens, where another starts: {} of {}",
        spot.chained, spot.fills
    ));
    out.push(
        spot.rates
            .line("spot, a sale's fee rate over a buy's, last of each"),
    );
    Ok(out)
}

/// Payments one instrument received at one venue time.
#[derive(Default)]
struct Shared {
    groups: usize,
    largest: usize,
    all_equal: usize,
    signs_differ: usize,
    receipts_differ: usize,
}

impl Shared {
    fn take(&mut self, t: &Table) {
        let mut by_key: BTreeMap<Vec<Option<String>>, Vec<usize>> = BTreeMap::new();
        for r in 0..t.rows() {
            let key = ["dex", "ticker", "at_micros"].map(|f| t.text(f, r));
            by_key.entry(key.to_vec()).or_default().push(r);
        }
        for rows in by_key.values().filter(|rows| rows.len() > 1) {
            let paid: BTreeSet<Num> = rows.iter().filter_map(|r| t.num("usdc", *r)).collect();
            let heard: BTreeSet<_> = rows.iter().map(|r| t.text("recv_micros", *r)).collect();
            self.groups += 1;
            self.largest = self.largest.max(rows.len());
            self.all_equal += usize::from(paid.len() == 1);
            self.signs_differ += usize::from(
                paid.iter().any(|n| *n < Num::ZERO) && paid.iter().any(|n| *n > Num::ZERO),
            );
            self.receipts_differ += usize::from(heard.len() > 1);
        }
    }

    fn line(&self, venue: &str) -> String {
        format!(
            "  {venue} funding sharing an instrument and time: {} groups, at most {} rows; all amounts equal in {}, signs differ in {}, received apart in {}",
            self.groups, self.largest, self.all_equal, self.signs_differ, self.receipts_differ
        )
    }
}

/// Whether a spot quantity is in tokens, at one a unit.
#[derive(Default)]
struct Spot {
    fills: usize,
    chained: usize,
    rates: Implied,
}

impl Spot {
    /// One account's fills. Two checks, neither needing a price of our own:
    ///
    /// - a fill's end, its start and size less a fee taken in the token, is
    ///   where another fill starts. Matched as a set, since fills of one
    ///   moment state no order; the last fill, and one before a transfer,
    ///   have no successor;
    /// - a sale's fee is a share of price × size, a buy's a share of its size.
    ///   Both are the venue's rate, so their ratio is the multiplier.
    fn take(&mut self, fills: &Table) {
        let mut by_market: BTreeMap<String, Vec<usize>> = BTreeMap::new();
        for r in 0..fills.rows() {
            if let Some(m) = fills
                .text("ticker", r)
                .filter(|m| m.starts_with('@') || m.contains('/'))
            {
                by_market.entry(m).or_default().push(r);
            }
        }
        for rows in by_market.values() {
            let bought = |r: usize| fills.text("side", r).as_deref() == Some("bid");
            let starts: BTreeSet<Num> = rows
                .iter()
                .filter_map(|r| fills.num("start_position", *r))
                .collect();
            let mut rates: BTreeMap<(bool, Option<String>), Num> = BTreeMap::new();
            for &r in rows {
                let (Some(size), Some(price), Some(fee)) = (
                    fills.num("size", r),
                    fills.num("price", r),
                    fills.num("fee", r),
                ) else {
                    continue;
                };
                let buy = bought(r);
                let (signed, of) = if buy {
                    (size - fee, size)
                } else {
                    (-size, size * price)
                };
                if let Some(rate) = fee.checked_div(of) {
                    rates.insert((buy, fills.text("crossed", r)), rate);
                }
                self.fills += 1;
                self.chained += usize::from(
                    fills
                        .num("start_position", r)
                        .is_some_and(|s| starts.contains(&(s + signed))),
                );
            }
            for ((buy, crossed), rate) in &rates {
                if !buy {
                    self.rates
                        .take(Some(*rate), rates.get(&(true, crossed.clone())).copied());
                }
            }
        }
    }
}

// ---- 1.1: Derive's option settlements ----------------------------------------

fn text(v: &Value, field: &str) -> Option<String> {
    match v.get(field)? {
        Value::String(s) if !s.is_empty() => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

fn num(v: &Value, field: &str) -> Option<Num> {
    text(v, field)?.parse().ok()
}

/// Each field of a list's objects: its JSON types, and how often it is null.
fn fields(rows: &[Value]) -> Vec<String> {
    let mut seen: BTreeMap<&str, (BTreeSet<&str>, usize, usize)> = BTreeMap::new();
    for (name, value) in rows.iter().filter_map(Value::as_object).flatten() {
        let (types, stated, null) = seen.entry(name).or_default();
        match value {
            Value::Null => *null += 1,
            other => {
                *stated += 1;
                types.insert(match other {
                    Value::String(_) => "string",
                    Value::Number(_) => "number",
                    Value::Bool(_) => "bool",
                    Value::Array(_) => "list",
                    _ => "object",
                });
            }
        }
    }
    seen.into_iter()
        .map(|(name, (types, stated, null))| {
            let types: Vec<&str> = types.into_iter().collect();
            format!(
                "  {name}: {}; stated {stated}, null {null}",
                types.join(" or ")
            )
        })
        .collect()
}

/// `(subaccount, instrument, expiry)`: what one settlement is taken to be.
fn settled_key(s: &Value) -> Option<(String, String, i64)> {
    Some((
        text(s, "subaccount_id")?,
        text(s, "instrument_name")?,
        s.get("expiry")?.as_i64()?,
    ))
}

/// What the settlements say of themselves. Prints no figure.
fn judge(rows: &[Value], trades: &[Value], now_secs: i64) -> Vec<String> {
    let mut out = vec![format!("settlements: {}", rows.len())];
    if rows.is_empty() {
        out.push("  NOT TESTED  the wallet has none, so nothing below could be checked".into());
        return out;
    }
    out.extend(fields(rows));
    let named = [
        "subaccount_id",
        "instrument_name",
        "expiry",
        "amount",
        "settlement_price",
        "settlement_value",
    ];
    for field in named {
        let all = rows
            .iter()
            .all(|r| r.get(field).is_some_and(|v| !v.is_null()));
        out.push(format!(
            "  {}  every settlement states {field}",
            verdict(all)
        ));
    }
    let keys: Vec<_> = rows.iter().filter_map(settled_key).collect();
    let distinct: BTreeSet<_> = keys.iter().cloned().collect();
    out.push(format!(
        "  {}  subaccount, instrument and expiry identify one settlement",
        verdict(keys.len() == rows.len() && distinct.len() == rows.len())
    ));
    let day = |secs: Option<i64>| {
        secs.map_or("-".to_string(), |s| {
            utc(s.saturating_mul(1_000_000)).chars().take(10).collect()
        })
    };
    out.push(format!(
        "  expiries from {} to {}",
        day(keys.iter().map(|k| k.2).min()),
        day(keys.iter().map(|k| k.2).max())
    ));

    // Which price is stated: the underlying's, or what the option paid.
    let (mut judged, mut underlying, mut paid) = (0, 0, 0);
    for row in rows {
        let option = text(row, "instrument_name").and_then(|n| OptionName::parse(&n).ok());
        let (Some(option), Some(amount), Some(price), Some(value)) = (
            option,
            num(row, "amount"),
            num(row, "settlement_price"),
            num(row, "settlement_value"),
        ) else {
            continue;
        };
        let intrinsic = match option.right {
            Right::Call => price - option.strike,
            Right::Put => option.strike - price,
        }
        .max(Num::ZERO);
        let near = |plain: Num| {
            amount
                .checked_mul(plain)
                .is_some_and(|v| (v - value).abs() <= Num::new(1, 2))
        };
        judged += 1;
        underlying += usize::from(near(intrinsic));
        paid += usize::from(near(price));
    }
    out.push(format!(
        "  value = amount × intrinsic, the price being the underlying's: {underlying} of {judged}"
    ));
    out.push(format!(
        "  value = amount × price, the price being the option's: {paid} of {judged}"
    ));

    // Retention: an option traded, expired and not closed should be settled.
    let mut net: BTreeMap<(String, String), Num> = BTreeMap::new();
    for t in trades {
        let (Some(sub), Some(name), Some(amount)) = (
            text(t, "subaccount_id"),
            text(t, "instrument_name"),
            num(t, "trade_amount"),
        ) else {
            continue;
        };
        let sold = text(t, "direction").as_deref() == Some("sell");
        *net.entry((sub, name)).or_default() += if sold { -amount } else { amount };
    }
    let settled: BTreeSet<(&String, &String)> = keys.iter().map(|(s, n, _)| (s, n)).collect();
    // The name states the day only, so one that expires today is left out.
    let today: String = day(Some(now_secs)).replace('-', "");
    let expected: Vec<_> = net
        .iter()
        .filter(|((_, name), size)| {
            !size.is_zero() && OptionName::parse(name).is_ok_and(|o| o.date < today)
        })
        .collect();
    let missing = expected
        .iter()
        .filter(|((sub, name), _)| !settled.contains(&(sub, name)))
        .count();
    out.push(format!(
        "  {}  options traded in the last {TRADE_DAYS} days and held past expiry: {}, without a settlement: {missing}",
        if expected.is_empty() { "NOT TESTED" } else { verdict(missing == 0) },
        expected.len()
    ));
    out
}

/// The list a history answers under `result`, and the other names beside it.
fn listed(bytes: &[u8], list: &str) -> Result<(Vec<Value>, Vec<String>), Failure> {
    let answer: Value =
        serde_json::from_slice(bytes).map_err(|_| format!("the {list} answer is not JSON"))?;
    let result = answer["result"]
        .as_object()
        .ok_or_else(|| format!("the {list} answer has no result"))?;
    let rows = result
        .get(list)
        .and_then(Value::as_array)
        .ok_or_else(|| format!("the answer holds no {list}"))?;
    let beside = result.keys().filter(|k| *k != list).cloned().collect();
    Ok((rows.clone(), beside))
}

async fn settlements(
    client: &PrivateClient,
    key: &SessionKey,
    wallet: &Secret,
    now: i64,
) -> Result<Vec<String>, Failure> {
    let mut out = vec![format!("{SETTLEMENTS}, read {}", utc(now))];

    let answer: Value = serde_json::from_slice(&client.session_keys(key, wallet, now).await?)
        .map_err(|_| "the session keys answer is not JSON")?;
    let address = key.address();
    let own = answer["result"]["public_session_keys"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|k| text(k, "public_session_key").is_some_and(|a| a.eq_ignore_ascii_case(&address)));
    match own {
        Some(k) => out.push(format!(
            "the key's scopes: protocol {}, off-chain {}",
            k["protocol_scopes"], k["offchain_scopes"]
        )),
        None => out.push("the key's scopes: its own entry was not found".into()),
    }
    tokio::time::sleep(PAUSE).await;

    let settled = || client.history(SETTLEMENTS, key, wallet, now, serde_json::Map::new());
    let (rows, beside) = listed(&settled().await?, "settlements")?;
    out.push("  PASS  the key may read it".into());
    out.push(format!("  stated beside the list: {beside:?}"));
    tokio::time::sleep(PAUSE).await;
    let (again, _) = listed(&settled().await?, "settlements")?;
    out.push(format!(
        "  {}  two reads state the same settlements",
        verdict(rows == again)
    ));

    let ask = Ask {
        client,
        key,
        wallet,
        now,
    };
    let trades = ask
        .every_page(
            private::GET_TRADE_HISTORY,
            "trades",
            ("from_timestamp", "to_timestamp"),
        )
        .await?;
    out.extend(judge(&rows, &trades, now / 1_000_000));

    let count = |f: &dyn Fn(&Value) -> bool| trades.iter().filter(|t| f(t)).count();
    let stated = |t: &Value, f: &str| t.get(f).is_some_and(|v| !v.is_null());
    out.push(format!(
        "trades in the last {TRADE_DAYS} days: {}",
        trades.len()
    ));
    out.push(format!(
        "  stating an rfq_id: {}, a quote_id: {}, a block_trade_id: {}",
        count(&|t| stated(t, "rfq_id")),
        count(&|t| stated(t, "quote_id")),
        count(&|t| stated(t, "block_trade_id"))
    ));
    out.push(format!(
        "  marked is_transfer: {}, of them with a fee or realised P&L other than zero: {}",
        count(&|t| t["is_transfer"] == true),
        count(&|t| t["is_transfer"] == true
            && ["trade_fee", "realized_pnl"]
                .iter()
                .any(|f| num(t, f).is_some_and(|n| !n.is_zero())))
    ));
    let events = ask
        .every_page(
            private::GET_FUNDING_HISTORY,
            "events",
            ("start_timestamp", "end_timestamp"),
        )
        .await?;
    out.extend(funding(&events));
    Ok(out)
}

/// Whether a payment's batch tells it from another at the same moment.
fn funding(events: &[Value]) -> Vec<String> {
    let mut out = vec![format!("funding events: {}", events.len())];
    out.extend(fields(events));
    let ids = |names: &[&str]| -> usize {
        events
            .iter()
            .map(|e| names.iter().map(|n| text(e, n)).collect::<Vec<_>>())
            .collect::<BTreeSet<_>>()
            .len()
    };
    let said = |distinct: usize| {
        if events.is_empty() {
            "NOT TESTED"
        } else {
            verdict(distinct == events.len())
        }
    };
    let at = ids(&["subaccount_id", "instrument_name", "timestamp"]);
    let batch = ids(&["subaccount_id", "instrument_name", "batch_uuid"]);
    out.push(format!(
        "  {}  subaccount, instrument and time: {at} ids",
        said(at)
    ));
    out.push(format!(
        "  {}  subaccount, instrument and batch: {batch} ids",
        said(batch)
    ));
    let mut statuses: BTreeMap<String, usize> = BTreeMap::new();
    for e in events {
        *statuses
            .entry(text(e, "batch_status").unwrap_or_else(|| "not stated".into()))
            .or_default() += 1;
    }
    out.push(format!("  batch statuses: {statuses:?}"));
    out
}

/// Who asks, and when.
struct Ask<'a> {
    client: &'a PrivateClient,
    key: &'a SessionKey,
    wallet: &'a Secret,
    now: i64,
}

impl Ask<'_> {
    /// Every page of one history over the last [`TRADE_DAYS`].
    async fn every_page(
        &self,
        method: &'static str,
        list: &str,
        (from, to): (&str, &str),
    ) -> Result<Vec<Value>, Failure> {
        let mut out = Vec::new();
        let (mut page, mut pages) = (1, 1);
        while page <= pages {
            tokio::time::sleep(PAUSE).await;
            let window = serde_json::json!({
                from: (self.now - TRADE_DAYS * 86_400_000_000) / 1_000,
                to: self.now / 1_000,
                "page": page,
                "page_size": 100,
            });
            let window = window.as_object().cloned().unwrap_or_default();
            let bytes = self
                .client
                .history(method, self.key, self.wallet, self.now, window)
                .await?;
            pages = serde_json::from_slice::<Value>(&bytes)
                .ok()
                .and_then(|a| a["result"]["pagination"]["num_pages"].as_u64())
                .unwrap_or(1);
            out.extend(listed(&bytes, list)?.0);
            page += 1;
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use galata_wire::{
        Account, Envelope, Event, Fill, FundingPayment, Position, Side, Ticker, Venue,
    };
    use serde_json::json;

    use super::*;

    const AT: i64 = 1_798_012_800_000_000;

    fn n(s: &str) -> Num {
        s.parse().unwrap()
    }

    fn row(event: Event, at: i64) -> Envelope {
        Envelope::for_account(
            Venue::new("hyperliquid").unwrap(),
            Account::new("secretalias").unwrap(),
            Some(at),
            at + 1,
            event,
        )
    }

    fn fill(market: &str, trade_id: &str, fee_token: Option<&str>) -> Event {
        Event::Fill(Fill {
            instrument_venue: None,
            dex: None,
            market: market.into(),
            side: Side::Bid,
            price: n("90000"),
            size: n("0.1234"),
            start_position: None,
            direction: None,
            closed_pnl: None,
            fee: fee_token.map(|_| n("1")),
            fee_token: fee_token.map(str::to_string),
            builder_fee: None,
            crossed: None,
            order_id: "777001".into(),
            trade_id: trade_id.into(),
            twap_id: None,
            liquidated: None,
            fill_model: None,
            package: None,
            is_transfer: None,
        })
    }

    /// A short of 2 at 100 marked at 90, whose value is stated at `times`
    /// the multiplier of one.
    fn position(times: i64) -> Event {
        Event::Position(Position {
            instrument_venue: None,
            dex: None,
            ticker: Ticker::new("BTC").unwrap(),
            size: n("-2"),
            entry_price: Some(n("100")),
            mark: None,
            position_value: Some(n("180") * Num::from(times)),
            unrealised_pnl: Some(n("20") * Num::from(times)),
            return_on_equity: None,
            liquidation_price: None,
            leverage: None,
            leverage_type: None,
            max_leverage: None,
            margin_used: None,
            funding_all_time: None,
            funding_since_open: None,
            funding_since_change: None,
        })
    }

    fn measured(rows: &[Envelope]) -> String {
        use std::os::unix::fs::PermissionsExt;
        let ledger = tempfile::tempdir().unwrap();
        std::fs::set_permissions(ledger.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        project::write(ledger.path(), "hyperliquid", "secretalias", rows).unwrap();
        let tape = tempfile::tempdir().unwrap();
        history(ledger.path(), tape.path()).unwrap().join("\n")
    }

    #[test]
    fn every_row_is_listed_and_nothing_private_is() {
        let out = measured(&[
            row(fill("BTC", "555001", Some("USDC")), AT),
            row(fill("@107", "555002", None), AT + 1),
            row(
                Event::FundingPayment(FundingPayment {
                    dex: None,
                    ticker: Ticker::new("BTC").unwrap(),
                    usdc: n("-1.5"),
                    size: None,
                    rate: None,
                    samples: None,
                }),
                AT,
            ),
            row(position(1), AT),
        ]);
        assert!(
            out.contains("PASS  fills: 2 rows listed of 2 read"),
            "{out}"
        );
        assert!(out.contains("NO REFERENCE (a spot pair by its name) | venue, fee not stated"));
        assert!(out.contains("does not settle: 3"), "{out}");
        assert!(out.contains("1 of 1 rows imply one"), "{out}");
        for private in [
            "secretalias",
            "@107",
            "BTC",
            "777001",
            "555001",
            "90000",
            "0.1234",
        ] {
            assert!(!out.contains(private), "{private} in\n{out}");
        }
    }

    #[test]
    fn a_shared_identity_and_a_multiplier_that_is_not_one_both_fail() {
        let out = measured(&[
            row(fill("BTC", "1", None), AT),
            row(fill("BTC", "1", None), AT + 5),
            row(position(10), AT),
        ]);
        assert!(
            out.contains("FAIL  hyperliquid fills: 2 rows, 1 ids"),
            "{out}"
        );
        assert!(out.contains("run 10 to 10"), "{out}");
        assert!(out.contains("0 of 1 rows imply one"), "{out}");
    }

    fn settled(name: &str, amount: &str, price: &str, value: &str) -> Value {
        json!({"subaccount_id": 1001, "instrument_name": name, "expiry": 1_798_012_800,
               "amount": amount, "settlement_price": price, "settlement_value": value,
               "option_settlement_pnl": null, "option_settlement_pnl_excl_fees": "3"})
    }

    fn traded(name: &str) -> Value {
        json!({"subaccount_id": 1001, "instrument_name": name, "direction": "sell",
               "trade_amount": "2", "is_transfer": false, "rfq_id": null})
    }

    #[test]
    fn a_settlement_is_told_by_its_intrinsic_and_a_missing_one_is_counted() {
        let rows = [
            settled("BTC-20261223-45000-C", "2", "47293.5", "4587"),
            settled("BTC-20261223-45000-P", "-2", "47293.5", "0"),
        ];
        let trades = [
            traded("BTC-20261223-45000-C"),
            traded("BTC-20261222-40000-P"),
            traded("BTC-20270326-40000-P"),
        ];
        let out = judge(&rows, &trades, 1_798_099_200).join("\n");
        assert!(out.contains("the underlying's: 2 of 2"), "{out}");
        assert!(out.contains("the option's: 0 of 2"), "{out}");
        assert!(
            out.contains("FAIL  options traded in the last 365 days and held past expiry: 2, without a settlement: 1"),
            "{out}"
        );
        assert!(
            out.contains("expiries from 2026-12-23 to 2026-12-23"),
            "{out}"
        );
        for private in ["1001", "45000", "47293", "4587"] {
            assert!(!out.contains(private), "{private} in\n{out}");
        }
        let twice = [rows[0].clone(), rows[0].clone()];
        assert!(
            judge(&twice, &[], 0)
                .join("\n")
                .contains("FAIL  subaccount, instrument and expiry")
        );
    }

    /// The whole conversation, against a stand-in for the venue.
    #[tokio::test]
    async fn the_venue_is_only_read_and_its_answers_are_not_shown() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let served = tokio::spawn(async move {
            let mut asked = Vec::new();
            for _ in 0..5 {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                let mut piece = [0; 4096];
                while !request.ends_with(b"}") {
                    let n = socket.read(&mut piece).await.unwrap();
                    assert!(n > 0, "a whole request");
                    request.extend_from_slice(&piece[..n]);
                }
                let request = String::from_utf8(request).unwrap();
                let method = request.split(' ').nth(1).unwrap().to_string();
                let result = match method.as_str() {
                    "/private/session_keys" => json!({"public_session_keys": [
                        {"public_session_key": "0x2c7536e3605d9c16a7a3d7b1898e529396a65c23",
                         "protocol_scopes": ["trade:all"], "offchain_scopes": []}]}),
                    "/private/get_option_settlement_history" => json!({"settlements": [
                        settled("BTC-20261223-45000-C", "2", "47293.5", "4587")]}),
                    "/private/get_funding_history" => json!({"events": [
                        {"subaccount_id": 1001, "instrument_name": "BTC-PERP", "timestamp": 5,
                         "batch_uuid": "b-771", "batch_status": "Settled", "funding": "3.25"},
                        {"subaccount_id": 1001, "instrument_name": "BTC-PERP", "timestamp": 5,
                         "batch_uuid": "b-772", "batch_status": "Settled", "funding": "3.5"}],
                        "pagination": {"count": 2, "num_pages": 1}}),
                    _ => json!({"trades": [traded("BTC-20261223-45000-C")],
                                "pagination": {"count": 1, "num_pages": 1}}),
                };
                let body = json!({ "id": "x", "result": result }).to_string();
                let answer = format!(
                    "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                socket.write_all(answer.as_bytes()).await.unwrap();
                asked.push(method);
            }
            asked
        });
        // The published throwaway key of the signer's own tests.
        let key = SessionKey::from_secret(&Secret::new(
            "0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318",
        ))
        .unwrap();
        let wallet = "0x0003000300030003000300030003000300030003";
        let client = venue(&url);
        let out = settlements(&client, &key, &Secret::new(wallet), 1_798_099_200_000_000)
            .await
            .unwrap()
            .join("\n");
        assert_eq!(
            served.await.unwrap(),
            [
                "/private/session_keys",
                "/private/get_option_settlement_history",
                "/private/get_option_settlement_history",
                "/private/get_trade_history",
                "/private/get_funding_history",
            ]
        );
        assert!(out.contains(r#"protocol ["trade:all"]"#), "{out}");
        assert!(out.contains("PASS  two reads"), "{out}");
        assert!(
            out.contains("FAIL  subaccount, instrument and time: 1 ids"),
            "{out}"
        );
        assert!(
            out.contains("PASS  subaccount, instrument and batch: 2 ids"),
            "{out}"
        );
        assert!(out.contains("without a settlement: 0"), "{out}");
        for private in [
            wallet, "2c7536", "1001", "45000", "47293", "4587", "b-77", "3.25",
        ] {
            assert!(!out.contains(private), "{private} in\n{out}");
        }
    }

    #[test]
    fn no_settlements_is_not_a_pass() {
        assert!(judge(&[], &[], 0).join("\n").contains("NOT TESTED"));
    }
}
