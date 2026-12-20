//! The history tool held to its scenarios (`add-signal-history-from-archive`)
//! over a fixture archive written here: BTC over 200 days, so `realvol` has a
//! forecast; SOL with a stated gap; HYPE with a `partial` day; ANT listed
//! late; and a Binance bar the venue filter must leave out.
//!
//! The fixture is laid out once and shared: a run reads it, never writes it.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

use arrow::array::{
    ArrayRef, Date32Array, Float64Array, StringArray, TimestampMicrosecondArray, UInt32Array,
};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;
use galata_signals::bars;
use parquet::arrow::ArrowWriter;

use crate::archive::{self, Archive, DAY, MINUTE};
use crate::drive::{self, Asked};
use crate::layout::{self, parse_day};

const HOUR: i64 = 60 * MINUTE;

fn d0() -> i64 {
    parse_day("2025-03-22").unwrap()
}

/// BTC's 200 days.
const BTC_DAYS: i64 = 200;
/// SOL's span and its gap's day, 03:00 to 09:00.
const SOL_FROM: i64 = 140;
const SOL_TO: i64 = 160;
const SOL_GAP_DAY: i64 = 150;
/// HYPE's span and its partial day.
const HYPE_FROM: i64 = 100;
const HYPE_TO: i64 = 110;
const HYPE_PARTIAL: i64 = 104;
/// ANT is listed at 00:00 of this day.
const ANT_FROM: i64 = 180;

/// One archived bar as the fixture writes it: key, venue, open, close.
type Fixed = (String, String, i64, f64);

struct Fixture {
    archive: PathBuf,
    scratch: PathBuf,
    /// The archive's Hyperliquid bars, as written: ticker -> (ts, close).
    written: BTreeMap<String, Vec<(i64, f64)>>,
    _dir: tempfile::TempDir,
}

/// A deterministic walk whose size wanders from day to day.
fn walk(seed: u64, from: i64, minutes: i64, base: f64) -> Vec<(i64, f64)> {
    let mut state = seed;
    let mut next = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state >> 11) as f64 / (1u64 << 53) as f64
    };
    let (mut close, mut scale) = (base, 0.0008);
    let mut out = Vec::with_capacity(minutes as usize);
    for k in 0..minutes {
        if k % 1440 == 0 {
            scale = 0.7 * scale + 0.3 * 0.0008 * (0.3 + 1.4 * next());
        }
        close *= (scale * (2.0 * next() - 1.0)).exp();
        // Four decimals, as a venue quotes it.
        let quoted = (close * 1e4).round() / 1e4;
        out.push((from + k * MINUTE, quoted));
    }
    out
}

fn ts(values: Vec<i64>) -> ArrayRef {
    Arc::new(TimestampMicrosecondArray::from(values).with_timezone("UTC"))
}

fn write(path: &Path, batch: &RecordBatch) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let file = std::fs::File::create(path).unwrap();
    let mut w = ArrowWriter::try_new(file, batch.schema(), None).unwrap();
    w.write(batch).unwrap();
    w.close().unwrap();
}

fn candles(rows: &[Fixed]) -> RecordBatch {
    let tz = Some("UTC".into());
    let schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Utf8, true),
        Field::new("venue", DataType::Utf8, true),
        Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, tz.clone()),
            true,
        ),
        Field::new(
            "close_ts",
            DataType::Timestamp(TimeUnit::Microsecond, tz),
            true,
        ),
        Field::new("open", DataType::Float64, true),
        Field::new("high", DataType::Float64, true),
        Field::new("low", DataType::Float64, true),
        Field::new("close", DataType::Float64, true),
        Field::new("volume", DataType::Float64, true),
        Field::new("trade_count", DataType::UInt32, true),
    ]));
    let s = |f: fn(&Fixed) -> String| -> ArrayRef {
        Arc::new(StringArray::from(rows.iter().map(f).collect::<Vec<_>>()))
    };
    let px = |k: f64| -> ArrayRef {
        Arc::new(Float64Array::from(
            rows.iter()
                .map(|r| (r.3 * k * 1e4).round() / 1e4)
                .collect::<Vec<_>>(),
        ))
    };
    RecordBatch::try_new(
        schema,
        vec![
            s(|r| r.0.clone()),
            s(|r| r.1.clone()),
            ts(rows.iter().map(|r| r.2).collect()),
            ts(rows.iter().map(|r| r.2 + MINUTE).collect()),
            px(1.0),
            px(1.001),
            px(0.999),
            px(1.0),
            Arc::new(Float64Array::from(vec![1.25; rows.len()])),
            Arc::new(UInt32Array::from(vec![3u32; rows.len()])),
        ],
    )
    .unwrap()
}

fn make_archive(root: &Path) -> BTreeMap<String, Vec<(i64, f64)>> {
    let d0 = d0();
    let mut written: BTreeMap<String, Vec<(i64, f64)>> = BTreeMap::new();
    written.insert(
        "BTC".into(),
        walk(0x2545_F491_4F6C_DD1D, d0 * DAY, BTC_DAYS * 1440, 84_000.0),
    );
    written.insert(
        "SOL".into(),
        walk(
            0x9E37_79B9_7F4A_7C15,
            (d0 + SOL_FROM) * DAY,
            (SOL_TO - SOL_FROM) * 1440,
            150.0,
        ),
    );
    written.insert(
        "HYPE".into(),
        walk(
            0xD1B5_4A32_D192_ED03,
            (d0 + HYPE_FROM) * DAY,
            (HYPE_TO - HYPE_FROM) * 1440,
            20.0,
        ),
    );
    written.insert(
        "ANT".into(),
        walk(
            0x8CB9_2BA7_2F3D_8DD7,
            (d0 + ANT_FROM) * DAY,
            (BTC_DAYS - ANT_FROM) * 1440,
            3.0,
        ),
    );
    // Month files, every instrument together, as the archive writes them.
    let mut by_month: BTreeMap<(i32, u32), Vec<Fixed>> = BTreeMap::new();
    for (ticker, bars) in &written {
        for (t, close) in bars {
            by_month.entry(archive::year_month(*t)).or_default().push((
                ticker.clone(),
                archive::VENUE.into(),
                *t,
                *close,
            ));
        }
    }
    // Another venue's bar under BTC's key: never laid out.
    by_month
        .entry(archive::year_month(d0 * DAY))
        .or_default()
        .push(("BTC".into(), "binance-um".into(), d0 * DAY, 1.0));
    for ((y, m), rows) in &by_month {
        write(
            &root.join(format!(
                "crypto/candles_1m/year={y}/month={m:02}/data.parquet"
            )),
            &candles(rows),
        );
    }
    // A file macOS leaves beside one on the share: never opened.
    let (y, m) = archive::year_month(d0 * DAY);
    std::fs::write(
        root.join(format!(
            "crypto/candles_1m/year={y}/month={m:02}/._data.parquet"
        )),
        b"not parquet",
    )
    .unwrap();

    // SOL's gap.
    let tz = Some("UTC".into());
    let gap_from = (d0 + SOL_GAP_DAY) * DAY + 3 * HOUR;
    let gap_to = (d0 + SOL_GAP_DAY) * DAY + 9 * HOUR;
    let gaps = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("key", DataType::Utf8, true),
            Field::new("venue", DataType::Utf8, true),
            Field::new("series", DataType::Utf8, true),
            Field::new("cause", DataType::Utf8, true),
            Field::new(
                "from_ts",
                DataType::Timestamp(TimeUnit::Microsecond, tz.clone()),
                true,
            ),
            Field::new(
                "to_ts",
                DataType::Timestamp(TimeUnit::Microsecond, tz),
                true,
            ),
        ])),
        vec![
            Arc::new(StringArray::from(vec!["SOL"])),
            Arc::new(StringArray::from(vec![archive::VENUE])),
            Arc::new(StringArray::from(vec!["candles"])),
            Arc::new(StringArray::from(vec!["silence"])),
            ts(vec![gap_from]),
            ts(vec![gap_to]),
        ],
    )
    .unwrap();
    let (gy, _) = archive::year_month(gap_from);
    write(
        &root.join(format!("crypto/gaps/year={gy}/data.parquet")),
        &gaps,
    );

    // The coverage catalog: every day held ok, HYPE's one partial.
    let mut cov: Vec<(String, i32, String)> = Vec::new();
    for (ticker, bars) in &written {
        let (first, last) = (
            bars[0].0.div_euclid(DAY),
            bars.last().unwrap().0.div_euclid(DAY),
        );
        for day in first..=last {
            let partial = (ticker == "HYPE" && day == d0 + HYPE_PARTIAL)
                || (ticker == "SOL" && day == d0 + SOL_GAP_DAY);
            let status = if partial { "partial" } else { "ok" };
            cov.push((ticker.clone(), day as i32, status.into()));
        }
    }
    let coverage = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("dataset", DataType::Utf8, true),
            Field::new("venue", DataType::Utf8, true),
            Field::new("key", DataType::Utf8, true),
            Field::new("date", DataType::Date32, true),
            Field::new("status", DataType::Utf8, true),
        ])),
        vec![
            Arc::new(StringArray::from(vec![archive::TABLE; cov.len()])),
            Arc::new(StringArray::from(vec![archive::VENUE; cov.len()])),
            Arc::new(StringArray::from(
                cov.iter().map(|c| c.0.clone()).collect::<Vec<_>>(),
            )),
            Arc::new(Date32Array::from(
                cov.iter().map(|c| c.1).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                cov.iter().map(|c| c.2.clone()).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();
    write(&root.join("crypto/_catalog/coverage.parquet"), &coverage);
    written
}

fn fixture() -> &'static Fixture {
    static F: OnceLock<Fixture> = OnceLock::new();
    F.get_or_init(|| {
        let dir = tempfile::tempdir().unwrap();
        let archive = dir.path().join("archive");
        let written = make_archive(&archive);
        let scratch = dir.path().join("scratch");
        layout::layout(
            &Archive::open(&archive).unwrap(),
            &scratch,
            &layout::Asked::default(),
        )
        .unwrap();
        Fixture {
            archive,
            scratch,
            written,
            _dir: dir,
        }
    })
}

/// Every file under `root` with its size and modification time.
fn listing(root: &Path) -> Vec<(PathBuf, u64, std::time::SystemTime)> {
    let mut out = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(&dir).unwrap().flatten() {
            let meta = entry.metadata().unwrap();
            if meta.is_dir() {
                stack.push(entry.path());
            } else {
                out.push((entry.path(), meta.len(), meta.modified().unwrap()));
            }
        }
    }
    out.sort();
    out
}

fn in_gap(t: i64) -> bool {
    let day = d0() + SOL_GAP_DAY;
    (day * DAY + 3 * HOUR..day * DAY + 9 * HOUR).contains(&t)
}

fn inputs(f: &Fixture) -> layout::Inputs {
    serde_json::from_str(&std::fs::read_to_string(f.scratch.join("inputs.json")).unwrap()).unwrap()
}

fn asked(first: Option<i64>, last: Option<i64>) -> Asked {
    Asked {
        first_day: first.map(|d| d0() + d),
        last_day: last.map(|d| d0() + d),
        workers: 2,
    }
}

// ---- 1.2 the scratch root from the archive ----

#[test]
fn the_crates_reader_returns_the_archives_bars_outside_the_gap() {
    let f = fixture();
    let tape = f.scratch.join("tape");
    let read = bars::candles(&tape, "1m", MINUTE).unwrap();
    assert_eq!(
        read.keys().collect::<Vec<_>>(),
        f.written.keys().collect::<Vec<_>>()
    );
    for (ticker, want) in &f.written {
        let want: Vec<&(i64, f64)> = want
            .iter()
            .filter(|(t, _)| ticker != "SOL" || !in_gap(*t))
            .collect();
        let got = &read[ticker];
        assert_eq!(got.len(), want.len(), "{ticker}: bars read");
        for (g, (t, close)) in got.iter().zip(want) {
            assert_eq!((g.ts, g.close_ts), (*t, *t + MINUTE), "{ticker}");
            // The tape holds the decimal; the reader's float of it is the
            // archive's to the last bit or one away.
            assert!(
                (g.close - close).abs() <= close.abs() * 2.0 * f64::EPSILON,
                "{ticker} at {t}: {} against {close}",
                g.close
            );
        }
    }
    // Hourly bars only for whole hours: SOL loses its gap's six.
    let hourly = bars::candles(&tape, "1h", HOUR).unwrap();
    assert_eq!(hourly["BTC"].len() as i64, BTC_DAYS * 24);
    assert_eq!(hourly["SOL"].len() as i64, (SOL_TO - SOL_FROM) * 24 - 6);
    let sol_gap_hours = hourly["SOL"].iter().filter(|b| in_gap(b.ts)).count();
    assert_eq!(sol_gap_hours, 0);
    // An hour's close is its last minute's.
    let btc = &f.written["BTC"];
    assert!((hourly["BTC"][0].close - btc[59].1).abs() <= btc[59].1 * 2.0 * f64::EPSILON);
    // Other venues' bars are not laid out: BTC's first close is the walk's.
    assert!((read["BTC"][0].close - btc[0].1).abs() < 1e-9);
    let counted = &inputs(f).bars["SOL"];
    assert_eq!(counted.left_in_gaps, 6 * 60);
}

#[test]
fn an_instrument_the_archive_does_not_hold_is_refused_by_name() {
    let f = fixture();
    let dir = tempfile::tempdir().unwrap();
    let scratch = dir.path().join("s");
    let asked = layout::Asked {
        instruments: Some(vec!["BTC".into(), "DOGE".into()]),
        ..Default::default()
    };
    let why = layout::layout(&Archive::open(&f.archive).unwrap(), &scratch, &asked).unwrap_err();
    assert!(why.contains("DOGE"), "{why}");
    assert!(!scratch.exists(), "nothing laid out");
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
}

#[test]
fn a_root_is_laid_out_once_and_never_under_the_archive() {
    let f = fixture();
    let archive = Archive::open(&f.archive).unwrap();
    let why = layout::layout(&archive, &f.scratch, &layout::Asked::default()).unwrap_err();
    assert!(why.contains("already exists"), "{why}");
    let under = f.archive.join("scratch");
    let why = layout::layout(&archive, &under, &layout::Asked::default()).unwrap_err();
    assert!(why.contains("under the archive"), "{why}");
    assert!(!under.exists());
}

fn minute(ts: i64, open: f64, close: f64) -> archive::Bar {
    archive::Bar {
        ts,
        open,
        high: open.max(close) + 1.0,
        low: open.min(close) - 1.0,
        close,
        volume: 1.0,
        trades: 1,
    }
}

#[test]
fn a_quiet_minute_does_not_stop_its_hour() {
    // 52 of the hour's 60 minutes traded; the first and last are quiet too.
    let traded: Vec<i64> = (1..53).collect();
    let minutes: Vec<archive::Bar> = traded
        .iter()
        .map(|k| minute(k * MINUTE, 100.0 + *k as f64, 100.5 + *k as f64))
        .collect();
    let built = layout::hours(&minutes);
    assert_eq!(built.len(), 1);
    let h = &built[0];
    assert_eq!((h.ts, h.trades), (0, 52));
    assert_eq!((h.open, h.close), (101.0, 152.5), "first open, last close");
    assert_eq!((h.low, h.high), (100.0, 153.5));
}

#[test]
fn an_hour_a_gap_reaches_is_built_from_the_minutes_left() {
    let f = fixture();
    let hourly = bars::candles(&f.scratch.join("tape"), "1h", HOUR).unwrap();
    let day = d0() + SOL_GAP_DAY;
    let sol: Vec<_> = hourly["SOL"]
        .iter()
        .filter(|b| b.ts.div_euclid(DAY) == day)
        .collect();
    // The gap covers 03:00 to 09:00 whole: those six hours hold no minute.
    assert_eq!(sol.len(), 18);
    assert!(sol.iter().all(|b| !in_gap(b.ts)));
    // A gap inside an hour: built from the minutes either side of it.
    let minutes: Vec<archive::Bar> = (0..120)
        .map(|k| minute(3 * HOUR + k * MINUTE, 1.0 + k as f64, 1.5 + k as f64))
        .filter(|b| !(3 * HOUR + 30 * MINUTE..4 * HOUR + 10 * MINUTE).contains(&b.ts))
        .collect();
    let built = layout::hours(&minutes);
    assert_eq!(built.len(), 2);
    assert_eq!(
        (built[0].ts, built[0].trades, built[0].close),
        (3 * HOUR, 30, 30.5)
    );
    assert_eq!(
        (built[1].ts, built[1].trades, built[1].open),
        (4 * HOUR, 50, 71.0)
    );
}

// ---- 1.3 the root's inputs ----

#[test]
fn a_partial_day_is_named_with_the_files_read() {
    let f = fixture();
    let i = inputs(f);
    assert_eq!(
        i.partial_days["HYPE"],
        vec![layout::day_text(d0() + HYPE_PARTIAL)]
    );
    assert_eq!(
        i.partial_days["SOL"],
        vec![layout::day_text(d0() + SOL_GAP_DAY)]
    );
    assert!(i.files.iter().all(|r| r.sha256.len() == 64 && r.size > 0));
    assert!(i.files.iter().any(|r| r.path.ends_with("coverage.parquet")));
    assert!(i.files.iter().any(|r| r.path.contains("crypto/gaps/")));
    assert!(
        i.files.iter().all(|r| !r.path.contains("._")),
        "the share's ._ files are never read"
    );
    assert_eq!(i.gaps.len(), 1);
    assert_eq!(i.gaps[0].instrument.as_deref(), Some("SOL"));
}

#[test]
fn the_archives_files_are_unchanged_by_a_layout() {
    let f = fixture();
    let before = listing(&f.archive);
    let dir = tempfile::tempdir().unwrap();
    let asked = layout::Asked {
        instruments: Some(vec!["HYPE".into()]),
        ..Default::default()
    };
    layout::layout(
        &Archive::open(&f.archive).unwrap(),
        &dir.path().join("s"),
        &asked,
    )
    .unwrap();
    assert_eq!(listing(&f.archive), before);
}

// ---- 2.1 the driver and its refusals ----

#[test]
fn pointed_at_the_record_nothing_is_read_or_written() {
    let dir = tempfile::tempdir().unwrap();
    let record = dir.path().join("var");
    std::fs::create_dir_all(record.join("tape/kind=candles")).unwrap();
    let before = listing(&record);
    let out = dir.path().join("out");
    let why = drive::run("realvol", &record, &out, &asked(None, None)).unwrap_err();
    assert!(why.contains("holds no SCRATCH marker"), "{why}");
    assert!(!out.exists(), "nothing written");
    assert_eq!(listing(&record), before);
}

#[test]
fn a_finished_run_writes_only_its_output_folder() {
    let f = fixture();
    let (archive, scratch) = (listing(&f.archive), listing(&f.scratch));
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    drive::run("realvol", &f.scratch, &out, &asked(Some(185), Some(189))).unwrap();
    assert_eq!(listing(&f.archive), archive, "the archive is unchanged");
    assert_eq!(
        listing(&f.scratch),
        scratch,
        "the scratch root is unchanged"
    );
    let top: Vec<String> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
        .collect();
    assert_eq!(top, ["out"]);
    let mut names: Vec<String> = std::fs::read_dir(&out)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
        .collect();
    names.sort();
    assert_eq!(names, ["days", "inputs.json", "realvol.jsonl", "run.json"]);
}

#[test]
fn an_output_under_the_scratch_tape_is_refused() {
    let f = fixture();
    let why = drive::run(
        "realvol",
        &f.scratch,
        &f.scratch.join("tape/out"),
        &asked(None, None),
    )
    .unwrap_err();
    assert!(why.contains("tape"), "{why}");
}

#[test]
fn a_signal_not_yet_available_is_refused_by_name() {
    let f = fixture();
    let dir = tempfile::tempdir().unwrap();
    for signal in ["varcov", "macro", "jump_risk"] {
        let why = drive::run(
            signal,
            &f.scratch,
            &dir.path().join(signal),
            &asked(None, None),
        )
        .unwrap_err();
        assert!(why.starts_with(signal), "{why}");
        assert!(why.contains("cannot name a past period"), "{why}");
        assert!(!dir.path().join(signal).exists());
    }
    let why = drive::schedule("nonsense").unwrap_err();
    assert!(why.contains("nonsense"), "{why}");
}

#[test]
fn a_daily_row_is_computed_at_a_quarter_past_midnight() {
    let realvol = drive::schedule("realvol").unwrap();
    let close = drive::close_of(parse_day("2025-12-01").unwrap());
    assert_eq!(crate::drive::when(close), "2025-12-02T00:00:00+00:00");
    assert_eq!(
        crate::drive::when(drive::computed(&realvol, close)),
        "2025-12-02T00:15:00+00:00"
    );
}

// ---- 2.2 realvol in process ----

#[test]
fn a_day_of_realvol_is_the_calculators_alone_for_that_day() {
    let f = fixture();
    let realvol = drive::schedule("realvol").unwrap();
    let tape = f.scratch.join("tape");
    let hourly = bars::candles(&tape, "1h", HOUR).unwrap();
    // A day with a forecast, and SOL's gap day.
    for day in [d0() + 195, d0() + SOL_GAP_DAY] {
        let ours = drive::day_rows(&realvol, &hourly, day, drive::close_of);
        let asof = drive::close_of(day);
        let alone = galata_signals::realvol::compute(
            &tape,
            &galata_signals::calc::Run {
                signal: "realvol",
                computed_micros: drive::computed(&realvol, asof),
                code: galata_signals::CODE.to_string(),
                asof: Some(asof),
                redo: true,
            },
        )
        .unwrap();
        assert_eq!(ours, alone.rows, "{}", layout::day_text(day));
    }
    let ours = drive::day_rows(&realvol, &hourly, d0() + 195, drive::close_of);
    let sigma = ours
        .iter()
        .find(|r| r.ticker_i == "BTC" && r.measure == "sigma_1d")
        .unwrap();
    assert!(sigma.value.is_some_and(|v| v > 0.0), "{sigma:?}");
    assert!(
        ours.iter()
            .all(|r| r.computed_micros == drive::close_of(d0() + 195) + 15 * MINUTE)
    );
}

#[test]
fn an_instruments_first_weeks_are_absent_naming_the_days_held() {
    let f = fixture();
    let realvol = drive::schedule("realvol").unwrap();
    let hourly = bars::candles(&f.scratch.join("tape"), "1h", HOUR).unwrap();
    // ANT's first bar opens the day; the close of the 7th day after holds 7 whole days.
    let rows = drive::day_rows(&realvol, &hourly, d0() + ANT_FROM + 7, drive::close_of);
    let ant: Vec<_> = rows.iter().filter(|r| r.ticker_i == "ANT").collect();
    assert_eq!(ant.len(), 7, "every measure");
    for r in ant {
        assert_eq!(r.value, None);
        let why = r.absent.as_deref().unwrap();
        assert!(why.starts_with("7 whole days, under 190"), "{why}");
    }
    // A day before ANT's first bar holds no row of it at all.
    let rows = drive::day_rows(&realvol, &hourly, d0() + ANT_FROM - 1, drive::close_of);
    assert!(rows.iter().all(|r| r.ticker_i != "ANT"));
}

// ---- 2.3 no lookahead ----

#[test]
fn deleting_every_later_bar_changes_no_row_and_a_wrong_period_does() {
    let f = fixture();
    let realvol = drive::schedule("realvol").unwrap();
    let day = d0() + 192;
    let dir = tempfile::tempdir().unwrap();
    let cut = dir.path().join("cut");
    // A copy of the root holding no bar after the day's close.
    let asked_cut = layout::Asked {
        last_day: Some(day),
        ..Default::default()
    };
    layout::layout(&Archive::open(&f.archive).unwrap(), &cut, &asked_cut).unwrap();
    let full = bars::candles(&f.scratch.join("tape"), "1h", HOUR).unwrap();
    let short = bars::candles(&cut.join("tape"), "1h", HOUR).unwrap();
    assert!(full["BTC"].last().unwrap().close_ts > drive::close_of(day));
    assert!(short["BTC"].last().unwrap().close_ts <= drive::close_of(day));
    let want = drive::day_rows(&realvol, &short, day, drive::close_of);
    assert!(want.iter().any(|r| r.value.is_some()));
    assert_eq!(drive::day_rows(&realvol, &full, day, drive::close_of), want);
    // The driver's one bound is the period it names: name the next day's
    // close for this day and the later bars are read.
    let unbounded = drive::day_rows(&realvol, &full, day, |d| drive::close_of(d) + DAY);
    let values = |rows: &[galata_signals::rows::Row]| -> Vec<Option<f64>> {
        rows.iter().map(|r| r.value).collect()
    };
    assert_ne!(values(&unbounded), values(&want));
}

#[test]
fn every_row_is_computed_after_its_last_bar_closed() {
    let f = fixture();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    drive::run("realvol", &f.scratch, &out, &asked(Some(190), Some(193))).unwrap();
    let text = std::fs::read_to_string(out.join("realvol.jsonl")).unwrap();
    for line in text.lines() {
        let row: drive::Line = serde_json::from_str(line).unwrap();
        assert!(row.computed_micros > row.asof_micros, "{line}");
    }
}

// ---- 2.4 inputs, resume, refusals ----

#[test]
fn stopped_partway_the_kept_days_stay_as_written() {
    let f = fixture();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let first = drive::run("realvol", &f.scratch, &out, &asked(Some(185), Some(188))).unwrap();
    assert_eq!((first.computed, first.kept), (4, 0));
    let kept: Vec<_> = (185..=188)
        .map(|d| {
            let p = drive::day_path(&out, d0() + d);
            (
                std::fs::read(&p).unwrap(),
                std::fs::metadata(&p).unwrap().modified().unwrap(),
            )
        })
        .collect();
    let again = drive::run("realvol", &f.scratch, &out, &asked(Some(185), Some(192))).unwrap();
    assert_eq!((again.computed, again.kept), (4, 4));
    for (d, (bytes, at)) in (185..=188).zip(kept) {
        let p = drive::day_path(&out, d0() + d);
        assert_eq!(std::fs::read(&p).unwrap(), bytes);
        assert_eq!(std::fs::metadata(&p).unwrap().modified().unwrap(), at);
    }
    assert_eq!(again.inputs.days, 8);
}

#[test]
fn the_same_run_twice_writes_the_same_bytes() {
    let f = fixture();
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = (dir.path().join("a"), dir.path().join("b"));
    drive::run("realvol", &f.scratch, &a, &asked(Some(188), Some(193))).unwrap();
    let mut one_worker = asked(Some(188), Some(193));
    one_worker.workers = 1;
    drive::run("realvol", &f.scratch, &b, &one_worker).unwrap();
    for name in ["realvol.jsonl", "inputs.json", "run.json"] {
        assert_eq!(
            std::fs::read(a.join(name)).unwrap(),
            std::fs::read(b.join(name)).unwrap(),
            "{name}"
        );
    }
}

#[test]
fn changed_archive_files_or_a_changed_start_are_refused() {
    let f = fixture();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    drive::run("realvol", &f.scratch, &out, &asked(Some(186), Some(187))).unwrap();
    let why = drive::run("realvol", &f.scratch, &out, &asked(Some(185), Some(187))).unwrap_err();
    assert!(why.contains("starts"), "{why}");
    // The run's record of the archive no longer matches the root's.
    let run_file = out.join("run.json");
    let mut identity: drive::Identity =
        serde_json::from_str(&std::fs::read_to_string(&run_file).unwrap()).unwrap();
    identity.archive_files[0].sha256 = "0".repeat(64);
    std::fs::write(&run_file, serde_json::to_string(&identity).unwrap()).unwrap();
    let why = drive::run("realvol", &f.scratch, &out, &asked(Some(186), Some(187))).unwrap_err();
    assert!(why.contains("archive files"), "{why}");
}

#[test]
fn the_inputs_state_the_gap_the_partial_days_and_the_absent_rows() {
    let f = fixture();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let done = drive::run("realvol", &f.scratch, &out, &asked(Some(148), Some(152))).unwrap();
    let i = &done.inputs;
    assert_eq!(
        i.partial_days["SOL"],
        vec![layout::day_text(d0() + SOL_GAP_DAY)]
    );
    assert_eq!(i.gaps.len(), 1);
    assert!(i.archive_files.len() >= 3);
    // Before 190 days nothing has a value, and every row says why.
    assert_eq!(i.rows_with_a_value, 0);
    assert!(
        i.absent.keys().any(|k| k.contains("whole days, under N")),
        "{:?}",
        i.absent
    );
    let text = std::fs::read_to_string(out.join("realvol.jsonl")).unwrap();
    assert_eq!(text.lines().count(), i.rows);
    let (_, sha) = archive::digest(&out.join("realvol.jsonl")).unwrap();
    assert_eq!(sha, i.file_sha256);
}

// ---- 3.1 the comparison ----

/// A live scratch root holding `rows`, one commit per computed instant, as
/// the lane commits them; `marker` says whether it carries the marker.
fn live_root(dir: &Path, rows: Vec<galata_signals::rows::Row>, marker: bool) -> PathBuf {
    let root = dir.join("live");
    std::fs::create_dir_all(root.join("tape")).unwrap();
    if marker {
        std::fs::write(root.join(layout::MARKER), "scratch\n").unwrap();
    }
    let mut by: BTreeMap<i64, Vec<galata_signals::rows::Row>> = BTreeMap::new();
    for r in rows {
        by.entry(r.computed_micros).or_default().push(r);
    }
    for (computed, rows) in by {
        let id = rows[0].run_id.clone();
        galata_signals::store::commit(
            &root.join("tape"),
            rows,
            computed,
            &id,
            "live",
            std::time::Duration::from_secs(10),
        )
        .unwrap();
    }
    root
}

#[test]
fn recomputed_rows_are_compared_against_the_live_rows() {
    let f = fixture();
    let realvol = drive::schedule("realvol").unwrap();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("history");
    // Seven weeks: SOL's gap day, and BTC's first forecasts.
    let (first, last) = (SOL_GAP_DAY - 2, 196);
    drive::run("realvol", &f.scratch, &out, &asked(Some(first), Some(last))).unwrap();
    let hourly = bars::candles(&f.scratch.join("tape"), "1h", HOUR).unwrap();
    let (nudged_day, gap_day) = (d0() + 194, d0() + SOL_GAP_DAY);
    let mut live = Vec::new();
    for day in d0() + first..=d0() + last {
        for mut r in drive::day_rows(&realvol, &hourly, day, drive::close_of) {
            if r.ticker_i == "BTC" && r.measure == "sigma_1d" && day == nudged_day {
                r.value = r.value.map(|v| v * (1.0 + 1e-6));
            }
            // The live feed held SOL's gap day whole.
            if r.ticker_i == "SOL" && r.measure == "rv_sigma_1d" && day == gap_day {
                r.value = Some(0.02);
                r.absent = None;
            }
            live.push(r);
        }
    }
    let root = live_root(dir.path(), live, true);
    let report = crate::compare::compare(&out, &root, 1e-9).unwrap();
    assert_eq!(report.days_compared as i64, last - first + 1);
    assert_eq!(
        report.first_day.as_deref(),
        Some(layout::day_text(d0() + first).as_str())
    );
    assert_eq!(
        report.last_day.as_deref(),
        Some(layout::day_text(d0() + last).as_str())
    );
    let btc = &report.cells["sigma_1d"]["BTC"];
    assert_eq!(btc.both as i64, last - first + 1);
    assert_eq!(btc.agree, btc.both - 1, "{btc:?}");
    assert!((btc.largest - 1e-6).abs() < 1e-8, "{btc:?}");
    assert_eq!(
        btc.largest_on.as_deref(),
        Some(layout::day_text(nudged_day).as_str())
    );
    assert!(btc.history_only.is_empty() && btc.live_only.is_empty());
    // The gap day: the live side's alone, the gap its reason.
    let sol = &report.cells["rv_sigma_1d"]["SOL"];
    assert_eq!(sol.live_only.len(), 1, "{sol:?}");
    assert_eq!(sol.live_only[0].0, layout::day_text(gap_day));
    assert!(
        sol.live_only[0].1.as_deref().unwrap().contains("silence"),
        "{sol:?}"
    );
    let table = crate::compare::table(&report);
    assert!(
        table.contains("sigma_1d") && table.contains("BTC"),
        "{table}"
    );
}

#[test]
fn the_comparison_refuses_a_root_without_the_marker() {
    let f = fixture();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("history");
    drive::run("realvol", &f.scratch, &out, &asked(Some(190), Some(191))).unwrap();
    let root = live_root(dir.path(), Vec::new(), false);
    let why = crate::compare::compare(&out, &root, 1e-9).unwrap_err();
    assert!(why.contains("holds no SCRATCH marker"), "{why}");
    assert!(!out.join("compare.json").exists());
}
