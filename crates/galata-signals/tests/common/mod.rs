//! What the reader tests share: galata-research's reads as Arrow files, and
//! each reader held to one **with no tolerance**, every double by its bits.
#![allow(dead_code)]

use std::fs::File;
use std::path::Path;

use arrow::array::{Array, Float64Array, Int64Array, StringArray};
use arrow::record_batch::RecordBatch;
use galata_signals::{funding, marks, quotes, trades};

/// One of galata-research's reads, as one batch.
pub fn expected_in(dir: &Path, name: &str) -> RecordBatch {
    let path = dir.join(format!("{name}.arrow"));
    let file = File::open(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    let reader = arrow::ipc::reader::FileReader::try_new(file, None).unwrap();
    let schema = reader.schema();
    let batches: Vec<RecordBatch> = reader.map(|b| b.unwrap()).collect();
    arrow::compute::concat_batches(&schema, &batches).unwrap()
}

pub fn texts(batch: &RecordBatch, name: &str) -> Vec<Option<String>> {
    let column = batch
        .column_by_name(name)
        .unwrap_or_else(|| panic!("no {name}"));
    let column = column.as_any().downcast_ref::<StringArray>().unwrap();
    column.iter().map(|v| v.map(str::to_string)).collect()
}

pub fn text(batch: &RecordBatch, name: &str) -> Vec<String> {
    texts(batch, name).into_iter().map(Option::unwrap).collect()
}

pub fn times(batch: &RecordBatch, name: &str) -> Vec<i64> {
    let column = batch
        .column_by_name(name)
        .unwrap_or_else(|| panic!("no {name}"));
    let column = column.as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(column.null_count(), 0);
    column.values().to_vec()
}

/// Doubles as their bits, so equal means the same double.
pub fn bits(batch: &RecordBatch, name: &str) -> Vec<Option<u64>> {
    let column = batch
        .column_by_name(name)
        .unwrap_or_else(|| panic!("no {name}"));
    let column = column.as_any().downcast_ref::<Float64Array>().unwrap();
    column.iter().map(|v| v.map(f64::to_bits)).collect()
}

pub fn some_bits(values: &[f64]) -> Vec<Option<u64>> {
    values.iter().map(|v| Some(v.to_bits())).collect()
}

pub fn opt_bits(values: &[Option<f64>]) -> Vec<Option<u64>> {
    values.iter().map(|v| v.map(f64::to_bits)).collect()
}

/// A panic that names the column and the first row that differs: a day of
/// quotes is millions of rows, and a dump of two is unreadable. Nothing is
/// copied to compare it.
fn differs(column: &str, k: usize, got: &dyn std::fmt::Debug, want: &dyn std::fmt::Debug) -> ! {
    panic!("{column}: row {k} is {got:?}, and galata-research read {want:?}")
}

fn column<'a, T: 'static>(batch: &'a RecordBatch, name: &str, rows: usize) -> &'a T {
    let column = batch
        .column_by_name(name)
        .unwrap_or_else(|| panic!("no {name}"));
    assert_eq!(column.len(), rows, "{name}: row counts");
    column
        .as_any()
        .downcast_ref::<T>()
        .unwrap_or_else(|| panic!("{name}: not the expected type"))
}

pub fn same_names<S: AsRef<str>>(name: &str, got: &[S], want: &RecordBatch) {
    let want: &StringArray = column(want, name, got.len());
    for (k, g) in got.iter().enumerate() {
        if want.is_null(k) || want.value(k) != g.as_ref() {
            differs(name, k, &g.as_ref(), &want.value(k));
        }
    }
}

pub fn same_ids(name: &str, got: &[Option<String>], want: &RecordBatch) {
    let want: &StringArray = column(want, name, got.len());
    for (k, g) in got.iter().enumerate() {
        let w = (!want.is_null(k)).then(|| want.value(k));
        if g.as_deref() != w {
            differs(name, k, g, &w);
        }
    }
}

pub fn same_times(name: &str, got: &[i64], want: &RecordBatch) {
    let want: &Int64Array = column(want, name, got.len());
    assert_eq!(want.null_count(), 0, "{name}");
    if let Some(k) = (0..got.len()).find(|k| got[*k] != want.value(*k)) {
        differs(name, k, &got[k], &want.value(k));
    }
}

/// Doubles by their bits.
pub fn same_doubles(name: &str, got: &[f64], want: &RecordBatch) {
    let want: &Float64Array = column(want, name, got.len());
    for (k, g) in got.iter().enumerate() {
        if want.is_null(k) || want.value(k).to_bits() != g.to_bits() {
            differs(name, k, g, &(!want.is_null(k)).then(|| want.value(k)));
        }
    }
}

pub fn same_options(name: &str, got: &[Option<f64>], want: &RecordBatch) {
    let want: &Float64Array = column(want, name, got.len());
    for (k, g) in got.iter().enumerate() {
        let w = (!want.is_null(k)).then(|| want.value(k));
        if g.map(f64::to_bits) != w.map(f64::to_bits) {
            differs(name, k, g, &w);
        }
    }
}

pub fn same_trades(got: &trades::Trades, want: &RecordBatch) {
    same_names("venue", &got.venue, want);
    same_names("ticker", &got.ticker, want);
    same_times("ts", &got.ts, want);
    same_doubles("price", &got.price, want);
    same_doubles("size", &got.size, want);
    same_names("aggressor", &got.aggressor, want);
    same_ids("trade_id", &got.trade_id, want);
    same_times("recv_ts", &got.recv, want);
}

pub fn same_quotes(got: &quotes::Quotes, want: &RecordBatch) {
    same_names("venue", &got.venue, want);
    same_names("ticker", &got.ticker, want);
    same_times("ts", &got.ts, want);
    same_options("bid_px", &got.bid_px, want);
    same_options("ask_px", &got.ask_px, want);
    same_options("bid_sz", &got.bid_sz, want);
    same_options("ask_sz", &got.ask_sz, want);
    same_options("bid_spread", &got.bid_spread, want);
    same_options("ask_spread", &got.ask_spread, want);
    same_times("recv_ts", &got.recv, want);
}

pub fn same_settled(got: &funding::Settled, want: &RecordBatch) {
    same_names("venue", &got.venue, want);
    same_names("ticker", &got.ticker, want);
    same_times("ts", &got.ts, want);
    same_doubles("rate", &got.rate, want);
    same_options("premium", &got.premium, want);
    same_times("recv_ts", &got.recv, want);
}

pub fn same_live(got: &funding::Live, want: &RecordBatch) {
    same_names("venue", &got.venue, want);
    same_names("ticker", &got.ticker, want);
    same_times("recv_ts", &got.recv, want);
    same_doubles("rate", &got.rate, want);
}

pub fn same_marks(got: &marks::Marks, want: &RecordBatch) {
    same_names("venue", &got.venue, want);
    same_names("ticker", &got.ticker, want);
    same_times("recv_ts", &got.recv, want);
    same_options("mark", &got.mark, want);
    same_options("oracle", &got.oracle, want);
    same_options("mid", &got.mid, want);
    same_options("index", &got.index, want);
    same_options("open_interest", &got.open_interest, want);
    same_options("premium", &got.premium, want);
}
