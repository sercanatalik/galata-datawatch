//! A pruned read decodes fewer row groups and loses no row a filter would keep.

use std::sync::Arc;

use arrow::array::{Array, BinaryArray, Int64Array, StringArray, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use galata_segments::{
    BATCH_BYTES, Codec, Cursor, MAX_ROW_GROUP_ROWS, Prune, Segment, SegmentWriter, read_segment,
    read_segment_range, row_groups_for_range, stream_segment, stream_segment_range,
    write_segment_labelled,
};

/// Three row groups: BTC at 0.., ETH at 0.., and ETH with a null time in it.
fn segment(dir: &std::path::Path) -> std::path::PathBuf {
    let n = MAX_ROW_GROUP_ROWS;
    let mut tickers = Vec::new();
    let mut at = Vec::new();
    for group in 0..3 {
        for i in 0..n {
            tickers.push(if group == 0 { "BTC" } else { "ETH" });
            at.push(if group == 2 && i == 7 {
                None
            } else {
                Some((group * n + i) as i64)
            });
        }
    }
    let schema = Arc::new(Schema::new(vec![
        Field::new("ticker", DataType::Utf8, true),
        Field::new("at_micros", DataType::Int64, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(tickers)),
            Arc::new(Int64Array::from(at)),
        ],
    )
    .unwrap();
    write_segment_labelled(
        dir,
        Cursor::Seq {
            first: 1,
            last: 3 * n as u64,
        },
        &batch,
        Codec::Zstd,
        &["ticker", "at_micros"],
        &[("venue", "x")],
    )
    .unwrap()
}

fn rows(batches: &[RecordBatch]) -> usize {
    batches.iter().map(RecordBatch::num_rows).sum()
}

#[test]
fn a_window_decodes_only_the_groups_that_can_hold_it_and_every_null_time() {
    let dir = tempfile::tempdir().unwrap();
    let path = segment(dir.path());
    let n = MAX_ROW_GROUP_ROWS as i64;

    // A window inside the first group: that group, plus the third, which holds
    // a row with no venue time and so cannot be ruled out.
    let window = [Prune::Int64Range {
        column: "at_micros",
        from: 10,
        to: 20,
        keep_nulls: true,
    }];
    let read = Segment::open(&path).unwrap().read_where(&window).unwrap();
    assert_eq!(rows(&read), 2 * n as usize);
    let nulls: usize = read.iter().map(|b| b.column(1).null_count()).sum();
    assert_eq!(nulls, 1, "the timeless row survived pruning");

    // Without keeping nulls, the first group alone.
    let strict = [Prune::Int64Range {
        column: "at_micros",
        from: 10,
        to: 20,
        keep_nulls: false,
    }];
    assert_eq!(
        rows(&Segment::open(&path).unwrap().read_where(&strict).unwrap()),
        n as usize
    );
}

#[test]
fn a_ticker_decodes_only_its_groups_and_a_label_needs_no_second_open() {
    let dir = tempfile::tempdir().unwrap();
    let path = segment(dir.path());
    let segment = Segment::open(&path).unwrap();
    assert_eq!(segment.label("venue").as_deref(), Some("x"));
    let btc = segment
        .read_where(&[Prune::Equals {
            column: "ticker",
            value: "BTC",
        }])
        .unwrap();
    assert_eq!(rows(&btc), MAX_ROW_GROUP_ROWS);
    let none = Segment::open(&path)
        .unwrap()
        .read_where(&[Prune::Equals {
            column: "ticker",
            value: "SOL",
        }])
        .unwrap();
    assert!(none.is_empty());
    // An unknown column rules nothing out.
    let all = Segment::open(&path)
        .unwrap()
        .read_where(&[Prune::Equals {
            column: "nope",
            value: "SOL",
        }])
        .unwrap();
    assert_eq!(rows(&all), 3 * MAX_ROW_GROUP_ROWS);
}

/// A record's columns that matter to a read: sequence, receipt, payload.
fn record_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("seq", DataType::UInt64, false),
        Field::new("recv_micros", DataType::Int64, false),
        Field::new("payload", DataType::Binary, false),
    ]))
}

/// Rows `first .. first + count`, received a second apart, each payload
/// `width` bytes and its own.
fn record_batch(first: usize, count: usize, width: usize) -> RecordBatch {
    let rows = first..first + count;
    let payloads: Vec<Vec<u8>> = rows
        .clone()
        .map(|row| {
            format!("{{\"oid\":{row}}},")
                .bytes()
                .cycle()
                .take(width)
                .collect()
        })
        .collect();
    RecordBatch::try_new(
        record_schema(),
        vec![
            Arc::new(UInt64Array::from_iter_values(
                rows.clone().map(|r| r as u64),
            )),
            Arc::new(Int64Array::from_iter_values(
                rows.map(|r| r as i64 * 1_000_000),
            )),
            Arc::new(BinaryArray::from_iter_values(
                payloads.iter().map(Vec::as_slice),
            )),
        ],
    )
    .unwrap()
}

/// A segment of wide rows as this crate writes it: several row groups.
fn wide_segment(dir: &std::path::Path, rows: usize, width: usize) -> std::path::PathBuf {
    let cursor = Cursor::Time {
        first_micros: 0,
        last_micros: (rows as i64 - 1) * 1_000_000,
        pid: 1,
        seq: 0,
    };
    let mut writer = SegmentWriter::create(dir, cursor, record_schema(), Codec::Zstd).unwrap();
    for first in (0..rows).step_by(25) {
        writer
            .write(&record_batch(first, 25.min(rows - first), width))
            .unwrap();
    }
    writer.finish().unwrap()
}

/// The same rows as **one** row group, as a segment written before row groups
/// were bounded by size holds a day of answers. Written by the parquet writer
/// directly, with the properties this crate used then.
fn one_group_segment(dir: &std::path::Path, rows: usize, width: usize) -> std::path::PathBuf {
    use parquet::arrow::ArrowWriter;
    use parquet::basic::{Compression, ZstdLevel};
    use parquet::file::properties::{EnabledStatistics, WriterProperties};
    use parquet::schema::types::ColumnPath;

    let properties = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .set_max_row_group_row_count(Some(MAX_ROW_GROUP_ROWS))
        .set_statistics_enabled(EnabledStatistics::None)
        .set_column_statistics_enabled(
            ColumnPath::from("recv_micros".to_string()),
            EnabledStatistics::Chunk,
        )
        .build();
    let path = dir.join("one-group.parquet");
    let file = std::fs::File::create(&path).unwrap();
    let mut writer = ArrowWriter::try_new(file, record_schema(), Some(properties)).unwrap();
    for first in (0..rows).step_by(25) {
        writer
            .write(&record_batch(first, 25.min(rows - first), width))
            .unwrap();
    }
    writer.close().unwrap();
    path
}

/// Every row of some batches, as `(seq, recv_micros, payload)`.
fn record_rows(batches: &[RecordBatch]) -> Vec<(u64, i64, Vec<u8>)> {
    let mut out = Vec::new();
    for batch in batches {
        let seq: &UInt64Array = batch.column(0).as_any().downcast_ref().unwrap();
        let at: &Int64Array = batch.column(1).as_any().downcast_ref().unwrap();
        let payload: &BinaryArray = batch.column(2).as_any().downcast_ref().unwrap();
        for i in 0..batch.num_rows() {
            out.push((seq.value(i), at.value(i), payload.value(i).to_vec()));
        }
    }
    out
}

fn streamed(pieces: galata_segments::Pieces) -> Vec<RecordBatch> {
    pieces.map(Result::unwrap).collect()
}

fn payload_bytes(batch: &RecordBatch) -> usize {
    let payload: &BinaryArray = batch.column(2).as_any().downcast_ref().unwrap();
    payload.value_data().len()
}

#[test]
fn a_streamed_segment_is_the_segment_read_whole() {
    let dir = tempfile::tempdir().unwrap();
    // 60 MB of 600 KB rows, and a segment of short ones.
    for (rows, width) in [(100, 600_000), (3_000, 200)] {
        let path = wide_segment(&dir.path().join(format!("w{width}")), rows, width);
        let pieces = streamed(stream_segment(&path).unwrap());
        assert_eq!(
            record_rows(&pieces),
            record_rows(&read_segment(&path).unwrap())
        );
        assert_eq!(record_rows(&pieces).len(), rows);
        for piece in &pieces {
            assert!(payload_bytes(piece) <= BATCH_BYTES);
        }
    }
}

#[test]
fn a_streamed_range_is_the_range_read_whole_and_decodes_no_group_it_rules_out() {
    let dir = tempfile::tempdir().unwrap();
    let path = wide_segment(dir.path(), 200, 600_000);
    let total = Segment::open(&path).unwrap().row_groups();
    assert!(total >= 3, "{total} row groups");

    let second = 1_000_000;
    let ranges = [
        (0, 200 * second),            // everything
        (10 * second, 20 * second),   // inside the first group
        (60 * second, 130 * second),  // across groups, inside the segment
        (199 * second, 500 * second), // the last row and beyond
        (300 * second, 400 * second), // nothing
        (-5 * second, second),        // before the first row and it
    ];
    let mut pruned = 0;
    for (from, to) in ranges {
        let pieces = streamed(stream_segment_range(&path, from, to).unwrap());
        let whole = read_segment_range(&path, from, to).unwrap();
        assert_eq!(record_rows(&pieces), record_rows(&whole), "{from}..{to}");

        // The rows that came back are those of the groups the range selects,
        // and of no other.
        let (selected, all) = row_groups_for_range(&path, from, to).unwrap();
        assert_eq!(all, total);
        let segment = Segment::open(&path).unwrap();
        let groups = segment.groups_for_range(from, to);
        assert_eq!(groups.len(), selected);
        let rows: usize = groups.iter().map(|g| segment.rows_in(*g)).sum();
        assert_eq!(record_rows(&pieces).len(), rows, "{from}..{to}");
        if selected < total {
            pruned += 1;
        }

        // Filtered to the range, both are the full read filtered to it.
        let wanted: Vec<_> = record_rows(&read_segment(&path).unwrap())
            .into_iter()
            .filter(|row| row.1 >= from && row.1 < to)
            .collect();
        let got: Vec<_> = record_rows(&pieces)
            .into_iter()
            .filter(|row| row.1 >= from && row.1 < to)
            .collect();
        assert_eq!(got, wanted, "{from}..{to}");
    }
    assert!(pruned >= 4, "only {pruned} ranges left a group undecoded");
}

#[test]
fn a_segment_written_as_one_row_group_is_streamed_within_the_bound() {
    let dir = tempfile::tempdir().unwrap();
    let path = one_group_segment(dir.path(), 100, 600_000);
    assert_eq!(Segment::open(&path).unwrap().row_groups(), 1);

    let pieces = streamed(stream_segment(&path).unwrap());
    assert!(pieces.len() >= 7, "{} pieces", pieces.len());
    for piece in &pieces {
        assert!(payload_bytes(piece) <= BATCH_BYTES);
    }
    assert_eq!(
        record_rows(&pieces),
        record_rows(&read_segment(&path).unwrap())
    );

    // A range still reads it: the one group holds every receipt.
    let ranged = streamed(stream_segment_range(&path, 40_000_000, 41_000_000).unwrap());
    assert_eq!(
        record_rows(&ranged),
        record_rows(&read_segment_range(&path, 40_000_000, 41_000_000).unwrap())
    );
    assert_eq!(record_rows(&ranged).len(), 100);
}
