//! What a segment states about itself survives being rewritten
//! (`keep-segment-labels-through-compaction`).
//!
//! A writer states labels in a segment's footer: whose rows these are. Until
//! 2026-12-05 a merge wrote its replacement without them, so every closed
//! hour and closed day of the ledger's record read back as nobody's. Held
//! here: a merge states what its inputs stated, a set whose inputs disagree
//! is left whole, and a segment that lost its labels can be given them again
//! under its own name with its rows as they were.

use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow::array::{BinaryArray, Int64Array};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use galata_segments::{
    Codec, Cursor, HOUR_MICROS, PRUNE_COLUMN, ROW_GROUP_BYTES, Segment, SegmentWriter,
    compact_closed, compact_closed_hours, compact_partition, labels, list_segments, read_segment,
    relabel, row_groups_for_range, write_segment, write_segment_labelled,
};

const TODAY: &str = "2026-09-27";
const TOMORROW: &str = "2026-09-28";
/// 2026-09-27T00:00:00Z.
const MIDNIGHT: i64 = 1_790_467_200_000_000;

const WHO: &str = "who";
const WHO_FP: &str = "who.fp";

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("recv_micros", DataType::Int64, false),
        Field::new("payload", DataType::Binary, false),
    ]))
}

/// One row a receipt time, its payload `width` bytes naming that time.
fn rows(micros: &[i64], width: usize) -> RecordBatch {
    let payloads: Vec<Vec<u8>> = micros
        .iter()
        .map(|m| {
            format!("{{\"at\":{m}}},")
                .bytes()
                .cycle()
                .take(width)
                .collect()
        })
        .collect();
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(micros.to_vec())),
            Arc::new(BinaryArray::from_iter_values(
                payloads.iter().map(Vec::as_slice),
            )),
        ],
    )
    .unwrap()
}

fn cursor(first: i64, last: i64, seq: u64) -> Cursor {
    Cursor::Time {
        first_micros: first,
        last_micros: last,
        pid: 4711,
        seq,
    }
}

fn account(alias: &'static str, fp: &'static str) -> [(&'static str, &'static str); 2] {
    [(WHO, alias), (WHO_FP, fp)]
}

fn stated(alias: &str, fp: &str) -> Vec<(String, String)> {
    vec![
        (WHO.to_string(), alias.to_string()),
        (WHO_FP.to_string(), fp.to_string()),
    ]
}

/// One flush holding its two endpoints as rows, stating `who` where given.
fn flush(dir: &Path, first: i64, last: i64, seq: u64, who: &[(&str, &str)]) -> PathBuf {
    write_segment_labelled(
        dir,
        cursor(first, last, seq),
        &rows(&[first, last], 24),
        Codec::Zstd,
        &[PRUNE_COLUMN],
        who,
    )
    .unwrap()
}

fn at(hour: i64, micros: i64) -> i64 {
    MIDNIGHT + hour * HOUR_MICROS + micros
}

/// Three flushes in one hour of today.
fn hour_of_flushes(dir: &Path, hour: i64, who: &[(&str, &str)]) {
    for i in 0..3 {
        let first = at(hour, i * 2_000_000);
        flush(dir, first, first + 1_000, (hour * 10 + i) as u64, who);
    }
}

/// Every receipt time a partition holds, in listing order then file order.
fn receipts(dir: &Path) -> Vec<i64> {
    list_segments(dir)
        .iter()
        .flat_map(|(_, path)| receipts_of(path))
        .collect()
}

fn receipts_of(path: &Path) -> Vec<i64> {
    read_segment(path)
        .unwrap()
        .iter()
        .flat_map(|batch| {
            let column: &Int64Array = batch.column(0).as_any().downcast_ref().unwrap();
            column.values().to_vec()
        })
        .collect()
}

/// Every file in a directory, temporaries included, by name and bytes.
fn everything(dir: &Path) -> Vec<(String, Vec<u8>)> {
    let mut out: Vec<(String, Vec<u8>)> = std::fs::read_dir(dir)
        .unwrap()
        .flatten()
        .map(|e| {
            (
                e.file_name().to_string_lossy().into_owned(),
                std::fs::read(e.path()).unwrap(),
            )
        })
        .collect();
    out.sort();
    out
}

fn the_one_segment(dir: &Path) -> PathBuf {
    let listed = list_segments(dir);
    assert_eq!(listed.len(), 1, "{listed:?}");
    listed[0].1.clone()
}

#[test]
fn a_closed_hour_of_one_accounts_segments_merges_into_one_stating_it() {
    let root = tempfile::tempdir().unwrap();
    let dir = root
        .path()
        .join(format!("account=acct/kind=fills/date={TODAY}"));
    hour_of_flushes(&dir, 10, &account("acct", "9f"));
    let before = receipts(&dir);

    let done = compact_closed_hours(root.path(), TODAY, at(11, 0), Codec::Zstd).unwrap();
    assert_eq!((done.segments_before, done.segments_after), (3, 1));
    assert!(done.left.is_empty());

    let merged = the_one_segment(&dir);
    assert_eq!(labels(&merged).unwrap(), stated("acct", "9f"));
    assert_eq!(receipts(&dir), before, "each row once, in the same order");
}

#[test]
fn a_merged_segment_merged_again_still_states_it() {
    let root = tempfile::tempdir().unwrap();
    let dir = root
        .path()
        .join(format!("account=acct/kind=fills/date={TODAY}"));
    for hour in [9, 10, 11] {
        hour_of_flushes(&dir, hour, &account("acct", "9f"));
    }
    let before = receipts(&dir);
    compact_closed_hours(root.path(), TODAY, at(12, 0), Codec::Zstd).unwrap();
    let hours = list_segments(&dir);
    assert_eq!(hours.len(), 3);
    for (_, path) in &hours {
        assert_eq!(labels(path).unwrap(), stated("acct", "9f"));
    }

    // The day closes, and its merged hours are merged into one.
    let done = compact_closed(root.path(), TOMORROW, Codec::Zstd).unwrap();
    assert_eq!((done.segments_before, done.segments_after), (3, 1));
    assert_eq!(
        labels(&the_one_segment(&dir)).unwrap(),
        stated("acct", "9f")
    );
    assert_eq!(receipts(&dir), before);
}

#[test]
fn segments_stating_nothing_merge_into_what_a_merge_has_always_written() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join(format!("kind=quotes/date={TODAY}"));
    hour_of_flushes(&dir, 10, &[]);
    let inputs: Vec<PathBuf> = list_segments(&dir).into_iter().map(|(_, p)| p).collect();

    // What a merge wrote before it carried labels: the inputs' rows streamed
    // into a writer opened with none, under the span of their names.
    let expected = tempfile::tempdir().unwrap();
    let span = cursor(at(10, 0), at(10, 4_001_000), 0);
    let mut writer = SegmentWriter::create(expected.path(), span, schema(), Codec::Zstd).unwrap();
    for input in &inputs {
        for batch in read_segment(input).unwrap() {
            writer.write(&batch).unwrap();
        }
    }
    let expected = writer.finish().unwrap();

    compact_closed_hours(root.path(), TODAY, at(11, 0), Codec::Zstd).unwrap();
    let merged = the_one_segment(&dir);
    assert_eq!(merged.file_name(), expected.file_name());
    assert_eq!(
        std::fs::read(&merged).unwrap(),
        std::fs::read(&expected).unwrap(),
        "byte for byte what it was"
    );
    assert!(labels(&merged).unwrap().is_empty());
}

/// A closed day of three segments, the second stating `odd`.
fn mixed_day(dir: &Path, most: &[(&str, &str)], odd: &[(&str, &str)]) -> PathBuf {
    let base = MIDNIGHT - 5 * HOUR_MICROS;
    flush(dir, base, base + 1_000, 1, most);
    let odd = flush(dir, base + 2_000_000, base + 2_001_000, 2, odd);
    flush(dir, base + 4_000_000, base + 4_001_000, 3, most);
    odd
}

#[test]
fn a_segment_stating_no_account_beside_ones_that_do_leaves_the_set_as_it_was() {
    let root = tempfile::tempdir().unwrap();
    let yesterday = "date=2026-09-26";
    // Listed first, so the run meets the mixed partition before the other.
    let mixed = root.path().join(format!("account=acct/kind=a/{yesterday}"));
    let uniform = root.path().join(format!("account=acct/kind=b/{yesterday}"));
    let odd = mixed_day(&mixed, &account("acct", "9f"), &[]);
    mixed_day(&uniform, &account("acct", "9f"), &account("acct", "9f"));
    let before = everything(&mixed);
    let rows = receipts(&mixed);

    let done = compact_closed(root.path(), TODAY, Codec::Zstd).unwrap();
    assert_eq!(done.left, vec![mixed.clone()], "named as left");
    assert_eq!(
        everything(&mixed),
        before,
        "every segment as it was, and no partial file beside them"
    );
    // The run went on: the second partition is merged.
    assert_eq!(
        labels(&the_one_segment(&uniform)).unwrap(),
        stated("acct", "9f")
    );
    assert_eq!((done.segments_before, done.segments_after), (6, 4));

    // Asked again, it is left again.
    let again = compact_closed(root.path(), TODAY, Codec::Zstd).unwrap();
    assert_eq!(again.left, vec![mixed.clone()]);
    assert_eq!(everything(&mixed), before);

    // Once its segments state the same, it is merged.
    relabel(&odd, &account("acct", "9f"), Codec::Zstd).unwrap();
    let merged = compact_closed(root.path(), TODAY, Codec::Zstd).unwrap();
    assert!(merged.left.is_empty());
    assert_eq!(
        labels(&the_one_segment(&mixed)).unwrap(),
        stated("acct", "9f")
    );
    assert_eq!(receipts(&mixed), rows);
}

#[test]
fn segments_stating_different_accounts_are_not_merged_into_one() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("account=acct/kind=a/date=2026-09-26");
    mixed_day(&dir, &account("acct", "9f"), &account("acct", "11"));
    let before = everything(&dir);

    let done = compact_partition(&dir, Codec::Zstd).unwrap();
    assert_eq!(done.left, vec![dir.clone()]);
    assert_eq!(
        (done.segments_before, done.segments_after, done.rows),
        (3, 3, 0)
    );
    assert_eq!(everything(&dir), before);

    // One label of two differing is a difference too.
    let other = root.path().join("account=acct/kind=b/date=2026-09-26");
    mixed_day(&other, &account("acct", "9f"), &account("other", "9f"));
    assert_eq!(
        compact_partition(&other, Codec::Zstd).unwrap().left,
        vec![other.clone()]
    );
}

#[test]
fn a_mixed_hour_is_left_and_the_partitions_other_hours_are_merged() {
    let root = tempfile::tempdir().unwrap();
    let dir = root
        .path()
        .join(format!("account=acct/kind=fills/date={TODAY}"));
    hour_of_flushes(&dir, 9, &account("acct", "9f"));
    // Hour 10: one flush that states nothing among those that do.
    hour_of_flushes(&dir, 10, &account("acct", "9f"));
    let late = at(10, 30_000_000);
    flush(&dir, late, late + 1_000, 999, &[]);
    // Hour 11: mixed as well, so the partition is named once for two hours.
    hour_of_flushes(&dir, 11, &account("acct", "9f"));
    let later = at(11, 30_000_000);
    flush(&dir, later, later + 1_000, 998, &[]);
    let rows = receipts(&dir);

    let done = compact_closed_hours(root.path(), TODAY, at(12, 0), Codec::Zstd).unwrap();
    assert_eq!(done.left, vec![dir.clone()], "once, for both hours");
    // 3 + 4 + 4 before; hour 9 is one, hours 10 and 11 are as they were.
    assert_eq!((done.segments_before, done.segments_after), (11, 9));
    assert_eq!(receipts(&dir), rows);
    assert!(
        everything(&dir)
            .iter()
            .all(|(name, _)| !name.starts_with('.')),
        "no partial file is left behind"
    );
}

#[test]
fn a_relabelled_segment_has_its_name_its_rows_and_the_labels_given() {
    let dir = tempfile::tempdir().unwrap();
    // Several row groups' worth, written without labels.
    let micros: Vec<i64> = (0..40_000).map(|i| MIDNIGHT + i * 1_000).collect();
    let name = cursor(micros[0], micros[micros.len() - 1], 7);
    let path = write_segment(dir.path(), name, &rows(&micros, 24), Codec::Zstd).unwrap();
    assert!(labels(&path).unwrap().is_empty());

    // The same rows written fresh with the labels, elsewhere: what the
    // rewrite should be indistinguishable from to a range read.
    let fresh = tempfile::tempdir().unwrap();
    let fresh = write_segment_labelled(
        fresh.path(),
        name,
        &rows(&micros, 24),
        Codec::Zstd,
        &[PRUNE_COLUMN],
        &account("acct", "9f"),
    )
    .unwrap();

    let written = relabel(&path, &account("acct", "9f"), Codec::Zstd).unwrap();
    assert_eq!(written, micros.len());
    assert_eq!(the_one_segment(dir.path()), path, "the same name, alone");
    assert_eq!(
        receipts_of(&path),
        micros,
        "the same rows in the same order"
    );
    assert_eq!(labels(&path).unwrap(), stated("acct", "9f"));
    assert_eq!(
        everything(dir.path()).len(),
        1,
        "and no temporary beside it"
    );

    let groups = Segment::open(&path).unwrap().row_groups();
    assert!(groups > 1, "{groups} row groups");
    for (from, to) in [
        (micros[0], micros[10]),
        (micros[20_000], micros[20_500]),
        (micros[39_000], i64::MAX),
        (i64::MIN, i64::MAX),
        (0, 1),
    ] {
        assert_eq!(
            row_groups_for_range(&path, from, to).unwrap(),
            row_groups_for_range(&fresh, from, to).unwrap(),
            "[{from}, {to})"
        );
    }
    // Rewritten, it is the fresh write byte for byte.
    assert_eq!(
        std::fs::read(&path).unwrap(),
        std::fs::read(&fresh).unwrap()
    );
}

#[test]
fn a_relabel_states_exactly_the_labels_given() {
    let dir = tempfile::tempdir().unwrap();
    let path = flush(dir.path(), 10, 20, 1, &account("acct", "9f"));
    relabel(&path, &[(WHO, "acct")], Codec::Zstd).unwrap();
    assert_eq!(
        labels(&path).unwrap(),
        vec![(WHO.to_string(), "acct".to_string())]
    );
    relabel(&path, &[], Codec::Zstd).unwrap();
    assert!(labels(&path).unwrap().is_empty());
    assert_eq!(receipts_of(&path), vec![10, 20]);
}

#[test]
fn a_segment_written_as_one_large_row_group_comes_back_in_several() {
    let dir = tempfile::tempdir().unwrap();
    // 40 rows of 1 MiB in one row group, as a writer that bounds groups by
    // rows alone wrote a day of large answers.
    let micros: Vec<i64> = (0..40).map(|i| MIDNIGHT + i).collect();
    let name = cursor(micros[0], micros[39], 0);
    let path = dir.path().join(name.file_name());
    let mut writer =
        parquet::arrow::ArrowWriter::try_new(File::create(&path).unwrap(), schema(), None).unwrap();
    writer.write(&rows(&micros, 1 << 20)).unwrap();
    writer.close().unwrap();
    assert_eq!(Segment::open(&path).unwrap().row_groups(), 1);
    let before = read_segment(&path).unwrap();

    relabel(&path, &account("acct", "9f"), Codec::Zstd).unwrap();
    let segment = Segment::open(&path).unwrap();
    assert!(segment.row_groups() > 1, "{} groups", segment.row_groups());
    for group in 0..segment.row_groups() {
        assert!(segment.rows_in(group) << 20 <= ROW_GROUP_BYTES + (1 << 20));
    }
    assert_eq!(segment.labels(), stated("acct", "9f"));
    let after = read_segment(&path).unwrap();
    let whole = |batches: &[RecordBatch]| arrow::compute::concat_batches(&schema(), batches);
    assert_eq!(whole(&after).unwrap(), whole(&before).unwrap());
    // A minute at its end no longer decodes the day.
    let (selected, total) = row_groups_for_range(&path, micros[39], i64::MAX).unwrap();
    assert!(selected < total, "{selected} of {total}");
}

#[test]
fn a_rewrite_stopped_before_its_rename_leaves_the_segment_as_it_was() {
    let dir = tempfile::tempdir().unwrap();
    let name = cursor(10, 20, 1);
    let path = write_segment(dir.path(), name, &rows(&[10, 20], 24), Codec::Zstd).unwrap();
    let original = std::fs::read(&path).unwrap();

    // Stopped with its writer dropped: what an error part-way does.
    let mut stopped = SegmentWriter::create_labelled(
        dir.path(),
        name,
        schema(),
        Codec::Zstd,
        &[PRUNE_COLUMN],
        &account("acct", "9f"),
    )
    .unwrap();
    stopped.write(&rows(&[10], 24)).unwrap();
    drop(stopped);
    assert_eq!(
        everything(dir.path()),
        vec![(name.file_name(), original.clone())]
    );
    assert_eq!(
        receipts(dir.path()),
        vec![10, 20],
        "read whole, each row once"
    );

    // Killed: its temporary is left, part-written.
    let temporary = dir.path().join(name.temp_file_name());
    std::fs::write(&temporary, b"PAR1 and then nothing").unwrap();
    assert_eq!(the_one_segment(dir.path()), path, "listed once");
    assert_eq!(std::fs::read(&path).unwrap(), original);
    assert_eq!(receipts(dir.path()), vec![10, 20]);

    // The next rewrite of it succeeds, over what was left.
    relabel(&path, &account("acct", "9f"), Codec::Zstd).unwrap();
    assert_eq!(labels(&path).unwrap(), stated("acct", "9f"));
    assert_eq!(receipts(dir.path()), vec![10, 20]);
    assert!(!temporary.exists());
}

#[test]
fn a_path_that_is_not_a_segment_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("notes.parquet");
    std::fs::write(&path, b"x").unwrap();
    let refused = relabel(&path, &[], Codec::Zstd).unwrap_err();
    assert!(
        matches!(refused, galata_segments::SegmentError::NotASegment { .. }),
        "{refused}"
    );
    assert_eq!(std::fs::read(&path).unwrap(), b"x");
}
