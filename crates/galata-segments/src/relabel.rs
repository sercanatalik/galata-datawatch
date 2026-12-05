//! Making a segment state its labels again, under its own name.
//!
//! A label is what a writer says a segment is: whose rows it holds. A tool
//! that rewrites a segment and does not state them again leaves a segment
//! that reads as nobody's, which is what every merge did until 2026-12-05
//! ([the `compact` module](mod@crate::compact)). This is the repair: the same
//! rows, in the same order, under the same name, stating the labels given.
//!
//! **Right for a segment a tool rewrote without its labels**, where the
//! caller knows what they were from somewhere that still states them: the
//! partition's other segments. **Wrong for changing whose rows a segment
//! holds.** A label is a statement about rows already written; rows recorded
//! for one account do not become another's by saying so, and a caller that
//! guesses is writing the guess into the one place a reader takes as fact.
//!
//! **The order is compaction's.** The replacement is written to the
//! segment's temporary name, synced, and renamed over the original, so at
//! every moment the name holds the segment as it was or as it now is. An
//! interrupted rewrite leaves the original and, where the process was
//! killed, a temporary no listing takes for a segment; the next rewrite of
//! that segment writes over it.

use std::path::Path;

use crate::cursor::Cursor;
use crate::error::SegmentError;
use crate::reader::stream_segment;
use crate::writer::{Codec, SegmentWriter};

/// Rewrite the segment at `path` so that it states exactly `labels`, and
/// return the rows it holds.
///
/// Its name, its rows and their order are unchanged. The footer states bounds
/// for the columns it stated them for, so a range read selects no more of it
/// than before; row groups are cut where this crate's writer cuts them
/// ([`crate::ROW_GROUP_BYTES`], [`crate::MAX_ROW_GROUP_ROWS`]), so a segment
/// written as one large row group comes back in several.
///
/// **A bounded piece at a time** ([`stream_segment`]): what is held is a piece
/// and the row group being written, whatever the segment weighs.
///
/// A segment already stating exactly these labels is still rewritten: the
/// caller, who has read the footer to know what to state, is who knows there
/// is nothing to do.
pub fn relabel(path: &Path, labels: &[(&str, &str)], codec: Codec) -> Result<usize, SegmentError> {
    let not_a_segment = || SegmentError::NotASegment {
        path: path.to_path_buf(),
    };
    let cursor = path
        .file_name()
        .and_then(|name| name.to_str())
        .and_then(Cursor::parse)
        .ok_or_else(not_a_segment)?;
    let dir = path.parent().ok_or_else(not_a_segment)?;

    let pieces = stream_segment(path)?;
    let pruned = pieces.segment().pruned_columns();
    let pruned: Vec<&str> = pruned.iter().map(String::as_str).collect();
    let mut writer = SegmentWriter::create_labelled(
        dir,
        cursor,
        pieces.segment().schema(),
        codec,
        &pruned,
        labels,
    )?;
    for piece in pieces {
        writer.write(&piece?)?;
    }
    let rows = writer.rows();
    writer.finish()?;
    Ok(rows)
}
