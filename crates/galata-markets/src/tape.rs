//! **The tape, opened through one cache** for as long as galata-markets runs.
//!
//! A reader's bound is the newest durable position of each scope, which an
//! uncached open finds by walking every partition of the dataset: 2,298 day
//! partitions of candles on 2026-12-03, 0.83 s natively and about 5 s a
//! request in the container, so the watcher's market update, two or three
//! candle requests per market, took four and a half minutes. Through a label
//! cache kept for the process, a warm open reads 0.11 s. The cache answers
//! a segment from its footer only while its size and time are unchanged, so
//! it is as current as an uncached open.

use std::path::Path;
use std::sync::OnceLock;

use galata_datawatch::tape::reader::LabelCache;
use galata_datawatch::tape::{ReadError, Reader};

/// The one cache: every root and scope, by segment path.
fn labels() -> &'static LabelCache {
    static LABELS: OnceLock<LabelCache> = OnceLock::new();
    LABELS.get_or_init(LabelCache::default)
}

/// A bounded reader over `root`'s `scopes`, its bound read through the cache.
pub fn open(root: &Path, scopes: &[&str]) -> Result<Reader, ReadError> {
    Reader::open_cached(root, scopes, labels())
}
