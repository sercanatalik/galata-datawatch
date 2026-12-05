//! **What does a ledger's start cost on a record compacted before labels were
//! kept?**
//!
//! ```text
//! cargo run --release --example restore-labels -- <copy of a ledger root> <venue>
//! ```
//!
//! Runs what a start runs before it reads its record
//! (`keep-segment-labels-through-compaction`): the walk of every segment
//! under each of the venue's account directories, one footer each, and the
//! restore of those that state no account from their directory's other
//! segments. It needs no credential: the labels come from the record's own
//! segments, so the check against the address resolved now is left out.
//!
//! **It rewrites segments. Run it on a copy**, never on a ledger's root
//! while its ledger runs: the ledger is the one writer of its venue's
//! directories.
//!
//! Prints what the walk found, what the restore did, how long each took, and
//! on Linux the process's peak resident memory (`VmHWM`). Linux is where to
//! measure: it is where the containers' limits apply
//! (`crates/galata-segments/examples/wide.rs` says why). One run per process,
//! so the peak is this run's.
//!
//! A second run over the same copy finds nothing to restore and rewrites
//! nothing, which is every later start.

use std::path::Path;
use std::time::Instant;

use galata_datawatch::ledger::{restore, walk};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [root, venue] = args.as_slice() else {
        return Err("usage: restore-labels <copy of a ledger root> <venue>".into());
    };

    let started = Instant::now();
    let walked = walk(Path::new(root), venue);
    let walk_secs = started.elapsed().as_secs_f64();
    let segments: usize = walked.iter().map(|s| s.segments).sum();
    let unlabelled: usize = walked.iter().map(|s| s.unlabelled.len()).sum();
    let unread: usize = walked.iter().map(|s| s.unread.len()).sum();
    // Counts only: an account's alias is not this example's to print.
    let agreeing = walked
        .iter()
        .filter(|s| s.stated.len() == 1 && s.stated.keys().all(|(alias, _)| *alias == s.alias))
        .count();
    println!(
        "walked {} account directories in {walk_secs:.1} s: {segments} footers read, \
         {unlabelled} segments stating no account, {unread} unread; {agreeing} directories \
         state one account, their own",
        walked.len()
    );

    let started = Instant::now();
    let restored = restore(&walked);
    println!(
        "restored {} segments holding {} rows in {:.1} s; {} left stating no account, in {} \
         directories",
        restored.restored,
        restored.rows,
        started.elapsed().as_secs_f64(),
        restored.left,
        restored.left_in.len()
    );
    match peak_kib() {
        Some(kib) => println!("peak resident {:.0} MiB", kib as f64 / 1024.0),
        None => println!("peak resident: not stated on this system; measure on Linux"),
    }
    Ok(())
}

/// This process's peak resident memory, where the system states it.
fn peak_kib() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    status
        .lines()
        .find(|l| l.starts_with("VmHWM:"))?
        .split_whitespace()
        .nth(1)?
        .parse()
        .ok()
}
