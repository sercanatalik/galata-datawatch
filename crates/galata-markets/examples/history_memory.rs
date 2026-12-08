//! What one account history costs galata-markets, from a copy of the
//! ledger's projection: the rows read, the rows inside the window, and the
//! time taken. Run under `/usr/bin/time -l` (macOS) or read VmHWM (Linux) for
//! the peak memory.
//!
//! ```sh
//! cargo run --release -p galata-markets --example history_memory -- \
//!     <projection root> <venue> <alias> positions|position_state <from micros> <to micros>
//! ```
//!
//! It reads the projection as `accounts::rows_between` does and turns the
//! rows into an answer's rows as `accounts::join` does; it asks no broker.

use std::path::PathBuf;
use std::time::Instant;

use galata_markets::accounts;
use galata_wire::Kind;

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [root, venue, alias, kind, from, to] = &args[..] else {
        eprintln!(
            "usage: history_memory <root> <venue> <alias> positions|position_state <from> <to>"
        );
        std::process::exit(2);
    };
    let kind = match kind.as_str() {
        "positions" => Kind::Positions,
        "position_state" => Kind::PositionState,
        other => panic!("not a snapshot kind: {other}"),
    };
    let window: (i64, i64) = (from.parse().expect("from"), to.parse().expect("to"));
    let started = Instant::now();
    let read = accounts::projection_window(&PathBuf::from(root), venue, alias, kind, window)
        .expect("the projection reads");
    let read_rows = read.as_ref().map_or(0, |b| b.num_rows());
    let history = accounts::join(
        kind,
        venue,
        alias,
        read.as_ref(),
        &[],
        0,
        window,
        usize::MAX,
    )
    .expect("the join answers");
    println!(
        "read {read_rows} rows, answered {} inside the window, bound {:?}, in {:?}",
        history.rows.len(),
        history.bound,
        started.elapsed()
    );
}
