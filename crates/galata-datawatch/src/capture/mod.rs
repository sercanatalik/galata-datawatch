//! The capture process: the loop that owns the clock, and everything it drives.
//!
//! **The loop owns the clock.** Every timestamp reaching a payload, a gap or a
//! status message originates from a [`Clock`](crate::capture::Clock) injected here; no component below
//! reads one, and `scripts/check-clock-discipline.sh` asserts it. That is what
//! lets rotation, flush and staleness be driven at controlled times without
//! waiting.
//!
//! **Level-triggered everywhere.** Subscriptions converge toward a declared set
//! and status is a full snapshot on a timer. *A component that reacts to events
//! is wrong after any event it missed.*

pub mod clock;
pub mod coverage;
#[cfg(feature = "capture")]
/// **Behind the `rh-chain` feature**: the only cursor venue in-tree.
#[cfg(feature = "rh-chain")]
pub mod cursor;
pub mod import;
#[cfg(feature = "capture")]
pub mod poll;
pub mod run;
pub mod session;
pub mod spend;
pub mod status;
pub mod subscriptions;
pub mod walk;
pub mod watchlist;

pub use clock::{Clock, SystemClock, TestClock};
pub use coverage::Coverage;
#[cfg(feature = "capture")]
#[cfg(feature = "rh-chain")]
pub use cursor::Pass;
pub use import::{ImportError, ImportedPage, verified_pages};
#[cfg(feature = "capture")]
pub use poll::{Polls, Refusal};
pub use run::{
    Capture, CaptureError, Fetch, FetchFailure, FetchResult, PROMPT_AFTER_MICROS, Rebuild, Staging,
    WalkRequest, Wiring,
};
pub use session::{Act, Session};
pub use status::{Connection, PairState, PairStatus, StagingStatus, Status, StatusFile};
pub use subscriptions::{Held, Outcome, Retirement};
pub use walk::{
    Ask, FailedFetch, Step, Walk, WalkInterval, WalkOutcome, WalkWidthError, walk_items,
};
