//! Native TWAP state shared by execution, recovery and reporting.
use galata_wire::{
    Num as Decimal, Side,
    exec::window::OrderUpdate,
    execution::{Error, Instruction, Mode, Product, Route},
};
use std::collections::BTreeSet;
/// **A TWAP galata-exec started and takes as running** (`twap-orders`): the
/// venue's id of it, whose it is, and what it was asked to fill. Held until
/// it is cancelled, filled, or its length has passed (design D10).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Twap {
    /// The shared account.
    pub alias: String,
    /// The venue's TWAP id: what its slices' fills carry.
    pub twap_id: u64,
    /// galata's client id for it.
    pub cloid: String,
    /// The client that placed it.
    pub client: String,
    /// The strategy its fills belong to.
    pub strategy: String,
    /// The instrument, as the bus names it.
    pub ticker: galata_wire::Ticker,
    /// The dex, where it is not the main.
    pub dex: Option<String>,
    /// The venue's coin name.
    pub coin: String,
    /// Its side.
    pub side: Side,
    /// Its total size.
    pub size: Decimal,
    /// What its slices have filled, as seen since it was started or taken
    /// back after a restart.
    pub filled: Decimal,
    /// The trade ids of the slice fills counted in `filled`: a fill read
    /// from the venue at a restart and replayed by the account window is
    /// counted once.
    pub counted: BTreeSet<String>,
    /// Its length, in minutes.
    pub minutes: u32,
    /// When it was started, in ms.
    pub started_ms: u64,
}

/// How long after a TWAP's length has passed it is still taken as running:
/// the venue's last slice and its fill arriving.
pub const TWAP_GRACE_MS: u64 = 120_000;

impl Twap {
    /// When its length has passed, and the grace after it, in ms.
    pub fn ends_ms(&self) -> u64 {
        self.started_ms
            .saturating_add(u64::from(self.minutes) * 60_000)
            .saturating_add(TWAP_GRACE_MS)
    }

    /// What its slices have yet to fill.
    pub fn remaining(&self) -> Decimal {
        (self.size - self.filled).max(Decimal::ZERO)
    }

    /// As the client's open set lists it.
    pub fn open_order(&self) -> galata_wire::exec::window::OpenOrder {
        galata_wire::exec::window::OpenOrder {
            coin: self.coin.clone(),
            side: self.side,
            cloid: self.cloid.clone(),
            order_id: self.twap_id.to_string(),
            remaining: Some(self.remaining()),
            price: None,
            trigger: None,
            twap: true,
        }
    }
}

/// The longest a TWAP can still be running after it was recorded: the
/// venue's longest length and the grace. An older record names one that has
/// ended, and is never cancelled again.
pub const TWAP_RECORD_LIVE_MS: u64 =
    *galata_wire::exec::checks::TWAP_MINUTES.end() as u64 * 60_000 + TWAP_GRACE_MS;

/// Reject all schedules except supported native TWAPs with a valid duration.
pub fn resolve(route: Route, product: Product, instruction: Instruction) -> Result<Mode, Error> {
    let Instruction::Twap(minutes) = instruction else {
        return Err(Error::Unsupported);
    };
    if !galata_wire::exec::checks::TWAP_MINUTES.contains(&minutes) {
        return Err(Error::Invalid);
    }
    route
        .support(&product, &instruction, None)
        .require(galata_wire::execution::Permission::NativeOnly)
}

impl Twap {
    /// True exactly when a new slice completes the schedule.
    pub fn slice(&mut self, id: &str, size: Decimal) -> bool {
        if self.filled >= self.size
            || id.trim().is_empty()
            || size <= Decimal::ZERO
            || self.counted.contains(id)
        {
            return false;
        }
        let Some(total) = self.filled.checked_add(size) else {
            return false;
        };
        self.counted.insert(id.into());
        self.filled = total;
        self.filled >= self.size
    }
    /// Legacy-compatible report with caller-supplied observation time.
    pub fn update(&self, status: &str, reason: Option<String>, at_ms: u64) -> OrderUpdate {
        OrderUpdate {
            cloid: self.cloid.clone(),
            order_id: Some(self.twap_id.to_string()),
            by: "exec".into(),
            status: status.into(),
            coin: Some(self.coin.clone()),
            side: Some(self.side),
            size: Some(self.size),
            remaining: Some(self.remaining()),
            price: None,
            reduce_only: false,
            trigger: None,
            reason,
            twap: true,
            minutes: Some(self.minutes),
            at_ms,
        }
    }
}
#[test]
fn reserved_and_managed_schedules_are_unavailable() {
    for i in [Instruction::Vwap, Instruction::Iceberg] {
        assert_eq!(
            resolve(Route::HyperliquidClient, Product::Perpetual, i),
            Err(Error::Unsupported)
        );
    }
    assert_eq!(
        resolve(Route::Paper, Product::Perpetual, Instruction::Twap(60)),
        Err(Error::Unsupported)
    );
    assert_eq!(
        resolve(
            Route::HyperliquidClient,
            Product::Perpetual,
            Instruction::Twap(60)
        ),
        Ok(Mode::Native)
    );
}

#[test]
fn a_slice_is_counted_once_and_only_when_well_formed() {
    let mut twap = Twap {
        alias: "acct".into(),
        twap_id: 1,
        cloid: "0x01".into(),
        client: "mcp".into(),
        strategy: "s1".into(),
        ticker: galata_wire::Ticker::new("BTC").unwrap(),
        dex: None,
        coin: "BTC".into(),
        side: Side::Bid,
        size: Decimal::MAX,
        filled: Decimal::ZERO,
        counted: BTreeSet::new(),
        minutes: 30,
        started_ms: 0,
    };
    let half = Decimal::MAX / Decimal::TWO;
    assert!(!twap.slice("t1", half));
    assert!(
        !twap.slice("t1", half),
        "a repeated trade id is counted once"
    );
    assert!(
        !twap.slice(" ", Decimal::ONE),
        "a blank trade id is skipped"
    );
    assert!(
        !twap.slice("t2", -Decimal::ONE),
        "a negative size is skipped"
    );
    assert_eq!(twap.filled, half);
    // A slice that would overflow the count is skipped, not saturated.
    assert!(!twap.slice("t3", Decimal::MAX));
    assert_eq!(twap.filled, half);
    assert!(!twap.counted.contains("t3"));
}
