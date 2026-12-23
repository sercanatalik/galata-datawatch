//! Recovery across account snapshot boundaries.
use galata_exec_core::{Child, Event, Operation, recovery::Snapshot};
use galata_wire::execution::{Mode, Owner, Permission, Scoped};
use std::collections::{BTreeMap, BTreeSet};

#[test]
fn recover_across_dispatch_and_ack() {
    let scope = Scoped {
        venue: "hyperliquid".parse().unwrap(),
        alias: "alice".parse().unwrap(),
        ticker: "BTC".parse().unwrap(),
        owner: Owner::Strategy("maker".into()),
        permission: Permission::NativeOnly,
        intent_id: "i".into(),
        logical_id: "l".into(),
        value: 10.into(),
    };
    let mut s = Snapshot::new(scope.venue.clone(), scope.alias.clone(), ());
    let c = Child::new(scope, "child".into(), "client".into(), Mode::Native).unwrap();
    s.reserve(c.clone()).unwrap();
    let crash = |s: &Snapshot<()>| {
        serde_json::from_slice::<Snapshot<()>>(&serde_json::to_vec(s).unwrap()).unwrap()
    };
    s = crash(&s);
    assert!(s.reserve(c.clone()).is_err());
    let positions = BTreeMap::new();
    let empty = BTreeSet::new();
    assert!(s.reconciled(&positions, &empty));
    s.stage("child", 1, Event::Request(1, Operation::Place))
        .unwrap();
    s = crash(&s);
    assert!(!s.reconciled(&positions, &empty));
    s.stage("child", 2, Event::Lost(1)).unwrap();
    let open = BTreeSet::from([("client".into(), "42".into())]);
    assert!(!s.reconciled(&positions, &open));
    s.stage("child", 3, Event::Accepted(1, "42".into()))
        .unwrap();
    s = crash(&s);
    assert!(s.reconciled(&positions, &open));
    assert!(!s.reconciled(&positions, &empty));
    assert!(!s.reconciled(&BTreeMap::from([("BTC".into(), 1.into())]), &open));
    assert!(s.reserve(c).is_err());
}

#[test]
fn lost_amendment_requires_consistent_receipts_and_keeps_racing_fills() {
    use galata_exec_core::recovery::{Fact, Observation};
    use galata_wire::{Side, execution::State};
    let make = |fact| Observation {
        venue: "hyperliquid".parse().unwrap(),
        alias: "alice".parse().unwrap(),
        ticker: "BTC".parse().unwrap(),
        client: "client".into(),
        order: "42".into(),
        at: 5,
        fact,
    };
    let scope = Scoped {
        venue: "hyperliquid".parse().unwrap(),
        alias: "alice".parse().unwrap(),
        ticker: "BTC".parse().unwrap(),
        owner: Owner::Strategy("maker".into()),
        permission: Permission::NativeOnly,
        intent_id: "i".into(),
        logical_id: "l".into(),
        value: 10.into(),
    };
    let mut s = Snapshot::new(scope.venue.clone(), scope.alias.clone(), ());
    s.reserve_directed(
        Child::new(scope, "child".into(), "client".into(), Mode::Native).unwrap(),
        Side::Bid,
    )
    .unwrap();
    for e in [
        Event::Request(1, Operation::Place),
        Event::Accepted(1, "42".into()),
        Event::Request(2, Operation::Amend(7.into())),
        Event::Lost(2),
    ] {
        s.stage("child", 1, e).unwrap();
    }
    let bytes = serde_json::to_vec(&s).unwrap();
    let s: Snapshot<()> = serde_json::from_slice(&bytes).unwrap();
    let fill = || make(Fact::Trade("trade".into(), Side::Bid, 7.into()));
    let s = s.observe([fill(), fill()]).unwrap();
    let positions = BTreeMap::from([("BTC".into(), 7.into())]);
    let open = BTreeSet::from([("client".into(), "42".into())]);
    assert!(!s.reconciled(&positions, &open));
    let ack = |revision, total: i32, accepted| {
        make(Fact::Amendment {
            revision,
            total: total.into(),
            accepted,
        })
    };
    assert!(s.clone().observe([ack(1, 7, true)]).is_err());
    assert!(s.clone().observe([ack(2, 8, true)]).is_err());
    let done = s
        .clone()
        .observe([ack(2, 7, true), ack(2, 7, true), fill()])
        .unwrap();
    assert!(done.reconciled(&positions, &BTreeSet::new()));
    assert_eq!(
        done.child("child").unwrap().report().value.state,
        State::Filled
    );
    assert!(done.observe([ack(2, 7, false)]).is_err());
    let mut live = s.observe([ack(2, 7, false)]).unwrap();
    assert!(live.reconciled(&positions, &open));
    live.stage("child", 8, Event::Request(3, Operation::Cancel))
        .unwrap();
    assert!(
        live.stage("child", 9, Event::Accepted(3, "43".into()))
            .is_err()
    );
    live.stage("child", 9, Event::Accepted(3, "42".into()))
        .unwrap();
    assert!(
        live.stage("child", 10, Event::Accepted(3, "43".into()))
            .is_err()
    );
    assert!(live.reconciled(&positions, &BTreeSet::new()));
}
