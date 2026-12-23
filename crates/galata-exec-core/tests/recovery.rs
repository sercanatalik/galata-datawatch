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
