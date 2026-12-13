//! **Who placed a fill or an order** (`account-data-access`: "An account's
//! fills and orders say who placed them", "A fill takes its order's maker",
//! "A protective order and its fills are marked").
//!
//! An order's venue client id bears a mark: a granted client's (`gc` and its
//! number) or an algo's (`ga` and its number), or neither. galata-markets
//! decodes it, with the client names [`galata_wire::client_id`] fixes and the
//! algo names the registry kept ([`crate::algos::Numbers`]), into
//!
//! ```json
//! "placed_by": {"by": "client" | "algo" | "outside" | "unknown",
//!               "name": "desk" | "example-algo-1" | null,
//!               "number": 7 | null}
//! ```
//!
//! and `protective`: a client's take-profit or stop-loss, as the venue states
//! it (a trigger, reduce-only), on its order and on every fill of it.
//!
//! A fill carries its order's client id where the ledger stamped it
//! (`client_id` on `fills`). A fill without one takes its order's from the
//! `order_updates` rows read for the same window; with neither, it is
//! `unknown`: the order is not held.

use std::collections::HashMap;

use galata_wire::Kind;
use galata_wire::client_id::{self, Placed};
use serde_json::{Value, json};

use crate::algos::Numbers;
use crate::rows::Row;

/// What an order is known by when its fills are marked: its client id and
/// the venue's flags, by the venue's order id.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Known {
    /// The venue client id it was placed with.
    pub client_id: Option<String>,
    /// Whether the venue states it is a trigger order.
    pub is_trigger: Option<bool>,
    /// Whether the venue states it is reduce-only.
    pub reduce_only: Option<bool>,
}

/// The orders `rows` (order or order-update rows) state, by order id: the
/// last row of each wins.
pub fn known_orders(rows: &[Row]) -> HashMap<String, Known> {
    let mut known = HashMap::new();
    for row in rows {
        let Some(id) = row.get("order_id").and_then(Value::as_str) else {
            continue;
        };
        known.insert(
            id.to_string(),
            Known {
                client_id: text(row, "client_id"),
                is_trigger: row.get("is_trigger").and_then(Value::as_bool),
                reduce_only: row.get("reduce_only").and_then(Value::as_bool),
            },
        );
    }
    known
}

fn text(row: &Row, column: &str) -> Option<String> {
    row.get(column).and_then(Value::as_str).map(str::to_string)
}

/// `placed_by` for an order whose client id is `cloid`.
pub fn placed_by(cloid: Option<&str>, numbers: &Numbers) -> Value {
    match Placed::of(cloid) {
        Placed::Client(id) => match client_id::name_of(id.number) {
            Some(name) => json!({"by": "client", "name": name, "number": id.number}),
            // A mark with a number galata never gave: placed by hand.
            None => json!({"by": "outside", "name": null, "number": null}),
        },
        Placed::Algo(id) => {
            let name = cloid
                .and_then(|c| numbers.of(c))
                .map(|(algo, _strategy)| algo);
            json!({"by": "algo", "name": name, "number": id.number})
        }
        Placed::Neither => json!({"by": "outside", "name": null, "number": null}),
    }
}

/// `placed_by` where the order is not held.
pub fn unknown() -> Value {
    json!({"by": "unknown", "name": null, "number": null})
}

fn is_client(number: u16) -> bool {
    client_id::name_of(number).is_some()
}

/// Whether an order with this client id and these flags is a client's
/// take-profit or stop-loss: the one rule galata-exec reads it by.
pub fn protective(
    cloid: Option<&str>,
    is_trigger: Option<bool>,
    reduce_only: Option<bool>,
) -> bool {
    client_id::is_protective(cloid, is_trigger, reduce_only, is_client)
}

/// **Mark rows of `kind`** with `placed_by` and `protective`: an order row
/// from its own client id and flags; a fill row from its stamped client id,
/// else its order's in `orders`, its flags always its order's.
pub fn mark(rows: &mut [Row], kind: Kind, numbers: &Numbers, orders: &HashMap<String, Known>) {
    match kind {
        Kind::Orders | Kind::OrderUpdates => {
            for row in rows {
                let cloid = text(row, "client_id");
                let by = placed_by(cloid.as_deref(), numbers);
                let shields = protective(
                    cloid.as_deref(),
                    row.get("is_trigger").and_then(Value::as_bool),
                    row.get("reduce_only").and_then(Value::as_bool),
                );
                row.insert("placed_by".into(), by);
                row.insert("protective".into(), Value::Bool(shields));
            }
        }
        Kind::Fills => {
            for row in rows {
                let order = text(row, "order_id").and_then(|id| orders.get(&id));
                let stamped = text(row, "client_id");
                let cloid = stamped
                    .clone()
                    .or_else(|| order.and_then(|o| o.client_id.clone()));
                let by = match (&cloid, order, &stamped) {
                    (Some(_), _, _) => placed_by(cloid.as_deref(), numbers),
                    // Held, with no client id: placed outside galata.
                    (None, Some(_), _) => placed_by(None, numbers),
                    (None, None, _) => unknown(),
                };
                let shields = order
                    .is_some_and(|o| protective(cloid.as_deref(), o.is_trigger, o.reduce_only));
                row.insert("placed_by".into(), by);
                row.insert("protective".into(), Value::Bool(shields));
            }
        }
        _ => {}
    }
}

/// **Mark one live envelope** as it goes out on the account stream: a fill,
/// an order or an order update gains `placed_by` and `protective` beside its
/// event. A fill on the stream carries no client id of its own and its order
/// is not held there, so it is `unknown`, and not protective. Anything else,
/// or a payload that does not read, goes out as it came.
pub fn mark_live(payload: &str, numbers: &Numbers) -> Option<String> {
    let mut envelope: Value = serde_json::from_str(payload).ok()?;
    let event = envelope.get("event")?.as_object()?;
    let (tag, body) = event.iter().next()?;
    let (by, shields) = match tag.as_str() {
        "Order" | "OrderUpdate" => {
            let cloid = body.get("client_id").and_then(Value::as_str);
            (
                placed_by(cloid, numbers),
                protective(
                    cloid,
                    body.get("is_trigger").and_then(Value::as_bool),
                    body.get("reduce_only").and_then(Value::as_bool),
                ),
            )
        }
        "Fill" => (unknown(), false),
        _ => return None,
    };
    let object = envelope.as_object_mut()?;
    object.insert("placed_by".into(), by);
    object.insert("protective".into(), Value::Bool(shields));
    serde_json::to_string(&envelope).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    const DESK: &str = "0x67630002000000000000000000000001";
    /// `ga`, algo 7.
    const ALGO_7: &str = "0x67610007000000010000000000000002";
    const OUTSIDE: &str = "0x00000000000000000000000000000abc";

    fn numbers_naming_7() -> Numbers {
        Numbers::from_changes(&[json!({
            "at": 0,
            "name": "example-algo-1",
            "after": {"number": 7, "strategy": "s1"},
        })])
    }

    fn row(pairs: &[(&str, Value)]) -> Row {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), v.clone()))
            .collect()
    }

    #[test]
    fn a_fill_from_the_desk_an_algo_and_outside_says_who_placed_it() {
        let numbers = numbers_naming_7();
        let mut fills = vec![
            row(&[("order_id", json!("1")), ("client_id", json!(DESK))]),
            row(&[("order_id", json!("2")), ("client_id", json!(ALGO_7))]),
        ];
        let mut orders = vec![row(&[("order_id", json!("3")), ("client_id", Value::Null)])];
        mark(&mut fills, Kind::Fills, &numbers, &known_orders(&orders));
        assert_eq!(
            fills[0]["placed_by"],
            json!({"by": "client", "name": "desk", "number": 2})
        );
        assert_eq!(
            fills[1]["placed_by"],
            json!({"by": "algo", "name": "example-algo-1", "number": 7})
        );
        // An order placed at the venue: no client id, on the order and its fill.
        mark(&mut orders, Kind::OrderUpdates, &numbers, &HashMap::new());
        assert_eq!(orders[0]["placed_by"]["by"], "outside");
        let mut fill = vec![row(&[("order_id", json!("3"))])];
        mark(&mut fill, Kind::Fills, &numbers, &known_orders(&orders));
        assert_eq!(fill[0]["placed_by"]["by"], "outside");
    }

    #[test]
    fn a_fill_takes_its_orders_maker_and_is_unknown_where_the_order_is_not_held() {
        let numbers = numbers_naming_7();
        let orders = vec![row(&[
            ("order_id", json!("9")),
            ("client_id", json!(ALGO_7)),
        ])];
        let mut fills = vec![
            // Projected before the column: no client id of its own.
            row(&[("order_id", json!("9"))]),
            row(&[("order_id", json!("404"))]),
        ];
        mark(&mut fills, Kind::Fills, &numbers, &known_orders(&orders));
        assert_eq!(fills[0]["placed_by"]["name"], "example-algo-1");
        assert_eq!(fills[1]["placed_by"], unknown());
    }

    #[test]
    fn an_algo_the_registry_names_no_longer_is_named_by_its_number() {
        let mut orders = vec![row(&[
            ("order_id", json!("1")),
            ("client_id", json!(ALGO_7)),
        ])];
        mark(
            &mut orders,
            Kind::Orders,
            &Numbers::default(),
            &HashMap::new(),
        );
        assert_eq!(
            orders[0]["placed_by"],
            json!({"by": "algo", "name": null, "number": 7})
        );
    }

    #[test]
    fn a_desk_stop_and_its_fill_are_protective_and_a_limit_order_is_not() {
        let numbers = Numbers::default();
        let mut orders = vec![
            row(&[
                ("order_id", json!("s")),
                ("client_id", json!(DESK)),
                ("is_trigger", json!(true)),
                ("reduce_only", json!(true)),
            ]),
            row(&[
                ("order_id", json!("l")),
                ("client_id", json!(DESK)),
                ("is_trigger", json!(false)),
                ("reduce_only", json!(false)),
            ]),
            // A trigger placed outside galata is not a client's: not protective.
            row(&[
                ("order_id", json!("o")),
                ("client_id", json!(OUTSIDE)),
                ("is_trigger", json!(true)),
                ("reduce_only", json!(true)),
            ]),
        ];
        let known = known_orders(&orders);
        mark(&mut orders, Kind::OrderUpdates, &numbers, &HashMap::new());
        assert_eq!(orders[0]["protective"], true);
        assert_eq!(orders[1]["protective"], false);
        assert_eq!(orders[2]["protective"], false);
        let mut fills = vec![
            row(&[("order_id", json!("s")), ("client_id", json!(DESK))]),
            row(&[("order_id", json!("l")), ("client_id", json!(DESK))]),
        ];
        mark(&mut fills, Kind::Fills, &numbers, &known);
        assert_eq!(fills[0]["placed_by"]["name"], "desk");
        assert_eq!(fills[0]["protective"], true);
        assert_eq!(fills[1]["protective"], false);
    }

    #[test]
    fn a_live_order_is_marked_beside_its_event_and_anything_else_passes() {
        let numbers = Numbers::default();
        let order = json!({"seq": 1, "recv_micros": 5, "event": {"OrderUpdate": {
            "order_id": "s", "client_id": DESK, "is_trigger": true, "reduce_only": true}}});
        let marked: Value =
            serde_json::from_str(&mark_live(&order.to_string(), &numbers).unwrap()).unwrap();
        assert_eq!(marked["placed_by"]["name"], "desk");
        assert_eq!(marked["protective"], true);
        assert_eq!(
            marked["event"], order["event"],
            "the event itself is unchanged"
        );
        let fill = json!({"event": {"Fill": {"order_id": "s"}}});
        let marked: Value =
            serde_json::from_str(&mark_live(&fill.to_string(), &numbers).unwrap()).unwrap();
        assert_eq!(marked["placed_by"], unknown());
        let margin = json!({"event": {"StateSet": {"rows": []}}});
        assert_eq!(mark_live(&margin.to_string(), &numbers), None);
    }
}
