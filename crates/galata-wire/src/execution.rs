//! Versioned execution vocabulary. Legacy stream messages stay in [crate::exec].
use crate::{Num, Side, exec::TriggerKind};
use serde::{Deserialize, Serialize};

/// A contract version is mandatory even on errors.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "protocol", content = "body", deny_unknown_fields)]
pub enum Envelope<T> {
    /// First intent protocol, independent of legacy command schema numbers.
    #[serde(rename = "1")]
    V1(T),
}

/// Execution owner.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Owner {
    /// Strategy record.
    Strategy(String),
    /// Authenticated client.
    Client(String),
}

/// Execution permission.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Permission {
    /// Require venue enforcement.
    NativeOnly,
    /// Permit executor enforcement.
    AllowManaged,
}

/// Execution mode.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Mode {
    /// Venue enforced.
    Native,
    /// Executor enforced.
    Managed,
    /// No such guarantee.
    Unsupported,
}

/// Execution policy.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Policy {
    /// Good until cancelled.
    Gtc,
    /// Immediate or cancel.
    Ioc,
    /// Never cross.
    PostOnly,
    /// Fill or kill.
    Fok,
}

/// Execution instruction.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Instruction {
    /// Market order.
    Market,
    /// Explicit price limit.
    Limit(Num),
    /// Duration in minutes.
    Twap(u32),
    /// Reserved.
    Vwap,
    /// Reserved.
    Iceberg,
}

/// Execution intent.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Intent {
    /// Place one order.
    Submit(Order),
    /// Remove desired quote.
    Withdraw,
    /// Desired quote.
    Quote(Order),
    /// Signed desired exposure.
    Target(Num),
    /// Reduce to zero.
    Close,
}

/// Execution command.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Command {
    /// Dispatch one child.
    Submit(Order),
    /// Replace terms.
    Amend(Order),
    /// Cancel a child.
    Cancel,
}

/// Execution state.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum State {
    /// Awaiting confirmation.
    Pending,
    /// Working.
    Open,
    /// Partially filled.
    Partial,
    /// Completely filled.
    Filled,
    /// Remainder cancelled.
    Cancelled,
    /// Definitive refusal.
    Refused,
    /// Reconciliation required.
    Unknown,
    /// Lifetime ended.
    Expired,
}

/// Execution error.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Error {
    /// Guarantee unavailable.
    Unsupported,
    /// Owner lacks permission.
    Unauthorized,
    /// Invalid request.
    Invalid,
    /// Outcome uncertain.
    Unknown,
}

impl Mode {
    /// Resolve guarantees before dispatch. Authorization is independent.
    pub fn require(self, permission: Permission) -> Result<Self, Error> {
        match (&self, permission) {
            (Self::Native, _) | (Self::Managed, Permission::AllowManaged) => Ok(self),
            _ => Err(Error::Unsupported),
        }
    }
}

/// A single instruction with independent execution policy.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Order {
    /// Direction.
    pub side: Side,
    /// In instrument units.
    pub size: Num,
    /// Price or scheduling instruction.
    pub instruction: Instruction,
    /// Resting constraint where applicable.
    pub policy: Option<Policy>,
    /// Restrict execution to reductions.
    pub reduce_only: bool,
    /// Fixed trigger, if conditional.
    pub trigger: Option<(TriggerKind, Num)>,
}

/// Authenticated scope for intents, child commands and reports.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Scoped<T> {
    /// Venue token.
    pub venue: crate::Venue,
    /// Account alias.
    pub alias: crate::Account,
    /// Instrument.
    pub ticker: crate::Ticker,
    /// Trusted principal.
    pub owner: Owner,
    /// Idempotency key within this scope.
    pub intent_id: String,
    /// Stable across replacements.
    pub logical_id: String,
    /// Allowed enforcement.
    pub permission: Permission,
    /// Operation or result.
    pub value: T,
}

/// Normalized observation of one child.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Report {
    /// Stable child identity.
    pub child_id: String,
    /// Venue-facing client identifier.
    pub client_id: String,
    /// Assigned by venue.
    pub venue_id: Option<String>,
    /// Enforcement location.
    pub mode: Mode,
    /// Observed lifecycle.
    pub state: State,
    /// Cumulative executed quantity.
    pub filled: Num,
    /// Failure category.
    pub error: Option<Error>,
}

/// Historical observations from one completed account recovery. Never a
/// dispatch permission, live order list or source of retry instructions.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecoveredControllers {
    /// Account venue.
    pub venue: crate::Venue,
    /// Account alias.
    pub alias: crate::Account,
    /// Strategy on its authenticated record.
    pub strategy: String,
    /// Permanent registry number, never reused.
    pub number: u16,
    /// Account revision that produced this report.
    pub revision: u64,
    /// Normalized children by controller, empty for an idle controller.
    pub controllers: std::collections::BTreeMap<String, Vec<Scoped<Report>>>,
}

impl RecoveredControllers {
    /// Reject the entire response if any child crosses an ownership boundary.
    pub fn matches_assignment(
        &self,
        venue: &str,
        alias: &str,
        strategy: &str,
        number: u16,
    ) -> bool {
        self.venue.as_str() == venue
            && self.alias.as_str() == alias
            && self.strategy == strategy
            && !strategy.is_empty()
            && self.number == number
            && number != 0
            && self.revision != 0
            && self.controllers.iter().all(|(key, children)| {
                !key.is_empty()
                    && children.iter().all(|r| {
                        r.venue == self.venue
                            && r.alias == self.alias
                            && matches!(&r.owner, Owner::Strategy(name) if name==strategy)
                            && r.permission == Permission::AllowManaged
                            && r.value.mode == Mode::Managed
                            && crate::algo_id::AlgoId::decode(&r.value.client_id)
                                .is_some_and(|id| id.number == number)
                    })
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn no_implicit_downgrade() {
        assert_eq!(
            Mode::Managed.require(Permission::NativeOnly),
            Err(Error::Unsupported)
        );
        assert_eq!(
            Mode::Managed.require(Permission::AllowManaged),
            Ok(Mode::Managed)
        );
        for p in [Permission::AllowManaged, Permission::NativeOnly] {
            assert_eq!(
                Mode::Unsupported.require(p.clone()),
                Err(Error::Unsupported)
            );
            assert_eq!(Mode::Native.require(p), Ok(Mode::Native));
        }
    }
    #[test]
    fn version_is_mandatory() {
        let msg = Envelope::V1(Intent::Close);
        let s = serde_json::to_string(&msg).unwrap();
        assert_eq!(serde_json::from_str::<Envelope<Intent>>(&s).unwrap(), msg);
        assert!(serde_json::from_str::<Envelope<Intent>>(&s.replace('1', "2")).is_err());
        assert!(serde_json::from_str::<crate::exec::Message>(&s).is_err());
    }
    #[test]
    fn an_envelope_without_its_protocol_or_with_an_unknown_field_is_refused() {
        let s = serde_json::to_string(&Envelope::V1(Intent::Close)).unwrap();
        let body = serde_json::to_value(Envelope::V1(Intent::Close)).unwrap()["body"].clone();
        let bare = serde_json::json!({ "body": body }).to_string();
        assert!(
            serde_json::from_str::<Envelope<Intent>>(&bare).is_err(),
            "{bare}"
        );
        let extra = s.replacen('{', r#"{"extra":true,"#, 1);
        assert!(
            serde_json::from_str::<Envelope<Intent>>(&extra).is_err(),
            "{extra}"
        );
    }
}

/// Execution route.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Route {
    /// Dedicated or strategy window.
    HyperliquidAlgo,
    /// Granted shared account client.
    HyperliquidClient,
    /// Dedicated subaccount.
    DeriveAlgo,
    /// Simulator.
    Paper,
}

/// Execution product.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Product {
    /// Perpetual future.
    Perpetual,
    /// Listed option.
    Option,
    /// Cash instrument.
    Spot,
}

impl Route {
    /// Protocol support only. Instrument listing, precision, grants and risk
    /// must still be checked at admission. Market-like IOC has a limit price.
    pub fn support(
        &self,
        product: &Product,
        instruction: &Instruction,
        policy: Option<&Policy>,
    ) -> Mode {
        use Instruction::*;
        use Policy::*;
        use Route::*;
        if !matches!(
            (self, product),
            (Paper, _)
                | (HyperliquidAlgo | HyperliquidClient, Product::Perpetual)
                | (DeriveAlgo, Product::Perpetual | Product::Option)
        ) {
            return Mode::Unsupported;
        }
        match (self, instruction, policy) {
            (_, Limit(_), Some(Gtc | Ioc)) => Mode::Native,
            (HyperliquidAlgo | HyperliquidClient | DeriveAlgo, Limit(_), Some(PostOnly)) => {
                Mode::Native
            }
            (Paper, Market, None | Some(Ioc)) => Mode::Native,
            (HyperliquidClient, Twap(_), None) => Mode::Native,
            _ => Mode::Unsupported,
        }
    }
}

impl Order {
    /// Resolve every part of a single order together. A supported base
    /// instruction must never authorize dropping a trigger or policy.
    pub fn resolve(
        &self,
        route: &Route,
        product: &Product,
        permission: Permission,
    ) -> Result<Mode, Error> {
        if let Some((_, price)) = self.trigger {
            if price <= Num::ZERO || !self.reduce_only {
                return Err(Error::Invalid);
            }
            if self.policy.is_some() {
                return Err(Error::Unsupported);
            }
            return match (route, product, &self.instruction) {
                (Route::HyperliquidClient, Product::Perpetual, Instruction::Market)
                    if self.size.is_zero() =>
                {
                    Ok(Mode::Native)
                }
                _ => Err(Error::Unsupported),
            };
        }
        if self.size <= Num::ZERO
            || matches!(self.instruction,Instruction::Limit(p) if p<=Num::ZERO)
            || matches!(self.instruction,Instruction::Twap(m) if !crate::exec::checks::TWAP_MINUTES.contains(&m))
        {
            return Err(Error::Invalid);
        }
        route
            .support(product, &self.instruction, self.policy.as_ref())
            .require(permission)
    }
}

#[test]
fn unsupported_trigger_is_never_resolved_as_a_plain_limit() {
    let mut order = Order {
        side: Side::Ask,
        size: Num::ONE,
        instruction: Instruction::Limit(99.into()),
        policy: Some(Policy::Gtc),
        reduce_only: true,
        trigger: Some((TriggerKind::StopLoss, 100.into())),
    };
    let resolve = |o: &Order| {
        o.resolve(
            &Route::HyperliquidClient,
            &Product::Perpetual,
            Permission::NativeOnly,
        )
    };
    assert_eq!(resolve(&order), Err(Error::Unsupported));
    order.instruction = Instruction::Market;
    order.size = Num::ZERO;
    order.policy = None;
    assert_eq!(resolve(&order), Ok(Mode::Native));
    order.reduce_only = false;
    assert_eq!(resolve(&order), Err(Error::Invalid));
}

#[test]
fn an_order_with_an_unknown_field_is_refused() {
    let order = Order {
        side: Side::Bid,
        size: Num::ONE,
        instruction: Instruction::Limit(99.into()),
        policy: Some(Policy::Gtc),
        reduce_only: false,
        trigger: None,
    };
    let text = serde_json::to_string(&order).unwrap();
    assert_eq!(serde_json::from_str::<Order>(&text).unwrap(), order);
    let extra = text.replacen('{', r#"{"extra":true,"#, 1);
    assert!(serde_json::from_str::<Order>(&extra).is_err(), "{extra}");
}

/// What each route resolves as native, on a perpetual; everything else is
/// unsupported, and nothing is managed.
#[test]
fn each_route_resolves_only_what_it_lists_as_native() {
    use Instruction::*;
    use Policy::*;
    use Route::*;
    let routes = [HyperliquidAlgo, HyperliquidClient, DeriveAlgo, Paper];
    let shapes: [(Instruction, Option<Policy>); 11] = [
        (Limit(99.into()), Some(Gtc)),
        (Limit(99.into()), Some(Ioc)),
        (Limit(99.into()), Some(PostOnly)),
        (Limit(99.into()), Some(Fok)),
        (Limit(99.into()), None),
        (Market, None),
        (Market, Some(Ioc)),
        (Twap(60), None),
        (Twap(60), Some(Gtc)),
        (Vwap, None),
        (Iceberg, None),
    ];
    // Rows follow `shapes`; columns follow `routes`.
    let native = [
        [true, true, true, true],
        [true, true, true, true],
        [true, true, true, false],
        [false, false, false, false],
        [false, false, false, false],
        [false, false, false, true],
        [false, false, false, true],
        [false, true, false, false],
        [false, false, false, false],
        [false, false, false, false],
        [false, false, false, false],
    ];
    for ((instruction, policy), row) in shapes.iter().zip(native) {
        for (route, expect) in routes.iter().zip(row) {
            let mode = route.support(&Product::Perpetual, instruction, policy.as_ref());
            let want = if expect {
                Mode::Native
            } else {
                Mode::Unsupported
            };
            assert_eq!(mode, want, "{route:?} {instruction:?} {policy:?}");
        }
    }
}

#[test]
fn a_scoped_request_without_its_permission_is_refused() {
    let scoped = Scoped {
        venue: crate::Venue::new("hyperliquid").unwrap(),
        alias: crate::Account::new("acct").unwrap(),
        ticker: crate::Ticker::new("BTC").unwrap(),
        owner: Owner::Client("mcp".into()),
        intent_id: "i1".into(),
        logical_id: "i1".into(),
        permission: Permission::NativeOnly,
        value: Intent::Close,
    };
    let mut value = serde_json::to_value(&scoped).unwrap();
    assert_eq!(
        serde_json::from_value::<Scoped<Intent>>(value.clone()).unwrap(),
        scoped
    );
    value.as_object_mut().unwrap().remove("permission");
    assert!(serde_json::from_value::<Scoped<Intent>>(value).is_err());
}

#[test]
fn an_order_of_no_size_or_price_is_invalid() {
    let resolve = |size: Num, price: Num| {
        Order {
            side: Side::Bid,
            size,
            instruction: Instruction::Limit(price),
            policy: Some(Policy::Gtc),
            reduce_only: false,
            trigger: None,
        }
        .resolve(
            &Route::HyperliquidAlgo,
            &Product::Perpetual,
            Permission::NativeOnly,
        )
    };
    assert_eq!(resolve(Num::ZERO, 99.into()), Err(Error::Invalid));
    assert_eq!(resolve(Num::ONE, Num::ZERO), Err(Error::Invalid));
    assert_eq!(resolve(Num::ONE, 99.into()), Ok(Mode::Native));
}
