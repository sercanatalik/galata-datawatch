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

macro_rules! vocabulary {
    ($($name:ident { $($variant:ident $(($t:ty))? => $doc:literal),* $(,)? })*) => {$(
        #[doc=concat!("Execution ",stringify!($name),".")]
        #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
        #[serde(rename_all="snake_case",deny_unknown_fields)]
        pub enum $name { $(#[doc=$doc] $variant $(($t))?),* }
    )*};
}
vocabulary! {
 Owner { Strategy(String)=>"Strategy record.", Client(String)=>"Authenticated client." }
 Permission { NativeOnly=>"Require venue enforcement.", AllowManaged=>"Permit executor enforcement." }
 Mode { Native=>"Venue enforced.", Managed=>"Executor enforced.", Unsupported=>"No such guarantee." }
 Policy { Gtc=>"Good until cancelled.", Ioc=>"Immediate or cancel.", PostOnly=>"Never cross.", Fok=>"Fill or kill." }
 Instruction { Market=>"Market order.", Limit(Num)=>"Explicit price limit.", Twap(u32)=>"Duration in minutes.", Vwap=>"Reserved.", Iceberg=>"Reserved." }
 Intent { Submit(Order)=>"Place one order.", Withdraw=>"Remove desired quote.", Quote(Order)=>"Desired quote.", Target(Num)=>"Signed desired exposure.", Close=>"Reduce to zero." }
 Command { Submit(Order)=>"Dispatch one child.", Amend(Order)=>"Replace terms.", Cancel=>"Cancel a child." }
 State { Pending=>"Awaiting confirmation.", Open=>"Working.", Partial=>"Partially filled.", Filled=>"Completely filled.", Cancelled=>"Remainder cancelled.", Refused=>"Definitive refusal.", Unknown=>"Reconciliation required.", Expired=>"Lifetime ended." }
 Error { Unsupported=>"Guarantee unavailable.", Unauthorized=>"Owner lacks permission.", Invalid=>"Invalid request.", Unknown=>"Outcome uncertain." }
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
}

vocabulary! {
 Route { HyperliquidAlgo=>"Dedicated or strategy window.", HyperliquidClient=>"Granted shared account client.", DeriveAlgo=>"Dedicated subaccount.", Paper=>"Simulator." }
 Product { Perpetual=>"Perpetual future.", Option=>"Listed option.", Spot=>"Cash instrument." }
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
