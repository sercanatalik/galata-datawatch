//! Display names for spot balances.
/// **A spot holding's instrument**: its token and `/USDC`.
pub fn spot_instrument(token: &str) -> String {
    format!("{token}/USDC")
}
