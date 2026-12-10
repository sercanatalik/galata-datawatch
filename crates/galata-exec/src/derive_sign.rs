//! **Signing a Derive order the way the venue checks it**
//! (`add-derive-algo-execution`, design D4).
//!
//! ```text
//!   data     abi.encode(asset, subId, limitPrice, amount, maxFee, recipientId, isBid)
//!            prices, amounts and fees scaled by 1e18; price and amount int256
//!   struct   keccak256(abi.encode(ACTION_TYPEHASH, subaccountId, nonce, module,
//!                                 keccak256(data), expiry, owner, signer))
//!   domain   EIP712Domain("Matching", "1.0", chainId, MATCHING)
//!   digest   keccak256(0x1901 ‖ domainSeparator ‖ struct)
//!   sent     r ‖ s ‖ v, v = 27 + recovery id, as 0x-hex
//! ```
//!
//! **Only the trade module is signed for**: [`TRADE_MODULE`] and [`MATCHING`]
//! are compiled in, and nothing here builds any other module's data, so no
//! transfer, withdrawal, key registration or risk setting can be signed
//! (`derive-execution`, "galata-exec signs only trade-module orders"). The
//! constants and the typehash are Derive's own (docs.derive.xyz, "Action
//! signing", read 2026-12-09), and the tests derive the published domain
//! separators and typehash from them.
//!
//! **The key never leaves [`OrderKey`]**: it is read once, from a secret, and
//! nothing here formats it.

use k256::ecdsa::SigningKey;
use rust_decimal::Decimal;
use sha3::{Digest, Keccak256};

/// An address, 20 bytes.
pub type Address = [u8; 20];

/// The `Matching` contract every Derive action is signed to: the EIP-712
/// domain's verifying contract, the same on every network.
pub const MATCHING: Address = address_hex("eB8d770ec18DB98Db922E9D83260A585b9F0DeAD");

/// The trade module: the one module galata-exec signs for. **The same on
/// every network**: "Module addresses are fixed protocol constants —
/// identical across every deployment" (docs.derive.xyz, "Action signing",
/// read 2026-12-10). Only the domain's chain id differs ([`Chain`]). An older
/// testnet's module, which Derive's signing SDK's tests still name, is not
/// this one and is never signed for.
pub const TRADE_MODULE: Address = address_hex("B8D20c2B7a1Ad2EE33Bc50eF10876eD3035b5e7b");

/// The type an action is hashed as.
pub const ACTION_TYPE: &str = "Action(uint256 subaccountId,uint256 nonce,address module,bytes data,\
uint256 expiry,address owner,address signer)";

const DOMAIN_TYPE: &str =
    "EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)";

/// The chain a network's actions are signed for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Chain {
    /// Derive's mainnet: chain id 1.
    Mainnet,
    /// Its testnet: Sepolia, 11155111.
    Testnet,
}

impl Chain {
    /// The EIP-712 chain id.
    pub fn id(self) -> u64 {
        match self {
            Chain::Mainnet => 1,
            Chain::Testnet => 11_155_111,
        }
    }
}

/// Why an order could not be signed. Never carries the key.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum SignError {
    /// A figure with more than 18 decimal places, or too large for its word.
    #[error("{what} {value} cannot be stated in eighteen decimals as the venue takes it")]
    Figure {
        /// Which figure.
        what: &'static str,
        /// As given.
        value: String,
    },
    /// A figure that must not be negative.
    #[error("{what} {value} is negative")]
    Negative {
        /// Which figure.
        what: &'static str,
        /// As given.
        value: String,
    },
    /// The key is not one.
    #[error("the session key is not 32 bytes of hex, or no valid secp256k1 key")]
    Key,
}

/// **One trade-module order's terms**, as the venue's data encodes them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TradeOrder {
    /// The instrument's base asset contract (`base_asset_address`).
    pub asset: Address,
    /// Its sub id (`base_asset_sub_id`): an option's names its expiry,
    /// strike and right; a perpetual's is 0.
    pub sub_id: u128,
    /// The limit price, in the quote currency.
    pub limit_price: Decimal,
    /// The amount, in the instrument's unit; never negative, the side is
    /// `is_bid`.
    pub amount: Decimal,
    /// The most fee the order may pay, in the quote currency.
    pub max_fee: Decimal,
    /// The subaccount the trade lands in: the order's own.
    pub recipient_id: u64,
    /// A buy.
    pub is_bid: bool,
}

/// **One action**, as it is hashed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Action {
    /// The subaccount it acts for.
    pub subaccount_id: u64,
    /// Its nonce: milliseconds times a million plus a sequence.
    pub nonce: u64,
    /// The module: always [`TRADE_MODULE`] here.
    pub module: Address,
    /// The module's data.
    pub data: Vec<u8>,
    /// When the signature lapses, unix seconds.
    pub expiry: u64,
    /// The wallet that owns the subaccount.
    pub owner: Address,
    /// The session key that signs.
    pub signer: Address,
}

const fn hex_digit(b: u8) -> u8 {
    match b {
        b'0'..=b'9' => b - b'0',
        b'a'..=b'f' => b - b'a' + 10,
        b'A'..=b'F' => b - b'A' + 10,
        _ => panic!("not a hex digit"),
    }
}

/// An address from 40 hex digits, at compile time.
const fn address_hex(hex: &str) -> Address {
    let bytes = hex.as_bytes();
    assert!(bytes.len() == 40, "an address is 40 hex digits");
    let mut out = [0u8; 20];
    let mut i = 0;
    while i < 20 {
        out[i] = hex_digit(bytes[2 * i]) * 16 + hex_digit(bytes[2 * i + 1]);
        i += 1;
    }
    out
}

/// **An address from text**, `0x` and 40 hex digits; `None` for anything else.
pub fn parse_address(text: &str) -> Option<Address> {
    let hex = text.strip_prefix("0x").unwrap_or(text);
    if hex.len() != 40 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    Some(address_hex_runtime(hex))
}

fn address_hex_runtime(hex: &str) -> Address {
    let mut out = [0u8; 20];
    for (i, pair) in hex.as_bytes().chunks(2).enumerate() {
        out[i] = hex_digit(pair[0]) * 16 + hex_digit(pair[1]);
    }
    out
}

/// Lower-case `0x` hex.
pub fn to_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(2 + bytes.len() * 2);
    out.push_str("0x");
    for b in bytes {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

fn keccak(bytes: &[u8]) -> [u8; 32] {
    Keccak256::digest(bytes).into()
}

fn word_u(value: u128) -> [u8; 32] {
    let mut w = [0u8; 32];
    w[16..].copy_from_slice(&value.to_be_bytes());
    w
}

fn word_i(value: i128) -> [u8; 32] {
    // Two's complement, sign-extended to 256 bits.
    let mut w = if value < 0 { [0xff; 32] } else { [0u8; 32] };
    w[16..].copy_from_slice(&value.to_be_bytes());
    w
}

fn word_address(a: &Address) -> [u8; 32] {
    let mut w = [0u8; 32];
    w[12..].copy_from_slice(a);
    w
}

/// **A figure scaled by 1e18**, exactly: refused where it has more than 18
/// decimal places or does not fit.
pub fn scaled(what: &'static str, value: Decimal) -> Result<i128, SignError> {
    let refused = || SignError::Figure {
        what,
        value: value.to_string(),
    };
    let value = value.normalize();
    if value.scale() > 18 {
        return Err(refused());
    }
    let shift = 18 - value.scale();
    let mantissa = value.mantissa();
    10i128
        .checked_pow(shift)
        .and_then(|m| mantissa.checked_mul(m))
        .ok_or_else(refused)
}

/// **The trade module's data** for an order: seven words.
pub fn trade_data(order: &TradeOrder) -> Result<Vec<u8>, SignError> {
    let non_negative = |what, v: Decimal| {
        if v.is_sign_negative() && !v.is_zero() {
            Err(SignError::Negative {
                what,
                value: v.to_string(),
            })
        } else {
            Ok(v)
        }
    };
    let amount = non_negative("the amount", order.amount)?;
    let max_fee = non_negative("the maximum fee", order.max_fee)?;
    let mut data = Vec::with_capacity(7 * 32);
    data.extend(word_address(&order.asset));
    data.extend(word_u(order.sub_id));
    data.extend(word_i(scaled("the limit price", order.limit_price)?));
    data.extend(word_i(scaled("the amount", amount)?));
    let fee = scaled("the maximum fee", max_fee)?;
    data.extend(word_u(u128::try_from(fee).map_err(|_| {
        SignError::Figure {
            what: "the maximum fee",
            value: max_fee.to_string(),
        }
    })?));
    data.extend(word_u(u128::from(order.recipient_id)));
    data.extend(word_u(u128::from(order.is_bid)));
    Ok(data)
}

/// The action typehash.
pub fn action_typehash() -> [u8; 32] {
    keccak(ACTION_TYPE.as_bytes())
}

/// **The EIP-712 domain separator** of a chain.
pub fn domain_separator(chain: Chain) -> [u8; 32] {
    let mut enc = Vec::with_capacity(5 * 32);
    enc.extend(keccak(DOMAIN_TYPE.as_bytes()));
    enc.extend(keccak(b"Matching"));
    enc.extend(keccak(b"1.0"));
    enc.extend(word_u(u128::from(chain.id())));
    enc.extend(word_address(&MATCHING));
    keccak(&enc)
}

/// **An action's struct hash.**
pub fn action_hash(action: &Action) -> [u8; 32] {
    let mut enc = Vec::with_capacity(8 * 32);
    enc.extend(action_typehash());
    enc.extend(word_u(u128::from(action.subaccount_id)));
    enc.extend(word_u(u128::from(action.nonce)));
    enc.extend(word_address(&action.module));
    enc.extend(keccak(&action.data));
    enc.extend(word_u(u128::from(action.expiry)));
    enc.extend(word_address(&action.owner));
    enc.extend(word_address(&action.signer));
    keccak(&enc)
}

/// **The digest a session key signs.**
pub fn digest(chain: Chain, action: &Action) -> [u8; 32] {
    let mut enc = Vec::with_capacity(2 + 64);
    enc.extend([0x19, 0x01]);
    enc.extend(domain_separator(chain));
    enc.extend(action_hash(action));
    keccak(&enc)
}

/// **A session key that signs orders.** Never formatted.
pub struct OrderKey {
    key: SigningKey,
}

impl std::fmt::Debug for OrderKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The address is public; the key is not.
        f.debug_struct("OrderKey")
            .field("address", &to_hex(&self.address()))
            .finish()
    }
}

impl OrderKey {
    /// From 32 bytes of hex, with or without `0x`.
    pub fn from_hex(text: &str) -> Result<OrderKey, SignError> {
        let hex = text.trim().strip_prefix("0x").unwrap_or(text.trim());
        if hex.len() != 64 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(SignError::Key);
        }
        let mut bytes = [0u8; 32];
        for (i, pair) in hex.as_bytes().chunks(2).enumerate() {
            bytes[i] = hex_digit(pair[0]) * 16 + hex_digit(pair[1]);
        }
        let key = SigningKey::from_bytes((&bytes).into()).map_err(|_| SignError::Key)?;
        Ok(OrderKey { key })
    }

    /// Its address: the last 20 bytes of keccak-256 of the public key.
    pub fn address(&self) -> Address {
        let point = self.key.verifying_key().to_encoded_point(false);
        let hash = keccak(&point.as_bytes()[1..]);
        let mut out = [0u8; 20];
        out.copy_from_slice(&hash[12..]);
        out
    }

    /// **Sign a digest**: `r ‖ s ‖ v`, v = 27 + the recovery id.
    pub fn sign(&self, digest: &[u8; 32]) -> [u8; 65] {
        let (signature, recovery) = self
            .key
            .sign_prehash_recoverable(digest)
            .expect("a 32-byte digest signs");
        let mut out = [0u8; 65];
        out[..64].copy_from_slice(&signature.to_bytes());
        out[64] = 27 + recovery.to_byte();
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    /// One vector of Derive's own signing SDK: what it computed for an
    /// order, every input a placeholder.
    struct Vector {
        sub_id: u128,
        price: &'static str,
        amount: &'static str,
        fee: &'static str,
        is_bid: bool,
        data: &'static str,
        action: &'static str,
        typed: &'static str,
        signature: &'static str,
    }

    /// **Computed by Derive's signing SDK**, `derive_action_signing` 0.0.13
    /// (`SignedAction`, `TradeModuleData`), run once on 2026-12-10 with the
    /// owner's go-ahead: key `0x11..11`, owner `0x22..22`, asset `0x33..33`,
    /// subaccount and recipient 1001, nonce 1796000000000000001, expiry
    /// 1796000120, the trade module and mainnet's domain.
    const SDK: [Vector; 2] = [
        Vector {
            sub_id: 0,
            price: "2000",
            amount: "0.1",
            fee: "3.8",
            is_bid: true,
            data: "0x0000000000000000000000003333333333333333333333333333333333333333000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000006c6b935b8bbd400000000000000000000000000000000000000000000000000000016345785d8a000000000000000000000000000000000000000000000000000034bc4fdde27c000000000000000000000000000000000000000000000000000000000000000003e90000000000000000000000000000000000000000000000000000000000000001",
            action: "0x9ed3bdb5b2e73b5732556b3fb0992e39ddc63c86f6464ec111b8598b0c3c8e41",
            typed: "0x516cfcb97b34c1b4c0a601b1777aafd4935369c68bc5ac4a5db72b8cea375257",
            signature: "0xfbf9731066fdcd3cf9f0680f746c01c40ce68698ce5b0d8732030c51cd32353a09e1079a3535ed18bb7fc684e6fae37d63a370b3714550bfc7b37be520d5bca01c",
        },
        Vector {
            sub_id: 39_614_081_257_132_168_796_771_975_168,
            price: "52.5",
            amount: "1.25",
            fee: "4.6",
            is_bid: false,
            data: "0x00000000000000000000000033333333333333333333333333333333333333330000000000000000000000000000000000000000800000000000000000000000000000000000000000000000000000000000000000000002d89577d7d40200000000000000000000000000000000000000000000000000001158e460913d00000000000000000000000000000000000000000000000000003fd67ba0cecc000000000000000000000000000000000000000000000000000000000000000003e90000000000000000000000000000000000000000000000000000000000000000",
            action: "0x187809ef768444dfcec8ac0463a5ee57804474bac5a020a545b73e3cab576ab0",
            typed: "0x7e2cd86450c742ea434e1544289347ec1f3a5a3a54a43c8800c74dfc3a9951c7",
            signature: "0x1cd432e20fcdb74e63da5a777e89b67af23539aea3bbb08d7020351a1178c272557f328e713462db74414ae294ea0f22255c1228afcf10e6797f207153e5a15d1c",
        },
    ];

    #[test]
    fn an_order_encodes_hashes_and_signs_as_derives_own_sdk_does() {
        let key = OrderKey::from_hex(&format!("0x{}", "11".repeat(32))).unwrap();
        assert_eq!(
            to_hex(&key.address()),
            "0x19E7E376E7C213B7E7e7e46cc70A5dD086DAff2A".to_ascii_lowercase()
        );
        for v in SDK {
            let order = TradeOrder {
                asset: [0x33; 20],
                sub_id: v.sub_id,
                limit_price: Decimal::from_str(v.price).unwrap(),
                amount: Decimal::from_str(v.amount).unwrap(),
                max_fee: Decimal::from_str(v.fee).unwrap(),
                recipient_id: 1001,
                is_bid: v.is_bid,
            };
            let data = trade_data(&order).unwrap();
            assert_eq!(to_hex(&data), v.data, "data, {}", v.price);
            let action = Action {
                subaccount_id: 1001,
                nonce: 1_796_000_000_000_000_001,
                module: TRADE_MODULE,
                data,
                expiry: 1_796_000_120,
                owner: [0x22; 20],
                signer: key.address(),
            };
            assert_eq!(
                to_hex(&action_hash(&action)),
                v.action,
                "action, {}",
                v.price
            );
            let typed = digest(Chain::Mainnet, &action);
            assert_eq!(to_hex(&typed), v.typed, "typed data, {}", v.price);
            assert_eq!(
                to_hex(&key.sign(&typed)),
                v.signature,
                "signature, {}",
                v.price
            );
        }
    }

    fn n(s: &str) -> Decimal {
        Decimal::from_str(s).unwrap()
    }

    #[test]
    fn the_domain_separators_and_the_typehash_are_derives_published_ones() {
        // docs.derive.xyz, "Action signing", read 2026-12-09.
        assert_eq!(
            to_hex(&domain_separator(Chain::Mainnet)),
            "0xda616dfabb88681b08e1592820a41d55ddc62d68de110e327ae99d734506fe19"
        );
        assert_eq!(
            to_hex(&domain_separator(Chain::Testnet)),
            "0x24d674cd5f2b9d564691c51e9d88f649b99246a2244dd74ce27b96578d773e85"
        );
        assert_eq!(
            to_hex(&action_typehash()),
            "0x4d7a9f27c403ff9c0f19bce61d76d82f9aa29f8d6d4b0c5474607d9770d1af17"
        );
    }

    #[test]
    fn a_figure_is_scaled_by_1e18_exactly_or_refused() {
        assert_eq!(scaled("p", n("310")).unwrap(), 310_000_000_000_000_000_000);
        assert_eq!(scaled("p", n("0.01")).unwrap(), 10_000_000_000_000_000);
        assert_eq!(scaled("p", n("-1.5")).unwrap(), -1_500_000_000_000_000_000);
        assert!(
            scaled("p", n("0.0000000000000000001")).is_err(),
            "19 places"
        );
    }

    #[test]
    fn an_orders_data_is_seven_words_with_the_venues_types() {
        let order = TradeOrder {
            asset: TRADE_MODULE,
            sub_id: 128_849_018_881_803_070_800,
            limit_price: n("310"),
            amount: n("1"),
            max_fee: n("0.01"),
            recipient_id: 9,
            is_bid: true,
        };
        let data = trade_data(&order).unwrap();
        assert_eq!(data.len(), 7 * 32);
        assert_eq!(&data[12..32], &TRADE_MODULE);
        assert_eq!(data[32..64], word_u(128_849_018_881_803_070_800));
        assert_eq!(data[64..96], word_u(310_000_000_000_000_000_000));
        assert_eq!(data[96..128], word_u(1_000_000_000_000_000_000));
        assert_eq!(data[128..160], word_u(10_000_000_000_000_000));
        assert_eq!(data[160..192], word_u(9));
        assert_eq!(data[192..224], word_u(1));
        let negative = TradeOrder {
            amount: n("-1"),
            ..order
        };
        assert!(
            trade_data(&negative).is_err(),
            "the side is is_bid, never the sign"
        );
    }

    #[test]
    fn a_negative_int256_is_sign_extended() {
        assert_eq!(word_i(-1), [0xff; 32]);
    }

    #[test]
    fn a_signature_recovers_to_the_keys_address_and_the_key_is_not_shown() {
        let key = OrderKey::from_hex(
            "0x2ae8be44db8a590d20bffbe3b6872df9b569147d3bf6801a35a28281a4816bbd",
        )
        .unwrap();
        let action = Action {
            subaccount_id: 9,
            nonce: 1_720_512_000_000_123_456,
            module: TRADE_MODULE,
            data: vec![1, 2, 3],
            expiry: 1_720_512_300,
            owner: MATCHING,
            signer: key.address(),
        };
        let d = digest(Chain::Mainnet, &action);
        let sig = key.sign(&d);
        assert!(sig[64] == 27 || sig[64] == 28);
        let recovered = k256::ecdsa::VerifyingKey::recover_from_prehash(
            &d,
            &k256::ecdsa::Signature::from_slice(&sig[..64]).unwrap(),
            k256::ecdsa::RecoveryId::from_byte(sig[64] - 27).unwrap(),
        )
        .unwrap();
        let point = recovered.to_encoded_point(false);
        assert_eq!(&keccak(&point.as_bytes()[1..])[12..], &key.address());
        let shown = format!("{key:?}");
        assert!(!shown.contains("2ae8be44"), "{shown}");
        assert!(OrderKey::from_hex("0x12").is_err());
        assert_eq!(
            parse_address("0xeB8d770ec18DB98Db922E9D83260A585b9F0DeAD"),
            Some(MATCHING)
        );
        assert_eq!(parse_address("0x12"), None);
    }
}
