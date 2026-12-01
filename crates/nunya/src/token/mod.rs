//! Token codec contracts and secret scope keys.
use crate::{
    error::Refusal,
    policy::{DomainName, TypeRange},
    value::{ColumnType, SqlValue},
};
/// Detection of token-shaped values.
pub mod detect;
/// Format-preserving token support.
pub mod fpe;
/// Scope key derivation.
pub mod keys;
/// Text token support.
pub mod text;
mod temporal;
/// Route-local retired domains, loaded with policy::bindings::load_retired.
pub type RetiredDomains = std::collections::BTreeSet<DomainName>;

pub(crate) fn check_expected_not_retired(
    retired: &RetiredDomains,
    domain: &DomainName,
) -> Result<(), Refusal> {
    if retired.contains(domain) {
        return Err(Refusal::new(
            crate::error::NyCode::TokenOutsideDomain,
            "retired token domain",
        ));
    }
    Ok(())
}

/// Refuse text tokens carrying a retired domain without exposing token contents.
pub fn check_not_retired(retired: &RetiredDomains, token: &str) -> Result<(), Refusal> {
    let (domain, _) = text::token_parts(token)?;
    check_expected_not_retired(retired, &DomainName(domain.to_owned()))
}

// Shared implementation also used by durable credential identifiers.
macro_rules! id_type {
    ($name:ident, $doc:literal) => {
        #[doc = $doc]
        #[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
        pub struct $name(
            /// Non-secret identifier bytes.
            pub [u8; 16],
        );
        impl $name {
            /// Generate an identifier; operating-system entropy failure is fatal.
            pub fn random() -> Self {
                let mut bytes = [0; 16];
                getrandom::fill(&mut bytes).expect("identifier entropy unavailable");
                Self(bytes)
            }
            /// Return exactly 32 lowercase hexadecimal characters.
            pub fn to_hex(&self) -> String {
                data_encoding::HEXLOWER.encode(&self.0)
            }
            /// Parse exactly 32 lowercase hexadecimal characters.
            pub fn from_hex(s: &str) -> Option<Self> {
                if s.len() != 32
                    || !s
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                {
                    return None;
                }
                Some(Self(
                    data_encoding::HEXLOWER
                        .decode(s.as_bytes())
                        .ok()?
                        .try_into()
                        .ok()?,
                ))
            }
        }
        impl std::fmt::Debug for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(&self.to_hex())
            }
        }
        impl serde::Serialize for $name {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.serialize_str(&self.to_hex())
            }
        }
        impl<'de> serde::Deserialize<'de> for $name {
            fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                let s = <String as serde::Deserialize>::deserialize(deserializer)?;
                Self::from_hex(&s).ok_or_else(|| serde::de::Error::custom("invalid identifier"))
            }
        }
    };
}
pub(crate) use id_type;
id_type!(PrincipalId, "Non-secret principal identifier.");
id_type!(SessionId, "Non-secret access session identifier.");
id_type!(ScopeId, "Non-secret token scope identifier.");
/// Scope secret, erased on drop and never cloned or exposed by Debug.
#[derive(zeroize::Zeroize, zeroize::ZeroizeOnDrop)]
pub struct ScopeKeys {
    /// Derived scope secret available only to gateway internals.
    pub(crate) secret: [u8; 32],
}
impl ScopeKeys {
    /// Own a derived scope secret, which is erased when this owner is dropped.
    pub fn new(secret: [u8; 32]) -> Self {
        Self { secret }
    }
}
impl std::fmt::Debug for ScopeKeys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ScopeKeys(..)")
    }
}
/// Typed token conversion; implementations must return Null unchanged in both directions.
pub trait TokenCodec {
    /// Encode using the current domain settings; non-text codecs retain their format.
    fn encode_configured(
        &self,
        keys: &ScopeKeys,
        domain: &DomainName,
        ty: &ColumnType,
        settings: Option<&crate::policy::DomainSettings>,
        value: &SqlValue,
    ) -> Result<SqlValue, Refusal> {
        self.encode(keys, domain, ty, settings.and_then(|s| s.range.as_ref()), value)
    }
    /// Encode a value for a domain; Null passes through unchanged.
    fn encode(
        &self,
        keys: &ScopeKeys,
        domain: &DomainName,
        ty: &ColumnType,
        range: Option<&TypeRange>,
        v: &SqlValue,
    ) -> Result<SqlValue, Refusal>;
    /// Decode text or FPE only after rejecting retired expected and embedded domains.
    #[allow(clippy::too_many_arguments)]
    fn decode_checked(
        &self,
        keys: &ScopeKeys,
        domain: &DomainName,
        ty: &ColumnType,
        range: Option<&TypeRange>,
        v: &SqlValue,
        retired: &RetiredDomains,
    ) -> Result<SqlValue, Refusal> {
        check_expected_not_retired(retired, domain)?;
        if (ty.is_textual() || ty.is_temporal())
            && let SqlValue::Text(token) = v {
                check_not_retired(retired, token)?;
            }
        self.decode(keys, domain, ty, range, v)
    }
    /// Decode a value for a domain; Null passes through unchanged.
    fn decode(
        &self,
        keys: &ScopeKeys,
        domain: &DomainName,
        ty: &ColumnType,
        range: Option<&TypeRange>,
        v: &SqlValue,
    ) -> Result<SqlValue, Refusal>;
}
/// Standard deterministic text and format-preserving token codec.
pub struct StandardCodec;
impl StandardCodec {
    fn convert(
        &self,
        keys: &ScopeKeys,
        domain: &DomainName,
        ty: &ColumnType,
        range: Option<&TypeRange>,
        v: &SqlValue,
        decode: bool,
    ) -> Result<SqlValue, Refusal> {
        use crate::error::NyCode;
        if matches!(v, SqlValue::Null) {
            return Ok(SqlValue::Null);
        }
        if ty.is_temporal() {
            return temporal::convert(keys, domain, ty, range, v, decode);
        }
        let matched = match ty {
            ColumnType::Text | ColumnType::Varchar(_) | ColumnType::Bpchar(_) => {
                matches!(v, SqlValue::Text(_))
            }
            ColumnType::Int4 => matches!(v, SqlValue::Int4(_)),
            ColumnType::Int8 => matches!(v, SqlValue::Int8(_)),
            ColumnType::Date => matches!(v, SqlValue::Date(_)),
            ColumnType::Timestamp => matches!(v, SqlValue::Timestamp(_)),
            ColumnType::Timestamptz => matches!(v, SqlValue::Timestamptz(_)),
            ColumnType::Uuid => matches!(v, SqlValue::Uuid(_)),
            ColumnType::Int2 => matches!(v, SqlValue::Int2(_)),
            ColumnType::Bool => matches!(v, SqlValue::Bool(_)),
            ColumnType::Numeric
            | ColumnType::Bytea
            | ColumnType::Json
            | ColumnType::Jsonb
            | ColumnType::Array(_)
            | ColumnType::Enum(_)
            | ColumnType::Other(_) => {
                return Err(Refusal::new(
                    NyCode::BlindOperation,
                    "unsupported token type",
                ));
            }
        };
        if !matched {
            return Err(Refusal::new(NyCode::NotAnalysable, "token type mismatch"));
        }
        if ty.is_textual() {
            text::convert(keys, domain, v, decode)
        } else {
            fpe::convert(keys, domain, ty, range, v, decode)
        }
    }
}

impl TokenCodec for StandardCodec {
    fn encode_configured(
        &self,
        keys: &ScopeKeys,
        domain: &DomainName,
        ty: &ColumnType,
        settings: Option<&crate::policy::DomainSettings>,
        value: &SqlValue,
    ) -> Result<SqlValue, Refusal> {
        if ty.is_textual() {
            text::encode_padded(keys, domain, value, settings.map(|s| s.text_padding).unwrap_or_default())
        } else {
            self.encode(keys, domain, ty, settings.and_then(|s| s.range.as_ref()), value)
        }
    }
    fn encode(
        &self,
        keys: &ScopeKeys,
        domain: &DomainName,
        ty: &ColumnType,
        range: Option<&TypeRange>,
        v: &SqlValue,
    ) -> Result<SqlValue, Refusal> {
        self.convert(keys, domain, ty, range, v, false)
    }
    fn decode(
        &self,
        keys: &ScopeKeys,
        domain: &DomainName,
        ty: &ColumnType,
        range: Option<&TypeRange>,
        v: &SqlValue,
    ) -> Result<SqlValue, Refusal> {
        self.convert(keys, domain, ty, range, v, true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::NyCode;
    #[test]
    fn temporal_tokens_are_authenticated_text() {
        let keys = ScopeKeys::new([8; 32]);
        let domain = DomainName("temporal".into());
        for (ty, plain) in [
            (ColumnType::Date, SqlValue::Date(8766)),
            (ColumnType::Timestamp, SqlValue::Timestamp(757_382_400_775_183)),
            (ColumnType::Timestamptz, SqlValue::Timestamptz(757_382_400_775_183)),
        ] {
            let token = StandardCodec.encode(&keys, &domain, &ty, None, &plain).unwrap();
            assert!(matches!(&token, SqlValue::Text(s) if s.starts_with("tok_temporal_")), "JS drivers must receive a string, never a Date");
            assert_eq!(StandardCodec.decode(&keys, &domain, &ty, None, &token).unwrap(), plain);
            assert_eq!(StandardCodec.decode(&keys, &domain, &ty, None, &plain).unwrap_err().code, NyCode::TokenNotValid);
            assert_eq!(StandardCodec.decode(&ScopeKeys::new([9; 32]), &domain, &ty, None, &token).unwrap_err().code, NyCode::TokenNotValid);
            let other_ty = if ty == ColumnType::Date { ColumnType::Timestamp } else { ColumnType::Date };
            assert_eq!(StandardCodec.decode(&keys, &domain, &other_ty, None, &token).unwrap_err().code, NyCode::TokenNotValid);
            // Previously issued FPE values are deliberately refused, even exact ones.
            let legacy = fpe::convert(&keys, &domain, &ty, None, &plain, false).unwrap();
            assert_eq!(StandardCodec.decode(&keys, &domain, &ty, None, &legacy).unwrap_err().code, NyCode::TokenNotValid);
            let mut retired = RetiredDomains::new();
            retired.insert(domain.clone());
            assert_eq!(StandardCodec.decode_checked(&keys, &domain, &ty, None, &token, &retired).unwrap_err().code, NyCode::TokenOutsideDomain);
            assert_eq!(StandardCodec.encode(&keys, &domain, &ty, None, &SqlValue::Null).unwrap(), SqlValue::Null);
            assert_eq!(StandardCodec.decode(&keys, &domain, &ty, None, &SqlValue::Null).unwrap(), SqlValue::Null);
            let SqlValue::Text(mut corrupted) = token else { unreachable!() };
            let last = corrupted.pop().unwrap();
            corrupted.push(if last == 'a' { 'b' } else { 'a' });
            assert_eq!(StandardCodec.decode(&keys, &domain, &ty, None, &SqlValue::Text(corrupted)).unwrap_err().code, NyCode::TokenNotValid);
        }
    }
    #[test]
    fn retired_domains_guard_text_and_fpe_decodes() {
        let keys = ScopeKeys::new([3; 32]);
        let domain = DomainName("shared_with_underscores".into());
        let other = DomainName("other".into());
        let retired = RetiredDomains::from([domain.clone()]);
        for (ty, plain) in [
            (ColumnType::Text, SqlValue::Text("hello".into())),
            (ColumnType::Int4, SqlValue::Int4(123)),
        ] {
            let token = StandardCodec
                .encode(&keys, &domain, &ty, None, &plain)
                .unwrap();
            assert_eq!(
                StandardCodec
                    .decode(&keys, &domain, &ty, None, &token)
                    .unwrap(),
                plain
            );
            assert_eq!(
                StandardCodec
                    .decode_checked(&keys, &domain, &ty, None, &token, &RetiredDomains::new())
                    .unwrap(),
                plain
            );
            assert_eq!(
                StandardCodec
                    .decode_checked(&keys, &domain, &ty, None, &token, &retired)
                    .unwrap_err()
                    .code,
                NyCode::TokenOutsideDomain
            );
            if let SqlValue::Text(text) = &token {
                assert_eq!(
                    check_not_retired(&retired, text).unwrap_err().code,
                    NyCode::TokenOutsideDomain
                );
                assert_eq!(
                    text::decode_checked(&keys, &domain, &token, &retired)
                        .unwrap_err()
                        .code,
                    NyCode::TokenOutsideDomain
                );
                assert_eq!(
                    text::decode_checked(&keys, &other, &token, &retired)
                        .unwrap_err()
                        .code,
                    NyCode::TokenOutsideDomain
                );
                assert_eq!(
                    text::decode_checked(&keys, &domain, &token, &RetiredDomains::new()).unwrap(),
                    plain
                );
            }
        }
        for malformed in ["plain", "tok_missingseparator", "tok_other_!", "tok_other_"] {
            let value = SqlValue::Text(malformed.into());
            assert_eq!(
                StandardCodec
                    .decode_checked(&keys, &other, &ColumnType::Text, None, &value, &retired)
                    .unwrap_err()
                    .code,
                StandardCodec
                    .decode(&keys, &other, &ColumnType::Text, None, &value)
                    .unwrap_err()
                    .code
            );
        }
    }
    #[test]
    fn dispatch_refusals_and_nulls() {
        let keys = ScopeKeys::new([0; 32]);
        let domain = DomainName("d".into());
        for decode in [false, true] {
            assert_eq!(
                StandardCodec
                    .convert(
                        &keys,
                        &domain,
                        &ColumnType::Int4,
                        None,
                        &SqlValue::Text("x".into()),
                        decode
                    )
                    .unwrap_err()
                    .code,
                NyCode::NotAnalysable
            );
            assert_eq!(
                StandardCodec
                    .convert(
                        &keys,
                        &domain,
                        &ColumnType::Int2,
                        None,
                        &SqlValue::Int2(0),
                        decode
                    )
                    .unwrap_err()
                    .code,
                NyCode::BlindOperation
            );
            assert_eq!(
                StandardCodec
                    .convert(
                        &keys,
                        &domain,
                        &ColumnType::Other("x".into()),
                        None,
                        &SqlValue::Null,
                        decode
                    )
                    .unwrap(),
                SqlValue::Null
            );
        }
    }
}
