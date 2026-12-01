//! Versioned, type-separated authenticated temporal tokens. No legacy FPE fallback.
use super::{ScopeKeys, keys::subkey, text};
use crate::{error::{NyCode, Refusal}, policy::{DomainName, TypeRange}, value::{ColumnType, SqlValue}};

pub(super) fn convert(
    keys: &ScopeKeys,
    domain: &DomainName,
    ty: &ColumnType,
    range: Option<&TypeRange>,
    value: &SqlValue,
    decode: bool,
) -> Result<SqlValue, Refusal> {
    let bad = || Refusal::new(NyCode::TokenNotValid, "invalid temporal token");
    let (purpose, lo, hi) = match ty {
        ColumnType::Date => ("temporal/v1/date", -730_119, 2_921_939),
        ColumnType::Timestamp => ("temporal/v1/timestamp", -730_119 * 86_400_000_000, 2_921_940 * 86_400_000_000 - 1),
        ColumnType::Timestamptz => ("temporal/v1/timestamptz", -730_119 * 86_400_000_000, 2_921_940 * 86_400_000_000 - 1),
        _ => return Err(bad()),
    };
    let (min, max) = range.map_or((lo, hi), |r| (r.min, r.max));
    if min < lo || max > hi || min > max {
        return Err(Refusal::new(NyCode::NotAnalysable, "invalid temporal range"));
    }
    // Retain the existing policy range contract for supported temporal domains.
    if i128::from(max) - i128::from(min) + 1 < 1 << 20 {
        return Err(Refusal::new(NyCode::BlindOperation, "temporal range too small"));
    }
    let derived = ScopeKeys::new(*subkey(keys, domain, purpose));
    let number = if decode {
        let SqlValue::Text(_) = value else { return Err(bad()); };
        let SqlValue::Text(clear) = text::convert_v1(&derived, domain, value, true)? else { return Err(bad()); };
        let number: i64 = clear.parse().map_err(|_| bad())?;
        if clear != number.to_string() { return Err(bad()); }
        number
    } else {
        match (ty, value) {
            (ColumnType::Date, SqlValue::Date(v)) => i64::from(*v),
            (ColumnType::Timestamp, SqlValue::Timestamp(v)) | (ColumnType::Timestamptz, SqlValue::Timestamptz(v)) => *v,
            _ => return Err(Refusal::new(NyCode::NotAnalysable, "temporal type mismatch")),
        }
    };
    if !(min..=max).contains(&number) {
        return Err(if decode { bad() } else { Refusal::new(NyCode::BlindOperation, "temporal value outside range") });
    }
    if !decode {
        return text::convert_v1(&derived, domain, &SqlValue::Text(number.to_string()), false);
    }
    Ok(match ty {
        ColumnType::Date => SqlValue::Date(i32::try_from(number).map_err(|_| bad())?),
        ColumnType::Timestamp => SqlValue::Timestamp(number),
        ColumnType::Timestamptz => SqlValue::Timestamptz(number),
        _ => return Err(bad()),
    })
}
