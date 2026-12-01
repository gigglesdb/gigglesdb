//! Deterministic bucket-padded authenticated text tokens.
use super::{ScopeKeys, keys::subkey};
use crate::{
    error::{NyCode, Refusal},
    policy::DomainName,
    value::SqlValue,
};
use aes_siv::{KeyInit, siv::Aes256Siv};
use data_encoding::BASE32_NOPAD;
use hkdf::Hkdf;
use sha2::Sha256;
use zeroize::Zeroizing;
fn bad() -> Refusal {
    Refusal::new(NyCode::TokenNotValid, "invalid text token")
}
pub(crate) fn token_parts(text: &str) -> Result<(&str, &str), Refusal> {
    text.strip_prefix("tok_")
        .ok_or_else(|| Refusal::new(NyCode::TokenNotValid, "plain text in blind position"))?
        .rsplit_once('_')
        .ok_or_else(bad)
}

/// Decode text only when its expected and embedded domains are not retired.
pub fn decode_checked(
    keys: &ScopeKeys,
    domain: &DomainName,
    value: &SqlValue,
    retired: &super::RetiredDomains,
) -> Result<SqlValue, Refusal> {
    super::check_expected_not_retired(retired, domain)?;
    if let SqlValue::Text(token) = value {
        super::check_not_retired(retired, token)?;
    }
    convert(keys, domain, value, true)
}

fn cipher(keys: &ScopeKeys, domain: &DomainName) -> Aes256Siv {
    let key = subkey(keys, domain, "text");
    let mut expanded = Zeroizing::new([0; 64]);
    Hkdf::<Sha256>::new(None, &*key)
        .expand(b"nunya/v1/siv", &mut *expanded)
        .expect("fixed HKDF output length");
    Aes256Siv::new((&*expanded).into())
}
pub(crate) fn convert(
    keys: &ScopeKeys,
    domain: &DomainName,
    value: &SqlValue,
    decode: bool,
) -> Result<SqlValue, Refusal> {
    if decode { decode_text(keys, domain, value) }
    else { encode_padded(keys, domain, value, crate::policy::TextPadding::default()) }
}

fn payload_size(padding: crate::policy::TextPadding, len: usize) -> Option<usize> {
    use crate::policy::TextPadding;
    if len > 254 || !padding.is_valid() { return None; }
    match padding {
        TextPadding::Bucket { minimum } => Some((len + 2).next_power_of_two().max(minimum.into())),
        TextPadding::Fixed { bytes } if len <= usize::from(bytes) => Some(usize::from(bytes) + 2),
        TextPadding::Fixed { .. } => None,
        TextPadding::None {} => Some(len + 2),
    }
}

pub(crate) fn encode_padded(
    keys: &ScopeKeys,
    domain: &DomainName,
    value: &SqlValue,
    padding: crate::policy::TextPadding,
) -> Result<SqlValue, Refusal> {
    use crate::policy::TextPadding;
    let text = match value {
        SqlValue::Null => return Ok(SqlValue::Null),
        SqlValue::Text(text) => text,
        _ => return Err(Refusal::new(NyCode::NotAnalysable, "text type mismatch")),
    };
    let size = payload_size(padding, text.len()).ok_or_else(||
        Refusal::new(NyCode::BlindOperation, "text exceeds padding capacity or invalid padding"))?;
    let (mode, parameter): (u8, u16) = match padding {
        TextPadding::Bucket { minimum } => (0, minimum),
        TextPadding::Fixed { bytes } => (1, bytes),
        TextPadding::None {} => (2, 0),
    };
    // v2 plaintext: version:u8, mode:u8, parameter:u16, text_len:u16, UTF-8, zero filler.
    // Every envelope field and all deterministic zero filler are inside AES-SIV.
    let mut plain = Zeroizing::new(vec![0; 4 + size]);
    plain[0] = 2;
    plain[1] = mode;
    plain[2..4].copy_from_slice(&parameter.to_be_bytes());
    plain[4..6].copy_from_slice(&(text.len() as u16).to_be_bytes());
    plain[6..6 + text.len()].copy_from_slice(text.as_bytes());
    let ad = format!("nunya/v2|{}", domain.0);
    let encrypted = cipher(keys, domain).encrypt([ad.as_bytes()], &plain).map_err(|_| bad())?;
    Ok(SqlValue::Text(format!("tok_{}_{}", domain.0,
        BASE32_NOPAD.encode(&encrypted).to_ascii_lowercase())))
}

fn decode_text(keys: &ScopeKeys, domain: &DomainName, value: &SqlValue) -> Result<SqlValue, Refusal> {
    use crate::policy::TextPadding;
    let text = match value {
        SqlValue::Null => return Ok(SqlValue::Null),
        SqlValue::Text(text) => text,
        _ => return Err(Refusal::new(NyCode::NotAnalysable, "text type mismatch")),
    };
    let (token_domain, body) = token_parts(text)?;
    if token_domain != domain.0 {
        return Err(Refusal::new(NyCode::TokenOutsideDomain, "text token domain rejected"));
    }
    // Bound allocation before decoding. v2 has at most 260 plaintext + 16 SIV bytes.
    if !(36..=442).contains(&body.len()) { return Err(bad()); }
    let encrypted = BASE32_NOPAD.decode(body.to_ascii_uppercase().as_bytes()).map_err(|_| bad())?;
    let ad = format!("nunya/v2|{}", domain.0);
    let plain = match cipher(keys, domain).decrypt([ad.as_bytes()], &encrypted) {
        Ok(plain) => Zeroizing::new(plain),
        // Legacy authentication uses separate associated data; never interpret unauthenticated bytes.
        Err(_) => return convert_v1(keys, domain, value, true),
    };
    if plain.len() < 6 || plain[0] != 2 { return Err(bad()); }
    let parameter = u16::from_be_bytes([plain[2], plain[3]]);
    let padding = match (plain[1], parameter) {
        (0, minimum) => TextPadding::Bucket { minimum },
        (1, bytes) => TextPadding::Fixed { bytes },
        (2, 0) => TextPadding::None {},
        _ => return Err(bad()),
    };
    let len = usize::from(u16::from_be_bytes([plain[4], plain[5]]));
    if payload_size(padding, len) != Some(plain.len() - 4)
        || len + 6 > plain.len() || plain[len + 6..].iter().any(|b| *b != 0) {
        return Err(bad());
    }
    Ok(SqlValue::Text(std::str::from_utf8(&plain[6..len + 6]).map_err(|_| bad())?.to_owned()))
}

// Temporal codecs deliberately retain their existing representation.
pub(crate) fn convert_v1(
    keys: &ScopeKeys,
    domain: &DomainName,
    value: &SqlValue,
    decode: bool,
) -> Result<SqlValue, Refusal> {
    let text = match value {
        SqlValue::Null => return Ok(SqlValue::Null),
        SqlValue::Text(t) => t,
        _ => return Err(Refusal::new(NyCode::NotAnalysable, "text type mismatch")),
    };
    let prefix = format!("tok_{}_", domain.0);
    let ad = format!("nunya/v1|{}", domain.0);
    if !decode {
        if text.len() > 254 {
            return Err(Refusal::new(
                NyCode::BlindOperation,
                "text exceeds token capacity",
            ));
        }
        let size = [16, 32, 64, 128, 256]
            .into_iter()
            .find(|s| *s >= text.len() + 2)
            .ok_or_else(bad)?;
        let mut plain = Zeroizing::new(vec![0; size]);
        plain[..2].copy_from_slice(&(text.len() as u16).to_be_bytes());
        plain[2..text.len() + 2].copy_from_slice(text.as_bytes());
        let encrypted = cipher(keys, domain)
            .encrypt([ad.as_bytes()], &plain)
            .map_err(|_| bad())?;
        return Ok(SqlValue::Text(
            prefix + &BASE32_NOPAD.encode(&encrypted).to_ascii_lowercase(),
        ));
    }
    let (token_domain, body) = token_parts(text)?;
    if token_domain != domain.0 {
        return Err(Refusal::new(
            NyCode::TokenOutsideDomain,
            "text token domain rejected",
        ));
    }
    if ![52, 77, 128, 231, 436].contains(&body.len()) {
        return Err(bad());
    }
    let encrypted = BASE32_NOPAD
        .decode(body.to_ascii_uppercase().as_bytes())
        .map_err(|_| bad())?;
    if ![32, 48, 80, 144, 272].contains(&encrypted.len()) {
        return Err(bad());
    }
    let plain = Zeroizing::new(
        cipher(keys, domain)
            .decrypt([ad.as_bytes()], &encrypted)
            .map_err(|_| bad())?,
    );
    let len = u16::from_be_bytes([plain[0], plain[1]]) as usize;
    if len > 254
        || len + 2 > plain.len()
        || plain[len + 2..].iter().any(|b| *b != 0)
        || (plain.len() > 16 && len + 2 <= plain.len() / 2)
    {
        return Err(bad());
    }
    Ok(SqlValue::Text(
        std::str::from_utf8(&plain[2..len + 2])
            .map_err(|_| bad())?
            .to_owned(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::policy::TextPadding;
    #[test]
    fn padding_measurements() {
        use std::collections::BTreeMap;
        let keys = ScopeKeys::new([11; 32]);
        let domain = DomainName("sample".into());
        let mut lengths = Vec::new();
        for n in 0..=254 {
            let value = SqlValue::Text("x".repeat(n));
            let length = |value: SqlValue| match value { SqlValue::Text(t) => t.len(), _ => unreachable!() };
            lengths.push([
                length(convert_v1(&keys, &domain, &value, false).unwrap()),
                length(encode_padded(&keys, &domain, &value, TextPadding::default()).unwrap()),
                length(encode_padded(&keys, &domain, &value, TextPadding::Fixed { bytes: 254 }).unwrap()),
                length(encode_padded(&keys, &domain, &value, TextPadding::None {}).unwrap()),
            ]);
        }
        let observed: Vec<(usize, usize)> = [10,56,246,682,1669,3168,4191,4483,3447,2148,1086,
            75508,462,679,850,813,638,354,196,38,5,2].into_iter().enumerate().map(|(i,n)| (i+25,n)).collect();
        let mut reports = serde_json::Map::new();
        for (label, fixture) in [("uniform_0_254", (0..=254).map(|n| (n,1)).collect::<Vec<_>>()),
            ("short_0_30", (0..=30).map(|n| (n,1)).collect()), ("observed_lengths_25_46", observed)] {
            let count: usize = fixture.iter().map(|(_,w)| w).sum();
            let mut modes = serde_json::Map::new();
            for (column, mode) in ["legacy_v1", "bucket_min32_v2", "fixed254_v2", "none_v2"].into_iter().enumerate() {
                let mut distribution = BTreeMap::<usize,usize>::new();
                let mut sx=0.; let mut sy=0.; let mut sxx=0.; let mut syy=0.; let mut sxy=0.;
                for &(n,w) in &fixture {
                    let (x,y,weight) = (n as f64, lengths[n][column] as f64, w as f64);
                    *distribution.entry(lengths[n][column]).or_default() += w;
                    sx+=weight*x; sy+=weight*y; sxx+=weight*x*x; syy+=weight*y*y; sxy+=weight*x*y;
                }
                let total=count as f64;
                let denominator=((total*sxx-sx*sx)*(total*syy-sy*sy)).sqrt();
                let correlation = if distribution.len()==1 || denominator==0. { None } else { Some((total*sxy-sx*sy)/denominator) };
                modes.insert(mode.into(), serde_json::json!({"pearson_r":correlation,"token_length_counts":distribution}));
            }
            reports.insert(label.into(), serde_json::json!({"n":count,"modes":modes}));
        }
        let report = serde_json::json!({"domain":"sample", "length_unit":"UTF-8 bytes", "fixtures":reports,
            "by_plaintext_length":lengths, "constant_length_correlation":"undefined (null)",
            "scope":"Actual codecs on synthetic values; observed fixture uses only a saved byte-length histogram, not the historical cohort"});
        if let Ok(path) = std::env::var("NUNYA_PADDING_REPORT") {
            std::fs::write(path, serde_json::to_string_pretty(&report).unwrap()).unwrap();
        }
        for (fixture, data) in report["fixtures"].as_object().unwrap() {
            for (mode, data) in data["modes"].as_object().unwrap() {
                println!("padding {fixture} {mode}: r={}, distinct_lengths={}",
                    data["pearson_r"], data["token_length_counts"].as_object().unwrap().len());
            }
        }
    }
    #[test]
    fn padding_versions_boundaries_and_policy_independent_decode() {
        let keys = ScopeKeys::new([1; 32]);
        let domain = DomainName("sample".into());
        for padding in [TextPadding::default(), TextPadding::Bucket { minimum: 256 },
            TextPadding::Fixed { bytes: 254 }, TextPadding::None {}] {
            for len in 0..=254 {
                let value = SqlValue::Text("x".repeat(len));
                let token = encode_padded(&keys, &domain, &value, padding).unwrap();
                let SqlValue::Text(rendered) = &token else { panic!() };
                let (_, body) = token_parts(rendered).unwrap();
                let expected_payload = match padding {
                    TextPadding::Bucket { minimum } => match len {
                        0..=30 => usize::from(minimum).max(32),
                        31..=62 => usize::from(minimum).max(64),
                        63..=126 => usize::from(minimum).max(128),
                        _ => 256,
                    },
                    TextPadding::Fixed { bytes } => usize::from(bytes) + 2,
                    TextPadding::None {} => len + 2,
                };
                assert_eq!(body.len(), ((expected_payload + 20) * 8).div_ceil(5));
                assert_eq!(convert(&keys, &domain, &token, true).unwrap(), value);
                assert_eq!(encode_padded(&keys, &domain, &value, padding).unwrap(), token);
                let legacy = convert_v1(&keys, &domain, &value, false).unwrap();
                assert_eq!(convert(&keys, &domain, &legacy, true).unwrap(), value);
            }
            for text in ["", "\0", "a\0b\0", "é🙂\0終", &"é".repeat(127)] {
                let value = SqlValue::Text(text.into());
                let token = encode_padded(&keys, &domain, &value, padding).unwrap();
                assert_eq!(convert(&keys, &domain, &token, true).unwrap(), value);
            }
            assert!(encode_padded(&keys, &domain, &SqlValue::Text("é".repeat(128)), padding).is_err());
        }
        for padding in [TextPadding::Fixed { bytes: 0 }, TextPadding::Fixed { bytes: 255 },
            TextPadding::Bucket { minimum: 16 }, TextPadding::Bucket { minimum: 33 }] {
            assert!(encode_padded(&keys, &domain, &SqlValue::Text(String::new()), padding).is_err());
        }
        let fixed = TextPadding::Fixed { bytes: 3 };
        assert!(encode_padded(&keys, &domain, &SqlValue::Text("éé".into()), fixed).is_err());
        let value = SqlValue::Text("hello".into());
        let legacy = convert_v1(&keys, &DomainName("d".into()), &value, false).unwrap();
        let SqlValue::Text(legacy) = legacy else { panic!() };
        const LEGACY_HELLO: &str = "tok_d_66laacqiry3gfupr47mztdbcs3euxki6qoxock6haibbt5zrmu3a";
        assert_eq!(legacy, LEGACY_HELLO);
        assert_eq!(convert(&keys, &DomainName("d".into()), &SqlValue::Text(LEGACY_HELLO.into()), true).unwrap(), value);
    }
    #[test]
    fn padding_envelope_authenticates_every_byte_and_validates_fields() {
        let keys = ScopeKeys::new([9; 32]);
        let domain = DomainName("sample".into());
        let SqlValue::Text(token) = encode_padded(&keys, &domain,
            &SqlValue::Text("a\0".into()), TextPadding::default()).unwrap() else { panic!() };
        let (_, body) = token_parts(&token).unwrap();
        let encrypted = BASE32_NOPAD.decode(body.to_ascii_uppercase().as_bytes()).unwrap();
        for i in 0..encrypted.len() {
            let mut corrupt = encrypted.clone(); corrupt[i] ^= 1;
            let value = SqlValue::Text(format!("tok_sample_{}", BASE32_NOPAD.encode(&corrupt).to_ascii_lowercase()));
            assert_eq!(convert(&keys, &domain, &value, true).unwrap_err().code, NyCode::TokenNotValid);
        }
        let ad = b"nunya/v2|sample";
        let plain = cipher(&keys, &domain).decrypt([ad.as_slice()], &encrypted).unwrap();
        for (index, byte) in [(0, 1), (1, 7), (3, 16), (4, 1), (5, 255), (8, 1)] {
            let mut corrupt = plain.clone(); corrupt[index] = byte;
            let encrypted = cipher(&keys, &domain).encrypt([ad.as_slice()], &corrupt).unwrap();
            let value = SqlValue::Text(format!("tok_sample_{}", BASE32_NOPAD.encode(&encrypted).to_ascii_lowercase()));
            assert!(convert(&keys, &domain, &value, true).is_err());
        }
    }
    fn run(k: &ScopeKeys, d: &str, s: &SqlValue, dec: bool) -> Result<SqlValue, Refusal> {
        convert(k, &DomainName(d.into()), s, dec)
    }
    #[test]
    fn text_properties() {
        let keys = ScopeKeys::new([1; 32]);
        let other = ScopeKeys::new([2; 32]);
        let plain = SqlValue::Text("hello".into());
        let token = run(&keys, "d", &plain, false).unwrap();
        assert_eq!(run(&keys, "d", &token, true).unwrap(), plain);
        assert_eq!(run(&keys, "d", &plain, false).unwrap(), token);
        assert_ne!(run(&other, "d", &plain, false).unwrap(), token);
        for (source, target) in [("d_x", "d"), ("d", "d_x")] {
            let encoded = run(&keys, source, &plain, false).unwrap();
            assert_eq!(
                run(&keys, target, &encoded, true).unwrap_err().code,
                NyCode::TokenOutsideDomain
            );
        }
        for (k, d, v, code) in [
            (&other, "d", &token, NyCode::TokenNotValid),
            (&keys, "x", &token, NyCode::TokenOutsideDomain),
            (&keys, "d", &plain, NyCode::TokenNotValid),
        ] {
            assert_eq!(run(k, d, v, true).unwrap_err().code, code);
        }
        let lengths: Vec<_> = [0, 1, 13, 14]
            .map(
                |n| match run(&keys, "d", &SqlValue::Text("x".repeat(n)), false).unwrap() {
                    SqlValue::Text(t) => t.len(),
                    _ => 0,
                },
            )
            .into();
        assert!(lengths.iter().all(|n| *n == lengths[0]));
        for len in [0, 14, 15, 30, 31, 62, 63, 126, 127, 254] {
            let value = SqlValue::Text("x".repeat(len));
            let encoded = run(&keys, "d", &value, false).unwrap();
            assert_eq!(run(&keys, "d", &encoded, true).unwrap(), value);
        }
        assert_eq!(
            run(&keys, "d", &SqlValue::Text("x".repeat(255)), false)
                .unwrap_err()
                .code,
            NyCode::BlindOperation
        );
        if let SqlValue::Text(mut t) = token {
            let end = t.pop().unwrap();
            t.push(if end == 'a' { 'b' } else { 'a' });
            assert_eq!(
                run(&keys, "d", &SqlValue::Text(t), true).unwrap_err().code,
                NyCode::TokenNotValid
            );
        }
    }
    proptest::proptest! {
        #![proptest_config(proptest::test_runner::Config::with_cases(64))]
        #[test]
        fn text_roundtrip(s in ".{0,60}") {
            let k=ScopeKeys::new([4;32]); let v=SqlValue::Text(s);
            let t=run(&k,"p",&v,false).unwrap();
            proptest::prop_assert_eq!(run(&k,"p",&t,true).unwrap(),v);
        }
    }
}
