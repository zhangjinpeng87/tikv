// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Values of the PostgreSQL types the executors decode, in TesseraSQL's row
//! value encoding, and their comparison in PostgreSQL B-tree order as
//! TesseraSQL implements it (`tessera_types::compare`).

use std::cmp::Ordering;

use crate::{Result, corrupt, unsupported};

/// PostgreSQL type OIDs.
pub mod oid {
    pub const BOOL: u32 = 16;
    pub const BYTEA: u32 = 17;
    pub const NAME: u32 = 19;
    pub const INT8: u32 = 20;
    pub const INT2: u32 = 21;
    pub const INT4: u32 = 23;
    pub const TEXT: u32 = 25;
    pub const OID: u32 = 26;
    pub const FLOAT4: u32 = 700;
    pub const FLOAT8: u32 = 701;
    pub const BPCHAR: u32 = 1042;
    pub const VARCHAR: u32 = 1043;
    pub const DATE: u32 = 1082;
    pub const TIME: u32 = 1083;
    pub const TIMESTAMP: u32 = 1114;
    pub const TIMESTAMPTZ: u32 = 1184;
    pub const INTERVAL: u32 = 1186;
    pub const NUMERIC: u32 = 1700;
    pub const UUID: u32 = 2950;
}

/// How values of a type are compared.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Bool,
    /// `int2`, `int4`, `int8`, `date`, `time`, `timestamp`, `timestamptz`.
    Int,
    Oid,
    /// `float4` (widened exactly) and `float8`.
    Float,
    /// `text`, `varchar`, `name`, `bytea`, `uuid`: byte order.
    Bytes,
    /// `bpchar`: byte order ignoring trailing spaces.
    Bpchar,
    Interval,
}

/// The comparison kind of a type, or `None` if values of the type are
/// opaque to the executors (only NULL tests apply to them).
pub fn kind_of(type_oid: u32) -> Option<Kind> {
    use oid::*;
    Some(match type_oid {
        BOOL => Kind::Bool,
        INT2 | INT4 | INT8 | DATE | TIME | TIMESTAMP | TIMESTAMPTZ => Kind::Int,
        OID => Kind::Oid,
        FLOAT4 | FLOAT8 => Kind::Float,
        TEXT | VARCHAR | NAME | BYTEA | UUID => Kind::Bytes,
        BPCHAR => Kind::Bpchar,
        INTERVAL => Kind::Interval,
        _ => return None,
    })
}

pub fn is_integer(type_oid: u32) -> bool {
    matches!(type_oid, oid::INT2 | oid::INT4 | oid::INT8)
}

#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Null,
    Bool(bool),
    Int(i64),
    Oid(u32),
    Float(f64),
    Bytes(Vec<u8>),
    Interval {
        months: i32,
        days: i32,
        micros: i64,
    },
    /// A non-null value of a type the executors do not interpret.
    Opaque(Vec<u8>),
}

fn fixed<const N: usize>(b: &[u8], type_oid: u32) -> Result<[u8; N]> {
    b.try_into()
        .map_err(|_| corrupt(format!("{} bytes for type {type_oid}", b.len())))
}

impl Value {
    pub fn is_null(&self) -> bool {
        matches!(self, Value::Null)
    }

    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Value::Bool(b) => Some(*b),
            _ => None,
        }
    }

    /// Decodes a non-null value of `type_oid` from its row encoding.
    pub fn decode(type_oid: u32, b: &[u8]) -> Result<Value> {
        use oid::*;
        Ok(match type_oid {
            BOOL => Value::Bool(*b.first().ok_or_else(|| corrupt("empty bool"))? != 0),
            INT2 => Value::Int(i16::from_le_bytes(fixed(b, type_oid)?) as i64),
            INT4 | DATE => Value::Int(i32::from_le_bytes(fixed(b, type_oid)?) as i64),
            INT8 | TIME | TIMESTAMP | TIMESTAMPTZ => {
                Value::Int(i64::from_le_bytes(fixed(b, type_oid)?))
            }
            OID => Value::Oid(u32::from_le_bytes(fixed(b, type_oid)?)),
            FLOAT4 => Value::Float(f32::from_le_bytes(fixed(b, type_oid)?) as f64),
            FLOAT8 => Value::Float(f64::from_le_bytes(fixed(b, type_oid)?)),
            UUID => {
                let u: [u8; 16] = fixed(b, type_oid)?;
                Value::Bytes(u.to_vec())
            }
            TEXT | VARCHAR | NAME | BPCHAR | BYTEA => Value::Bytes(b.to_vec()),
            INTERVAL => {
                if b.len() != 16 {
                    return Err(corrupt("interval length"));
                }
                Value::Interval {
                    months: i32::from_le_bytes(b[0..4].try_into().unwrap()),
                    days: i32::from_le_bytes(b[4..8].try_into().unwrap()),
                    micros: i64::from_le_bytes(b[8..16].try_into().unwrap()),
                }
            }
            _ => Value::Opaque(b.to_vec()),
        })
    }

    /// The row encoding of a value of `type_oid`; `None` for NULL.
    pub fn encode(&self, type_oid: u32) -> Result<Option<Vec<u8>>> {
        use oid::*;
        Ok(Some(match (self, type_oid) {
            (Value::Null, _) => return Ok(None),
            (Value::Bool(b), BOOL) => vec![*b as u8],
            (Value::Int(v), INT2) => (*v as i16).to_le_bytes().to_vec(),
            (Value::Int(v), INT4 | DATE) => (*v as i32).to_le_bytes().to_vec(),
            (Value::Int(v), INT8 | TIME | TIMESTAMP | TIMESTAMPTZ) => v.to_le_bytes().to_vec(),
            (Value::Oid(v), OID) => v.to_le_bytes().to_vec(),
            (Value::Float(v), FLOAT4) => (*v as f32).to_le_bytes().to_vec(),
            (Value::Float(v), FLOAT8) => v.to_le_bytes().to_vec(),
            (Value::Bytes(b), TEXT | VARCHAR | NAME | BPCHAR | BYTEA | UUID) => b.clone(),
            (
                Value::Interval {
                    months,
                    days,
                    micros,
                },
                INTERVAL,
            ) => {
                let mut out = Vec::with_capacity(16);
                out.extend_from_slice(&months.to_le_bytes());
                out.extend_from_slice(&days.to_le_bytes());
                out.extend_from_slice(&micros.to_le_bytes());
                out
            }
            (Value::Opaque(b), _) => b.clone(),
            (v, t) => return unsupported(format!("value {v:?} as type {t}")),
        }))
    }
}

fn interval_key(months: i32, days: i32, micros: i64) -> i128 {
    const MICROS_PER_DAY: i128 = 86_400_000_000;
    (months as i128 * 30 + days as i128) * MICROS_PER_DAY + micros as i128
}

fn cmp_f64(a: f64, b: f64) -> Ordering {
    // PostgreSQL: NaN equals NaN and sorts above every other value; -0 = +0.
    match (a.is_nan(), b.is_nan()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        _ => a.partial_cmp(&b).unwrap_or(Ordering::Equal),
    }
}

fn trim_spaces(b: &[u8]) -> &[u8] {
    let mut end = b.len();
    while end > 0 && b[end - 1] == b' ' {
        end -= 1;
    }
    &b[..end]
}

/// Compares two non-null values of the comparison kind `kind`. Values of
/// different shapes compare equal, which a validated request never produces.
pub fn compare(kind: Kind, a: &Value, b: &Value) -> Ordering {
    match (a, b) {
        (Value::Bool(x), Value::Bool(y)) => x.cmp(y),
        (Value::Int(x), Value::Int(y)) => x.cmp(y),
        (Value::Oid(x), Value::Oid(y)) => x.cmp(y),
        (Value::Float(x), Value::Float(y)) => cmp_f64(*x, *y),
        (Value::Bytes(x), Value::Bytes(y)) if kind == Kind::Bpchar => {
            trim_spaces(x).cmp(trim_spaces(y))
        }
        (Value::Bytes(x), Value::Bytes(y)) => x.cmp(y),
        (
            Value::Interval {
                months: m1,
                days: d1,
                micros: u1,
            },
            Value::Interval {
                months: m2,
                days: d2,
                micros: u2,
            },
        ) => interval_key(*m1, *d1, *u1).cmp(&interval_key(*m2, *d2, *u2)),
        _ => Ordering::Equal,
    }
}

/// Appends a byte string identifying the value's equality class under
/// `compare`, for grouping. NULLs form one group.
pub fn group_key(out: &mut Vec<u8>, kind: Kind, v: &Value) {
    match v {
        Value::Null => out.push(0),
        Value::Bool(b) => out.extend_from_slice(&[1, *b as u8]),
        Value::Int(x) => {
            out.push(2);
            out.extend_from_slice(&x.to_be_bytes());
        }
        Value::Oid(x) => {
            out.push(3);
            out.extend_from_slice(&x.to_be_bytes());
        }
        Value::Float(x) => {
            out.push(4);
            let canonical = if x.is_nan() {
                f64::NAN.to_bits()
            } else if *x == 0.0 {
                0
            } else {
                x.to_bits()
            };
            out.extend_from_slice(&canonical.to_be_bytes());
        }
        Value::Bytes(b) => {
            out.push(5);
            let b = if kind == Kind::Bpchar {
                trim_spaces(b)
            } else {
                b
            };
            out.extend_from_slice(&(b.len() as u64).to_be_bytes());
            out.extend_from_slice(b);
        }
        Value::Interval {
            months,
            days,
            micros,
        } => {
            out.push(6);
            out.extend_from_slice(&interval_key(*months, *days, *micros).to_be_bytes());
        }
        Value::Opaque(b) => {
            out.push(7);
            out.extend_from_slice(&(b.len() as u64).to_be_bytes());
            out.extend_from_slice(b);
        }
    }
}

/// The numeric text of an integer, TesseraSQL's row encoding of `numeric`.
pub fn numeric_from_i128(v: i128) -> Vec<u8> {
    v.to_string().into_bytes()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn floats_follow_postgres() {
        let nan = Value::Float(f64::NAN);
        let inf = Value::Float(f64::INFINITY);
        assert_eq!(compare(Kind::Float, &nan, &inf), Ordering::Greater);
        assert_eq!(compare(Kind::Float, &nan, &nan), Ordering::Equal);
        assert_eq!(
            compare(Kind::Float, &Value::Float(-0.0), &Value::Float(0.0)),
            Ordering::Equal
        );
        let mut a = Vec::new();
        let mut b = Vec::new();
        group_key(&mut a, Kind::Float, &Value::Float(-0.0));
        group_key(&mut b, Kind::Float, &Value::Float(0.0));
        assert_eq!(a, b);
    }

    #[test]
    fn bpchar_ignores_trailing_spaces() {
        let a = Value::Bytes(b"ab  ".to_vec());
        let b = Value::Bytes(b"ab".to_vec());
        assert_eq!(compare(Kind::Bpchar, &a, &b), Ordering::Equal);
        assert_eq!(compare(Kind::Bytes, &a, &b), Ordering::Greater);
    }

    #[test]
    fn interval_month_is_thirty_days() {
        let month = Value::Interval {
            months: 1,
            days: 0,
            micros: 0,
        };
        let days = Value::Interval {
            months: 0,
            days: 30,
            micros: 0,
        };
        assert_eq!(compare(Kind::Interval, &month, &days), Ordering::Equal);
    }

    #[test]
    fn encode_decode_round_trip() {
        for (t, v) in [
            (oid::INT2, Value::Int(-7)),
            (oid::INT4, Value::Int(1 << 20)),
            (oid::INT8, Value::Int(i64::MIN)),
            (oid::DATE, Value::Int(-1)),
            (oid::TIMESTAMPTZ, Value::Int(1_700_000_000_000_000)),
            (oid::FLOAT4, Value::Float(1.5)),
            (oid::FLOAT8, Value::Float(-2.25)),
            (oid::BOOL, Value::Bool(true)),
            (oid::TEXT, Value::Bytes("héllo".as_bytes().to_vec())),
            (oid::UUID, Value::Bytes(vec![9; 16])),
            (oid::OID, Value::Oid(42)),
        ] {
            let bytes = v.encode(t).unwrap().unwrap();
            assert_eq!(Value::decode(t, &bytes).unwrap(), v, "type {t}");
        }
        assert!(Value::decode(oid::INT4, &[1, 2]).is_err());
        assert_eq!(numeric_from_i128(-12345), b"-12345".to_vec());
    }
}
