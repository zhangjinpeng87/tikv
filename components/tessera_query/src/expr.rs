// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Expressions of a TesseraSQL request, validated and compiled from protobuf.

use std::cmp::Ordering;

use kvproto::tessera_coprocessor as pb;

use crate::{
    Result, unsupported,
    value::{Kind, Value, compare, is_integer, kind_of, oid},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CmpOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

#[derive(Clone, Debug)]
pub enum Expr {
    Const(Value),
    Column(usize),
    Compare(CmpOp, Kind, Box<Expr>, Box<Expr>),
    And(Vec<Expr>),
    Or(Vec<Expr>),
    Not(Box<Expr>),
    IsNull(Box<Expr>, bool),
    IsDistinct(Kind, Box<Expr>, Box<Expr>, bool),
    InList(Kind, Box<Expr>, Vec<Expr>, bool),
    /// `IS [NOT] TRUE/FALSE/UNKNOWN`: expected value (`None`: unknown),
    /// negated.
    BoolTest(Box<Expr>, Option<bool>, bool),
    /// Integer widening: the value is unchanged.
    Widen(Box<Expr>),
}

/// Compiles an expression over columns of the given types. Returns the
/// expression and its result type OID.
pub fn compile(e: &pb::Expr, columns: &[u32]) -> Result<(Expr, u32)> {
    use pb::ExprType as T;
    let children = e.get_children();
    let child = |i: usize| -> Result<(Expr, u32)> {
        match children.get(i) {
            Some(c) => compile(c, columns),
            None => unsupported(format!("{:?} without operand {i}", e.get_tp())),
        }
    };
    let arity = |n: usize| -> Result<()> {
        if children.len() != n {
            return unsupported(format!("{:?} with {} operands", e.get_tp(), children.len()));
        }
        Ok(())
    };
    let bool_child = |i: usize| -> Result<Expr> {
        let (c, t) = child(i)?;
        if t != oid::BOOL {
            return unsupported(format!("boolean operand of type {t}"));
        }
        Ok(c)
    };
    // Operands of comparisons must have the comparison type exactly.
    let compare_kind = || -> Result<Kind> {
        let t = e.get_compare_type_oid();
        kind_of(t).map_or_else(|| unsupported(format!("comparison of type {t}")), Ok)
    };
    let typed_child = |i: usize| -> Result<Expr> {
        let (c, t) = child(i)?;
        if t != e.get_compare_type_oid() {
            return unsupported(format!(
                "operand of type {t} compared as {}",
                e.get_compare_type_oid()
            ));
        }
        Ok(c)
    };
    Ok(match e.get_tp() {
        T::Const => {
            let t = e.get_type_oid();
            let v = e.get_value();
            let value = if v.get_is_null() {
                Value::Null
            } else {
                Value::decode(t, v.get_data())?
            };
            (Expr::Const(value), t)
        }
        T::Column => {
            let i = e.get_column() as usize;
            match columns.get(i) {
                Some(t) => (Expr::Column(i), *t),
                None => return unsupported(format!("column {i} out of range")),
            }
        }
        tp @ (T::Eq | T::Ne | T::Lt | T::Le | T::Gt | T::Ge) => {
            arity(2)?;
            let op = match tp {
                T::Eq => CmpOp::Eq,
                T::Ne => CmpOp::Ne,
                T::Lt => CmpOp::Lt,
                T::Le => CmpOp::Le,
                T::Gt => CmpOp::Gt,
                _ => CmpOp::Ge,
            };
            let kind = compare_kind()?;
            (
                Expr::Compare(
                    op,
                    kind,
                    Box::new(typed_child(0)?),
                    Box::new(typed_child(1)?),
                ),
                oid::BOOL,
            )
        }
        T::And | T::Or => {
            let items = (0..children.len())
                .map(bool_child)
                .collect::<Result<Vec<_>>>()?;
            (
                if e.get_tp() == T::And {
                    Expr::And(items)
                } else {
                    Expr::Or(items)
                },
                oid::BOOL,
            )
        }
        T::Not => {
            arity(1)?;
            (Expr::Not(Box::new(bool_child(0)?)), oid::BOOL)
        }
        T::IsNull => {
            arity(1)?;
            (
                Expr::IsNull(Box::new(child(0)?.0), e.get_negated()),
                oid::BOOL,
            )
        }
        T::IsDistinctFrom => {
            arity(2)?;
            let kind = compare_kind()?;
            (
                Expr::IsDistinct(
                    kind,
                    Box::new(typed_child(0)?),
                    Box::new(typed_child(1)?),
                    e.get_negated(),
                ),
                oid::BOOL,
            )
        }
        T::InList => {
            if children.is_empty() {
                return unsupported("IN without operand");
            }
            let kind = compare_kind()?;
            let list = (1..children.len())
                .map(typed_child)
                .collect::<Result<Vec<_>>>()?;
            (
                Expr::InList(kind, Box::new(typed_child(0)?), list, e.get_negated()),
                oid::BOOL,
            )
        }
        tp @ (T::IsTrue | T::IsFalse | T::IsUnknown) => {
            arity(1)?;
            let expected = match tp {
                T::IsTrue => Some(true),
                T::IsFalse => Some(false),
                _ => None,
            };
            (
                Expr::BoolTest(Box::new(bool_child(0)?), expected, e.get_negated()),
                oid::BOOL,
            )
        }
        T::Cast => {
            arity(1)?;
            let (c, from) = child(0)?;
            let to = e.get_type_oid();
            let widening = matches!(
                (from, to),
                (oid::INT2, oid::INT2 | oid::INT4 | oid::INT8)
                    | (oid::INT4, oid::INT4 | oid::INT8)
                    | (oid::INT8, oid::INT8)
            );
            if !widening || !is_integer(to) {
                return unsupported(format!("cast from {from} to {to}"));
            }
            (Expr::Widen(Box::new(c)), to)
        }
        tp => return unsupported(format!("expression {tp:?}")),
    })
}

fn three_valued(result: Option<bool>) -> Value {
    match result {
        Some(b) => Value::Bool(b),
        None => Value::Null,
    }
}

impl Expr {
    /// Evaluates over a row of decoded column values. Never fails.
    pub fn eval(&self, row: &[Value]) -> Value {
        match self {
            Expr::Const(v) => v.clone(),
            Expr::Column(i) => row[*i].clone(),
            Expr::Widen(e) => e.eval(row),
            Expr::Compare(op, kind, a, b) => {
                let (a, b) = (a.eval(row), b.eval(row));
                if a.is_null() || b.is_null() {
                    return Value::Null;
                }
                let ord = compare(*kind, &a, &b);
                Value::Bool(match op {
                    CmpOp::Eq => ord == Ordering::Equal,
                    CmpOp::Ne => ord != Ordering::Equal,
                    CmpOp::Lt => ord == Ordering::Less,
                    CmpOp::Le => ord != Ordering::Greater,
                    CmpOp::Gt => ord == Ordering::Greater,
                    CmpOp::Ge => ord != Ordering::Less,
                })
            }
            Expr::And(items) => {
                // False dominates, then NULL.
                let mut saw_null = false;
                for e in items {
                    match e.eval(row) {
                        Value::Bool(false) => return Value::Bool(false),
                        Value::Null => saw_null = true,
                        _ => {}
                    }
                }
                three_valued(if saw_null { None } else { Some(true) })
            }
            Expr::Or(items) => {
                let mut saw_null = false;
                for e in items {
                    match e.eval(row) {
                        Value::Bool(true) => return Value::Bool(true),
                        Value::Null => saw_null = true,
                        _ => {}
                    }
                }
                three_valued(if saw_null { None } else { Some(false) })
            }
            Expr::Not(e) => match e.eval(row) {
                Value::Bool(b) => Value::Bool(!b),
                _ => Value::Null,
            },
            Expr::IsNull(e, negated) => Value::Bool(e.eval(row).is_null() != *negated),
            Expr::IsDistinct(kind, a, b, negated) => {
                let (a, b) = (a.eval(row), b.eval(row));
                let distinct = match (a.is_null(), b.is_null()) {
                    (true, true) => false,
                    (true, false) | (false, true) => true,
                    _ => compare(*kind, &a, &b) != Ordering::Equal,
                };
                Value::Bool(distinct != *negated)
            }
            Expr::InList(kind, e, list, negated) => {
                let v = e.eval(row);
                if v.is_null() {
                    return Value::Null;
                }
                let mut saw_null = false;
                for item in list {
                    let d = item.eval(row);
                    if d.is_null() {
                        saw_null = true;
                    } else if compare(*kind, &v, &d) == Ordering::Equal {
                        return Value::Bool(!negated);
                    }
                }
                three_valued(if saw_null { None } else { Some(*negated) })
            }
            Expr::BoolTest(e, expected, negated) => {
                let v = e.eval(row).as_bool();
                Value::Bool((v == *expected) != *negated)
            }
        }
    }

    /// True when the expression evaluates to TRUE (NULL rejects).
    pub fn is_true(&self, row: &[Value]) -> bool {
        matches!(self.eval(row), Value::Bool(true))
    }
}
