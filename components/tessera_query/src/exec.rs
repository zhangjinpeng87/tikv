// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! The executor pipeline of a TesseraSQL request: decode the columns the
//! request reads, apply the selection, then keep rows (up to a limit), keep
//! the top N rows in sort order, or aggregate into partial states.

use std::{cmp::Ordering, collections::HashMap};

use kvproto::tessera_coprocessor as pb;

use crate::{
    Result, VERSION,
    expr::{Expr, compile},
    row::{RowView, Slot, encode_row},
    unsupported,
    value::{Kind, Value, compare, group_key, is_integer, kind_of, numeric_from_i128, oid},
};

struct Column {
    physical_id: u32,
    type_oid: u32,
    missing: Value,
}

struct SortKey {
    expr: Expr,
    kind: Kind,
    descending: bool,
    nulls_first: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum AggKind {
    CountStar,
    Count,
    Sum,
    Min,
    Max,
}

struct AggSpec {
    kind: AggKind,
    arg: Option<Expr>,
    arg_type: u32,
    arg_kind: Option<Kind>,
}

#[derive(Clone)]
struct AggState {
    count: i64,
    sum: i128,
    value: Value,
}

struct Group {
    keys: Vec<Value>,
    states: Vec<AggState>,
}

enum Mode {
    /// Qualifying rows in scan order, up to `limit`.
    Rows { limit: Option<u64> },
    /// The first `limit` rows in sort order (ties keep scan order).
    TopN {
        keys: Vec<SortKey>,
        limit: usize,
        /// Sorted; each entry is (sort values, key, value).
        kept: Vec<(Vec<Value>, Vec<u8>, Vec<u8>)>,
    },
    Aggregate {
        group_by: Vec<(Expr, u32, Kind)>,
        aggs: Vec<AggSpec>,
        index: HashMap<Vec<u8>, usize>,
        groups: Vec<Group>,
    },
}

/// Runs one TesseraSQL request over the rows of a scan, fed in key order.
pub struct Executor {
    columns: Vec<Column>,
    selection: Vec<Expr>,
    mode: Mode,
    rows: Vec<pb::KvPair>,
    scanned: u64,
}

impl Executor {
    pub fn new(req: &pb::DagRequest) -> Result<Self> {
        if req.get_version() != VERSION {
            return unsupported(format!("contract version {}", req.get_version()));
        }
        let mut columns = Vec::with_capacity(req.get_columns().len());
        for c in req.get_columns() {
            let m = c.get_missing_value();
            let missing = if !c.has_missing_value() || m.get_is_null() {
                Value::Null
            } else {
                Value::decode(c.get_type_oid(), m.get_data())?
            };
            columns.push(Column {
                physical_id: c.get_physical_id(),
                type_oid: c.get_type_oid(),
                missing,
            });
        }
        let types: Vec<u32> = columns.iter().map(|c| c.type_oid).collect();
        let mut selection = Vec::with_capacity(req.get_selection().len());
        for e in req.get_selection() {
            let (e, t) = compile(e, &types)?;
            if t != oid::BOOL {
                return unsupported(format!("selection of type {t}"));
            }
            selection.push(e);
        }
        let set = [req.has_limit(), req.has_top_n(), req.has_aggregation()]
            .iter()
            .filter(|b| **b)
            .count();
        if set > 1 {
            return unsupported("more than one of limit, top_n and aggregation");
        }
        let mode = if req.has_limit() {
            Mode::Rows {
                limit: Some(req.get_limit().get_limit()),
            }
        } else if req.has_top_n() {
            let top = req.get_top_n();
            let mut keys = Vec::with_capacity(top.get_keys().len());
            for k in top.get_keys() {
                let (expr, t) = compile(k.get_expr(), &types)?;
                let kind =
                    kind_of(t).map_or_else(|| unsupported(format!("sort key of type {t}")), Ok)?;
                keys.push(SortKey {
                    expr,
                    kind,
                    descending: k.get_descending(),
                    nulls_first: k.get_nulls_first(),
                });
            }
            Mode::TopN {
                keys,
                limit: usize::try_from(top.get_limit()).unwrap_or(usize::MAX),
                kept: Vec::new(),
            }
        } else if req.has_aggregation() {
            let agg = req.get_aggregation();
            let mut group_by = Vec::with_capacity(agg.get_group_by().len());
            for g in agg.get_group_by() {
                let (e, t) = compile(g, &types)?;
                let kind =
                    kind_of(t).map_or_else(|| unsupported(format!("group key of type {t}")), Ok)?;
                group_by.push((e, t, kind));
            }
            let mut aggs = Vec::with_capacity(agg.get_aggs().len());
            for a in agg.get_aggs() {
                aggs.push(compile_agg(a, &types)?);
            }
            Mode::Aggregate {
                group_by,
                aggs,
                index: HashMap::new(),
                groups: Vec::new(),
            }
        } else {
            Mode::Rows { limit: None }
        };
        if let Mode::Rows { limit: Some(0) } = mode {
            // Nothing to return; still valid.
        }
        Ok(Self {
            columns,
            selection,
            mode,
            rows: Vec::new(),
            scanned: 0,
        })
    }

    /// True when no further row can change the result.
    pub fn is_done(&self) -> bool {
        match &self.mode {
            Mode::Rows { limit: Some(n) } => self.rows.len() as u64 >= *n,
            _ => false,
        }
    }

    /// Whether the executor can stop and resume at a row boundary (only
    /// row-returning requests can be paged).
    pub fn can_page(&self) -> bool {
        matches!(self.mode, Mode::Rows { .. })
    }

    fn decode(&self, value: &[u8]) -> Result<Vec<Value>> {
        let view = RowView::parse(value)?;
        self.columns
            .iter()
            .map(|c| {
                Ok(match view.get(c.physical_id) {
                    Slot::Value(b) => Value::decode(c.type_oid, b)?,
                    Slot::Null => Value::Null,
                    Slot::Missing => c.missing.clone(),
                })
            })
            .collect()
    }

    /// Processes one stored row. `key` is the row's key without any
    /// keyspace prefix.
    pub fn process(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        self.scanned += 1;
        if self.is_done() {
            return Ok(());
        }
        let row = self.decode(value)?;
        if !self.selection.iter().all(|e| e.is_true(&row)) {
            return Ok(());
        }
        match &mut self.mode {
            Mode::Rows { .. } => {
                let mut kv = pb::KvPair::default();
                kv.set_key(key.to_vec());
                kv.set_value(value.to_vec());
                self.rows.push(kv);
            }
            Mode::TopN { keys, limit, kept } => {
                if *limit == 0 {
                    return Ok(());
                }
                let values: Vec<Value> = keys.iter().map(|k| k.expr.eval(&row)).collect();
                // The new row goes after every kept row that sorts equal to
                // it: ties keep scan order.
                let pos = kept.partition_point(|(other, ..)| {
                    sort_cmp(keys, other, &values) != Ordering::Greater
                });
                if pos >= *limit {
                    return Ok(());
                }
                kept.insert(pos, (values, key.to_vec(), value.to_vec()));
                kept.truncate(*limit);
            }
            Mode::Aggregate {
                group_by,
                aggs,
                index,
                groups,
            } => {
                let keys: Vec<Value> = group_by.iter().map(|(e, ..)| e.eval(&row)).collect();
                let mut hash = Vec::new();
                for ((_, _, kind), v) in group_by.iter().zip(&keys) {
                    group_key(&mut hash, *kind, v);
                }
                let gi = match index.get(&hash) {
                    Some(i) => *i,
                    None => {
                        groups.push(Group {
                            keys,
                            states: vec![
                                AggState {
                                    count: 0,
                                    sum: 0,
                                    value: Value::Null,
                                };
                                aggs.len()
                            ],
                        });
                        index.insert(hash, groups.len() - 1);
                        groups.len() - 1
                    }
                };
                for (spec, state) in aggs.iter().zip(&mut groups[gi].states) {
                    update(spec, state, &row);
                }
            }
        }
        Ok(())
    }

    /// Rows scanned so far.
    pub fn scanned(&self) -> u64 {
        self.scanned
    }

    pub fn finish(self) -> Result<pb::DagResponse> {
        let mut resp = pb::DagResponse::default();
        let mut stats = pb::ExecStats::default();
        stats.set_scanned_rows(self.scanned);
        match self.mode {
            Mode::Rows { .. } => {
                stats.set_returned_rows(self.rows.len() as u64);
                resp.set_rows(self.rows.into());
            }
            Mode::TopN { kept, .. } => {
                stats.set_returned_rows(kept.len() as u64);
                let rows: Vec<pb::KvPair> = kept
                    .into_iter()
                    .map(|(_, k, v)| {
                        let mut kv = pb::KvPair::default();
                        kv.set_key(k);
                        kv.set_value(v);
                        kv
                    })
                    .collect();
                resp.set_rows(rows.into());
            }
            Mode::Aggregate {
                group_by,
                aggs,
                groups,
                ..
            } => {
                stats.set_returned_rows(groups.len() as u64);
                let mut out = Vec::with_capacity(groups.len());
                for g in groups {
                    let mut values = Vec::new();
                    for ((_, t, _), v) in group_by.iter().zip(&g.keys) {
                        values.push(v.encode(*t)?);
                    }
                    for (spec, s) in aggs.iter().zip(&g.states) {
                        values.push(Value::Int(s.count).encode(oid::INT8)?);
                        match spec.kind {
                            AggKind::CountStar | AggKind::Count => {}
                            AggKind::Sum => values.push(if s.count == 0 {
                                None
                            } else {
                                Some(numeric_from_i128(s.sum))
                            }),
                            AggKind::Min | AggKind::Max => {
                                values.push(s.value.encode(spec.arg_type)?)
                            }
                        }
                    }
                    out.push(encode_row(&values));
                }
                resp.set_partial_rows(out.into());
            }
        }
        resp.set_stats(stats);
        Ok(resp)
    }
}

fn compile_agg(a: &pb::AggFunc, types: &[u32]) -> Result<AggSpec> {
    use pb::AggKind as K;
    let kind = match a.get_kind() {
        K::CountStar => AggKind::CountStar,
        K::Count => AggKind::Count,
        K::Sum | K::Avg => AggKind::Sum,
        K::Min => AggKind::Min,
        K::Max => AggKind::Max,
        k => return unsupported(format!("aggregate {k:?}")),
    };
    if kind == AggKind::CountStar {
        return Ok(AggSpec {
            kind,
            arg: None,
            arg_type: oid::INT8,
            arg_kind: None,
        });
    }
    if !a.has_arg() {
        return unsupported("aggregate without argument");
    }
    let (arg, t) = compile(a.get_arg(), types)?;
    let arg_kind = kind_of(t);
    match kind {
        AggKind::Sum if !is_integer(t) => return unsupported(format!("sum of type {t}")),
        AggKind::Min | AggKind::Max if arg_kind.is_none() => {
            return unsupported(format!("min/max of type {t}"));
        }
        _ => {}
    }
    Ok(AggSpec {
        kind,
        arg: Some(arg),
        arg_type: t,
        arg_kind,
    })
}

fn update(spec: &AggSpec, state: &mut AggState, row: &[Value]) {
    let v = match (&spec.arg, spec.kind) {
        (_, AggKind::CountStar) => {
            state.count += 1;
            return;
        }
        (Some(arg), _) => arg.eval(row),
        (None, _) => return,
    };
    if v.is_null() {
        return;
    }
    state.count += 1;
    match spec.kind {
        AggKind::CountStar | AggKind::Count => {}
        AggKind::Sum => {
            if let Value::Int(x) = v {
                state.sum += x as i128;
            }
        }
        AggKind::Min | AggKind::Max => {
            if state.value.is_null() {
                state.value = v;
                return;
            }
            let kind = spec.arg_kind.unwrap_or(Kind::Bytes);
            let ord = compare(kind, &v, &state.value);
            // A tie keeps the earlier value.
            if (spec.kind == AggKind::Min && ord == Ordering::Less)
                || (spec.kind == AggKind::Max && ord == Ordering::Greater)
            {
                state.value = v;
            }
        }
    }
}

/// Orders two rows' sort values as TesseraSQL's sort does.
fn sort_cmp(keys: &[SortKey], a: &[Value], b: &[Value]) -> Ordering {
    for (k, (x, y)) in keys.iter().zip(a.iter().zip(b)) {
        let ord = match (x.is_null(), y.is_null()) {
            (true, true) => Ordering::Equal,
            (true, false) => {
                if k.nulls_first {
                    Ordering::Less
                } else {
                    Ordering::Greater
                }
            }
            (false, true) => {
                if k.nulls_first {
                    Ordering::Greater
                } else {
                    Ordering::Less
                }
            }
            _ => {
                let o = compare(k.kind, x, y);
                if k.descending { o.reverse() } else { o }
            }
        };
        if ord != Ordering::Equal {
            return ord;
        }
    }
    Ordering::Equal
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::row::encode_row;

    fn column(physical_id: u32, type_oid: u32) -> pb::ColumnInfo {
        let mut c = pb::ColumnInfo::default();
        c.set_physical_id(physical_id);
        c.set_type_oid(type_oid);
        c
    }

    fn col(i: u32, t: u32) -> pb::Expr {
        let mut e = pb::Expr::default();
        e.set_tp(pb::ExprType::Column);
        e.set_column(i);
        e.set_type_oid(t);
        e
    }

    fn int8(v: i64) -> pb::Expr {
        let mut e = pb::Expr::default();
        e.set_tp(pb::ExprType::Const);
        e.set_type_oid(oid::INT8);
        let mut value = pb::Value::default();
        value.set_data(v.to_le_bytes().to_vec());
        e.set_value(value);
        e
    }

    fn cmp(tp: pb::ExprType, a: pb::Expr, b: pb::Expr, t: u32) -> pb::Expr {
        let mut e = pb::Expr::default();
        e.set_tp(tp);
        e.set_type_oid(oid::BOOL);
        e.set_compare_type_oid(t);
        e.set_children(vec![a, b].into());
        e
    }

    /// Rows (id int8 pid 1, grp int4 pid 2 or NULL every third row, f float8
    /// pid 3).
    fn rows() -> Vec<(Vec<u8>, Vec<u8>)> {
        (0..10i64)
            .map(|i| {
                let grp = if i % 3 == 0 {
                    None
                } else {
                    Some(((i % 2) as i32).to_le_bytes().to_vec())
                };
                // Physical IDs 1..=3 are encoded at slots 1..=3; slot 0 is NULL.
                let row = encode_row(&[
                    None,
                    Some(i.to_le_bytes().to_vec()),
                    grp,
                    Some((10.0 - i as f64).to_le_bytes().to_vec()),
                ]);
                (i.to_be_bytes().to_vec(), row)
            })
            .collect()
    }

    fn run(req: &pb::DagRequest) -> pb::DagResponse {
        let mut exec = Executor::new(req).unwrap();
        for (k, v) in rows() {
            exec.process(&k, &v).unwrap();
            if exec.is_done() {
                break;
            }
        }
        exec.finish().unwrap()
    }

    fn base() -> pb::DagRequest {
        let mut req = pb::DagRequest::default();
        req.set_version(VERSION);
        req.set_columns(
            vec![
                column(1, oid::INT8),
                column(2, oid::INT4),
                column(3, oid::FLOAT8),
            ]
            .into(),
        );
        req
    }

    #[test]
    fn selection_and_limit() {
        let mut req = base();
        req.set_selection(
            vec![cmp(pb::ExprType::Ge, col(0, oid::INT8), int8(4), oid::INT8)].into(),
        );
        let resp = run(&req);
        assert_eq!(resp.get_rows().len(), 6);
        let mut limit = pb::Limit::default();
        limit.set_limit(2);
        req.set_limit(limit);
        let resp = run(&req);
        let keys: Vec<i64> = resp
            .get_rows()
            .iter()
            .map(|r| i64::from_be_bytes(r.get_key().try_into().unwrap()))
            .collect();
        assert_eq!(keys, vec![4, 5]);
    }

    #[test]
    fn top_n_is_stable_and_orders_nulls() {
        let mut req = base();
        let mut top = pb::TopN::default();
        let mut k = pb::SortKey::default();
        k.set_expr(col(1, oid::INT4));
        k.set_nulls_first(true);
        top.set_keys(vec![k].into());
        top.set_limit(5);
        req.set_top_n(top);
        let resp = run(&req);
        let keys: Vec<i64> = resp
            .get_rows()
            .iter()
            .map(|r| i64::from_be_bytes(r.get_key().try_into().unwrap()))
            .collect();
        // NULL groups first (rows 0, 3, 6, 9), then grp 0 in scan order (2, ...).
        assert_eq!(keys, vec![0, 3, 6, 9, 2]);
    }

    #[test]
    fn partial_aggregates() {
        let mut req = base();
        let mut agg = pb::Aggregation::default();
        agg.set_group_by(vec![col(1, oid::INT4)].into());
        let mut count = pb::AggFunc::default();
        count.set_kind(pb::AggKind::CountStar);
        let mut sum = pb::AggFunc::default();
        sum.set_kind(pb::AggKind::Sum);
        sum.set_arg(col(0, oid::INT8));
        let mut max = pb::AggFunc::default();
        max.set_kind(pb::AggKind::Max);
        max.set_arg(col(2, oid::FLOAT8));
        agg.set_aggs(vec![count, sum, max].into());
        req.set_aggregation(agg);
        let resp = run(&req);
        let groups = resp.get_partial_rows();
        assert_eq!(groups.len(), 3);
        // First group: NULL key (row 0 first), rows 0, 3, 6, 9.
        let view = RowView::parse(&groups[0]).unwrap();
        assert_eq!(view.get(0), Slot::Null);
        assert_eq!(view.get(1), Slot::Value(&4i64.to_le_bytes()));
        assert_eq!(view.get(2), Slot::Value(&4i64.to_le_bytes()));
        assert_eq!(view.get(3), Slot::Value(b"18"));
        assert_eq!(view.get(5), Slot::Value(&10.0f64.to_le_bytes()));
        // Second group: grp 1 (row 1 first): rows 1, 5, 7.
        let view = RowView::parse(&groups[1]).unwrap();
        assert_eq!(view.get(0), Slot::Value(&1i32.to_le_bytes()));
        assert_eq!(view.get(3), Slot::Value(b"13"));
    }

    #[test]
    fn rejects_unknown_versions_and_types() {
        let mut req = base();
        req.set_version(2);
        assert!(Executor::new(&req).is_err());
        let mut req = base();
        req.set_selection(
            vec![cmp(
                pb::ExprType::Eq,
                col(0, oid::INT8),
                int8(1),
                oid::NUMERIC,
            )]
            .into(),
        );
        assert!(Executor::new(&req).is_err());
        let mut req = base();
        req.set_selection(
            vec![cmp(pb::ExprType::Eq, col(1, oid::INT4), int8(1), oid::INT8)].into(),
        );
        assert!(Executor::new(&req).is_err());
    }
}
