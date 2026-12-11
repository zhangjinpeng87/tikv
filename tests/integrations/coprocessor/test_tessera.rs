// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! TesseraSQL coprocessor requests (`REQ_TYPE_TESSERA_DAG`) through the
//! coprocessor endpoint: snapshot reads, paging and resume ranges, top-N,
//! partial aggregation, and lock reporting.

use kvproto::{
    coprocessor::{KeyRange, Request},
    kvrpcpb::{Context, IsolationLevel},
    tessera_coprocessor as pb,
};
use protobuf::Message;
use tessera_query::{
    row::{RowView, Slot, encode_row},
    value::oid,
};
use test_coprocessor::*;
use tikv::{
    coprocessor::{Endpoint, REQ_TYPE_TESSERA_DAG},
    storage::kv::RocksEngine,
};

const PREFIX: &[u8] = b"\x10d\x00\x00\x00\x07\x10\x00\x00\x40\x00\x00\x00\x00\x00\x01";

fn row_key(i: i64) -> Vec<u8> {
    let mut k = PREFIX.to_vec();
    // An int8 key component: non-null marker, then big-endian with the sign
    // flipped.
    k.push(0x02);
    k.extend_from_slice(&((i as u64) ^ (1 << 63)).to_be_bytes());
    k
}

fn table_range() -> KeyRange {
    let mut r = KeyRange::default();
    r.set_start(PREFIX.to_vec());
    let mut end = PREFIX.to_vec();
    *end.last_mut().unwrap() += 1;
    r.set_end(end);
    r
}

/// Rows `(id int8 at physical ID 1, v int4 at physical ID 2)`, with `v`
/// NULL for every fourth row.
fn row_value(i: i64) -> Vec<u8> {
    let v = if i % 4 == 3 {
        None
    } else {
        Some(((i % 3) as i32).to_le_bytes().to_vec())
    };
    encode_row(&[None, Some(i.to_le_bytes().to_vec()), v])
}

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

fn int4(v: i32) -> pb::Expr {
    let mut e = pb::Expr::default();
    e.set_tp(pb::ExprType::Const);
    e.set_type_oid(oid::INT4);
    let mut value = pb::Value::default();
    value.set_data(v.to_le_bytes().to_vec());
    e.set_value(value);
    e
}

fn base() -> pb::DagRequest {
    let mut dag = pb::DagRequest::default();
    dag.set_version(1);
    dag.set_columns(vec![column(1, oid::INT8), column(2, oid::INT4)].into());
    dag
}

fn request(dag: &pb::DagRequest, range: KeyRange, paging_size: u64, start_ts: u64) -> Request {
    let mut ctx = Context::default();
    ctx.set_isolation_level(IsolationLevel::Si);
    let mut req = Request::default();
    req.set_start_ts(start_ts);
    req.set_context(ctx);
    req.set_tp(REQ_TYPE_TESSERA_DAG);
    req.set_data(dag.write_to_bytes().unwrap());
    req.set_paging_size(paging_size);
    req.mut_ranges().push(range);
    req
}

fn ids(resp: &pb::DagResponse) -> Vec<i64> {
    resp.get_rows()
        .iter()
        .map(|r| {
            let k = r.get_key();
            (u64::from_be_bytes(k[k.len() - 8..].try_into().unwrap()) ^ (1 << 63)) as i64
        })
        .collect()
}

fn setup(n: i64) -> (Store<RocksEngine>, Endpoint<RocksEngine>) {
    let product = ProductTable::new();
    let (mut store, endpoint) = init_with_data(&product, &[(1, Some("name:1"), 1)]);
    store.begin();
    store.put(
        Context::default(),
        (0..n).map(|i| (row_key(i), row_value(i))).collect(),
    );
    store.commit();
    (store, endpoint)
}

#[test]
fn test_tessera_selection_paging_and_limit() {
    let (_store, endpoint) = setup(20);
    let mut dag = base();
    // v = 1
    let mut eq = pb::Expr::default();
    eq.set_tp(pb::ExprType::Eq);
    eq.set_type_oid(oid::BOOL);
    eq.set_compare_type_oid(oid::INT4);
    eq.set_children(vec![col(1, oid::INT4), int4(1)].into());
    dag.set_selection(vec![eq].into());

    // Without paging the whole range is processed and no range is returned.
    let resp = handle_request(&endpoint, request(&dag, table_range(), 0, u64::MAX));
    assert!(
        resp.get_other_error().is_empty(),
        "{}",
        resp.get_other_error()
    );
    assert!(!resp.has_range());
    let mut out = pb::DagResponse::default();
    out.merge_from_bytes(resp.get_data()).unwrap();
    assert_eq!(ids(&out), vec![1, 4, 10, 13, 16]);

    // Paging by 5 scanned rows: resume from the returned range's end.
    let mut range = table_range();
    let mut all = Vec::new();
    for _ in 0..10 {
        let resp = handle_request(&endpoint, request(&dag, range.clone(), 5, u64::MAX));
        let mut out = pb::DagResponse::default();
        out.merge_from_bytes(resp.get_data()).unwrap();
        all.extend(ids(&out));
        if !resp.has_range() {
            break;
        }
        assert_eq!(resp.get_range().get_start(), range.get_start());
        range.set_start(resp.get_range().get_end().to_vec());
    }
    assert_eq!(all, vec![1, 4, 10, 13, 16]);

    // A limit stops the scan and reports where it stopped.
    let mut limit = pb::Limit::default();
    limit.set_limit(2);
    dag.set_limit(limit);
    let resp = handle_request(&endpoint, request(&dag, table_range(), 0, u64::MAX));
    let mut out = pb::DagResponse::default();
    out.merge_from_bytes(resp.get_data()).unwrap();
    assert_eq!(ids(&out), vec![1, 4]);
    assert_eq!(out.get_stats().get_scanned_rows(), 5);
    let mut resume = row_key(4);
    resume.push(0);
    assert_eq!(resp.get_range().get_end(), &resume[..]);
}

#[test]
fn test_tessera_top_n_and_aggregation() {
    let (_store, endpoint) = setup(12);
    let mut dag = base();
    let mut top = pb::TopN::default();
    let mut key = pb::SortKey::default();
    key.set_expr(col(1, oid::INT4));
    key.set_descending(true);
    key.set_nulls_first(true);
    top.set_keys(vec![key].into());
    top.set_limit(6);
    dag.set_top_n(top);
    let resp = handle_request(&endpoint, request(&dag, table_range(), 0, u64::MAX));
    let mut out = pb::DagResponse::default();
    out.merge_from_bytes(resp.get_data()).unwrap();
    // NULLs first (3, 7, 11), then v = 2 in scan order (2, 5, 8).
    assert_eq!(ids(&out), vec![3, 7, 11, 2, 5, 8]);

    let mut dag = base();
    let mut agg = pb::Aggregation::default();
    agg.set_group_by(vec![col(1, oid::INT4)].into());
    let mut count = pb::AggFunc::default();
    count.set_kind(pb::AggKind::CountStar);
    let mut sum = pb::AggFunc::default();
    sum.set_kind(pb::AggKind::Sum);
    sum.set_arg(col(0, oid::INT8));
    agg.set_aggs(vec![count, sum].into());
    dag.set_aggregation(agg);
    let resp = handle_request(&endpoint, request(&dag, table_range(), 1, u64::MAX));
    // Aggregation ignores paging.
    assert!(!resp.has_range());
    let mut out = pb::DagResponse::default();
    out.merge_from_bytes(resp.get_data()).unwrap();
    let groups: Vec<(Slot<'_>, Slot<'_>, Slot<'_>)> = out
        .get_partial_rows()
        .iter()
        .map(|r| {
            let v = RowView::parse(r).unwrap();
            (v.get(0), v.get(1), v.get(3))
        })
        .collect();
    // Groups in first-appearance order: v = 0 (rows 0, 6, 9), 1 (1, 4, 10), 2 (2,
    // 5, 8), NULL (3, 7, 11).
    let two = 2i32.to_le_bytes();
    let three = 3i64.to_le_bytes();
    assert_eq!(groups.len(), 4);
    assert_eq!(
        groups[2],
        (Slot::Value(&two), Slot::Value(&three), Slot::Value(b"15"))
    );
    assert_eq!(groups[3].0, Slot::Null);
    assert_eq!(groups[3].2, Slot::Value(b"21"));
}

#[test]
fn test_tessera_snapshot_and_locks() {
    let (mut store, endpoint) = setup(4);
    let dag = base();
    // A prewritten but uncommitted row blocks readers at a later timestamp.
    store.begin();
    let lock_ts = store.current_ts().into_inner();
    store.put(Context::default(), vec![(row_key(2), row_value(100))]);
    let resp = handle_request(&endpoint, request(&dag, table_range(), 0, lock_ts + 1000));
    assert!(resp.has_locked(), "{:?}", resp);
    // A reader below the lock's start_ts does not see it.
    let resp = handle_request(&endpoint, request(&dag, table_range(), 0, lock_ts - 1));
    assert!(!resp.has_locked());
    let mut out = pb::DagResponse::default();
    out.merge_from_bytes(resp.get_data()).unwrap();
    assert_eq!(ids(&out), vec![0, 1, 2, 3]);
}

#[test]
fn test_tessera_rejects_unsupported_requests() {
    let (_store, endpoint) = setup(1);
    let mut dag = base();
    dag.set_version(9);
    let resp = handle_request(&endpoint, request(&dag, table_range(), 0, u64::MAX));
    assert!(resp.get_other_error().contains("unsupported"), "{:?}", resp);
}
