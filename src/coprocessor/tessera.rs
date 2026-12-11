// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Handler of TesseraSQL coprocessor requests (`REQ_TYPE_TESSERA_DAG`).
//!
//! The request scans region-clipped ranges of a TesseraSQL table's primary
//! index at the statement's read timestamp and feeds every row to a
//! [`tessera_query::Executor`]. Row-returning requests can stop early, when
//! their limit is reached or `paging_size` rows were scanned; the response's
//! `range` then is the processed part `[start, resume_key)` and the client
//! continues from `resume_key`.

use std::marker::PhantomData;

use api_version::{ApiV1, KvFormat, keyspace::KvPairEntry};
use async_trait::async_trait;
use kvproto::{
    coprocessor::{KeyRange, Response},
    kvrpcpb::ApiVersion,
    tessera_coprocessor::DagRequest,
};
use protobuf::Message;
use tidb_query_common::storage::{
    Range,
    scanner::{RangesScanner, RangesScannerOptions},
};
use tikv_util::deadline::Deadline;

use crate::{
    coprocessor::{dag::TikvStorage, *},
    storage::{Snapshot, SnapshotStore, Statistics},
};

/// Rows between deadline checks.
const CHECK_DEADLINE_EVERY: u64 = 256;

/// Length of the API v2 keyspace prefix ('x' and a 3-byte keyspace ID).
const KEYSPACE_PREFIX_LEN: usize = 4;

pub struct TesseraDagHandler<S: Snapshot, F: KvFormat> {
    executor: Option<tessera_query::Executor>,
    // Scans raw keys: response keys are returned without the keyspace
    // prefix, and the resume key with it (as the request ranges carry it).
    scanner: RangesScanner<TikvStorage<SnapshotStore<S>>, ApiV1>,
    first_start: Vec<u8>,
    paging_size: Option<u64>,
    deadline: Deadline,
    _phantom: PhantomData<F>,
}

impl<S: Snapshot, F: KvFormat> TesseraDagHandler<S, F> {
    pub fn new(
        req: DagRequest,
        ranges: Vec<KeyRange>,
        store: SnapshotStore<S>,
        paging_size: Option<u64>,
        deadline: Deadline,
    ) -> Result<Self> {
        let executor =
            tessera_query::Executor::new(&req).map_err(|e| Error::Other(e.to_string()))?;
        let first_start = ranges
            .first()
            .map(|r| r.get_start().to_vec())
            .unwrap_or_default();
        let scanner = RangesScanner::new(RangesScannerOptions {
            storage: TikvStorage::new(store, false),
            ranges: ranges
                .into_iter()
                .map(|r| Range::from_pb_range(r, false))
                .collect(),
            scan_backward_in_range: false,
            is_key_only: false,
            is_scanned_range_aware: false,
            load_commit_ts: false,
        });
        // Paging applies only to requests that return rows.
        let paging_size = paging_size.filter(|_| executor.can_page());
        Ok(Self {
            executor: Some(executor),
            scanner,
            first_start,
            paging_size,
            deadline,
            _phantom: PhantomData,
        })
    }

    fn strip(&self) -> usize {
        if F::TAG == ApiVersion::V2 {
            KEYSPACE_PREFIX_LEN
        } else {
            0
        }
    }
}

#[async_trait]
impl<S: Snapshot, F: KvFormat> RequestHandler for TesseraDagHandler<S, F> {
    async fn handle_request(&mut self) -> Result<HandlerOutput> {
        let strip = self.strip();
        let mut executor = self
            .executor
            .take()
            .ok_or_else(|| Error::Other("request already handled".into()))?;
        let mut scanned: u64 = 0;
        // The raw key after which scanning stopped early, if it did.
        let mut stopped_after: Option<Vec<u8>> = None;
        loop {
            if scanned % CHECK_DEADLINE_EVERY == 0 {
                self.deadline.check()?;
            }
            let Some(entry) = self.scanner.next().await? else {
                break;
            };
            let (key, value) = entry.kv();
            if key.len() < strip {
                return Err(Error::Other("key shorter than the keyspace prefix".into()));
            }
            executor
                .process(&key[strip..], value)
                .map_err(|e| Error::Other(e.to_string()))?;
            scanned += 1;
            if executor.is_done() || self.paging_size.is_some_and(|p| scanned >= p) {
                stopped_after = Some(key.to_vec());
                break;
            }
        }
        let data = executor.finish().map_err(|e| Error::Other(e.to_string()))?;
        let mut resp = Response::default();
        resp.set_data(box_try!(data.write_to_bytes()));
        if let Some(mut last) = stopped_after {
            // Resume right after the last scanned key.
            last.push(0);
            let mut range = KeyRange::default();
            range.set_start(self.first_start.clone());
            range.set_end(last);
            resp.set_range(range);
        }
        Ok(HandlerOutput::ready(resp))
    }

    fn collect_scan_statistics(&mut self, dest: &mut Statistics) {
        self.scanner.collect_storage_stats(dest)
    }
}
