// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Executors for TesseraSQL coprocessor requests
//! (`kvproto::tessera_coprocessor`, request type 201).
//!
//! TesseraSQL is a PostgreSQL-compatible SQL layer with its own key and row
//! encodings, so these executors share nothing with the TiDB executors in
//! `tidb_query_*`. They decode TesseraSQL's row value format, evaluate a
//! small set of expressions whose semantics are exactly PostgreSQL's (as
//! TesseraSQL implements them: the `C` collation for text, `NaN` above every
//! other float, `NULLS FIRST/LAST`), and produce either the qualifying rows
//! as stored or partial aggregate states. None of the expressions can fail
//! on valid data, so pushing them down never changes whether a statement
//! fails.
//!
//! The contract is described in TesseraSQL's design chapter 13
//! (`docs/technical-design/13-storage-pushdown.md`); TesseraSQL carries a
//! reference implementation of the same contract (`tessera-copr`).

pub mod exec;
pub mod expr;
pub mod row;
pub mod value;

pub use exec::Executor;

/// The contract version this build understands.
pub const VERSION: u32 = 1;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The request uses something this executor does not implement.
    #[error("unsupported tessera request: {0}")]
    Unsupported(String),
    /// A stored row or a value in the request is malformed.
    #[error("corrupt tessera row encoding: {0}")]
    Corrupt(String),
}

pub type Result<T> = std::result::Result<T, Error>;

pub(crate) fn unsupported<T>(what: impl Into<String>) -> Result<T> {
    Err(Error::Unsupported(what.into()))
}

pub(crate) fn corrupt(what: impl Into<String>) -> Error {
    Error::Corrupt(what.into())
}
