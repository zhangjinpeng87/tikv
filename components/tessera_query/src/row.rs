// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! TesseraSQL's row value format (TesseraSQL design chapter 03, section 5):
//!
//! ```text
//! version u8 | flags u8 | n_not_null u16 | n_null u16
//! | not-null column ids (sorted) | null column ids (sorted)   u8, or u32 if FLAG_WIDE_IDS
//! | end offset of each not-null value                        u16, or u32 if FLAG_WIDE_OFFSETS
//! | concatenated value bytes
//! ```
//!
//! All integers are little-endian. Columns are identified by physical ID; a
//! row without an ID was written before the column existed.

use crate::{Result, corrupt};

pub const ROW_VERSION: u8 = 1;
const FLAG_WIDE_IDS: u8 = 0x01;
const FLAG_WIDE_OFFSETS: u8 = 0x02;

/// What a row holds for one column.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Slot<'a> {
    /// The encoded value bytes.
    Value(&'a [u8]),
    Null,
    /// The row predates the column.
    Missing,
}

/// A parsed row header borrowing the encoded bytes.
pub struct RowView<'a> {
    bytes: &'a [u8],
    n_not_null: usize,
    n_null: usize,
    wide_ids: bool,
    wide_offsets: bool,
    ids_at: usize,
    offsets_at: usize,
    values_at: usize,
}

impl<'a> RowView<'a> {
    pub fn parse(bytes: &'a [u8]) -> Result<Self> {
        if bytes.len() < 6 || bytes[0] != ROW_VERSION {
            return Err(corrupt("bad row header"));
        }
        let flags = bytes[1];
        let n_not_null = u16::from_le_bytes([bytes[2], bytes[3]]) as usize;
        let n_null = u16::from_le_bytes([bytes[4], bytes[5]]) as usize;
        let wide_ids = flags & FLAG_WIDE_IDS != 0;
        let wide_offsets = flags & FLAG_WIDE_OFFSETS != 0;
        let id_width = if wide_ids { 4 } else { 1 };
        let off_width = if wide_offsets { 4 } else { 2 };
        let ids_at = 6;
        let offsets_at = ids_at + (n_not_null + n_null) * id_width;
        let values_at = offsets_at + n_not_null * off_width;
        if bytes.len() < values_at {
            return Err(corrupt("truncated row header"));
        }
        let view = Self {
            bytes,
            n_not_null,
            n_null,
            wide_ids,
            wide_offsets,
            ids_at,
            offsets_at,
            values_at,
        };
        // Offsets must be non-decreasing and inside the value area.
        let mut prev = 0;
        for i in 0..n_not_null {
            let end = view.end(i);
            if end < prev || end > bytes.len() - values_at {
                return Err(corrupt("bad value offsets"));
            }
            prev = end;
        }
        Ok(view)
    }

    fn id(&self, i: usize) -> u32 {
        if self.wide_ids {
            let at = self.ids_at + i * 4;
            u32::from_le_bytes(self.bytes[at..at + 4].try_into().unwrap())
        } else {
            self.bytes[self.ids_at + i] as u32
        }
    }

    fn end(&self, i: usize) -> usize {
        if self.wide_offsets {
            let at = self.offsets_at + i * 4;
            u32::from_le_bytes(self.bytes[at..at + 4].try_into().unwrap()) as usize
        } else {
            let at = self.offsets_at + i * 2;
            u16::from_le_bytes([self.bytes[at], self.bytes[at + 1]]) as usize
        }
    }

    /// Binary search over IDs `[lo, hi)` of the header, which are sorted.
    fn find(&self, mut lo: usize, mut hi: usize, id: u32) -> Option<usize> {
        while lo < hi {
            let mid = (lo + hi) / 2;
            match self.id(mid).cmp(&id) {
                std::cmp::Ordering::Equal => return Some(mid),
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
            }
        }
        None
    }

    pub fn get(&self, id: u32) -> Slot<'a> {
        if let Some(i) = self.find(0, self.n_not_null, id) {
            let start = if i == 0 { 0 } else { self.end(i - 1) };
            let values = &self.bytes[self.values_at..];
            return Slot::Value(&values[start..self.end(i)]);
        }
        if self
            .find(self.n_not_null, self.n_not_null + self.n_null, id)
            .is_some()
        {
            return Slot::Null;
        }
        Slot::Missing
    }
}

/// Encodes a row whose columns have IDs `0..n`; `None` is NULL.
pub fn encode_row(values: &[Option<Vec<u8>>]) -> Vec<u8> {
    let not_null: Vec<(u32, &Vec<u8>)> = values
        .iter()
        .enumerate()
        .filter_map(|(i, v)| v.as_ref().map(|v| (i as u32, v)))
        .collect();
    let nulls: Vec<u32> = values
        .iter()
        .enumerate()
        .filter(|(_, v)| v.is_none())
        .map(|(i, _)| i as u32)
        .collect();
    let total: usize = not_null.iter().map(|(_, v)| v.len()).sum();
    let wide_ids = values.len() > u8::MAX as usize + 1;
    let wide_offsets = total > u16::MAX as usize;
    let mut flags = 0;
    if wide_ids {
        flags |= FLAG_WIDE_IDS;
    }
    if wide_offsets {
        flags |= FLAG_WIDE_OFFSETS;
    }
    let mut out = Vec::with_capacity(6 + values.len() * 3 + total);
    out.push(ROW_VERSION);
    out.push(flags);
    out.extend_from_slice(&(not_null.len() as u16).to_le_bytes());
    out.extend_from_slice(&(nulls.len() as u16).to_le_bytes());
    for id in not_null
        .iter()
        .map(|(id, _)| *id)
        .chain(nulls.iter().copied())
    {
        if wide_ids {
            out.extend_from_slice(&id.to_le_bytes());
        } else {
            out.push(id as u8);
        }
    }
    let mut end = 0;
    for (_, v) in &not_null {
        end += v.len();
        if wide_offsets {
            out.extend_from_slice(&(end as u32).to_le_bytes());
        } else {
            out.extend_from_slice(&(end as u16).to_le_bytes());
        }
    }
    for (_, v) in &not_null {
        out.extend_from_slice(v);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip() {
        let row = encode_row(&[Some(vec![1, 0, 0, 0]), None, Some(b"abc".to_vec())]);
        let view = RowView::parse(&row).unwrap();
        assert_eq!(view.get(0), Slot::Value(&[1, 0, 0, 0]));
        assert_eq!(view.get(1), Slot::Null);
        assert_eq!(view.get(2), Slot::Value(b"abc"));
        assert_eq!(view.get(3), Slot::Missing);
    }

    #[test]
    fn wide_ids_and_offsets() {
        let mut values: Vec<Option<Vec<u8>>> = (0..300).map(|_| None).collect();
        values[299] = Some(vec![7; 70_000]);
        values[5] = Some(vec![1]);
        let row = encode_row(&values);
        assert_eq!(row[1], FLAG_WIDE_IDS | FLAG_WIDE_OFFSETS);
        let view = RowView::parse(&row).unwrap();
        assert_eq!(view.get(5), Slot::Value(&[1]));
        assert_eq!(view.get(299), Slot::Value(&vec![7; 70_000][..]));
        assert_eq!(view.get(0), Slot::Null);
        assert_eq!(view.get(300), Slot::Missing);
    }

    /// A row produced by TesseraSQL's `encode_row` for
    /// `[(1, int4 7), (2, NULL), (3, text 'hello')]`.
    #[test]
    fn decodes_tessera_bytes() {
        let bytes = [
            1, 0, 2, 0, 1, 0, // version, flags, 2 not null, 1 null
            1, 3, 2, // ids: 1, 3 not null; 2 null
            4, 0, 9, 0, // ends
            7, 0, 0, 0, b'h', b'e', b'l', b'l', b'o',
        ];
        let view = RowView::parse(&bytes).unwrap();
        assert_eq!(view.get(1), Slot::Value(&[7, 0, 0, 0]));
        assert_eq!(view.get(2), Slot::Null);
        assert_eq!(view.get(3), Slot::Value(b"hello"));
        assert!(RowView::parse(&bytes[..8]).is_err());
    }
}
