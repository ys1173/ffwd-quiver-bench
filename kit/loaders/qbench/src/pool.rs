//! Pre-decoded pool held in memory for replay, plus the per-send rewrite.
//!
//! The pool file is decoded (zstd) exactly once at startup and re-chunked into compact
//! `batch_rows`-row batches. Per send, only three columns are rebuilt:
//! - `ts`: a fresh `Vec<i64>` filled arithmetically (`start + i*step`).
//! - `trace_id` / `span_id`: one memcpy of the value buffer, then the first 8 bytes of each
//!   value are overwritten with the pass number as 8 lowercase hex chars. The offsets buffer
//!   is shared (Arc clone), and since only ASCII bytes are replaced inside ASCII values the
//!   result is valid UTF-8 without re-validation.
//!
//! Every other column is an `Arc` clone of the pool array (zero copy).

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Context, Result, bail, ensure};
use arrow::array::{Array, ArrayRef, AsArray, RecordBatch, StringArray, TimestampNanosecondArray};
use arrow::buffer::{Buffer, ScalarBuffer};
use arrow::compute::concat_batches;

use crate::schema::logs_schema;

pub struct Pool {
    pub batches: Vec<RecordBatch>,
    pub rows: u64,
    pub ts_idx: usize,
    pub trace_idx: usize,
    pub span_idx: usize,
    /// Rows per service / host in the pool (to pick query parameters).
    pub service_counts: Vec<(String, u64)>,
    pub host_counts: Vec<(String, u64)>,
}

impl Pool {
    /// Read the IPC file and re-chunk into `batch_rows`-row compact batches.
    pub fn load(path: &str, batch_rows: usize) -> Result<Self> {
        let file = std::fs::File::open(path).with_context(|| format!("open pool {path}"))?;
        let reader = arrow::ipc::reader::FileReader::try_new(std::io::BufReader::new(file), None)
            .with_context(|| format!("read pool {path}"))?;
        let want = logs_schema();
        let mut raw = Vec::new();
        for b in reader {
            let b = b?;
            // Project to the canonical schema order by name (tolerates column reordering).
            let cols: Vec<ArrayRef> = want
                .fields()
                .iter()
                .map(|f| {
                    b.column_by_name(f.name())
                        .cloned()
                        .with_context(|| format!("pool missing column {}", f.name()))
                })
                .collect::<Result<_>>()?;
            raw.push(RecordBatch::try_new(want.clone(), cols).context("pool column types")?);
        }
        Self::from_batches(raw, batch_rows)
    }

    pub fn from_batches(raw: Vec<RecordBatch>, batch_rows: usize) -> Result<Self> {
        ensure!(batch_rows > 0, "batch_rows must be > 0");
        let schema = logs_schema();
        let rows: u64 = raw.iter().map(|b| b.num_rows() as u64).sum();
        ensure!(rows > 0, "pool is empty");

        // Re-chunk: accumulate zero-copy slices, concat into one compact batch per chunk.
        let mut batches = Vec::new();
        let mut pending: Vec<RecordBatch> = Vec::new();
        let mut pending_rows = 0usize;
        for b in &raw {
            let mut off = 0;
            while off < b.num_rows() {
                let take = (batch_rows - pending_rows).min(b.num_rows() - off);
                pending.push(b.slice(off, take));
                pending_rows += take;
                off += take;
                if pending_rows == batch_rows {
                    batches.push(compact(&schema, &pending)?);
                    pending.clear();
                    pending_rows = 0;
                }
            }
        }
        if pending_rows > 0 {
            batches.push(compact(&schema, &pending)?);
        }
        drop(raw);

        let ts_idx = schema.index_of("ts")?;
        let trace_idx = schema.index_of("trace_id")?;
        let span_idx = schema.index_of("span_id")?;
        let mut svc: HashMap<String, u64> = HashMap::new();
        let mut host: HashMap<String, u64> = HashMap::new();
        for b in &batches {
            for idx in [trace_idx, span_idx] {
                let a = b.column(idx).as_string::<i32>();
                ensure!(a.null_count() == 0, "pool id column has nulls");
                let o = a.value_offsets();
                ensure!(o[0] == 0, "pool batch not compact");
                ensure!(a.values()[..o[a.len()] as usize].is_ascii(), "pool id column not ASCII");
                for w in o.windows(2) {
                    if w[1] - w[0] < 8 {
                        bail!("pool id value shorter than 8 bytes");
                    }
                }
            }
            for (col, map) in [("service", &mut svc), ("host", &mut host)] {
                let a = b.column_by_name(col).unwrap().as_string::<i32>();
                for v in a.iter().flatten() {
                    if let Some(c) = map.get_mut(v) {
                        *c += 1;
                    } else {
                        map.insert(v.to_string(), 1);
                    }
                }
            }
        }
        let sorted = |m: HashMap<String, u64>| {
            let mut v: Vec<(String, u64)> = m.into_iter().collect();
            v.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
            v
        };
        Ok(Self {
            batches,
            rows,
            ts_idx,
            trace_idx,
            span_idx,
            service_counts: sorted(svc),
            host_counts: sorted(host),
        })
    }

    /// A mid-popularity service: rank 10 of 50 (≈2 % of rows under Zipf 1.1).
    pub fn query_service(&self) -> String {
        let i = (self.service_counts.len() / 5).min(self.service_counts.len() - 1);
        self.service_counts[i].0.clone()
    }

    /// An active host: rank 10 by row count (well above the median host).
    pub fn query_host(&self) -> String {
        let i = 10.min(self.host_counts.len() - 1);
        self.host_counts[i].0.clone()
    }
}

/// Concatenate slices into one batch whose arrays own fresh buffers starting at offset 0
/// (`concat_batches` may hand a lone slice back unchanged).
fn compact(schema: &arrow::datatypes::SchemaRef, parts: &[RecordBatch]) -> Result<RecordBatch> {
    if parts.len() == 1 {
        let n = parts[0].num_rows() as u32;
        let idx = arrow::array::UInt32Array::from_iter_values(0..n);
        return Ok(arrow::compute::take_record_batch(&parts[0], &idx)?);
    }
    Ok(concat_batches(schema, parts)?)
}

/// 8 lowercase hex chars of the pass number.
pub fn pass_prefix(pass: u64) -> [u8; 8] {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let p = pass as u32;
    let mut out = [0u8; 8];
    for (i, o) in out.iter_mut().enumerate() {
        *o = HEX[((p >> ((7 - i) * 4)) & 0xf) as usize];
    }
    out
}

/// Copy a compact ASCII StringArray, overwriting the first 8 bytes of every value.
fn rewrite_prefix(a: &StringArray, prefix: &[u8; 8]) -> StringArray {
    let offsets = a.offsets().clone();
    let o = offsets.as_ref();
    let end = o[a.len()] as usize;
    let mut v = a.values()[..end].to_vec();
    for &start in &o[..a.len()] {
        let s = start as usize;
        v[s..s + 8].copy_from_slice(prefix);
    }
    // SAFETY: the pool was checked at load: compact offsets, ASCII values, each ≥ 8 bytes.
    // Replacing ASCII bytes with ASCII bytes keeps every value valid UTF-8 and every offset a
    // char boundary; offsets are unchanged.
    unsafe { StringArray::new_unchecked(offsets, Buffer::from_vec(v), None) }
}

/// One send-ready batch plus what was written into it.
pub struct Rewritten {
    pub batch: RecordBatch,
    pub ts_first: i64,
    pub ts_last: i64,
}

/// Rewrite batch `src` for replay pass `pass` with timestamps `start + i*step`.
pub fn rewrite(pool: &Pool, src: &RecordBatch, pass: u64, start: i64, step: i64) -> Rewritten {
    let n = src.num_rows();
    let prefix = pass_prefix(pass);
    let ts: Vec<i64> = (0..n as i64).map(|i| start + i * step).collect();
    let mut cols: Vec<ArrayRef> = src.columns().to_vec();
    cols[pool.ts_idx] = Arc::new(TimestampNanosecondArray::new(ScalarBuffer::from(ts), None));
    cols[pool.trace_idx] = Arc::new(rewrite_prefix(src.column(pool.trace_idx).as_string::<i32>(), &prefix));
    cols[pool.span_idx] = Arc::new(rewrite_prefix(src.column(pool.span_idx).as_string::<i32>(), &prefix));
    let batch = RecordBatch::try_new(src.schema(), cols).expect("same schema");
    Rewritten {
        batch,
        ts_first: start,
        ts_last: start + (n as i64 - 1) * step,
    }
}

/// The trace_id of row `i` of a rewritten batch.
pub fn trace_id_at(r: &Rewritten, trace_idx: usize, i: usize) -> String {
    r.batch.column(trace_idx).as_string::<i32>().value(i).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::datagen::{Catalog, gen_batch};
    use std::collections::HashSet;

    fn small_pool(rows: usize, batch_rows: usize) -> Pool {
        let cat = Catalog::new(9);
        let raw: Vec<RecordBatch> = (0..rows.div_ceil(5000))
            .map(|b| gen_batch(&cat, 9, b as u64, 5000, (rows - b * 5000).min(5000)))
            .collect();
        Pool::from_batches(raw, batch_rows).unwrap()
    }

    #[test]
    fn rechunks_to_batch_rows() {
        let p = small_pool(23_000, 4000);
        assert_eq!(p.rows, 23_000);
        assert_eq!(p.batches.len(), 6);
        assert!(p.batches[..5].iter().all(|b| b.num_rows() == 4000));
        assert_eq!(p.batches[5].num_rows(), 3000);
        assert_eq!(p.service_counts.len(), 50);
        assert!(!p.query_service().is_empty() && p.query_host().starts_with("host-"));
    }

    #[test]
    fn ids_unique_across_passes_and_format_kept() {
        let p = small_pool(12_000, 3000);
        let mut traces: HashSet<String> = HashSet::new();
        let mut spans: HashSet<String> = HashSet::new();
        let mut trace_rows = 0usize;
        for pass in 0..3u64 {
            let mut prev: Option<String> = None;
            for b in &p.batches {
                let r = rewrite(&p, b, pass, 0, 1);
                let t = r.batch.column(p.trace_idx).as_string::<i32>();
                let s = r.batch.column(p.span_idx).as_string::<i32>();
                let pre = std::str::from_utf8(&pass_prefix(pass)).unwrap().to_string();
                for i in 0..r.batch.num_rows() {
                    assert_eq!(t.value(i).len(), 32);
                    assert_eq!(s.value(i).len(), 16);
                    assert!(t.value(i).starts_with(&pre) && s.value(i).starts_with(&pre));
                    // Untouched suffix.
                    let orig = b.column(p.trace_idx).as_string::<i32>().value(i);
                    assert_eq!(&t.value(i)[8..], &orig[8..]);
                    assert!(spans.insert(s.value(i).to_string()), "span id repeated");
                    if prev.as_deref() != Some(t.value(i)) {
                        trace_rows += 1;
                        traces.insert(t.value(i).to_string());
                    }
                    prev = Some(t.value(i).to_string());
                }
            }
        }
        assert_eq!(spans.len(), 3 * 12_000);
        assert_eq!(
            traces.len(),
            trace_rows,
            "a trace id was reused across traces or passes"
        );
        // Source pool untouched.
        let again = rewrite(&p, &p.batches[0], 0, 0, 1);
        assert_eq!(
            again.batch.column(p.trace_idx).as_string::<i32>().value(0)[..8],
            *"00000000"
        );
        assert_ne!(
            &p.batches[0].column(p.trace_idx).as_string::<i32>().value(0)[..8],
            "00000000"
        );
    }

    #[test]
    fn ts_rewrite_is_monotonic() {
        let p = small_pool(5000, 2500);
        let r = rewrite(&p, &p.batches[0], 0, 1_000_000_000, 7);
        let ts = r
            .batch
            .column(p.ts_idx)
            .as_primitive::<arrow::datatypes::TimestampNanosecondType>();
        assert!(ts.values().windows(2).all(|w| w[1] > w[0]));
        assert_eq!(ts.value(0), r.ts_first);
        assert_eq!(ts.value(ts.len() - 1), r.ts_last);
        // Other columns are shared, not copied.
        let msg = p.batches[0].column_by_name("message").unwrap();
        let out = r.batch.column_by_name("message").unwrap();
        assert!(Arc::ptr_eq(msg, out));
    }

    #[test]
    fn pass_prefix_hex() {
        assert_eq!(&pass_prefix(0), b"00000000");
        assert_eq!(&pass_prefix(0x1a2b), b"00001a2b");
    }
}
