//! `qbench gate`: the answer check that must pass before an engine's timings count.
//!
//! Loads a small dataset with *fixed* timestamps (the same rows in every engine, unlike a
//! timed load whose timestamps come from the wall clock), computes the true answer to every
//! query of the default suite directly from the generated rows, runs the same SQL the
//! benchmark runs, and compares. An engine that returns a different answer fails the gate,
//! and its benchmark numbers must not be reported.
//!
//! Comparison is on content, normalised across engines: timestamps to integer ns (any unit),
//! dictionary-encoded strings to plain strings, numbers to f64; averages within 1e-9
//! relative. Q2 / Q5 are compared in order (timestamps are unique, so the order is defined).

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Context, Result, bail};
use arrow::array::{Array, AsArray, RecordBatch};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Float64Type, Int64Type, TimeUnit};
use serde::Serialize;

use crate::datagen::{Catalog, gen_batch};
use crate::pool::{Pool, rewrite};
use crate::queries::{Params, default_suite};
use crate::runner::dialect;
use crate::targets::{Endpoints, IpcCompression, Querier, Sink, Target, ipc_options};

const MIN_NS: i64 = 60_000_000_000;

pub struct GateArgs {
    pub target: Target,
    pub rows: usize,
    pub seed: u64,
    /// First timestamp (ns since epoch) and the span the rows are spread over.
    pub start_ns: i64,
    pub span_ns: i64,
    pub batch_rows: usize,
    pub wait_secs: u64,
    /// Kit self-test only: send the newest batch with every duration_ms raised by 1 s, so the
    /// engine stores different data from the truth and the gate must fail.
    pub tamper: bool,
}

#[derive(Serialize)]
pub struct GateReport {
    pub target: &'static str,
    pub rows: usize,
    pub passed: bool,
    pub service: String,
    pub host: String,
    pub queries: Vec<QueryCheck>,
}

#[derive(Serialize)]
pub struct QueryCheck {
    pub id: String,
    pub passed: bool,
    pub expected: String,
    pub got: String,
}

/// One row, as far as the suite needs it.
struct Row {
    ts: i64,
    service: String,
    level: String,
    host: String,
    status: f64,
    duration_ms: f64,
    path: String,
    trace_id: String,
    span_id: String,
}

pub async fn run_gate(a: GateArgs, ep: &Endpoints) -> Result<GateReport> {
    let d = dialect(a.target)?;
    // 1. the dataset: generated, then rewritten with fixed, evenly spaced timestamps
    let cat = Catalog::new(a.seed);
    let mut raw = Vec::new();
    let mut made = 0usize;
    let mut idx = 0u64;
    while made < a.rows {
        let n = (a.rows - made).min(a.batch_rows);
        raw.push(gen_batch(&cat, a.seed, idx, a.batch_rows, n));
        made += n;
        idx += 1;
    }
    let pool = Pool::from_batches(raw, a.batch_rows)?;
    let step = (a.span_ns / a.rows.max(1) as i64).max(1);
    let mut batches = Vec::new();
    let mut next = a.start_ns;
    for b in &pool.batches {
        let r = rewrite(&pool, b, 0, next, step);
        next = r.ts_last + step;
        batches.push(r.batch);
    }
    let rows = to_rows(&batches)?;
    let t_end = rows.iter().map(|r| r.ts).max().context("empty gate dataset")?;
    // three trace ids spread through the data
    let trace_ids: Vec<String> = [rows.len() / 4, rows.len() / 2, 3 * rows.len() / 4]
        .iter()
        .map(|&i| rows[i].trace_id.clone())
        .collect();
    let params = Params { service: pool.query_service(), host: pool.query_host(), t_end_ns: t_end, trace_ids };

    // 2. load it, one batch at a time, each acked before the next
    let opts = ipc_options(IpcCompression::None)?;
    let mut sink = match a.target {
        Target::Quiver => Sink::Quiver(crate::targets::quiver::QuiverSink::connect(ep, opts).await?),
        Target::Clickhouse => Sink::Clickhouse(crate::targets::clickhouse::ChSink::new(
            crate::targets::clickhouse::http_client(ep, 1)?,
            ep,
            opts,
        )),
        Target::Elasticsearch => Sink::Elasticsearch(crate::targets::elasticsearch::EsSink::new(
            crate::targets::elasticsearch::http_client(ep, 1)?,
            ep,
        )),
        Target::Null => bail!("--target null has nothing to check"),
    };
    let last = batches.len().saturating_sub(1);
    for (i, b) in batches.iter().enumerate() {
        let b = if a.tamper && i == last { tamper(b)? } else { b.clone() };
        sink.send(b).await.map_err(|e| anyhow::anyhow!("gate load: {} {}", e.kind, e.msg))?;
    }

    // 3. wait until every row is visible
    let mut q = Querier::connect(a.target, ep, "none").await?;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(a.wait_secs);
    loop {
        q.before_verify().await?;
        let out = q.run(crate::queries::verify_sql(d)).await?;
        let n = out.batches.first().and_then(|b| num(b, &["n"], 0)).unwrap_or(0.0) as usize;
        if n == rows.len() {
            break;
        }
        if std::time::Instant::now() > deadline {
            bail!("gate: {n} of {} rows visible after {} s", rows.len(), a.wait_secs);
        }
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    }

    // 4. every query against the truth
    let mut checks = Vec::new();
    for def in default_suite() {
        let iters = if def.id == "Q3" { params.trace_ids.len() } else { 1 };
        for it in 0..iters {
            let sql = (def.build)(&params, d, it);
            let id = if def.id == "Q3" { format!("Q3#{}", it + 1) } else { def.id.to_string() };
            let (expected, got) = match q.run(&sql).await {
                Ok(out) => (truth(def.id, &rows, &params, it), observed(def.id, &out.batches)),
                Err(e) => (truth(def.id, &rows, &params, it), format!("error: {e:#}")),
            };
            checks.push(QueryCheck { passed: expected == got, id, expected, got });
        }
    }
    Ok(GateReport {
        target: a.target.name(),
        rows: rows.len(),
        passed: checks.iter().all(|c| c.passed),
        service: params.service,
        host: params.host,
        queries: checks,
    })
}

// ── truth, computed from the generated rows ─────────────────────────────────────────────

fn truth(id: &str, rows: &[Row], p: &Params, it: usize) -> String {
    let in_window = |r: &Row, minutes: i64| r.ts >= p.t_end_ns - minutes * MIN_NS && r.ts <= p.t_end_ns;
    match id {
        "Q1" => {
            let sel: Vec<&Row> = rows.iter().filter(|r| r.service == p.service && in_window(r, 5)).collect();
            let avg = if sel.is_empty() { 0.0 } else { sel.iter().map(|r| r.duration_ms).sum::<f64>() / sel.len() as f64 };
            fmt_q1(sel.len() as f64, avg)
        }
        "Q2" => {
            let mut ts: Vec<i64> = rows.iter().filter(|r| r.service == p.service && r.level == "ERROR").map(|r| r.ts).collect();
            ts.sort_unstable_by(|a, b| b.cmp(a));
            ts.truncate(100);
            format!("{} rows, ts {:?}", ts.len(), ts)
        }
        "Q3" => {
            let tid = &p.trace_ids[it % p.trace_ids.len()];
            let spans: BTreeSet<&str> = rows.iter().filter(|r| &r.trace_id == tid).map(|r| r.span_id.as_str()).collect();
            format!("{} rows, spans {:?}", spans.len(), spans)
        }
        "Q4" => {
            let mut m: BTreeMap<i64, u64> = BTreeMap::new();
            for r in rows.iter().filter(|r| r.service == p.service && r.status >= 500.0 && in_window(r, 10)) {
                *m.entry(r.ts.div_euclid(MIN_NS) * MIN_NS).or_default() += 1;
            }
            format!("{m:?}")
        }
        "Q5" => {
            let mut sel: Vec<&Row> = rows.iter().filter(|r| r.host == p.host && in_window(r, 2)).collect();
            sel.sort_unstable_by(|a, b| b.ts.cmp(&a.ts));
            sel.truncate(1000);
            fmt_q5(sel.iter().map(|r| (r.path.clone(), r.status, r.duration_ms)))
        }
        _ => unreachable!(),
    }
}

fn fmt_q1(n: f64, avg: f64) -> String {
    // average to 9 significant digits: engines sum in different orders
    format!("n={n} avg={avg:.9e}")
}

fn fmt_q5(it: impl Iterator<Item = (String, f64, f64)>) -> String {
    let v: Vec<String> = it.map(|(p, s, d)| format!("{p}|{s}|{d:.9e}")).collect();
    format!("{} rows, {:?}", v.len(), v)
}

// ── what the engine returned, normalised ────────────────────────────────────────────────

fn observed(id: &str, batches: &[RecordBatch]) -> String {
    match id {
        "Q1" => {
            let b = batches.iter().find(|b| b.num_rows() > 0);
            let n = b.and_then(|b| num(b, &["n"], 0)).unwrap_or(0.0);
            let avg = b.and_then(|b| num(b, &["avg_ms"], 0)).unwrap_or(0.0);
            fmt_q1(n, if n == 0.0 { 0.0 } else { avg })
        }
        "Q2" => {
            let ts: Vec<i64> = each(batches, |b, i| ts_ns(b, &["ts", "@timestamp"], i)).into_iter().flatten().collect();
            format!("{} rows, ts {:?}", ts.len(), ts)
        }
        "Q3" => {
            let spans: BTreeSet<String> = each(batches, |b, i| string(b, &["span_id"], i)).into_iter().flatten().collect();
            format!("{} rows, spans {:?}", spans.len(), spans)
        }
        "Q4" => {
            let mut m: BTreeMap<i64, u64> = BTreeMap::new();
            for (k, v) in each(batches, |b, i| Some((ts_ns(b, &["minute"], i)?, num(b, &["n"], i)? as u64))).into_iter().flatten() {
                m.insert(k, v);
            }
            format!("{m:?}")
        }
        "Q5" => fmt_q5(
            each(batches, |b, i| Some((string(b, &["path"], i)?, num(b, &["status"], i)?, num(b, &["duration_ms"], i)?)))
                .into_iter()
                .flatten(),
        ),
        _ => unreachable!(),
    }
}

fn each<T>(batches: &[RecordBatch], f: impl Fn(&RecordBatch, usize) -> T) -> Vec<T> {
    batches.iter().flat_map(|b| (0..b.num_rows()).map(|i| f(b, i)).collect::<Vec<_>>()).collect()
}

fn column<'a>(b: &'a RecordBatch, names: &[&str]) -> Option<&'a dyn Array> {
    let schema = b.schema();
    names
        .iter()
        .find_map(|n| schema.fields().iter().position(|f| f.name().eq_ignore_ascii_case(n)))
        .map(|i| b.column(i).as_ref())
}

fn num(b: &RecordBatch, names: &[&str], i: usize) -> Option<f64> {
    let c = cast(column(b, names)?, &DataType::Float64).ok()?;
    let a = c.as_primitive::<Float64Type>();
    (!a.is_null(i)).then(|| a.value(i))
}

fn string(b: &RecordBatch, names: &[&str], i: usize) -> Option<String> {
    let c = cast(column(b, names)?, &DataType::Utf8).ok()?;
    let a = c.as_string::<i32>();
    (!a.is_null(i)).then(|| a.value(i).to_string())
}

/// A timestamp column (any unit, with or without zone) or an integer, as ns.
fn ts_ns(b: &RecordBatch, names: &[&str], i: usize) -> Option<i64> {
    let col = column(b, names)?;
    let mult = match col.data_type() {
        DataType::Timestamp(u, _) => match u {
            TimeUnit::Second => 1_000_000_000,
            TimeUnit::Millisecond => 1_000_000,
            TimeUnit::Microsecond => 1_000,
            TimeUnit::Nanosecond => 1,
        },
        DataType::Date64 => 1_000_000,
        // ClickHouse sends DateTime (seconds) as a 32-bit integer
        DataType::UInt32 | DataType::Int32 => 1_000_000_000,
        _ => 1,
    };
    let c = match col.data_type() {
        DataType::Timestamp(u, _) => cast(&cast(col, &DataType::Timestamp(*u, None)).ok()?, &DataType::Int64).ok()?,
        _ => cast(col, &DataType::Int64).ok()?,
    };
    let a = c.as_primitive::<Int64Type>();
    (!a.is_null(i)).then(|| a.value(i) * mult)
}

fn to_rows(batches: &[RecordBatch]) -> Result<Vec<Row>> {
    let mut out = Vec::new();
    for b in batches {
        for i in 0..b.num_rows() {
            out.push(Row {
                ts: ts_ns(b, &["ts"], i).context("ts")?,
                service: string(b, &["service"], i).context("service")?,
                level: string(b, &["level"], i).context("level")?,
                host: string(b, &["host"], i).context("host")?,
                status: num(b, &["status"], i).context("status")?,
                duration_ms: num(b, &["duration_ms"], i).context("duration_ms")?,
                path: string(b, &["path"], i).context("path")?,
                trace_id: string(b, &["trace_id"], i).context("trace_id")?,
                span_id: string(b, &["span_id"], i).context("span_id")?,
            });
        }
    }
    Ok(out)
}

/// Self-test: the same batch with every duration_ms + 1000 (row count unchanged).
fn tamper(b: &RecordBatch) -> Result<RecordBatch> {
    use arrow::array::Float64Array;
    use std::sync::Arc;
    let i = b.schema().index_of("duration_ms")?;
    let d = cast(b.column(i), &DataType::Float64)?;
    let d: Float64Array = d.as_primitive::<Float64Type>().iter().map(|v| v.map(|x| x + 1000.0)).collect();
    let mut cols = b.columns().to_vec();
    cols[i] = cast(&(Arc::new(d) as arrow::array::ArrayRef), b.schema().field(i).data_type())?;
    Ok(RecordBatch::try_new(b.schema(), cols)?)
}
