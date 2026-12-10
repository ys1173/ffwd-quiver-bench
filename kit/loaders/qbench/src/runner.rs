//! `qbench query` and `qbench verify`.

use std::time::{Duration, Instant};

use anyhow::{Result, bail};
use arrow::array::{Array, AsArray, RecordBatch};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Int64Type};
use serde::Serialize;

use crate::meta::LoadMeta;
use crate::queries::{Dialect, Params, default_suite, verify_sql};
use crate::targets::{Endpoints, Querier, Target};

pub fn dialect(t: Target) -> Result<Dialect> {
    Ok(match t {
        Target::Quiver => Dialect::DataFusion,
        Target::Clickhouse => Dialect::ClickHouse,
        Target::Elasticsearch => Dialect::EsQl,
        Target::Null => bail!("--target null cannot be queried"),
    })
}

#[derive(Serialize, Default)]
pub struct Lat {
    pub mean: f64,
    pub min: f64,
    pub p50: f64,
    pub p95: f64,
    pub p99: f64,
    pub max: f64,
}

/// Nearest-rank percentiles over the (small) set of timed iterations.
pub fn summarize(ms: &[f64]) -> Lat {
    if ms.is_empty() {
        return Lat::default();
    }
    let mut v = ms.to_vec();
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let pct = |p: f64| v[(((p * v.len() as f64).ceil() as usize).max(1) - 1).min(v.len() - 1)];
    Lat {
        mean: v.iter().sum::<f64>() / v.len() as f64,
        min: v[0],
        p50: pct(0.50),
        p95: pct(0.95),
        p99: pct(0.99),
        max: v[v.len() - 1],
    }
}

#[derive(Serialize)]
pub struct QueryResult {
    pub id: String,
    pub intent: String,
    pub sql: String,
    pub iterations: usize,
    pub ok: usize,
    pub errors: usize,
    pub error_samples: Vec<String>,
    pub latency_ms: Lat,
    pub samples_ms: Vec<f64>,
    pub rows_first: Option<u64>,
    pub rows_min: Option<u64>,
    pub rows_max: Option<u64>,
    pub rows_mean: f64,
    pub result_arrow_bytes_mean: f64,
}

#[derive(Serialize)]
pub struct QueryReport {
    pub kind: &'static str,
    pub target: String,
    pub suite: String,
    pub cold: bool,
    pub tag: Option<String>,
    pub warmup: usize,
    pub iterations: usize,
    pub meta: String,
    pub started_at: String,
    pub params: serde_json::Value,
    pub queries: Vec<QueryResult>,
}

pub struct QueryArgs {
    pub target: Target,
    pub suite: String,
    pub meta_path: String,
    pub iterations: usize,
    pub warmup: usize,
    pub cold: bool,
    pub tag: Option<String>,
    pub only: Option<Vec<String>>,
    pub ch_output_compression: String,
}

pub async fn run_query(a: QueryArgs, meta: &LoadMeta, ep: &Endpoints) -> Result<QueryReport> {
    if a.suite != "default" {
        bail!("unknown suite {:?} (only 'default')", a.suite);
    }
    let d = dialect(a.target)?;
    let p = Params::from_meta(meta)?;
    let mut q = Querier::connect(a.target, ep, &a.ch_output_compression).await?;
    let started_at = chrono::Utc::now().to_rfc3339();
    let mut out = Vec::new();
    for def in default_suite() {
        if let Some(only) = &a.only {
            if !only.iter().any(|o| o.eq_ignore_ascii_case(def.id)) {
                continue;
            }
        }
        let mut samples = Vec::new();
        let mut rows = Vec::new();
        let mut bytes = Vec::new();
        let mut errors = 0;
        let mut error_samples = Vec::new();
        for i in 0..a.warmup + a.iterations {
            let sql = (def.build)(&p, d, i);
            let t0 = Instant::now();
            let r = q.run(&sql).await;
            let ms = t0.elapsed().as_secs_f64() * 1000.0;
            let timed = i >= a.warmup;
            match r {
                Ok(o) => {
                    if timed {
                        samples.push(ms);
                        rows.push(o.rows);
                        bytes.push(o.bytes as f64);
                    }
                }
                Err(e) => {
                    if timed {
                        errors += 1;
                    }
                    if error_samples.len() < 3 {
                        error_samples.push(format!("{e:#}"));
                    }
                }
            }
        }
        let lat = summarize(&samples);
        eprintln!(
            "  {} p50={:.1}ms p95={:.1}ms max={:.1}ms rows={} errors={}",
            def.id,
            lat.p50,
            lat.p95,
            lat.max,
            rows.first().map(|r| r.to_string()).unwrap_or("-".into()),
            errors
        );
        if let Some(e) = error_samples.first() {
            eprintln!("     error: {e}");
        }
        out.push(QueryResult {
            id: def.id.into(),
            intent: def.intent.into(),
            sql: (def.build)(&p, d, a.warmup),
            iterations: a.iterations,
            ok: samples.len(),
            errors,
            error_samples,
            latency_ms: lat,
            samples_ms: samples.iter().map(|x| (x * 1000.0).round() / 1000.0).collect(),
            rows_first: rows.first().copied(),
            rows_min: rows.iter().min().copied(),
            rows_max: rows.iter().max().copied(),
            rows_mean: if rows.is_empty() {
                0.0
            } else {
                rows.iter().sum::<u64>() as f64 / rows.len() as f64
            },
            result_arrow_bytes_mean: if bytes.is_empty() {
                0.0
            } else {
                bytes.iter().sum::<f64>() / bytes.len() as f64
            },
        });
    }
    Ok(QueryReport {
        kind: "query",
        target: a.target.name().into(),
        suite: a.suite,
        cold: a.cold,
        tag: a.tag,
        warmup: a.warmup,
        iterations: a.iterations,
        meta: a.meta_path,
        started_at,
        params: serde_json::json!({
            "service": p.service, "host": p.host, "t_end_ns": p.t_end_ns,
            "trace_id_sample": p.trace_ids.len(),
        }),
        queries: out,
    })
}

#[derive(Serialize, Clone, Debug, PartialEq)]
pub struct Observed {
    pub rows: u64,
    pub ts_min_ns: Option<i64>,
    pub ts_max_ns: Option<i64>,
}

#[derive(Serialize)]
pub struct VerifyReport {
    pub kind: &'static str,
    pub target: String,
    pub meta: String,
    pub ack_semantics: &'static str,
    pub expected: Observed,
    pub observed: Option<Observed>,
    pub first_observed: Option<Observed>,
    pub ok: bool,
    pub mismatches: Vec<String>,
    pub attempts: u32,
    pub elapsed_s: f64,
    pub load_errors: std::collections::BTreeMap<String, u64>,
    pub note: Option<String>,
}

fn scalar_i64(b: &RecordBatch, col: usize) -> Result<Option<i64>> {
    let c = b.column(col);
    let c = match c.data_type() {
        DataType::Int64 => c.clone(),
        DataType::Timestamp(_, _) => cast(
            &cast(c, &DataType::Timestamp(arrow::datatypes::TimeUnit::Nanosecond, None))?,
            &DataType::Int64,
        )?,
        _ => cast(c, &DataType::Int64)?,
    };
    let a = c.as_primitive::<Int64Type>();
    Ok(if a.is_empty() || a.is_null(0) {
        None
    } else {
        Some(a.value(0))
    })
}

async fn observe(q: &mut Querier, d: Dialect) -> Result<Observed> {
    q.before_verify().await?;
    let out = q.run(verify_sql(d)).await?;
    let b = out
        .batches
        .iter()
        .find(|b| b.num_rows() > 0)
        .ok_or_else(|| anyhow::anyhow!("verify query returned no rows"))?;
    Ok(Observed {
        rows: scalar_i64(b, 0)?.unwrap_or(0) as u64,
        ts_min_ns: scalar_i64(b, 1)?,
        ts_max_ns: scalar_i64(b, 2)?,
    })
}

fn fmt_ts(ns: Option<i64>) -> String {
    match ns {
        Some(n) => format!(
            "{n} ({})",
            chrono::DateTime::from_timestamp_nanos(n).format("%Y-%m-%dT%H:%M:%S%.9fZ")
        ),
        None => "none".into(),
    }
}

pub async fn run_verify(
    target: Target,
    meta_path: &str,
    meta: &LoadMeta,
    ep: &Endpoints,
    wait: Duration,
) -> Result<VerifyReport> {
    let d = dialect(target)?;
    if meta.target != target.name() {
        eprintln!(
            "warning: meta was written for target {:?}, verifying {:?}",
            meta.target,
            target.name()
        );
    }
    let expected = Observed {
        rows: meta.rows_acked,
        ts_min_ns: meta.ts_min_ns,
        ts_max_ns: meta.ts_max_ns,
    };
    let mut q = Querier::connect(target, ep, "zstd").await?;
    let start = Instant::now();
    let mut attempts = 0;
    let mut first = None;
    let mut last: Option<Observed>;
    loop {
        attempts += 1;
        let o = observe(&mut q, d).await;
        last = o.as_ref().ok().cloned();
        if first.is_none() {
            first = last.clone();
        }
        if last.as_ref() == Some(&expected) || start.elapsed() >= wait {
            if let Err(e) = &o {
                if last.is_none() {
                    bail!("verify query failed: {e:#}");
                }
            }
            break;
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    let mut mismatches = Vec::new();
    if let Some(o) = &last {
        if o.rows != expected.rows {
            let diff = o.rows as i128 - expected.rows as i128;
            mismatches.push(format!(
                "count: observed {} vs acked {} (diff {diff:+})",
                o.rows, expected.rows
            ));
        }
        if o.ts_min_ns != expected.ts_min_ns {
            mismatches.push(format!(
                "min(ts): observed {} vs acked {}",
                fmt_ts(o.ts_min_ns),
                fmt_ts(expected.ts_min_ns)
            ));
        }
        if o.ts_max_ns != expected.ts_max_ns {
            mismatches.push(format!(
                "max(ts): observed {} vs acked {}",
                fmt_ts(o.ts_max_ns),
                fmt_ts(expected.ts_max_ns)
            ));
        }
    }
    let note = (!mismatches.is_empty() && meta.batches_failed > 0).then(|| {
        format!(
            "{} batches failed during load; a failed send whose write actually landed (e.g. client timeout after commit) shows up as extra rows / a wider ts range (attempted range {}..{})",
            meta.batches_failed,
            fmt_ts(meta.ts_min_attempted_ns),
            fmt_ts(meta.ts_max_attempted_ns)
        )
    });
    Ok(VerifyReport {
        kind: "verify",
        target: target.name().into(),
        meta: meta_path.into(),
        ack_semantics: match target {
            Target::Quiver => "Quiver DoPut acks after the group-commit flush is durably committed to its storage (local disk in standalone mode)",
            Target::Clickhouse => {
                if std::env::var("CH_ASYNC_INSERT").is_ok_and(|v| v == "1") {
                    "ClickHouse INSERT with async_insert=1, wait_for_async_insert=1 acks after the server's buffered part is written to the table's disk"
                } else {
                    "ClickHouse synchronous INSERT (async_insert=0) acks after the part is written to the table's disk"
                }
            }
            Target::Elasticsearch => {
                "Elasticsearch _bulk (translog durability=request) acks after every item's translog entry is fsynced to local disk; verify refreshes the index before counting"
            }
            Target::Null => "n/a",
        },
        ok: mismatches.is_empty() && last.is_some(),
        expected,
        observed: last,
        first_observed: first,
        mismatches,
        attempts,
        elapsed_s: start.elapsed().as_secs_f64(),
        load_errors: meta.errors.clone(),
        note,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentiles_nearest_rank() {
        let v: Vec<f64> = (1..=100).map(|x| x as f64).collect();
        let l = summarize(&v);
        assert_eq!(l.p50, 50.0);
        assert_eq!(l.p95, 95.0);
        assert_eq!(l.p99, 99.0);
        assert_eq!(l.min, 1.0);
        assert_eq!(l.max, 100.0);
        let l = summarize(&[3.0]);
        assert_eq!((l.p50, l.p99), (3.0, 3.0));
    }
}
