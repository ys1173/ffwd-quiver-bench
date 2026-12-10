//! Load meta JSON: written by `load`, consumed by `query` and `verify`.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, Clone, Debug, Default)]
pub struct LatencySummary {
    pub count: u64,
    pub mean_ms: f64,
    pub min_ms: f64,
    pub p50_ms: f64,
    pub p90_ms: f64,
    pub p95_ms: f64,
    pub p99_ms: f64,
    pub p999_ms: f64,
    pub max_ms: f64,
}

impl LatencySummary {
    /// From an HDR histogram recorded in microseconds.
    pub fn from_hist_us(h: &hdrhistogram::Histogram<u64>) -> Self {
        if h.is_empty() {
            return Self::default();
        }
        let ms = |v: u64| v as f64 / 1000.0;
        Self {
            count: h.len(),
            mean_ms: h.mean() / 1000.0,
            min_ms: ms(h.min()),
            p50_ms: ms(h.value_at_quantile(0.50)),
            p90_ms: ms(h.value_at_quantile(0.90)),
            p95_ms: ms(h.value_at_quantile(0.95)),
            p99_ms: ms(h.value_at_quantile(0.99)),
            p999_ms: ms(h.value_at_quantile(0.999)),
            max_ms: ms(h.max()),
        }
    }
}

#[derive(Serialize, Deserialize, Clone, Debug, Default)]
pub struct TimelinePoint {
    /// Seconds since load start (bucket `[t, t+1)` by ack time).
    pub t: u64,
    pub rows_acked: u64,
    pub batches_acked: u64,
    pub errors: u64,
}

#[derive(Serialize, Deserialize, Clone, Debug, Default)]
pub struct RateSummary {
    /// rows_acked / wall time of the send phase.
    pub overall: f64,
    /// Per-second buckets, excluding the first and last (partial) seconds.
    pub mean: f64,
    pub min: f64,
    pub p50: f64,
    pub max: f64,
}

#[derive(Serialize, Deserialize, Clone, Debug, Default)]
pub struct LoaderCpu {
    pub user_s: f64,
    pub sys_s: f64,
    /// (user+sys) / wall: average cores the loader process used.
    pub cores_avg: f64,
    /// rows sent per loader CPU-second.
    pub rows_per_cpu_s: f64,
}

#[derive(Serialize, Deserialize, Clone, Debug, Default)]
pub struct LoadConfig {
    pub rate: u64,
    pub duration_s: Option<f64>,
    pub rows_limit: Option<u64>,
    pub concurrency: usize,
    pub batch_rows: usize,
    pub threads: usize,
    pub ipc_compression: String,
    pub null_encode: Option<String>,
}

#[derive(Serialize, Deserialize, Clone, Debug, Default)]
pub struct QueryParams {
    pub service: String,
    pub host: String,
}

#[derive(Serialize, Deserialize, Clone, Debug, Default)]
pub struct LoadMeta {
    pub kind: String,
    pub target: String,
    pub pool: String,
    pub pool_rows: u64,
    pub started_at: String,
    pub ended_at: String,
    pub wall_s: f64,
    pub config: LoadConfig,

    pub rows_sent: u64,
    pub rows_acked: u64,
    pub rows_failed: u64,
    pub batches_acked: u64,
    pub batches_failed: u64,
    /// Wire bytes of acked sends / of all attempted sends.
    pub bytes_acked: u64,
    pub bytes_attempted: u64,
    pub passes: u64,

    /// Event-time range of acked rows (ns since epoch, inclusive) — what `verify` checks.
    pub ts_min_ns: Option<i64>,
    pub ts_max_ns: Option<i64>,
    /// Range over every attempted send, including failures (a failed-but-written batch would
    /// show up here, not in the acked range).
    pub ts_min_attempted_ns: Option<i64>,
    pub ts_max_attempted_ns: Option<i64>,

    pub errors: BTreeMap<String, u64>,
    pub error_samples: Vec<String>,
    pub ack_latency: LatencySummary,
    pub acked_rows_per_s: RateSummary,
    pub loader_cpu: LoaderCpu,
    pub timeline: Vec<TimelinePoint>,

    pub query_params: QueryParams,
    /// Reservoir sample of trace_ids from acked rows (for Q3).
    pub trace_id_sample: Vec<String>,
}

pub fn read_meta(path: &str) -> anyhow::Result<LoadMeta> {
    use anyhow::Context;
    let s = std::fs::read_to_string(path).with_context(|| format!("read meta {path}"))?;
    serde_json::from_str(&s).with_context(|| format!("parse meta {path}"))
}

pub fn write_json(path: &str, v: &impl Serialize) -> anyhow::Result<()> {
    use anyhow::Context;
    if let Some(dir) = std::path::Path::new(path).parent() {
        if !dir.as_os_str().is_empty() {
            std::fs::create_dir_all(dir)?;
        }
    }
    std::fs::write(path, serde_json::to_vec_pretty(v)?).with_context(|| format!("write {path}"))
}
