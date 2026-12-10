//! Elasticsearch over HTTP: `_bulk` NDJSON ingest (one bulk request per Arrow batch),
//! ES|QL queries (`POST /_query?format=arrow`, so results come back as Arrow IPC like the
//! other engines), index setup with logsdb settings.
//!
//! Durability: the index keeps `index.translog.durability: request` (the default), so a
//! `_bulk` response means every item's translog entry is fsynced on the (local) disk; that is
//! the durable-ack point, as the object-store commit is for Quiver and ClickHouse.

use std::collections::BTreeMap;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use arrow::array::{Array, AsArray, RecordBatch};
use arrow::datatypes::{
    DataType, Float32Type, Float64Type, Int16Type, Int32Type, Int64Type, TimeUnit, TimestampNanosecondType, UInt16Type,
    UInt32Type, UInt64Type,
};
use arrow::ipc::reader::StreamReader;
use bytes::Bytes;

use super::clickhouse::BufPool;
use super::{Endpoints, QueryOut, SendErr, SendOk};
use crate::schema::{TABLE, elasticsearch_index_body, es_field_name};

/// Shared keep-alive connection pool (reqwest pools per host).
pub fn http_client(ep: &Endpoints, pool_size: usize) -> Result<reqwest::Client> {
    super::clickhouse::http_client(ep, pool_size)
}

fn base(ep: &Endpoints) -> &str {
    ep.es_url.trim_end_matches('/')
}

// ───────────────────────────────────────────────────────────────── NDJSON encoding

/// Per-byte JSON escape class: 0 = copy, 1 = short escape (`\"`, `\\`, `\n`, ...), 2 = `\u00XX`.
const ESC: [u8; 256] = {
    let mut t = [0u8; 256];
    let mut i = 0;
    while i < 0x20 {
        t[i] = 2;
        i += 1;
    }
    t[b'"' as usize] = 1;
    t[b'\\' as usize] = 1;
    t[b'\n' as usize] = 1;
    t[b'\r' as usize] = 1;
    t[b'\t' as usize] = 1;
    t[0x08] = 1;
    t[0x0c] = 1;
    t
};

/// Append `s` as a JSON string literal (quotes included). Copies runs of plain bytes at once.
pub fn write_json_str(buf: &mut Vec<u8>, s: &str) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let b = s.as_bytes();
    buf.push(b'"');
    let mut start = 0;
    for (i, &c) in b.iter().enumerate() {
        let class = ESC[c as usize];
        if class == 0 {
            continue;
        }
        buf.extend_from_slice(&b[start..i]);
        if class == 1 {
            buf.extend_from_slice(match c {
                b'"' => b"\\\"",
                b'\\' => b"\\\\",
                b'\n' => b"\\n",
                b'\r' => b"\\r",
                b'\t' => b"\\t",
                0x08 => b"\\b",
                _ => b"\\f",
            });
        } else {
            buf.extend_from_slice(&[b'\\', b'u', b'0', b'0', HEX[(c >> 4) as usize], HEX[(c & 0xf) as usize]]);
        }
        start = i + 1;
    }
    buf.extend_from_slice(&b[start..]);
    buf.push(b'"');
}

/// Days since 1970-01-01 -> (year, month, day), proleptic Gregorian (H. Hinnant's algorithm).
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (yoe + era * 400 + i64::from(m <= 2), m, d)
}

fn put_digits(out: &mut [u8], mut v: u64) {
    for o in out.iter_mut().rev() {
        *o = b'0' + (v % 10) as u8;
        v /= 10;
    }
}

/// RFC 3339 UTC timestamp with 9 fractional digits, as a JSON string
/// (`"2026-11-03T08:00:00.123456789Z"`, parsed by date_nanos' default
/// `strict_date_optional_time_nanos`). The `YYYY-MM-DDTHH:MM:SS` part is cached per second:
/// consecutive rows of a batch are nanoseconds apart.
pub struct TsFormatter {
    sec: i64,
    prefix: [u8; 19],
}

impl Default for TsFormatter {
    fn default() -> Self {
        Self {
            sec: i64::MIN,
            prefix: [0; 19],
        }
    }
}

impl TsFormatter {
    pub fn write(&mut self, buf: &mut Vec<u8>, ns: i64) {
        let sec = ns.div_euclid(1_000_000_000);
        let nanos = ns.rem_euclid(1_000_000_000) as u64;
        if sec != self.sec {
            let (y, mo, d) = civil_from_days(sec.div_euclid(86_400));
            let sod = sec.rem_euclid(86_400) as u64;
            let p = &mut self.prefix;
            put_digits(&mut p[0..4], y.clamp(0, 9999) as u64);
            p[4] = b'-';
            put_digits(&mut p[5..7], mo as u64);
            p[7] = b'-';
            put_digits(&mut p[8..10], d as u64);
            p[10] = b'T';
            put_digits(&mut p[11..13], sod / 3600);
            p[13] = b':';
            put_digits(&mut p[14..16], sod / 60 % 60);
            p[16] = b':';
            put_digits(&mut p[17..19], sod % 60);
            self.sec = sec;
        }
        let mut frac = [0u8; 9];
        put_digits(&mut frac, nanos);
        buf.push(b'"');
        buf.extend_from_slice(&self.prefix);
        buf.push(b'.');
        buf.extend_from_slice(&frac);
        buf.extend_from_slice(b"Z\"");
    }
}

enum Col<'a> {
    Ts(&'a arrow::array::PrimitiveArray<TimestampNanosecondType>),
    Str(&'a arrow::array::StringArray),
    I16(&'a arrow::array::PrimitiveArray<Int16Type>),
    I32(&'a arrow::array::PrimitiveArray<Int32Type>),
    I64(&'a arrow::array::PrimitiveArray<Int64Type>),
    U16(&'a arrow::array::PrimitiveArray<UInt16Type>),
    U32(&'a arrow::array::PrimitiveArray<UInt32Type>),
    U64(&'a arrow::array::PrimitiveArray<UInt64Type>),
    F32(&'a arrow::array::PrimitiveArray<Float32Type>),
    F64(&'a arrow::array::PrimitiveArray<Float64Type>),
}

const ACTION: &[u8] = b"{\"create\":{}}\n";

fn write_f64(buf: &mut Vec<u8>, f: &mut ryu::Buffer, v: f64) {
    if v.is_finite() {
        buf.extend_from_slice(f.format_finite(v).as_bytes());
    } else {
        buf.extend_from_slice(b"null");
    }
}

/// Encode a batch as a `_bulk` NDJSON body: one `{"create":{}}` action line plus one source
/// line per row (auto-generated ids, append-only like a logs data stream). Column `ts` is
/// written as `@timestamp`; null values are omitted.
pub fn encode_bulk(batch: &RecordBatch, buf: &mut Vec<u8>) -> Result<(), String> {
    buf.clear();
    let schema = batch.schema();
    let mut keys: Vec<Vec<u8>> = Vec::with_capacity(schema.fields().len());
    let mut cols = Vec::with_capacity(schema.fields().len());
    for (f, a) in schema.fields().iter().zip(batch.columns()) {
        let mut k = Vec::with_capacity(f.name().len() + 4);
        write_json_str(&mut k, es_field_name(f.name()));
        k.push(b':');
        keys.push(k);
        cols.push(match a.data_type() {
            DataType::Timestamp(TimeUnit::Nanosecond, _) => Col::Ts(a.as_primitive()),
            DataType::Utf8 => Col::Str(a.as_string::<i32>()),
            DataType::Int16 => Col::I16(a.as_primitive()),
            DataType::Int32 => Col::I32(a.as_primitive()),
            DataType::Int64 => Col::I64(a.as_primitive()),
            DataType::UInt16 => Col::U16(a.as_primitive()),
            DataType::UInt32 => Col::U32(a.as_primitive()),
            DataType::UInt64 => Col::U64(a.as_primitive()),
            DataType::Float32 => Col::F32(a.as_primitive()),
            DataType::Float64 => Col::F64(a.as_primitive()),
            t => {
                return Err(format!(
                    "column {}: type {t} not supported by the bulk encoder",
                    f.name()
                ));
            }
        });
    }
    // ~1.25x the raw value bytes: keys, quotes and action lines.
    let n = batch.num_rows();
    let want =
        n * (ACTION.len() + 2) + batch.get_array_memory_size() + n * keys.iter().map(|k| k.len() + 3).sum::<usize>();
    buf.reserve(want.saturating_sub(buf.capacity()));
    let mut ts = TsFormatter::default();
    let mut ib = itoa::Buffer::new();
    let mut fb = ryu::Buffer::new();
    for row in 0..n {
        buf.extend_from_slice(ACTION);
        buf.push(b'{');
        let mut first = true;
        for (c, k) in cols.iter().zip(&keys) {
            let null = match c {
                Col::Ts(a) => a.is_null(row),
                Col::Str(a) => a.is_null(row),
                Col::I16(a) => a.is_null(row),
                Col::I32(a) => a.is_null(row),
                Col::I64(a) => a.is_null(row),
                Col::U16(a) => a.is_null(row),
                Col::U32(a) => a.is_null(row),
                Col::U64(a) => a.is_null(row),
                Col::F32(a) => a.is_null(row),
                Col::F64(a) => a.is_null(row),
            };
            if null {
                continue;
            }
            if !first {
                buf.push(b',');
            }
            first = false;
            buf.extend_from_slice(k);
            match c {
                Col::Ts(a) => ts.write(buf, a.value(row)),
                Col::Str(a) => write_json_str(buf, a.value(row)),
                Col::I16(a) => buf.extend_from_slice(ib.format(a.value(row)).as_bytes()),
                Col::I32(a) => buf.extend_from_slice(ib.format(a.value(row)).as_bytes()),
                Col::I64(a) => buf.extend_from_slice(ib.format(a.value(row)).as_bytes()),
                Col::U16(a) => buf.extend_from_slice(ib.format(a.value(row)).as_bytes()),
                Col::U32(a) => buf.extend_from_slice(ib.format(a.value(row)).as_bytes()),
                Col::U64(a) => buf.extend_from_slice(ib.format(a.value(row)).as_bytes()),
                Col::F32(a) => write_f64(buf, &mut fb, a.value(row) as f64),
                Col::F64(a) => write_f64(buf, &mut fb, a.value(row)),
            }
        }
        buf.extend_from_slice(b"}\n");
    }
    Ok(())
}

// ───────────────────────────────────────────────────────────────── bulk response

/// `_bulk` answers HTTP 200 even when items fail. With
/// `filter_path=errors,items.*.error` the body is `{"errors":false}` on success, otherwise
/// it lists only the failed items. Any failed item fails the whole batch (it was not fully
/// acked); the kind is the most frequent item error type, e.g.
/// `bulk:es_rejected_execution_exception` (HTTP 429 per item: write thread pool / indexing
/// pressure full) or `bulk:circuit_breaking_exception`, so rejected writes are counted like
/// ClickHouse's `http:500:ch252` (too many parts).
pub fn check_bulk_response(body: &[u8], items_sent: usize) -> Result<(), SendErr> {
    let v: serde_json::Value = serde_json::from_slice(body).map_err(|e| {
        SendErr::new(
            "bulk:unparsable_response",
            format!("{e}: {}", String::from_utf8_lossy(&body[..body.len().min(300)])),
        )
    })?;
    match v.get("errors").and_then(|e| e.as_bool()) {
        Some(false) => return Ok(()),
        Some(true) => {}
        None => {
            return Err(SendErr::new(
                "bulk:unparsable_response",
                format!(
                    "no `errors` field: {}",
                    String::from_utf8_lossy(&body[..body.len().min(300)])
                ),
            ));
        }
    }
    let mut by_type: BTreeMap<String, usize> = BTreeMap::new();
    let mut first_reason = String::new();
    let mut failed = 0usize;
    for item in v.get("items").and_then(|i| i.as_array()).into_iter().flatten() {
        // {"create": {"error": {...}}} (or index/update/delete)
        let Some(err) = item
            .as_object()
            .and_then(|o| o.values().next())
            .and_then(|op| op.get("error"))
        else {
            continue;
        };
        failed += 1;
        let ty = err
            .get("type")
            .and_then(|t| t.as_str())
            .unwrap_or("unknown")
            .to_string();
        if first_reason.is_empty() {
            first_reason = format!("{ty}: {}", err.get("reason").and_then(|r| r.as_str()).unwrap_or(""));
        }
        *by_type.entry(ty).or_default() += 1;
    }
    let top = by_type
        .iter()
        .max_by_key(|(_, n)| **n)
        .map(|(t, _)| t.clone())
        .unwrap_or_else(|| "unknown".into());
    Err(SendErr::new(
        format!("bulk:{top}"),
        format!("{failed}/{items_sent} items failed {by_type:?}; first: {first_reason}"),
    ))
}

/// Error kind for a non-2xx response: `http:<status>[:<error.type>]`.
pub fn http_error(status: u16, body: &[u8]) -> SendErr {
    let ty = serde_json::from_slice::<serde_json::Value>(body)
        .ok()
        .and_then(|v| {
            v.pointer("/error/type")
                .and_then(|t| t.as_str())
                .map(|s| format!(":{s}"))
        })
        .unwrap_or_default();
    SendErr::new(
        format!("http:{status}{ty}"),
        String::from_utf8_lossy(&body[..body.len().min(1000)]).trim(),
    )
}

// ───────────────────────────────────────────────────────────────── ingest

pub struct EsSink {
    http: reqwest::Client,
    bufs: BufPool,
    bulk_url: String,
}

impl EsSink {
    pub fn new(http: reqwest::Client, ep: &Endpoints) -> Self {
        Self {
            http,
            bufs: BufPool::default(),
            // Only failed items come back, so a successful 5,000-item bulk answers
            // `{"errors":false}` instead of ~0.5 MB of per-item results.
            // items.*.status keeps one small entry per item, so rejected items can be found
            // by position and resent (as Elastic's own clients do).
            bulk_url: format!("{}/{TABLE}/_bulk?filter_path=errors,items.*.status,items.*.error", base(ep)),
        }
    }

    /// One `_bulk` request per batch; ok once every item is stored. Back-pressure is retried
    /// the way Elastic's clients (Beats, Logstash, the bulk helpers) do it: a whole-request 429
    /// resends the batch, per-item 429s (`es_rejected_execution_exception`) resend only those
    /// items, with exponential backoff (0.5 s doubling to 8 s), for up to 120 s in all. The ack
    /// time therefore includes the retries. Any other error fails the batch.
    pub async fn send(&mut self, batch: RecordBatch) -> Result<SendOk, SendErr> {
        let n = batch.num_rows();
        let mut buf = self.bufs.take();
        encode_bulk(&batch, &mut buf).map_err(|e| SendErr::new("encode", e))?;
        drop(batch);
        let len = buf.len() as u64;
        let started = std::time::Instant::now();
        let mut backoff = Duration::from_millis(500);
        let mut pending: Vec<u8> = buf;
        let mut items = n;
        loop {
            match self.send_once(pending.clone(), items).await {
                Ok(()) => return Ok(SendOk { bytes: len }),
                Err(Retry::Some(idx, e)) | Err(Retry::All(idx, e)) if started.elapsed() < Duration::from_secs(120) => {
                    let _ = e;
                    if !idx.is_empty() {
                        pending = select_pairs(&pending, &idx);
                        items = idx.len();
                    }
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(8));
                }
                Err(Retry::Some(_, e)) | Err(Retry::All(_, e)) | Err(Retry::Fatal(e)) => return Err(e),
            }
        }
    }

    async fn send_once(&mut self, buf: Vec<u8>, n: usize) -> Result<(), Retry> {
        let body = Bytes::from(buf);
        let resp = match self
            .http
            .post(&self.bulk_url)
            .header(reqwest::header::CONTENT_TYPE, "application/x-ndjson")
            .body(body)
            .send()
            .await
        {
            Ok(r) => r,
            Err(e) => {
                let kind = if e.is_timeout() {
                    "timeout"
                } else if e.is_connect() {
                    "connect"
                } else {
                    "http:transport"
                };
                return Err(Retry::Fatal(SendErr::new(kind, e)));
            }
        };
        let status = resp.status();
        let body = resp
            .bytes()
            .await
            .map_err(|e| Retry::Fatal(SendErr::new(if e.is_timeout() { "timeout" } else { "http:transport" }, e)))?;
        if status.as_u16() == 429 {
            return Err(Retry::All(Vec::new(), http_error(429, &body)));
        }
        if !status.is_success() {
            return Err(Retry::Fatal(http_error(status.as_u16(), &body)));
        }
        match check_bulk_response(&body, n) {
            Ok(()) => Ok(()),
            Err(e) => {
                let idx = rejected_items(&body);
                if !idx.is_empty() && idx.len() == failed_items(&body) {
                    Err(Retry::Some(idx, e))
                } else {
                    Err(Retry::Fatal(e))
                }
            }
        }
    }
}

enum Retry {
    /// Whole request refused with 429: resend all (empty index list).
    All(Vec<usize>, SendErr),
    /// Only these items were rejected with 429: resend them.
    Some(Vec<usize>, SendErr),
    Fatal(SendErr),
}

fn item_statuses(body: &[u8]) -> Vec<u64> {
    serde_json::from_slice::<serde_json::Value>(body)
        .ok()
        .and_then(|v| v.get("items").and_then(|i| i.as_array()).cloned())
        .unwrap_or_default()
        .iter()
        .map(|it| {
            it.as_object()
                .and_then(|o| o.values().next())
                .and_then(|op| op.get("status"))
                .and_then(|s| s.as_u64())
                .unwrap_or(0)
        })
        .collect()
}

/// Positions of items rejected with 429 (back-pressure).
fn rejected_items(body: &[u8]) -> Vec<usize> {
    item_statuses(body).iter().enumerate().filter(|(_, s)| **s == 429).map(|(i, _)| i).collect()
}

/// Number of items that failed for any reason.
fn failed_items(body: &[u8]) -> usize {
    item_statuses(body).iter().filter(|s| **s >= 300).count()
}

/// The action+source line pairs at these positions of a `_bulk` body.
fn select_pairs(body: &[u8], idx: &[usize]) -> Vec<u8> {
    let lines: Vec<&[u8]> = body.split(|b| *b == b'\n').collect();
    let mut out = Vec::new();
    for &i in idx {
        for l in &lines[2 * i..2 * i + 2] {
            out.extend_from_slice(l);
            out.push(b'\n');
        }
    }
    out
}

// ───────────────────────────────────────────────────────────────── query

pub struct EsQuery {
    http: reqwest::Client,
    query_url: String,
    refresh_url: String,
}

impl EsQuery {
    pub fn new(ep: &Endpoints) -> Result<Self> {
        Ok(Self {
            http: http_client(ep, 2)?,
            // Arrow IPC result (same client-side decode as ClickHouse ArrowStream); a query
            // that cannot see every shard fails instead of returning a partial result.
            query_url: format!("{}/_query?format=arrow&allow_partial_results=false", base(ep)),
            refresh_url: format!("{}/{TABLE}/_refresh", base(ep)),
        })
    }

    /// Run one ES|QL query, read the whole Arrow IPC body and decode every batch.
    pub async fn run(&mut self, esql: &str) -> Result<QueryOut> {
        let resp = self
            .http
            .post(&self.query_url)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(serde_json::to_vec(&serde_json::json!({ "query": esql }))?)
            .send()
            .await
            .context("POST /_query")?;
        let status = resp.status();
        let body = resp.bytes().await?;
        if !status.is_success() {
            bail!(
                "elasticsearch ES|QL HTTP {status}: {}",
                String::from_utf8_lossy(&body[..body.len().min(2000)]).trim()
            );
        }
        let reader = StreamReader::try_new(std::io::Cursor::new(body), None).context("decode ES|QL Arrow")?;
        let mut batches = Vec::new();
        let mut rows = 0u64;
        let mut bytes = 0u64;
        for b in reader {
            let b = b?;
            rows += b.num_rows() as u64;
            bytes += b.get_array_memory_size() as u64;
            batches.push(b);
        }
        Ok(QueryOut { rows, batches, bytes })
    }

    /// `POST /logs/_refresh`: make everything acked visible to search (verify only; queries
    /// rely on the index's own 30 s refresh, like a production logs index).
    pub async fn refresh(&mut self) -> Result<()> {
        let r = self
            .http
            .post(&self.refresh_url)
            .send()
            .await
            .context("POST _refresh")?;
        let status = r.status();
        let body = r.text().await.unwrap_or_default();
        if !status.is_success() {
            bail!("elasticsearch refresh HTTP {status}: {body}");
        }
        Ok(())
    }
}

// ───────────────────────────────────────────────────────────────── setup

async fn get_json(http: &reqwest::Client, url: &str) -> Result<serde_json::Value> {
    let r = http.get(url).send().await.with_context(|| format!("GET {url}"))?;
    let status = r.status();
    let body = r.bytes().await?;
    if !status.is_success() {
        bail!("GET {url}: HTTP {status}: {}", String::from_utf8_lossy(&body).trim());
    }
    Ok(serde_json::from_slice(&body)?)
}

/// Index settings reported in the setup output (explicit value, else the default).
const REPORTED_SETTINGS: &[&str] = &[
    "index.mode",
    "index.mapping.source.mode",
    "index.sort.field",
    "index.sort.order",
    "index.codec",
    "index.number_of_shards",
    "index.number_of_replicas",
    "index.refresh_interval",
    "index.translog.durability",
    "index.translog.sync_interval",
    "index.translog.flush_threshold_size",
    "index.merge.scheduler.max_thread_count",
    "index.logsdb.sort_on_host_name",
    "index.logsdb.route_on_sort_fields",
];

/// Create the `logs` index (idempotent; `--drop` deletes it first). Uses whatever licence the
/// cluster runs (the compose file pins the free Basic licence) and never starts a trial;
/// records the licence and the `_source` mode actually in effect.
pub async fn setup(ep: &Endpoints, drop: bool) -> Result<serde_json::Value> {
    let http = http_client(ep, 1)?;
    let b = base(ep);
    if drop {
        let r = http.delete(format!("{b}/{TABLE}")).send().await?;
        if !(r.status().is_success() || r.status().as_u16() == 404) {
            bail!(
                "DELETE /{TABLE}: HTTP {}: {}",
                r.status(),
                r.text().await.unwrap_or_default()
            );
        }
    }
    let root = get_json(&http, &format!("{b}/")).await?;
    // A fresh node answers 404 here until it has generated its self-signed Basic licence.
    let mut lic = None;
    for _ in 0..60 {
        let r = http.get(format!("{b}/_license")).send().await?;
        let status = r.status();
        let body = r.bytes().await?;
        if status.is_success() {
            lic = Some(serde_json::from_slice::<serde_json::Value>(&body)?);
            break;
        }
        if status.as_u16() != 404 {
            bail!("GET /_license: HTTP {status}: {}", String::from_utf8_lossy(&body).trim());
        }
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    }
    let lic = lic.ok_or_else(|| anyhow::anyhow!("GET /_license: still 404 after 60 s"))?;
    let license_type = lic
        .pointer("/license/type")
        .and_then(|v| v.as_str())
        .unwrap_or("unknown")
        .to_string();
    let license_status = lic
        .pointer("/license/status")
        .and_then(|v| v.as_str())
        .unwrap_or("unknown")
        .to_string();
    if license_type != "basic" {
        eprintln!(
            "warning: Elasticsearch licence is {license_type:?}, not \"basic\" (the benchmark must run on Basic)"
        );
    }
    let exists = http.head(format!("{b}/{TABLE}")).send().await?.status().is_success();
    let body = elasticsearch_index_body();
    let mut created = false;
    if !exists {
        let r = http
            .put(format!("{b}/{TABLE}"))
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(serde_json::to_vec(&body)?)
            .send()
            .await?;
        let status = r.status();
        let txt = r.text().await.unwrap_or_default();
        if status.is_success() {
            created = true;
        } else if !txt.contains("resource_already_exists_exception") {
            bail!("create index {TABLE}: HTTP {status}: {txt}");
        }
    }
    let st = get_json(
        &http,
        &format!("{b}/{TABLE}/_settings?include_defaults=true&flat_settings=true"),
    )
    .await?;
    let idx = st.get(TABLE).cloned().unwrap_or_default();
    let mut effective = serde_json::Map::new();
    for k in REPORTED_SETTINGS {
        let v = idx
            .pointer(&format!("/settings/{}", k.replace('/', "~1")))
            .or_else(|| idx.get("defaults").and_then(|d| d.get(*k)))
            .cloned()
            .unwrap_or(serde_json::Value::Null);
        effective.insert(k.to_string(), v);
    }
    let source_mode = effective
        .get("index.mapping.source.mode")
        .and_then(|v| v.as_str())
        .map(|s| s.to_lowercase())
        // logsdb without an explicit/fallback mode means its default: synthetic
        .unwrap_or_else(|| "synthetic (logsdb default)".into());
    let index_mode = effective
        .get("index.mode")
        .and_then(|v| v.as_str())
        .unwrap_or("standard")
        .to_string();
    let mapping = get_json(&http, &format!("{b}/{TABLE}/_mapping")).await?;
    Ok(serde_json::json!({
        "created": created,
        "index": TABLE,
        "elasticsearch_version": root.pointer("/version/number"),
        "lucene_version": root.pointer("/version/lucene_version"),
        "build_flavor": root.pointer("/version/build_flavor"),
        "license_type": license_type,
        "license_status": license_status,
        "index_mode": index_mode,
        "source_mode": source_mode,
        "effective_settings": effective,
        "mapping": mapping.get(TABLE).and_then(|m| m.get("mappings")),
        "requested": body,
    }))
}

/// `GET /_cluster/health` answers (any status colour).
pub async fn healthy(ep: &Endpoints) -> bool {
    match reqwest::Client::new()
        .get(format!("{}/_cluster/health", base(ep)))
        .timeout(Duration::from_secs(3))
        .send()
        .await
    {
        Ok(r) => r.status().is_success(),
        Err(_) => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::logs_schema;
    use arrow::array::{Float64Array, StringArray, TimestampNanosecondArray, UInt16Array};
    use std::sync::Arc;

    fn batch(ts: Vec<i64>, msg: Vec<&str>) -> RecordBatch {
        let n = ts.len();
        let s = |v: &str| Arc::new(StringArray::from(vec![v; n])) as arrow::array::ArrayRef;
        RecordBatch::try_new(
            logs_schema(),
            vec![
                Arc::new(TimestampNanosecondArray::from(ts)),
                s("svc-a"),
                s("host-001"),
                s("ERROR"),
                Arc::new(UInt16Array::from(vec![503u16; n])),
                Arc::new(Float64Array::from(vec![12.5; n])),
                s("/api/v1/x"),
                s("0000000aabbccddeeff00112233445566"),
                s("0000000a11223344"),
                Arc::new(StringArray::from(msg)),
                s(r#"{"k":"v","n":1}"#),
            ],
        )
        .unwrap()
    }

    #[test]
    fn ndjson_lines_parse_and_round_trip() {
        let ts = vec![1_793_692_800_123_456_789, 1_793_692_801_000_000_001];
        let b = batch(
            ts,
            vec!["quote \" back\\slash\nnl\ttab \u{1} é", "route=\"GET /a\" status=503"],
        );
        let mut buf = Vec::new();
        encode_bulk(&b, &mut buf).unwrap();
        let text = std::str::from_utf8(&buf).unwrap();
        assert!(text.ends_with('\n'));
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 4);
        assert_eq!(lines[0], r#"{"create":{}}"#);
        assert_eq!(lines[2], r#"{"create":{}}"#);
        let d: serde_json::Value = serde_json::from_str(lines[1]).unwrap();
        assert_eq!(d["@timestamp"], "2026-11-03T08:00:00.123456789Z");
        assert!(d.get("ts").is_none());
        assert_eq!(d["service"], "svc-a");
        assert_eq!(d["status"], 503);
        assert_eq!(d["duration_ms"], 12.5);
        assert_eq!(d["message"], "quote \" back\\slash\nnl\ttab \u{1} é");
        assert_eq!(d["attrs"], r#"{"k":"v","n":1}"#);
        assert_eq!(d.as_object().unwrap().len(), 11);
        let d2: serde_json::Value = serde_json::from_str(lines[3]).unwrap();
        assert_eq!(d2["@timestamp"], "2026-11-03T08:00:01.000000001Z");
        assert_eq!(d2["message"], "route=\"GET /a\" status=503");
    }

    #[test]
    fn timestamps_match_chrono() {
        let mut f = TsFormatter::default();
        for ns in [
            0i64,
            1,
            999_999_999,
            951_782_400_000_000_000,   // 2000-02-29
            1_709_164_799_999_999_999, // 2024-02-28T23:59:59.999999999
            1_709_164_800_000_000_000,
            1_793_692_800_123_456_789,
            4_102_444_800_000_000_000, // 2100-01-01
            -1,
        ] {
            let mut buf = Vec::new();
            f.write(&mut buf, ns);
            let want = format!(
                "\"{}\"",
                chrono::DateTime::from_timestamp_nanos(ns).format("%Y-%m-%dT%H:%M:%S%.9fZ")
            );
            assert_eq!(String::from_utf8(buf).unwrap(), want, "ns={ns}");
        }
    }

    #[test]
    fn json_escapes_control_chars() {
        let mut b = Vec::new();
        write_json_str(&mut b, "a\u{0}b\u{1f}c\u{8}\u{c}");
        assert_eq!(std::str::from_utf8(&b).unwrap(), r#""a\u0000b\u001fc\b\f""#);
        let v: String = serde_json::from_slice(&b).unwrap();
        assert_eq!(v, "a\u{0}b\u{1f}c\u{8}\u{c}");
    }

    #[test]
    fn bulk_ok() {
        assert!(check_bulk_response(br#"{"errors":false}"#, 5000).is_ok());
    }

    #[test]
    fn bulk_item_rejections_fail_the_batch() {
        let body = br#"{"errors":true,"items":[
            {"create":{"error":{"type":"es_rejected_execution_exception","reason":"rejected execution of coordinating operation"}}},
            {"create":{"error":{"type":"es_rejected_execution_exception","reason":"rejected"}}},
            {"create":{"error":{"type":"circuit_breaking_exception","reason":"[parent] Data too large"}}}]}"#;
        let e = check_bulk_response(body, 5000).unwrap_err();
        assert_eq!(e.kind, "bulk:es_rejected_execution_exception");
        assert!(e.msg.starts_with("3/5000 items failed"), "{}", e.msg);
        assert!(e.msg.contains("rejected execution of coordinating operation"));
    }

    #[test]
    fn bulk_mapping_error_kind() {
        let body = br#"{"errors":true,"items":[{"create":{"error":{"type":"strict_dynamic_mapping_exception","reason":"no [ts]"}}}]}"#;
        assert_eq!(
            check_bulk_response(body, 1).unwrap_err().kind,
            "bulk:strict_dynamic_mapping_exception"
        );
    }

    #[test]
    fn bulk_garbage_and_http_errors() {
        assert_eq!(
            check_bulk_response(b"<html>", 1).unwrap_err().kind,
            "bulk:unparsable_response"
        );
        assert_eq!(
            check_bulk_response(b"{}", 1).unwrap_err().kind,
            "bulk:unparsable_response"
        );
        let e = http_error(
            429,
            br#"{"error":{"root_cause":[],"type":"es_rejected_execution_exception","reason":"x"},"status":429}"#,
        );
        assert_eq!(e.kind, "http:429:es_rejected_execution_exception");
        assert_eq!(http_error(502, b"bad gateway").kind, "http:502");
    }
}

#[cfg(test)]
mod retry_tests {
    use super::*;
    #[test]
    fn picks_rejected_pairs() {
        let body = b"{\"create\":{}}\n{\"a\":0}\n{\"create\":{}}\n{\"a\":1}\n{\"create\":{}}\n{\"a\":2}\n";
        let resp = br#"{"errors":true,"items":[{"create":{"status":201}},{"create":{"status":429,"error":{"type":"es_rejected_execution_exception"}}},{"create":{"status":201}}]}"#;
        assert_eq!(rejected_items(resp), vec![1]);
        assert_eq!(failed_items(resp), 1);
        assert_eq!(select_pairs(body, &[1]), b"{\"create\":{}}\n{\"a\":1}\n".to_vec());
    }
}
