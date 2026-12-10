//! Per-engine ingest: series-key encoding, request bodies, and the send itself.
//!
//! Write paths (../PLAN.md "Engines and storage"): Quiver Arrow Flight `DoPut` into its PromQL
//! table; VictoriaMetrics Prometheus remote write (protobuf + snappy); InfluxDB 2 Prometheus
//! remote write through Telegraf (InfluxDB 2 has no remote-write endpoint itself), or optionally
//! line protocol straight to InfluxDB (`--influx-ingest line`). Series keys are encoded once per pod incarnation and
//! reused for every scrape, so the loader's cost per sample is a copy plus the value.

use std::io::Write as _;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use arrow::array::{ArrayRef, Float64Builder, RecordBatch, StringBuilder, TimestampNanosecondBuilder};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::error::FlightError;
use arrow_flight::flight_service_client::FlightServiceClient;
use arrow_flight::{FlightClient, FlightDescriptor};
use clap::{Args, ValueEnum};
use futures::StreamExt;
use tonic::transport::Endpoint;

pub const QUIVER_TABLE: &str = "metrics";
pub const INFLUX_ORG: &str = "mbench";
pub const INFLUX_BUCKET: &str = "metrics";

#[derive(Copy, Clone, Debug, PartialEq, Eq, ValueEnum, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Target {
    Quiver,
    Victoriametrics,
    Influxdb,
}

impl Target {
    pub fn name(self) -> &'static str {
        match self {
            Target::Quiver => "quiver",
            Target::Victoriametrics => "victoriametrics",
            Target::Influxdb => "influxdb",
        }
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, ValueEnum, serde::Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum InfluxIngest {
    /// Prometheus remote write to Telegraf (prometheusremotewrite parser) -> InfluxDB.
    RemoteWrite,
    /// InfluxDB v2 line protocol straight to InfluxDB.
    Line,
}

/// The encoding on the wire.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Wire {
    Flight,
    RemoteWrite,
    Line,
}

pub fn wire(target: Target, ep: &Endpoints) -> Wire {
    match (target, ep.influx_ingest) {
        (Target::Quiver, _) => Wire::Flight,
        (Target::Victoriametrics, _) | (Target::Influxdb, InfluxIngest::RemoteWrite) => Wire::RemoteWrite,
        (Target::Influxdb, InfluxIngest::Line) => Wire::Line,
    }
}

/// Endpoints (flags or env); defaults are the bench/infra host ports.
#[derive(Args, Clone, Debug)]
pub struct Endpoints {
    #[arg(long, env = "QUIVER_FLIGHT", default_value = "http://127.0.0.1:19951")]
    pub quiver_flight: String,
    #[arg(long, env = "QUIVER_HTTP", default_value = "http://127.0.0.1:19980")]
    pub quiver_http: String,
    #[arg(long, env = "VM_URL", default_value = "http://127.0.0.1:19428")]
    pub vm_url: String,
    #[arg(long, env = "INFLUX_URL", default_value = "http://127.0.0.1:19086")]
    pub influx_url: String,
    /// InfluxDB API token (infra/.env INFLUX_TOKEN).
    #[arg(long, env = "INFLUX_TOKEN", default_value = "", hide_env_values = true)]
    pub influx_token: String,
    /// Telegraf's remote-write listener in front of InfluxDB.
    #[arg(long, env = "TELEGRAF_URL", default_value = "http://127.0.0.1:19234/receive")]
    pub telegraf_url: String,
    /// Telegraf's own write counters (Prometheus text), to wait for its queue to drain.
    #[arg(long, env = "TELEGRAF_METRICS", default_value = "http://127.0.0.1:19273/metrics")]
    pub telegraf_metrics: String,
    /// How samples reach InfluxDB.
    #[arg(long, env = "INFLUX_INGEST", value_enum, default_value = "remote-write")]
    pub influx_ingest: InfluxIngest,
    /// Per-request timeout (write or query), seconds.
    #[arg(long, default_value_t = 120)]
    pub timeout_secs: u64,
}

impl Endpoints {
    pub fn timeout(&self) -> Duration {
        Duration::from_secs(self.timeout_secs)
    }

    pub fn http(&self) -> Result<reqwest::Client> {
        Ok(reqwest::Client::builder().timeout(self.timeout()).tcp_nodelay(true).build()?)
    }
}

/// A series key, encoded for one target.
pub enum Key {
    /// `(metric_name, tags)`; tags in Quiver's canonical `,k=v,…,` form (sorted keys).
    Quiver(&'static str, Arc<str>),
    /// The series' remote-write `Label` messages, `__name__` first, already protobuf-encoded.
    Vm(Arc<[u8]>),
    /// `measurement,tag=value,…` (tags sorted, as InfluxDB recommends).
    Influx(Arc<str>),
}

pub fn encode_key(wire: Wire, metric: &'static str, labels: &[(&'static str, String)]) -> Key {
    match wire {
        Wire::Flight => {
            // Mirrors quiver/src/promql/tags.rs `encode`: `,` brackets and separates entries,
            // `\`, `,` and `=` are backslash-escaped, empty values are omitted.
            let mut s = String::with_capacity(128);
            for (k, v) in labels {
                if v.is_empty() {
                    continue;
                }
                s.push(',');
                quiver_escape(&mut s, k);
                s.push('=');
                quiver_escape(&mut s, v);
            }
            if !s.is_empty() {
                s.push(',');
            }
            Key::Quiver(metric, s.into())
        }
        Wire::RemoteWrite => {
            let mut b = Vec::with_capacity(256);
            pb_label(&mut b, "__name__", metric);
            for (k, v) in labels {
                pb_label(&mut b, k, v);
            }
            Key::Vm(b.into())
        }
        Wire::Line => {
            let mut s = String::with_capacity(160);
            lp_escape(&mut s, metric, false);
            for (k, v) in labels {
                s.push(',');
                lp_escape(&mut s, k, true);
                s.push('=');
                lp_escape(&mut s, v, true);
            }
            Key::Influx(s.into())
        }
    }
}

fn quiver_escape(out: &mut String, s: &str) {
    for c in s.chars() {
        if matches!(c, '\\' | ',' | '=') {
            out.push('\\');
        }
        out.push(c);
    }
}

/// Line-protocol escaping: measurements escape `,` and space; tag keys/values also `=`.
fn lp_escape(out: &mut String, s: &str, tag: bool) {
    for c in s.chars() {
        if c == ',' || c == ' ' || (tag && c == '=') || c == '\\' {
            out.push('\\');
        }
        out.push(c);
    }
}

// ── protobuf (remote write) ────────────────────────────────────────────────────────────

fn varint(b: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        b.push((v as u8) | 0x80);
        v >>= 7;
    }
    b.push(v as u8);
}

fn varint_len(mut v: u64) -> usize {
    let mut n = 1;
    while v >= 0x80 {
        v >>= 7;
        n += 1;
    }
    n
}

/// `Label { string name = 1; string value = 2; }` as a length-delimited field 1 of TimeSeries.
fn pb_label(b: &mut Vec<u8>, name: &str, value: &str) {
    let inner = 1 + varint_len(name.len() as u64) + name.len() + 1 + varint_len(value.len() as u64) + value.len();
    b.push(0x0A);
    varint(b, inner as u64);
    b.push(0x0A);
    varint(b, name.len() as u64);
    b.extend_from_slice(name.as_bytes());
    b.push(0x12);
    varint(b, value.len() as u64);
    b.extend_from_slice(value.as_bytes());
}

// ── batch encoder ──────────────────────────────────────────────────────────────────────

fn quiver_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("ts", DataType::Timestamp(TimeUnit::Nanosecond, None), false),
        Field::new("metric_name", DataType::Utf8, false),
        Field::new("value", DataType::Float64, false),
        Field::new("tags", DataType::Utf8, false),
    ]))
}

/// Quiver table spec (quiver/src/api/table_spec.rs grammar): the tall PromQL table.
pub fn quiver_table_spec(clustering: &[String]) -> serde_json::Value {
    serde_json::json!({
        "name": QUIVER_TABLE,
        "timestamp_col": "ts",
        "clustering_key": clustering,
        "blooms": ["metric_name"],
        "columns": { "ts": "timestamp", "metric_name": "utf8!", "value": "f64", "tags": "utf8" }
    })
}

pub enum Payload {
    Batch(RecordBatch),
    Body(Vec<u8>),
}

/// Accumulates samples for one request.
pub enum Encoder {
    Quiver {
        ts: TimestampNanosecondBuilder,
        name: StringBuilder,
        value: Float64Builder,
        tags: StringBuilder,
        n: usize,
    },
    Vm { buf: Vec<u8>, n: usize },
    Influx { buf: String, n: usize },
}

impl Encoder {
    pub fn new(wire: Wire) -> Self {
        match wire {
            Wire::Flight => Encoder::Quiver {
                ts: TimestampNanosecondBuilder::new(),
                name: StringBuilder::new(),
                value: Float64Builder::new(),
                tags: StringBuilder::new(),
                n: 0,
            },
            Wire::RemoteWrite => Encoder::Vm { buf: Vec::with_capacity(1 << 20), n: 0 },
            Wire::Line => Encoder::Influx { buf: String::with_capacity(1 << 20), n: 0 },
        }
    }

    pub fn len(&self) -> usize {
        match self {
            Encoder::Quiver { n, .. } | Encoder::Vm { n, .. } | Encoder::Influx { n, .. } => *n,
        }
    }

    pub fn push(&mut self, key: &Key, ts_ms: i64, v: f64) {
        match (self, key) {
            (Encoder::Quiver { ts, name, value, tags, n }, Key::Quiver(m, t)) => {
                ts.append_value(ts_ms * 1_000_000);
                name.append_value(m);
                value.append_value(v);
                tags.append_value(t);
                *n += 1;
            }
            (Encoder::Vm { buf, n }, Key::Vm(labels)) => {
                // TimeSeries { repeated Label labels = 1; repeated Sample samples = 2; }
                // Sample { double value = 1; int64 timestamp = 2; }
                let sample_len = 9 + 1 + varint_len(ts_ms as u64);
                let ts_len = labels.len() + 1 + varint_len(sample_len as u64) + sample_len;
                buf.push(0x0A); // WriteRequest.timeseries = 1
                varint(buf, ts_len as u64);
                buf.extend_from_slice(labels);
                buf.push(0x12);
                varint(buf, sample_len as u64);
                buf.push(0x09);
                buf.extend_from_slice(&v.to_le_bytes());
                buf.push(0x10);
                varint(buf, ts_ms as u64);
                *n += 1;
            }
            (Encoder::Influx { buf, n }, Key::Influx(series)) => {
                buf.push_str(series);
                buf.push_str(" value=");
                // Whole numbers print as "12.0" (a float field, never the `i` integer suffix).
                buf.push_str(ryu::Buffer::new().format(v));
                buf.push(' ');
                buf.push_str(itoa::Buffer::new().format(ts_ms));
                buf.push('\n');
                *n += 1;
            }
            _ => unreachable!("key encoded for a different target"),
        }
    }

    /// Finish the current request body and reset for the next one.
    pub fn take(&mut self) -> Result<Payload> {
        Ok(match self {
            Encoder::Quiver { ts, name, value, tags, n } => {
                *n = 0;
                let cols: Vec<ArrayRef> = vec![
                    Arc::new(ts.finish()),
                    Arc::new(name.finish()),
                    Arc::new(value.finish()),
                    Arc::new(tags.finish()),
                ];
                Payload::Batch(RecordBatch::try_new(quiver_schema(), cols)?)
            }
            Encoder::Vm { buf, n } => {
                *n = 0;
                let body = snap::raw::Encoder::new().compress_vec(buf).context("snappy")?;
                buf.clear();
                Payload::Body(body)
            }
            Encoder::Influx { buf, n } => {
                *n = 0;
                let mut gz = flate2::write::GzEncoder::new(Vec::with_capacity(buf.len() / 8), flate2::Compression::fast());
                gz.write_all(buf.as_bytes())?;
                buf.clear();
                Payload::Body(gz.finish()?)
            }
        })
    }
}

// ── senders ────────────────────────────────────────────────────────────────────────────

/// A failed send, with a short kind for the error histogram.
#[derive(Debug)]
pub struct SendErr {
    pub kind: String,
    pub msg: String,
}

impl SendErr {
    fn new(kind: impl Into<String>, msg: impl std::fmt::Display) -> Self {
        Self { kind: kind.into(), msg: msg.to_string() }
    }
}

/// One worker's write connection.
pub enum Sender {
    Quiver { client: FlightClient, timeout: Duration },
    Http { client: reqwest::Client, url: String, wire: Wire, token: String },
}

impl Sender {
    pub async fn connect(target: Target, ep: &Endpoints) -> Result<Self> {
        let w = wire(target, ep);
        Ok(match (target, w) {
            (Target::Quiver, _) => {
                let ch = Endpoint::from_shared(ep.quiver_flight.clone())?
                    .tcp_nodelay(true)
                    .connect_timeout(Duration::from_secs(10))
                    .timeout(ep.timeout())
                    .initial_stream_window_size(Some(4 << 20))
                    .initial_connection_window_size(Some(8 << 20))
                    .connect()
                    .await
                    .with_context(|| format!("connect Quiver Flight {}", ep.quiver_flight))?;
                let inner = FlightServiceClient::new(ch).max_encoding_message_size(256 << 20).max_decoding_message_size(256 << 20);
                Sender::Quiver { client: FlightClient::new_from_inner(inner), timeout: ep.timeout() }
            }
            (Target::Victoriametrics, _) => Sender::Http {
                client: ep.http()?,
                url: format!("{}/api/v1/write", ep.vm_url.trim_end_matches('/')),
                wire: w,
                token: String::new(),
            },
            (Target::Influxdb, Wire::RemoteWrite) => Sender::Http {
                client: ep.http()?,
                url: ep.telegraf_url.clone(),
                wire: w,
                token: String::new(),
            },
            (Target::Influxdb, _) => Sender::Http {
                client: ep.http()?,
                url: format!(
                    "{}/api/v2/write?org={INFLUX_ORG}&bucket={INFLUX_BUCKET}&precision=ms",
                    ep.influx_url.trim_end_matches('/')
                ),
                wire: w,
                token: ep.influx_token.clone(),
            },
        })
    }

    /// Send one request; Ok(bytes on the wire). Quiver acks once the write is durable in the
    /// object store; VictoriaMetrics and InfluxDB once accepted (memory + WAL, their default);
    /// Telegraf as soon as it has queued the samples, so for that path load.rs also waits for
    /// Telegraf's queue to drain into InfluxDB before it stops the clock.
    pub async fn send(&mut self, p: Payload) -> Result<u64, SendErr> {
        match (self, p) {
            (Sender::Quiver { client, timeout }, Payload::Batch(batch)) => {
                let bytes = batch.get_array_memory_size() as u64;
                let stream = FlightDataEncoderBuilder::new()
                    .with_flight_descriptor(Some(FlightDescriptor::new_path(vec![QUIVER_TABLE.to_string()])))
                    .build(futures::stream::once(async move { Ok(batch) }));
                let fut = async {
                    let mut resp = client.do_put(stream).await?;
                    while let Some(r) = resp.next().await {
                        r?;
                    }
                    Ok::<(), FlightError>(())
                };
                match tokio::time::timeout(*timeout, fut).await {
                    Err(_) => Err(SendErr::new("timeout", "DoPut timed out")),
                    Ok(Err(FlightError::Tonic(s))) => Err(SendErr::new(format!("grpc:{:?}", s.code()), s)),
                    Ok(Err(e)) => Err(SendErr::new("flight", e)),
                    Ok(Ok(())) => Ok(bytes),
                }
            }
            (Sender::Http { client, url, wire, token }, Payload::Body(body)) => {
                let bytes = body.len() as u64;
                let mut req = client.post(url.as_str()).body(body);
                req = match wire {
                    Wire::RemoteWrite => req
                        .header("content-type", "application/x-protobuf")
                        .header("content-encoding", "snappy")
                        .header("x-prometheus-remote-write-version", "0.1.0"),
                    _ => req
                        .header("content-type", "text/plain; charset=utf-8")
                        .header("content-encoding", "gzip")
                        .header("authorization", format!("Token {token}")),
                };
                let r = req.send().await.map_err(|e| {
                    SendErr::new(if e.is_timeout() { "timeout" } else if e.is_connect() { "connect" } else { "http" }, e)
                })?;
                let status = r.status();
                if status.is_success() {
                    Ok(bytes)
                } else {
                    let body = r.text().await.unwrap_or_default();
                    Err(SendErr::new(format!("http:{}", status.as_u16()), body.chars().take(300).collect::<String>()))
                }
            }
            _ => unreachable!("payload encoded for a different target"),
        }
    }
}

/// Engine-side setup: create the Quiver table (idempotent; `drop` recreates it). The other
/// two need nothing (InfluxDB's org/bucket come from its first-start setup).
pub async fn setup(target: Target, ep: &Endpoints, drop: bool, clustering: &[String]) -> Result<serde_json::Value> {
    let http = ep.http()?;
    match target {
        Target::Quiver => {
            let base = ep.quiver_http.trim_end_matches('/');
            if drop {
                let _ = http.delete(format!("{base}/api/tables/{QUIVER_TABLE}")).send().await?;
            }
            let spec = quiver_table_spec(clustering);
            let r = http.post(format!("{base}/api/tables")).json_body(&spec)?.send().await?;
            let status = r.status();
            let body = r.text().await.unwrap_or_default();
            anyhow::ensure!(status.is_success() || body.contains("exists"), "create table: {status} {body}");
            Ok(serde_json::json!({ "target": "quiver", "table_spec": spec, "response": body }))
        }
        Target::Victoriametrics => {
            let r = http.get(format!("{}/health", ep.vm_url.trim_end_matches('/'))).send().await?;
            anyhow::ensure!(r.status().is_success(), "victoriametrics /health: {}", r.status());
            Ok(serde_json::json!({ "target": "victoriametrics" }))
        }
        Target::Influxdb => {
            if ep.influx_ingest == InfluxIngest::RemoteWrite {
                telegraf_counters(&http, &ep.telegraf_metrics).await.context("telegraf adapter not answering")?;
            }
            let r = http
                .get(format!("{}/api/v2/buckets?org={INFLUX_ORG}&name={INFLUX_BUCKET}", ep.influx_url.trim_end_matches('/')))
                .header("authorization", format!("Token {}", ep.influx_token))
                .send()
                .await?;
            let status = r.status();
            let body = r.text().await.unwrap_or_default();
            anyhow::ensure!(status.is_success() && body.contains(INFLUX_BUCKET), "influxdb bucket check: {status} {body}");
            Ok(serde_json::json!({ "target": "influxdb", "org": INFLUX_ORG, "bucket": INFLUX_BUCKET }))
        }
    }
}

/// Telegraf's `internal_write` counters for its InfluxDB output: (written, dropped, queued).
pub async fn telegraf_counters(http: &reqwest::Client, url: &str) -> Result<(f64, f64, f64)> {
    let text = http.get(url).send().await?.error_for_status()?.text().await?;
    let get = |name: &str| {
        text.lines()
            .find(|l| l.starts_with(name) && l.contains("output=\"influxdb_v2\""))
            .and_then(|l| l.rsplit(' ').next())
            .and_then(|v| v.parse::<f64>().ok())
            .unwrap_or(0.0)
    };
    Ok((get("internal_write_metrics_written"), get("internal_write_metrics_dropped"), get("internal_write_buffer_size")))
}

trait JsonBody {
    fn json_body(self, v: &serde_json::Value) -> Result<reqwest::RequestBuilder>;
}

impl JsonBody for reqwest::RequestBuilder {
    // reqwest is built without its `json` feature (as in qbench).
    fn json_body(self, v: &serde_json::Value) -> Result<reqwest::RequestBuilder> {
        Ok(self.header("content-type", "application/json").body(serde_json::to_vec(v)?))
    }
}
