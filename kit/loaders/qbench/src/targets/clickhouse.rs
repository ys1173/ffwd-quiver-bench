//! ClickHouse over HTTP: `INSERT … FORMAT ArrowStream` ingest, `FORMAT ArrowStream` queries.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use arrow::array::RecordBatch;
use arrow::ipc::reader::StreamReader;
use arrow::ipc::writer::{IpcWriteOptions, StreamWriter};
use bytes::Bytes;

use super::{Endpoints, QueryOut, SendErr, SendOk};
use crate::schema::{TABLE, clickhouse_ddl};

/// Shared keep-alive connection pool (reqwest pools per host).
pub fn http_client(ep: &Endpoints, pool_size: usize) -> Result<reqwest::Client> {
    Ok(reqwest::Client::builder()
        .timeout(ep.timeout())
        .connect_timeout(Duration::from_secs(10))
        .pool_max_idle_per_host(pool_size.max(1))
        .pool_idle_timeout(Duration::from_secs(90))
        .tcp_nodelay(true)
        .build()?)
}

fn auth(rb: reqwest::RequestBuilder, ep: &Endpoints) -> reqwest::RequestBuilder {
    rb.header("X-ClickHouse-User", &ep.ch_user)
        .header("X-ClickHouse-Key", &ep.ch_password)
        .header("X-ClickHouse-Database", &ep.ch_database)
}

/// Recycled IPC encode buffers: the request body borrows a pooled `Vec` and hands it back
/// when hyper drops the body, so steady-state ingest does not fault in fresh pages for every
/// multi-MiB batch.
#[derive(Clone, Default)]
pub(crate) struct BufPool(Arc<Mutex<Vec<Vec<u8>>>>);

pub(crate) struct PooledBuf {
    pub(crate) buf: Vec<u8>,
    pub(crate) pool: BufPool,
}

impl AsRef<[u8]> for PooledBuf {
    fn as_ref(&self) -> &[u8] {
        &self.buf
    }
}

impl Drop for PooledBuf {
    fn drop(&mut self) {
        let mut b = std::mem::take(&mut self.buf);
        b.clear();
        if let Ok(mut p) = self.pool.0.lock() {
            if p.len() < 8 {
                p.push(b);
            }
        }
    }
}

impl BufPool {
    pub(crate) fn take(&self) -> Vec<u8> {
        self.0.lock().ok().and_then(|mut p| p.pop()).unwrap_or_default()
    }
}

/// Encode one batch as a complete Arrow IPC stream (schema + batch + EOS).
pub fn encode_ipc_stream(
    batch: &RecordBatch,
    opts: &IpcWriteOptions,
    mut buf: Vec<u8>,
) -> Result<Vec<u8>, arrow::error::ArrowError> {
    buf.clear();
    {
        let mut w = StreamWriter::try_new_with_options(&mut buf, &batch.schema(), opts.clone())?;
        w.write(batch)?;
        w.finish()?;
    }
    Ok(buf)
}

pub struct ChSink {
    http: reqwest::Client,
    ep: Endpoints,
    opts: IpcWriteOptions,
    bufs: BufPool,
    insert_url: String,
    /// "0" (default) or "1" from `CH_ASYNC_INSERT`: server-side batching of small inserts.
    async_insert: &'static str,
}

impl ChSink {
    pub fn new(http: reqwest::Client, ep: &Endpoints, opts: IpcWriteOptions) -> Self {
        let base = ep.ch_url.trim_end_matches('/');
        Self {
            http,
            ep: ep.clone(),
            opts,
            bufs: BufPool::default(),
            insert_url: format!("{base}/"),
            async_insert: if std::env::var("CH_ASYNC_INSERT").is_ok_and(|v| v == "1") { "1" } else { "0" },
        }
    }

    /// One INSERT per batch. Default `async_insert=0`: the 200 means the part is written to the
    /// table's disk (here: the s3 disk on Garage). With CH_ASYNC_INSERT=1 the server buffers
    /// inserts and `wait_for_async_insert=1` still acks only after the buffered part is written.
    pub async fn send(&mut self, batch: RecordBatch) -> Result<SendOk, SendErr> {
        let buf = encode_ipc_stream(&batch, &self.opts, self.bufs.take()).map_err(|e| SendErr::new("encode", e))?;
        drop(batch);
        let len = buf.len() as u64;
        let body = Bytes::from_owner(PooledBuf {
            buf,
            pool: self.bufs.clone(),
        });
        let rb = self
            .http
            .post(&self.insert_url)
            .query(&[
                ("query", format!("INSERT INTO {TABLE} FORMAT ArrowStream")),
                ("async_insert", self.async_insert.into()),
                ("wait_for_async_insert", "1".into()),
            ])
            .body(body);
        let resp = match auth(rb, &self.ep).send().await {
            Ok(r) => r,
            Err(e) => {
                let kind = if e.is_timeout() {
                    "timeout"
                } else if e.is_connect() {
                    "connect"
                } else {
                    "http:transport"
                };
                return Err(SendErr::new(kind, e));
            }
        };
        let status = resp.status();
        if status.is_success() {
            // Drain (empty) body so the connection returns to the pool.
            let _ = resp.bytes().await;
            return Ok(SendOk { bytes: len });
        }
        let code = resp
            .headers()
            .get("X-ClickHouse-Exception-Code")
            .and_then(|v| v.to_str().ok())
            .map(|s| format!(":ch{s}"))
            .unwrap_or_default();
        let text = resp.text().await.unwrap_or_default();
        Err(SendErr::new(format!("http:{}{code}", status.as_u16()), text.trim()))
    }
}

pub struct ChQuery {
    http: reqwest::Client,
    ep: Endpoints,
    output_compression: String,
}

impl ChQuery {
    pub fn new(ep: &Endpoints, output_compression: &str) -> Result<Self> {
        Ok(Self {
            http: http_client(ep, 2)?,
            ep: ep.clone(),
            output_compression: output_compression.to_string(),
        })
    }

    /// Run `sql FORMAT ArrowStream`, read the whole body and decode every batch.
    pub async fn run(&mut self, sql: &str) -> Result<QueryOut> {
        let body = raw_query(
            &self.http,
            &self.ep,
            &format!("{sql}\nFORMAT ArrowStream"),
            &[(
                "output_format_arrow_compression_method",
                self.output_compression.as_str(),
            )],
        )
        .await?;
        let reader = StreamReader::try_new(std::io::Cursor::new(body), None).context("decode ArrowStream")?;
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
}

/// POST a statement; returns the response body or an error with ClickHouse's message.
pub async fn raw_query(http: &reqwest::Client, ep: &Endpoints, sql: &str, settings: &[(&str, &str)]) -> Result<Bytes> {
    let base = ep.ch_url.trim_end_matches('/');
    let rb = http.post(format!("{base}/")).query(settings).body(sql.to_string());
    let resp = auth(rb, ep).send().await.with_context(|| format!("POST {base}"))?;
    let status = resp.status();
    let body = resp.bytes().await?;
    if !status.is_success() {
        bail!("clickhouse HTTP {status}: {}", String::from_utf8_lossy(&body).trim());
    }
    Ok(body)
}

pub async fn setup(ep: &Endpoints, drop: bool, policy: &str) -> Result<serde_json::Value> {
    let http = http_client(ep, 1)?;
    if drop {
        raw_query(&http, ep, &format!("DROP TABLE IF EXISTS {TABLE} SYNC"), &[]).await?;
    }
    let existed =
        String::from_utf8_lossy(&raw_query(&http, ep, &format!("EXISTS TABLE {TABLE}"), &[]).await?).trim() == "1";
    let ddl = clickhouse_ddl(policy);
    raw_query(&http, ep, &ddl, &[]).await?;
    let actual_policy = String::from_utf8_lossy(
        &raw_query(
            &http,
            ep,
            &format!(
                "SELECT storage_policy FROM system.tables WHERE database = currentDatabase() AND name = '{TABLE}'"
            ),
            &[],
        )
        .await?,
    )
    .trim()
    .to_string();
    if actual_policy != policy {
        eprintln!(
            "warning: table {TABLE} already exists with storage_policy={actual_policy:?} (wanted {policy:?}); use --drop to recreate"
        );
    }
    let version = String::from_utf8_lossy(&raw_query(&http, ep, "SELECT version()", &[]).await?)
        .trim()
        .to_string();
    Ok(serde_json::json!({
        "created": !existed,
        "storage_policy": actual_policy,
        "clickhouse_version": version,
        "ddl": ddl,
    }))
}

pub async fn healthy(ep: &Endpoints) -> bool {
    let base = ep.ch_url.trim_end_matches('/');
    match reqwest::Client::new()
        .get(format!("{base}/ping"))
        .timeout(Duration::from_secs(3))
        .send()
        .await
    {
        Ok(r) => r.status().is_success(),
        Err(_) => false,
    }
}
