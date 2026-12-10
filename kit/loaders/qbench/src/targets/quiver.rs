//! Quiver: Arrow Flight DoPut ingest / DoGet SQL query, HTTP table create/drop.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use arrow::array::RecordBatch;
use arrow::ipc::writer::IpcWriteOptions;
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::error::FlightError;
use arrow_flight::flight_service_client::FlightServiceClient;
use arrow_flight::{FlightClient, FlightDescriptor, Ticket};
use futures::{StreamExt, TryStreamExt};
use tonic::transport::{Channel, Endpoint};

use super::{Endpoints, QueryOut, SendErr, SendOk};
use crate::schema::{TABLE, quiver_table_spec};

/// Generous client-side gRPC decode limit; Quiver's encoder splits results into ~2 MiB
/// FlightData messages anyway.
const MAX_DECODE: usize = 256 << 20;

async fn channel(url: &str, timeout: Duration) -> Result<Channel> {
    Endpoint::from_shared(url.to_string())
        .context("bad --quiver-flight url")?
        .tcp_nodelay(true)
        .connect_timeout(Duration::from_secs(10))
        .timeout(timeout)
        .initial_stream_window_size(Some(4 << 20))
        .initial_connection_window_size(Some(8 << 20))
        .connect()
        .await
        .with_context(|| format!("connect Quiver Flight {url}"))
}

fn client(ch: Channel) -> FlightClient {
    FlightClient::new_from_inner(
        FlightServiceClient::new(ch)
            .max_decoding_message_size(MAX_DECODE)
            .max_encoding_message_size(MAX_DECODE),
    )
}

fn classify(e: &FlightError) -> String {
    match e {
        FlightError::Tonic(s) => format!("grpc:{:?}", s.code()),
        FlightError::Arrow(_) => "encode".into(),
        _ => "flight".into(),
    }
}

/// One worker's DoPut connection (its own HTTP/2 connection).
pub struct QuiverSink {
    client: FlightClient,
    opts: IpcWriteOptions,
    timeout: Duration,
}

impl QuiverSink {
    pub async fn connect(ep: &Endpoints, opts: IpcWriteOptions) -> Result<Self> {
        let ch = channel(&ep.quiver_flight, ep.timeout()).await?;
        Ok(Self {
            client: client(ch),
            opts,
            timeout: ep.timeout(),
        })
    }

    /// One DoPut per batch. Quiver resolves DoPut only after the coalesced flush has
    /// committed durably to the object store, so the response is the durable ack.
    pub async fn send(&mut self, batch: RecordBatch) -> Result<SendOk, SendErr> {
        let bytes = Arc::new(AtomicU64::new(0));
        let counted = bytes.clone();
        let stream = FlightDataEncoderBuilder::new()
            .with_options(self.opts.clone())
            .with_flight_descriptor(Some(FlightDescriptor::new_path(vec![TABLE.to_string()])))
            .build(futures::stream::once(async move { Ok(batch) }))
            .inspect_ok(move |fd| {
                counted.fetch_add((fd.data_header.len() + fd.data_body.len()) as u64, Ordering::Relaxed);
            });
        let fut = async {
            let mut resp = self.client.do_put(stream).await?;
            while let Some(r) = resp.next().await {
                r?;
            }
            Ok::<(), FlightError>(())
        };
        match tokio::time::timeout(self.timeout, fut).await {
            Err(_) => Err(SendErr::new("timeout", "DoPut timed out")),
            Ok(Err(e)) => Err(SendErr::new(classify(&e), e)),
            Ok(Ok(())) => Ok(SendOk {
                bytes: bytes.load(Ordering::Relaxed),
            }),
        }
    }
}

pub struct QuiverQuery {
    client: FlightClient,
    timeout: Duration,
}

impl QuiverQuery {
    pub async fn connect(ep: &Endpoints) -> Result<Self> {
        let ch = channel(&ep.quiver_flight, ep.timeout()).await?;
        Ok(Self {
            client: client(ch),
            timeout: ep.timeout(),
        })
    }

    /// DoGet with the SQL as ticket; decode (incl. zstd IPC bodies) and collect all batches.
    pub async fn run(&mut self, sql: &str) -> Result<QueryOut> {
        let fut = async {
            let mut stream = self.client.do_get(Ticket::new(sql.to_string())).await?;
            let mut batches = Vec::new();
            let mut rows = 0u64;
            let mut bytes = 0u64;
            while let Some(b) = stream.next().await {
                let b = b?;
                rows += b.num_rows() as u64;
                bytes += b.get_array_memory_size() as u64;
                batches.push(b);
            }
            Ok::<_, FlightError>(QueryOut { rows, batches, bytes })
        };
        match tokio::time::timeout(self.timeout, fut).await {
            Err(_) => bail!("query timed out after {:?}", self.timeout),
            Ok(r) => r.map_err(|e| anyhow::anyhow!("quiver query failed: {e}")),
        }
    }
}

/// Create (idempotent) or drop+create the `logs` table via `POST /api/tables`.
pub async fn setup(ep: &Endpoints, drop: bool) -> Result<serde_json::Value> {
    let http = reqwest::Client::builder().timeout(ep.timeout()).build()?;
    let base = ep.quiver_http.trim_end_matches('/');
    let mut dropped = serde_json::Value::Null;
    if drop {
        let r = http.delete(format!("{base}/api/tables/{TABLE}")).send().await?;
        let status = r.status();
        let body = r.text().await.unwrap_or_default();
        // A missing table is fine for --drop.
        dropped = serde_json::json!({"status": status.as_u16(), "body": body});
    }
    let r = http
        .post(format!("{base}/api/tables"))
        .header("content-type", "application/json")
        .body(serde_json::to_vec(&quiver_table_spec())?)
        .send()
        .await
        .with_context(|| format!("POST {base}/api/tables"))?;
    let status = r.status();
    let body = r.text().await.unwrap_or_default();
    if !status.is_success() {
        bail!("quiver create table failed: HTTP {status}: {body}");
    }
    Ok(serde_json::json!({
        "created": status.as_u16() == 201,
        "http_status": status.as_u16(),
        "response": serde_json::from_str::<serde_json::Value>(&body).unwrap_or(serde_json::Value::String(body)),
        "drop": dropped,
        "spec": quiver_table_spec(),
    }))
}

/// Liveness: `GET /healthz`.
pub async fn healthy(ep: &Endpoints) -> bool {
    let base = ep.quiver_http.trim_end_matches('/');
    match reqwest::Client::new()
        .get(format!("{base}/healthz"))
        .timeout(Duration::from_secs(3))
        .send()
        .await
    {
        Ok(r) => r.status().is_success(),
        Err(_) => false,
    }
}
