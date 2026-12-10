//! Engine clients: ingest sinks (one per load worker), query runners, setup.

pub mod clickhouse;
pub mod elasticsearch;
pub mod null;
pub mod quiver;

use std::time::Duration;

use anyhow::{Result, bail};
use arrow::array::RecordBatch;
use arrow::ipc::CompressionType;
use arrow::ipc::writer::IpcWriteOptions;
use clap::{Args, ValueEnum};

#[derive(Copy, Clone, Debug, PartialEq, Eq, ValueEnum, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Target {
    Quiver,
    Clickhouse,
    Elasticsearch,
    /// Rewrite + encode every batch exactly as for a real engine, then discard it.
    Null,
}

impl Target {
    pub fn name(self) -> &'static str {
        match self {
            Target::Quiver => "quiver",
            Target::Clickhouse => "clickhouse",
            Target::Elasticsearch => "elasticsearch",
            Target::Null => "null",
        }
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, ValueEnum, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum IpcCompression {
    None,
    Lz4,
    Zstd,
}

pub fn ipc_options(c: IpcCompression) -> Result<IpcWriteOptions> {
    let codec = match c {
        IpcCompression::None => return Ok(IpcWriteOptions::default()),
        IpcCompression::Lz4 => CompressionType::LZ4_FRAME,
        IpcCompression::Zstd => CompressionType::ZSTD,
    };
    Ok(IpcWriteOptions::default().try_with_compression(Some(codec))?)
}

/// Endpoints and credentials (flags or env). Defaults are SPEC.md host ports.
#[derive(Args, Clone, Debug)]
pub struct Endpoints {
    /// Quiver Arrow Flight endpoint.
    #[arg(long, env = "QUIVER_FLIGHT", default_value = "http://127.0.0.1:19951")]
    pub quiver_flight: String,
    /// Quiver HTTP API (table create/drop).
    #[arg(long, env = "QUIVER_HTTP", default_value = "http://127.0.0.1:19980")]
    pub quiver_http: String,
    /// ClickHouse HTTP interface.
    #[arg(long, env = "CH_URL", default_value = "http://127.0.0.1:19123")]
    pub ch_url: String,
    #[arg(long, env = "CH_USER", default_value = "default")]
    pub ch_user: String,
    #[arg(long, env = "CH_PASSWORD", default_value = "", hide_env_values = true)]
    pub ch_password: String,
    #[arg(long, env = "CH_DATABASE", default_value = "default")]
    pub ch_database: String,
    /// Elasticsearch HTTP endpoint (security off; ports are 127.0.0.1-only).
    #[arg(long, env = "ES_URL", default_value = "http://127.0.0.1:19200")]
    pub es_url: String,
    /// Per-request timeout (ingest send or query), seconds.
    #[arg(long, default_value_t = 120)]
    pub timeout_secs: u64,
}

impl Endpoints {
    pub fn timeout(&self) -> Duration {
        Duration::from_secs(self.timeout_secs)
    }
}

/// Outcome of one ingest send.
pub struct SendOk {
    /// Bytes put on the wire (IPC payload; for Flight: header + body of every FlightData).
    pub bytes: u64,
}

/// A failed send, with a short machine-readable kind for the error histogram.
#[derive(Debug)]
pub struct SendErr {
    pub kind: String,
    pub msg: String,
}

impl SendErr {
    pub fn new(kind: impl Into<String>, msg: impl std::fmt::Display) -> Self {
        Self {
            kind: kind.into(),
            msg: msg.to_string(),
        }
    }
}

/// One worker's ingest connection.
pub enum Sink {
    Quiver(quiver::QuiverSink),
    Clickhouse(clickhouse::ChSink),
    Elasticsearch(elasticsearch::EsSink),
    Null(null::NullSink),
}

impl Sink {
    pub async fn send(&mut self, batch: RecordBatch) -> Result<SendOk, SendErr> {
        match self {
            Sink::Quiver(s) => s.send(batch).await,
            Sink::Clickhouse(s) => s.send(batch).await,
            Sink::Elasticsearch(s) => s.send(batch).await,
            Sink::Null(s) => s.send(batch).await,
        }
    }
}

/// Result of a fully-consumed query.
pub struct QueryOut {
    pub rows: u64,
    pub batches: Vec<RecordBatch>,
    pub bytes: u64,
}

pub enum Querier {
    Quiver(quiver::QuiverQuery),
    Clickhouse(clickhouse::ChQuery),
    Elasticsearch(elasticsearch::EsQuery),
}

impl Querier {
    pub async fn connect(target: Target, ep: &Endpoints, ch_output_compression: &str) -> Result<Self> {
        Ok(match target {
            Target::Quiver => Querier::Quiver(quiver::QuiverQuery::connect(ep).await?),
            Target::Clickhouse => Querier::Clickhouse(clickhouse::ChQuery::new(ep, ch_output_compression)?),
            Target::Elasticsearch => Querier::Elasticsearch(elasticsearch::EsQuery::new(ep)?),
            Target::Null => bail!("--target null has nothing to query"),
        })
    }

    /// Run the query text (SQL, or ES|QL for Elasticsearch) and consume the full Arrow result.
    pub async fn run(&mut self, sql: &str) -> Result<QueryOut> {
        match self {
            Querier::Quiver(q) => q.run(sql).await,
            Querier::Clickhouse(q) => q.run(sql).await,
            Querier::Elasticsearch(q) => q.run(sql).await,
        }
    }

    /// Before a verify observation: make all acked writes visible (Elasticsearch `_refresh`;
    /// Quiver and ClickHouse acks are already query-visible).
    pub async fn before_verify(&mut self) -> Result<()> {
        match self {
            Querier::Elasticsearch(q) => q.refresh().await,
            _ => Ok(()),
        }
    }
}
