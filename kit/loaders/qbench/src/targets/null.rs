//! `--target null`: do the full per-batch encode a real engine send would do, then discard.
//! With the rewrite done by the load worker, this isolates the loader's own CPU cost.

use arrow::array::RecordBatch;
use arrow::ipc::writer::IpcWriteOptions;
use arrow_flight::FlightDescriptor;
use arrow_flight::encode::FlightDataEncoderBuilder;
use clap::ValueEnum;
use futures::StreamExt;

use super::{SendErr, SendOk};
use crate::schema::TABLE;

#[derive(Copy, Clone, Debug, PartialEq, Eq, ValueEnum, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum NullEncode {
    /// FlightDataEncoder, as for Quiver DoPut.
    Flight,
    /// One Arrow IPC stream per batch, as for ClickHouse `FORMAT ArrowStream`.
    Ipc,
    /// Rewrite only, no encode.
    None,
}

pub struct NullSink {
    pub mode: NullEncode,
    pub opts: IpcWriteOptions,
    buf: Vec<u8>,
}

impl NullSink {
    pub fn new(mode: NullEncode, opts: IpcWriteOptions) -> Self {
        Self {
            mode,
            opts,
            buf: Vec::new(),
        }
    }

    pub async fn send(&mut self, batch: RecordBatch) -> Result<SendOk, SendErr> {
        match self.mode {
            NullEncode::None => {
                std::hint::black_box(&batch);
                Ok(SendOk { bytes: 0 })
            }
            NullEncode::Ipc => {
                let buf = std::mem::take(&mut self.buf);
                let buf = super::clickhouse::encode_ipc_stream(&batch, &self.opts, buf)
                    .map_err(|e| SendErr::new("encode", e))?;
                let n = buf.len() as u64;
                std::hint::black_box(&buf);
                self.buf = buf;
                Ok(SendOk { bytes: n })
            }
            NullEncode::Flight => {
                let mut s = FlightDataEncoderBuilder::new()
                    .with_options(self.opts.clone())
                    .with_flight_descriptor(Some(FlightDescriptor::new_path(vec![TABLE.to_string()])))
                    .build(futures::stream::once(async move { Ok(batch) }));
                let mut n = 0u64;
                while let Some(fd) = s.next().await {
                    let fd = fd.map_err(|e| SendErr::new("encode", e))?;
                    n += (fd.data_header.len() + fd.data_body.len()) as u64;
                    std::hint::black_box(&fd);
                }
                Ok(SendOk { bytes: n })
            }
        }
    }
}
