//! Backfill (as fast as the engine accepts) and live (real scrape rate) ingest.
//!
//! Worker `w` of `W` owns pod slots `w, w+W, …`: it generates their samples, encodes them for
//! the target and sends each request itself, so `W` is also the number of requests in flight.
//! Series keys are cached per pod incarnation and rebuilt only when a pod churns, up to
//! [`KEY_CACHE_MAX_SERIES`]; past that (tens of millions of series at a low rate) they are
//! rebuilt at every scrape, so the loader's memory stays flat whatever the cardinality.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::Result;
use hdrhistogram::Histogram;
use serde_json::{Value, json};
use tokio::sync::Mutex;

use crate::model::{Model, SERIES_PER_POD};
use crate::sink::{Encoder, Endpoints, InfluxIngest, Key, Sender, Target, Wire, encode_key, telegraf_counters, wire};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    /// Every scrape in the window, as fast as possible (interval by interval).
    Backfill,
    /// Each scrape sent when wall-clock time reaches its timestamp (catching up first if the
    /// window starts in the past); a partial request is flushed after `flush_ms`.
    Live,
}

pub struct LoadCfg {
    pub target: Target,
    pub mode: Mode,
    pub from_ms: i64,
    pub to_ms: i64,
    pub concurrency: usize,
    /// Samples per request.
    pub batch: usize,
    pub flush_ms: i64,
    pub progress_secs: u64,
}

#[derive(Default)]
struct Stats {
    samples_ok: AtomicU64,
    samples_err: AtomicU64,
    requests: AtomicU64,
    bytes: AtomicU64,
    errors: Mutex<BTreeMap<String, (u64, String)>>,
    latency_us: Mutex<Option<Histogram<u64>>>,
}

/// Telegraf acks a remote write once queued, so a writer can outrun InfluxDB and grow
/// Telegraf's queue until it overflows (drops) or is OOM-killed. Writers pause while more than
/// this many samples are in flight: acked by Telegraf but not yet written to InfluxDB (or
/// dropped). Telegraf's counters refresh once a second, so "written" is an underestimate and
/// the in-flight count an overestimate: it can never pass this bound, which is well under
/// Telegraf's `metric_buffer_limit` (1M). That makes the measured rate the rate InfluxDB absorbs.
const TELEGRAF_HIGH_WATER: u64 = 250_000;

/// Largest model whose series keys are kept between scrapes (~200 B each).
const KEY_CACHE_MAX_SERIES: u64 = 3_000_000;

pub fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

pub async fn run(model: Arc<Model>, ep: &Endpoints, cfg: LoadCfg) -> Result<Value> {
    let stats = Arc::new(Stats::default());
    *stats.latency_us.lock().await = Some(Histogram::new_with_bounds(1, 600_000_000, 3)?);
    let started = Instant::now();
    let wall_start = now_ms();
    // Through Telegraf an ack only means "queued": note its counters so the clock can run
    // until everything sent has been written to InfluxDB.
    let via_telegraf = cfg.target == Target::Influxdb && ep.influx_ingest == InfluxIngest::RemoteWrite;
    let http = ep.http()?;
    let tg_before = if via_telegraf { Some(telegraf_counters(&http, &ep.telegraf_metrics).await?) } else { None };
    // samples Telegraf has written or dropped since this run began
    let gate = via_telegraf.then(|| Arc::new(AtomicU64::new(0)));
    let gate_poller = gate.clone().zip(tg_before).map(|(g, (w0, d0, _))| {
        let (http, url) = (http.clone(), ep.telegraf_metrics.clone());
        tokio::spawn(async move {
            loop {
                // unreachable: keep the last value; writers stall and time out with an error
                if let Ok((w, d, _)) = telegraf_counters(&http, &url).await {
                    g.store(((w - w0) + (d - d0)).max(0.0) as u64, Ordering::Relaxed);
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        })
    });

    let progress = {
        let stats = stats.clone();
        let every = cfg.progress_secs;
        tokio::spawn(async move {
            if every == 0 {
                return;
            }
            let mut last = 0u64;
            let mut t = Instant::now();
            loop {
                tokio::time::sleep(Duration::from_secs(every)).await;
                let ok = stats.samples_ok.load(Ordering::Relaxed);
                let err = stats.samples_err.load(Ordering::Relaxed);
                let dt = t.elapsed().as_secs_f64();
                eprintln!("[load] {:>6.0}s  ok={ok}  err={err}  {:.0} samples/s", started.elapsed().as_secs_f64(), (ok - last) as f64 / dt);
                last = ok;
                t = Instant::now();
            }
        })
    };

    let w = cfg.concurrency.max(1);
    let mut handles = Vec::with_capacity(w);
    for wi in 0..w {
        let model = model.clone();
        let stats = stats.clone();
        let ep = ep.clone();
        let gate = gate.clone();
        let (target, mode, from, to, batch, flush_ms) = (cfg.target, cfg.mode, cfg.from_ms, cfg.to_ms, cfg.batch, cfg.flush_ms);
        handles.push(tokio::spawn(async move {
            worker(model, ep, stats, gate, target, mode, wi as u32, w as u32, from, to, batch, flush_ms).await
        }));
    }
    for h in handles {
        h.await??;
    }
    progress.abort();
    if let Some(p) = gate_poller {
        p.abort();
    }
    let sent_s = started.elapsed().as_secs_f64();
    let ok = stats.samples_ok.load(Ordering::Relaxed);

    let adapter = match tg_before {
        None => Value::Null,
        Some((w0, d0, _)) => {
            // Wait (up to 30 min) for Telegraf to have written or dropped all it accepted.
            let deadline = Instant::now() + Duration::from_secs(1800);
            let (mut w, mut d, mut q) = (w0, d0, 0.0);
            let mut unreachable = 0;
            loop {
                match telegraf_counters(&http, &ep.telegraf_metrics).await {
                    Ok(c) => (w, d, q, unreachable) = (c.0, c.1, c.2, 0),
                    Err(_) => unreachable += 1,
                }
                if (w - w0) + (d - d0) >= ok as f64 && q == 0.0 || unreachable >= 20 || Instant::now() > deadline {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            json!({
                "adapter": "telegraf",
                "written": w - w0,
                "dropped": d - d0,
                "queued_at_end": q,
                "drain_s": started.elapsed().as_secs_f64() - sent_s,
                "unreachable_at_end": unreachable >= 20,
            })
        }
    };

    let elapsed = started.elapsed().as_secs_f64();
    let err = stats.samples_err.load(Ordering::Relaxed);
    let hist = stats.latency_us.lock().await.take().unwrap();
    let errors: BTreeMap<String, Value> = stats
        .errors
        .lock()
        .await
        .iter()
        .map(|(k, (n, m))| (k.clone(), json!({ "count": n, "example": m })))
        .collect();
    let q = |p: f64| hist.value_at_quantile(p) as f64 / 1000.0;
    Ok(json!({
        "target": cfg.target.name(),
        "mode": if cfg.mode == Mode::Backfill { "backfill" } else { "live" },
        "window": { "from_ms": cfg.from_ms, "to_ms": cfg.to_ms },
        "wall": { "start_ms": wall_start, "end_ms": now_ms(), "elapsed_s": elapsed },
        "model": model.args,
        "active_series": model.active_series(),
        "scrape_ms": model.scrape_ms,
        "generated_samples_per_s": model.samples_per_s(),
        "distinct_series": model.distinct_series(cfg.from_ms, cfg.to_ms),
        "concurrency": w,
        "batch_samples": cfg.batch,
        "samples_ok": ok,
        "samples_err": err,
        "requests": stats.requests.load(Ordering::Relaxed),
        "wire_bytes": stats.bytes.load(Ordering::Relaxed),
        // end to end: for the Telegraf path, until InfluxDB has it; `accepted_per_s` is the
        // rate the first hop acked at
        "samples_per_s": ok as f64 / elapsed.max(1e-9),
        "accepted_per_s": ok as f64 / sent_s.max(1e-9),
        "adapter": adapter,
        "request_ms": { "p50": q(0.5), "p95": q(0.95), "p99": q(0.99), "max": hist.max() as f64 / 1000.0 },
        "errors": errors,
    }))
}

#[allow(clippy::too_many_arguments)]
async fn worker(
    model: Arc<Model>,
    ep: Endpoints,
    stats: Arc<Stats>,
    gate: Option<Arc<AtomicU64>>,
    target: Target,
    mode: Mode,
    wi: u32,
    w: u32,
    from: i64,
    to: i64,
    batch: usize,
    flush_ms: i64,
) -> Result<()> {
    let mut sender = Sender::connect(target, &ep).await?;
    let wire: Wire = wire(target, &ep);
    let mut enc = Encoder::new(wire);
    // Owned slots, in scrape-offset order (live mode walks them in time order).
    let mut slots: Vec<(i64, u32)> = (wi..model.pods).step_by(w as usize).map(|s| (model.offset_ms(s), s)).collect();
    slots.sort_unstable();
    // (generation, 68 keys) per owned slot, filled lazily; one reused entry when not caching.
    let caching = model.active_series() <= KEY_CACHE_MAX_SERIES;
    let mut cache: Vec<Option<(i64, Vec<Key>)>> = (0..if caching { slots.len() } else { 1 }).map(|_| None).collect();
    let mut pending_since = 0i64;

    let every = model.scrape_ms;
    let first = from.div_euclid(every);
    let last = (to - 1).div_euclid(every);
    for interval in first..=last {
        for (idx, &(off, slot)) in slots.iter().enumerate() {
            let ts = interval * every + off;
            if ts < from || ts >= to {
                continue;
            }
            if mode == Mode::Live {
                loop {
                    let now = now_ms();
                    if ts <= now {
                        break;
                    }
                    if enc.len() > 0 && now - pending_since >= flush_ms {
                        flush(&mut enc, &mut sender, &stats, gate.as_deref()).await?;
                        continue;
                    }
                    let wake = if enc.len() > 0 { ts.min(pending_since + flush_ms) } else { ts };
                    tokio::time::sleep(Duration::from_millis((wake - now).max(1) as u64)).await;
                }
                if enc.len() == 0 {
                    pending_since = now_ms();
                }
            }
            let generation = model.generation(slot, ts);
            let entry = &mut cache[if caching { idx } else { 0 }];
            if !caching || entry.as_ref().is_none_or(|(g, _)| *g != generation) {
                let pod = model.pod(slot, generation);
                let keys = (0..SERIES_PER_POD)
                    .map(|k| {
                        let (m, l) = pod.series(k);
                        encode_key(wire, m, &l)
                    })
                    .collect();
                *entry = Some((generation, keys));
            }
            // Values need the pod's parameters; rebuilding them per scrape is cheap next to
            // the keys (no string formatting beyond the names).
            let pod = model.pod(slot, generation);
            let keys = &entry.as_ref().unwrap().1;
            for (k, key) in keys.iter().enumerate() {
                enc.push(key, ts, pod.value(k, ts));
            }
            if enc.len() >= batch {
                flush(&mut enc, &mut sender, &stats, gate.as_deref()).await?;
            }
        }
    }
    if enc.len() > 0 {
        flush(&mut enc, &mut sender, &stats, gate.as_deref()).await?;
    }
    Ok(())
}

async fn flush(enc: &mut Encoder, sender: &mut Sender, stats: &Stats, gate: Option<&AtomicU64>) -> Result<()> {
    if let Some(g) = gate {
        let since = Instant::now();
        // in flight = acked by Telegraf (counted at ack, below) minus written or dropped
        while stats.samples_ok.load(Ordering::Relaxed).saturating_sub(g.load(Ordering::Relaxed)) + enc.len() as u64 > TELEGRAF_HIGH_WATER {
            // InfluxDB gone or stuck: fail instead of waiting forever
            anyhow::ensure!(since.elapsed() < Duration::from_secs(120), "telegraf queue not draining for 120 s (is InfluxDB up?)");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    let n = enc.len() as u64;
    let payload = enc.take()?;
    let t = Instant::now();
    let r = sender.send(payload).await;
    let us = t.elapsed().as_micros() as u64;
    stats.requests.fetch_add(1, Ordering::Relaxed);
    if let Some(h) = stats.latency_us.lock().await.as_mut() {
        let _ = h.record(us.max(1));
    }
    match r {
        Ok(bytes) => {
            stats.samples_ok.fetch_add(n, Ordering::Relaxed);
            stats.bytes.fetch_add(bytes, Ordering::Relaxed);
        }
        Err(e) => {
            stats.samples_err.fetch_add(n, Ordering::Relaxed);
            let mut m = stats.errors.lock().await;
            let entry = m.entry(e.kind).or_insert((0, e.msg));
            entry.0 += 1;
        }
    }
    Ok(())
}
