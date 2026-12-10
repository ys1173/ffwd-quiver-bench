//! `qbench load`: replay the in-memory pool against an engine.
//!
//! Workers (`--concurrency`) pull a global batch sequence number `seq`; pool batch
//! `seq % n_batches` is replayed in pass `seq / n_batches`. Per send a worker:
//! 1. takes a slot from the shared pacer (`--rate` rows/s, strict GCRA pacing; none if 0),
//! 2. reserves a timestamp range from the shared clock (monotonic across all workers,
//!    spreading the batch's rows over the wall time since the previous reservation),
//! 3. rewrites ts / trace_id / span_id (see `pool.rs`), sends, and waits for the ack.
//!
//! Only acked batches count towards `rows_acked`, the ts range, the timeline and the
//! trace_id reservoir. Failed sends are counted by error kind and not retried.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::Result;
use hdrhistogram::Histogram;
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use tokio::sync::Mutex as AsyncMutex;

use crate::meta::*;
use crate::pool::{Pool, rewrite, trace_id_at};
use crate::targets::null::{NullEncode, NullSink};
use crate::targets::{Endpoints, IpcCompression, Sink, Target, ipc_options};

pub struct LoadArgs {
    pub target: Target,
    pub pool_path: String,
    pub rate: u64,
    pub duration: Option<Duration>,
    pub rows: Option<u64>,
    pub concurrency: usize,
    pub batch_rows: usize,
    pub threads: usize,
    pub ipc_compression: IpcCompression,
    pub null_encode: NullEncode,
    pub sample_size: usize,
    pub progress_secs: u64,
}

pub fn wall_ns() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock before epoch")
        .as_nanos() as i64
}

/// Shared event-time clock: hands out non-overlapping, increasing ts ranges.
pub struct TsClock {
    next: i64,
    prev_wall: i64,
}

impl TsClock {
    pub fn new(start_wall: i64) -> Self {
        Self {
            next: start_wall,
            prev_wall: start_wall,
        }
    }

    /// Reserve `n` timestamps at wall time `now`: rows are spread evenly over
    /// `[max(next, prev_wall), now]` with at least 1 ns between rows.
    pub fn reserve_at(&mut self, n: usize, now: i64) -> (i64, i64) {
        let n = n.max(1) as i64;
        let start = self.next.max(self.prev_wall);
        let span = (now - start).max(n);
        let step = (span / n).max(1);
        self.next = start + step * n;
        self.prev_wall = now;
        (start, step)
    }
}

/// Strict pacing: each reservation of `n` rows advances the theoretical arrival time by
/// `n / rate`. A late caller is not given back the missed time (no catch-up bursts).
struct Pacer {
    tat: Instant,
    secs_per_row: f64,
}

impl Pacer {
    fn reserve(&mut self, n: usize) -> Instant {
        let now = Instant::now();
        let slot = self.tat.max(now);
        self.tat = slot + Duration::from_secs_f64(n as f64 * self.secs_per_row);
        slot
    }
}

/// Algorithm L reservoir sampling over the stream of acked rows.
pub struct Reservoir {
    k: usize,
    pub items: Vec<String>,
    seen: u64,
    next: u64,
    w: f64,
    rng: ChaCha8Rng,
}

impl Reservoir {
    pub fn new(k: usize, seed: u64) -> Self {
        Self {
            k,
            items: Vec::with_capacity(k),
            seen: 0,
            next: 0,
            w: 1.0,
            rng: ChaCha8Rng::seed_from_u64(seed),
        }
    }

    fn u(&mut self) -> f64 {
        self.rng.random_range(f64::MIN_POSITIVE..1.0)
    }

    fn skip(&mut self) {
        let u = self.u();
        self.next += (u.ln() / (1.0 - self.w).ln()).floor() as u64 + 1;
    }

    /// Offer `n` consecutive rows; `get(i)` materializes row `i` only if it is selected.
    pub fn offer(&mut self, n: usize, mut get: impl FnMut(usize) -> String) {
        if self.k == 0 {
            return;
        }
        let base = self.seen;
        let end = base + n as u64;
        while self.items.len() < self.k && self.seen < end {
            self.items.push(get((self.seen - base) as usize));
            self.seen += 1;
            if self.items.len() == self.k {
                let u = self.u();
                self.w = (u.ln() / self.k as f64).exp();
                self.next = self.seen - 1;
                self.skip();
            }
        }
        while self.items.len() == self.k && self.next < end {
            let slot = self.rng.random_range(0..self.k);
            self.items[slot] = get((self.next - base) as usize);
            let u = self.u();
            self.w *= (u.ln() / self.k as f64).exp();
            self.skip();
        }
        self.seen = end;
    }
}

#[derive(Default)]
struct Stats {
    timeline: Vec<TimelinePoint>,
    errors: BTreeMap<String, u64>,
    error_samples: Vec<String>,
    rows_acked: u64,
    rows_failed: u64,
    batches_acked: u64,
    batches_failed: u64,
    bytes_acked: u64,
    bytes_attempted: u64,
    ts_min: Option<i64>,
    ts_max: Option<i64>,
    ts_min_att: Option<i64>,
    ts_max_att: Option<i64>,
    max_pass: u64,
}

impl Stats {
    fn bucket(&mut self, sec: u64) -> &mut TimelinePoint {
        while self.timeline.len() as u64 <= sec {
            let t = self.timeline.len() as u64;
            self.timeline.push(TimelinePoint {
                t,
                ..Default::default()
            });
        }
        &mut self.timeline[sec as usize]
    }
}

struct Shared {
    pool: Arc<Pool>,
    seq: AtomicU64,
    rows_reserved: AtomicU64,
    rows_sent: AtomicU64,
    rows_limit: Option<u64>,
    clock: std::sync::Mutex<TsClock>,
    pacer: Option<AsyncMutex<Pacer>>,
    start: Instant,
    deadline: Option<Instant>,
    stop: AtomicBool,
    stats: std::sync::Mutex<Stats>,
    reservoir: std::sync::Mutex<Reservoir>,
}

fn min_opt(a: Option<i64>, b: i64) -> Option<i64> {
    Some(a.map_or(b, |a| a.min(b)))
}
fn max_opt(a: Option<i64>, b: i64) -> Option<i64> {
    Some(a.map_or(b, |a| a.max(b)))
}

async fn worker(sh: Arc<Shared>, mut sink: Sink) -> Histogram<u64> {
    let mut hist = Histogram::<u64>::new_with_bounds(1, 3_600_000_000, 3).expect("hist bounds");
    let nb = sh.pool.batches.len() as u64;
    loop {
        if sh.stop.load(Ordering::Relaxed) {
            break;
        }
        if let Some(d) = sh.deadline {
            if Instant::now() >= d {
                break;
            }
        }
        let seq = sh.seq.fetch_add(1, Ordering::Relaxed);
        let src_full = &sh.pool.batches[(seq % nb) as usize];
        let pass = seq / nb;
        let mut n = src_full.num_rows();
        if let Some(limit) = sh.rows_limit {
            let prev = sh.rows_reserved.fetch_add(n as u64, Ordering::Relaxed);
            if prev >= limit {
                break;
            }
            n = n.min((limit - prev) as usize);
        }
        if let Some(p) = &sh.pacer {
            let slot = p.lock().await.reserve(n);
            if let Some(d) = sh.deadline {
                if slot >= d {
                    break;
                }
            }
            tokio::time::sleep_until(slot.into()).await;
        }
        let (start, step) = sh.clock.lock().unwrap().reserve_at(n, wall_ns());
        let src = if n < src_full.num_rows() {
            src_full.slice(0, n)
        } else {
            src_full.clone()
        };
        let rw = rewrite(&sh.pool, &src, pass, start, step);
        let batch = rw.batch.clone();
        sh.rows_sent.fetch_add(n as u64, Ordering::Relaxed);

        let t0 = Instant::now();
        let res = sink.send(batch).await;
        let lat = t0.elapsed();
        let sec = sh.start.elapsed().as_secs();

        let failed = {
            let mut st = sh.stats.lock().unwrap();
            st.ts_min_att = min_opt(st.ts_min_att, rw.ts_first);
            st.ts_max_att = max_opt(st.ts_max_att, rw.ts_last);
            st.max_pass = st.max_pass.max(pass);
            match res {
                Ok(ok) => {
                    hist.saturating_record(lat.as_micros().max(1) as u64);
                    st.rows_acked += n as u64;
                    st.batches_acked += 1;
                    st.bytes_acked += ok.bytes;
                    st.bytes_attempted += ok.bytes;
                    st.ts_min = min_opt(st.ts_min, rw.ts_first);
                    st.ts_max = max_opt(st.ts_max, rw.ts_last);
                    let b = st.bucket(sec);
                    b.rows_acked += n as u64;
                    b.batches_acked += 1;
                    drop(st);
                    let trace_idx = sh.pool.trace_idx;
                    sh.reservoir
                        .lock()
                        .unwrap()
                        .offer(n, |i| trace_id_at(&rw, trace_idx, i));
                    false
                }
                Err(e) => {
                    st.rows_failed += n as u64;
                    st.batches_failed += 1;
                    *st.errors.entry(e.kind.clone()).or_default() += 1;
                    if st.error_samples.len() < 10 {
                        let mut m = e.msg.clone();
                        m.truncate(500);
                        st.error_samples.push(format!("[{}] {}", e.kind, m));
                    }
                    st.bucket(sec).errors += 1;
                    true
                }
            }
        };
        if failed {
            // Back off a little so a dead engine doesn't turn into a hot loop.
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
    hist
}

fn rusage() -> (f64, f64) {
    // SAFETY: getrusage writes into a zeroed struct we own.
    unsafe {
        let mut ru: libc::rusage = std::mem::zeroed();
        libc::getrusage(libc::RUSAGE_SELF, &mut ru);
        let tv = |t: libc::timeval| t.tv_sec as f64 + t.tv_usec as f64 / 1e6;
        (tv(ru.ru_utime), tv(ru.ru_stime))
    }
}

pub async fn run_load(args: LoadArgs, ep: &Endpoints) -> Result<LoadMeta> {
    let t_load = Instant::now();
    let pool = Arc::new(Pool::load(&args.pool_path, args.batch_rows)?);
    eprintln!(
        "pool: {} rows in {} batches of ≤{} (decoded in {:.1}s)",
        pool.rows,
        pool.batches.len(),
        args.batch_rows,
        t_load.elapsed().as_secs_f64()
    );
    let opts = ipc_options(args.ipc_compression)?;

    let mut sinks = Vec::with_capacity(args.concurrency);
    let ch_http = if args.target == Target::Clickhouse {
        Some(crate::targets::clickhouse::http_client(ep, args.concurrency)?)
    } else {
        None
    };
    let es_http = if args.target == Target::Elasticsearch {
        Some(crate::targets::elasticsearch::http_client(ep, args.concurrency)?)
    } else {
        None
    };
    for _ in 0..args.concurrency {
        sinks.push(match args.target {
            Target::Quiver => Sink::Quiver(crate::targets::quiver::QuiverSink::connect(ep, opts.clone()).await?),
            Target::Clickhouse => Sink::Clickhouse(crate::targets::clickhouse::ChSink::new(
                ch_http.clone().unwrap(),
                ep,
                opts.clone(),
            )),
            Target::Elasticsearch => Sink::Elasticsearch(crate::targets::elasticsearch::EsSink::new(
                es_http.clone().unwrap(),
                ep,
            )),
            Target::Null => Sink::Null(NullSink::new(args.null_encode, opts.clone())),
        });
    }

    let started_at = chrono::Utc::now();
    let (u0, s0) = rusage();
    let start = Instant::now();
    let sh = Arc::new(Shared {
        pool: pool.clone(),
        seq: AtomicU64::new(0),
        rows_reserved: AtomicU64::new(0),
        rows_sent: AtomicU64::new(0),
        rows_limit: args.rows,
        clock: std::sync::Mutex::new(TsClock::new(wall_ns())),
        pacer: (args.rate > 0).then(|| {
            AsyncMutex::new(Pacer {
                tat: start,
                secs_per_row: 1.0 / args.rate as f64,
            })
        }),
        start,
        deadline: args.duration.map(|d| start + d),
        stop: AtomicBool::new(false),
        stats: std::sync::Mutex::new(Stats::default()),
        reservoir: std::sync::Mutex::new(Reservoir::new(args.sample_size, 0x9e37_79b9)),
    });

    // Ctrl-C: stop scheduling, let in-flight sends finish, still write the meta.
    {
        let sh = sh.clone();
        tokio::spawn(async move {
            if tokio::signal::ctrl_c().await.is_ok() {
                eprintln!("interrupt: stopping after in-flight sends");
                sh.stop.store(true, Ordering::Relaxed);
            }
        });
    }
    // Progress.
    let progress = {
        let sh = sh.clone();
        let every = args.progress_secs;
        tokio::spawn(async move {
            if every == 0 {
                return;
            }
            let mut last = (0u64, Instant::now());
            loop {
                tokio::time::sleep(Duration::from_secs(every)).await;
                let (acked, errs) = {
                    let st = sh.stats.lock().unwrap();
                    (st.rows_acked, st.batches_failed)
                };
                let now = Instant::now();
                let rate = (acked - last.0) as f64 / (now - last.1).as_secs_f64();
                last = (acked, now);
                eprintln!(
                    "  t={:>5.0}s acked={} ({:.0} rows/s) errors={}",
                    sh.start.elapsed().as_secs_f64(),
                    acked,
                    rate,
                    errs
                );
            }
        })
    };

    let handles: Vec<_> = sinks.into_iter().map(|s| tokio::spawn(worker(sh.clone(), s))).collect();
    let mut hist = Histogram::<u64>::new_with_bounds(1, 3_600_000_000, 3)?;
    for h in handles {
        hist.add(h.await?)?;
    }
    progress.abort();
    let wall = start.elapsed().as_secs_f64();
    let (u1, s1) = rusage();
    let ended_at = chrono::Utc::now();

    let st = std::mem::take(&mut *sh.stats.lock().unwrap());
    let rows_sent = sh.rows_sent.load(Ordering::Relaxed);
    let mut sample = std::mem::take(&mut sh.reservoir.lock().unwrap().items);
    sample.sort();
    sample.dedup();

    // Per-second rate stats over full seconds (drop first and last bucket).
    let mut per_s: Vec<f64> = st.timeline.iter().map(|p| p.rows_acked as f64).collect();
    if per_s.len() > 2 {
        per_s = per_s[1..per_s.len() - 1].to_vec();
    }
    let mut sorted = per_s.clone();
    sorted.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let rate = RateSummary {
        overall: st.rows_acked as f64 / wall.max(1e-9),
        mean: if per_s.is_empty() {
            0.0
        } else {
            per_s.iter().sum::<f64>() / per_s.len() as f64
        },
        min: sorted.first().copied().unwrap_or(0.0),
        p50: sorted.get(sorted.len() / 2).copied().unwrap_or(0.0),
        max: sorted.last().copied().unwrap_or(0.0),
    };
    let cpu = (u1 - u0) + (s1 - s0);

    Ok(LoadMeta {
        kind: "load".into(),
        target: args.target.name().into(),
        pool: args.pool_path.clone(),
        pool_rows: pool.rows,
        started_at: started_at.to_rfc3339(),
        ended_at: ended_at.to_rfc3339(),
        wall_s: wall,
        config: LoadConfig {
            rate: args.rate,
            duration_s: args.duration.map(|d| d.as_secs_f64()),
            rows_limit: args.rows,
            concurrency: args.concurrency,
            batch_rows: args.batch_rows,
            threads: args.threads,
            ipc_compression: format!("{:?}", args.ipc_compression).to_lowercase(),
            null_encode: (args.target == Target::Null).then(|| format!("{:?}", args.null_encode).to_lowercase()),
        },
        rows_sent,
        rows_acked: st.rows_acked,
        rows_failed: st.rows_failed,
        batches_acked: st.batches_acked,
        batches_failed: st.batches_failed,
        bytes_acked: st.bytes_acked,
        bytes_attempted: st.bytes_attempted,
        passes: if rows_sent > 0 { st.max_pass + 1 } else { 0 },
        ts_min_ns: st.ts_min,
        ts_max_ns: st.ts_max,
        ts_min_attempted_ns: st.ts_min_att,
        ts_max_attempted_ns: st.ts_max_att,
        errors: st.errors,
        error_samples: st.error_samples,
        ack_latency: LatencySummary::from_hist_us(&hist),
        acked_rows_per_s: rate,
        loader_cpu: LoaderCpu {
            user_s: u1 - u0,
            sys_s: s1 - s0,
            cores_avg: cpu / wall.max(1e-9),
            rows_per_cpu_s: rows_sent as f64 / cpu.max(1e-9),
        },
        timeline: st.timeline,
        query_params: QueryParams {
            service: pool.query_service(),
            host: pool.query_host(),
        },
        trace_id_sample: sample,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    #[test]
    fn clock_is_monotonic_and_tracks_wall() {
        let mut c = TsClock::new(1_000);
        let (s1, st1) = c.reserve_at(100, 1_000_000);
        assert_eq!(s1, 1_000);
        let last1 = s1 + st1 * 99;
        assert!(last1 <= 1_000_000);
        // Burst of reservations at the same wall time: still strictly increasing, 1 ns/row.
        let (s2, st2) = c.reserve_at(100, 1_000_000);
        assert!(s2 > last1 && st2 >= 1);
        let (s3, _) = c.reserve_at(100, 1_000_000);
        assert!(s3 > s2 + st2 * 99);
        // Wall clock moves on: spread over the gap.
        let (s4, st4) = c.reserve_at(10, 2_000_000);
        assert!(s4 >= s3 && st4 > 50_000);
    }

    #[test]
    fn reservoir_is_roughly_uniform() {
        let k = 1000;
        let mut r = Reservoir::new(k, 1);
        let total = 200_000usize;
        let mut off = 0;
        while off < total {
            let n = 5000;
            let o = off;
            r.offer(n, |i| (o + i).to_string());
            off += n;
        }
        assert_eq!(r.items.len(), k);
        let mut deciles: HashMap<usize, usize> = HashMap::new();
        for it in &r.items {
            *deciles.entry(it.parse::<usize>().unwrap() * 10 / total).or_default() += 1;
        }
        for d in 0..10 {
            let c = *deciles.get(&d).unwrap_or(&0);
            assert!((60..=140).contains(&c), "decile {d}: {c}");
        }
    }

    #[test]
    fn reservoir_small_stream_keeps_all() {
        let mut r = Reservoir::new(10, 1);
        r.offer(4, |i| i.to_string());
        r.offer(3, |i| (i + 4).to_string());
        assert_eq!(r.items.len(), 7);
    }
}
