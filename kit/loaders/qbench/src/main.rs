//! qbench — load generator / query runner for the Quiver-vs-ClickHouse benchmark.
//! Contract: ../SPEC.md.

mod datagen;
mod gate;
mod load;
mod meta;
mod pool;
mod queries;
mod runner;
mod schema;
mod targets;

use std::time::Duration;

use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};

use targets::null::NullEncode;
use targets::{Endpoints, IpcCompression, Target};

#[derive(Parser)]
#[command(
    name = "qbench",
    version,
    about = "Quiver vs ClickHouse vs Elasticsearch benchmark driver (see bench/SPEC.md)"
)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Generate a deterministic pool as an Arrow IPC file (zstd-compressed batches).
    Gen {
        #[arg(long)]
        rows: u64,
        #[arg(long, default_value_t = 42)]
        seed: u64,
        /// Pool file path (Arrow IPC file).
        #[arg(long)]
        out: String,
        #[arg(long, default_value_t = 50_000)]
        batch_rows: usize,
        /// Generator threads (output is identical for any value).
        #[arg(long)]
        threads: Option<usize>,
        /// Write the summary JSON here.
        #[arg(long)]
        summary: Option<String>,
    },
    /// Create the `logs` table (idempotent); `--drop` recreates it.
    Setup {
        #[arg(long, value_enum)]
        target: Target,
        /// ClickHouse storage policy.
        #[arg(long, default_value = "s3_only", value_parser = ["s3_only", "s3_cached", "default"])]
        policy: String,
        #[arg(long)]
        drop: bool,
        /// Wait up to this long for the engine to answer its health check first.
        #[arg(long, default_value_t = 60)]
        wait_secs: u64,
        #[command(flatten)]
        ep: Endpoints,
        #[arg(long)]
        out: Option<String>,
    },
    /// Replay the pool against an engine and write the load meta JSON.
    Load {
        #[arg(long, value_enum)]
        target: Target,
        #[arg(long)]
        pool: String,
        /// Offered rows/s across all workers; 0 = as fast as possible.
        #[arg(long, default_value_t = 0)]
        rate: u64,
        /// Send phase length, e.g. 30s, 10m, 1h (plain number = seconds).
        #[arg(long, value_parser = parse_duration)]
        duration: Option<Duration>,
        /// Stop after exactly this many rows were sent (alternative/extra stop condition).
        #[arg(long)]
        rows: Option<u64>,
        #[arg(long, default_value_t = 4)]
        concurrency: usize,
        #[arg(long, default_value_t = 50_000)]
        batch_rows: usize,
        /// Tokio worker threads (default: min(concurrency, CPUs)).
        #[arg(long)]
        threads: Option<usize>,
        /// Arrow IPC body compression on the ingest wire (Quiver / ClickHouse; Elasticsearch
        /// ingests NDJSON and ignores it).
        #[arg(long, value_enum, default_value = "none")]
        ipc_compression: IpcCompression,
        /// For --target null: which encode to perform per batch.
        #[arg(long, value_enum, default_value = "flight")]
        null_encode: NullEncode,
        /// trace_id reservoir size.
        #[arg(long, default_value_t = 1000)]
        sample: usize,
        /// Progress line interval on stderr (0 = off).
        #[arg(long, default_value_t = 5)]
        progress_secs: u64,
        #[command(flatten)]
        ep: Endpoints,
        /// Load meta JSON (input to `query` / `verify`).
        #[arg(long)]
        out: Option<String>,
    },
    /// Run a query suite against what `load` wrote.
    Query {
        #[arg(long, value_enum)]
        target: Target,
        #[arg(long, default_value = "default")]
        suite: String,
        /// Load meta JSON from `load --out`.
        #[arg(long)]
        meta: String,
        #[arg(long, default_value_t = 10)]
        iterations: usize,
        #[arg(long, default_value_t = 2)]
        warmup: usize,
        /// Tag the run as cold (the orchestrator restarts the engine; qbench restarts nothing).
        #[arg(long)]
        cold: bool,
        /// Free-form tag stored in the output.
        #[arg(long)]
        tag: Option<String>,
        /// Only these query ids (comma separated), e.g. Q1,Q3.
        #[arg(long, value_delimiter = ',')]
        only: Option<Vec<String>>,
        /// ClickHouse `output_format_arrow_compression_method` (Quiver's FLIGHT_COMPRESSION
        /// defaults to zstd, so zstd keeps both result streams alike).
        #[arg(long, default_value = "zstd", value_parser = ["zstd", "lz4_frame", "none"])]
        ch_output_compression: String,
        #[command(flatten)]
        ep: Endpoints,
        #[arg(long)]
        out: Option<String>,
    },
    /// Answer check: load a fixed-timestamp dataset, run the suite, compare every answer with
    /// the truth computed from the generated rows. Exit code 1 if any answer differs.
    Gate {
        #[arg(long, value_enum)]
        target: Target,
        #[arg(long, default_value_t = 200_000)]
        rows: usize,
        #[arg(long, default_value_t = 42)]
        seed: u64,
        /// First timestamp, unix ns (default 2026-01-01T00:00:00Z).
        #[arg(long, default_value_t = 1_767_225_600_000_000_000)]
        start_ns: i64,
        /// Span the rows are spread over, seconds.
        #[arg(long, default_value_t = 900)]
        span_secs: i64,
        #[arg(long, default_value_t = 5_000)]
        batch_rows: usize,
        /// Wait up to this long for every row to become visible.
        #[arg(long, default_value_t = 120)]
        wait_secs: u64,
        /// Kit self-test: alter the newest batch before sending, so the gate must fail.
        #[arg(long)]
        tamper: bool,
        #[command(flatten)]
        ep: Endpoints,
        #[arg(long)]
        out: Option<String>,
    },
    /// Check count(*) and min/max(ts) against what `load` acked.
    Verify {
        #[arg(long, value_enum)]
        target: Target,
        #[arg(long)]
        meta: String,
        /// Re-check every 2 s for up to this long until the numbers match.
        #[arg(long, default_value_t = 30)]
        wait_secs: u64,
        #[command(flatten)]
        ep: Endpoints,
        #[arg(long)]
        out: Option<String>,
    },
}

fn trunc(s: &str) -> String {
    if s.len() > 300 { format!("{}…", &s[..s.char_indices().nth(300).map(|(i, _)| i).unwrap_or(s.len())]) } else { s.to_string() }
}

fn parse_duration(s: &str) -> Result<Duration, String> {
    let s = s.trim();
    let (num, mult) = if let Some(n) = s.strip_suffix("ms") {
        (n, 0.001)
    } else if let Some(n) = s.strip_suffix('s') {
        (n, 1.0)
    } else if let Some(n) = s.strip_suffix('m') {
        (n, 60.0)
    } else if let Some(n) = s.strip_suffix('h') {
        (n, 3600.0)
    } else {
        (s, 1.0)
    };
    let v: f64 = num
        .trim()
        .parse()
        .map_err(|_| format!("bad duration {s:?} (e.g. 30s, 10m)"))?;
    if !(v >= 0.0) {
        return Err(format!("bad duration {s:?}"));
    }
    Ok(Duration::from_secs_f64(v * mult))
}

fn runtime(threads: usize) -> Result<tokio::runtime::Runtime> {
    Ok(tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads.max(1))
        .enable_all()
        .build()?)
}

fn cpus() -> usize {
    std::thread::available_parallelism().map(|n| n.get()).unwrap_or(2)
}

fn emit(out: &Option<String>, v: &impl serde::Serialize) -> Result<()> {
    if let Some(p) = out {
        meta::write_json(p, v)?;
    }
    Ok(())
}

async fn wait_healthy(target: Target, ep: &Endpoints, wait: Duration) -> Result<()> {
    let start = std::time::Instant::now();
    loop {
        let ok = match target {
            Target::Quiver => targets::quiver::healthy(ep).await,
            Target::Clickhouse => targets::clickhouse::healthy(ep).await,
            Target::Elasticsearch => targets::elasticsearch::healthy(ep).await,
            Target::Null => true,
        };
        if ok {
            return Ok(());
        }
        if start.elapsed() >= wait {
            bail!("{} not healthy after {:?}", target.name(), wait);
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.cmd {
        Cmd::Gen {
            rows,
            seed,
            out,
            batch_rows,
            threads,
            summary,
        } => {
            if batch_rows == 0 || rows == 0 {
                bail!("--rows and --batch-rows must be > 0");
            }
            let s = datagen::run_gen(rows, seed, batch_rows, &out, threads.unwrap_or_else(cpus))?;
            println!(
                "gen rows={} batches={} seed={} raw={:.1} B/row (arrow {:.1} B/row) file={} ({:.1} B/row, {:.2}x) in {:.1}s -> {}",
                s.rows,
                s.batches,
                s.seed,
                s.raw_bytes_per_row,
                s.arrow_bytes_per_row,
                s.file_bytes,
                s.file_bytes_per_row,
                s.raw_bytes_per_row / s.file_bytes_per_row.max(1e-9),
                s.elapsed_s,
                s.out
            );
            emit(&summary, &s)?;
        }
        Cmd::Setup {
            target,
            policy,
            drop,
            wait_secs,
            ep,
            out,
        } => {
            let rt = runtime(2)?;
            let v = rt.block_on(async {
                wait_healthy(target, &ep, Duration::from_secs(wait_secs)).await?;
                match target {
                    Target::Quiver => targets::quiver::setup(&ep, drop).await,
                    Target::Clickhouse => targets::clickhouse::setup(&ep, drop, &policy).await,
                    Target::Elasticsearch => targets::elasticsearch::setup(&ep, drop).await,
                    Target::Null => Ok(serde_json::json!({"note": "null target has no table"})),
                }
            })?;
            let v = serde_json::json!({"kind": "setup", "target": target.name(), "drop": drop, "result": v});
            println!(
                "setup target={} drop={} created={} {}",
                target.name(),
                drop,
                v["result"]["created"],
                match target {
                    Target::Clickhouse => format!("policy={}", v["result"]["storage_policy"]),
                    Target::Elasticsearch => format!(
                        "version={} license={} index_mode={} source_mode={}",
                        v["result"]["elasticsearch_version"],
                        v["result"]["license_type"],
                        v["result"]["index_mode"],
                        v["result"]["source_mode"]
                    ),
                    _ => String::new(),
                }
            );
            emit(&out, &v)?;
        }
        Cmd::Load {
            target,
            pool,
            rate,
            duration,
            rows,
            concurrency,
            batch_rows,
            threads,
            ipc_compression,
            null_encode,
            sample,
            progress_secs,
            ep,
            out,
        } => {
            if duration.is_none() && rows.is_none() {
                bail!("give --duration and/or --rows");
            }
            if concurrency == 0 || batch_rows == 0 {
                bail!("--concurrency and --batch-rows must be > 0");
            }
            let threads = threads.unwrap_or_else(|| concurrency.min(cpus()));
            let rt = runtime(threads)?;
            let args = load::LoadArgs {
                target,
                pool_path: pool,
                rate,
                duration,
                rows,
                concurrency,
                batch_rows,
                threads,
                ipc_compression,
                null_encode,
                sample_size: sample,
                progress_secs,
            };
            let m = rt.block_on(load::run_load(args, &ep))?;
            println!(
                "load target={} rows_acked={} ({:.0} rows/s, offered {}) batches={} failed={} bytes={:.1}MiB ack p50={:.1}ms p99={:.1}ms max={:.1}ms loader_cpu={:.2} cores ({:.0} rows/cpu-s) errors={:?}",
                m.target,
                m.rows_acked,
                m.acked_rows_per_s.overall,
                if m.config.rate == 0 {
                    "max".to_string()
                } else {
                    m.config.rate.to_string()
                },
                m.batches_acked,
                m.batches_failed,
                m.bytes_acked as f64 / (1 << 20) as f64,
                m.ack_latency.p50_ms,
                m.ack_latency.p99_ms,
                m.ack_latency.max_ms,
                m.loader_cpu.cores_avg,
                m.loader_cpu.rows_per_cpu_s,
                m.errors
            );
            for e in m.error_samples.iter().take(3) {
                eprintln!("  error sample: {e}");
            }
            emit(&out, &m)?;
        }
        Cmd::Query {
            target,
            suite,
            meta,
            iterations,
            warmup,
            cold,
            tag,
            only,
            ch_output_compression,
            ep,
            out,
        } => {
            let m = meta::read_meta(&meta)?;
            let rt = runtime(2)?;
            let args = runner::QueryArgs {
                target,
                suite,
                meta_path: meta,
                iterations,
                warmup,
                cold,
                tag,
                only,
                ch_output_compression,
            };
            let r = rt.block_on(runner::run_query(args, &m, &ep))?;
            let parts: Vec<String> = r
                .queries
                .iter()
                .map(|q| {
                    format!(
                        "{}={:.1}/{:.1}ms({}r{})",
                        q.id,
                        q.latency_ms.p50,
                        q.latency_ms.p95,
                        q.rows_first.unwrap_or(0),
                        if q.errors > 0 {
                            format!(",{}err", q.errors)
                        } else {
                            String::new()
                        }
                    )
                })
                .collect();
            println!(
                "query target={} {}iters={} warmup={} p50/p95: {}",
                r.target,
                if r.cold { "cold " } else { "" },
                r.iterations,
                r.warmup,
                parts.join(" ")
            );
            emit(&out, &r)?;
        }
        Cmd::Gate {
            target,
            rows,
            seed,
            start_ns,
            span_secs,
            batch_rows,
            wait_secs,
            tamper,
            ep,
            out,
        } => {
            let rt = runtime(2)?;
            let args = gate::GateArgs {
                target,
                rows,
                seed,
                start_ns,
                span_ns: span_secs * 1_000_000_000,
                batch_rows,
                wait_secs,
                tamper,
            };
            let r = rt.block_on(gate::run_gate(args, &ep)).context("gate")?;
            for c in &r.queries {
                eprintln!("gate {} {}: {}", r.target, c.id, if c.passed { "ok" } else { "WRONG ANSWER" });
                if !c.passed {
                    eprintln!("  expected {}\n  got      {}", trunc(&c.expected), trunc(&c.got));
                }
            }
            let text = serde_json::to_string_pretty(&r)?;
            match out {
                Some(p) => std::fs::write(&p, text + "\n").with_context(|| format!("write {p}"))?,
                None => println!("{text}"),
            }
            println!("gate target={} rows={} {}", r.target, r.rows, if r.passed { "PASSED" } else { "FAILED" });
            if !r.passed {
                std::process::exit(1);
            }
        }
        Cmd::Verify {
            target,
            meta,
            wait_secs,
            ep,
            out,
        } => {
            let m = meta::read_meta(&meta)?;
            let rt = runtime(2)?;
            let r = rt
                .block_on(runner::run_verify(
                    target,
                    &meta,
                    &m,
                    &ep,
                    Duration::from_secs(wait_secs),
                ))
                .context("verify")?;
            let o = r.observed.as_ref();
            println!(
                "verify target={} {} rows observed={} acked={} ts_min {} ts_max {} (attempts={}, {:.1}s)",
                r.target,
                if r.ok { "OK" } else { "MISMATCH" },
                o.map(|o| o.rows.to_string()).unwrap_or("-".into()),
                r.expected.rows,
                if o.map(|o| o.ts_min_ns) == Some(r.expected.ts_min_ns) {
                    "ok"
                } else {
                    "DIFF"
                },
                if o.map(|o| o.ts_max_ns) == Some(r.expected.ts_max_ns) {
                    "ok"
                } else {
                    "DIFF"
                },
                r.attempts,
                r.elapsed_s
            );
            for mm in &r.mismatches {
                eprintln!("  mismatch: {mm}");
            }
            if let Some(n) = &r.note {
                eprintln!("  note: {n}");
            }
            emit(&out, &r)?;
            if !r.ok {
                std::process::exit(2);
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durations() {
        assert_eq!(parse_duration("30s").unwrap(), Duration::from_secs(30));
        assert_eq!(parse_duration("10m").unwrap(), Duration::from_secs(600));
        assert_eq!(parse_duration("90").unwrap(), Duration::from_secs(90));
        assert_eq!(parse_duration("1.5m").unwrap(), Duration::from_secs(90));
        assert_eq!(parse_duration("250ms").unwrap(), Duration::from_millis(250));
        assert!(parse_duration("abc").is_err());
    }
}
