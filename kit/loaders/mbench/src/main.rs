//! mbench — load generator / agent query runner for the Quiver vs VictoriaMetrics vs
//! InfluxDB 2 metrics benchmark. Contract: ../PLAN.md.

mod load;
mod model;
mod oracle;
mod query;
mod sink;

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};

use model::{Model, ModelArgs};
use sink::{Endpoints, Target};

#[derive(Parser)]
#[command(name = "mbench", version, about = "Quiver vs VictoriaMetrics vs InfluxDB metrics benchmark driver (see bench/metrics/PLAN.md)")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Create the Quiver `metrics` table / check the other engines are ready.
    Setup {
        #[arg(long, value_enum)]
        target: Target,
        #[arg(long)]
        drop: bool,
        /// Quiver clustering key (comma-separated).
        #[arg(long, env = "QUIVER_CLUSTERING", default_value = "metric_name", value_delimiter = ',')]
        quiver_clustering: Vec<String>,
        /// Wait up to this long for the engine to answer first.
        #[arg(long, default_value_t = 60)]
        wait_secs: u64,
        #[command(flatten)]
        ep: Endpoints,
        #[arg(long)]
        out: Option<String>,
    },
    /// Write history: every scrape in [end - duration, end), as fast as the engine accepts.
    Backfill {
        #[arg(long, value_enum)]
        target: Target,
        #[command(flatten)]
        model: ModelArgs,
        /// History length, e.g. 30m, 2h (lengthened to `--min-scrapes` intervals if shorter).
        #[arg(long, value_parser = parse_duration)]
        duration: Duration,
        /// Every series gets at least this many samples (so all of them exist in the engine).
        #[arg(long, default_value_t = 2)]
        min_scrapes: i64,
        /// Window end (unix ms); default: now.
        #[arg(long)]
        end_ms: Option<i64>,
        #[command(flatten)]
        w: WriteArgs,
        #[command(flatten)]
        ep: Endpoints,
        #[arg(long)]
        out: Option<String>,
    },
    /// Write at the real scrape rate for `duration`, starting at `from_ms` (catching up first).
    Live {
        #[arg(long, value_enum)]
        target: Target,
        #[command(flatten)]
        model: ModelArgs,
        #[arg(long, value_parser = parse_duration)]
        duration: Duration,
        /// Window start (unix ms); default: now. Use the backfill end to leave no gap.
        #[arg(long)]
        from_ms: Option<i64>,
        /// Flush a partial request after this long (ms).
        #[arg(long, default_value_t = 1000)]
        flush_ms: i64,
        #[command(flatten)]
        w: WriteArgs,
        #[command(flatten)]
        ep: Endpoints,
        #[arg(long)]
        out: Option<String>,
    },
    /// Run the agent query suite: idle (fixed iterations) or live (for --duration).
    Query {
        #[arg(long, value_enum)]
        target: Target,
        #[command(flatten)]
        model: ModelArgs,
        /// Anchor (unix ms) for every query; default: now at each query.
        #[arg(long)]
        anchor_ms: Option<i64>,
        #[arg(long, default_value_t = 20)]
        iterations: usize,
        #[arg(long, default_value_t = 2)]
        warmup: usize,
        /// Live mode: run concurrently with ingest for this long.
        #[arg(long, value_parser = parse_duration)]
        duration: Option<Duration>,
        /// Concurrent agents (live mode).
        #[arg(long, default_value_t = 1)]
        agents: usize,
        /// Only these query ids (comma-separated, e.g. A1,A4).
        #[arg(long, env = "QUERY_ONLY", value_delimiter = ',')]
        only: Option<Vec<String>>,
        #[arg(long, default_value_t = 7)]
        query_seed: u64,
        #[command(flatten)]
        q: QuiverQueryArgs,
        #[command(flatten)]
        ep: Endpoints,
        #[arg(long)]
        out: Option<String>,
    },
    /// Answers at a fixed anchor (for compare.py) and the exact sample-count check.
    Verify {
        #[arg(long, value_enum)]
        target: Target,
        #[command(flatten)]
        model: ModelArgs,
        #[arg(long)]
        anchor_ms: i64,
        /// Where the written data starts (unix ms); the count check expects samples from there.
        #[arg(long)]
        data_from_ms: Option<i64>,
        /// Only the exact sample-count check (ingest-only runs).
        #[arg(long)]
        count_only: bool,
        /// Only these query ids (comma-separated).
        #[arg(long, env = "QUERY_ONLY", value_delimiter = ',')]
        only: Option<Vec<String>>,
        #[arg(long, default_value_t = 5)]
        picks: usize,
        #[arg(long, default_value_t = 7)]
        query_seed: u64,
        #[command(flatten)]
        q: QuiverQueryArgs,
        #[command(flatten)]
        ep: Endpoints,
        #[arg(long)]
        out: Option<String>,
    },
}

#[derive(clap::Args)]
struct WriteArgs {
    /// Concurrent writers (= requests in flight).
    #[arg(long, default_value_t = 4)]
    concurrency: usize,
    /// Samples per request; default per target (Quiver 50k, VictoriaMetrics 10k, InfluxDB 5k lines).
    #[arg(long)]
    batch: Option<usize>,
    #[arg(long, default_value_t = 5)]
    progress_secs: u64,
}

#[derive(clap::Args)]
struct QuiverQueryArgs {
    /// Quiver PromQL `dict_cast` (unset = Quiver's default, on).
    #[arg(long, env = "QUIVER_DICT_CAST")]
    quiver_dict_cast: Option<bool>,
}

fn default_batch(t: Target) -> usize {
    match t {
        Target::Quiver => 50_000,
        Target::Victoriametrics => 10_000,
        Target::Influxdb => 5_000,
    }
}

fn parse_duration(s: &str) -> Result<Duration, String> {
    let s = s.trim();
    let (num, mult) = match s.chars().last() {
        Some('s') => (&s[..s.len() - 1], 1),
        Some('m') => (&s[..s.len() - 1], 60),
        Some('h') => (&s[..s.len() - 1], 3600),
        _ => (s, 1),
    };
    num.parse::<f64>().map(|n| Duration::from_secs_f64(n * mult as f64)).map_err(|e| format!("bad duration '{s}': {e}"))
}

fn emit(out: &Option<String>, v: &serde_json::Value) -> Result<()> {
    let text = serde_json::to_string_pretty(v)?;
    match out {
        Some(p) => std::fs::write(p, text + "\n").with_context(|| format!("write {p}")),
        None => {
            println!("{text}");
            Ok(())
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    match Cli::parse().cmd {
        Cmd::Setup { target, drop, quiver_clustering, wait_secs, ep, out } => {
            let deadline = std::time::Instant::now() + Duration::from_secs(wait_secs);
            let v = loop {
                match sink::setup(target, &ep, drop, &quiver_clustering).await {
                    Ok(v) => break v,
                    Err(e) if std::time::Instant::now() < deadline => {
                        eprintln!("setup: {e:#} (retrying)");
                        tokio::time::sleep(Duration::from_secs(2)).await;
                    }
                    Err(e) => bail!("setup failed: {e:#}"),
                }
            };
            emit(&out, &v)
        }
        Cmd::Backfill { target, model, duration, min_scrapes, end_ms, w, ep, out } => {
            let model = Arc::new(Model::new(model));
            let to = end_ms.unwrap_or_else(load::now_ms);
            let duration_ms = (duration.as_millis() as i64).max(min_scrapes * model.scrape_ms);
            let cfg = load::LoadCfg {
                target,
                mode: load::Mode::Backfill,
                from_ms: to - duration_ms,
                to_ms: to,
                concurrency: w.concurrency,
                batch: w.batch.unwrap_or(default_batch(target)),
                flush_ms: 0,
                progress_secs: w.progress_secs,
            };
            eprintln!("[backfill] {} pods, {} series, scrape {} ms, {}..{}", model.pods, model.active_series(), model.scrape_ms, cfg.from_ms, cfg.to_ms);
            emit(&out, &load::run(model, &ep, cfg).await?)
        }
        Cmd::Live { target, model, duration, from_ms, flush_ms, w, ep, out } => {
            let model = Arc::new(Model::new(model));
            let from = from_ms.unwrap_or_else(load::now_ms);
            let cfg = load::LoadCfg {
                target,
                mode: load::Mode::Live,
                from_ms: from,
                to_ms: load::now_ms().max(from) + duration.as_millis() as i64,
                concurrency: w.concurrency,
                batch: w.batch.unwrap_or(default_batch(target)),
                flush_ms,
                progress_secs: w.progress_secs,
            };
            eprintln!("[live] {} pods, {} series, scrape {} ms, {:.0} samples/s", model.pods, model.active_series(), model.scrape_ms, model.samples_per_s());
            emit(&out, &load::run(model, &ep, cfg).await?)
        }
        Cmd::Query { target, model, anchor_ms, iterations, warmup, duration, agents, only, query_seed, q, ep, out } => {
            let model = Arc::new(Model::new(model));
            let client = Arc::new(query::Client::new(target, &ep, q.quiver_dict_cast)?);
            let cfg = query::RunCfg { target, anchor_ms, iterations, warmup, duration, agents, seed: query_seed, only };
            emit(&out, &query::run(model, client, cfg).await?)
        }
        Cmd::Verify { target, model, anchor_ms, data_from_ms, count_only, only, picks, query_seed, q, ep, out } => {
            let model = Arc::new(Model::new(model));
            let client = Arc::new(query::Client::new(target, &ep, q.quiver_dict_cast)?);
            let v = query::verify(model, client, target, anchor_ms, data_from_ms, picks, query_seed, count_only, only).await?;
            eprintln!("[verify] count check ok = {}; truth per query = {}", v["count_check_ok"], v["truth_ok"]);
            emit(&out, &v)
        }
    }
}
