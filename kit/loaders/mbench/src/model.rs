//! Deterministic Kubernetes-style metric model (../PLAN.md "Data"): topology, series, values.
//!
//! Everything is a pure function of the seed, the pod slot, its generation and the timestamp,
//! so every engine receives identical samples and the query runner can recompute which pods
//! exist at any instant (and how many samples a series has in a window) without reading back.

use std::f64::consts::{PI, SQRT_2};

use clap::Args;
use serde::Serialize;

/// Default scrape interval (ms). Every pod is scraped once per interval at its own offset.
pub const DEFAULT_SCRAPE_MS: i64 = 15_000;
pub const SERIES_PER_POD: usize = 68;

pub const ROUTES: [&str; 4] = ["/api/orders", "/api/users", "/api/search", "/healthz"];
pub const STATUSES: [&str; 3] = ["200", "404", "500"];
pub const LE: [&str; 11] = ["0.005", "0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1", "2.5", "5", "+Inf"];
const LE_F: [f64; 11] = [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, f64::INFINITY];
const CONTAINERS: [&str; 2] = ["app", "sidecar"];
/// Latency spread (log-normal sigma) of every route.
const LAT_SIGMA: f64 = 0.7;
/// Counters of a pod that never restarts count from this instant (2023-11-14), minus a
/// per-pod jitter of up to a day.
const STEADY_START_MS: i64 = 1_700_000_000_000;

pub const M_CPU: &str = "container_cpu_usage_seconds_total";
pub const M_MEM: &str = "container_memory_working_set_bytes";
pub const M_REQ: &str = "http_requests_total";
pub const M_BUCKET: &str = "http_request_duration_seconds_bucket";
pub const M_SUM: &str = "http_request_duration_seconds_sum";
pub const M_COUNT: &str = "http_request_duration_seconds_count";

#[derive(Args, Clone, Debug, Serialize)]
pub struct ModelArgs {
    /// Active series (rounded up to whole pods of 68 series).
    #[arg(long, env = "SERIES", default_value_t = 50_000)]
    pub series: u64,
    #[arg(long, env = "SEED", default_value_t = 42)]
    pub seed: u64,
    /// Pods per service.
    #[arg(long, env = "REPLICAS", default_value_t = 8)]
    pub replicas: u32,
    #[arg(long, env = "SERVICES_PER_NS", default_value_t = 10)]
    pub services_per_ns: u32,
    #[arg(long, env = "CLUSTERS", default_value_t = 4)]
    pub clusters: u32,
    #[arg(long, env = "PODS_PER_NODE", default_value_t = 30)]
    pub pods_per_node: u32,
    /// Share of pods that restart under a new name per hour (0 = no churn).
    #[arg(long, env = "CHURN_PCT_PER_HOUR", default_value_t = 0.0)]
    pub churn_pct_per_hour: f64,
    /// Scrape interval (ms).
    #[arg(long, env = "SCRAPE_MS", default_value_t = DEFAULT_SCRAPE_MS)]
    pub scrape_ms: i64,
    /// Fixed total samples/s: sets the scrape interval to series / rate, so a ladder over
    /// `--series` changes only the cardinality, not the write load. Overrides `--scrape-ms`.
    #[arg(long, env = "SAMPLE_RATE")]
    pub sample_rate: Option<f64>,
}

pub struct Model {
    pub args: ModelArgs,
    pub pods: u32,
    /// Scrape interval in effect (ms).
    pub scrape_ms: i64,
    /// Pod lifetime under churn (ms); `None` = pods live forever.
    lifetime_ms: Option<i64>,
    nodes_per_cluster: u32,
}

/// One pod incarnation (slot + generation): its names and value parameters.
pub struct Pod {
    pub cluster: String,
    pub namespace: String,
    pub service: String,
    pub pod: String,
    pub node: String,
    /// Counters reset (count from zero) at this instant.
    pub(crate) start_ms: i64,
    pub(crate) cpu_rate: [f64; 2],
    mem_base: [f64; 2],
    mem_phase: f64,
    pub(crate) rps: [f64; 4],
    pub(crate) err_share: f64,
    /// Share of requests in each bucket (between the previous `le` and this one), per route.
    pub(crate) share: [[f64; 11]; 4],
    mean_latency: [f64; 4],
    hash: u64,
}

/// What one of the pod's 68 series is.
#[derive(Clone, Copy)]
pub enum Kind {
    Cpu(usize),
    Mem(usize),
    Req { route: usize, status: usize },
    Bucket { route: usize, le: usize },
    Sum(usize),
    Count(usize),
}

pub fn kind(k: usize) -> Kind {
    match k {
        0..2 => Kind::Cpu(k),
        2..4 => Kind::Mem(k - 2),
        4..16 => Kind::Req { route: (k - 4) / 3, status: (k - 4) % 3 },
        16..60 => Kind::Bucket { route: (k - 16) / 11, le: (k - 16) % 11 },
        60..64 => Kind::Sum(k - 60),
        64..68 => Kind::Count(k - 64),
        _ => unreachable!("series index {k} >= {SERIES_PER_POD}"),
    }
}

/// splitmix64 finaliser: the one hash everything is derived from.
pub fn mix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

fn h2(a: u64, b: u64) -> u64 {
    mix(a ^ mix(b))
}

/// Uniform in [0, 1).
fn unit(h: u64) -> f64 {
    (h >> 11) as f64 / (1u64 << 53) as f64
}

impl Model {
    pub fn new(args: ModelArgs) -> Self {
        let pods = args.series.div_ceil(SERIES_PER_POD as u64).max(1) as u32;
        let lifetime_ms = (args.churn_pct_per_hour > 0.0).then(|| (3_600_000.0 * 100.0 / args.churn_pct_per_hour) as i64);
        let per_cluster = pods.div_ceil(args.clusters.max(1));
        let nodes_per_cluster = per_cluster.div_ceil(args.pods_per_node.max(1)).max(1);
        let series = pods as f64 * SERIES_PER_POD as f64;
        let scrape_ms = match args.sample_rate {
            Some(r) if r > 0.0 => ((series * 1000.0 / r).round() as i64).max(1000),
            _ => args.scrape_ms.max(1000),
        };
        Self { args, pods, scrape_ms, lifetime_ms, nodes_per_cluster }
    }

    pub fn active_series(&self) -> u64 {
        self.pods as u64 * SERIES_PER_POD as u64
    }

    pub fn samples_per_s(&self) -> f64 {
        self.active_series() as f64 * 1000.0 / self.scrape_ms as f64
    }

    /// Distinct series that have samples in `[from, to)`: every pod incarnation alive in the
    /// window brings its own 68. Equals the active series without churn; grows without bound
    /// with it.
    pub fn distinct_series(&self, from_ms: i64, to_ms: i64) -> u64 {
        let incarnations: i64 = (0..self.pods).map(|s| self.generation(s, to_ms - 1) - self.generation(s, from_ms) + 1).sum();
        incarnations as u64 * SERIES_PER_POD as u64
    }

    /// Scrape offset of a slot inside the interval (ms). Never a whole second, so no sample
    /// lands exactly on a query boundary (anchors are whole seconds).
    pub fn offset_ms(&self, slot: u32) -> i64 {
        let o = (h2(self.args.seed ^ 0x0FF5, slot as u64) % self.scrape_ms as u64) as i64;
        if o % 1000 == 0 { o + 1 } else { o }
    }

    pub fn service_of(&self, slot: u32) -> u32 {
        slot / self.args.replicas.max(1)
    }

    pub fn namespace_of(&self, slot: u32) -> u32 {
        self.service_of(slot) / self.args.services_per_ns.max(1)
    }

    pub fn service_slots(&self, svc: u32) -> std::ops::Range<u32> {
        let r = self.args.replicas.max(1);
        (svc * r).min(self.pods)..((svc + 1) * r).min(self.pods)
    }

    pub fn namespace_slots(&self, ns: u32) -> std::ops::Range<u32> {
        let per = self.args.services_per_ns.max(1) * self.args.replicas.max(1);
        (ns * per).min(self.pods)..((ns + 1) * per).min(self.pods)
    }

    /// `[from, to)` during which incarnation (slot, generation) exists (and is scraped).
    pub fn alive(&self, slot: u32, generation: i64) -> (i64, i64) {
        match self.lifetime_ms {
            None => (i64::MIN, i64::MAX),
            Some(l) => {
                let start = generation * l - self.churn_phase(slot, l);
                (start, start + l)
            }
        }
    }

    fn churn_phase(&self, slot: u32, lifetime: i64) -> i64 {
        (h2(self.args.seed ^ 0xC4A2, slot as u64) % lifetime as u64) as i64
    }

    /// Generation of a slot alive at `ts_ms`.
    pub fn generation(&self, slot: u32, ts_ms: i64) -> i64 {
        match self.lifetime_ms {
            None => 0,
            Some(l) => (ts_ms + self.churn_phase(slot, l)).div_euclid(l),
        }
    }

    fn generation_start(&self, slot: u32, generation: i64) -> i64 {
        match self.lifetime_ms {
            None => STEADY_START_MS - (h2(self.args.seed ^ 0x57A7, slot as u64) % 86_400_000) as i64,
            Some(l) => generation * l - self.churn_phase(slot, l),
        }
    }

    pub fn pod(&self, slot: u32, generation: i64) -> Pod {
        let a = &self.args;
        let svc = slot / a.replicas.max(1);
        let ns = svc / a.services_per_ns.max(1);
        let cluster = ns % a.clusters.max(1);
        let svc_hash = h2(a.seed ^ 0x5E4C, svc as u64);
        let hash = h2(h2(a.seed, slot as u64), generation as u64);
        let service = format!("svc-{svc:05}");
        // Deployment-style pod name: <service>-<replicaset hash>-<pod hash>.
        let pod = format!("{service}-{:08x}-{:05x}", (svc_hash >> 32) as u32, hash & 0xF_FFFF);
        let node = format!("node-c{cluster}-{:04}", mix(hash ^ 0x40DE) % self.nodes_per_cluster as u64);
        let u = |tag: u64| unit(mix(hash ^ tag));
        let su = |tag: u64| unit(mix(svc_hash ^ tag));
        let mut rps = [0.0; 4];
        let mut share = [[0.0; 11]; 4];
        let mut mean_latency = [0.0; 4];
        for r in 0..4 {
            rps[r] = (1.0 + 50.0 * u(0x100 + r as u64)) * if r == 3 { 0.2 } else { 1.0 };
            let median = 0.01 * (3.0 * su(0x200 + r as u64)).exp();
            let mut below = 0.0;
            for (i, le) in LE_F.iter().enumerate() {
                let cdf = if le.is_infinite() { 1.0 } else { phi((le.ln() - median.ln()) / LAT_SIGMA) };
                share[r][i] = cdf - below;
                below = cdf;
            }
            mean_latency[r] = median * (LAT_SIGMA * LAT_SIGMA / 2.0).exp();
        }
        Pod {
            cluster: format!("c{cluster}"),
            namespace: format!("ns-{ns:04}"),
            service,
            pod,
            node,
            start_ms: self.generation_start(slot, generation),
            cpu_rate: [0.02 + 1.5 * u(1), 0.005 + 0.05 * u(2)],
            mem_base: [(64.0 + 1900.0 * u(3)) * 1048576.0, (16.0 + 48.0 * u(4)) * 1048576.0],
            mem_phase: 2.0 * PI * u(5),
            rps,
            // One service in 16 has a 5% error share; the rest 0.2%.
            err_share: if svc_hash % 16 == 0 { 0.05 } else { 0.002 },
            share,
            mean_latency,
            hash,
        }
    }

    /// Scrape timestamps of `slot` in the half-open window `[from, to)`.
    pub fn scrapes(&self, slot: u32, from_ms: i64, to_ms: i64) -> impl Iterator<Item = i64> {
        let (off, every) = (self.offset_ms(slot), self.scrape_ms);
        let first = (from_ms - off).div_euclid(every) * every + off;
        let first = if first < from_ms { first + every } else { first };
        (0..).map(move |i| first + i * every).take_while(move |ts| *ts < to_ms)
    }
}

impl Pod {
    /// Metric name and labels (sorted by name, without `__name__`) of series `k`.
    pub fn series(&self, k: usize) -> (&'static str, Vec<(&'static str, String)>) {
        let mut l: Vec<(&'static str, String)> = vec![
            ("cluster", self.cluster.clone()),
            ("job", "kubernetes-pods".into()),
            ("namespace", self.namespace.clone()),
            ("node", self.node.clone()),
            ("pod", self.pod.clone()),
            ("service", self.service.clone()),
        ];
        let metric = match kind(k) {
            Kind::Cpu(c) => {
                l.push(("container", CONTAINERS[c].into()));
                M_CPU
            }
            Kind::Mem(c) => {
                l.push(("container", CONTAINERS[c].into()));
                M_MEM
            }
            Kind::Req { route, status } => {
                l.push(("route", ROUTES[route].into()));
                l.push(("status", STATUSES[status].into()));
                M_REQ
            }
            Kind::Bucket { route, le } => {
                l.push(("route", ROUTES[route].into()));
                l.push(("le", LE[le].into()));
                M_BUCKET
            }
            Kind::Sum(route) => {
                l.push(("route", ROUTES[route].into()));
                M_SUM
            }
            Kind::Count(route) => {
                l.push(("route", ROUTES[route].into()));
                M_COUNT
            }
        };
        l.sort_by(|a, b| a.0.cmp(b.0));
        (metric, l)
    }

    /// Value of series `k` at `ts_ms`.
    pub fn value(&self, k: usize, ts_ms: i64) -> f64 {
        let secs = (ts_ms - self.start_ms).max(0) as f64 / 1000.0;
        match kind(k) {
            Kind::Cpu(c) => self.cpu_rate[c] * secs,
            Kind::Mem(c) => {
                let wave = 1.0 + 0.08 * (2.0 * PI * ts_ms as f64 / 900_000.0 + self.mem_phase).sin();
                let noise = 1.0 + 0.02 * (unit(mix(self.hash ^ ts_ms as u64 ^ c as u64)) - 0.5);
                (self.mem_base[c] * wave * noise).round()
            }
            Kind::Req { route, status } => {
                let share = match status {
                    0 => 1.0 - self.err_share - 0.03,
                    1 => 0.03,
                    _ => self.err_share,
                };
                (self.rps[route] * share * secs).floor()
            }
            // Cumulative buckets are sums of whole per-bucket counts, so every increase is
            // non-decreasing in `le` (as in a real histogram); `_count` equals the `+Inf` bucket.
            Kind::Bucket { route, le } => self.bucket(route, le, secs),
            Kind::Sum(route) => self.rps[route] * secs * self.mean_latency[route],
            Kind::Count(route) => self.bucket(route, LE.len() - 1, secs),
        }
    }
}

impl Pod {
    fn bucket(&self, route: usize, le: usize, secs: f64) -> f64 {
        let n = self.rps[route] * secs;
        self.share[route][..=le].iter().map(|s| (n * s).floor()).sum()
    }
}

/// Standard normal CDF (Abramowitz & Stegun 7.1.26 erf, |error| < 1.5e-7).
fn phi(x: f64) -> f64 {
    let z = x / SQRT_2;
    let t = 1.0 / (1.0 + 0.327_591_1 * z.abs());
    let y = 1.0
        - (((((1.061_405_429 * t - 1.453_152_027) * t) + 1.421_413_741) * t - 0.284_496_736) * t + 0.254_829_592)
            * t
            * (-z * z).exp();
    0.5 * (1.0 + if z >= 0.0 { y } else { -y })
}
