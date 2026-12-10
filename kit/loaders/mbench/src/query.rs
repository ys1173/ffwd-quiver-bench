//! Agent query suite (../PLAN.md "Agent query suite"): PromQL for Quiver and
//! VictoriaMetrics, the equivalent Flux for InfluxDB 2, a latency runner, and normalised
//! answers for cross-engine verification.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use hdrhistogram::Histogram;
use serde::Serialize;
use serde_json::{Value, json};

use crate::load::now_ms;
use crate::model::{M_BUCKET, M_CPU, M_MEM, M_REQ, Model, mix};
use crate::sink::{Endpoints, INFLUX_BUCKET, INFLUX_ORG, Target};

#[derive(Clone, Copy)]
enum Shape {
    /// Range query over the last `range_s`, one point per `step_s`.
    Range { range_s: i64, step_s: i64 },
    /// Instant query at the anchor.
    Instant,
    /// Label-value lookup over the last `range_s`.
    Labels { range_s: i64 },
}

struct Def {
    id: &'static str,
    shape: Shape,
    /// Labels that identify a result series (all others are dropped when normalising).
    keep: &'static [&'static str],
}

const SUITE: [Def; 8] = [
    Def { id: "A1", shape: Shape::Range { range_s: 900, step_s: 15 }, keep: &["container", "pod"] },
    Def { id: "A2", shape: Shape::Range { range_s: 3600, step_s: 60 }, keep: &["container", "pod"] },
    Def { id: "A3", shape: Shape::Range { range_s: 3600, step_s: 60 }, keep: &["pod"] },
    Def { id: "A4", shape: Shape::Range { range_s: 3600, step_s: 60 }, keep: &[] },
    Def { id: "A5", shape: Shape::Instant, keep: &["pod"] },
    Def { id: "A6", shape: Shape::Range { range_s: 3600, step_s: 60 }, keep: &[] },
    Def { id: "A7", shape: Shape::Instant, keep: &["container", "pod"] },
    Def { id: "A8", shape: Shape::Labels { range_s: 3600 }, keep: &["pod"] },
];
/// Sample-count check: must equal the generated count exactly.
const COUNT_CHECK: Def = Def { id: "V0", shape: Shape::Instant, keep: &["pod"] };

/// A pod alive (same incarnation) for the whole hour before the anchor (+5 min rate lookback).
#[derive(Clone, Serialize)]
pub struct Pick {
    pub namespace: String,
    pub service: String,
    pub pod: String,
    pub(crate) slot: u32,
    pub(crate) generation: i64,
}

pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Self(mix(seed ^ 0xA6E7))
    }
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(1);
        mix(self.0)
    }
}

pub fn pick(model: &Model, anchor_ms: i64, rng: &mut Rng) -> Pick {
    let mut slot = 0;
    for _ in 0..64 {
        slot = (rng.next() % model.pods as u64) as u32;
        if model.generation(slot, anchor_ms - 3_900_000) == model.generation(slot, anchor_ms) {
            break;
        }
    }
    let generation = model.generation(slot, anchor_ms);
    let p = model.pod(slot, generation);
    Pick { namespace: p.namespace, service: p.service, pod: p.pod, slot, generation }
}

fn promql(id: &str, p: &Pick) -> String {
    let (n, s, pod) = (&p.namespace, &p.service, &p.pod);
    match id {
        "A1" => format!(r#"{M_MEM}{{namespace="{n}",pod="{pod}"}}"#),
        "A2" => format!(r#"rate({M_CPU}{{namespace="{n}",pod="{pod}",container="app"}}[5m])"#),
        "A3" => format!(r#"sum by (pod) (rate({M_REQ}{{namespace="{n}",service="{s}"}}[5m]))"#),
        "A4" => format!(r#"histogram_quantile(0.99, sum by (le) (rate({M_BUCKET}{{namespace="{n}",service="{s}"}}[5m])))"#),
        "A5" => format!(r#"topk(5, sum by (pod) (rate({M_CPU}{{namespace="{n}"}}[5m])))"#),
        "A6" => format!(
            r#"sum(rate({M_REQ}{{namespace="{n}",service="{s}",status=~"5.."}}[5m])) / sum(rate({M_REQ}{{namespace="{n}",service="{s}"}}[5m]))"#
        ),
        "A7" => format!(r#"avg_over_time({M_MEM}{{namespace="{n}",pod="{pod}"}}[1h])"#),
        "A8" => format!(r#"{M_REQ}{{namespace="{n}",service="{s}"}}"#),
        "V0" => format!(r#"count_over_time({M_MEM}{{namespace="{n}",pod="{pod}",container="app"}}[1h])"#),
        _ => unreachable!(),
    }
}

/// The idiomatic Flux for each query: per-sample `derivative(nonNegative)` averaged per 1 min
/// step stands in for `rate(…[5m])`. (A 5 min `period` would overlap the windows, and Flux
/// stamps every window clipped at the range end with the same `_time`, so the last step would
/// be counted several times.)
fn flux(id: &str, p: &Pick, start: &str, stop: &str) -> String {
    let (n, s, pod) = (&p.namespace, &p.service, &p.pod);
    let src = |m: &str, extra: &str| {
        format!(
            "from(bucket: \"{INFLUX_BUCKET}\")\n  |> range(start: {start}, stop: {stop})\n  \
             |> filter(fn: (r) => r._measurement == \"{m}\" and r._field == \"value\"{extra})\n"
        )
    };
    let rate_1m = "  |> derivative(unit: 1s, nonNegative: true)\n  |> aggregateWindow(every: 1m, fn: mean, createEmpty: false)\n";
    match id {
        "A1" => src(M_MEM, &format!(" and r.namespace == \"{n}\" and r.pod == \"{pod}\""))
            + "  |> aggregateWindow(every: 15s, fn: last, createEmpty: false)\n  |> keep(columns: [\"_time\", \"_value\", \"pod\", \"container\"])",
        "A2" => src(M_CPU, &format!(" and r.namespace == \"{n}\" and r.pod == \"{pod}\" and r.container == \"app\""))
            + rate_1m
            + "  |> keep(columns: [\"_time\", \"_value\", \"pod\", \"container\"])",
        "A3" => src(M_REQ, &format!(" and r.namespace == \"{n}\" and r.service == \"{s}\""))
            + rate_1m
            + "  |> group(columns: [\"pod\", \"_time\"])\n  |> sum()\n  |> group(columns: [\"pod\"])\n  |> keep(columns: [\"_time\", \"_value\", \"pod\"])",
        "A4" => src(M_BUCKET, &format!(" and r.namespace == \"{n}\" and r.service == \"{s}\""))
            + rate_1m
            + "  |> group(columns: [\"le\", \"_time\"])\n  |> sum()\n  |> group(columns: [\"_time\"])\n  \
               |> map(fn: (r) => ({r with le: float(v: r.le)}))\n  |> histogramQuantile(quantile: 0.99)\n  \
               |> group()\n  |> keep(columns: [\"_time\", \"_value\"])",
        "A5" => src(M_CPU, &format!(" and r.namespace == \"{n}\""))
            + "  |> derivative(unit: 1s, nonNegative: true)\n  |> mean()\n  |> group(columns: [\"pod\"])\n  |> sum()\n  \
               |> group()\n  |> top(n: 5)\n  |> keep(columns: [\"_value\", \"pod\"])",
        "A6" => format!(
            "base = {}{rate_1m}\
             err = base\n  |> filter(fn: (r) => r.status =~ /^5..$/)\n  |> group(columns: [\"_time\"])\n  |> sum()\n  |> group()\n\
             tot = base\n  |> group(columns: [\"_time\"])\n  |> sum()\n  |> group()\n\
             join(tables: {{e: err, t: tot}}, on: [\"_time\"])\n  |> map(fn: (r) => ({{_time: r._time, _value: r._value_e / r._value_t}}))",
            src(M_REQ, &format!(" and r.namespace == \"{n}\" and r.service == \"{s}\""))
        ),
        "A7" => src(M_MEM, &format!(" and r.namespace == \"{n}\" and r.pod == \"{pod}\""))
            + "  |> mean()\n  |> keep(columns: [\"_value\", \"pod\", \"container\"])",
        "A8" => format!(
            "import \"influxdata/influxdb/schema\"\n\
             schema.tagValues(bucket: \"{INFLUX_BUCKET}\", tag: \"pod\", start: {start}, stop: {stop},\n  \
             predicate: (r) => r._measurement == \"{M_REQ}\" and r.namespace == \"{n}\" and r.service == \"{s}\")"
        ),
        "V0" => src(M_MEM, &format!(" and r.namespace == \"{n}\" and r.pod == \"{pod}\" and r.container == \"app\""))
            + "  |> count()\n  |> keep(columns: [\"_value\", \"pod\"])",
        _ => unreachable!(),
    }
}

/// One result series, reduced to the identifying labels; points are (unix seconds, value).
#[derive(Serialize, Clone, Debug)]
pub struct Norm {
    pub labels: BTreeMap<String, String>,
    pub points: Vec<(i64, f64)>,
}

pub struct Client {
    target: Target,
    http: reqwest::Client,
    base: String,
    token: String,
    quiver_dict_cast: Option<bool>,
}

impl Client {
    pub fn new(target: Target, ep: &Endpoints, quiver_dict_cast: Option<bool>) -> Result<Self> {
        let base = match target {
            Target::Quiver => &ep.quiver_http,
            Target::Victoriametrics => &ep.vm_url,
            Target::Influxdb => &ep.influx_url,
        };
        Ok(Self {
            target,
            http: ep.http()?,
            base: base.trim_end_matches('/').to_string(),
            token: ep.influx_token.clone(),
            quiver_dict_cast,
        })
    }

    /// Run query `def` for `p` at `anchor_ms`; returns the normalised answer.
    async fn run(&self, def: &Def, p: &Pick, anchor_ms: i64) -> Result<Vec<Norm>> {
        let end = anchor_ms / 1000;
        match self.target {
            Target::Influxdb => {
                let (start, stop) = match def.shape {
                    Shape::Range { range_s, .. } | Shape::Labels { range_s } => (end - range_s, end),
                    Shape::Instant => (end - if def.id == "A5" { 300 } else { 3600 }, end),
                };
                let q = flux(def.id, p, &rfc3339(start), &rfc3339(stop));
                let r = self
                    .http
                    .post(format!("{}/api/v2/query?org={INFLUX_ORG}", self.base))
                    .header("authorization", format!("Token {}", self.token))
                    .header("content-type", "application/vnd.flux")
                    .header("accept", "application/csv")
                    .body(q)
                    .send()
                    .await?;
                let status = r.status();
                let body = r.text().await?;
                if !status.is_success() {
                    bail!("influx {status}: {}", body.chars().take(300).collect::<String>());
                }
                parse_flux_csv(&body, def, end)
            }
            _ => {
                let mut params: Vec<(&str, String)> = Vec::new();
                let path = match def.shape {
                    Shape::Range { range_s, step_s } => {
                        params.push(("query", promql(def.id, p)));
                        params.push(("start", (end - range_s).to_string()));
                        params.push(("end", end.to_string()));
                        params.push(("step", format!("{step_s}s")));
                        "/api/v1/query_range".to_string()
                    }
                    Shape::Instant => {
                        params.push(("query", promql(def.id, p)));
                        params.push(("time", end.to_string()));
                        "/api/v1/query".to_string()
                    }
                    Shape::Labels { range_s } => {
                        params.push(("match[]", promql(def.id, p)));
                        params.push(("start", (end - range_s).to_string()));
                        params.push(("end", end.to_string()));
                        "/api/v1/label/pod/values".to_string()
                    }
                };
                if self.target == Target::Quiver
                    && let Some(d) = self.quiver_dict_cast
                {
                    params.push(("dict_cast", d.to_string()));
                }
                let r = self.http.get(format!("{}{path}", self.base)).query(&params).send().await?;
                let status = r.status();
                let body = r.text().await?;
                if !status.is_success() {
                    bail!("{status}: {}", body.chars().take(300).collect::<String>());
                }
                parse_prom(&body, def)
            }
        }
    }
}

fn rfc3339(secs: i64) -> String {
    chrono::DateTime::from_timestamp(secs, 0).unwrap().format("%Y-%m-%dT%H:%M:%SZ").to_string()
}

fn keep_labels(def: &Def, get: impl Fn(&str) -> Option<String>) -> BTreeMap<String, String> {
    def.keep.iter().filter_map(|k| get(k).map(|v| (k.to_string(), v))).collect()
}

fn parse_prom(body: &str, def: &Def) -> Result<Vec<Norm>> {
    let v: Value = serde_json::from_str(body).context("prometheus json")?;
    if v["status"] != "success" {
        bail!("query error: {}", v["error"]);
    }
    let data = &v["data"];
    if let Shape::Labels { .. } = def.shape {
        let vals = data.as_array().ok_or_else(|| anyhow!("label values: not an array"))?;
        return Ok(vals
            .iter()
            .filter_map(|x| x.as_str())
            .map(|s| Norm { labels: BTreeMap::from([("pod".into(), s.into())]), points: vec![] })
            .collect());
    }
    let num = |p: &Value| -> Option<(i64, f64)> {
        Some((p[0].as_f64()?.round() as i64, p[1].as_str()?.parse::<f64>().ok()?))
    };
    let mut out = Vec::new();
    for s in data["result"].as_array().into_iter().flatten() {
        let labels = keep_labels(def, |k| s["metric"][k].as_str().map(String::from));
        let points = match s.get("values") {
            Some(vals) => vals.as_array().into_iter().flatten().filter_map(num).collect(),
            None => num(&s["value"]).into_iter().collect(),
        };
        out.push(Norm { labels, points });
    }
    Ok(out)
}

/// Flux annotated-CSV-less response: tables separated by blank lines, each with its header.
fn parse_flux_csv(body: &str, def: &Def, anchor_s: i64) -> Result<Vec<Norm>> {
    let mut series: BTreeMap<BTreeMap<String, String>, Vec<(i64, f64)>> = BTreeMap::new();
    let mut header: Option<Vec<String>> = None;
    for line in body.lines() {
        let line = line.trim_end_matches('\r');
        if line.is_empty() {
            header = None;
            continue;
        }
        let cols = split_csv(line);
        let Some(h) = &header else {
            if cols.iter().any(|c| c == "error") {
                // an error table: the next row holds the message
                header = Some(cols);
                continue;
            }
            header = Some(cols);
            continue;
        };
        let get = |name: &str| h.iter().position(|c| c == name).and_then(|i| cols.get(i).cloned());
        if let Some(e) = get("error")
            && !e.is_empty()
        {
            bail!("flux error: {e}");
        }
        if let Shape::Labels { .. } = def.shape {
            if let Some(v) = get("_value") {
                series.entry(BTreeMap::from([("pod".to_string(), v)])).or_default();
            }
            continue;
        }
        let labels = keep_labels(def, |k| get(k).filter(|v| !v.is_empty()));
        let t = match get("_time") {
            Some(t) if !t.is_empty() => chrono::DateTime::parse_from_rfc3339(&t).context("flux _time")?.timestamp(),
            _ => anchor_s,
        };
        let Some(v) = get("_value").and_then(|v| v.parse::<f64>().ok()) else { continue };
        series.entry(labels).or_default().push((t, v));
    }
    Ok(series.into_iter().map(|(labels, points)| Norm { labels, points }).collect())
}

fn split_csv(line: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut quoted = false;
    let mut chars = line.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '"' if quoted && chars.peek() == Some(&'"') => {
                cur.push('"');
                chars.next();
            }
            '"' => quoted = !quoted,
            ',' if !quoted => out.push(std::mem::take(&mut cur)),
            _ => cur.push(c),
        }
    }
    out.push(cur);
    out
}

// ── runners ────────────────────────────────────────────────────────────────────────────

#[derive(Default)]
struct PerQuery {
    hist: Option<Histogram<u64>>,
    errors: u64,
    example_error: Option<String>,
    series: u64,
    points: u64,
}

impl PerQuery {
    fn record(&mut self, r: &Result<Vec<Norm>>, us: u64) {
        let h = self.hist.get_or_insert_with(|| Histogram::new_with_bounds(1, 3_600_000_000, 3).unwrap());
        match r {
            Ok(v) => {
                let _ = h.record(us.max(1));
                self.series += v.len() as u64;
                self.points += v.iter().map(|s| s.points.len() as u64).sum::<u64>();
            }
            Err(e) => {
                self.errors += 1;
                self.example_error.get_or_insert_with(|| format!("{e:#}").chars().take(300).collect());
            }
        }
    }

    fn json(&self) -> Value {
        let Some(h) = &self.hist else { return json!({ "ok": 0, "errors": self.errors, "example_error": self.example_error }) };
        let ok = h.len();
        let ms = |p: f64| h.value_at_quantile(p) as f64 / 1000.0;
        json!({
            "ok": ok, "errors": self.errors, "example_error": self.example_error,
            "ms": { "p50": ms(0.5), "p95": ms(0.95), "p99": ms(0.99), "max": h.max() as f64 / 1000.0, "mean": h.mean() / 1000.0 },
            "avg_series": if ok > 0 { self.series as f64 / ok as f64 } else { 0.0 },
            "avg_points": if ok > 0 { self.points as f64 / ok as f64 } else { 0.0 },
        })
    }
}

pub struct RunCfg {
    pub target: Target,
    /// `None` = wall-clock now at each query (live).
    pub anchor_ms: Option<i64>,
    pub iterations: usize,
    pub warmup: usize,
    /// Live mode: run for this long instead of a fixed number of iterations.
    pub duration: Option<Duration>,
    pub agents: usize,
    pub seed: u64,
    pub only: Option<Vec<String>>,
}

fn suite(only: &Option<Vec<String>>) -> Vec<&'static Def> {
    SUITE.iter().filter(|d| only.as_ref().is_none_or(|o| o.iter().any(|x| x == d.id))).collect()
}

pub async fn run(model: Arc<Model>, client: Arc<Client>, cfg: RunCfg) -> Result<Value> {
    let defs = suite(&cfg.only);
    let started = Instant::now();
    let mut results: BTreeMap<&str, PerQuery> = BTreeMap::new();
    let anchor_of = |a: Option<i64>| a.unwrap_or_else(|| now_ms() / 1000 * 1000);

    if let Some(dur) = cfg.duration {
        // Live: `agents` concurrent loops, each cycling through the suite with fresh picks.
        let deadline = Instant::now() + dur;
        let mut handles = Vec::new();
        for a in 0..cfg.agents.max(1) {
            let (model, client) = (model.clone(), client.clone());
            let ids: Vec<&'static Def> = defs.clone();
            let (seed, anchor) = (cfg.seed, cfg.anchor_ms);
            handles.push(tokio::spawn(async move {
                let mut rng = Rng::new(seed ^ (a as u64) << 32);
                let mut local: BTreeMap<&'static str, PerQuery> = BTreeMap::new();
                let mut i = a;
                while Instant::now() < deadline {
                    let def = ids[i % ids.len()];
                    i += 1;
                    let anchor_ms = anchor_of(anchor);
                    let p = pick(&model, anchor_ms, &mut rng);
                    let t = Instant::now();
                    let r = client.run(def, &p, anchor_ms).await;
                    local.entry(def.id).or_default().record(&r, t.elapsed().as_micros() as u64);
                }
                local
            }));
        }
        for h in handles {
            for (id, pq) in h.await? {
                let e = results.entry(id).or_default();
                if let Some(h) = pq.hist {
                    e.hist.get_or_insert_with(|| Histogram::new_with_bounds(1, 3_600_000_000, 3).unwrap()).add(&h)?;
                }
                e.errors += pq.errors;
                e.series += pq.series;
                e.points += pq.points;
                if e.example_error.is_none() {
                    e.example_error = pq.example_error;
                }
            }
        }
    } else {
        // Idle: per query type, `warmup` unrecorded runs then `iterations` recorded ones,
        // each with a fresh pick.
        let mut rng = Rng::new(cfg.seed);
        for def in &defs {
            let mut pq = PerQuery::default();
            for i in 0..cfg.warmup + cfg.iterations {
                let anchor_ms = anchor_of(cfg.anchor_ms);
                let p = pick(&model, anchor_ms, &mut rng);
                let t = Instant::now();
                let r = client.run(def, &p, anchor_ms).await;
                if i >= cfg.warmup {
                    pq.record(&r, t.elapsed().as_micros() as u64);
                }
            }
            eprintln!("[query] {} {}", def.id, pq.json());
            results.insert(def.id, pq);
        }
    }
    Ok(json!({
        "target": cfg.target.name(),
        "mode": if cfg.duration.is_some() { "live" } else { "idle" },
        "anchor_ms": cfg.anchor_ms,
        "agents": cfg.agents,
        "elapsed_s": started.elapsed().as_secs_f64(),
        "queries": results.iter().map(|(k, v)| (k.to_string(), v.json())).collect::<BTreeMap<_, _>>(),
        "promql": defs.iter().map(|d| (d.id, promql(d.id, &example_pick()))).collect::<BTreeMap<_, _>>(),
    }))
}

fn example_pick() -> Pick {
    Pick { namespace: "N".into(), service: "S".into(), pod: "P".into(), slot: 0, generation: 0 }
}

/// Fixed-anchor answers, each checked against the model's ground truth (`oracle`), plus the
/// exact sample-count check. The answers are kept for compare.py (engine vs engine).
/// `data_from_ms`: where the written data starts (the count check expects samples only from
/// there); `count_only`: skip the agent queries (ingest-only runs).
#[allow(clippy::too_many_arguments)]
pub async fn verify(
    model: Arc<Model>,
    client: Arc<Client>,
    target: Target,
    anchor_ms: i64,
    data_from_ms: Option<i64>,
    picks: usize,
    seed: u64,
    count_only: bool,
    only: Option<Vec<String>>,
) -> Result<Value> {
    let mut rng = Rng::new(seed ^ 0x5E21F7);
    let mut out = Vec::new();
    let mut count_ok = true;
    let mut truth_ok: BTreeMap<&str, bool> = BTreeMap::new();
    for _ in 0..picks {
        let p = pick(&model, anchor_ms, &mut rng);
        // Only this incarnation's samples: under heavy churn a pod name exists for minutes.
        let (born, died) = model.alive(p.slot, p.generation);
        let from = (anchor_ms - 3_600_000).max(data_from_ms.unwrap_or(i64::MIN)).max(born);
        let expected = model.scrapes(p.slot, from, anchor_ms.min(died)).count() as f64;
        let got = client.run(&COUNT_CHECK, &p, anchor_ms).await;
        let got_n = got.as_ref().ok().and_then(|v| v.first()).and_then(|s| s.points.first()).map(|x| x.1);
        // no samples expected: "no series" is the right answer (PromQL returns none for 0)
        let ok = got_n == Some(expected) || (expected == 0.0 && got.as_ref().is_ok_and(|v| v.is_empty()));
        count_ok &= ok;
        let mut answers = BTreeMap::new();
        for def in suite(&only).into_iter().filter(|_| !count_only) {
            let r = client.run(def, &p, anchor_ms).await;
            answers.insert(def.id, match r {
                Ok(v) => {
                    let truth = crate::oracle::check(&model, def.id, &p, anchor_ms, &v);
                    let entry = truth_ok.entry(def.id).or_insert(true);
                    *entry &= truth["ok"] == true;
                    json!({ "ok": true, "truth": truth, "series": v })
                }
                Err(e) => {
                    truth_ok.insert(def.id, false);
                    json!({ "ok": false, "error": format!("{e:#}") })
                }
            });
        }
        out.push(json!({
            "pick": p,
            "count_check": { "expected": expected, "got": got_n, "ok": ok, "error": got.err().map(|e| format!("{e:#}")) },
            "answers": answers,
        }));
    }
    Ok(json!({
        "target": target.name(),
        "anchor_ms": anchor_ms,
        "count_check_ok": count_ok,
        "truth_ok": truth_ok,
        "picks": out,
    }))
}
