//! Ground truth for the agent queries, computed from the data model, so every engine is
//! checked against the true answer (not against another engine) at whatever anchor its run
//! used.
//!
//! Rates use the generating rates (the counters are floored to whole counts, so engines land
//! within a small tolerance of them). Points where a pod involved was created or removed within
//! the 5 min rate window are skipped: at a churn boundary each engine's rate handles the
//! partial window its own way (extrapolation or not), and none of them is "wrong".

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Value, json};

use crate::model::{LE, Model};
use crate::query::{Norm, Pick};

const RATE_WINDOW_MS: i64 = 300_000;
const LE_F: [f64; 10] = [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0];

fn tolerance(id: &str) -> f64 {
    match id {
        "A1" | "A7" => 0.01,
        "A6" => 0.10,
        _ => 0.05,
    }
}

/// An incarnation of a slot alive somewhere in `[from, to)`.
struct Inc {
    slot: u32,
    alive: (i64, i64),
    pod: crate::model::Pod,
}

fn incarnations(m: &Model, slots: std::ops::Range<u32>, from: i64, to: i64) -> Vec<Inc> {
    let mut out = Vec::new();
    for slot in slots {
        let (g0, g1) = (m.generation(slot, from), m.generation(slot, to - 1));
        for generation in g0..=g1 {
            let alive = m.alive(slot, generation);
            out.push(Inc { slot, alive, pod: m.pod(slot, generation) });
        }
    }
    out
}

impl Inc {
    /// Scraped throughout `[from, to]` (no birth or death inside the window).
    fn covers(&self, m: &Model, from: i64, to: i64) -> bool {
        self.alive.0 <= from - m.scrape_ms && self.alive.1 > to
    }
    fn scrapes(&self, m: &Model, from: i64, to: i64) -> Vec<i64> {
        m.scrapes(self.slot, from.max(self.alive.0), to.min(self.alive.1)).collect()
    }
}

/// Prometheus `histogram_quantile` (linear interpolation inside the bucket); Flux's
/// `histogramQuantile` does the same.
fn quantile(q: f64, cumulative: &[f64; 11]) -> f64 {
    let total = cumulative[10];
    let rank = q * total;
    let i = cumulative.iter().position(|c| *c >= rank).unwrap_or(10);
    if i == 10 {
        return LE_F[9];
    }
    let (lo, c_lo) = if i == 0 { (0.0, 0.0) } else { (LE_F[i - 1], cumulative[i - 1]) };
    lo + (LE_F[i] - lo) * (rank - c_lo) / (cumulative[i] - c_lo)
}

struct Acc {
    worst: f64,
    compared: u64,
    skipped: u64,
    problems: Vec<String>,
}

impl Acc {
    fn new() -> Self {
        Self { worst: 0.0, compared: 0, skipped: 0, problems: Vec::new() }
    }
    fn cmp(&mut self, got: f64, want: Option<f64>) {
        match want {
            None => self.skipped += 1,
            Some(w) => {
                let d = (got - w).abs() / got.abs().max(w.abs()).max(1e-12);
                self.worst = self.worst.max(d);
                self.compared += 1;
            }
        }
    }
}

/// Check one engine answer against the model; `{ok, note, worst, compared, skipped}`.
pub fn check(m: &Model, id: &str, p: &Pick, anchor_ms: i64, got: &[Norm]) -> Value {
    let mut acc = Acc::new();
    let svc_slots = m.service_slots(m.service_of(p.slot));
    let pod_inc = incarnations(m, p.slot..p.slot + 1, anchor_ms - 3_600_000, anchor_ms + 1).pop().unwrap();
    let ms = |t: i64| t * 1000;
    match id {
        "A1" | "A2" | "A7" => {
            if got.is_empty() {
                acc.problems.push("no series".into());
            }
            for s in got {
                let c = match s.labels.get("container").map(String::as_str) {
                    Some("app") => 0,
                    Some("sidecar") => 1,
                    other => {
                        acc.problems.push(format!("unexpected container {other:?}"));
                        continue;
                    }
                };
                for &(t, v) in &s.points {
                    let want = match id {
                        // gauge: the last scrape at or before t
                        "A1" => pod_inc.scrapes(m, ms(t) - m.scrape_ms, ms(t) + 1).last().map(|ts| pod_inc.pod.value(2 + c, *ts)),
                        "A2" => Some(pod_inc.pod.cpu_rate[c]),
                        // mean of the scrapes in (anchor - 1h, anchor]
                        _ => {
                            let ts = pod_inc.scrapes(m, anchor_ms - 3_600_000, anchor_ms + 1);
                            (!ts.is_empty()).then(|| ts.iter().map(|x| pod_inc.pod.value(2 + c, *x)).sum::<f64>() / ts.len() as f64)
                        }
                    };
                    acc.cmp(v, want);
                }
            }
        }
        "A3" => {
            let incs = incarnations(m, svc_slots, anchor_ms - 3_900_000, anchor_ms + 1);
            let by_name: BTreeMap<&str, &Inc> = incs.iter().map(|i| (i.pod.pod.as_str(), i)).collect();
            for s in got {
                let Some(inc) = s.labels.get("pod").and_then(|n| by_name.get(n.as_str())) else {
                    acc.problems.push(format!("unknown pod {:?}", s.labels.get("pod")));
                    continue;
                };
                for &(t, v) in &s.points {
                    let want = inc.covers(m, ms(t) - RATE_WINDOW_MS, ms(t)).then(|| inc.pod.rps.iter().sum::<f64>());
                    acc.cmp(v, want);
                }
            }
            let alive = incs.iter().filter(|i| i.covers(m, anchor_ms - RATE_WINDOW_MS, anchor_ms)).count();
            let returned = got.iter().filter(|s| s.points.iter().any(|x| ms(x.0) == anchor_ms)).count();
            if returned < alive {
                acc.problems.push(format!("{returned} pods at the anchor, want {alive}"));
            }
        }
        "A4" | "A6" => {
            let incs = incarnations(m, svc_slots, anchor_ms - 3_900_000, anchor_ms + 1);
            let err = m.pod(p.slot, p.generation).err_share;
            if got.len() != 1 {
                acc.problems.push(format!("{} series, want 1", got.len()));
            }
            for s in got {
                for &(t, v) in &s.points {
                    let (from, to) = (ms(t) - RATE_WINDOW_MS, ms(t));
                    let live: Vec<&Inc> = incs.iter().filter(|i| i.alive.0 < to && i.alive.1 > from - m.scrape_ms).collect();
                    let want = if id == "A6" {
                        // the 5xx share is a per-service constant, churn or not
                        Some(err)
                    } else if live.iter().all(|i| i.covers(m, from, to)) {
                        let mut cum = [0.0; 11];
                        for i in &live {
                            for r in 0..4 {
                                let mut below = 0.0;
                                for le in 0..LE.len() {
                                    below += i.pod.share[r][le];
                                    cum[le] += i.pod.rps[r] * below;
                                }
                            }
                        }
                        Some(quantile(0.99, &cum))
                    } else {
                        None
                    };
                    acc.cmp(v, want);
                }
            }
        }
        "A5" => {
            let ns_slots = m.namespace_slots(m.namespace_of(p.slot));
            let from = anchor_ms - RATE_WINDOW_MS;
            let mut cands: Vec<(f64, String, bool)> = incarnations(m, ns_slots, from, anchor_ms + 1)
                .iter()
                .filter(|i| i.scrapes(m, from + 1, anchor_ms + 1).len() >= 2)
                .map(|i| (i.pod.cpu_rate.iter().sum::<f64>(), i.pod.pod.clone(), i.covers(m, from, anchor_ms)))
                .collect();
            cands.sort_by(|a, b| b.0.total_cmp(&a.0));
            let want: BTreeMap<&str, (f64, bool)> = cands.iter().take(6).map(|(v, n, c)| (n.as_str(), (*v, *c))).collect();
            if got.len() != 5.min(cands.len()) {
                acc.problems.push(format!("{} pods, want {}", got.len(), 5.min(cands.len())));
            }
            for s in got {
                let name = s.labels.get("pod").map(String::as_str).unwrap_or("");
                match want.get(name) {
                    None => acc.problems.push(format!("{name} not in the true top 6")),
                    Some((v, covered)) => {
                        for &(_, x) in &s.points {
                            acc.cmp(x, covered.then_some(*v));
                        }
                    }
                }
            }
        }
        "A8" => {
            let want: BTreeSet<String> = incarnations(m, svc_slots, anchor_ms - 3_600_000, anchor_ms + 1)
                .iter()
                .filter(|i| !i.scrapes(m, anchor_ms - 3_600_000, anchor_ms + 1).is_empty())
                .map(|i| i.pod.pod.clone())
                .collect();
            let have: BTreeSet<String> = got.iter().filter_map(|s| s.labels.get("pod").cloned()).collect();
            let missing = want.difference(&have).count();
            let extra = have.difference(&want).count();
            if missing > 0 {
                acc.problems.push(format!("{missing} pods missing"));
            }
            // An index with coarser time granularity (VictoriaMetrics: per day) may also list
            // pods that ended before the window: noted, not a failure.
            return json!({ "ok": acc.problems.is_empty(), "missing": missing, "extra": extra, "note": acc.problems.join("; ") });
        }
        _ => {}
    }
    let tol = tolerance(id);
    if acc.compared == 0 && acc.problems.is_empty() {
        acc.problems.push("no comparable points".into());
    }
    if acc.worst > tol {
        acc.problems.push(format!("max rel diff {:.4} > {tol}", acc.worst));
    }
    json!({
        "ok": acc.problems.is_empty(),
        "worst_rel_diff": acc.worst,
        "compared": acc.compared,
        "skipped": acc.skipped,
        "note": acc.problems.join("; "),
    })
}
