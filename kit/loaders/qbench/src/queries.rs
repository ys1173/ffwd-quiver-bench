//! Query suite `default` — all dialects side by side.
//!
//! Time anchors come from the load meta: `T_end` = last acked ts (`ts_max_ns`). Windows are
//! closed `[T_end - w, T_end]`. Timestamp literals are written so every planner sees a
//! constant it can fold and prune on:
//! - DataFusion (Quiver): `arrow_cast(<ns>, 'Timestamp(Nanosecond, None)')`
//! - ClickHouse: `fromUnixTimestamp64Nano(toInt64(<ns>))`
//! - ES|QL (Elasticsearch): `TO_DATENANOS("<RFC 3339 with 9 fractional digits>")` (exact ns);
//!   the `ts` column is the `@timestamp` field (logsdb requires that name, see schema.rs).
//!   ES|QL applies an implicit `LIMIT 1000` when a query has none: only Q3 (a trace, ≤ 10
//!   rows) and the aggregations Q1/Q4 (≤ 11 rows) rely on it, so results are unaffected.

use crate::meta::LoadMeta;

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Dialect {
    DataFusion,
    ClickHouse,
    EsQl,
}

pub struct QueryDef {
    pub id: &'static str,
    pub intent: &'static str,
    /// Builds the SQL for one iteration (`iter` rotates Q3's trace_id).
    pub build: fn(&Params, Dialect, usize) -> String,
}

pub struct Params {
    pub service: String,
    pub host: String,
    pub t_end_ns: i64,
    pub trace_ids: Vec<String>,
}

impl Params {
    pub fn from_meta(m: &LoadMeta) -> anyhow::Result<Self> {
        let t_end_ns = m
            .ts_max_ns
            .ok_or_else(|| anyhow::anyhow!("load meta has no acked ts range"))?;
        anyhow::ensure!(!m.trace_id_sample.is_empty(), "load meta has no trace_id sample");
        Ok(Self {
            service: m.query_params.service.clone(),
            host: m.query_params.host.clone(),
            t_end_ns,
            trace_ids: m.trace_id_sample.clone(),
        })
    }
}

const MIN_NS: i64 = 60_000_000_000;

fn ts(d: Dialect, ns: i64) -> String {
    match d {
        Dialect::DataFusion => format!("arrow_cast({ns}, 'Timestamp(Nanosecond, None)')"),
        Dialect::ClickHouse => format!("fromUnixTimestamp64Nano(toInt64({ns}))"),
        Dialect::EsQl => format!(
            "TO_DATENANOS(\"{}\")",
            chrono::DateTime::from_timestamp_nanos(ns).format("%Y-%m-%dT%H:%M:%S%.9fZ")
        ),
    }
}

fn lit(s: &str) -> String {
    format!("'{}'", s.replace('\\', "\\\\").replace('\'', "''"))
}

/// ES|QL string literal (double quotes, backslash escapes).
fn es_lit(s: &str) -> String {
    format!("\"{}\"", s.replace('\\', "\\\\").replace('"', "\\\""))
}

/// The timestamp column as the dialect names it.
fn ts_col(d: Dialect) -> &'static str {
    match d {
        Dialect::EsQl => crate::schema::ES_TS_FIELD,
        _ => "ts",
    }
}

fn window(p: &Params, d: Dialect, minutes: i64) -> String {
    let c = ts_col(d);
    format!(
        "{c} >= {} AND {c} <= {}",
        ts(d, p.t_end_ns - minutes * MIN_NS),
        ts(d, p.t_end_ns)
    )
}

// ── Q1: time range + clustering key ────────────────────────────────────────────
fn q1(p: &Params, d: Dialect, _: usize) -> String {
    let w = window(p, d, 5);
    let svc = lit(&p.service);
    match d {
        Dialect::DataFusion => {
            format!("SELECT count(*) AS n, avg(duration_ms) AS avg_ms FROM logs WHERE service = {svc} AND {w}")
        }
        Dialect::ClickHouse => {
            format!("SELECT count() AS n, avg(duration_ms) AS avg_ms FROM logs WHERE service = {svc} AND {w}")
        }
        Dialect::EsQl => format!(
            "FROM logs | WHERE service == {} AND {w} | STATS n = COUNT(*), avg_ms = AVG(duration_ms)",
            es_lit(&p.service)
        ),
    }
}

// ── Q2: newest-N with filter ───────────────────────────────────────────────────
fn q2(p: &Params, d: Dialect, _: usize) -> String {
    let svc = lit(&p.service);
    match d {
        Dialect::DataFusion | Dialect::ClickHouse => {
            format!("SELECT * FROM logs WHERE service = {svc} AND level = 'ERROR' ORDER BY ts DESC LIMIT 100")
        }
        Dialect::EsQl => format!(
            "FROM logs | WHERE service == {} AND level == \"ERROR\" | SORT {} DESC | LIMIT 100",
            es_lit(&p.service),
            ts_col(d)
        ),
    }
}

// ── Q3: needle lookup (rotates through the sampled trace_ids) ──────────────────
fn q3(p: &Params, d: Dialect, iter: usize) -> String {
    let raw = &p.trace_ids[iter % p.trace_ids.len()];
    match d {
        Dialect::DataFusion | Dialect::ClickHouse => format!("SELECT * FROM logs WHERE trace_id = {}", lit(raw)),
        Dialect::EsQl => format!("FROM logs | WHERE trace_id == {}", es_lit(raw)),
    }
}

// ── Q4: per-minute series ──────────────────────────────────────────────────────
fn q4(p: &Params, d: Dialect, _: usize) -> String {
    let w = window(p, d, 10);
    let svc = lit(&p.service);
    match d {
        Dialect::DataFusion => format!(
            "SELECT date_trunc('minute', ts) AS minute, count(*) AS n FROM logs \
             WHERE service = {svc} AND status >= 500 AND {w} GROUP BY 1 ORDER BY 1"
        ),
        Dialect::ClickHouse => format!(
            "SELECT toStartOfMinute(ts) AS minute, count() AS n FROM logs \
             WHERE service = {svc} AND status >= 500 AND {w} GROUP BY minute ORDER BY minute"
        ),
        Dialect::EsQl => format!(
            "FROM logs | WHERE service == {} AND status >= 500 AND {w} \
             | STATS n = COUNT(*) BY minute = DATE_TRUNC(1 minute, {}) | SORT minute",
            es_lit(&p.service),
            ts_col(d)
        ),
    }
}

// ── Q5: host drill-down ────────────────────────────────────────────────────────
fn q5(p: &Params, d: Dialect, _: usize) -> String {
    let w = window(p, d, 2);
    match d {
        Dialect::DataFusion | Dialect::ClickHouse => format!(
            "SELECT path, status, duration_ms FROM logs WHERE host = {} AND {w} ORDER BY ts DESC LIMIT 1000",
            lit(&p.host)
        ),
        Dialect::EsQl => format!(
            "FROM logs | WHERE host == {} AND {w} | SORT {} DESC | LIMIT 1000 | KEEP path, status, duration_ms",
            es_lit(&p.host),
            ts_col(d)
        ),
    }
}

pub fn default_suite() -> Vec<QueryDef> {
    vec![
        QueryDef {
            id: "Q1",
            intent: "time range + clustering key: count, avg(duration_ms), service = X, last 5 min",
            build: q1,
        },
        QueryDef {
            id: "Q2",
            intent: "newest-N with filter: service = X and level = ERROR, order by ts desc limit 100",
            build: q2,
        },
        QueryDef {
            id: "Q3",
            intent: "needle lookup: trace_id = <sampled id>",
            build: q3,
        },
        QueryDef {
            id: "Q4",
            intent: "per-minute series: service = X and status >= 500, last 10 min",
            build: q4,
        },
        QueryDef {
            id: "Q5",
            intent: "host drill-down: host = H, last 2 min, order by ts desc limit 1000",
            build: q5,
        },
    ]
}

/// Verification query: count and event-time bounds as Int64 ns.
pub fn verify_sql(d: Dialect) -> &'static str {
    match d {
        Dialect::DataFusion => {
            "SELECT count(*) AS n, CAST(min(ts) AS BIGINT) AS lo, CAST(max(ts) AS BIGINT) AS hi FROM logs"
        }
        Dialect::ClickHouse => {
            "SELECT count() AS n, toUnixTimestamp64Nano(min(ts)) AS lo, toUnixTimestamp64Nano(max(ts)) AS hi FROM logs"
        }
        Dialect::EsQl => "FROM logs | STATS n = COUNT(*), lo = MIN(@timestamp), hi = MAX(@timestamp)",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_both_dialects() {
        let p = Params {
            service: "o'hare".into(),
            host: "host-001".into(),
            t_end_ns: 1_000 * MIN_NS,
            trace_ids: vec!["a".into(), "b".into()],
        };
        for q in default_suite() {
            let a = (q.build)(&p, Dialect::DataFusion, 0);
            let b = (q.build)(&p, Dialect::ClickHouse, 1);
            assert!(a.contains("FROM logs") && b.contains("FROM logs"));
            assert!(!a.contains("fromUnixTimestamp64Nano") && !b.contains("arrow_cast"));
        }
        assert!(q1(&p, Dialect::DataFusion, 0).contains("'o''hare'"));
        for q in default_suite() {
            let e = (q.build)(&p, Dialect::EsQl, 0);
            assert!(e.starts_with("FROM logs | WHERE "), "{e}");
            assert!(!e.contains(" ts ") && !e.contains("arrow_cast") && !e.contains("SELECT"), "{e}");
        }
        assert!(q1(&p, Dialect::EsQl, 0).contains(r#"service == "o'hare""#));
        assert!(q3(&p, Dialect::EsQl, 1).ends_with(r#"trace_id == "b""#));
        // window [T_end - 5 min, T_end] with exact ns literals
        assert!(q1(&p, Dialect::EsQl, 0).contains(
            r#"@timestamp >= TO_DATENANOS("1970-01-01T16:35:00.000000000Z") AND @timestamp <= TO_DATENANOS("1970-01-01T16:40:00.000000000Z")"#
        ));
        assert_eq!(es_lit(r#"a"b\c"#), r#""a\"b\\c""#);
        assert!(q3(&p, Dialect::ClickHouse, 1).ends_with("'b'"));
        assert!(q3(&p, Dialect::ClickHouse, 2).ends_with("'a'"));
    }
}
