#!/usr/bin/env python3
"""Build the report for one `bench run` (runs/<id>/report.html). Standard library only.

Scenarios and the measures each reports are declared in scenarios.py. Every declared measure
is shown as measured, with the ratio computed from the numbers, win or loss; nothing is
dropped at run time. An engine that failed the answer gate shows no timings.
"""
import html
import json
import math
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import scenarios as S  # noqa: E402

STATUS = {"ok": "Completed", "failed_gate": "Wrong answers in the gate", "oom": "Killed: out of memory",
          "engine_died": "Engine stopped", "error": "Run error"}
SLOTS = ["q", "c1", "c2", "c3"]   # Quiver first, then competitors in a fixed order


def load(d, n):
    try:
        return json.load(open(os.path.join(d, n)))
    except (OSError, ValueError):
        return None


def esc(s):
    return html.escape(str(s))


def fmt_ms(v):
    if v is None:
        return "–"
    return f"{v:,.0f}" if v >= 100 else (f"{v:.1f}" if v >= 1 else f"{v:.2f}")


def fmt_bytes(b):
    if not b:
        return "–"
    for unit, div in (("GiB", 1 << 30), ("MiB", 1 << 20), ("KiB", 1 << 10)):
        if b >= div:
            return f"{b / div:,.2f} {unit}"
    return f"{b} B"


def fmt_mem_cap(m):
    """Docker's '2g' as '2 GiB' (Docker's g is 1024³)."""
    m = str(m).lower()
    return {"g": f"{m[:-1]} GiB", "m": f"{m[:-1]} MiB"}.get(m[-1:], m) if m else ""


def fmt(key, v):
    if v is None:
        return "–"
    unit = S.MEASURES[key][1]
    if unit == "bytes":
        return fmt_bytes(v)
    if unit == "ms":
        return f"{fmt_ms(v)} ms"
    if unit == "rows/s":
        return f"{v:,.0f}"
    return f"{v:.1f}"


def advantage(key, q, c):
    """Quiver's advantage over one competitor on one measure: (kind, text). Same wording
    for wins and losses."""
    if not q or not c:
        return None, ""
    hib = S.MEASURES[key][2]
    r = (q / c) if hib else (c / q)
    word_good, word_bad = ("higher", "lower") if hib else (("faster", "slower") if S.MEASURES[key][1] == "ms" else ("less", "more"))
    if r >= 1.05:
        return "good", f"Quiver {r:.1f}× {word_good}"
    if r <= 0.95:
        return "bad", f"Quiver {1 / r:.1f}× {word_bad}"
    return "neutral", "about the same"


def bars(rows, unit_fmt, log=False, width=640):
    """Horizontal bars, one per (label, value, slot); log scale optional. Static SVG."""
    vals = [v for _, v, _ in rows if v]
    if not vals:
        return ""
    lo, hi = (min(vals) / 2, max(vals) * 1.2) if log else (0, max(vals) * 1.15)
    L, R, H = 150, 70, 26

    def x(v):
        if log:
            return L + (math.log10(v) - math.log10(lo)) / (math.log10(hi) - math.log10(lo)) * (width - L - R)
        return L + v / hi * (width - L - R)
    out = [f'<svg viewBox="0 0 {width} {H * len(rows) + 6}" role="img">']
    for i, (label, v, slot) in enumerate(rows):
        y = i * H + 4
        out.append(f'<text class="bl" x="{L - 8}" y="{y + 15}" text-anchor="end">{esc(label)}</text>')
        if v:
            w = max(x(v) - L, 2)
            out.append(f'<rect class="b {slot}" x="{L}" y="{y + 3}" width="{w:.1f}" height="16" rx="3"><title>{esc(label)}: {esc(unit_fmt(v))}</title></rect>')
            out.append(f'<text class="bv" x="{L + w + 6:.1f}" y="{y + 15}">{esc(unit_fmt(v))}</text>')
        else:
            out.append(f'<text class="bv" x="{L + 4}" y="{y + 15}">not measured</text>')
    out.append("</svg>")
    return "".join(out)


def build(run_root):
    meta = load(run_root, "run-meta.json") or {}
    s = meta.get("settings", {})
    size = S.SIZES.get(meta.get("preset", "quick"), S.SIZES["quick"])
    scen = getattr(S, meta.get("suite", "logs").upper())
    views = []
    for i, name in enumerate(meta.get("engines", [])):
        r = load(os.path.join(run_root, name), "run.json")
        if r:
            r["slot"] = SLOTS[min(i, len(SLOTS) - 1)]
            r["gate"] = load(os.path.join(run_root, name), "gate.json") or {}
            views.append(r)
    qv = next((v for v in views if v["engine"] == "quiver"), None)
    comps = [v for v in views if v["engine"] != "quiver"]
    ok = lambda v: v.get("status") == "ok"
    head = "".join(f'<th class="n"><span class="sw {v["slot"]}"></span>{esc(v["title"])}</th>' for v in views)
    setup_check = bool(size.get("setup_check"))

    def sstat(v, sid):
        return (v.get("scenarios") or {}).get(sid, {}).get("status", "ok") if ok(v) else v.get("status")

    def val(v, sid, key, qid=None):
        x = (v.get("scenarios") or {}).get(sid, {}).get(key) if ok(v) and sstat(v, sid) == "ok" else None
        if qid is not None:
            x = (x or {}).get(qid, {}).get("p50")
        return x

    # headline tiles (one per competitor): peak rate, CPU per million rows, query speed while ingesting
    tiles = []
    if qv and ok(qv) and not setup_check:
        for c in comps:
            if not ok(c):
                tiles.append(f'<div class="tile"><div class="lbl">{esc(c["title"])}</div><div class="big">–</div><div class="lbl">{esc(STATUS.get(c["status"], c["status"]))}</div></div>')
                continue
            if sstat(c, "peak") != "ok":
                tiles.append(f'<div class="tile"><div class="lbl">vs {esc(c["title"])}, peak ingest</div><div class="big">{esc(c["title"])}</div><div class="lbl">{esc(STATUS.get(sstat(c, "peak"), sstat(c, "peak")))}; Quiver stored {val(qv, "peak", "rate") or 0:,.0f} rows/s</div></div>')
            for sid, key, label in (("peak", "rate", "peak ingest rate"), ("peak", "cpu_per_m", "CPU per million rows at peak")):
                k, t = advantage(key, val(qv, sid, key), val(c, sid, key))
                if k:
                    tiles.append(f'<div class="tile"><div class="lbl">vs {esc(c["title"])}, {label}</div><div class="big">{esc(t.replace("Quiver ", ""))}</div></div>')
            steady = next(x for x in scen if x["id"] == "steady")
            qs = steady.get("queries_vs", {}).get(c["engine"], list(S.QUERY_NAMES))
            rs = [val(c, "steady", "q_during", q) / val(qv, "steady", "q_during", q) for q in qs
                  if val(c, "steady", "q_during", q) and val(qv, "steady", "q_during", q)]
            if rs:
                g = math.exp(sum(math.log(x) for x in rs) / len(rs))
                tiles.append(f'<div class="tile"><div class="lbl">vs {esc(c["title"])}, dashboard queries while ingesting (geometric mean of {len(rs)})</div>'
                             f'<div class="big">{g:.1f}× {"faster" if g >= 1 else "slower"}</div></div>')

    # correctness
    def gate_cell(v):
        if v.get("gate_passed") is None:
            return "–"
        qs = v["gate"].get("queries", [])
        return f'<span class="pill {"ok" if v["gate_passed"] else "bad"}">{sum(1 for x in qs if x.get("passed"))} of {len(qs)} correct</span>'
    stored = lambda v: ("all rows stored" if all((v.get("scenarios") or {}).get(sid, {}).get("verified", True) for sid in ("peak", "bulk")) else "rows missing") if ok(v) else "–"
    correct = (f"<tr><td>Answers correct on a fixed dataset ({(views[0]['gate'].get('rows') or 200000):,} rows)</td>" + "".join(f'<td class="n">{gate_cell(v)}</td>' for v in views) + "</tr>"
               + "<tr><td>Every acknowledged row found afterwards (peak and bulk)</td>" + "".join(f'<td class="n">{stored(v)}</td>' for v in views) + "</tr>"
               + "<tr><td>Run</td>" + "".join(f'<td class="n">{esc(STATUS.get(v["status"], v["status"]))}</td>' for v in views) + "</tr>")

    # setup check (smoke): did each scenario run, per engine; no figures
    if setup_check:
        def ran(v, sid):
            st = sstat(v, sid)
            return f'<span class="pill {"ok" if st == "ok" else "bad"}">{esc("ran" if st == "ok" else STATUS.get(st, st))}</span>'
        rows = "".join(f'<tr><td>{esc(sc["title"])}</td>' + "".join(f'<td class="n">{ran(v, sc["id"])}</td>' for v in views) + "</tr>" for sc in scen)
        tiles = [f'<div class="tile"><div class="lbl">Setup check</div><div class="big">{"Ready" if views and all(ok(v) and v.get("gate_passed") for v in views) else "Not ready"}</div>'
                 '<div class="lbl">This was a smoke run: it checks that every engine installs, answers correctly and completes each scenario. '
                 'It is too short to compare performance, so no figures are shown. Run the quick or standard preset for the comparison.</div></div>']
    # one section per scenario, declared measures only
    sections = [] if not setup_check else [f'<h2>Scenarios</h2><div class="tbl"><table><thead><tr><th></th>{head}</tr></thead><tbody>{rows}</tbody></table></div>']
    for sc in ([] if setup_check else scen):
        sid = sc["id"]
        what = sc["what"].format(rows=f"{size['burst_rows']:,}", secs=size["burst_secs"], rate=f"{size['steady_rate']:,}", mins=size["steady_secs"] // 60)
        keys = list(sc["measures"])
        extra = {k for c in comps for k in sc.get("measures_vs", {}).get(c["engine"], [])}
        keys += [k for k in extra if k not in keys]
        rows = []
        for key in keys:
            subs = list(S.QUERY_NAMES) if key in ("q_during", "q_after") else [None]
            for qid in subs:
                label = S.MEASURES[key][0] + (f" · {qid} {S.QUERY_NAMES[qid]}" if qid else "")
                cells = []
                for v in views:
                    shown = v["engine"] == "quiver" or ((key in sc["measures"] or key in sc.get("measures_vs", {}).get(v["engine"], []))
                                                        and (qid is None or qid in sc.get("queries_vs", {}).get(v["engine"], list(S.QUERY_NAMES))))
                    x = val(v, sid, key, qid) if shown else None
                    if not shown:
                        cells.append('<td class="n dim">not part of this comparison</td>')
                        continue
                    if ok(v) and sstat(v, sid) != "ok":
                        cells.append(f'<td class="n"><span class="pill bad">{esc(STATUS.get(sstat(v, sid), sstat(v, sid)))}</span></td>')
                        continue
                    adv = ""
                    if v is not qv and qv:
                        k, t = advantage(key, val(qv, sid, key, qid), x)
                        adv = f'<span class="adv {k or ""}">{esc(t)}</span>' if k else ""
                    cells.append(f'<td class="n">{esc(fmt(key, x))}{adv}</td>')
                rows.append(f"<tr><td>{esc(label)}</td>{''.join(cells)}</tr>")
        chart = ""
        if "rate" in keys:
            chart = '<div class="charts"><div class="chart"><h4>Rows per second stored</h4>' + bars([(v["title"], val(v, sid, "rate"), v["slot"]) for v in views if ok(v)], lambda x: f"{x:,.0f}") + "</div>"
            chart += '<div class="chart"><h4>CPU time per million rows (core-seconds)</h4>' + bars([(v["title"], val(v, sid, "cpu_per_m"), v["slot"]) for v in views if ok(v)], lambda x: f"{x:.1f}") + "</div></div>"
        if "q_during" in keys:
            chart = '<div class="charts">' + "".join(
                f'<div class="chart"><h4>{q} while ingesting · {esc(n)}</h4>' + bars([(v["title"], val(v, sid, "q_during", q), v["slot"]) for v in views if ok(v)], lambda x: f"{fmt_ms(x)} ms", log=True) + "</div>"
                for q, n in S.QUERY_NAMES.items()) + "</div>"
        sections.append(f'<h2>{esc(sc["title"])}</h2><p class="lead">{esc(what)}</p><div class="tbl"><table><thead><tr><th></th>{head}</tr></thead><tbody>{"".join(rows)}</tbody></table></div>{chart}')

    def observed(v):
        o = v.get("observed_settings")
        if not o:
            return ""
        if o.get("rows"):
            parts = "; ".join(", ".join(f"{k}={r[k]}" for k in r if k != "inserts") + f" on {int(r.get('inserts', 0)):,} inserts" for r in o["rows"])
            return f"<li>Checked after the run, {esc(o['what'])}: {esc(parts)}</li>"
        return f"<li>Could not check {esc(o['what'])}: {esc(o.get('error', ''))}</li>"
    config = "".join(f'<li><b>{esc(v["title"])}</b>: ' + esc(v.get("image") or "") + (f" · licence: {esc(v['licence'])}" if v.get("licence") else "") + "<ul>"
                     + "".join(f"<li>{esc(n)}</li>" for n in v.get("config_notes", []))
                     + "".join(f"<li>Load generator setting {esc(k)}={esc(x)}</li>" for k, x in (v.get("loader_env") or {}).items())
                     + observed(v) + "</ul></li>" for v in views)
    caveats = [
        "Scenarios chosen by FFWD to show high-volume log ingest and live queries, Quiver's strongest workloads. Other workloads can give different results; you can add your own scenario (REFERENCE.md).",
        "One run per scenario, engines one after another in a fixed order (Quiver first), on one machine; run-to-run variation is not shown.",
        "Synthetic log data from one generator; single node per engine; data on local disk; each scenario starts from an empty engine.",
        f"Queries run {s.get('iterations', 0)} times each after {s.get('warmup', 0)} warm-up runs; Q3 looks up the same trace IDs in every engine.",
    ]
    if setup_check:
        caveats = ["A smoke run checks the setup only. Its sizes (1M rows, 3 query runs) are too small to compare engines, so this report shows no figures."]
    if "macOS" in meta.get("host", "") and not setup_check:
        caveats.append("On macOS, Docker runs in a virtual machine: absolute numbers are lower than on a Linux server.")
    names = " vs ".join(v["title"] for v in views)
    body = BODY.format(
        title=esc(names), date=esc(meta.get("started", "")), host=esc(meta.get("host", "")), preset=esc(meta.get("preset", "")),
        cpus=esc(s.get("cpus", "")), mem=esc(fmt_mem_cap(s.get("mem", ""))), quiver_mode=esc(meta.get("quiver_mode", "")),
        kind="setup check" if setup_check else "high-volume log ingest",
        tiles="".join(tiles), head=head, correct=correct, sections="".join(sections), config=config,
        caveats="".join(f"<li>{esc(c)}</li>" for c in caveats),
        repro=esc(("" if meta.get("quiver_version") else f"QUIVER_IMAGE={meta.get('quiver_image', '')} ")
                  + f"./bench run --vs {','.join(v['engine'] for v in comps)} --preset {'quick' if setup_check else meta.get('preset', 'quick')}"
                  + (f"   # FFWD Quiver {meta['quiver_version']}, pinned in kit/images.json" if meta.get("quiver_version") else "")))
    out = os.path.join(run_root, "report.html")
    open(out, "w").write(HEAD.format(title=esc(names)) + body)
    return out


HEAD = """<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>{title}</title>
<style>
/* Page: summary first, then ingest, queries, configuration. Series slots: Quiver blue, then fixed competitor hues. */
:root {{ --bg:#fbfbfd; --surface:#ffffff; --ink:#1a1d24; --ink2:#454b57; --muted:#6b7280; --rule:#e3e6ec;
  --q:#2a78d6; --c1:#eb6834; --c2:#1baf7a; --c3:#eda100; --good:#0b8a0b; --good-soft:#e4f4e4; --bad:#c53434; --bad-soft:#f9e5e5;
  --f:"IBM Plex Sans","Helvetica Neue",Arial,sans-serif; --m:"IBM Plex Mono",ui-monospace,Menlo,monospace; }}
@media (prefers-color-scheme: dark) {{ :root {{ --bg:#111318; --surface:#181b22; --ink:#eceef2; --ink2:#c2c7d0; --muted:#8b92a0; --rule:#2a2f39;
  --q:#3987e5; --c1:#d95926; --c2:#199e70; --c3:#c98500; --good:#2fb52f; --good-soft:#16291a; --bad:#e36060; --bad-soft:#351c1d; color-scheme:dark; }} }}
body {{ margin:0; background:var(--bg); color:var(--ink); font:15px/1.5 var(--f); }}
.wrap {{ max-width:1040px; margin:0 auto; padding-block:28px; padding-left:max(16px,env(safe-area-inset-left,0px)); padding-right:max(16px,env(safe-area-inset-right,0px)); }}
h1 {{ font-size:clamp(1.6rem,4vw,2.3rem); line-height:1.15; margin:0 0 8px; text-wrap:balance; }} h2 {{ margin:34px 0 10px; font-size:1.3rem; }}
h4 {{ margin:0 0 6px; font-size:.9rem; font-weight:600; }} .lead {{ color:var(--ink2); max-width:70ch; }}
.meta {{ font-family:var(--m); font-size:.8rem; color:var(--muted); }}
ul.findings {{ list-style:none; padding:0; display:grid; gap:8px; }} .f {{ padding:10px 14px; border-radius:6px; background:var(--surface); border:1px solid var(--rule); }}
.f.good {{ border-left:4px solid var(--good); }} .f.bad {{ border-left:4px solid var(--bad); }}
.tbl {{ overflow-x:auto; }} table {{ border-collapse:collapse; width:100%; font-size:.88rem; background:var(--surface); }}
th,td {{ padding:8px 10px; border-bottom:1px solid var(--rule); text-align:left; vertical-align:top; }} th {{ font-weight:600; color:var(--ink2); }}
.n {{ text-align:right; white-space:nowrap; font-variant-numeric:tabular-nums; }} .best {{ font-weight:700; }} .dim {{ color:var(--muted); }}
.sw {{ display:inline-block; width:10px; height:10px; border-radius:2px; margin-right:6px; }} .sw.q,.b.q {{ background:var(--q); fill:var(--q); }}
.sw.c1,.b.c1 {{ background:var(--c1); fill:var(--c1); }} .sw.c2,.b.c2 {{ background:var(--c2); fill:var(--c2); }} .sw.c3,.b.c3 {{ background:var(--c3); fill:var(--c3); }}
.pill {{ font-size:.75rem; font-weight:600; padding:1px 8px; border-radius:999px; }} .pill.ok {{ background:var(--good-soft); color:var(--good); }} .pill.bad {{ background:var(--bad-soft); color:var(--bad); }}
.charts {{ display:grid; grid-template-columns:repeat(auto-fill,minmax(300px,1fr)); gap:12px; margin-top:12px; }}
.chart {{ background:var(--surface); border:1px solid var(--rule); border-radius:6px; padding:12px; min-width:0; }} .chart svg {{ width:100%; height:auto; }}
.bl {{ fill:var(--ink2); font-size:12px; }} .bv {{ fill:var(--ink2); font-family:var(--m); font-size:11px; }}
code,pre {{ font-family:var(--m); font-size:.85rem; }} pre {{ background:var(--surface); border:1px solid var(--rule); padding:10px; border-radius:6px; overflow-x:auto; }}
.tiles {{ display:grid; grid-template-columns:repeat(auto-fill,minmax(220px,1fr)); gap:12px; }} .tile {{ background:var(--surface); border:1px solid var(--rule); border-radius:6px; padding:14px; }} .tile .big {{ font-size:2rem; font-weight:700; font-variant-numeric:tabular-nums; }} .tile .lbl {{ color:var(--ink2); font-size:.85rem; }} .adv {{ display:block; font-size:.75rem; color:var(--muted); }} .adv.good {{ color:var(--good); }} .adv.bad {{ color:var(--bad); }}
</style></head><body>"""

BODY = """<div class="wrap">
<div class="meta">ffwd-quiver-bench · {date} · {host}</div>
<h1>{title}: {kind}</h1>
<p class="lead">The same synthetic log data sent to each engine in turn on this machine, each limited to {cpus} CPU cores and {mem} of memory with data on local disk (Quiver in {quiver_mode} mode). Every engine runs its vendor-recommended configuration, and first had to return the correct answer to every query on a fixed dataset; an engine that failed shows no timings.</p>
<div class="tiles">{tiles}</div>
<h2>Correctness</h2><div class="tbl"><table><thead><tr><th></th>{head}</tr></thead><tbody>{correct}</tbody></table></div>
{sections}
<h2>How each engine was configured</h2><ul>{config}</ul>
<h2>About these results</h2><ul>{caveats}</ul>
<h2>Reproduce</h2><pre>{repro}</pre>
<p class="meta">Preset {preset}. Sizes are binary (1 GiB = 1,073,741,824 bytes). Product names are trademarks of their owners.</p>
</div></body></html>
"""

if __name__ == "__main__":
    print(build(sys.argv[1]))
