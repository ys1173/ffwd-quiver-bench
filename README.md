# Bench test FFWD Quiver against your telemetry database

**FFWD Quiver**, from core0, is a telemetry database designed for the workloads that push
conventional databases to their limits. This kit runs it side by side with the database you
use today, on your own hardware, so you can see how the two compare.

> [!IMPORTANT]
> **Evaluation build, not for production.** The FFWD Quiver image in this kit runs in
> **standalone mode** (a single process with data on local disk), for benchmarking only. It
> is not suitable for production use. For a production version of FFWD Quiver, contact core0
> at **[info@core0.io](mailto:info@core0.io)**.

<table>
<tr>
<td width="33%" valign="top">

### High log volume

Designed to ingest logs at very high rates on modest hardware, with every row acknowledged
and stored, and a small CPU and memory footprint per row.

</td>
<td width="33%" valign="top">

### High metric cardinality

Designed to hold millions of active series without a matching growth in memory, queried
with PromQL through a Prometheus-compatible API.

</td>
<td width="33%" valign="top">

### Fast queries

Built to keep dashboards and searches fast while data is still arriving: columnar storage
with bloom filters, on an Apache Arrow and DataFusion engine.

</td>
</tr>
</table>

One engine for logs, metrics and traces, queried with SQL or PromQL, with data stored in
open Apache Parquet files.

---

## About this kit

Published benchmarks rarely reflect your hardware. This kit is an agent skill: a coding
agent runs FFWD Quiver and your database through the same tests on a machine you choose, in
about 30 minutes, and produces a one-page report. It currently compares FFWD Quiver with the
ClickHouse® database and Elasticsearch on log ingest and query performance.

> *"I want to test my database against FFWD Quiver."* That one sentence to the agent starts
> it.

---

## How the kit works

```mermaid
flowchart LR
    ask(["You ask your agent:<br/>'Test my database<br/>against FFWD Quiver'"]) --> machine
    subgraph machine["Your machine or Linux server (Docker)"]
        direction TB
        loader["Load generator<br/>same data, same queries,<br/>same CPU and memory caps"] --> quiver[("FFWD Quiver")]
        loader --> other[("Your database")]
    end
    machine --> gate{"Correct<br/>answers?"}
    gate -- yes --> report["Side-by-side<br/>HTML report"]
    gate -. no .-> fail["Timings<br/>withheld"]
```

1. **Your agent asks which database** you want to compare, and checks your machine is ready.
2. **Every database gets the same deal**: the same CPU and memory caps, the same synthetic
   log data, the same dashboard queries, one database at a time.
3. **Correctness first.** Before any timing counts, each database must return the right
   answers on a dataset whose answers are known. Fast but wrong doesn't count.
4. **Three real-world scenarios** run in turn:
   - **Peak ingest**: 32 log shippers sending as fast as they can.
   - **Bulk ingest**: a few pipelines sending large batches.
   - **Steady ingest with live dashboards**: a constant stream while five typical dashboard
     queries run against the data as it arrives.
5. **You get a report** with each result, side by side, and exactly how every database was
   configured.

Nothing leaves your machine, nothing is installed outside Docker, and `./bench clean` removes
it all afterwards.

---

## Get started

**With Claude Code**, install it as a skill and ask:

```bash
git clone https://github.com/ys1173/ffwd-quiver-bench ~/.claude/skills/ffwd-quiver-bench
```

> *"I want to test a database against FFWD Quiver."*

**With another agent**, clone the repo anywhere and tell your agent to read `SKILL.md`.

**By hand:**

```bash
./bench doctor --vs clickhouse                       # is this machine ready?
./bench run --vs clickhouse --preset quick           # ~30 min for FFWD Quiver + one database
./bench remote user@server --vs clickhouse           # run it on a Linux server over SSH
./bench clean                                        # stop everything, delete test data
```

The report lands in `runs/<timestamp>-logs-<preset>/report.html`.

| Preset | Time per database | Use it for |
|---|---|---|
| `smoke` | ~7 min | checking the setup (no performance figures) |
| `quick` | ~14 min | the comparison |
| `standard` | ~25 min | larger volumes |

### What you need

- macOS or Linux, with Docker and Compose v2 (Docker Desktop on macOS, Docker Engine on Linux)
- Python 3.8 or later
- 5 CPU cores and 4 GiB of memory available to Docker, and 20 GiB of free disk
- Internet access to ghcr.io, Docker Hub and docker.elastic.co (a few GB on the first run)

No database installs, no compilers, no test data to prepare, no ports opened. A laptop works;
a Linux server you own works too, run directly or from your laptop over SSH. The images
are public: no registry login needed.

---

## Method

- **Vendor-recommended configurations**, listed in every report. No database is detuned.
- **Free editions only**: ClickHouse server and Elasticsearch on its free Basic licence.
- **Same caps, same data, same queries** for every database, one at a time.
- **Correctness gate** before any timing counts.
- **Open method**: the load generator and queries are in [`kit/loaders`](kit/loaders); the
  scenarios are in [`kit/scenarios.py`](kit/scenarios.py).
- **Scope stated up front**: the scenarios focus on high-volume log ingest and live
  queries, the workloads FFWD Quiver is designed for, and every report says so. Other
  workloads can be added as your own scenarios ([`REFERENCE.md`](REFERENCE.md), "Adding a
  scenario").

[`REFERENCE.md`](REFERENCE.md) covers presets, configurations, settings, remote runs and how to
add a scenario or a database. Images are pinned in [`kit/images.json`](kit/images.json); the
other databases come unmodified from their vendors' registries.

---

## Production use

The kit's FFWD Quiver image is a standalone evaluation build, intended only for running
these comparisons. For production deployments of FFWD Quiver, contact core0 at
[info@core0.io](mailto:info@core0.io).

---

<sub>FFWD and FFWD Quiver are trademarks of core0. ClickHouse is a registered trademark of
ClickHouse, Inc. Elasticsearch is a trademark of Elasticsearch B.V., registered in the U.S.
and in other countries. This kit is not affiliated with or endorsed by ClickHouse, Inc. or
Elasticsearch B.V.</sub>
