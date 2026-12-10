# FFWD Quiver: see the difference on your own hardware

**FFWD Quiver** is a telemetry database built for the firehose: millions of log lines a
second, dashboards that stay fast while the data is still arriving, and a fraction of the
CPU and memory you budget for today.

Don't take our word for it. This kit lets your coding agent put FFWD Quiver side by side
with the database you run today, on your own machine, in about 30 minutes, and hand you
the report.

> *"I want to test my database against FFWD Quiver."* That one sentence to your agent is
> all it takes.

---

## Why FFWD Quiver

| | |
|---|---|
| **Built for high-volume ingest** | About a million log rows a second on just 2 CPU cores, with every row acknowledged and stored. |
| **Lean on resources** | Less CPU and memory per row stored, so the same volume fits on smaller nodes, or the same nodes take far more. |
| **Fast dashboards during ingest** | Queries keep their speed while data streams in: no waiting for the ingest peak to pass. |
| **Compact, open storage** | Columnar Apache Parquet files with bloom filters for fast lookups, built on Apache Arrow and DataFusion. |
| **Logs and metrics, SQL and PromQL** | One engine for both signals, queried with SQL or through a Prometheus-compatible query API. |

### What we measured

FFWD Quiver against the ClickHouse® database and Elasticsearch, each held to the same
2 CPU cores and 2 GiB of memory, using this kit's `quick` preset:

| On the same 2-core, 2 GiB node | FFWD Quiver | ClickHouse | Elasticsearch |
|---|---|---|---|
| Log rows ingested per second (32 writers) | **1,009,000** | 487,000 | 45,000 |
| CPU time per million rows | **1.9 core-s** | 4.3 core-s | 29.0 core-s |
| Average memory while ingesting | **307 MiB** | 641 MiB | 1,447 MiB |
| Write acknowledged in (median) | **144 ms** | 308 ms | 2,605 ms |
| Dashboard queries while ingesting | **baseline** | 1.4–3.3× slower (5 queries) | 1.7–3.6× slower (4 queries compared) |
| Disk used for the same data | **580 MiB** | not compared | 2.5 GiB |

That's **2× the ingest of ClickHouse and 22× that of Elasticsearch**, at a fraction of the
CPU. On a Linux server (AWS Graviton, c7g.2xlarge) FFWD Quiver led ClickHouse on every
measure in the kit, ingesting 1.85× faster.

<sub>FFWD Quiver 2fdc7ee, ClickHouse 26.10.3.7, Elasticsearch 9.5.6 (free Basic licence), each
in its vendor-recommended configuration with data on local disk. Apple M4 Max under Docker
Desktop, 10 December 2026, `quick` preset (4M-row bursts; 20,000 rows/s for 5 minutes with
live queries). Synthetic logs from the kit's generator. Your numbers will differ, which is
the point of running it yourself.</sub>

---

## How the kit works

```mermaid
flowchart LR
    you(["You: 'Test my database<br/>against FFWD Quiver'"]) --> agent["Your coding agent<br/>reads SKILL.md"]
    agent --> bench["./bench run"]
    subgraph machine["Your machine or Linux server, in Docker"]
        direction TB
        loader["Load generator<br/>same data, same queries"] --> quiver[("FFWD Quiver")]
        loader --> other[("Your database<br/>ClickHouse or Elasticsearch")]
    end
    bench --> machine
    machine --> gate{"Answer check:<br/>correct results?"}
    gate -- yes --> report["One-page HTML report"]
    gate -- no --> fail["Timings withheld<br/>for that database"]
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
a Linux server you own works too, run directly or from your laptop over SSH.

While the images are private, log in once (you type a GitHub token with `read:packages`;
Docker stores it, the kit never sees it):

```bash
docker login ghcr.io -u <your GitHub user>
```

---

## Fair by design

- **Vendor-recommended configurations**, listed in every report. No database is detuned.
- **Free editions only**: ClickHouse server and Elasticsearch on its free Basic licence.
- **Same caps, same data, same queries** for every database, one at a time.
- **Correctness gate** before any timing counts.
- **Open method**: the load generator and queries are in [`kit/loaders`](kit/loaders); the
  scenarios are in [`kit/scenarios.py`](kit/scenarios.py).
- **Transparent about scope**: FFWD chose these scenarios to show FFWD Quiver's strongest
  workloads, and the report says so. Want to test something else? Add your own scenario
  ([`REFERENCE.md`](REFERENCE.md), "Adding a scenario").

[`REFERENCE.md`](REFERENCE.md) covers presets, configurations, settings, remote runs and how to
add a scenario or a database. Images are pinned in [`kit/images.json`](kit/images.json); the
other databases come unmodified from their vendors' registries.

---

<sub>FFWD and FFWD Quiver are trademarks of core0. ClickHouse is a registered trademark of
ClickHouse, Inc. Elasticsearch is a trademark of Elasticsearch B.V., registered in the U.S.
and in other countries. Core0 is not affiliated with or endorsed by ClickHouse, Inc. or
Elasticsearch B.V.</sub>
