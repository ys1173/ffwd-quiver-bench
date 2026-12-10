# Bench test FFWD Quiver against your telemetry database

**FFWD Quiver** is a telemetry database built for the workloads that push the database you
run today to its limits.

<table>
<tr>
<td width="33%" valign="top">

### High log volume

Ingests logs at firehose rates on modest hardware, with every row acknowledged and stored,
and far less CPU and memory per row. Absorb your peaks without adding nodes.

</td>
<td width="33%" valign="top">

### High metric cardinality

Millions of active series without the memory blow-up. Label every metric the way you need,
and query it with PromQL through a Prometheus-compatible API.

</td>
<td width="33%" valign="top">

### Fast queries

Dashboards and searches stay fast, even while data is still streaming in. Columnar storage
with bloom filters, on an Apache Arrow and DataFusion engine.

</td>
</tr>
</table>

One engine for logs and metrics, queried with SQL or PromQL, storing data in open Apache
Parquet files.

---

## See it for yourself

Benchmarks on a vendor's website only go so far. This kit lets your coding agent put
FFWD Quiver side by side with your own database, on your own machine or server, in about
30 minutes, and hand you the report. Today it compares FFWD Quiver with the ClickHouse®
database and Elasticsearch on log ingest and query performance.

> *"I want to test my database against FFWD Quiver."* That one sentence to your agent is
> all it takes.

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
