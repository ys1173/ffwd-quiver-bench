# ffwd-quiver-bench reference

## What the kit shows

FFWD's showcase of FFWD Quiver on the workloads it is built for: high-volume log ingest, and
dashboards querying data while it is still arriving. The scenarios, and the measures each one
reports, were chosen by FFWD from measurements on a 2-core / 2 GiB node. Some measures are
reported only against particular databases (`measures_vs`, `queries_vs` in
`kit/scenarios.py`). The report shows every declared measure as it comes out on the machine it
runs on; nothing is removed at run time.

## What one run does

For FFWD Quiver and then each database named with `--vs`, one at a time, on this machine:

1. **Answer gate.** Start the engine fresh, load 200,000 rows with fixed timestamps, run the
   five queries, and compare every answer with the truth computed from the generated rows
   (`qbench gate`). An engine with any wrong answer gets no timings.
2. **Scenarios**, each on a fresh, empty engine:

| Scenario | Load | Reported |
|---|---|---|
| Peak ingest | 32 writers, 5,000-row batches, as fast as accepted, up to 4M rows (quick) | rows/s stored, CPU per million rows, memory average and peak, write acknowledgement |
| Bulk ingest | 4 writers, 50,000-row batches, as fast as accepted, up to 4M rows | as peak |
| Steady ingest with live dashboards | 20,000 rows/s from 16 writers for 5 min; the five queries run repeatedly during the ingest, and again after it | CPU per million rows; query times while ingesting; per database: query times after ingest (ClickHouse), memory and storage (Elasticsearch) |

After each burst the kit checks that every acknowledged row is stored (`qbench verify`).

Data: a 1M-row pool of synthetic log rows (11 columns, ~390 B each: service, host, level,
status, duration, path, trace and span IDs, message, attributes), replayed with fresh
timestamps and IDs. Queries:

- Q1 count and average duration for one service, last 5 minutes
- Q2 newest 100 errors for one service
- Q3 every row for one trace ID
- Q4 per-minute 5xx count for one service, last 10 minutes
- Q5 latest 1,000 requests from one host, last 2 minutes

CPU and memory are sampled every second from Docker (engine container only).

## Presets

| | smoke | quick | standard |
|---|---|---|---|
| Burst size | 1M rows | 4M rows | 10M rows |
| Steady rate, length | 10,000 rows/s, 2 min | 20,000 rows/s, 5 min | 50,000 rows/s, 10 min |
| Query runs | 3 | 10 | 20 |
| Caps per engine | 2 cores / 2 GiB | 2 cores / 2 GiB | 2 cores / 2 GiB |
| Time per engine | ~7 min | ~14 min | ~25 min |

`smoke` checks the setup: its report shows the answer gate, rows stored and whether each
scenario ran, but no performance figures, because 1M rows and 3 query runs are too few to
compare engines. The raw measurements stay in the run folder for debugging.

## Configuration of each engine

- Same caps (`ENGINE_CPUS`, `ENGINE_MEM`) and local disk for every engine; one engine at a time.
- Each competitor runs its free / open-source edition with the vendor's recommended settings,
  recorded with links in `kit/engines/<name>/engine.json` and printed in the report:
  - ClickHouse: asynchronous inserts (`async_insert=1`, `wait_for_async_insert=1`). After the
    run the kit reads `system.query_log` and prints the settings the inserts actually used.
  - Elasticsearch: free Basic licence, logsdb index mode, heap = 50% of the memory cap (Elastic's
    guidance), disk watermarks as free space. Bulk back-pressure (HTTP 429) is retried with
    exponential backoff as Elastic's own clients do; acknowledgement time includes retries.
- Quiver runs in standalone mode (one process, local disk).
- Every engine answers the same queries: Q3 uses the same trace IDs everywhere.
- The load generator runs in its own container with its own CPU allowance.

## Reading the report

- **Headline tiles**: Quiver against each database on peak ingest rate, CPU per million rows
  at peak, and dashboard query speed while ingesting (geometric mean over the queries shown).
- Each scenario table shows the measured values; under each competitor's value, Quiver's
  advantage computed from the numbers ("Quiver 2.2× higher", or "Quiver 1.1× more" when it
  is behind). Under 5% reads "about the same".
- **CPU time per million rows**: average cores used × seconds, divided by millions of rows
  stored. Lower means cheaper ingest.
- **Write acknowledged, typical**: median time from sending a batch to the engine confirming
  it is stored.
- **Killed: out of memory**: the engine exceeded its memory cap in that scenario; a result.
- Sizes are binary: 1 GiB = 1,073,741,824 bytes.

## Adding a scenario

Customers can add their own test. Add an entry to `LOGS` in `kit/scenarios.py`:

```python
{
    "id": "mine",                       # folder name in the run
    "kind": "burst",                    # burst: as fast as accepted up to the preset's row count
                                        # steady: fixed rate, queries during and after
    "title": "My scenario",
    "what": "One sentence shown in the report.",
    "load": {"concurrency": 8, "batch_rows": 1000},   # steady may also set "rate"
    "measures": ["rate", "cpu_per_m", "mem_avg"],      # any keys of MEASURES
},
```

Then run `./bench run --vs <engines> --preset quick` as usual. A scenario the customer adds is
reported the same way as the packaged ones.

## Running on a remote machine

`./bench remote HOST ...` runs the same comparison on a Linux machine over SSH:

| Command | Does |
|---|---|
| `./bench remote HOST --doctor --vs E` | copy the kit to the host, run the machine check there |
| `./bench remote HOST --vs E --preset P` | copy, check, start the run detached (nohup), stream its log, copy `runs/<id>` back |
| `./bench remote HOST --attach` | follow a run already started (after a dropped connection) and fetch it |
| `./bench remote HOST --clean` | stop the kit's containers on the host and delete engine data |

- HOST is anything `ssh` accepts. SSH runs with `BatchMode=yes`: it never prompts for a
  password. `BENCH_SSH_OPTS` adds options (e.g. `-i ~/.ssh/key.pem -p 2222`);
  `BENCH_REMOTE_DIR` sets the folder on the host (default `~/ffwd-quiver-bench`).
- The host needs Linux, Docker Engine with Compose v2, python3 and rsync, and the user in the
  `docker` group. This machine needs ssh and rsync.
- The host pulls the images itself; if they are private, log in on the host once
  (`docker login ghcr.io`). `QUIVER_IMAGE`, `LOADER_IMAGE`, `BENCH_BUILD_LOADER` and
  `QUIVER_MODE` are passed on; an image override that exists only on this machine is copied
  over (`docker save | docker load`) when the architectures match.

## Known limits

- Synthetic data, single node, short runs: results describe this machine and these settings.
- One run per scenario, engines in a fixed order (Quiver first); variation is not shown.
- Quiver's results depend on the Quiver build pinned in `kit/images.json`; the report records
  the exact image used.
- On macOS, Docker runs in a VM: absolute numbers are lower than on Linux servers.

## Settings

| Variable | Default | Meaning |
|---|---|---|
| `QUIVER_IMAGE` | from `kit/images.json` | run this Quiver image instead (e.g. a local build) |
| `LOADER_IMAGE` | from `kit/images.json` | run this load-generator image instead |
| `BENCH_BUILD_LOADER` | – | `1`: build the load generator from `kit/loaders` instead of pulling it |
| `QUIVER_MODE` | `standalone` | `standalone` (local disk) |

## Images

The kit runs two images of its own, pinned by digest in `kit/images.json`, so every run of a
given kit version uses exactly the same builds:

| Image | What it is |
|---|---|
| `ghcr.io/ys1173/ffwd-quiver` | FFWD Quiver, tagged with the Quiver revision |
| `ghcr.io/ys1173/ffwd-quiver-bench-loader` | the load generator and query runner, built from `kit/loaders` in this repo |

Both are published for linux/amd64 and linux/arm64. ClickHouse and Elasticsearch come from
their vendors' own registries (Docker Hub, docker.elastic.co), unmodified. Maintainers publish
new builds with `tools/publish-images.sh`, which rewrites `kit/images.json`.

## Self-test (kit developers)

`BENCH_SELFTEST_TAMPER=<engine> ./bench run --vs <engine> --preset smoke` alters one batch of
that engine's gate data, so its gate must fail: the run should report "Wrong answers in the
gate" for it and show none of its timings.

## Adding a database

Not in this version. Planned: a declarative adapter (image, vendor config with doc links, an
ingest protocol the load generator already speaks, query texts) that must pass the answer
gate before any timing counts.
