# ffwd-quiver-bench

Compare FFWD Quiver with the database you use today, on your own machine, in about 30 minutes.

This is an agent skill: you ask your coding agent to run it, it asks which database to test,
runs FFWD's showcase scenarios (high-volume log ingest, and dashboards querying data while it
is still arriving) and hands you a one-page HTML report. You can also run it by hand.

Today it compares FFWD Quiver with **ClickHouse** and **Elasticsearch**.

## What you need

On the machine that runs the test (yours, or a Linux server over SSH):

- Docker with Compose v2 (Docker Desktop on macOS, Docker Engine on Linux)
- Python 3.8 or later (standard library only) and bash: macOS or Linux
- 5 CPU cores and 4 GiB of memory available to Docker, 20 GiB of free disk
- Internet access to ghcr.io, Docker Hub and docker.elastic.co (a few GB on the first run)

No database installs, no compilers, no test data, no open ports: everything runs in
containers on a private Docker network, with data on local disk under `kit/.data`.

`./bench doctor --vs clickhouse` checks all of this before anything runs.

## Install

With Claude Code, install it as a skill:

```bash
git clone https://github.com/ys1173/ffwd-quiver-bench ~/.claude/skills/ffwd-quiver-bench
```

Then ask: *"I want to test a database against FFWD Quiver."*

With another agent, clone it anywhere and tell the agent to read `SKILL.md` in that folder.

If the images are private, log in to the registry once (you type a GitHub token with
`read:packages`; Docker stores it, the kit never sees it):

```bash
docker login ghcr.io -u <your GitHub user>
```

## Run it by hand

```bash
./bench doctor --vs clickhouse                       # check this machine
./bench run --vs clickhouse --preset quick           # ~30 min for Quiver + one database
./bench remote user@host --vs clickhouse             # the same, on a Linux machine over SSH
./bench clean                                        # stop containers, delete engine data
```

The report is written to `runs/<timestamp>-logs-<preset>/report.html`.

| Preset | Per database | Use |
|---|---|---|
| `smoke` | ~7 min | setup check only; its report shows no performance figures |
| `quick` | ~14 min | the usual comparison |
| `standard` | ~25 min | larger volumes |

## How the comparison is kept fair

- Every database runs its vendor-recommended configuration (documented in the report), under
  the same CPU and memory caps, one at a time on the same machine.
- Before any timing counts, each database must return the correct answer to every query on a
  fixed dataset whose answers are known. A database that fails shows no timings.
- The load generator and the queries are the same for every database; their source is in
  `kit/loaders`.
- FFWD chose the scenarios to show Quiver's strongest workloads; the report says so. You can
  add your own scenario (`REFERENCE.md`, "Adding a scenario").

`REFERENCE.md` covers the scenarios, presets, configurations, settings and how to add a
scenario or a database.

## Images

The kit pulls two images of its own from the GitHub Container Registry, pinned by digest in
`kit/images.json`: `ghcr.io/ys1173/ffwd-quiver` (FFWD Quiver) and
`ghcr.io/ys1173/ffwd-quiver-bench-loader` (the load generator, built from `kit/loaders`).
ClickHouse and Elasticsearch are pulled unmodified from their vendors' registries.

---

FFWD and FFWD Quiver are trademarks of core0. ClickHouse is a registered trademark of
ClickHouse, Inc. Elasticsearch is a trademark of Elasticsearch B.V., registered in the U.S.
and in other countries. Other product names are trademarks of their respective owners; their
use here does not imply endorsement.
