---
name: ffwd-quiver-bench
description: Run FFWD's log-ingest showcase of FFWD Quiver against another database on the user's own machine and produce a comparison report. Use when the user wants to test, compare or benchmark a database (ClickHouse, Elasticsearch, or another) against FFWD Quiver, or asks how Quiver performs against the database they use today.
---

# FFWD Quiver benchmark

You run FFWD's showcase comparison between FFWD Quiver and the database the user names, on
their machine, and hand them a one-page HTML report. It covers the workloads Quiver is built
for: high-volume log ingest, and dashboards querying data while it is still arriving. Every
engine runs its vendor-recommended configuration with the same CPU and memory caps, and must
first pass a correctness check. The scripts do the engineering; your job is to talk to the
user, run one command, watch it, and explain the result.

All commands run from this skill's folder (the folder holding this file).

## 1. Ask which database

Start by asking exactly:

> **Which database do you want to test against FFWD Quiver?**

Then run `./bench engines` and compare their answer with the list:

- **Listed for the logs workload** (today: ClickHouse, Elasticsearch): go on.
- **Not listed**: say plainly that this version of the kit can't test it yet and list the
  ones it can. Do not improvise an adapter or a substitute. If they name a hosted-only service
  (Datadog, Splunk Cloud, New Relic and the like), explain it can't run on their machine.
- **Licence**: the kit uses only free / open-source editions (ClickHouse server, Elasticsearch
  on its free Basic licence). Never enable a trial or a paid feature.

If they named more than one database, they can all run in one go (`--vs clickhouse,elasticsearch`).

## 2. Choose the machine

Ask:

> **Run the test on this machine, or on a remote Linux machine over SSH?**

A remote machine is the better choice when this one has no Docker (for example a cloud or
sandboxed agent), when Docker Desktop isn't allowed, or when the user wants results on
server hardware. Tell them it needs Linux with Docker Engine and Compose v2, python3 and rsync,
at least 5 cores, 8 GB of memory and 20 GB free disk, and a user in the `docker` group. Ask
for the SSH target (`user@host` or an alias from their `~/.ssh/config`). Warn against a host
that serves production traffic: the test keeps two of its cores busy.

For a remote machine, use `./bench remote <host> ...` everywhere below in place of
`./bench ...` (shown in section 3). It uses the user's own SSH keys and agent. Never ask for
a password or private key and never type one: if SSH is refused, tell the user to set up
key-based access (`ssh-copy-id`, or an entry in `~/.ssh/config`) and try again. If their key
is not the default, set `BENCH_SSH_OPTS="-i <path to key>"`.

## 3. Check the machine

Run `./bench doctor --vs <engines>` (remote: `./bench remote <host> --doctor --vs <engines>`)
and read it back in plain words. If anything fails, tell
the user exactly what to fix (start Docker, free disk space, give Docker more memory) and
stop until it passes.

Then ask which run they want, with the total time for their engines (Quiver counts as one):

> **How long a run do you want?** `smoke` (about 7 minutes per engine: a setup check only,
> its report shows no performance figures), `quick` (about 14 minutes per engine, the usual
> choice) or `standard` (about 25 minutes per engine, larger volumes).

For Quiver against one database, `quick` takes about 30 minutes in all. Suggest `quick`.

The first run pulls the FFWD Quiver and load-generator images from the GitHub Container
Registry (ghcr.io), plus the other databases' official images: a few GB, once. If the doctor
says the images are private, ask the user to log in once with
`docker login ghcr.io -u <their GitHub user>` and a GitHub token with `read:packages`. They
type the token themselves; never ask for it, see it or pass it on. For a remote machine, they
log in on that machine.

## 4. Run

```
./bench run --vs <engines> --preset quick
./bench remote <host> --vs <engines> --preset quick      # on a remote machine
```

Remote runs copy the kit to `~/ffwd-quiver-bench` on the host, start the run there in the
background, stream its progress here, and copy the finished run back into `runs/`. If the
connection drops, the run carries on; `./bench remote <host> --attach` follows it again and
fetches the report. If the doctor asks for `vm.max_map_count`, give the user the `sudo`
command it prints; don't run sudo yourself.

It prints a line per step, starting `[bench HH:MM:SS]`: for each engine the answer gate, then
the three scenarios (peak ingest, bulk ingest, steady ingest with live dashboards), then the
engine's status. Leave it running in the background and pass each step on to the user in a
few words. What each outcome means:

| Line | Meaning | What you do |
|---|---|---|
| `answer gate` then `WRONG ANSWERS` | That engine returned a wrong answer on the fixed check dataset | Its timings are excluded by design. Say so; do not rerun to make it pass. |
| `killed: out of memory` | The engine exceeded its memory cap in that scenario | A result, not an error: the kit moves on to the next scenario with a fresh engine. Report it. |
| `command failed` | A tool or Docker problem | Read the message; fix the cause (Docker stopped, disk full) and run again. |

Do not change engine settings, caps or presets to change an outcome. If the user asks for
different caps, say that every engine must get the same ones and that the report records them.

## 5. Report

When it finishes, the last line is `[bench HH:MM:SS] report: <absolute path>/report.html`.
Give the user that path and open it in their browser if you can (`open <path>` on macOS,
`xdg-open <path>` on Linux). Then summarise in 3–5 lines from the report: the headline
figures at the top, then one line per scenario. Use the report's own numbers and wording;
don't add figures from anywhere else. If a measure in the report came out against Quiver on
this machine, say so in the same plain words. Point to "About these results" at the end.

After a `smoke` run the report is a setup check: say whether every engine passed the answer
gate, stored every row and ran each scenario, and offer a `quick` run for the comparison.
Don't quote performance figures from a smoke run, including from the files in its run folder.

If the user asks about workloads this kit doesn't cover, say it focuses on high-volume log
ingest and live queries, and that they can add their own scenario (REFERENCE.md, "Adding a
scenario"); offer to help them add it.

Earlier runs stay in `runs/`, one folder each; talk only about the run you just made unless
the user asks to compare.

Then offer `./bench clean` (remote: `./bench remote <host> --clean`): it deletes the engines'
data (several GB) and stops any kit containers still running. Reports in `runs/` are kept.

## Rules

- The report is for the user's own evaluation. Don't publish it or post the numbers publicly.
- Every engine gets the same CPU and memory caps on the same machine. Never tune one engine
  differently from the configuration in `kit/engines/<name>/`.
- Never report timings from an engine that failed the answer gate.
- Run the scenarios as packaged. Add a new scenario only when the user asks for one.
- Results describe this machine and these settings only; say so if asked to generalise.

See `REFERENCE.md` for the method, what each number means, and known limits.
