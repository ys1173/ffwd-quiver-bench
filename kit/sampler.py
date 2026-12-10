#!/usr/bin/env python3
"""qbench resource sampler.

Streams per-container stats from the Docker Engine API (unix socket) and writes one CSV
row per container per second, plus Garage bucket size every 5 s. On SIGINT/SIGTERM it
stops cleanly and writes summary.json (overall + per phase).

Python 3.8+ stdlib only. Works against Docker on Linux and macOS (Docker Desktop,
Colima, OrbStack: the socket is auto-detected).

Output files (in --out DIR):
  resources.csv  ts,time,container,cpu_cores,mem_bytes,mem_limit,net_rx_bytes,net_tx_bytes,
                 blk_read_bytes,blk_write_bytes
  garage.csv     ts,time,bucket,bytes,objects
  phases.csv     phase,start_ts,end_ts         (written by the orchestrator, read here)
  host.csv       whole-machine CPU / memory    (written by hostsampler.py, read here if present)
  summary.json   avg/p50/p95/max per container, first/last/max per bucket, and (when host.csv
                 exists) "host": avg/p50/p95/max of cpu_pct, cpu_busy_cores, mem_used_bytes;
                 overall + per phase

  ts is epoch seconds (float, ms resolution), time is the same instant in ISO-8601 UTC.
  cpu_cores: 1.0 == one full core busy (cpu_usage delta / wall-clock delta between the two
  stats samples, i.e. the same maths as `docker stats` but not multiplied by 100 and not
  divided by host CPUs).
  mem_bytes: working set = usage - inactive_file (cgroup v2 `inactive_file`, v1
  `total_inactive_file`), same definition `docker stats` uses.
  net/blk columns are cumulative counters since the container started; the summary reports
  the sum of positive deltas (so a container restart does not produce negative totals).

Usage:
  sampler.py --out DIR [--containers 'qbench-*' | a,b,c] [--buckets quiver,clickhouse]
             [--garage-script PATH | --no-garage] [--local-dirs quiver,clickhouse]
             [--socket PATH] [--duration SECS]
  (--no-garage skips the Garage buckets only; engine-local dirs are still sized every 5 s as
  pseudo-buckets local:<name> in garage.csv -- Elasticsearch runs use this.)
  sampler.py --out DIR --summarize          # (re)compute summary.json from existing CSVs
  sampler.py --out DIR --mark NAME          # append an open phase marker "NAME,<now>," to
                                            # phases.csv (ends at the next marker/last sample)
Container names may be globs (fnmatch); matching containers are discovered continuously, so
the engine can be restarted or started late. Streams reconnect automatically.
"""
import argparse
import calendar
import csv
import fnmatch
import http.client
import json
import os
import queue
import re
import signal
import socket
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
DEFAULT_GARAGE_SCRIPT = os.path.join(HERE, "..", "infra", "garage-bucket-size.sh")
# The kit keeps engine state in kit/.data (override with SAMPLER_DATA_DIR).
DATA_DIR = os.environ.get("SAMPLER_DATA_DIR") or os.path.join(HERE, ".data")


def dir_size(path):
    """Allocated bytes and file count under `path`; unreadable entries are skipped
    (run the sampler with sudo on Linux if the engine's data dir is not world-readable)."""
    total = files = 0
    for root, _dirs, names in os.walk(path, onerror=lambda e: None):
        for n in names:
            try:
                st = os.lstat(os.path.join(root, n))
            except OSError:
                continue
            total += getattr(st, "st_blocks", 0) * 512 or st.st_size
            files += 1
    return total, files

RES_FIELDS = ["ts", "time", "container", "cpu_cores", "mem_bytes", "mem_limit",
              "net_rx_bytes", "net_tx_bytes", "blk_read_bytes", "blk_write_bytes"]
GARAGE_FIELDS = ["ts", "time", "bucket", "bytes", "objects"]


# ----------------------------------------------------------------------------- docker API

def find_socket(explicit=None):
    cands = []
    if explicit:
        cands.append(explicit)
    dh = os.environ.get("DOCKER_HOST", "")
    if dh.startswith("unix://"):
        cands.append(dh[len("unix://"):])
    home = os.path.expanduser("~")
    cands += ["/var/run/docker.sock",
              os.path.join(home, ".docker", "run", "docker.sock"),
              os.path.join(home, ".orbstack", "run", "docker.sock"),
              os.path.join(home, ".colima", "default", "docker.sock"),
              os.path.join(home, ".rd", "docker.sock")]
    for c in cands:
        if os.path.exists(c):
            return c
    raise SystemExit("sampler: no docker socket found (tried: %s); use --socket" % ", ".join(cands))


class UnixConn(http.client.HTTPConnection):
    def __init__(self, path, timeout=None):
        super().__init__("localhost", timeout=timeout)
        self._path = path

    def connect(self):
        s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        if self.timeout is not None:
            s.settimeout(self.timeout)
        s.connect(self._path)
        self.sock = s


def api_get_json(sock_path, path, timeout=5):
    c = UnixConn(sock_path, timeout=timeout)
    try:
        c.request("GET", path)
        r = c.getresponse()
        body = r.read()
        if r.status != 200:
            raise RuntimeError("GET %s -> %s" % (path, r.status))
        return json.loads(body)
    finally:
        c.close()


_TS_RE = re.compile(r"^(\d{4})-(\d\d)-(\d\d)T(\d\d):(\d\d):(\d\d)(?:\.(\d+))?Z?$")


def parse_docker_ts(s):
    """RFC3339 with up to 9 fractional digits -> epoch seconds (float), or None."""
    m = _TS_RE.match(s or "")
    if not m:
        return None
    y, mo, d, h, mi, se, frac = m.groups()
    if y == "0001":
        return None
    t = calendar.timegm((int(y), int(mo), int(d), int(h), int(mi), int(se)))
    return t + (float("0." + frac) if frac else 0.0)


def compute_sample(d):
    """Docker stats JSON -> dict of metrics, or None if the sample is unusable (first sample
    of a stream has an all-zero precpu_stats)."""
    cpu = d.get("cpu_stats") or {}
    pre = d.get("precpu_stats") or {}
    cu = (cpu.get("cpu_usage") or {}).get("total_usage")
    pu = (pre.get("cpu_usage") or {}).get("total_usage")
    t1 = parse_docker_ts(d.get("read"))
    t0 = parse_docker_ts(d.get("preread"))
    if not cu or not pu or t1 is None or t0 is None or t1 <= t0:
        return None
    cores = (cu - pu) / 1e9 / (t1 - t0)   # total_usage is in nanoseconds
    if cores < 0:
        cores = 0.0

    mem = d.get("memory_stats") or {}
    usage = mem.get("usage") or 0
    st = mem.get("stats") or {}
    # cgroup v1 -> total_inactive_file, cgroup v2 -> inactive_file
    inactive = st.get("total_inactive_file", st.get("inactive_file", 0)) or 0
    ws = usage - inactive if 0 <= inactive <= usage else usage

    rx = tx = 0
    for n in (d.get("networks") or {}).values():
        rx += n.get("rx_bytes", 0) or 0
        tx += n.get("tx_bytes", 0) or 0

    br = bw = 0
    for e in ((d.get("blkio_stats") or {}).get("io_service_bytes_recursive") or []):
        op = str(e.get("op", "")).lower()
        if op == "read":
            br += e.get("value", 0) or 0
        elif op == "write":
            bw += e.get("value", 0) or 0

    return {"cpu_cores": cores, "mem_bytes": ws, "mem_limit": mem.get("limit") or 0,
            "net_rx_bytes": rx, "net_tx_bytes": tx, "blk_read_bytes": br, "blk_write_bytes": bw}


# ----------------------------------------------------------------------------- sampling

class Sampler:
    def __init__(self, a):
        self.a = a
        self.sock = find_socket(a.socket)
        self.stop = threading.Event()
        self.q = queue.Queue()
        self.patterns = [p.strip() for p in a.containers.split(",") if p.strip()]
        self.workers = {}          # container name -> thread
        self.lock = threading.Lock()

    def matches(self, name):
        return any(fnmatch.fnmatchcase(name, p) for p in self.patterns)

    def discover(self):
        try:
            lst = api_get_json(self.sock, "/containers/json?all=0")
        except Exception as e:  # daemon hiccup: try again next tick
            print("sampler: discovery failed: %s" % e, file=sys.stderr)
            return
        for c in lst:
            for n in c.get("Names", []):
                name = n.lstrip("/")
                if self.matches(name):
                    self.ensure_worker(name)

    def ensure_worker(self, name):
        with self.lock:
            t = self.workers.get(name)
            if t is not None and t.is_alive():
                return
            t = threading.Thread(target=self.stream_worker, args=(name,), daemon=True)
            self.workers[name] = t
            t.start()

    def stream_worker(self, name):
        """One HTTP stats stream per container; reconnects when the container restarts."""
        while not self.stop.is_set():
            conn = None
            try:
                conn = UnixConn(self.sock, timeout=5)
                conn.request("GET", "/containers/%s/stats?stream=true" % name)
                r = conn.getresponse()
                if r.status != 200:
                    r.read()
                    if r.status == 404 and not self.matches_exact(name):
                        return
                    raise RuntimeError("status %s" % r.status)
                while not self.stop.is_set():
                    try:
                        line = r.readline()
                    except socket.timeout:
                        continue
                    if not line:
                        break                      # container stopped -> reconnect
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        s = compute_sample(json.loads(line))
                    except ValueError:
                        continue
                    if s is not None:
                        s["container"] = name
                        s["ts"] = time.time()
                        self.q.put(("res", s))
            except Exception:
                pass
            finally:
                if conn is not None:
                    try:
                        conn.close()
                    except Exception:
                        pass
            self.stop.wait(1.0)

    def matches_exact(self, name):
        return name in self.patterns

    def garage_loop(self):
        script = self.a.garage_script
        buckets = [] if self.a.no_garage else [b for b in self.a.buckets.split(",") if b]
        if buckets and not os.path.exists(script):
            print("sampler: %s not found; no Garage bucket sizes" % script, file=sys.stderr)
            buckets = []
        next_t = time.time()
        while not self.stop.is_set():
            for b in buckets:
                if self.stop.is_set():
                    break
                try:
                    out = subprocess.run([script, b], capture_output=True, text=True, timeout=20)
                    j = json.loads(out.stdout.strip().splitlines()[-1])
                    self.q.put(("garage", {"ts": time.time(), "bucket": j.get("bucket", b),
                                           "bytes": j.get("bytes", 0), "objects": j.get("objects", 0)}))
                except Exception as e:
                    print("sampler: garage size (%s) failed: %s" % (b, e), file=sys.stderr)
            # Engine-local disk (ClickHouse s3-disk metadata/cache, Quiver spill), reported as
            # pseudo-buckets `local:<engine>` so the storage comparison covers both tiers.
            for name in [d for d in self.a.local_dirs.split(",") if d]:
                path = os.path.join(DATA_DIR, name)
                if os.path.isdir(path):
                    nbytes, nfiles = dir_size(path)
                    self.q.put(("garage", {"ts": time.time(), "bucket": "local:" + name,
                                           "bytes": nbytes, "objects": nfiles}))
            next_t += self.a.garage_interval
            self.stop.wait(max(0.0, next_t - time.time()))
            if next_t < time.time():
                next_t = time.time()

    def writer(self):
        os.makedirs(self.a.out, exist_ok=True)
        rf = open(os.path.join(self.a.out, "resources.csv"), "w", newline="")
        gf = open(os.path.join(self.a.out, "garage.csv"), "w", newline="")
        rw, gw = csv.writer(rf), csv.writer(gf)
        rw.writerow(RES_FIELDS)
        gw.writerow(GARAGE_FIELDS)
        rf.flush(); gf.flush()
        while True:
            try:
                kind, s = self.q.get(timeout=0.5)
            except queue.Empty:
                if self.stop.is_set():
                    break
                continue
            iso = datetime.fromtimestamp(s["ts"], timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
            if kind == "res":
                rw.writerow(["%.3f" % s["ts"], iso, s["container"], "%.4f" % s["cpu_cores"],
                             s["mem_bytes"], s["mem_limit"], s["net_rx_bytes"], s["net_tx_bytes"],
                             s["blk_read_bytes"], s["blk_write_bytes"]])
                rf.flush()
            else:
                gw.writerow(["%.3f" % s["ts"], iso, s["bucket"], s["bytes"], s["objects"]])
                gf.flush()
        # drain
        while not self.q.empty():
            kind, s = self.q.get_nowait()
        rf.close(); gf.close()

    def run(self):
        os.makedirs(self.a.out, exist_ok=True)
        t_start = time.time()
        wt = threading.Thread(target=self.writer)
        wt.start()
        threading.Thread(target=self.garage_loop, daemon=True).start()   # buckets + local dirs

        def on_sig(signum, frame):
            self.stop.set()
        signal.signal(signal.SIGINT, on_sig)
        signal.signal(signal.SIGTERM, on_sig)

        print("sampler: socket=%s containers=%s out=%s" % (self.sock, self.a.containers, self.a.out),
              file=sys.stderr)
        while not self.stop.is_set():
            self.discover()
            if self.a.duration and time.time() - t_start >= self.a.duration:
                break
            self.stop.wait(2.0)
        self.stop.set()
        wt.join()
        write_summary(self.a.out)
        print("sampler: stopped; summary written to %s" % os.path.join(self.a.out, "summary.json"),
              file=sys.stderr)


# ----------------------------------------------------------------------------- summary

def pct(sorted_vals, p):
    if not sorted_vals:
        return None
    if len(sorted_vals) == 1:
        return sorted_vals[0]
    k = (len(sorted_vals) - 1) * p / 100.0
    lo = int(k)
    hi = min(lo + 1, len(sorted_vals) - 1)
    return sorted_vals[lo] + (sorted_vals[hi] - sorted_vals[lo]) * (k - lo)


def dist(vals):
    if not vals:
        return None
    s = sorted(vals)
    return {"avg": sum(s) / len(s), "p50": pct(s, 50), "p95": pct(s, 95), "max": s[-1]}


def counter_delta(vals):
    """Sum of positive increments (robust to counter resets on container restart)."""
    tot = 0
    for a, b in zip(vals, vals[1:]):
        if b > a:
            tot += b - a
    return tot


def read_csv(path):
    if not os.path.exists(path):
        return []
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def read_phases(out_dir, last_ts):
    rows = read_csv(os.path.join(out_dir, "phases.csv"))
    phases = []
    for i, r in enumerate(rows):
        try:
            s = float(r["start_ts"])
        except (KeyError, ValueError, TypeError):
            continue
        e = None
        try:
            e = float(r.get("end_ts") or "")
        except ValueError:
            pass
        if e is None:                          # open marker: ends at next marker / last sample
            nxt = None
            for r2 in rows[i + 1:]:
                try:
                    nxt = float(r2["start_ts"]); break
                except (KeyError, ValueError, TypeError):
                    pass
            e = nxt if nxt is not None else last_ts
        phases.append({"phase": r["phase"], "start_ts": s, "end_ts": e})
    return phases


def summarize_container(rows):
    cpu = [float(r["cpu_cores"]) for r in rows]
    mem = [float(r["mem_bytes"]) for r in rows]
    out = {"samples": len(rows), "cpu_cores": dist(cpu), "mem_bytes": dist(mem)}
    if rows:
        out["mem_limit"] = int(float(rows[-1]["mem_limit"]))
        for k in ("net_rx_bytes", "net_tx_bytes", "blk_read_bytes", "blk_write_bytes"):
            out[k + "_delta"] = counter_delta([int(float(r[k])) for r in rows])
    return out


def summarize_bucket(rows):
    if not rows:
        return {"samples": 0}
    b = [int(float(r["bytes"])) for r in rows]
    o = [int(float(r["objects"])) for r in rows]
    return {"samples": len(rows), "first_bytes": b[0], "last_bytes": b[-1], "max_bytes": max(b),
            "first_objects": o[0], "last_objects": o[-1], "max_objects": max(o)}


HOST_METRICS = ("cpu_pct", "cpu_busy_cores", "mem_used_bytes")


def summarize_host(rows):
    out = {"samples": len(rows)}
    for k in HOST_METRICS:
        vals = []
        for r in rows:
            try:
                vals.append(float(r[k]))
            except (KeyError, TypeError, ValueError):
                pass
        out[k] = dist(vals)
    if rows:
        try:
            out["ncpu"] = int(float(rows[-1]["ncpu"]))
            out["mem_total_bytes"] = int(float(rows[-1]["mem_total_bytes"]))
        except (KeyError, TypeError, ValueError):
            pass
    return out


def write_summary(out_dir):
    res = read_csv(os.path.join(out_dir, "resources.csv"))
    gar = read_csv(os.path.join(out_dir, "garage.csv"))
    host = []
    for r in read_csv(os.path.join(out_dir, "host.csv")):
        try:
            r["_t"] = float(r["ts"])
            host.append(r)
        except (KeyError, TypeError, ValueError):
            pass
    for r in res:
        r["_t"] = float(r["ts"])
    for r in gar:
        r["_t"] = float(r["ts"])
    last_ts = max([r["_t"] for r in res + gar] or [time.time()])
    phases = read_phases(out_dir, last_ts)

    def sel(rows, key, val):
        return [r for r in rows if r[key] == val]

    def in_phase(rows, name):
        wins = [(p["start_ts"], p["end_ts"]) for p in phases if p["phase"] == name]
        return [r for r in rows if any(s <= r["_t"] <= e for s, e in wins)]

    names = sorted({r["container"] for r in res})
    buckets = sorted({r["bucket"] for r in gar})
    pnames = []
    for p in phases:
        if p["phase"] not in pnames:
            pnames.append(p["phase"])

    summary = {
        "out_dir": os.path.abspath(out_dir),
        "first_ts": min([r["_t"] for r in res] or [None]) if res else None,
        "last_ts": last_ts if res else None,
        "phases": phases,
        "containers": {}, "garage": {},
    }
    for n in names:
        rows = sel(res, "container", n)
        ent = {"overall": summarize_container(rows), "phases": {}}
        for pn in pnames:
            ent["phases"][pn] = summarize_container(in_phase(rows, pn))
        summary["containers"][n] = ent
    for b in buckets:
        rows = sel(gar, "bucket", b)
        ent = {"overall": summarize_bucket(rows), "phases": {}}
        for pn in pnames:
            ent["phases"][pn] = summarize_bucket(in_phase(rows, pn))
        summary["garage"][b] = ent
    if host:                                  # whole machine (Linux hosts only)
        ent = {"overall": summarize_host(host), "phases": {}}
        for pn in pnames:
            ent["phases"][pn] = summarize_host(in_phase(host, pn))
        summary["host"] = ent
    tmp = os.path.join(out_dir, "summary.json.tmp")
    with open(tmp, "w") as f:
        json.dump(summary, f, indent=2)
    os.replace(tmp, os.path.join(out_dir, "summary.json"))
    return summary


# ----------------------------------------------------------------------------- main

def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--out", required=True, help="results directory (created if needed)")
    ap.add_argument("--containers", default="qbench-*",
                    help="comma-separated names or globs (default: qbench-*)")
    ap.add_argument("--buckets", default="quiver,clickhouse")
    ap.add_argument("--garage-script", default=DEFAULT_GARAGE_SCRIPT)
    ap.add_argument("--garage-interval", type=float, default=5.0)
    ap.add_argument("--no-garage", action="store_true")
    ap.add_argument("--local-dirs", default="quiver,clickhouse",
                    help="engine state dirs under bench/.data to size alongside Garage")
    ap.add_argument("--socket", default=None, help="docker socket path (auto-detected)")
    ap.add_argument("--duration", type=float, default=0, help="stop after N seconds (0 = until signalled)")
    ap.add_argument("--summarize", action="store_true", help="only recompute summary.json")
    ap.add_argument("--mark", metavar="NAME", help="append an open phase marker to phases.csv and exit")
    a = ap.parse_args()

    if a.mark:
        os.makedirs(a.out, exist_ok=True)
        p = os.path.join(a.out, "phases.csv")
        new = not os.path.exists(p)
        with open(p, "a") as f:
            if new:
                f.write("phase,start_ts,end_ts\n")
            f.write("%s,%.3f,\n" % (a.mark, time.time()))
        return
    if a.summarize:
        write_summary(a.out)
        return
    Sampler(a).run()


if __name__ == "__main__":
    main()
