#!/usr/bin/env python3
"""ffwd-quiver-bench: compare a database with FFWD Quiver on this machine.

    bench doctor   [--vs ENGINE[,ENGINE]]            check this machine can run the comparison
    bench engines                                     list the engines the kit can test
    bench run      --vs ENGINE[,ENGINE] [--suite logs] [--preset quick|standard]
    bench report   [RUN_DIR]                          (re)build the HTML report of a run
    bench clean    [--all]                            stop everything; --all also drops data pools
    bench remote   HOST --vs ENGINE[,ENGINE] [--preset P] | --doctor | --attach | --clean
                                                      the same, on a Linux machine over SSH

Every engine runs in Docker under the same CPU / memory caps, on local disk under kit/.data,
with no ports published on the host. Before any timing counts, each engine must pass the
answer gate (qbench gate): a fixed dataset whose true answers are known. Results go to
runs/<timestamp>-<suite>-<preset>/ next to the kit. Python 3.8+ standard library only.
"""
import argparse
import datetime
import json
import os
import platform
import shutil
import signal
import subprocess
import sys
import time

KIT = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(KIT)
DATA = os.path.join(KIT, ".data")
RUNS = os.path.join(ROOT, "runs")
COMPOSE = ["docker", "compose", "-f", os.path.join(KIT, "compose.yml"), "--project-directory", KIT]

PRESETS = {
    # Same caps in every preset (a small node), so results compare across presets.
    # smoke: a first try / self-test of the setup; too short to judge performance.
    "smoke": {"rate": 10000, "duration": 60, "settle": 20, "iterations": 3, "warmup": 1,
              "concurrency": 16, "batch_rows": 5000, "pool_rows": 1000000, "cpus": "2", "mem": "2g",
              "minutes": 7},
    "quick": {"rate": 20000, "duration": 300, "settle": 60, "iterations": 10, "warmup": 2,
              "concurrency": 16, "batch_rows": 5000, "pool_rows": 1000000, "cpus": "2", "mem": "2g",
              "minutes": 14},
    "standard": {"rate": 50000, "duration": 600, "settle": 120, "iterations": 20, "warmup": 2,
                 "concurrency": 32, "batch_rows": 5000, "pool_rows": 1000000, "cpus": "2", "mem": "2g",
                 "minutes": 25},
}
LOADER_CPUS = 2
POOL_SEED = 42
LOCAL_LOADER = "ffwd-quiver-bench-loader:local"
LOGIN_HINT = ("the images are private: log in once with `docker login ghcr.io -u <your GitHub user>` and a GitHub "
              "token with read:packages (you type the token; it is stored by Docker, not by the kit)")


# ── small helpers ────────────────────────────────────────────────────────────────────────

def say(msg):
    print(f"[bench {datetime.datetime.now():%H:%M:%S}] {msg}", flush=True)


def run(cmd, env=None, check=True, capture=False, timeout=None):
    e = dict(os.environ, **(env or {}))
    r = subprocess.run(cmd, env=e, check=False, text=True, timeout=timeout,
                       stdout=subprocess.PIPE if capture else None, stderr=subprocess.PIPE if capture else None)
    if check and r.returncode != 0:
        detail = (r.stderr or "").strip()[-800:] if capture else ""
        raise SystemExit(f"bench: command failed ({r.returncode}): {' '.join(cmd)}\n{detail}")
    return r


def mem_bytes(s):
    s = s.strip().lower()
    mult = {"k": 1 << 10, "m": 1 << 20, "g": 1 << 30}.get(s[-1], 1)
    return int(float(s[:-1] if s[-1] in "kmg" else s) * mult)


def engines():
    out = {}
    base = os.path.join(KIT, "engines")
    for name in sorted(os.listdir(base)):
        p = os.path.join(base, name, "engine.json")
        if os.path.exists(p):
            out[name] = json.load(open(p))
    return out


def wipe(sub):
    """Delete the contents of kit/.data/<sub>, refusing any path outside kit/.data."""
    if not sub or "/" in sub or sub.startswith("."):
        raise SystemExit(f"bench: refusing to wipe {sub!r}")
    data = os.path.realpath(DATA)
    path = os.path.realpath(os.path.join(DATA, sub))
    if not path.startswith(data + os.sep):
        raise SystemExit(f"bench: refusing to wipe {path} (outside {data})")
    if os.path.isdir(path):
        shutil.rmtree(path, ignore_errors=True)
        if os.path.exists(path):   # files written as root inside a container (Linux hosts)
            run(["docker", "run", "--rm", "-v", f"{path}:/w", "debian:bookworm-slim",
                 "sh", "-c", "rm -rf /w/* /w/.[!.]* 2>/dev/null; true"], check=False)
            shutil.rmtree(path, ignore_errors=True)
    os.makedirs(path, exist_ok=True)


def images():
    """The images this kit version runs, pinned by digest in kit/images.json; QUIVER_IMAGE /
    LOADER_IMAGE override them (e.g. a locally built image), BENCH_BUILD_LOADER=1 builds the
    loader from kit/loaders instead of pulling it."""
    pinned = json.load(open(os.path.join(KIT, "images.json")))
    q = os.environ.get("QUIVER_IMAGE") or pinned["quiver"]["ref"]
    if os.environ.get("BENCH_BUILD_LOADER") == "1":
        l = LOCAL_LOADER
    else:
        l = os.environ.get("LOADER_IMAGE") or pinned["loader"]["ref"]
    return {"quiver": q, "loader": l, "quiver_version": None if os.environ.get("QUIVER_IMAGE") else pinned["quiver"]["version"]}


def image_available(ref):
    """(ok, detail): present locally, or the registry serves it to this Docker login."""
    if run(["docker", "image", "inspect", ref], check=False, capture=True).returncode == 0:
        return True, "present locally"
    if ref == LOCAL_LOADER:
        return True, "will be built from kit/loaders"
    r = run(["docker", "manifest", "inspect", ref], check=False, capture=True, timeout=60)
    if r.returncode == 0:
        return True, "available from the registry"
    err = (r.stderr or "").lower()
    if any(w in err for w in ("unauthorized", "denied", "forbidden", "authentication")):
        return False, LOGIN_HINT
    if "manifest unknown" in err or "not found" in err:
        return False, "not found in the registry (check kit/images.json, or update the kit)"
    return False, f"cannot reach the registry: {(r.stderr or '').strip()[-200:]}"


def ensure_image(ref, what):
    if run(["docker", "image", "inspect", ref], check=False, capture=True).returncode == 0:
        return
    if ref == LOCAL_LOADER:
        say("building the load generator from source (a few minutes)")
        compose(["--profile", "tools", "build", "-q", "loader"], env={"LOADER_IMAGE": ref}, capture=True, timeout=3600)
        return
    say(f"pulling {what} ({ref.split('@')[0]})")
    r = run(["docker", "pull", "-q", ref], check=False, capture=True, timeout=3600)
    if r.returncode != 0:
        err = (r.stderr or "").lower()
        raise SystemExit(f"bench: could not pull {ref}: " + (LOGIN_HINT if any(w in err for w in ("unauthorized", "denied", "forbidden")) else (r.stderr or "").strip()[-400:]))


def caps_env(eng, preset):
    env = {"ENGINE_CPUS": preset["cpus"], "ENGINE_MEM": preset["mem"], "LOADER_CPUS": str(LOADER_CPUS)}
    if eng.get("heap_fraction"):
        env["ES_HEAP"] = f"{int(mem_bytes(preset['mem']) * eng['heap_fraction'] / (1 << 20))}m"
    return env


def compose(args, env=None, **kw):
    return run(COMPOSE + args, env=env, **kw)


def all_profiles():
    return [a for name in engines() for a in ("--profile", name)] + ["--profile", "tools"]


def down(env=None):
    compose(all_profiles() + ["down", "--remove-orphans"], env=env, check=False, capture=True)


def loader(args, env=None, check=True, extra_env=None):
    """Run qbench / mbench in the loader container on the kit's network. extra_env: the
    engine adapter's loader_env (client-side settings), passed with -e."""
    e = [x for k, v in (extra_env or {}).items() for x in ("-e", f"{k}={v}")]
    return compose(["--profile", "tools", "run", "--rm", "-T"] + e + ["loader"] + args, env=env, check=check)


def container_state(name):
    r = run(["docker", "inspect", "-f", "{{.State.OOMKilled}} {{.State.Running}}", name], check=False, capture=True)
    if r.returncode != 0:
        return "gone"
    oom, running = r.stdout.split()
    return "oom" if oom == "true" else ("ok" if running == "true" else "stopped")


# ── doctor ───────────────────────────────────────────────────────────────────────────────

def doctor(vs=(), preset_name="quick", quiet=False):
    checks = []

    def check(name, ok, detail):
        checks.append({"check": name, "ok": bool(ok), "detail": detail})

    check("python", sys.version_info >= (3, 8), platform.python_version())
    docker = shutil.which("docker")
    check("docker installed", docker, docker or "install Docker (Docker Desktop on macOS/Windows, Docker Engine on Linux)")
    info = {}
    if docker:
        r = run(["docker", "info", "--format", "{{json .}}"], check=False, capture=True)
        check("docker running", r.returncode == 0, "ok" if r.returncode == 0 else "start Docker")
        if r.returncode == 0:
            info = json.loads(r.stdout)
        r = run(["docker", "compose", "version", "--short"], check=False, capture=True)
        check("docker compose v2", r.returncode == 0, (r.stdout or "").strip() or "install the Docker Compose plugin")
    preset = PRESETS[preset_name]
    if info:
        cpus, mem = info.get("NCPU", 0), info.get("MemTotal", 0)
        need_cpu = float(preset["cpus"]) + LOADER_CPUS + 1
        need_mem = mem_bytes(preset["mem"]) + (2 << 30)
        check("CPU for Docker", cpus >= need_cpu, f"{cpus} cores available, {need_cpu:g} needed (engine {preset['cpus']} + loader {LOADER_CPUS} + 1 spare)")
        check("memory for Docker", mem >= need_mem, f"{mem / (1 << 30):.1f} GiB available, {need_mem / (1 << 30):.1f} GiB needed")
        check("architecture", info.get("Architecture") in ("x86_64", "aarch64", "arm64"), info.get("Architecture", "?"))
    os.makedirs(ROOT, exist_ok=True)
    free = shutil.disk_usage(ROOT).free
    check("disk space", free > 20 << 30, f"{free / (1 << 30):.0f} GiB free where the kit lives (20 GiB needed)")
    if info:
        im = images()
        for key, label in (("quiver", "FFWD Quiver image"), ("loader", "load generator image")):
            ok_, detail = image_available(im[key])
            check(label, ok_, f"{im[key].split('@')[0]}: {detail}")
    if "elasticsearch" in vs and platform.system() == "Linux":
        try:
            n = int(open("/proc/sys/vm/max_map_count").read())
        except OSError:
            n = 0
        check("vm.max_map_count", n >= 262144, f"{n} (Elasticsearch needs 262144: sudo sysctl -w vm.max_map_count=262144)")
    ok = all(c["ok"] for c in checks)
    if not quiet:
        for c in checks:
            print(f"  {'ok  ' if c['ok'] else 'FAIL'} {c['check']}: {c['detail']}")
        print(f"doctor: {'ready' if ok else 'not ready'} for preset {preset_name} (~{preset['minutes']} min per engine)")
    return ok, checks


# ── run ──────────────────────────────────────────────────────────────────────────────────

def phase(run_dir, name, start, end):
    with open(os.path.join(run_dir, "phases.csv"), "a") as f:
        f.write(f"{name},{start:.3f},{end:.3f}\n")


def du(path):
    total = files = 0
    for d, _, fs in os.walk(path):
        for f in fs:
            try:
                total += os.lstat(os.path.join(d, f)).st_blocks * 512
                files += 1
            except OSError:
                pass
    return {"bytes": total, "files": files}


def storage(eng):
    """Live data as the engine itself reports it (so internal system tables, translogs or
    replaced files awaiting deletion are not counted), plus the whole data directory."""
    doc = {"dir_bytes": du(os.path.join(DATA, eng["data_dir"]))["bytes"]}
    p = eng.get("storage_probe")
    if p:
        r = run(["docker", "exec", eng["container"]] + p["cmd"], check=False, capture=True)
        try:
            v = json.loads(r.stdout) if p.get("json_key") else float(r.stdout.strip())
            for k in (p.get("json_key") or "").split(".") if p.get("json_key") else []:
                v = v[k]
            doc.update({"bytes": int(float(v)), "measured": p["what"]})
        except (ValueError, KeyError, TypeError):
            doc["probe_error"] = (r.stderr or r.stdout or "")[-300:]
    return doc


def observed_settings(eng):
    """Ask the engine which settings its writes really ran with (proof, not a config claim)."""
    p = eng.get("settings_probe")
    if not p:
        return None
    r = run(["docker", "exec", eng["container"]] + p["cmd"], check=False, capture=True)
    rows = []
    for line in (r.stdout or "").splitlines():
        try:
            rows.append(json.loads(line))
        except ValueError:
            pass
    return {"what": p["what"], "rows": rows} if rows else {"what": p["what"], "error": (r.stderr or r.stdout or "")[-300:]}


def start_sampler(out, eng):
    open(os.path.join(out, "phases.csv"), "w").write("phase,start_ts,end_ts\n")
    return subprocess.Popen([sys.executable, os.path.join(KIT, "sampler.py"), "--out", out, "--containers", eng["container"],
                             "--no-garage", "--local-dirs", eng["data_dir"]],
                            env=dict(os.environ, SAMPLER_DATA_DIR=DATA), stdout=open(os.path.join(out, "sampler.log"), "w"),
                            stderr=subprocess.STDOUT)


def stop_sampler(sp, out):
    sp.send_signal(signal.SIGTERM)
    try:
        sp.wait(timeout=60)
    except subprocess.TimeoutExpired:
        sp.kill()
    run([sys.executable, os.path.join(KIT, "sampler.py"), "--out", out, "--summarize"], check=False, capture=True)


def load_phase_stats(out):
    """Average CPU (cores), average and peak memory, and length of the 'load' phase."""
    summ = (json.load(open(os.path.join(out, "summary.json"))) if os.path.exists(os.path.join(out, "summary.json")) else {}).get("containers", {})
    ph = next(iter(summ.values()), {}).get("phases", {}).get("load", {}) if summ else {}
    secs = None
    for line in open(os.path.join(out, "phases.csv")).read().splitlines()[1:]:
        n, a, b = line.split(",")
        if n == "load":
            secs = float(b) - float(a)
    return (ph.get("cpu_cores") or {}).get("avg"), (ph.get("mem_bytes") or {}).get("avg"), (ph.get("mem_bytes") or {}).get("max"), secs


def query_p50(path):
    if not os.path.exists(path):
        return {}
    q = json.load(open(path))
    return {x["id"]: {"p50": x["latency_ms"]["p50"], "p95": x["latency_ms"]["p95"], "errors": x.get("errors", 0)}
            for x in q.get("queries", []) if x.get("latency_ms")}


def shared_meta(src, dst, run_root, key):
    """Copy a load meta, giving it the run's shared Q3 trace IDs (the first engine's sample),
    so every engine looks up the same IDs. IDs depend only on the pool row and replay pass."""
    m = json.load(open(src))
    shared = os.path.join(run_root, f"trace-ids-{key}.json")
    if os.path.exists(shared):
        m["trace_id_sample"] = json.load(open(shared))
    else:
        json.dump(m["trace_id_sample"], open(shared, "w"))
    json.dump(m, open(dst, "w"))


def run_engine(name, eng, suite, preset, run_root, env, preset_name):
    sys.path.insert(0, KIT)
    import scenarios as S
    size = S.SIZES[preset_name]
    out = os.path.join(run_root, name)
    os.makedirs(out, exist_ok=True)
    target = eng[suite]["target"]
    setup = ["qbench", "setup", "--target", target] + eng[suite].get("setup_args", [])
    result = {"engine": name, "title": eng["title"], "suite": suite, "status": "error", "caps": {"cpus": preset["cpus"], "mem": preset["mem"]},
              "image": env.get("QUIVER_IMAGE") if name == "quiver" else eng.get("image"), "config_notes": eng.get("config_notes", []),
              "verified_adapter": eng.get("verified", False), "licence": eng.get("licence"),
              "loader_env": eng.get("loader_env", {}), "scenarios": {}}
    lenv = eng.get("loader_env")

    def L(args, check=True):
        return loader(args, env=env, check=check, extra_env=lenv)

    def lo(d):
        return "/runs/" + os.path.relpath(d, RUNS)   # the same dir as the loader sees it

    def fresh():
        down(env)
        wipe(eng["data_dir"])
        compose(["--profile", name, "up", "-d", "--wait", eng["service"]], env=env, capture=True, timeout=600)

    class Stopped(Exception):
        pass

    def check_alive(res):
        """A crash ends this scenario (recorded as a result), not the engine's whole run."""
        st = container_state(eng["container"])
        if st != "ok":
            res["status"] = "oom" if st == "oom" else "engine_died"
            say(f"{eng['title']}: {'killed: out of memory' if st == 'oom' else 'engine stopped'}")
            raise Stopped()

    def load_args(sc, extra):
        return ["qbench", "load", "--target", target, "--pool", "/work/pools/pool.arrows", "--progress-secs", "0",
                "--concurrency", str(sc["load"]["concurrency"]), "--batch-rows", str(sc["load"]["batch_rows"])] + extra

    try:
        # answer gate on a fixed dataset: an engine with any wrong answer gets no timings
        say(f"{eng['title']}: answer gate")
        fresh()
        L(setup + ["--out", f"{lo(out)}/setup.json"])
        gate = ["qbench", "gate", "--target", target, "--batch-rows", "20000", "--out", f"{lo(out)}/gate.json"]
        if os.environ.get("BENCH_SELFTEST_TAMPER") == name:   # kit self-test: prove a wrong answer is caught
            gate += ["--tamper"]
        g = L(gate, check=False)
        result["gate_passed"] = g.returncode == 0
        if not result["gate_passed"]:
            result["status"] = "failed_gate"
            say(f"{eng['title']}: WRONG ANSWERS in the gate; its timings will not be reported (see {out}/gate.json)")
            return result

        for sc in getattr(S, suite.upper()):
            d = os.path.join(out, sc["id"])
            os.makedirs(d, exist_ok=True)
            res = {"status": "ok"}
            result["scenarios"][sc["id"]] = res
            fresh()
            L(setup + ["--out", f"{lo(d)}/setup.json"])
            sp = start_sampler(d, eng)
            try:
                time.sleep(5)
                if sc.get("kind", "burst") == "burst":
                    say(f"{eng['title']}: {sc['title']} ({size['burst_rows']:,} rows)")
                    t = time.time()
                    L(load_args(sc, ["--rate", "0", "--rows", str(size["burst_rows"]), "--duration", f"{size['burst_secs']}s",
                                     "--out", f"{lo(d)}/load.json"]), check=False)
                    phase(d, "load", t, time.time())
                    check_alive(res)
                    v = L(["qbench", "verify", "--target", target, "--meta", f"{lo(d)}/load.json", "--wait-secs", "120",
                           "--out", f"{lo(d)}/verify.json"], check=False)
                    res["verified"] = v.returncode == 0
                    ld = json.load(open(os.path.join(d, "load.json")))
                    res["rows"] = ld["rows_acked"]
                    res["rows_failed"] = ld.get("rows_failed")
                    res["rate"] = (ld.get("acked_rows_per_s") or {}).get("overall")
                    res["ack_p50"] = (ld.get("ack_latency") or {}).get("p50_ms")
                else:   # steady ingest with dashboards querying during and after
                    rate, mins = sc["load"].get("rate", size["steady_rate"]), size["steady_secs"] // 60
                    say(f"{eng['title']}: {sc['title']} ({rate:,} rows/s for {mins} min)")
                    t = time.time()
                    L(load_args(sc, ["--rate", str(rate), "--duration", f"{size['preload_secs']}s", "--out", f"{lo(d)}/pre.json"]), check=False)
                    check_alive(res)
                    bg = subprocess.Popen(COMPOSE + ["--profile", "tools", "run", "--rm", "-T"]
                                          + [x for k, v in (lenv or {}).items() for x in ("-e", f"{k}={v}")] + ["loader"]
                                          + load_args(sc, ["--rate", str(rate), "--duration", f"{size['steady_secs'] - size['preload_secs']}s",
                                                           "--out", f"{lo(d)}/load.json"]),
                                          env=dict(os.environ, **env), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                    time.sleep(15)
                    shared_meta(os.path.join(d, "pre.json"), os.path.join(d, "during-meta.json"), run_root, "during")
                    L(["qbench", "query", "--target", target, "--suite", "default", "--meta", f"{lo(d)}/during-meta.json",
                       "--iterations", str(preset["iterations"]), "--warmup", str(preset["warmup"]), "--out", f"{lo(d)}/query-during.json"], check=False)
                    bg.wait()
                    phase(d, "load", t, time.time())
                    check_alive(res)
                    say(f"{eng['title']}: settle {preset['settle']} s, then queries")
                    t2 = time.time(); time.sleep(preset["settle"]); phase(d, "settle", t2, time.time())
                    shared_meta(os.path.join(d, "load.json"), os.path.join(d, "after-meta.json"), run_root, "after")
                    L(["qbench", "query", "--target", target, "--suite", "default", "--meta", f"{lo(d)}/after-meta.json",
                       "--iterations", str(preset["iterations"]), "--warmup", str(preset["warmup"]), "--out", f"{lo(d)}/query.json"], check=False)
                    check_alive(res)
                    pre, ld = json.load(open(os.path.join(d, "pre.json"))), json.load(open(os.path.join(d, "load.json")))
                    res["rows"] = pre["rows_acked"] + ld["rows_acked"]
                    res["rows_failed"] = (pre.get("rows_failed") or 0) + (ld.get("rows_failed") or 0)
                    res["offered"] = rate * size["steady_secs"]
                    res["q_during"] = query_p50(os.path.join(d, "query-during.json"))
                    res["q_after"] = query_p50(os.path.join(d, "query.json"))
                    res["storage"] = storage(eng).get("bytes")
                    result["observed_settings"] = observed_settings(eng)
            except Stopped:
                logs = run(["docker", "logs", eng["container"]], check=False, capture=True)
                open(os.path.join(d, "engine.log"), "w").write((logs.stdout or "")[-2_000_000:] + (logs.stderr or "")[-2_000_000:])
            finally:
                stop_sampler(sp, d)
            cpu, mem_avg, mem_peak, secs = load_phase_stats(d)
            res.update({"mem_avg": mem_avg, "mem_peak": mem_peak,
                        "cpu_per_m": (cpu * secs / (res["rows"] / 1e6)) if cpu and secs and res.get("rows") else None})
        result["status"] = "ok"
    finally:
        logs = run(["docker", "logs", eng["container"]], check=False, capture=True)
        open(os.path.join(out, "engine.log"), "w").write((logs.stdout or "")[-2_000_000:] + (logs.stderr or "")[-2_000_000:])
        json.dump(result, open(os.path.join(out, "run.json"), "w"), indent=2)
        down(env)
    return result


def cmd_run(a):
    eng = engines()
    vs = [v.strip().lower() for v in a.vs.split(",") if v.strip()]
    unknown = [v for v in vs if v not in eng or a.suite not in eng[v].get("workloads", [])]
    if unknown:
        raise SystemExit(f"bench: no {a.suite} adapter for {', '.join(unknown)}. Available: "
                         + ", ".join(n for n, e in eng.items() if a.suite in e["workloads"] and n != "quiver")
                         + ". To add one, see REFERENCE.md (Adding a database).")
    preset = PRESETS[a.preset]
    ok, _ = doctor(vs, a.preset)
    if not ok:
        raise SystemExit("bench: fix the failed checks above, then run again")
    im = images()
    ensure_image(im["quiver"], "FFWD Quiver")
    ensure_image(im["loader"], "the load generator")
    # Every compose call below sees the two image references.
    os.environ["QUIVER_IMAGE"], os.environ["LOADER_IMAGE"] = im["quiver"], im["loader"]
    env = {"QUIVER_IMAGE": im["quiver"], "QUIVER_MODE": os.environ.get("QUIVER_MODE", "standalone")}
    run_root = os.path.join(RUNS, f"{datetime.datetime.now():%Y%m%d-%H%M%S}-{a.suite}-{a.preset}")
    os.makedirs(run_root, exist_ok=True)
    json.dump({"suite": a.suite, "preset": a.preset, "settings": preset, "engines": ["quiver"] + vs,
               "quiver_image": env["QUIVER_IMAGE"], "quiver_version": im["quiver_version"], "loader_image": im["loader"],
               "quiver_mode": env["QUIVER_MODE"], "host": platform.platform(),
               "started": datetime.datetime.now().isoformat(timespec="seconds")},
              open(os.path.join(run_root, "run-meta.json"), "w"), indent=2)
    os.makedirs(os.path.join(DATA, "work", "pools"), exist_ok=True)
    if not os.path.exists(os.path.join(DATA, "work", "pools", "pool.arrows")):
        say("generating the 1M-row data pool (once)")
        loader(["qbench", "gen", "--rows", str(preset["pool_rows"]), "--seed", str(POOL_SEED), "--out", "/work/pools/pool.arrows"])
    results = []
    for name in ["quiver"] + vs:
        e = eng[name]
        env_e = dict(env, **caps_env(e, preset))
        results.append(run_engine(name, e, a.suite, preset, run_root, env_e, a.preset))
        say(f"{e['title']}: {results[-1]['status']}")
    report(run_root)
    return 0


def report(run_root):
    sys.path.insert(0, KIT)
    import report as rpt
    path = rpt.build(run_root)
    say(f"report: {path}")
    return path


def cmd_clean(a):
    down()
    for sub in ("quiver", "clickhouse", "elasticsearch"):
        wipe(sub)
    if a.all:
        wipe("work")
    say("stopped all kit containers and removed engine data" + (" and data pools" if a.all else ""))


def main():
    ap = argparse.ArgumentParser(prog="bench", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sp = ap.add_subparsers(dest="cmd", required=True)
    d = sp.add_parser("doctor"); d.add_argument("--vs", default=""); d.add_argument("--preset", default="quick", choices=PRESETS)
    sp.add_parser("engines")
    r = sp.add_parser("run"); r.add_argument("--vs", required=True); r.add_argument("--suite", default="logs", choices=["logs"])
    r.add_argument("--preset", default="quick", choices=PRESETS)
    rp = sp.add_parser("report"); rp.add_argument("run_dir", nargs="?")
    c = sp.add_parser("clean"); c.add_argument("--all", action="store_true")
    rm = sp.add_parser("remote"); rm.add_argument("host"); rm.add_argument("--vs", default="")
    rm.add_argument("--preset", default="quick", choices=PRESETS)
    for f in ("--doctor", "--attach", "--clean"):
        rm.add_argument(f, action="store_true")
    a = ap.parse_args()
    if a.cmd == "remote":
        sys.path.insert(0, KIT)
        import remote
        return remote.main(a)
    if a.cmd == "doctor":
        ok, _ = doctor([v.strip().lower() for v in a.vs.split(",") if v.strip()], a.preset)
        return 0 if ok else 1
    if a.cmd == "engines":
        for n, e in engines().items():
            print(f"  {n:15} {e['title']:16} {', '.join(e['workloads']):14} {'verified' if e.get('verified') else 'agent-written'}")
        return 0
    if a.cmd == "run":
        return cmd_run(a)
    if a.cmd == "report":
        rd = a.run_dir or max((os.path.join(RUNS, x) for x in os.listdir(RUNS)), key=os.path.getmtime)
        report(rd)
        return 0
    if a.cmd == "clean":
        cmd_clean(a)
        return 0


if __name__ == "__main__":
    sys.exit(main())
