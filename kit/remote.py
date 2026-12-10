"""`bench remote HOST ...`: run the comparison on another machine over SSH and bring the
report back. Standard library only; uses the system ssh and rsync, and the user's own SSH
setup (keys, agent, ~/.ssh/config). Never prompts for or sends a password (BatchMode).

    bench remote HOST --vs ENGINE[,ENGINE] [--preset P]   copy the kit, check, start, follow, fetch
    bench remote HOST --doctor --vs ENGINE[,ENGINE]       copy the kit and check the host only
    bench remote HOST --attach                            follow a run already started; fetch it
    bench remote HOST --clean                             stop the kit's containers there, delete engine data

The run is started detached (nohup) on the host, so a dropped SSH connection or a closed
laptop does not stop it; `--attach` picks it up again. HOST is anything ssh accepts
(user@host, or an alias from ~/.ssh/config). BENCH_SSH_OPTS adds ssh options (e.g.
"-i ~/.ssh/key.pem -p 2222"); BENCH_REMOTE_DIR sets the folder on the host
(default ffwd-quiver-bench in the remote user's home).
"""
import os
import re
import shlex
import subprocess
import sys
import time

KIT = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(KIT)
RUNS = os.path.join(ROOT, "runs")
FORWARD_ENV = ("QUIVER_MODE", "QUIVER_IMAGE", "LOADER_IMAGE", "BENCH_BUILD_LOADER")


def say(msg):
    print(f"[bench {time.strftime('%H:%M:%S')}] {msg}", flush=True)


class Remote:
    def __init__(self, host):
        self.host = host
        self.opts = shlex.split(os.environ.get("BENCH_SSH_OPTS", ""))
        self.dir = os.environ.get("BENCH_REMOTE_DIR", "ffwd-quiver-bench")
        self.ssh = ["ssh", "-o", "BatchMode=yes", "-o", "ServerAliveInterval=30", "-o", "ConnectTimeout=15"] + self.opts + [host]

    def sh(self, cmd, check=True, capture=True, stdin=None, timeout=None):
        """Run a shell command on the host, inside the kit folder when it exists."""
        full = f"mkdir -p {shlex.quote(self.dir)} && cd {shlex.quote(self.dir)} && {cmd}"
        r = subprocess.run(self.ssh + [full], text=stdin is None, capture_output=capture, stdin=stdin, timeout=timeout)
        if check and r.returncode != 0:
            raise SystemExit(f"bench: on {self.host}: `{cmd}` failed:\n{(r.stderr or '')[-1500:] if capture else ''}")
        return r

    def rsync(self, src, dst, excludes=()):
        e = " ".join(["ssh", "-o", "BatchMode=yes"] + [shlex.quote(o) for o in self.opts])
        cmd = ["rsync", "-az", "--delete", "-e", e] + [f"--exclude={x}" for x in excludes] + [src, dst]
        r = subprocess.run(cmd, capture_output=True, text=True)
        if r.returncode != 0:
            raise SystemExit(f"bench: rsync failed: {r.stderr[-1500:]}")


def env_prefix():
    return " ".join(f"{k}={shlex.quote(os.environ[k])}" for k in FORWARD_ENV if os.environ.get(k))


def connect(host):
    import shutil
    for tool in ("ssh", "rsync"):
        if not shutil.which(tool):
            raise SystemExit(f"bench: `{tool}` is not installed on this machine")
    rm = Remote(host)
    r = subprocess.run(rm.ssh + ["uname -sm; command -v rsync >/dev/null && echo rsync-ok; command -v python3 >/dev/null && echo python-ok"],
                       capture_output=True, text=True, timeout=60)
    if r.returncode != 0:
        raise SystemExit(f"bench: cannot reach {host} over SSH without a password prompt.\n{r.stderr.strip()[-600:]}\n"
                         "Set up key-based SSH first (ssh-copy-id, or an entry in ~/.ssh/config), then try again. "
                         "BENCH_SSH_OPTS can add options such as -i <key>.")
    out = r.stdout
    say(f"connected to {host}: {out.splitlines()[0] if out else '?'}")
    if "Linux" not in out:
        raise SystemExit("bench: remote runs need a Linux host")
    missing = [n for n, tag in (("rsync", "rsync-ok"), ("python3", "python-ok")) if tag not in out]
    if missing:
        raise SystemExit(f"bench: install {', '.join(missing)} on {host} first (e.g. sudo apt-get install -y {' '.join(missing)})")
    return rm


def push(rm):
    say(f"copying the kit to {rm.host}:~/{rm.dir}")
    rm.sh("true")
    rm.rsync(ROOT + "/", f"{rm.host}:{rm.dir}/",
             excludes=(".git/", "runs/", "kit/.data/", "target/", "__pycache__/", ".DS_Store"))


def push_images(rm):
    for var in ("QUIVER_IMAGE", "LOADER_IMAGE"):
        if os.environ.get(var):
            push_image(rm, os.environ[var])


def push_image(rm, img):
    """An image override that exists only on this machine is copied to the host. Images from
    the registry are pulled by the host itself."""
    if rm.sh(f"docker image inspect {shlex.quote(img)} >/dev/null 2>&1", check=False).returncode == 0:
        return
    local = subprocess.run(["docker", "image", "inspect", "-f", "{{.Architecture}}", img], capture_output=True, text=True)
    if local.returncode != 0:
        return    # not here either: the host pulls it (or its doctor reports why it can't)
    arch = rm.sh("docker info -f '{{.Architecture}}'").stdout.strip()
    norm = {"aarch64": "arm64", "x86_64": "amd64"}
    if norm.get(arch, arch) != local.stdout.strip():
        raise SystemExit(f"bench: {img} is {local.stdout.strip()}, {rm.host} is {arch}; build it for {arch} or use the registry image")
    say(f"copying the image {img} to {rm.host}")
    save = subprocess.Popen(["docker", "save", img], stdout=subprocess.PIPE)
    rm.sh("docker load", stdin=save.stdout, capture=True)
    save.wait()


def remote_doctor(rm, vs, preset):
    r = rm.sh(f"{env_prefix()} ./bench doctor --vs {shlex.quote(vs)} --preset {shlex.quote(preset)}", check=False)
    print(r.stdout, end="")
    if r.returncode != 0:
        print(r.stderr[-1500:], end="")
        if "vm.max_map_count" in r.stdout:
            print("  On the host, run: sudo sysctl -w vm.max_map_count=262144  "
                  "(and add vm.max_map_count=262144 to /etc/sysctl.conf to keep it after a reboot)")
    return r.returncode == 0


def start(rm, vs, preset):
    tag = time.strftime("%Y%m%d-%H%M%S")
    log = f"runs/remote-{tag}.log"
    # `mkdir ...;` must stay a separate command: in `a && b &` the shell backgrounds the whole
    # list, whose subshell keeps this SSH session's output open (start would block for the run)
    # and the pid file would be written before runs/ exists.
    cmd = (f"mkdir -p runs; nohup env {env_prefix()} ./bench run --vs {shlex.quote(vs)} --preset {shlex.quote(preset)} "
           f"> {log} 2>&1 < /dev/null & echo $! > runs/remote-current.pid; echo {log} > runs/remote-current.log; echo started")
    rm.sh(cmd, timeout=60)
    alive = rm.sh("kill -0 $(cat runs/remote-current.pid) 2>/dev/null && echo yes || echo no", check=False).stdout.strip()
    if alive != "yes":
        tail = rm.sh(f"tail -20 {log} 2>/dev/null", check=False).stdout
        raise SystemExit(f"bench: the run did not start on {rm.host}:\n{tail}")
    say(f"started on {rm.host} (log ~/{rm.dir}/{log}); it keeps running if this connection drops: "
        f"`./bench remote {rm.host} --attach` to follow it again")


def follow(rm):
    """Stream the remote log until the run's process exits; return the remote run folder."""
    cur = rm.sh("cat runs/remote-current.log runs/remote-current.pid 2>/dev/null", check=False).stdout.split()
    if len(cur) < 2:
        raise SystemExit(f"bench: no run started from this kit on {rm.host}")
    log, pid = cur[0], cur[1]
    while True:
        p = subprocess.run(rm.ssh + [f"cd {shlex.quote(rm.dir)} && tail -n +1 -F --pid={pid} {log} 2>/dev/null"], text=True)
        alive = rm.sh(f"kill -0 {pid} 2>/dev/null && echo yes || echo no", check=False).stdout.strip()
        if alive != "yes":
            break
        say(f"connection to {rm.host} dropped (ssh exit {p.returncode}); reconnecting in 10 s (the run continues)")
        time.sleep(10)
    text = rm.sh(f"cat {log}").stdout
    m = re.findall(r"report: (\S+)/report\.html", text)
    if not m:
        raise SystemExit(f"bench: the run on {rm.host} ended without a report; see ~/{rm.dir}/{log}")
    return os.path.basename(m[-1])


def fetch(rm, run_id):
    os.makedirs(RUNS, exist_ok=True)
    local = os.path.join(RUNS, run_id)
    say(f"copying runs/{run_id} back from {rm.host}")
    rm.rsync(f"{rm.host}:{rm.dir}/runs/{run_id}/", local + "/")
    say(f"report: {os.path.join(local, 'report.html')}")


def main(a):
    rm = connect(a.host)
    if a.clean:
        print(rm.sh("./bench clean", check=False).stdout, end="")
        return 0
    if a.attach:
        fetch(rm, follow(rm))
        return 0
    if not a.vs:
        raise SystemExit("bench: --vs is required (e.g. --vs clickhouse)")
    push(rm)
    if rm.sh("docker info >/dev/null 2>&1", check=False).returncode == 0:
        push_images(rm)
    if not remote_doctor(rm, a.vs, a.preset):
        raise SystemExit(f"bench: {a.host} is not ready; fix the failed checks above, then run again")
    if a.doctor:
        return 0
    running = rm.sh("p=$(cat runs/remote-current.pid 2>/dev/null) && kill -0 $p 2>/dev/null && echo yes || echo no", check=False).stdout.strip()
    if running == "yes":
        raise SystemExit(f"bench: a run is already in progress on {a.host}; follow it with `./bench remote {a.host} --attach`")
    start(rm, a.vs, a.preset)
    fetch(rm, follow(rm))
    return 0
