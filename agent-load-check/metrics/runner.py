"""Runner: drives the agent through tasks.yaml and snapshots Dragonfly around each run.

Dragonfly is snapshotted over a direct connection (not through the store proxy),
so the runner's own INFO calls never appear in the proxy log. Each snapshot reads
INFO memory, keyspace, and stats first and INFO commandstats last; the after
snapshot reads commandstats first. Between the two commandstats reads the runner
sends exactly one INFO (the before read itself, if Dragonfly counts a command
after it runs), which report.py accounts for.

Every file a figure comes from is written under the run directory.
"""

import base64
import http.client
import json
import socket
import statistics
import threading
import time
import urllib.error
import urllib.parse
import urllib.request


# ---------------------------------------------------------------------------
# Minimal blocking RESP client
# ---------------------------------------------------------------------------

class Resp:
    def __init__(self, host, port, name=None, timeout=30):
        self.s = socket.create_connection((host, port), timeout=timeout)
        self.f = self.s.makefile("rb")
        if name:
            self.call("CLIENT", "SETNAME", name)

    def call(self, *args):
        out = [f"*{len(args)}\r\n".encode()]
        for a in args:
            a = a if isinstance(a, bytes) else str(a).encode()
            out.append(b"$%d\r\n%s\r\n" % (len(a), a))
        self.s.sendall(b"".join(out))
        return self._read()

    def _read(self):
        line = self.f.readline()[:-2]
        t, rest = line[:1], line[1:]
        if t == b"+":
            return rest.decode()
        if t == b"-":
            raise RuntimeError(rest.decode())
        if t == b":":
            return int(rest)
        if t == b"$":
            n = int(rest)
            return None if n < 0 else self.f.read(n + 2)[:-2].decode(errors="replace")
        if t == b"*":
            n = int(rest)
            return None if n < 0 else [self._read() for _ in range(n)]
        raise RuntimeError(f"unexpected reply {line!r}")

    def raw_command_table(self):
        """COMMAND reply with bytes names, in the shape store_proxy.CommandTable takes."""
        def enc(x):
            return [enc(i) for i in x] if isinstance(x, list) else (x.encode() if isinstance(x, str) else x)
        return enc(self.call("COMMAND"))

    def close(self):
        self.s.close()


def parse_info(txt):
    d = {}
    for line in txt.splitlines():
        if ":" in line and not line.startswith("#"):
            k, v = line.split(":", 1)
            d[k.strip()] = v.strip()
    return d


# ---------------------------------------------------------------------------
# Agent adapters
# ---------------------------------------------------------------------------

def fill(template, vars_):
    """Substitute {placeholders}. A string that is exactly "{name}" becomes that
    value unchanged (so a JSON payload stays an object)."""
    if isinstance(template, str):
        if template.startswith("{") and template.endswith("}") and template[1:-1] in vars_:
            return vars_[template[1:-1]]
        return template.format(**vars_)
    if isinstance(template, list):
        return [fill(t, vars_) for t in template]
    if isinstance(template, dict):
        return {k: fill(v, vars_) for k, v in template.items()}
    return template


class HttpAgent:
    def __init__(self, cfg):
        self.cfg = cfg
        self.base = cfg["base_url"].rstrip("/")

    def request(self, step, vars_):
        s = fill(step, vars_)
        headers, data = {}, None
        if "form" in s:
            data = urllib.parse.urlencode(s["form"]).encode()
            headers["Content-Type"] = "application/x-www-form-urlencoded"
        elif "json" in s:
            data = json.dumps(s["json"]).encode()
            headers["Content-Type"] = "application/json"
        if "basic" in s:
            headers["Authorization"] = "Basic " + base64.b64encode(":".join(s["basic"]).encode()).decode()
        if "bearer" in s:
            headers["Authorization"] = "Bearer " + s["bearer"]
        headers.update(s.get("headers", {}))
        req = urllib.request.Request(self.base + s["path"], data=data, headers=headers,
                                     method=s.get("method", "GET"))

        class NoRedirect(urllib.request.HTTPRedirectHandler):
            def redirect_request(self, *a, **k):
                return None
        try:
            with urllib.request.build_opener(NoRedirect).open(req, timeout=s.get("timeout_s", 120)) as r:
                return r.status, r.read().decode(errors="replace")
        except urllib.error.HTTPError as e:
            return e.code, e.read().decode(errors="replace")

    def ready(self):
        r = self.cfg.get("ready", {"path": "/", "status": [200]})
        try:
            code, _ = self.request({"method": r.get("method", "GET"), "path": r["path"], "timeout_s": 10}, {})
            return code in r.get("status", [200])
        except Exception:
            return False

    def setup(self, vars_):
        for step in self.cfg.get("setup", []):
            code, txt = self.request(step, vars_)
            if code not in step.get("status", [200]):
                raise RuntimeError(f"setup {step['path']}: HTTP {code} {txt[:200]}")
            for var, field in (step.get("save") or {}).items():
                vars_[var] = json.loads(txt)[field]

    def run_task(self, vars_):
        t = self.cfg["task"]
        code, txt = self.request(t, vars_)
        ok = code in t.get("status", [200])
        try:
            body = json.loads(txt)
        except ValueError:
            body = None
        rule = t.get("json_ok")
        if ok and rule:
            ok = isinstance(body, dict) and body.get(rule["field"]) == rule["equals"]
        err = None if ok else (body.get("error") if isinstance(body, dict) else txt[:300])
        return {"http_status": code, "ok": ok, "error": err, "reply": txt[:2000]}


class _UnixHTTP(http.client.HTTPConnection):
    def __init__(self, path):
        super().__init__("localhost", timeout=None)
        self.path = path

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.connect(self.path)


class CommandAgent(HttpAgent):
    """Runs each task as a command inside the agent container, through the Docker
    Engine API on a mounted /var/run/docker.sock. It returns when the command exits."""

    def _docker(self, method, path, body=None):
        c = _UnixHTTP("/var/run/docker.sock")
        c.request(method, path, body=json.dumps(body) if body is not None else None,
                  headers={"Content-Type": "application/json"})
        r = c.getresponse()
        data = r.read()
        c.close()
        return r.status, data

    def _container(self):
        service = self.cfg.get("service", "agent")
        filt = urllib.parse.quote(json.dumps({"label": [f"com.docker.compose.service={service}"]}))
        _, data = self._docker("GET", f"/containers/json?filters={filt}")
        found = json.loads(data)
        if not found:
            raise RuntimeError(f"no running container for compose service {service!r}")
        return found[0]["Id"]

    def ready(self):
        if "ready" in self.cfg and "path" in self.cfg["ready"]:
            return super().ready()
        try:
            return bool(self._container())
        except Exception:
            return False

    def run_task(self, vars_):
        cid = self._container()
        cmd = fill(self.cfg["command"], vars_)
        _, data = self._docker("POST", f"/containers/{cid}/exec",
                               {"Cmd": cmd, "AttachStdout": True, "AttachStderr": True})
        eid = json.loads(data)["Id"]
        _, out = self._docker("POST", f"/exec/{eid}/start", {"Detach": False, "Tty": False})
        _, info = self._docker("GET", f"/exec/{eid}/json")
        code = json.loads(info).get("ExitCode")
        return {"exit_code": code, "ok": code == 0, "error": None if code == 0 else f"exit {code}",
                "reply": out[-2000:].decode(errors="replace")}


def make_agent(cfg):
    return CommandAgent(cfg) if "command" in cfg else HttpAgent(cfg)


# ---------------------------------------------------------------------------
# Runs
# ---------------------------------------------------------------------------

class Runner:
    def __init__(self, cfg, run_dir, df_host, df_port, proxy_port, log):
        self.cfg, self.dir = cfg, run_dir
        self.df = (df_host, df_port)
        self.proxy_port = proxy_port
        self.log = log
        self.agent = make_agent(cfg["agent"])
        self.run_id = run_dir.name.replace("-", "")[:14]
        self.manifest = {"runs": [], "failures": []}

    def fail(self, what, err):
        msg = f"{what}: {err}"
        self.log(f"FAILED {msg}")
        self.manifest["failures"].append(msg)

    def snapshot(self, d, tag):
        # One persistent connection, named once before any window, so the only
        # runner command inside a window is the INFO commandstats noted above.
        if not hasattr(self, "rc"):
            self.rc = Resp(*self.df, name="loadcheck-runner")
        c = self.rc
        snap = {}
        order = ("memory", "keyspace", "stats", "commandstats") if tag == "before" else \
                ("commandstats", "memory", "keyspace", "stats")
        for section in order:
            ts = time.time()
            txt = c.call("INFO", section)
            (d / f"{tag}-info-{section}.txt").write_text(txt)
            if section == "commandstats":
                snap["commandstats_ts"] = ts if tag == "after" else time.time()
        return snap

    def run_window(self, name, work, meta=None):
        d = self.dir / name
        d.mkdir(parents=True, exist_ok=True)
        before = self.snapshot(d, "before")
        t_start = time.time()
        result = work()
        t_work_end = time.time()
        time.sleep(self.cfg.get("settle_s", 5))
        t_end = time.time()
        after = self.snapshot(d, "after")
        w = {"run": name, **(meta or {}), "t_start": t_start, "t_work_end": t_work_end, "t_end": t_end,
             "commandstats_before_ts": before["commandstats_ts"],
             "commandstats_after_ts": after["commandstats_ts"],
             "runner_info_calls_between_commandstats": 1}
        (d / "window.json").write_text(json.dumps(w, indent=1))
        (d / "tasks.json").write_text(json.dumps(result, indent=1))
        self.manifest["runs"].append(name)
        self.log(f"run {name}: {round(t_work_end - t_start, 1)} s of work")
        return result

    def wait_ready(self):
        limit = self.cfg["agent"].get("ready", {}).get("timeout_s", 1800)
        t0 = time.time()
        while not self.agent.ready():
            if time.time() - t0 > limit:
                raise RuntimeError(f"agent not ready after {limit} s")
            time.sleep(5)
        self.log(f"agent ready after {round(time.time() - t0)} s")

    def bench(self):
        """Round trips direct to Dragonfly and through the store proxy, from this
        container, so the proxy's added latency can be measured. Runs before any
        measured window; its commands carry client name loadcheck-bench."""
        n = self.cfg.get("bench_commands", 1000)
        out = {"commands_per_type": n, "note": "client round trip from the metrics container, ms"}
        for label, port, host in (("direct", self.df[1], self.df[0]), ("via_proxy", self.proxy_port, "127.0.0.1")):
            c = Resp(host, port, name="loadcheck-bench")
            res = {}
            for cmd in (("PING",), ("SET", "loadcheck:bench", "x" * 64), ("GET", "loadcheck:bench")):
                lat = []
                for _ in range(n):
                    t = time.perf_counter()
                    c.call(*cmd)
                    lat.append((time.perf_counter() - t) * 1000)
                lat.sort()
                res[cmd[0]] = {"p50": round(lat[len(lat) // 2], 4), "p99": round(lat[int(len(lat) * .99)], 4),
                               "mean": round(statistics.mean(lat), 4)}
            c.call("DEL", "loadcheck:bench")
            c.close()
            out[label] = res
        out["added_ms"] = {k: {s: round(out["via_proxy"][k][s] - out["direct"][k][s], 4) for s in ("p50", "p99", "mean")}
                           for k in out["direct"]}
        (self.dir / "bench.json").write_text(json.dumps(out, indent=1))
        self.log(f"proxy bench: added p50 ms {[v['p50'] for v in out['added_ms'].values()]}")

    def make_agents(self, label, n):
        agents = []
        for i in range(n):
            aid = f"lc-{self.run_id}-{label}-{i}"
            vars_ = {**self.cfg["agent"].get("vars", {}), "agent_id": aid, "session_id": f"{aid}-s"}
            self.agent.setup(vars_)
            agents.append(vars_)
        return agents

    def run_tasks(self, agents, tasks):
        results = [[] for _ in agents]
        barrier = threading.Barrier(len(agents))

        def one(i):
            barrier.wait()
            for t in tasks:
                v = {**agents[i], "task_input": t.get("input", ""), "payload": t.get("payload", {}),
                     "task_name": t.get("name", "")}
                t0 = time.time()
                try:
                    r = self.agent.run_task(v)
                except Exception as e:
                    r = {"ok": False, "error": f"{type(e).__name__}: {e}"}
                results[i].append({"agent": agents[i]["agent_id"], "task": t.get("name"), "t_start": t0,
                                   "t_end": time.time(), "duration_s": round(time.time() - t0, 3), **r})

        threads = [threading.Thread(target=one, args=(i,)) for i in range(len(agents))]
        for th in threads:
            th.start()
        for th in threads:
            th.join()
        return [r for rs in results for r in rs]

    def run_all(self):
        cfg = self.cfg
        tasks = cfg["tasks"]
        self.wait_ready()
        try:
            self.bench()
        except Exception as e:
            self.fail("proxy bench", e)
        if cfg.get("warmup_tasks"):
            try:
                ag = self.make_agents("warmup", 1)
                res = self.run_window("warmup", lambda: self.run_tasks(ag, tasks[:cfg["warmup_tasks"]]),
                                      {"kind": "warmup"})
                for r in res:
                    if not r["ok"]:
                        self.fail("warmup task", r.get("error"))
            except Exception as e:
                self.fail("warmup", e)
        if cfg.get("idle_s"):
            self.run_window("idle", lambda: time.sleep(cfg["idle_s"]) or [], {"kind": "idle", "idle_s": cfg["idle_s"]})
        for n in cfg.get("concurrency", [1]):
            name = f"c{n}"
            try:
                ag = self.make_agents(name, n)
                res = self.run_window(name, lambda: self.run_tasks(ag, tasks),
                                      {"kind": "tasks", "agents": n, "tasks_per_agent": len(tasks)})
                bad = [r for r in res if not r["ok"]]
                if bad:
                    self.fail(f"run {name}", f"{len(bad)} of {len(res)} tasks failed, first error: {bad[0].get('error')}")
            except Exception as e:
                self.fail(f"run {name}", e)
        (self.dir / "manifest.json").write_text(json.dumps(self.manifest, indent=1))
