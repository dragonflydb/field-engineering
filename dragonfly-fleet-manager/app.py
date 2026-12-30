#!/usr/bin/env python3
"""Dragonfly Fleet Manager — Bottle web UI"""

import atexit
import ipaddress
import json
import math
import os
import re
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.parse
import urllib.request
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from typing import Callable, Literal, NamedTuple

import redis
from redis.backoff import NoBackoff
from redis.retry import Retry
from bottle import Bottle, request, response, run

import k8s
import remote

app = Bottle()

# Nodes in nodes.json are keyed by (host, port) and carry a runtime:
#   external: registered by hand or discovered (unit), not started by this UI
#   local:    a dragonfly process started by this UI (tracked in `processes`)
#   container: a podman or docker container, identified by engine/connection/container_name
#             (blank connection = the engine's default connection or context)
#   ssh:      a systemd service on a remote VM, see remote.py (ssh_target, ssh_key, version, flags, cluster_mode,
#             ssd_path)
# Any node may carry threads, its proactor thread count: given at start or learned from INFO, and kept
# so the fleet total still counts it while it is down (ssh nodes fall back to --proactor_threads in flags).
# Container and ssh nodes may carry tiered_gb (tiered-storage SSD).
# Any node may carry a password (sent as AUTH, and as masterauth to its replicas) and, when started by
# this UI, cascading (lets other nodes replicate from it while it is itself a replica).
# A replica carries upstream, the host:port it was last seen following, kept until promoted.
processes = {}  # (host, port) -> {proc, pid}
jobs = {}  # id -> {log: [str], done: bool, ok: bool}, for long-running remote installs
alive = {}  # (host, port) -> bool, refreshed in the background by poll_nodes()
last_info = {}  # (host, port) -> INFO from the latest poll, for nodes that answered
probe_errors = {}  # (host, port) -> why the latest INFO failed
history = {}  # (host, port) -> deque of {metric name: value}, newest last
pruned = {}  # (host, port) -> {file, time, output or error}
# operator pod key -> forwarded addr, password and forward state
k8s_targets = {}
pod_threads = {}  # pod key -> last INFO thread_count, kept while down
down_reasons = {}  # (host, port) -> latest Diagnosis while down
POLL_SECONDS = 5
HISTORY_LEN = 60  # 5 minutes of samples

NODES_FILE = "nodes.json"
THRESHOLDS_FILE = "thresholds.json"
K8S_FILE = "k8s.json"
CLUSTER_MGR = "cluster_mgr.py"
CLUSTER_MGR_URL = "https://github.com/dragonflydb/dragonfly/raw/main/tools/cluster_mgr.py"


def load_nodes():
    try:
        with open(NODES_FILE) as f:
            loaded = json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        return []
    for n in loaded:
        legacy_local = n.pop("local", False)
        n.setdefault("runtime", "container" if n.get("container_name") else "local" if legacy_local else "external")
        if n["runtime"] in ("podman", "container") and "engine" not in n:  # pre-docker nodes were podman
            n.update(runtime="container", engine="podman", connection=n.pop("podman_connection", "") or "")
        if n["runtime"] == "ssh":
            n.setdefault("cluster_mode", True)  # installs used to always start in cluster mode
    return loaded


def save_nodes(nodes_list):
    with open(NODES_FILE, "w") as f:
        json.dump(nodes_list, f)


def node_key(n):
    return (n["host"], int(n["port"]))


def find_node(key):
    return next((n for n in nodes if node_key(n) == key), None)


def find_target(key):
    """A listed node, or an operator pod reached through its port-forward."""
    t = k8s_targets.get(key)
    return find_node(key) or (t and {"host": key[0], "port": key[1], "runtime": "k8s", **t})


nodes = load_nodes()
save_nodes(nodes)


def ensure_cluster_mgr():
    if not os.path.exists(CLUSTER_MGR):
        try:
            urllib.request.urlretrieve(CLUSTER_MGR_URL, CLUSTER_MGR)
        except Exception as e:
            return False, str(e)
    return True, None


def run_cluster_mgr(*args):
    ok, err = ensure_cluster_mgr()
    if not ok:
        return "", f"Failed to download cluster_mgr.py: {err}", 1
    try:
        result = subprocess.run(
            [sys.executable, CLUSTER_MGR] + list(args),
            capture_output=True, text=True, timeout=30,
        )
        return result.stdout, result.stderr, result.returncode
    except subprocess.TimeoutExpired:
        return "", "Command timed out after 30s", 1
    except Exception as e:
        return "", str(e), 1


DRAGONFLY_IMAGE = "docker.dragonflydb.io/dragonflydb/dragonfly"
ENGINES = {"podman": "--connection", "docker": "--context"}  # binary -> flag selecting its connection


def container_cmd(engine, connection, *args):
    return [engine, *([ENGINES[engine], connection] if connection else []), *args]


def container_free_gb(engine, connection):
    # a container's / shares the disk with volumes
    out = subprocess.run(container_cmd(engine, connection, "run", "--rm", "--entrypoint", "df", DRAGONFLY_IMAGE, "-Pk", "/"),
                         capture_output=True, text=True, timeout=60, check=True).stdout
    return int(out.split()[-3]) / 2**20


def printable(cmd):
    return re.sub(r"--requirepass=\S+", "--requirepass=***", " ".join(cmd))


def run_job(cmd, stdin_text, on_success=None):
    job_id = str(len(jobs) + 1)
    job = jobs[job_id] = {"log": [printable(cmd)], "done": False, "ok": False}

    def work():
        try:
            proc = subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                    stderr=subprocess.STDOUT, text=True)
            proc.stdin.write(stdin_text)
            proc.stdin.close()
            for line in proc.stdout:
                job["log"].append(line.rstrip())
            job["ok"] = proc.wait() == 0
            if job["ok"] and on_success:
                on_success()
        except Exception as e:
            job["log"].append(str(e))
        job["done"] = True

    threading.Thread(target=work, daemon=True).start()
    return job_id


def connect(host, port, timeout):
    n = find_target((host, int(port))) or {}
    addr = n.get("addr", (host, int(port)))
    if addr is None:
        raise ConnectionError(f"{host}: port-forward is not up")
    # redis-py retries by default, which turns one unreachable host into a ~15s stall
    return redis.Redis(host=addr[0], port=addr[1], password=n.get("password"),
                       socket_connect_timeout=timeout, socket_timeout=timeout, decode_responses=True,
                       retry=Retry(NoBackoff(), 0))


def dragonfly_flags(node):
    return [flag for flag, on in (("--cluster_mode=yes", node.get("cluster_mode")),
                                  ("--experimental_cascaded_partial_sync=true", node.get("cascading")),
                                  (f"--requirepass={node.get('password')}", node.get("password"))) if on]


def read_password(data):
    password = data.get("password", "").strip()
    # flags are joined with spaces on the way to systemd, so a space would split the flag
    if any(c.isspace() for c in password):
        raise ValueError("password must not contain spaces")
    return password


SSD_PER_RAM = 8


def gib(size):
    m = re.fullmatch(r"([\d.]+)([KMGT]?)I?B?", size.strip().upper())
    return float(m.group(1)) * 1024 ** ("KMGT".index(m.group(2)) - 2 if m.group(2) else -3) if m else None


def read_tiered_gb(data, ram_gb):
    tiered_gb = int(data.get("tiered_gb") or 0)
    if tiered_gb and not (ram_gb and 0 < tiered_gb <= SSD_PER_RAM * ram_gb):
        raise ValueError(f"SSD (GB) needs a memory limit and at most {SSD_PER_RAM}x it")
    return tiered_gb


ABS_PATH = r"(/[\w.-]+)+"


def read_ssd_path(data, tiered_gb):
    ssd_path = data.get("ssd_path", "").strip().rstrip("/")
    if ssd_path and not (tiered_gb and re.fullmatch(ABS_PATH, ssd_path)):
        raise ValueError("SSD path needs SSD (GB) and an absolute path without spaces")
    return ssd_path


DEFAULT_KEEP = 24
CRON = r"[\w*/,?-]+( [\w*/,?-]+){4,6}"


def read_bgsave(data):
    path = data.get("bgsave_path", "").strip().rstrip("/")
    cron = " ".join(data.get("bgsave_cron", "").split())
    if path and not re.fullmatch(ABS_PATH, path):
        raise ValueError("BGSAVE path must be absolute, without spaces")
    if cron and not re.fullmatch(CRON, cron):
        raise ValueError("BGSAVE cron needs 5 to 7 fields, e.g. 0 * * * *")
    keep = int(data.get("bgsave_keep") or DEFAULT_KEEP)
    if keep < 1:
        raise ValueError("Keep backups must be at least 1")
    return {"bgsave_path": path, "bgsave_cron": cron, "bgsave_keep": keep}


def bgsave_flags(settings, directory):
    return [*([f"--dir={directory}"] if directory else []),
            *([f"--snapshot_cron={settings['bgsave_cron']}"] if settings["bgsave_cron"] else [])]


def tiered_flags(tiered_gb, directory):
    return [f"--tiered_prefix={directory}/tier", f"--tiered_max_file_size={tiered_gb}G"] if tiered_gb else []


LINK_TTL = 60
links = {}  # (host, port) -> (time, link)


def listener(port):
    try:
        out = subprocess.run(["lsof", "-nP", f"-iTCP:{port}", "-sTCP:LISTEN", "-Fc"],
                             capture_output=True, text=True, timeout=5).stdout
    except (FileNotFoundError, subprocess.TimeoutExpired):
        return None
    return next((line[1:] for line in out.splitlines() if line.startswith("c")), None)


def classify(host, port):
    try:
        ip = ipaddress.ip_address(socket.getaddrinfo(host, port, proto=socket.IPPROTO_TCP)[0][4][0])
    except (OSError, ValueError):
        return {"kind": "wan", "detail": "unresolved"}
    if ip.is_loopback:
        command = listener(port)
        if command == "ssh":
            return {"kind": "tunnel", "detail": f"ssh tunnel on :{port}"}
        return {"kind": "local", "detail": f"{command} on :{port}" if command else "loopback"}
    if ip.is_private or ip.is_link_local:
        return {"kind": "lan", "detail": str(ip)}
    return {"kind": "wan", "detail": str(ip)}


def link(host, port):
    key = (host, int(port))
    cached = links.get(key)
    if not cached or time.time() - cached[0] > LINK_TTL:
        cached = links[key] = (time.time(), classify(host, int(port)))
    return cached[1]


def ping_node(host, port):
    try:
        return connect(host, port, 1).ping()
    except Exception:
        return False


class Metric(NamedTuple):
    label: str
    unit: str
    warn_when: str | None  # "above" or "below" the threshold; None = informational only
    default_threshold: float | None
    # (current INFO, INFO from the previous poll or None, seconds between them) -> value or None
    value: Callable[[dict, dict | None, float], float | None]


def per_second(field):
    return lambda cur, prev, dt: (cur[field] - prev[field]) / dt if prev else None


def cpu_pct(cur, prev, dt):
    if not prev:
        return None
    used = lambda info: info["used_cpu_sys"] + info["used_cpu_user"]
    return 100 * (used(cur) - used(prev)) / dt


def hit_ratio(cur, prev, dt):
    if not prev:
        return None
    hits = cur["keyspace_hits"] - prev["keyspace_hits"]
    lookups = hits + cur["keyspace_misses"] - prev["keyspace_misses"]
    return 100 * hits / lookups if lookups else None


METRICS = {
    "memory_pct": Metric("Memory used", "%", "above", 80,
                         lambda cur, prev, dt: 100 * cur["used_memory"] / cur["maxmemory"] if cur.get("maxmemory") else None),
    "cpu_pct": Metric("CPU Percent", "%", "above", 80, cpu_pct),
    # thread_count is the proactor thread count, which defaults to the number of V-CPUs
    "cpu_count": Metric("V-CPU Count", "", None, None, lambda cur, prev, dt: cur["thread_count"]),
    "ops_per_sec": Metric("Ops/sec", "", "above", None, lambda cur, prev, dt: cur["instantaneous_ops_per_sec"]),
    "hit_ratio": Metric("Hit ratio", "%", "below", 80, hit_ratio),
    "evictions_per_sec": Metric("Evictions/sec", "", "above", 0, per_second("evicted_keys")),
    "connected_clients": Metric("Clients", "", "above", 1000, lambda cur, prev, dt: cur["connected_clients"]),
    "blocked_clients": Metric("Blocked clients", "", "above", 0, lambda cur, prev, dt: cur["blocked_clients"]),
    # ssd_gb is added from nodes.json or the pod's Dragonfly by poll_nodes()
    "ssd_pct": Metric("SSD used", "%", "above", 80,
                      lambda cur, prev, dt: 100 * cur["tiered_allocated_bytes"] / (cur["ssd_gb"] * 2**30)
                      if cur.get("ssd_gb") else None),
}


def replicas_of(info):
    # INFO lists each connected replica as slave0, slave1, ...; redis-py parses each into a dict
    return [v for k, v in info.items() if k.startswith("slave") and isinstance(v, dict)]


def replication_lag(cur, prev, dt):
    # a replica reports seconds since it last heard from its upstream; a master, each replica's lag
    if cur["role"] != "master":
        return cur["master_last_io_seconds_ago"] if cur["master_link_status"] == "up" else None
    return max((r["lag"] for r in replicas_of(cur)), default=None)


def keyspace_total(field):
    return lambda cur, prev, dt: sum(v[field] for k, v in cur.items() if k.startswith("db") and isinstance(v, dict))


# Shown only on the per-node detail page; mirrors the panels of dragonfly-operator's
# monitoring/grafana-dashboard.json, computed from INFO instead of Prometheus
DETAIL_METRICS = {
    "uptime": Metric("Uptime", "s", None, None, lambda cur, prev, dt: cur["uptime_in_seconds"]),
    "is_master": Metric("Is master", "bool", None, None, lambda cur, prev, dt: cur["role"] == "master"),
    "commands_per_sec": Metric("Commands executed/sec", "", None, None, per_second("total_commands_processed")),
    "used_memory": Metric("Memory used (bytes)", "B", None, None, lambda cur, prev, dt: cur["used_memory"]),
    "max_memory": Metric("Memory max (bytes)", "B", None, None, lambda cur, prev, dt: cur["maxmemory"]),
    "net_in_per_sec": Metric("Network input", "B/s", None, None, per_second("total_net_input_bytes")),
    "net_out_per_sec": Metric("Network output", "B/s", None, None, per_second("total_net_output_bytes")),
    "keys": Metric("Keys", "", None, None, keyspace_total("keys")),
    "expiring_keys": Metric("Expiring keys", "", None, None, keyspace_total("expires")),
    "connections_per_sec": Metric("New connections/sec", "", None, None, per_second("total_connections_received")),
    "hits_per_sec": Metric("Hits/sec", "", None, None, per_second("keyspace_hits")),
    "misses_per_sec": Metric("Misses/sec", "", None, None, per_second("keyspace_misses")),
    "expired_per_sec": Metric("Expired keys/sec", "", None, None, per_second("expired_keys")),
    "replication_lag": Metric("Replication lag", "s", None, None, replication_lag),
    # a replica's offset counts the writes it has applied; masters do not report one
    "repl_offset": Metric("Replication offset", "", None, None, lambda cur, prev, dt: cur["slave_repl_offset"]),
    "replicated_per_sec": Metric("Replicated writes/sec", "", None, None, per_second("slave_repl_offset")),
    "writes_per_sec": Metric("Writes/sec", "", None, None, per_second("keyspace_mutations")),
    "ssd_used": Metric("SSD used (bytes)", "B", None, None, lambda cur, prev, dt: cur["tiered_allocated_bytes"]),
    "ssd_entries": Metric("Entries on SSD", "", None, None, lambda cur, prev, dt: cur["tiered_entries"]),
    "ssd_writes_per_sec": Metric("SSD offloads/sec", "", None, None, per_second("tiered_total_stashes")),
    "ssd_reads_per_sec": Metric("SSD reads/sec", "", None, None, per_second("tiered_total_fetches")),
    "ssd_throttled": Metric("Clients throttled by SSD", "", None, None,
                            lambda cur, prev, dt: cur["tiered_clients_throttled"]),
}
ALL_METRICS = {**METRICS, **DETAIL_METRICS}


def load_thresholds():
    try:
        with open(THRESHOLDS_FILE) as f:
            saved = json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        saved = {}
    return {name: saved.get(name, m.default_threshold) for name, m in METRICS.items()}


thresholds = load_thresholds()


def breached(name, value):
    limit = thresholds.get(name)
    if value is None or limit is None:
        return False
    return value > limit if METRICS[name].warn_when == "above" else value < limit


def sample(cur, prev, dt):
    values = {}
    for name, m in ALL_METRICS.items():
        try:
            v = m.value(cur, prev, dt)
        except (KeyError, TypeError, ZeroDivisionError):
            v = None
        # a negative rate means the node restarted and its counters reset
        values[name] = None if v is None or v < 0 else round(v, 1)
    return values


def probe(key):
    """INFO and None, or None and why it failed."""
    try:
        conn = connect(*key, 1)
        # default INFO omits these sections
        return {**conn.info(), **conn.info("tiered", "persistence")}, None
    except Exception as e:
        message, secret = str(e) or type(e).__name__, (find_target(key) or {}).get("password")
        return None, message.replace(secret, "***") if secret else message


def poll_nodes():
    global alive, last_info, probe_errors
    previous = {}  # (host, port) -> (time, INFO)
    with ThreadPoolExecutor(max_workers=32) as pool:
        while True:
            keys = [node_key(n) for n in nodes] + list(k8s_targets)
            results = dict(zip(keys, pool.map(probe, keys)))
            infos = {k: info for k, (info, _) in results.items()}
            probe_errors = {k: error for k, (_, error) in results.items() if error}
            now = time.time()
            alive = {k: info is not None for k, info in infos.items()}
            diagnose_down({k for k, up in alive.items() if not up})
            for k in set(history) - set(keys):
                del history[k]
            for k, info in infos.items():
                if info is None:
                    continue
                info["ssd_gb"] = (find_target(k) or {}).get("tiered_gb")
                t0, prev = previous.get(k, (now, None))
                history.setdefault(k, deque(maxlen=HISTORY_LEN)).append(sample(info, prev, now - t0))
            last_info = {k: info for k, info in infos.items() if info is not None}
            if any([learn(n, last_info[node_key(n)]) for n in nodes if node_key(n) in last_info]):
                save_nodes(nodes)
            pod_threads.update({k: last_info[k]["thread_count"] for k in k8s_targets if k in last_info})
            auto_prune()
            previous = {k: (now, info) for k, info in last_info.items()}
            time.sleep(POLL_SECONDS)


def learn(n, info):
    """Keep threads and upstream from INFO; True if n changed."""
    seen = {"threads": info.get("thread_count")}
    if info["role"] != "master":
        seen["upstream"] = f"{info['master_host']}:{info['master_port']}"
    changed = {k: v for k, v in seen.items() if n.get(k) != v}
    n.update(changed)
    return bool(changed)


def is_alive(n):
    key = node_key(n)
    return alive[key] if key in alive else ping_node(*key)


def replication(n):
    info = last_info.get(node_key(n)) if is_alive(n) else None
    if not info:
        return None
    if info["role"] == "master":
        return {"role": "master", "replicas": replicas_of(info)}
    trend = offset_trend([s["repl_offset"] for s in history.get(node_key(n), [])])
    return {"role": "replica", "upstream": f"{info['master_host']}:{info['master_port']}",
            "link": info.get("master_link_status"), "last_io_seconds": info.get("master_last_io_seconds_ago"),
            "syncing": bool(info.get("master_sync_in_progress")), "offset": info.get("slave_repl_offset"),
            "psync_attempts": info.get("psync_attempts"), "psync_successes": info.get("psync_successes"),
            "upstream_writing": upstream_writing(info, trend["still_seconds"]), **trend}


def replication_map(key):
    """Replication tree from key's topmost upstream down, built from the latest poll."""
    up = {k: (i["master_host"], int(i["master_port"])) for k, i in last_info.items() if i["role"] != "master"}
    instances = {a: label for label, i in k8s_upstreams().items() for a in i["external"]}
    root, seen = key, {key}
    while root in up and up[root] not in seen:
        root = up[root]
        seen.add(root)

    def branch(k, path):
        info = last_info.get(k) or {}
        kids = sorted(c for c, u in up.items() if u == k and c not in path)
        return {"id": f"{k[0]}:{k[1]}", "here": k == key, "polled": bool(info), "role": info.get("role"),
                "instance": instances.get(f"{k[0]}:{k[1]}"),
                "link": info.get("master_link_status"),
                "unlisted": max(info.get("connected_slaves", 0) - len(kids), 0),
                "children": [branch(c, path | {c}) for c in kids]}
    return branch(root, {root})


def upstream_writing(info, still_seconds):
    """Whether a polled upstream took writes while the offset sat still; None if unknown."""
    polls = still_seconds // POLL_SECONDS
    samples = list(history.get((info["master_host"], int(info["master_port"])), []))[-polls:] if polls else []
    rates = [s["writes_per_sec"] for s in samples if s["writes_per_sec"] is not None]
    return any(rates) if rates else None


def prune_snapshots(n, keep):
    directory = connect(*node_key(n), 5).config_get("dir").get("dir") or "."
    args = ["sh", "-s", "--", directory, str(keep)]
    if n["runtime"] == "local":
        cmd = args
    elif n["runtime"] == "container":
        cmd = container_cmd(n["engine"], n.get("connection"), "exec", "-i", n["container_name"], *args)
    elif n["runtime"] == "ssh":
        cmd = remote.script_command(n, directory, keep)
    else:
        raise ValueError("pruning needs a local, container or ssh node")
    r = subprocess.run(cmd, input=remote.PRUNE_SNAPSHOTS, capture_output=True, text=True, timeout=60)
    if r.returncode != 0:
        raise RuntimeError((r.stderr or r.stdout).strip() or f"exit {r.returncode}")
    return r.stdout.strip()


def record_prune(n, keep, saved_file=None):
    try:
        result = {"output": prune_snapshots(n, keep) or "nothing to remove"}
    except Exception as e:
        result = {"error": str(e)}
    pruned[node_key(n)] = {"file": saved_file, "time": time.time(), **result}
    return result


def auto_prune():
    # cron nodes prune after each new save
    for n in nodes:
        saved = last_info.get(node_key(n), {}).get("last_saved_file")
        if n.get("bgsave_cron") and saved and pruned.get(node_key(n), {}).get("file") != saved:
            pruned[node_key(n)] = {"file": saved}
            threading.Thread(target=record_prune, args=(n, n.get("bgsave_keep", DEFAULT_KEEP), saved),
                             daemon=True).start()


def persistence(n):
    info = last_info.get(node_key(n)) if is_alive(n) else None
    if not info:
        return None
    try:
        conn = connect(*node_key(n), 2)
        config = {**conn.config_get("dir"), **conn.config_get("snapshot_cron")}
    except Exception:
        config = {}
    return {"saved_file": info.get("last_saved_file") or "", "last_save": info.get("last_success_save"),
            "duration": info.get("last_success_save_duration_sec"), "status": info.get("rdb_last_bgsave_status"),
            "error": info.get("last_error") or "", "changes": info.get("rdb_changes_since_last_success_save"),
            "saving": bool(info.get("saving")), "percent": info.get("current_snapshot_perc"),
            "dir": config.get("dir"), "cron": config.get("snapshot_cron"),
            "keep": n.get("bgsave_keep", DEFAULT_KEEP), "prune": pruned.get(node_key(n)), "runtime": n["runtime"]}


def offset_trend(offsets):
    """How long the offset has been still, and when it last went backwards, over the history window.

    A still offset with the link up means stalled replication if the upstream is taking writes;
    a drop means the replica started over from a new upstream history, i.e. a full resync."""
    still = 0
    for older, newer in zip(reversed(offsets[:-1]), reversed(offsets[1:])):
        if older != newer:
            break
        still += 1
    drops = [i for i in range(1, len(offsets))
             if None not in (offsets[i - 1], offsets[i]) and offsets[i] < offsets[i - 1]]
    return {"window_seconds": max(len(offsets) - 1, 0) * POLL_SECONDS,
            "still_seconds": still * POLL_SECONDS,
            "resync_seconds_ago": (len(offsets) - 1 - drops[-1]) * POLL_SECONDS if drops else None}


def get_topology(host, port):
    """Fetch CLUSTER SHARDS from the given node and return a normalised list."""
    try:
        shards = connect(host, port, 2).execute_command("CLUSTER", "SHARDS")
        result = []
        for shard in (shards or []):
            # Response is a flat alternating key/value list at each level
            if isinstance(shard, (list, tuple)):
                sd = {shard[i]: shard[i + 1] for i in range(0, len(shard) - 1, 2)}
            else:
                sd = shard
            slots_raw = sd.get("slots", [])
            slot_ranges = [f"{slots_raw[i]}-{slots_raw[i+1]}" for i in range(0, len(slots_raw), 2)]
            for node_raw in (sd.get("nodes") or []):
                if isinstance(node_raw, (list, tuple)):
                    nd = {node_raw[i]: node_raw[i + 1] for i in range(0, len(node_raw) - 1, 2)}
                else:
                    nd = node_raw
                result.append({
                    "host": nd.get("ip", nd.get("endpoint", "unknown")),
                    "port": nd.get("port", 0),
                    "role": nd.get("role", "unknown"),
                    "slots": ", ".join(slot_ranges) or "none",
                })
        return result
    except Exception:
        return []


# ── Routes ─────────────────────────────────────────────────────────────────────

@app.route("/")
def index():
    return HOME_HTML


@app.route("/other")
def other_page():
    return OTHER_HTML


@app.route("/api/nodes", method="GET")
def api_get_nodes():
    response.content_type = "application/json"
    result = []
    for n in nodes:
        proc = processes.get(node_key(n))
        info = last_info.get(node_key(n)) if is_alive(n) else None
        result.append({
            "host": n["host"],
            "port": n["port"],
            "runtime": n["runtime"],
            "alive": is_alive(n),
            "managed": proc is not None,
            "pid": proc["pid"] if proc else None,
            "container_name": n.get("container_name"),
            "engine": n.get("engine"),
            "connection": n.get("connection"),
            "ssh_target": n.get("ssh_target"),
            "version": n.get("version"),
            "unit": n.get("unit"),
            "bgsave_keep": n.get("bgsave_keep", DEFAULT_KEEP),
            "replication": replication(n),
            "cluster": bool(info and info.get("cluster_enabled")),
            "link": link(n["host"], n["port"]),
            "down_reason": down_reason(node_key(n)),
        })
    return json.dumps(result)


@app.route("/api/nodes/add", method="POST")
def api_add_node():
    response.content_type = "application/json"
    data = request.json or {}
    host = data.get("host", "localhost").strip()
    port = int(data.get("port", 6379))
    try:
        password = read_password(data)
    except ValueError as e:
        return json.dumps({"ok": False, "error": str(e)})
    n = find_node((host, port))
    if not n:
        n = {"host": host, "port": port, "runtime": "external"}
        nodes.append(n)
    if data.get("unit"):
        n["unit"] = data["unit"]
    if password:
        n["password"] = password
    else:
        n.pop("password", None)
    save_nodes(nodes)
    return json.dumps({"ok": True})


@app.route("/api/nodes/bgsave", method="POST")
def api_bgsave():
    response.content_type = "application/json"
    data = request.json or {}
    n = find_node((data.get("host", "").strip(), int(data.get("port", 0))))
    if not n:
        return json.dumps({"ok": False, "error": "not in the node list"})
    try:
        connect(*node_key(n), 60).bgsave()
        return json.dumps({"ok": True})
    except Exception as e:
        return json.dumps({"ok": False, "error": str(e)})


@app.route("/api/nodes/prune", method="POST")
def api_prune():
    response.content_type = "application/json"
    data = request.json or {}
    n = find_node((data.get("host", "").strip(), int(data.get("port", 0))))
    if not n:
        return json.dumps({"ok": False, "error": "not in the node list"})
    try:
        keep = read_bgsave({"bgsave_keep": data.get("keep")})["bgsave_keep"]
    except ValueError as e:
        return json.dumps({"ok": False, "error": str(e)})
    result = record_prune(n, keep)
    return json.dumps({"ok": "error" not in result, **result})


@app.route("/api/hosts/discover", method="POST")
def api_discover():
    response.content_type = "application/json"
    host = (request.json or {}).get("host", "").strip()
    via = next((n for n in nodes if n["host"] == host and n["runtime"] == "ssh"), None)
    if not via:
        return json.dumps({"ok": False, "error": f"no ssh node on {host or 'that host'} to connect through"})
    try:
        r = subprocess.run(remote.script_command(via), input=remote.DISCOVER_SCRIPT,
                           capture_output=True, text=True, timeout=30)
    except subprocess.TimeoutExpired:
        return json.dumps({"ok": False, "error": "ssh timed out after 30s"})
    if r.returncode != 0:
        return json.dumps({"ok": False, "error": (r.stderr or r.stdout).strip()})
    found = []
    for line in r.stdout.splitlines():
        port, unit, auth = line.split()
        found.append({"port": int(port), "unit": unit, "auth": auth == "yes",
                      "listed": find_node((host, int(port))) is not None})
    return json.dumps({"ok": True, "found": found})


@app.route("/api/nodes/forget", method="POST")
def api_forget_node():
    response.content_type = "application/json"
    data = request.json or {}
    host = data.get("host", "").strip()
    port = int(data.get("port", 0))
    nodes[:] = [n for n in nodes if node_key(n) != (host, port)]
    save_nodes(nodes)
    return json.dumps({"ok": True})


@app.route("/api/nodes/readdress", method="POST")
def api_readdress_host():
    response.content_type = "application/json"
    data = request.json or {}
    old, new = data.get("old_host", "").strip(), data.get("new_host", "").strip()
    moving = [n for n in nodes if n["host"] == old]
    if not moving or not new or new == old:
        return json.dumps({"ok": False, "error": "pick a listed host and a different new address"})
    clash = [f"{new}:{n['port']}" for n in moving if find_node((new, int(n["port"])))]
    if clash:
        return json.dumps({"ok": False, "error": f"already listed: {', '.join(clash)}"})
    # replicas following the old address, live or remembered (restarts drop REPLICAOF)
    following = {k: info["master_port"] for k, info in last_info.items() if info.get("master_host") == old}
    following.update({node_key(n): int(n["upstream"].rpartition(":")[2]) for n in nodes
                      if n.get("upstream", "").rpartition(":")[0] == old and node_key(n) not in following})
    stranded = [{"host": new if k[0] == old else k[0], "port": k[1], "upstream_port": port}
                for k, port in following.items()]
    for n in moving:
        if node_key(n) in processes:
            processes[(new, int(n["port"]))] = processes.pop(node_key(n))
        n["host"] = new
        user, at, target = n.get("ssh_target", "").rpartition("@")
        if target == old:
            n["ssh_target"] = f"{user}{at}{new}"
    save_nodes(nodes)
    return json.dumps({"ok": True, "moved": len(moving), "stranded": stranded})


@app.route("/api/nodes/start", method="POST")
def api_start_node():
    response.content_type = "application/json"
    data = request.json or {}
    port = int(data.get("port", 6379))
    maxmemory = data.get("maxmemory", "").strip()
    extra = data.get("flags", "").strip()
    try:
        settings = dict(cluster_mode=bool(data.get("cluster_mode")), cascading=bool(data.get("cascading")),
                        password=read_password(data), **read_bgsave(data))
    except ValueError as e:
        return json.dumps({"ok": False, "error": str(e)})

    key = ("localhost", port)
    if key in processes:
        return json.dumps({"ok": False, "error": f"Port {port} is already managed"})

    cmd = ["dragonfly", f"--port={port}", "--bind=0.0.0.0", *dragonfly_flags(settings),
           *bgsave_flags(settings, settings["bgsave_path"])]
    if maxmemory:
        cmd.append(f"--maxmemory={maxmemory}")
    if extra:
        cmd += extra.split()

    try:
        proc = subprocess.Popen(cmd)
        processes[key] = {"proc": proc, "pid": proc.pid}
        n = find_node(key)
        if n:
            nodes.remove(n)
        nodes.append({"host": "localhost", "port": port, "runtime": "local", **{k: v for k, v in settings.items() if v}})
        save_nodes(nodes)
        return json.dumps({"ok": True, "pid": proc.pid, "cmd": printable(cmd)})
    except FileNotFoundError:
        return json.dumps({"ok": False, "error": "dragonfly binary not found in $PATH"})
    except Exception as e:
        return json.dumps({"ok": False, "error": str(e)})


@app.route("/api/nodes/start-container", method="POST")
def api_start_container():
    response.content_type = "application/json"
    data = request.json or {}
    engine = data.get("engine", "podman")
    if engine not in ENGINES:
        return json.dumps({"ok": False, "error": f"engine must be one of {', '.join(ENGINES)}"})
    connection = data.get("connection", "").strip()
    name = data.get("name", "").strip()
    port = int(data.get("port", 6379))
    maxmemory_gb = int(data.get("maxmemory_gb", 1))
    threads = int(data.get("threads", 2))
    host = data.get("host", "localhost").strip()
    try:
        settings = dict(cluster_mode=bool(data.get("cluster_mode")), cascading=bool(data.get("cascading")),
                        password=read_password(data), tiered_gb=read_tiered_gb(data, maxmemory_gb),
                        **read_bgsave(data))
    except ValueError as e:
        return json.dumps({"ok": False, "error": str(e)})

    if not name:
        return json.dumps({"ok": False, "error": "container name is required"})
    # dragonfly exits at startup unless maxmemory gives each thread at least 256MiB
    if threads < 1 or maxmemory_gb * 4 < threads:
        return json.dumps({"ok": False, "error": f"{maxmemory_gb}GB is too small for {threads} threads: "
                                                 f"allow 256MB per thread, i.e. at most {maxmemory_gb * 4} threads"})

    cmd = [
        *container_cmd(engine, connection, "run", "-d", "--name", name),
        # tiering needs io_uring, blocked by seccomp and SELinux
        *(["-v", "/data", "--security-opt", "label=disable", "--security-opt", "seccomp=unconfined"]
          if settings["tiered_gb"] else []),
        *(["-v", f"{settings['bgsave_path']}:/snapshots"] if settings["bgsave_path"] else []),
        "-p", f"{port}:{port}",
        "--ulimit", "memlock=-1",
        DRAGONFLY_IMAGE,
        "--lua_allow_undeclared_auto_correct=true",
        f"--port={port}",
        "--maxmemory", f"{maxmemory_gb}gb",
        f"--proactor_threads={threads}",
        *tiered_flags(settings["tiered_gb"], "/data"),
        *bgsave_flags(settings, "/snapshots" if settings["bgsave_path"] else None),
        *dragonfly_flags(settings),
    ]

    try:
        if settings["tiered_gb"]:
            free_gb = container_free_gb(engine, connection)
            if free_gb < settings["tiered_gb"]:
                return json.dumps({"ok": False, "error": f"only {free_gb:.0f}GB free in {engine} storage "
                                                         f"for {settings['tiered_gb']}GB of SSD"})
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
        if result.returncode != 0:
            return json.dumps({"ok": False, "error": result.stderr.strip(), "cmd": printable(cmd)})
        container_id = result.stdout.strip()
        entry = {"host": host, "port": port, "runtime": "container", "engine": engine, "threads": threads,
                 "container_name": name, "connection": connection, **{k: v for k, v in settings.items() if v}}
        if not find_node((host, port)):
            nodes.append(entry)
            save_nodes(nodes)
        return json.dumps({"ok": True, "container_id": container_id[:12], "cmd": printable(cmd)})
    except FileNotFoundError:
        return json.dumps({"ok": False, "error": f"{engine} not found in $PATH"})
    except subprocess.TimeoutExpired:
        return json.dumps({"ok": False, "error": f"{engine} run timed out after 60s"})
    except Exception as e:
        return json.dumps({"ok": False, "error": str(e)})


@app.route("/api/nodes/install", method="POST")
def api_install_node():
    response.content_type = "application/json"
    data = request.json or {}
    target = data.get("ssh_target", "").strip()
    if not target:
        return json.dumps({"ok": False, "error": "ssh target is required"})
    host = data.get("host", "").strip() or target.split("@")[-1]
    ssh_key = os.path.expanduser(data.get("ssh_key", "").strip())
    if ssh_key and not os.path.isfile(ssh_key):
        return json.dumps({"ok": False, "error": f"ssh key file not found: {ssh_key}"})
    port = int(data.get("port", 6379))
    maxmemory = data.get("maxmemory", "").strip()
    try:
        tiered_gb = read_tiered_gb(data, gib(maxmemory))
        ssd_path = read_ssd_path(data, tiered_gb)
        bgsave = read_bgsave(data)
    except ValueError as e:
        return json.dumps({"ok": False, "error": str(e)})
    # matches the service directories in remote.INSTALL_SCRIPT
    flags = " ".join(filter(None, [f"--maxmemory={maxmemory}" if maxmemory else "",
                                   *tiered_flags(tiered_gb, f"{ssd_path or '/var/lib'}/dragonfly-{port}"),
                                   # quoted for systemd: cron has spaces
                                   *(f'"{f}"' for f in bgsave_flags(bgsave, None)),
                                   data.get("flags", "").strip()]))

    n = find_node((host, port))
    if n and n["runtime"] not in ("external", "ssh"):
        return json.dumps({"ok": False, "error": f"{host}:{port} is already a {n['runtime']} node"})
    try:
        version = data.get("version", "").strip() or remote.latest_version()
    except Exception as e:
        return json.dumps({"ok": False, "error": f"could not look up the latest release: {e}"})

    try:
        password = read_password(data)
    except ValueError as e:
        return json.dumps({"ok": False, "error": str(e)})
    settings = dict(runtime="ssh", ssh_target=target, ssh_key=ssh_key, version=version, flags=flags,
                    cluster_mode=bool(data.get("cluster_mode")), cascading=bool(data.get("cascading")),
                    password=password, tiered_gb=tiered_gb, ssd_path=ssd_path, **bgsave)

    # only list the node once the install succeeds, so a failed install leaves nothing behind
    def register():
        m = find_node((host, port))
        if not m:
            m = {"host": host, "port": port}
            nodes.append(m)
        m.update(settings)
        save_nodes(nodes)

    node = {"port": port, **settings}
    cmd = remote.install_command(node, dragonfly_flags(node))
    return json.dumps({"ok": True, "version": version,
                       "job": run_job(cmd, remote.INSTALL_SCRIPT, register)})


@app.route("/api/nodes/start-ssh", method="POST")
def api_start_ssh():
    response.content_type = "application/json"
    data = request.json or {}
    n = find_node((data.get("host", "").strip(), int(data.get("port", 0))))
    if not n or n["runtime"] != "ssh":
        return json.dumps({"ok": False, "error": "not an ssh node"})
    return json.dumps({"ok": True, "job": run_job(remote.install_command(n, dragonfly_flags(n)), remote.INSTALL_SCRIPT)})


@app.route("/api/nodes/uninstall", method="POST")
def api_uninstall_node():
    response.content_type = "application/json"
    data = request.json or {}
    n = find_node((data.get("host", "").strip(), int(data.get("port", 0))))
    if not n or n["runtime"] != "ssh":
        return json.dumps({"ok": False, "error": "not an ssh node"})

    def forget():
        nodes.remove(n)
        save_nodes(nodes)

    return json.dumps({"ok": True, "job": run_job(remote.uninstall_command(n), remote.UNINSTALL_SCRIPT, forget)})


@app.route("/api/jobs/<job_id>", method="GET")
def api_job(job_id):
    response.content_type = "application/json"
    job = jobs.get(job_id)
    if not job:
        return json.dumps({"ok": False, "error": f"unknown job {job_id}"})
    since = int(request.query.get("since", 0))
    return json.dumps({"log": job["log"][since:], "done": job["done"], "ok": job["ok"]})


def stop_local(n):
    entry = processes.pop(node_key(n), None)
    if not entry:
        return {"ok": False, "error": f"Port {n['port']} is not managed by this UI"}
    try:
        entry["proc"].terminate()
        entry["proc"].wait(timeout=5)
    except Exception:
        pass
    return {"ok": True}


def stop_container(n):
    out_lines = []
    for action in (["stop"], ["rm", "-v"]):
        r = subprocess.run(
            container_cmd(n["engine"], n.get("connection"), *action, n["container_name"]),
            capture_output=True, text=True, timeout=30,
        )
        out_lines.append(f"{n['engine']} {' '.join(action)}: {(r.stdout or r.stderr).strip()}")
    nodes.remove(n)
    save_nodes(nodes)
    return {"ok": True, "output": "\n".join(out_lines)}


def stop_ssh(n):
    try:
        r = subprocess.run(remote.stop_command(n), capture_output=True, text=True, timeout=30)
    except subprocess.TimeoutExpired:
        return {"ok": False, "error": "ssh timed out after 30s"}
    if r.returncode != 0:
        return {"ok": False, "error": (r.stderr or r.stdout).strip()}
    return {"ok": True}


STOPPERS = {"local": stop_local, "container": stop_container, "ssh": stop_ssh}


class Diagnosis(NamedTuple):
    source: Literal["process", "podman", "docker", "systemd", "ssh"]
    state: Literal["crashed", "oom_killed", "stopped", "missing", "running_unreachable", "host_unreachable"]
    summary: str
    detail: str = ""
    at: float = 0.0  # time of the check


DIAGNOSE_SECONDS = 60
DIAGNOSE_TIMEOUT = 15
STAMP = re.compile(r"(\d{4}-\d\d-\d\d)[T ](\d\d:\d\d:\d\d)(?:\.\d+)?\s*(Z|UTC|[+-]\d\d:\d\d)?")


def clock(stamp):
    """' at HH:MM' local time, or '' when unknown."""
    m = STAMP.search(stamp or "")
    if not m or not m.group(3) or m.group(1).startswith("0001"):
        return ""
    tz = "+00:00" if m.group(3) in ("Z", "UTC") else m.group(3)
    return datetime.fromisoformat(f"{m.group(1)}T{m.group(2)}{tz}").astimezone().strftime(" at %H:%M")


def signal_name(number):
    try:
        return signal.Signals(number).name
    except ValueError:
        return f"signal {number}"


def read_returncode(code):
    if code is None:
        return Diagnosis("process", "running_unreachable", "process running but its port does not answer")
    if code < 0:
        return Diagnosis("process", "crashed", f"killed by {signal_name(-code)}")
    return Diagnosis("process", "stopped" if code == 0 else "crashed", f"exited with code {code}")


def read_inspect(engine, name, returncode, stdout, stderr):
    if returncode != 0:
        if "no such" in stderr.lower():
            return Diagnosis(engine, "missing", f"container {name} not found", stderr.strip())
        return Diagnosis(engine, "host_unreachable", f"{engine} inspect failed", stderr.strip())
    state = json.loads(stdout)[0]["State"]
    status, code, error = state.get("Status", "unknown"), state.get("ExitCode", 0), state.get("Error") or ""
    at = clock(state.get("FinishedAt"))
    if status == "running":
        return Diagnosis(engine, "running_unreachable", "container running but its port does not answer")
    if state.get("OOMKilled"):
        return Diagnosis(engine, "oom_killed", f"OOM killed (exit {code}){at}")
    if status != "exited" or code == 0:
        return Diagnosis(engine, "stopped", f"{status} (exit {code}){at}")
    return Diagnosis(engine, "crashed", f"crashed (exit {code}){at}" + (f": {error}" if error else ""))


def read_systemctl(returncode, stdout, stderr):
    if returncode == 255:
        lines = stderr.strip().splitlines()
        return Diagnosis("ssh", "host_unreachable", "host unreachable" + (f": {lines[-1]}" if lines else ""),
                         stderr.strip())
    show, _, journal = stdout.partition("---\n")
    p = dict(line.split("=", 1) for line in show.splitlines() if "=" in line)
    active, result, status = p.get("ActiveState", ""), p.get("Result", ""), p.get("ExecMainStatus", "0")
    at = clock(p.get("ExecMainExitTimestamp"))

    def diagnosis(state, summary):
        return Diagnosis("systemd", state, summary, journal.strip())

    if p.get("LoadState") == "not-found":
        return diagnosis("missing", "service not installed")
    if active in ("active", "activating", "reloading", "deactivating"):
        return diagnosis("running_unreachable", f"{p.get('SubState', active)} but its port does not answer")
    if result in ("signal", "core-dump"):
        name = signal_name(int(status)).removeprefix("SIG") if status.isdigit() else status
        return diagnosis("crashed", f"failed (signal {name}){at}")
    if result == "oom-kill":
        return diagnosis("oom_killed", f"OOM killed{at}")
    if result == "exit-code":
        return diagnosis("crashed", f"failed (exit {status}){at}")
    if result in ("success", ""):
        return diagnosis("stopped", f"{active or 'unknown'}{at}")
    return diagnosis("crashed", f"failed ({result}){at}")


def diagnose_local(n):
    entry = processes.get(node_key(n))
    if not entry:
        return Diagnosis("process", "stopped", "no process started by this Fleet Manager")
    return read_returncode(entry["proc"].poll())


def diagnose_container(n):
    engine, connection, name = n["engine"], n.get("connection"), n["container_name"]
    try:
        r = subprocess.run(container_cmd(engine, connection, "inspect", name),
                           capture_output=True, text=True, timeout=DIAGNOSE_TIMEOUT)
        d = read_inspect(engine, name, r.returncode, r.stdout, r.stderr)
        if r.returncode == 0:
            logs = subprocess.run(container_cmd(engine, connection, "logs", "--tail", "20", name), text=True,
                                  stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=DIAGNOSE_TIMEOUT)
            d = d._replace(detail=logs.stdout.strip())
        return d
    except (OSError, subprocess.TimeoutExpired) as e:
        return Diagnosis(engine, "host_unreachable", f"{engine} did not answer", str(e))


def diagnose_ssh(n):
    try:
        r = subprocess.run(remote.diagnose_command(n), capture_output=True, text=True, timeout=DIAGNOSE_TIMEOUT)
    except subprocess.TimeoutExpired:
        return Diagnosis("ssh", "host_unreachable", f"host unreachable (ssh timed out after {DIAGNOSE_TIMEOUT}s)")
    return read_systemctl(r.returncode, r.stdout, r.stderr)


DIAGNOSERS = {"local": diagnose_local, "container": diagnose_container, "ssh": diagnose_ssh}
diagnose_pool = ThreadPoolExecutor(max_workers=8)
diagnosing = set()  # node keys with a diagnosis in flight


def run_diagnoser(key, n, diagnose):
    try:
        d = diagnose(n)
        error = probe_errors.get(key)
        if d.state == "running_unreachable" and error:  # e.g. NOAUTH, not a closed port
            d = d._replace(summary=d.summary.replace(" but its port does not answer", f", but INFO failed: {error}"))
        down_reasons[key] = d._replace(at=time.time())
    except Exception as e:
        print(f"diagnosing {key} failed: {e}", file=sys.stderr)
    finally:
        diagnosing.discard(key)


def diagnose_down(down):
    """Diagnoses newly down nodes, then each again every DIAGNOSE_SECONDS."""
    for k in set(down_reasons) - down:
        down_reasons.pop(k, None)
    for k in down - diagnosing:
        n = find_node(k)
        diagnose = DIAGNOSERS.get(n["runtime"]) if n else None
        last = down_reasons.get(k)
        if diagnose and (not last or time.time() - last.at >= DIAGNOSE_SECONDS):
            diagnosing.add(k)
            diagnose_pool.submit(run_diagnoser, k, n, diagnose)


def down_reason(key):
    d = down_reasons.get(key)
    return d._asdict() if d else None


@app.route("/api/nodes/stop", method="POST")
def api_stop_node():
    response.content_type = "application/json"
    data = request.json or {}
    host, port = data.get("host", "localhost").strip(), int(data.get("port", 0))
    n = find_node((host, port))
    stop = STOPPERS.get(n["runtime"]) if n else None
    if not stop:
        return json.dumps({"ok": False, "error": f"{host}:{port} is not managed by this UI"})
    return json.dumps(stop(n))


@app.route("/api/cluster/init", method="POST")
def api_cluster_init():
    response.content_type = "application/json"
    data = request.json or {}
    stdout, stderr, code = run_cluster_mgr(
        "--action=config_single_remote",
        f'--target_host={data.get("host", "localhost").strip()}',
        f'--target_port={int(data.get("port", 6379))}',
    )
    return json.dumps({"ok": code == 0, "stdout": stdout, "stderr": stderr})


@app.route("/api/cluster/attach", method="POST")
def api_cluster_attach():
    response.content_type = "application/json"
    data = request.json or {}
    stdout, stderr, code = run_cluster_mgr(
        "--action=attach",
        f'--target_host={data.get("target_host", "localhost").strip()}',
        f'--target_port={int(data.get("target_port", 6379))}',
        f'--attach_host={data.get("attach_host", "localhost").strip()}',
        f'--attach_port={int(data.get("attach_port", 6380))}',
    )
    return json.dumps({"ok": code == 0, "stdout": stdout, "stderr": stderr})


@app.route("/api/cluster/move", method="POST")
def api_cluster_move():
    response.content_type = "application/json"
    data = request.json or {}
    stdout, stderr, code = run_cluster_mgr(
        "--action=move",
        f'--target_host={data.get("target_host", "localhost").strip()}',
        f'--target_port={int(data.get("target_port", 6379))}',
        f'--slot_start={int(data.get("slot_start", 0))}',
        f'--slot_end={int(data.get("slot_end", 16383))}',
    )
    return json.dumps({"ok": code == 0, "stdout": stdout, "stderr": stderr})


@app.route("/api/topology", method="GET")
def api_topology():
    response.content_type = "application/json"
    for n in nodes:
        if is_alive(n):
            topo = get_topology(*node_key(n))
            if topo:
                return json.dumps({"source": f"{n['host']}:{n['port']}", "nodes": topo})
    return json.dumps({"source": None, "nodes": []})


@app.route("/api/replication/start", method="POST")
def api_replication_start():
    response.content_type = "application/json"
    data = request.json or {}
    n = find_node((data.get("host", "").strip(), int(data.get("port", 0))))
    if n and data.get("upstream_instance"):
        return replicate_from_instance(n, data["upstream_instance"], data.get("upstream_address", "").strip())
    up = find_node((data.get("upstream_host", "").strip(), int(data.get("upstream_port", 0))))
    if not n or not up:
        return json.dumps({"ok": False, "error": "pick a replica and an upstream from the node list"})
    if n is up:
        return json.dumps({"ok": False, "error": "a node cannot replicate from itself"})
    # the replica dials the upstream itself, so the address this UI uses may not work from there
    address = data.get("upstream_address", "").strip() or f"{up['host']}:{up['port']}"
    up_host, _, up_port = address.rpartition(":")
    try:
        r = connect(*node_key(n), 30)
        r.config_set("masterauth", up.get("password", ""))
        r.execute_command("REPLICAOF", up_host, int(up_port))
        return json.dumps({"ok": True})
    except Exception as e:
        return json.dumps({"ok": False, "error": str(e)})


def k8s_upstreams():
    """Watched instances by label, for the Replicate form and the replication map."""
    return {instance_label(s["context"], i): {"context": s["context"], **i}
            for s in k8s_view for i in s["instances"]}


def replicate_from_instance(n, label, address):
    i = k8s_upstreams().get(label)
    if not i:
        return json.dumps({"ok": False, "error": f"{label} is not a watched Kubernetes instance"})
    address = address or (i["external"] or [""])[0]
    if not address:
        return json.dumps({"ok": False, "error": f"{label} has a {i['service_type']} Service, which nothing outside "
                                                 "the cluster can reach: set its Service type to NodePort or "
                                                 "LoadBalancer in Edit, or enter an address"})
    secret, error = password(i["context"], i["namespace"], i["auth"])
    if error:
        return json.dumps({"ok": False, "error": error})
    up_host, _, up_port = address.rpartition(":")
    try:
        r = connect(*node_key(n), 30)
        r.config_set("masterauth", secret or "")
        r.execute_command("REPLICAOF", up_host, int(up_port))
        return json.dumps({"ok": True})
    except Exception as e:
        return json.dumps({"ok": False, "error": str(e)})


@app.route("/api/replication/promote", method="POST")
def api_replication_promote():
    response.content_type = "application/json"
    data = request.json or {}
    n = find_node((data.get("host", "").strip(), int(data.get("port", 0))))
    if not n:
        return json.dumps({"ok": False, "error": "not in the node list"})
    try:
        connect(*node_key(n), 5).execute_command("REPLICAOF", "NO", "ONE")
        n.pop("upstream", None)
        save_nodes(nodes)
        return json.dumps({"ok": True})
    except Exception as e:
        return json.dumps({"ok": False, "error": str(e)})


@app.route("/api/nodes/<host>/<port:int>/info", method="GET")
def api_node_info(host, port):
    response.content_type = "application/json"
    try:
        info = connect(host, port, 2).info()
        return json.dumps({
            "version": info.get("dragonfly_version", info.get("redis_version", "N/A")),
            "uptime_in_seconds": info.get("uptime_in_seconds", "N/A"),
            "used_memory_human": info.get("used_memory_human", "N/A"),
            "used_memory_rss_human": info.get("used_memory_rss_human", "N/A"),
            "connected_clients": info.get("connected_clients", "N/A"),
            "total_commands_processed": info.get("total_commands_processed", "N/A"),
            "role": info.get("role", "N/A"),
        })
    except Exception as e:
        return json.dumps({"error": str(e)})


def specified_threads(n):
    m = re.search(r"--proactor_threads[= ](\d+)", n.get("flags", ""))
    return n.get("threads") or (int(m.group(1)) if m else None)


def node_metrics(n, metrics):
    samples = list(history.get(node_key(n), []))
    up = is_alive(n)
    latest = samples[-1] if samples and up else {}
    return {
        "host": n["host"],
        "port": n["port"],
        "alive": up,
        "runtime": n["runtime"],
        "threads": specified_threads(n),
        "series": {name: [s[name] for s in samples] for name in metrics},
        "warnings": [name for name in metrics if breached(name, latest.get(name))],
        "down_reason": down_reason(node_key(n)),
    }


def metric_defs(metrics):
    return [{"name": name, "label": m.label, "unit": m.unit, "warn_when": m.warn_when,
             "threshold": thresholds.get(name)} for name, m in metrics.items()]


@app.route("/api/metrics", method="GET")
def api_metrics():
    response.content_type = "application/json"
    return json.dumps({"metrics": metric_defs(METRICS), "nodes": [node_metrics(n, METRICS) for n in nodes],
                       "pods": k8s_pods(), "k8s": k8s_cpu_rows()})


@app.route("/api/nodes/<host>/<port:int>/metrics", method="GET")
def api_node_metrics(host, port):
    response.content_type = "application/json"
    n = find_target((host, port))
    if not n:
        return json.dumps({"error": f"{host}:{port} is not in the node list or a watched Kubernetes pod"})
    return json.dumps({"metrics": metric_defs(ALL_METRICS), "node": node_metrics(n, ALL_METRICS),
                       "replication": replication(n), "replication_map": replication_map((host, port)),
                       "persistence": persistence(n)})


@app.route("/node/<host>/<port:int>")
def node_page(host, port):
    return NODE_HTML


@app.route("/api/thresholds", method="POST")
def api_set_thresholds():
    response.content_type = "application/json"
    data = request.json or {}
    try:
        updates = {name: None if data[name] in (None, "") else float(data[name])
                   for name in METRICS if name in data}
    except (TypeError, ValueError) as e:
        return json.dumps({"ok": False, "error": f"thresholds must be numbers: {e}"})
    thresholds.update(updates)
    with open(THRESHOLDS_FILE, "w") as f:
        json.dump(thresholds, f)
    return json.dumps({"ok": True, "thresholds": thresholds})


# Not in nodes: node actions would fight the operator
def load_scopes():
    try:
        with open(K8S_FILE) as f:
            return json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        return []


k8s_scopes = load_scopes()


def read_scope():
    data = request.json or {}
    return {"context": data.get("context", "").strip(), "namespace": data.get("namespace", "").strip() or "default"}


def save_scopes():
    with open(K8S_FILE, "w") as f:
        json.dump(k8s_scopes, f)


class CreateSpec(NamedTuple):
    context: str
    namespace: str
    name: str
    instances: int  # total pods: one master plus replicas
    version: str  # "" means the operator's default image
    cpus: float | None
    memory_gb: float | None
    password: str | None
    snapshot_cron: str | None
    evict_seconds: int | None  # None keeps the Kubernetes default
    snapshot_gb: int | None
    tiered_gb: int | None
    pod_policy: Literal["OrderedReady", "Parallel"]
    service_type: Literal["ClusterIP", "LoadBalancer", "NodePort"]
    pull_policy: Literal["Always", "IfNotPresent"]
    ha_preset: bool  # merge every HA fix into the spec


def read_number(data, field, label, kind):
    raw = str(data.get(field) or "").strip()
    if not raw:
        return None
    try:
        value = kind(raw)
    except ValueError:
        value = 0
    if value <= 0:
        raise ValueError(f"{label} must be a positive {'whole ' if kind is int else ''}number")
    return value


def read_choice(data, field, choices):
    value = data.get(field) or choices[0]
    if value not in choices:
        raise ValueError(f"{field} must be one of {', '.join(choices)}")
    return value


def read_instance(data):
    context = (data.get("context") or "").strip()
    if not context:
        raise ValueError("pick a kube context")
    name = (data.get("name") or "").strip()
    # 40 leaves room for StatefulSet pod and PVC suffixes
    if len(name) > 40 or not re.fullmatch(r"[a-z0-9]([-a-z0-9]*[a-z0-9])?", name):
        raise ValueError("name must be lowercase letters, digits and '-', at most 40 characters")
    return {"context": context, "namespace": (data.get("namespace") or "").strip() or "default", "name": name}


def read_sizing(data):
    """The fields create and edit share."""
    instances = read_number(data, "instances", "Instances", int)
    if not instances:
        raise ValueError("Instances must be at least 1")
    version = (data.get("version") or "").strip()
    if version and not re.fullmatch(k8s.VERSION, version):
        raise ValueError("version must look like v1.2.3")
    cpus = read_number(data, "cpus", "CPUs", float)
    memory_gb = read_number(data, "memory_gb", "Memory (GB)", float)
    # a thread per CPU, 256MB each; maxmemory is 80%
    if memory_gb and not (cpus and math.ceil(cpus) <= memory_gb * 0.8 * 4):
        raise ValueError(f"Memory needs CPUs set, at most {int(memory_gb * 0.8 * 4)} for {memory_gb:g} GB "
                         "(Dragonfly needs 256MB per CPU)")
    cron = " ".join((data.get("snapshot_cron") or "").split())
    if cron and not re.fullmatch(CRON, cron):
        raise ValueError("Snapshot schedule needs 5 to 7 cron fields, e.g. 0 * * * *")
    evict = read_number(data, "evict_seconds", "Evict after (s)", int)
    # 0 would evict on any brief node blip
    if evict is not None and not 10 <= evict <= 3600:
        raise ValueError("Evict after (s) must be 10 to 3600 seconds; blank means the Kubernetes default of 300")
    return {"instances": instances, "version": version and "v" + version.lstrip("v"),
            "cpus": cpus, "memory_gb": memory_gb, "snapshot_cron": cron or None, "evict_seconds": evict}


def read_create(data):
    sizing = read_sizing(data)
    snapshot_gb = read_number(data, "snapshot_gb", "Snapshot volume (GB)", int)
    # the operator refuses a cron with nowhere to write
    if sizing["snapshot_cron"] and not snapshot_gb:
        raise ValueError("Snapshot schedule needs a snapshot volume")
    return CreateSpec(
        **read_instance(data), **sizing, password=read_password(data) or None, snapshot_gb=snapshot_gb,
        tiered_gb=read_tiered_gb(data, sizing["memory_gb"]) or None,
        pod_policy=read_choice(data, "pod_policy", ("OrderedReady", "Parallel")),
        service_type=read_choice(data, "service_type", ("ClusterIP", "LoadBalancer", "NodePort")),
        pull_policy=read_choice(data, "pull_policy", ("Always", "IfNotPresent")),
        ha_preset=data.get("ha_preset") is True)


class ChangeSpec(NamedTuple):
    context: str
    namespace: str
    name: str
    spec_hash: str  # the spec the form was filled from
    instances: int
    version: str  # "" means the operator's default image
    cpus: float | None
    memory_gb: float | None
    snapshot_cron: str | None
    evict_seconds: int | None
    service_type: Literal["ClusterIP", "LoadBalancer", "NodePort"]
    fixes: tuple  # HA check ids to fix


def read_change(data):
    """Every field is the full desired value; blank removes it."""
    spec_hash = str(data.get("spec_hash") or "").strip()
    if not spec_hash:
        raise ValueError("missing spec_hash; reopen Edit")
    fixes = data.get("fixes") or []
    if not isinstance(fixes, list) or not set(fixes) <= set(k8s.FIXES):
        raise ValueError(f"fixes must be a list of: {', '.join(k8s.FIXES)}")
    return ChangeSpec(**read_instance(data), spec_hash=spec_hash, **read_sizing(data), fixes=tuple(fixes),
                      service_type=read_choice(data, "service_type", ("ClusterIP", "LoadBalancer", "NodePort")))


@app.route("/k8s")
def k8s_page():
    return K8S_HTML


@app.route("/api/k8s/contexts", method="GET")
def api_k8s_contexts():
    response.content_type = "application/json"
    try:
        return json.dumps({"ok": True, "contexts": k8s.contexts()})
    except RuntimeError as e:
        return json.dumps({"ok": False, "error": str(e)})


def scope_status(scope, servers):
    server = servers.get(scope["context"])
    url = urllib.parse.urlsplit(server or "")
    status = {**scope, "server": server, "link": link(url.hostname, url.port or 443) if url.hostname else None}
    nhcs = k8s.attempt(lambda: k8s.read_nhcs(scope["context"]))
    medik8s = k8s.attempt(lambda: k8s.read_medik8s(scope["context"]))
    try:
        return {**status, "error": None, "instances": k8s.instances(scope, nhcs),
                "remediation": k8s.remediation_view(nhcs, medik8s)}
    except RuntimeError as e:
        return {**status, "error": str(e), "instances": []}


ADMIN_PORT = 9999  # the operator's own pod port; never has TLS
k8s_view = []  # scope statuses from the latest k8s_loop tick
k8s_wake = threading.Event()
forwards = {}  # pod key -> k8s.Forward, owned by k8s_loop
forwards_lock = threading.Lock()


def scope_id(scope):
    return scope["context"], scope["namespace"]


def pod_key(context, namespace, pod):
    return f"{pod}.{namespace}.{re.sub(r'[^A-Za-z0-9.-]', '-', context)}", ADMIN_PORT


def password(context, namespace, ref):
    """The Secret's value and None, or None and why it couldn't be read."""
    try:
        return (k8s.secret(context, namespace, ref) if ref else None), None
    except KeyError as e:
        return None, f"Secret {ref['name']}: no key {e}"
    except (RuntimeError, ValueError) as e:
        # --admin_nopass pods still answer without AUTH
        return None, f"Secret {ref['name']}: {e}"


def reconcile(desired):
    """Converge forwards on the desired pods and return their targets."""
    with forwards_lock:
        for key in set(forwards) - set(desired):
            forwards.pop(key).stop()
        targets = {}
        for key, pod in desired.items():
            f = forwards.get(key)
            # a new uid means the pod was recreated; the old forward is dead
            if not f or f.broken() or f.uid != pod["uid"]:
                previous = f and f.error()
                if f:
                    f.stop()
                f = forwards[key] = k8s.Forward(pod["context"], pod["namespace"], pod["pod"], pod["uid"],
                                                ADMIN_PORT, f.restarts + 1 if f else 0, previous)
            state = "up" if f.port else "reconnecting" if f.restarts else "connecting"
            forward_error = f.error()
            # INFO through a forward that isn't up only says so
            info_error = f.port and probe_errors.get(key) and f"INFO: {probe_errors[key]}"
            # an unreadable Secret is the root cause when a restarted pod can't start
            error = None if alive.get(key) else pod["secret_error"] or (
                forward_error and f"port-forward: {forward_error}") or info_error or None
            targets[key] = {**pod, "addr": ("127.0.0.1", f.port) if f.port else None,
                            "state": state, "restarts": f.restarts, "error": error}
        return targets


@atexit.register
def stop_forwards():
    forwards_lock.acquire()  # never released: k8s_loop must not start more
    for f in forwards.values():
        f.stop()


def k8s_loop():
    global k8s_view, k8s_targets
    good = {}  # scope id -> last status without an error
    with ThreadPoolExecutor(max_workers=8) as pool:
        while True:
            try:
                servers = k8s.servers()
            except RuntimeError:
                servers = {}  # each scope still reports its own kubectl error
            view = list(pool.map(lambda s: scope_status(s, servers), list(k8s_scopes)))
            # a failed listing keeps its last pods forwarded
            good = {scope_id(s): s if not s["error"] else good.get(scope_id(s), s) for s in view}
            desired = {}
            for scope in good.values():
                for i in scope["instances"]:
                    secret, secret_error = password(scope["context"], i["namespace"], i["auth"])
                    for p in i["pods"]:
                        desired[pod_key(scope["context"], i["namespace"], p["name"])] = {
                            "context": scope["context"], "namespace": i["namespace"], "instance": i["name"],
                            "pod": p["name"], "uid": p["uid"], "password": secret, "secret_error": secret_error,
                            "tiered_gb": i["tiered_gb"]}
            k8s_targets = reconcile(desired)
            k8s_view = view
            k8s_wake.wait(POLL_SECONDS)
            k8s_wake.clear()


def instance_label(context, i):
    return f"{context} / {i['namespace']}/{i['name']}"


def k8s_cpu_rows():
    """One row per desired pod, deduplicated across scopes."""
    rows = {}
    for scope in k8s_view:
        for i in scope["instances"]:
            for n in range(i["replicas"] or 0):
                key = pod_key(scope["context"], i["namespace"], f"{i['name']}-{n}")
                info = last_info.get(key) if alive.get(key) else None
                # Dragonfly runs one thread per limit CPU, rounded up
                threads = math.ceil(i["cpu_limit"]) if i["cpu_limit"] else pod_threads.get(key)
                rows[key] = {"instance": instance_label(scope["context"], i), "threads": threads, "alive": info is not None,
                             "cpu_count": info and info.get("thread_count")}
    return list(rows.values())


def pod_status(context, namespace, p):
    key = pod_key(context, namespace, p["name"])
    t = k8s_targets.get(key) or {"state": "connecting", "restarts": 0, "error": None}
    n = find_target(key) or {"host": key[0], "port": ADMIN_PORT, "runtime": "k8s", "addr": None}
    # a NotReady node is the root cause of any forward error
    return {**p, "key": key[0], "state": t["state"], "restarts": t["restarts"], "error": p["node_down"] or t["error"],
            "metrics": node_metrics(n, METRICS)}


def k8s_pods():
    """Metrics for each watched pod, deduplicated across scopes."""
    pods = {}
    for scope in k8s_view:
        for i in scope["instances"]:
            for p in i["pods"]:
                s = pod_status(scope["context"], i["namespace"], p)
                pods[s["key"]] = {**s["metrics"], "name": p["name"], "role": p["role"],
                                  "instance": instance_label(scope["context"], i),
                                  "state": s["state"], "restarts": s["restarts"], "error": s["error"]}
    return list(pods.values())


@app.route("/api/k8s", method="GET")
def api_k8s():
    response.content_type = "application/json"
    view = {scope_id(s): s for s in k8s_view}
    scopes = []
    for scope in list(k8s_scopes):
        status = view.get(scope_id(scope)) or {**scope, "server": None, "link": None, "error": None,
                                                "instances": [], "loading": True}
        instances = [{**i, "pods": [pod_status(status["context"], i["namespace"], p) for p in i["pods"]]}
                     for i in status["instances"]]
        scopes.append({**status, "instances": instances})
    return json.dumps({"metrics": metric_defs(METRICS), "scopes": scopes})


@app.route("/api/k8s/scopes/add", method="POST")
def api_k8s_add_scope():
    response.content_type = "application/json"
    scope = read_scope()
    if not scope["context"]:
        return json.dumps({"ok": False, "error": "pick a kube context"})
    if scope not in k8s_scopes:
        k8s_scopes.append(scope)
        save_scopes()
        k8s_wake.set()
    return json.dumps({"ok": True})


@app.route("/api/k8s/preview", method="POST")
def api_k8s_preview():
    response.content_type = "application/json"
    try:
        spec = read_create(request.json or {})
    except ValueError as e:
        return json.dumps({"ok": False, "yaml": "", "error": str(e)})
    result = k8s.preview(spec.context, k8s.manifest(spec, mask=True))
    return json.dumps({"ok": not result["error"], **result})


@app.route("/api/k8s/create", method="POST")
def api_k8s_create():
    response.content_type = "application/json"
    try:
        spec = read_create(request.json or {})
        output = k8s.create(spec.context, k8s.manifest(spec))
    except (ValueError, RuntimeError) as e:
        return json.dumps({"ok": False, "error": str(e)})
    if not any(s["context"] == spec.context and s["namespace"] in (spec.namespace, "*") for s in k8s_scopes):
        k8s_scopes.append({"context": spec.context, "namespace": spec.namespace})
        save_scopes()
    k8s_wake.set()
    return json.dumps({"ok": True, "output": output})


@app.route("/api/k8s/instance", method="GET")
def api_k8s_instance():
    response.content_type = "application/json"
    try:
        where = read_instance(request.query)
        df = k8s.dragonfly(**where)
        form = {**where, **k8s.fields(df), "spec_hash": k8s.spec_hash(df),
                "pod_policy": df["spec"].get("podManagementPolicy") or "OrderedReady",
                "app_secret": k8s.app_secret(df)}
    except (ValueError, RuntimeError) as e:
        return json.dumps({"ok": False, "error": str(e)})
    return json.dumps({"ok": True, "form": form})


def planned_change(spec):
    return k8s.change(k8s.dragonfly(spec.context, spec.namespace, spec.name), spec)


def apply_change(spec):
    """Patch, retrying once if only status moved since the read."""
    for retry in (False, True):
        patch, changes = planned_change(spec)
        if not changes:
            raise ValueError("Nothing to change")
        try:
            return k8s.patch(spec.context, spec.namespace, spec.name, patch)
        except RuntimeError as e:
            if retry or "Conflict" not in str(e):
                raise


@app.route("/api/k8s/change/preview", method="POST")
def api_k8s_change_preview():
    response.content_type = "application/json"
    try:
        spec = read_change(request.json or {})
        patch, changes = planned_change(spec)
        if changes:
            k8s.patch(spec.context, spec.namespace, spec.name, patch, "--dry-run=server")
    except (ValueError, RuntimeError) as e:
        return json.dumps({"ok": False, "changes": [], "error": str(e)})
    return json.dumps({"ok": True, "changes": changes, "spec_hash": spec.spec_hash, "error": None})


@app.route("/api/k8s/change/apply", method="POST")
def api_k8s_change_apply():
    response.content_type = "application/json"
    try:
        output = apply_change(read_change(request.json or {}))
    except (ValueError, RuntimeError) as e:
        return json.dumps({"ok": False, "error": str(e)})
    k8s_wake.set()
    return json.dumps({"ok": True, "output": output})


def read_nhc(data):
    """Context and NodeHealthCheck object from the form."""
    context = (data.get("context") or "").strip()
    name = (data.get("name") or "").strip()
    if not context:
        raise ValueError("pick a kube context")
    if len(name) > 63 or not re.fullmatch(r"[a-z0-9]([-a-z0-9]*[a-z0-9])?", name):
        raise ValueError("name must be lowercase letters, digits and '-', at most 63 characters")
    template = data.get("template")
    if not isinstance(template, dict) or set(template) != {"apiVersion", "kind", "name", "namespace"}:
        raise ValueError("pick a remediation template")
    min_healthy = str(data.get("min_healthy") or "").strip()
    # the API server accepts 0%
    if min_healthy in ("0", "0%"):
        raise ValueError("Min healthy 0% lets remediation act on every selected node at once; use 1 or more")
    unhealthy = read_number(data, "unhealthy_seconds", "Unhealthy for (s)", int)
    if not unhealthy or unhealthy < 1:
        raise ValueError("Unhealthy for (s) must be a whole number of seconds")
    return context, k8s.nhc_manifest(name, str(data.get("selector") or ""), min_healthy,
                                     template, unhealthy)


@app.route("/api/k8s/nhc/templates", method="GET")
def api_k8s_nhc_templates():
    response.content_type = "application/json"
    try:
        return json.dumps({"ok": True, "templates": k8s.read_templates(request.query.get("context") or "")})
    except RuntimeError as e:
        return json.dumps({"ok": False, "templates": [], "error": str(e)})


@app.route("/api/k8s/nhc/preview", method="POST")
def api_k8s_nhc_preview():
    response.content_type = "application/json"
    try:
        context, nhc = read_nhc(request.json or {})
    except ValueError as e:
        return json.dumps({"ok": False, "yaml": "", "error": str(e)})
    version = (request.json or {}).get("resource_version")
    if not version:
        result = k8s.preview(context, [nhc])
        return json.dumps({"ok": not result["error"], **result})
    try:
        text = k8s.patch_nhc(context, nhc, version, "--dry-run=server", "-o", "yaml")
    except RuntimeError as e:
        return json.dumps({"ok": False, "yaml": "", "error": stale(str(e))})
    return json.dumps({"ok": True, "yaml": text, "error": None})


def medik8s_plan():
    """The watched context and the objects that install its missing medik8s operators."""
    context = ((request.json or {}).get("context") or "").strip()
    if context not in {s["context"] for s in k8s_scopes}:
        raise ValueError("pick a watched context")
    state = k8s.read_medik8s(context)
    if not state["olm"]:
        raise ValueError("OLM is not installed in this cluster, so Fleet Manager cannot install the operators")
    return context, k8s.medik8s_plan(context, state["operators"])


@app.route("/api/k8s/medik8s/preview", method="POST")
def api_k8s_medik8s_preview():
    response.content_type = "application/json"
    try:
        context, objects = medik8s_plan()
    except (ValueError, RuntimeError) as e:
        return json.dumps({"ok": False, "yaml": "", "error": str(e)})
    text = k8s.create(context, objects, "--dry-run=client", "-o", "yaml")
    try:
        k8s.apply(context, objects, "--dry-run=server")
    except RuntimeError as e:
        return json.dumps({"ok": False, "yaml": text, "error": str(e)})
    return json.dumps({"ok": True, "yaml": text, "error": None})


@app.route("/api/k8s/medik8s/install", method="POST")
def api_k8s_medik8s_install():
    response.content_type = "application/json"
    try:
        context, objects = medik8s_plan()
        output = k8s.apply(context, objects)
    except (ValueError, RuntimeError) as e:
        return json.dumps({"ok": False, "error": str(e)})
    k8s_wake.set()
    return json.dumps({"ok": True, "output": output})


@app.route("/api/k8s/nhc/create", method="POST")
def api_k8s_nhc_create():
    response.content_type = "application/json"
    try:
        context, nhc = read_nhc(request.json or {})
        output = k8s.create(context, [nhc])
    except (ValueError, RuntimeError) as e:
        return json.dumps({"ok": False, "error": str(e)})
    k8s_wake.set()
    return json.dumps({"ok": True, "output": output})


def stale(error):
    if "the object has been modified" in error:
        return "Someone changed this NodeHealthCheck since you opened it. Close the form and click Edit again."
    return error


@app.route("/api/k8s/nhc/update", method="POST")
def api_k8s_nhc_update():
    response.content_type = "application/json"
    data = request.json or {}
    try:
        context, nhc = read_nhc(data)
        output = k8s.patch_nhc(context, nhc, data.get("resource_version") or "")
    except (ValueError, RuntimeError) as e:
        return json.dumps({"ok": False, "error": stale(str(e))})
    k8s_wake.set()
    return json.dumps({"ok": True, "output": output})


@app.route("/api/k8s/nhc/delete", method="POST")
def api_k8s_nhc_delete():
    response.content_type = "application/json"
    data = request.json or {}
    context, name = data.get("context") or "", data.get("name") or ""
    if not name or data.get("confirm") != name:
        return json.dumps({"ok": False, "error": f"type {name} to confirm"})
    try:
        output = k8s.delete_nhc(context, name)
    except RuntimeError as e:
        return json.dumps({"ok": False, "error": str(e)})
    k8s_wake.set()
    return json.dumps({"ok": True, "output": output})


class DrillIO:
    """Cluster and Redis calls for one instance's failover drill."""

    def __init__(self, context, namespace, name, secret):
        self.context, self.namespace, self.name, self.secret = context, namespace, name, secret
        self.forward, self.pod = None, None

    def master(self):
        try:
            pods = json.loads(k8s.kubectl("--context", self.context, "-n", self.namespace, "get", "pods",
                                          "-l", f"app={self.name},role=master", "-o", "json"))["items"]
        except (RuntimeError, ValueError):
            return None
        ready = [p for p in pods if k8s.pod_ready(p) and not p["metadata"].get("deletionTimestamp")]
        return (ready[0]["metadata"]["name"], ready[0]["metadata"]["uid"]) if ready else None

    def client(self, pod):
        if self.pod != pod or self.forward.broken():
            if self.forward:
                self.forward.stop()
            self.pod, self.forward = pod, k8s.Forward(self.context, self.namespace, pod, None, ADMIN_PORT, 0)
        deadline = time.time() + k8s.TIMEOUT
        while not self.forward.port and not self.forward.broken() and time.time() < deadline:
            time.sleep(0.1)
        if not self.forward.port:
            raise ConnectionError(f"port-forward to {pod}: {self.forward.error()}")
        return redis.Redis(port=self.forward.port, password=self.secret, socket_connect_timeout=0.5,
                           socket_timeout=0.5, retry=Retry(NoBackoff(), 0))

    def write(self, pod, key):
        try:
            return bool(self.client(pod).set(key, 1))
        except (redis.RedisError, OSError):
            return False

    def role(self, pod):
        try:
            info = self.client(pod).info("replication")
        except (redis.RedisError, OSError):
            return None
        return {"role": info.get("role"), "replicas": info.get("connected_slaves", 0)}

    def delete_pod(self, pod):
        k8s.kubectl("--context", self.context, "-n", self.namespace, "delete", "pod", pod, "--wait=false")

    def missing(self, pod, keys):
        c, gone = self.client(pod), []
        for i in range(0, len(keys), 500):
            batch = keys[i:i + 500]
            pipe = c.pipeline(transaction=False)
            for key in batch:
                pipe.exists(key)
            gone += [key for key, found in zip(batch, pipe.execute()) if not found]
        return gone

    def clean(self, pod, pattern):
        c, n = self.client(pod), 0
        batch = []
        for key in c.scan_iter(match=pattern, count=1000):
            batch.append(key)
            if len(batch) == 500:
                n += c.delete(*batch)
                batch = []
        return n + (c.delete(*batch) if batch else 0)

    def close(self):
        if self.forward:
            self.forward.stop()


drills = {}  # (context, namespace, name) -> k8s.Drill, the latest per instance


def run_drill(drill):
    try:
        while not drill.done:
            drill.step()
            time.sleep(k8s.PAUSE.get(drill.state, 0))
    except Exception as e:  # any surprise must still end the drill
        drill.fail(str(e))
        drill.cleanup_pending = False
    finally:
        drill.io.close()


def find_instance(context, namespace, name):
    return next((i for s in k8s_view if s["context"] == context for i in s["instances"]
                 if i["namespace"] == namespace and i["name"] == name), None)


@app.route("/api/k8s/drill", method="POST")
def api_k8s_drill_start():
    response.content_type = "application/json"
    data = request.json or {}
    try:
        where = read_instance(data)
    except ValueError as e:
        return json.dumps({"ok": False, "error": str(e)})
    if data.get("confirm") != where["name"]:
        return json.dumps({"ok": False, "error": f"type {where['name']} to confirm"})
    key = (where["context"], where["namespace"], where["name"])
    if key in drills and not drills[key].done:
        return json.dumps({"ok": False, "error": "a drill is already running on this instance"})
    i = find_instance(*key)
    if not i or i["ready"] < 2:
        return json.dumps({"ok": False, "error": "the drill needs at least 2 ready pods"})
    secret, secret_error = password(where["context"], where["namespace"], i["auth"])
    if secret_error:
        return json.dumps({"ok": False, "error": secret_error})
    drill = drills[key] = k8s.Drill(DrillIO(*key, secret), time.time, f"{int(time.time())}")
    threading.Thread(target=run_drill, args=(drill,), daemon=True).start()
    return json.dumps({"ok": True})


@app.route("/api/k8s/drill", method="GET")
def api_k8s_drill():
    response.content_type = "application/json"
    q = request.query
    drill = drills.get((q.get("context"), q.get("namespace"), q.get("name")))
    if not drill:
        return json.dumps({"ok": False, "error": "no drill has run on this instance"})
    since = int(q.get("since") or 0)
    return json.dumps({"ok": True, "log": drill.log[since:], "state": drill.state, "done": drill.done})


@app.route("/api/k8s/delete", method="POST")
def api_k8s_delete():
    response.content_type = "application/json"
    data = request.json or {}
    try:
        where = read_instance(data)
        if data.get("confirm") != where["name"]:
            raise ValueError(f"type {where['name']} to confirm")
        output = k8s.delete(**where, secret=bool(data.get("secret")), volumes=bool(data.get("volumes")))
    except (ValueError, RuntimeError) as e:
        return json.dumps({"ok": False, "error": str(e)})
    k8s_wake.set()
    return json.dumps({"ok": True, "output": output})


@app.route("/api/k8s/scopes/remove", method="POST")
def api_k8s_remove_scope():
    response.content_type = "application/json"
    scope = read_scope()
    k8s_scopes[:] = [s for s in k8s_scopes if s != scope]
    save_scopes()
    k8s_wake.set()
    return json.dumps({"ok": True})


# ── Dashboard HTML ──────────────────────────────────────────────────────────────

PAGE_CSS = """  *, *::before, *::after { box-sizing: border-box; margin: 0; padding: 0; }
  body { font-family: system-ui, sans-serif; font-size: 14px; background: #0d1117; color: #e6edf3; }
  h1 { padding: 16px 24px; background: #161b22; border-bottom: 1px solid #30363d; font-size: 18px; }
  h1 > span { color: #58a6ff; }
  h1 a.nav { font-size: 12px; font-weight: normal; color: #58a6ff; margin-left: 12px; text-decoration: none; }
  h1 .fleet-stat { float: right; position: relative; margin: 0; font-size: 12px; font-weight: normal; color: #8b949e; }
  h1 .fleet-stat > summary { padding: 0; background: none; border: none; gap: 8px; font-size: 12px; line-height: 22px; }
  .fleet-stat b { color: #e6edf3; font-size: 16px; margin: 0 4px 0 6px; font-variant-numeric: tabular-nums; }
  .fleet-stat .muted { color: #8b949e; }
  .fleet-panel { position: absolute; top: calc(100% + 12px); right: 0; z-index: 20; width: 520px; padding: 12px;
                 background: #161b22; border: 1px solid #30363d; border-radius: 6px; color: #e6edf3;
                 box-shadow: 0 8px 24px rgba(1, 4, 9, .6); }
  .fleet-panel .inner { padding: 8px 12px; }
  .cpu-line { display: flex; justify-content: space-between; gap: 12px; padding: 4px 0; font-size: 12px; }
  .cpu-line > span:last-child { white-space: nowrap; }
  .fleet-panel .note { color: #8b949e; font-size: 11px; line-height: 16px; }
  h2 { font-size: 13px; text-transform: uppercase; letter-spacing: .08em; color: #8b949e; margin-bottom: 12px; }
  h3 { font-size: 13px; color: #8b949e; margin: 16px 0 8px; }
  .layout { display: grid; grid-template-columns: 320px 1fr; gap: 0; height: calc(100vh - 51px); }
  .panel { padding: 20px; overflow-y: auto; border-right: 1px solid #30363d; }
  .main { display: flex; flex-direction: column; gap: 0; overflow-y: auto; }
  .section { padding: 20px; border-bottom: 1px solid #30363d; }
  .node-row { display: flex; flex-wrap: wrap; align-items: center; gap: 4px 8px; padding: 6px 24px 6px 8px; cursor: pointer;
               position: relative; border-radius: 6px; margin-bottom: 4px; background: #161b22; border: 1px solid transparent; }
  .node-row:hover { border-color: #30363d; }
  .node-row::after { content: "\\25B8"; color: #484f58; position: absolute; right: 8px; top: 6px; }
  .node-row.open { border-color: #30363d; border-radius: 6px 6px 0 0; margin-bottom: 0; }
  .node-row.open::after { content: "\\25BE"; color: #58a6ff; }
  .node-row .node-label { flex: 1 0 auto; }
  .node-row .badge { white-space: nowrap; }
  .node-row .pod-error { flex-basis: 100%; margin: 0; }
  .node-drawer { padding: 12px; margin-bottom: 4px; border: 1px solid #30363d; border-top: none;
                  border-radius: 0 0 6px 6px; background: #0d1117; display: flex; flex-direction: column; gap: 10px; }
  #drawer-info { font-size: 11px; color: #8b949e; font-family: monospace; overflow-wrap: anywhere; }
  #drawer-info a { color: #58a6ff; font-family: system-ui, sans-serif; }
  #drawer-actions { display: flex; flex-wrap: wrap; gap: 6px; }
  .dot { width: 8px; height: 8px; border-radius: 50%; flex-shrink: 0; }
  .dot.up { background: #3fb950; }
  .dot.down { background: #f85149; }
  .node-label { flex: 1; font-family: monospace; font-size: 13px; }
  .badge { font-size: 11px; padding: 2px 6px; border-radius: 10px; background: #21262d; color: #8b949e; }
  .badge.primary { background: #1f3d5c; color: #58a6ff; }
  .badge.container { background: #2d1f5c; color: #b48cff; }
  .badge.ssh { background: #1f3d2a; color: #3fb950; }
  .badge.repl { background: #3d2f1f; color: #d29922; }
  .badge.warn { background: #3d2f1f; color: #d29922; }
  .btn { padding: 5px 12px; border: 1px solid #30363d; border-radius: 6px; cursor: pointer;
          background: #21262d; color: #e6edf3; font-size: 12px; }
  .btn:hover { background: #30363d; }
  .btn.danger { border-color: #f85149; color: #f85149; }
  .btn.danger:hover { background: #3d1a1a; }
  .btn.primary { border-color: #1f6feb; background: #1f6feb; color: #fff; }
  .btn.primary:hover { background: #388bfd; }
  .form-row { display: flex; gap: 8px; align-items: flex-end; flex-wrap: wrap; }
  .field { display: flex; flex-direction: column; gap: 4px; }
  .field label { font-size: 11px; color: #8b949e; }
  input { padding: 5px 8px; border: 1px solid #30363d; border-radius: 6px; background: #161b22;
          color: #e6edf3; font-size: 13px; width: 100%; }
  input:focus { outline: none; border-color: #58a6ff; }
  select { padding: 5px 8px; border: 1px solid #30363d; border-radius: 6px; background: #161b22;
           color: #e6edf3; font-size: 13px; }
  .fw { width: 100%; }
  [hidden] { display: none !important; }
  .check { display: flex; align-items: center; gap: 6px; font-size: 12px; color: #8b949e; padding-bottom: 6px; cursor: pointer; }
  .check input { width: auto; }
  details { margin-bottom: 8px; }
  details summary { cursor: pointer; padding: 8px 12px; background: #161b22; border-radius: 6px;
                     list-style: none; display: flex; justify-content: space-between;
                     border: 1px solid #30363d; font-size: 13px; }
  details summary:hover { background: #21262d; }
  details summary::after { content: "+"; color: #58a6ff; }
  details[open] > summary::after { content: "−"; }
  details .inner { padding: 16px; border: 1px solid #30363d; border-top: none;
                    border-radius: 0 0 6px 6px; background: #0d1117; }
  table { width: 100%; border-collapse: collapse; }
  th { text-align: left; padding: 6px 10px; font-size: 11px; text-transform: uppercase;
        letter-spacing: .06em; color: #8b949e; border-bottom: 1px solid #30363d; }
  td { padding: 8px 10px; border-bottom: 1px solid #21262d; font-size: 13px; font-family: monospace; }
  tr:last-child td { border-bottom: none; }
  tr:hover td { background: #161b22; }
  #log { background: #010409; border: 1px solid #30363d; border-radius: 6px; padding: 12px;
          font-family: monospace; font-size: 12px; white-space: pre-wrap; max-height: 220px;
          overflow-y: auto; color: #8b949e; min-height: 60px; }
  #log-drawer { position: sticky; bottom: 0; margin: auto 0 0; padding: 8px 20px;
                background: #0d1117; border-top: 1px solid #30363d; }
  #log-drawer > summary { color: #8b949e; }
  #log-drawer #log { margin-top: 8px; }
  #log-last { flex: 1; min-width: 0; margin: 0 12px; overflow: hidden; text-overflow: ellipsis;
              white-space: nowrap; font-family: monospace; font-size: 12px; }
  .log-ok { color: #3fb950; }
  .log-err { color: #f85149; }
  .empty-state { color: #484f58; font-size: 13px; padding: 12px 0; }
  .warn-count { font-size: 11px; color: #d29922; text-transform: none; letter-spacing: 0; }
  .metric-cards { display: grid; grid-template-columns: repeat(auto-fill, minmax(300px, 1fr)); gap: 12px; margin-top: 12px; }
  .fleet-instance { font-family: monospace; font-size: 12px; color: #8b949e; margin-top: 12px; }
  .metric-card { background: #161b22; border: 1px solid #30363d; border-radius: 6px; padding: 10px 12px; }
  .metric-card.warn { border-color: #d29922; }
  .metric-card.clickable { cursor: pointer; }
  .metric-card.clickable:hover { border-color: #58a6ff; }
  .metric-card.down { opacity: .55; }
  .pod-error { margin: -4px 0 8px; color: #f85149; font-size: 12px; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
  .metric-card-head { display: flex; align-items: center; gap: 8px; font-family: monospace; font-size: 13px; margin-bottom: 8px; }
  .tiles { display: grid; grid-template-columns: repeat(2, 1fr); gap: 6px; }
  .tile { padding: 6px 8px; border-radius: 4px; background: #0d1117; border: 1px solid transparent; }
  .tile.warn { border-color: #d29922; }
  .tile-label { display: flex; justify-content: space-between; gap: 6px; font-size: 11px; color: #8b949e; }
  .tile-value { font-size: 16px; font-variant-numeric: tabular-nums; }
  .tile.warn .tile-value { color: #d29922; }
  .spark { display: block; width: 100%; height: 24px; margin-top: 2px; }
  .spark path { fill: none; stroke: #58a6ff; stroke-width: 1.5; }
  .tile.warn .spark path { stroke: #d29922; }
  .spark line { stroke: #d29922; stroke-width: 1; stroke-dasharray: 3 3; }
  .threshold-grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(170px, 1fr)); gap: 8px; }
"""

PAGE_JS = """const $ = id => document.getElementById(id);

function escHtml(s) {
  return String(s).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;');
}

async function api(method, path, body) {
  const opts = { method, headers: { 'Content-Type': 'application/json' } };
  if (body) opts.body = JSON.stringify(body);
  const res = await fetch(path, opts);
  return res.json();
}

const LINKS = {
  local: null,
  lan: { label: 'LAN', cls: '', tip: 'Reached over the local network' },
  wan: { label: 'WAN', cls: 'warn', tip: 'Reached over the internet: expect latency and dropped connections' },
  tunnel: { label: 'tunnel', cls: 'warn', tip: 'Through an ssh tunnel: metrics stop if the tunnel drops' },
};

function linkBadge(link) {
  const l = link && LINKS[link.kind];
  return l ? ` <span class="badge ${l.cls}" title="${escHtml(l.tip + ' (' + link.detail + ')')}">${l.label}</span>` : '';
}

function bytes(v) {
  const units = ['B', 'KiB', 'MiB', 'GiB', 'TiB'];
  let i = 0;
  while (Math.abs(v) >= 1024 && i < units.length - 1) { v /= 1024; i++; }
  return `${+v.toFixed(1)} ${units[i]}`;
}

function duration(s) {
  const d = Math.floor(s / 86400), h = Math.floor(s % 86400 / 3600), m = Math.floor(s % 3600 / 60);
  return d ? `${d}d ${h}h` : h ? `${h}h ${m}m` : m ? `${m}m ${Math.floor(s % 60)}s` : `${s}s`;
}

function fmt(v, unit) {
  if (v === null || v === undefined) return '–';
  if (unit === 'B') return bytes(v);
  if (unit === 'B/s') return `${bytes(v)}/s`;
  if (unit === 's') return duration(v);
  if (unit === 'bool') return v ? 'yes' : 'no';
  return `${v}${unit}`;
}

function sparkline(values, threshold) {
  const pts = values.map((v, i) => [i, v]).filter(([, v]) => v !== null);
  if (pts.length < 2) return '<svg class="spark"></svg>';
  const ys = pts.map(([, v]) => v);
  let lo = Math.min(...ys), hi = Math.max(...ys);
  if (hi === lo) { hi += 1; lo -= 1; }
  const x = i => (i / (values.length - 1) * 100).toFixed(1);
  const y = v => (22 - (v - lo) / (hi - lo) * 20).toFixed(1);
  const d = pts.map(([i, v], k) => `${k ? 'L' : 'M'}${x(i)},${y(v)}`).join(' ');
  const line = threshold !== null && threshold >= lo && threshold <= hi
    ? `<line x1="0" x2="100" y1="${y(threshold)}" y2="${y(threshold)}" vector-effect="non-scaling-stroke"/>` : '';
  return `<svg class="spark" viewBox="0 0 100 24" preserveAspectRatio="none">${line}<path d="${d}" vector-effect="non-scaling-stroke"/></svg>`;
}

function tiles(metrics, n) {
  return metrics.map(m => {
    const values = n.series[m.name];
    const latest = n.alive && values.length ? values[values.length - 1] : null;
    const warn = n.warnings.includes(m.name);
    const limit = m.threshold === null ? '' : `${m.warn_when === 'above' ? '>' : '<'} ${m.threshold}${m.unit}`;
    return `<div class="tile ${warn ? 'warn' : ''}">
      <div class="tile-label"><span>${escHtml(m.label)}</span><span>${escHtml(limit)}</span></div>
      <div class="tile-value">${fmt(latest, m.unit)}</div>
      ${sparkline(values, m.threshold)}
    </div>`;
  }).join('');
}

function metricCard(metrics, n, head, tip, sub = '') {
  const detail = `/node/${encodeURIComponent(n.host)}/${n.port}`;
  return `<div class="metric-card clickable ${n.alive ? '' : 'down'} ${n.warnings.length ? 'warn' : ''}"
      title="${tip}" onclick="window.open('${detail}', '_blank')">
    <div class="metric-card-head"><div class="dot ${n.alive ? 'up' : 'down'}"></div>${head}</div>${sub}
    <div class="tiles">${tiles(metrics, n)}</div>
  </div>`;
}

const VIA = 'Forwards travel through the kube API server to admin port 9999.';

function forwardBadge(p) {
  if (p.state === 'up') return '';
  if (p.state === 'reconnecting')
    return `<span class="badge warn" title="${escHtml(`port-forward dropped ${p.restarts} time${p.restarts === 1 ? '' : 's'}; restarting. ${VIA}`)}">reconnecting</span>`;
  return `<span class="badge" title="${escHtml(`Starting kubectl port-forward. ${VIA}`)}">connecting</span>`;
}

function podError(p, alive) {
  if (!p.error || (alive && p.state === 'up')) return '';
  const short = p.error.length > 140 ? p.error.slice(0, 139) + '…' : p.error;
  return `<div class="pod-error" title="${escHtml(p.error)}">${escHtml(short)}</div>`;
}

function downLine(r) {
  return r ? `<div class="pod-error" title="${escHtml(r.detail || r.summary)}">${escHtml(`${r.source}: ${r.summary}`)}</div>` : '';
}

function podHead(name, role, forward) {
  return `${escHtml(name)}
    <span class="badge ${role === 'master' ? 'primary' : ''}">${escHtml(role || 'awaiting role')}</span>${forwardBadge(forward)}`;
}
"""

NODE_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<title>Dragonfly Node Metrics</title>
<style>
""" + PAGE_CSS + """  .section { max-width: 1200px; }
  .tiles { grid-template-columns: repeat(auto-fill, minmax(220px, 1fr)); gap: 10px; }
  .tile { padding: 10px 12px; background: #161b22; border-color: #30363d; }
  .tile-value { font-size: 20px; }
  .spark { height: 60px; }
  table { max-width: 720px; }
  .rmap { overflow-x: auto; padding-bottom: 4px; }
  .rmap ul { display: flex; justify-content: center; margin: 0; padding: 20px 0 0; position: relative; }
  .rmap > ul { padding-top: 0; justify-content: flex-start; }
  .rmap li { list-style: none; position: relative; padding: 20px 8px 0; text-align: center; }
  .rmap li::before, .rmap li::after { content: ''; position: absolute; top: 0; right: 50%; width: 50%; height: 20px; border-top: 1px solid #484f58; }
  .rmap li::after { right: auto; left: 50%; border-left: 1px solid #484f58; }
  .rmap li:only-child::before, .rmap li:only-child::after { display: none; }
  .rmap li:only-child { padding-top: 0; }
  .rmap li:first-child::before, .rmap li:last-child::after { border: 0 none; }
  .rmap li:last-child::before { border-right: 1px solid #484f58; }
  .rmap ul ul::before { content: ''; position: absolute; top: 0; left: 50%; height: 20px; border-left: 1px solid #484f58; }
  .rnode { display: inline-block; padding: 6px 10px; border: 1px solid #30363d; border-radius: 6px; background: #161b22; color: #c9d1d9; text-decoration: none; font-size: 12px; white-space: nowrap; }
  .rnode b, .rnode span { display: block; }
  .rnode span { color: #8b949e; font-size: 11px; }
  a.rnode:hover { border-color: #8b949e; }
  .rnode.here { border-color: #58a6ff; box-shadow: 0 0 0 1px #58a6ff; }
  .rnode.warn { border-color: #d29922; }
  .rnode.off { border-style: dashed; }
  .repl-warn { max-width: 720px; margin-top: 8px; padding: 8px 10px; border: 1px solid #d29922; border-radius: 6px; color: #d29922; font-size: 13px; }
</style>
</head>
<body>
<h1>Dragonfly Node &nbsp;<span id="node-name"></span></h1>
<div class="section">
  <h2>All Metrics &nbsp;<span id="node-status" style="font-size:11px;color:#484f58;text-transform:none;letter-spacing:0"></span></h2>
  <div id="tiles" class="tiles"><div class="empty-state">Loading…</div></div>
</div>
<div class="section">
  <h2>Replication map</h2>
  <div id="rmap"><div class="empty-state">Loading…</div></div>
</div>
<div class="section">
  <h2>Replication</h2>
  <div id="replication"><div class="empty-state">Loading…</div></div>
</div>
<div class="section">
  <h2>Persistence</h2>
  <div id="persistence"><div class="empty-state">Loading…</div></div>
</div>
<script>
""" + PAGE_JS + """
const [, , host, port] = location.pathname.split('/').map(decodeURIComponent);
$('node-name').textContent = `${host}:${port}`;
document.title = `${host}:${port} · Dragonfly`;

async function refresh() {
  const d = await api('GET', `/api/nodes/${encodeURIComponent(host)}/${port}/metrics`);
  if (d.error) { $('tiles').innerHTML = `<div class="empty-state">${escHtml(d.error)}</div>`; return; }
  const r = d.node.down_reason;
  $('node-status').textContent = d.node.alive ? 'last 5 minutes, refreshed every 5s'
    : r ? `${r.source}: ${r.summary}` : 'node is down or unreachable';
  $('node-status').title = r ? r.detail : '';
  $('tiles').innerHTML = tiles(d.metrics, d.node);
  series = d.node.series;
  $('rmap').innerHTML = mapHtml(d.replication_map);
  $('replication').innerHTML = replicationHtml(d.replication);
  $('persistence').innerHTML = persistenceHtml(d.persistence);
}

function mapHtml(t) {
  if (!t.children.length && !t.unlisted && t.here)
    return `<div class="empty-state">${t.polled ? 'No upstream and no replicas.' : 'No replication data: the node is down or has not been polled yet.'}</div>`;
  const box = t => {
    const cls = ['rnode', t.here && 'here', t.link && t.link !== 'up' && 'warn', !t.polled && 'off'].filter(Boolean).join(' ');
    const role = t.instance ? `Kubernetes ${t.instance}` : !t.polled ? 'not polled'
      : t.role === 'master' ? 'master' : `replica · link ${t.link}`;
    const label = `<b>${escHtml(t.id)}</b><span>${escHtml(role)}</span>`;
    const at = t.id.lastIndexOf(':');
    if (t.instance) return `<a class="${cls}" href="/k8s">${label}</a>`;
    return t.polled && !t.here
      ? `<a class="${cls}" href="/node/${encodeURIComponent(t.id.slice(0, at))}/${t.id.slice(at + 1)}">${label}</a>`
      : `<div class="${cls}">${label}</div>`;
  };
  const li = t => {
    const kids = t.children.map(li);
    if (t.unlisted) kids.push(`<li><div class="rnode off"><span>+${t.unlisted} not in the node list</span></div></li>`);
    return `<li>${box(t)}${kids.length ? `<ul>${kids.join('')}</ul>` : ''}</li>`;
  };
  return `<div class="rmap"><ul>${li(t)}</ul></div>`;
}

function persistenceHtml(p) {
  if (!p) return '<div class="empty-state">No persistence data: the node is down or has not been polled yet.</div>';
  // without a saved file, last_save is the start time
  const ago = Math.max(0, Date.now() / 1000 - p.last_save);
  const rows = [
    ['Last backup', p.saved_file ? `${fmt(ago, 's')} ago (${new Date(p.last_save * 1000).toLocaleString()})` : 'none since this start'],
    ['Last backup file', p.saved_file || '–'],
    ['Last backup took', p.saved_file ? fmt(p.duration, 's') : '–'],
    ['Changes since last backup', p.changes],
    ['Backup in progress', p.saving ? `yes, ${p.percent}%` : 'no'],
    ['Last BGSAVE status', p.status],
    ['Schedule (snapshot_cron)', p.cron || 'none'],
    ['Directory', p.dir || '(working directory)'],
    ...(p.runtime === 'k8s' ? [] : [
      ['Pruning', p.cron ? `after each save, keeping ${p.keep}` : 'manual only (no schedule)'],
      ['Last prune', p.prune && p.prune.time
        ? `${new Date(p.prune.time * 1000).toLocaleString()}: ${p.prune.error || p.prune.output}` : '–'],
    ]),
  ];
  return `<table><tbody>${rows.map(([k, v]) =>
    `<tr><td style="color:#8b949e;width:220px">${k}</td><td>${escHtml(v)}</td></tr>`).join('')}</tbody></table>`
    + (p.error ? `<div class="repl-warn">Last error: ${escHtml(p.error)}</div>` : '');
}

const STALL_SECONDS = 60;
let series = {};
const latest = name => (series[name] || []).at(-1) ?? null;

function replicationHtml(r) {
  if (!r) return '<div class="empty-state">No replication data: the node is down or has not been polled yet.</div>';
  const rows = pairs => `<table><tbody>${pairs.map(([k, v]) =>
    `<tr><td style="color:#8b949e;width:220px">${k}</td><td>${escHtml(v)}</td></tr>`).join('')}</tbody></table>`;
  let html = '';
  if (r.role === 'replica') {
    html += rows([
      ['Role', 'replica'],
      ['Replicating from', r.upstream],
      ['Link', r.link],
      ['Last contact with upstream', fmt(r.last_io_seconds, 's') + ' ago'],
      ['Full sync in progress', r.syncing ? 'yes' : 'no'],
      ['Replication offset', r.offset],
      ['Replicated writes/sec', fmt(latest('replicated_per_sec'), '')],
      ['Offset last moved', r.still_seconds >= r.window_seconds && r.window_seconds
        ? `not in the last ${fmt(r.window_seconds, 's')}` : r.still_seconds ? `${fmt(r.still_seconds, 's')} ago` : 'in the last poll'],
      ['Reconnects (partial / attempted)', `${r.psync_successes} / ${r.psync_attempts}`],
    ]);
    const warnings = [];
    if (r.link === 'up' && r.still_seconds >= STALL_SECONDS && r.upstream_writing !== false)
      warnings.push(r.upstream_writing
        ? `Offset has not moved for ${fmt(r.still_seconds, 's')} while ${r.upstream} took writes: replication has stalled.`
        : `Offset has not moved for ${fmt(r.still_seconds, 's')}. If ${r.upstream} is taking writes, replication has stalled.`);
    if (r.link !== 'up')
      warnings.push(`Link to ${r.upstream} is ${r.link}.`);
    if (r.resync_seconds_ago !== null)
      warnings.push(`Offset went backwards ${fmt(r.resync_seconds_ago, 's')} ago: the replica reconnected and probably did a full resync.`);
    if (r.psync_attempts > r.psync_successes)
      warnings.push(`${r.psync_attempts - r.psync_successes} of ${r.psync_attempts} reconnects fell back to a full sync.`);
    html += warnings.map(w => `<div class="repl-warn">${escHtml(w)}</div>`).join('');
  }
  if (r.role === 'master') {
    html += r.replicas.length
      ? `<table><thead><tr><th>Replica</th><th>State</th><th>Lag</th></tr></thead><tbody>${r.replicas.map(x =>
          `<tr><td>${escHtml(x.ip)}:${x.port}</td><td>${escHtml(x.state)}</td><td>${fmt(x.lag, 's')}</td></tr>`).join('')}</tbody></table>`
      : '<div class="empty-state">Master with no replicas.</div>';
  }
  return html;
}

refresh();
setInterval(refresh, 5000);
</script>
</body>
</html>"""

CRON_PRESETS = """    <datalist id="cron-presets">
      <option value="*/15 * * * *">every 15 minutes</option>
      <option value="0 * * * *">hourly</option>
      <option value="0 */6 * * *">every 6 hours</option>
      <option value="0 2 * * *">daily at 02:00</option>
    </datalist>
"""

OTHER_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<title>Other Dragonfly instances</title>
<style>
""" + PAGE_CSS + """</style>
</head>
<body>

<h1>Other Dragonfly instances &nbsp;<span>&#x25C6;</span><a class="nav" href="/">← Fleet</a></h1>

<div class="layout">
  <!-- Left panel: node management -->
  <div class="panel">
    <h2>Nodes</h2>
    <div id="node-list"><div class="empty-state">No nodes yet.</div></div>
    <div id="node-drawer" class="node-drawer" hidden>
      <div id="drawer-down"></div>
      <div id="drawer-info"></div>
      <div id="drawer-actions"></div>
      <div id="drawer-repl">
        <div class="form-row">
          <div class="field fw"><label>Replicate from</label><select id="rp-upstream" class="node-select" onchange="upstreamChanged()"></select></div>
          <div class="field fw"><label>Upstream address as the replica sees it</label><input id="rp-addr" placeholder="default: its address in the node list"></div>
          <button class="btn primary" onclick="replicate()">Replicate</button>
        </div>
        <div style="margin-top:8px;font-size:11px;color:#8b949e">The replica discards its data and copies the upstream's. To replicate from a replica, that replica must have been started with cascading replication.</div>
      </div>
    </div>

    <details id="add-node">
      <summary>＋ Add node</summary>
      <div class="inner" id="add-form">
        <div class="form-row">
          <div class="field" style="flex:1"><label>Where</label><select id="n-where">
            <option value="local">Local process</option>
            <option value="container">Container (podman or docker)</option>
            <option value="ssh">Remote VM (ssh)</option>
            <option value="existing">Existing node</option>
            <option value="discover">Discover on VM</option>
          </select></div>
        </div>
        <div class="form-row" style="margin-top:8px">
          <div class="field fw" data-only="ssh"><label>SSH target (user@host or alias)</label><input id="n-target" placeholder="e.g. ubuntu@10.0.0.5"></div>
          <div class="field fw" data-only="ssh"><label>Cluster address</label><input id="n-addr" placeholder="default: ssh host"></div>
          <div class="field fw" data-only="ssh"><label>SSH private key (path on this machine)</label><input id="n-key" placeholder="default: ssh config/agent, e.g. ~/.ssh/aws_key.pem"></div>
          <div class="field" data-only="container"><label>Engine</label><select id="n-engine"><option value="podman">podman</option><option value="docker">docker</option></select></div>
          <div class="field fw" data-only="container"><label>Connection</label><input id="n-conn" placeholder="default connection or context" title="podman connection or docker context; blank uses the engine's default"></div>
          <div class="field fw" data-only="container"><label>Container name</label><input id="n-name" placeholder="e.g. df-6379"></div>
          <div class="field fw" data-only="container existing"><label>Host</label><input id="n-host" value="localhost" title="Host (for redis): the address clients connect to"></div>
          <div class="field fw" data-only="discover"><label>Discover on VM</label><input id="n-discover-host" placeholder="host of an ssh node"></div>
          <div class="field" data-only="local container ssh existing"><label>Port</label><input id="n-port" value="6379" style="width:70px"></div>
          <div class="field" data-only="ssh"><label>Version</label><input id="n-ver" placeholder="latest" style="width:80px"></div>
          <div class="field" data-only="local ssh"><label>MaxMemory</label><input id="n-mem" placeholder="e.g. 1G" style="width:80px"></div>
          <div class="field" data-only="container"><label>MaxMem (GB)</label><input id="n-mem-gb" value="1" style="width:70px"></div>
          <div class="field" data-only="container"><label>Threads</label><input id="n-threads" value="2" title="--proactor_threads; each thread needs 256MB of MaxMem" style="width:60px"></div>
          <div class="field" data-only="container ssh"><label>SSD (GB)</label><input id="n-ssd" placeholder="none" title="Tiered storage, at most 8x MaxMemory" style="width:70px"></div>
          <div class="field" data-only="ssh" data-needs="n-ssd"><label>SSD path</label><input id="n-ssd-path" placeholder="/var/lib" title="Mount point of a dedicated SSD/NVMe; install refuses if not mounted" style="width:120px"></div>
          <div class="field" data-only="local container ssh existing"><label>Password</label><input id="n-pw" type="password" placeholder="none" style="width:110px"></div>
          <label class="check" data-only="local container ssh" title="Start with --cluster_mode=yes; the node rejects key commands until a cluster config is pushed (Init Cluster / Attach Node)"><input type="checkbox" id="n-cluster"> Cluster mode</label>
        </div>
        <details data-only="local container ssh" style="margin-top:8px">
          <summary>Persistence</summary>
          <div class="inner"><div class="form-row">
            <div class="field"><label>BGSAVE path</label><input id="n-bgpath" placeholder="default" title="Snapshot directory on the instance's host" style="width:120px"></div>
            <div class="field"><label>Keep backups</label><input id="n-bgkeep" placeholder="24" title="Newest saves kept when pruning" style="width:60px"></div>
            <div class="field"><label>BGSAVE cron</label><input id="n-bgcron" list="cron-presets" placeholder="none" title="--snapshot_cron schedule, e.g. 0 * * * * for hourly" style="width:110px"></div>
          </div></div>
        </details>
        <details data-only="local container ssh">
          <summary>Advanced</summary>
          <div class="inner"><div class="form-row">
            <label class="check" title="Adds --experimental_cascaded_partial_sync=true (experimental), so other nodes can replicate from this node while it is itself a replica"><input type="checkbox" id="n-cascade"> Cascading replication</label>
            <div class="field fw" data-only="local ssh"><label>Extra flags</label><input id="n-flags" placeholder="e.g. --proactor_threads=2"></div>
          </div></div>
        </details>
        <button id="n-go" class="btn primary" style="margin-top:8px" onclick="WHERE[$('n-where').value].run()">Start</button>
      </div>
    </details>

""" + CRON_PRESETS + """
    <details>
      <summary>Change host address</summary>
      <div class="inner"><div class="form-row">
        <div class="field" style="flex:1"><label>Old address</label><input id="ra-old" placeholder="e.g. 23.23.34.9"></div>
        <div class="field" style="flex:1"><label>New address</label><input id="ra-new" placeholder="e.g. 54.12.0.7"></div>
        <button class="btn" title="Moves every node on that host, including its ssh target" onclick="readdressHost()">Change</button>
      </div></div>
    </details>
  </div>

  <!-- Right: cluster + metrics + log -->
  <div class="main">
    <div class="section" id="cluster-section" hidden>
      <h2>Cluster &nbsp;<span id="topo-status" style="font-size:11px;color:#484f58;text-transform:none;letter-spacing:0"></span></h2>
      <table style="margin-bottom:12px">
        <thead><tr><th>Host</th><th>Port</th><th>Role</th><th>Slot Ranges</th></tr></thead>
        <tbody id="topo-body"><tr><td colspan="4" style="color:#484f58">No topology data.</td></tr></tbody>
      </table>

      <details>
        <summary>Init Cluster — configure first node as single-node cluster</summary>
        <div class="inner">
          <div class="form-row">
            <div class="field" style="flex:1"><label>Node</label><select id="ci-node" class="cluster-select"></select></div>
            <button class="btn primary" onclick="clusterAction('init')">Init</button>
          </div>
        </div>
      </details>

      <details>
        <summary>Attach Node — add a new node to the cluster</summary>
        <div class="inner">
          <div class="form-row">
            <div class="field" style="flex:1"><label>Existing cluster node</label><select id="at-target" class="cluster-select"></select></div>
            <div class="field" style="flex:1"><label>New node</label><select id="at-new" class="cluster-select"></select></div>
            <button class="btn primary" onclick="clusterAction('attach')">Attach</button>
          </div>
        </div>
      </details>

      <details>
        <summary>Move Slots — reassign a slot range to a different node</summary>
        <div class="inner">
          <div class="form-row">
            <div class="field" style="flex:1"><label>Destination</label><select id="mv-target" class="cluster-select"></select></div>
            <div class="field"><label>Slot start</label><input id="mv-ss" value="0" style="width:70px"></div>
            <div class="field"><label>Slot end</label><input id="mv-se" value="2730" style="width:70px"></div>
            <button class="btn primary" onclick="clusterAction('move')">Move</button>
          </div>
        </div>
      </details>
    </div>

    <div class="section">
      <h2>Instance Metrics &nbsp;<span id="warn-count" class="warn-count"></span></h2>
      <details>
        <summary>Warning thresholds</summary>
        <div class="inner">
          <div id="threshold-form" class="threshold-grid"></div>
          <div style="margin-top:12px"><button class="btn primary" onclick="saveThresholds()">Save thresholds</button>
            <span style="font-size:11px;color:#8b949e;margin-left:8px">Leave a field blank to turn that warning off.</span></div>
        </div>
      </details>
      <div id="metric-cards"><div class="empty-state">No metrics yet.</div></div>
    </div>

    <details id="log-drawer">
      <summary>Output log <span id="log-last">Ready.</span></summary>
      <div id="log">Ready.\n</div>
    </details>
  </div>
</div>

<script>
""" + PAGE_JS + """
function log(msg, ok) {
  const el = $('log');
  const cls = ok === true ? 'log-ok' : ok === false ? 'log-err' : '';
  const ts = new Date().toLocaleTimeString();
  el.innerHTML += `<span class="${cls}">[${ts}] ${escHtml(msg)}</span>\n`;
  el.scrollTop = el.scrollHeight;
  const last = $('log-last');
  last.textContent = msg;
  last.className = cls;
  if (ok === false) $('log-drawer').open = true;
}

const ACTIONS = [
  { label: 'BGSAVE', when: n => n.alive, run: n => bgsaveNode(n.host, n.port), title: 'Save a snapshot now (BGSAVE)' },
  { label: 'Prune', when: n => n.alive && n.runtime !== 'external', run: n => pruneNode(n.host, n.port, n.bgsave_keep), title: 'Delete all but the newest backups' },
  { label: 'Promote', when: n => n.alive && n.replication?.role === 'replica', run: n => promote(n.host, n.port), title: 'Stop replicating and become a master' },
  { label: 'Start', when: n => n.runtime === 'ssh' && !n.alive, run: n => startSsh(n.host, n.port) },
  { label: 'Stop', danger: true, when: n => n.runtime === 'container' || (n.runtime === 'ssh' && n.alive) || (n.managed && n.runtime !== 'ssh'), run: n => stopNode(n.host, n.port) },
  { label: 'Uninstall', danger: true, when: n => n.runtime === 'ssh', run: n => uninstallSsh(n.host, n.port), title: 'Stop the service and delete it and its data from the VM' },
  { label: 'Forget', when: n => (n.runtime === 'ssh' && !n.alive) || (n.runtime !== 'ssh' && n.runtime !== 'container' && !n.managed), run: n => forgetNode(n.host, n.port), title: 'Remove from this list; the node itself is not touched' },
];

let openKey = null;
let nodesByKey = {};

function nodeRow(n) {
  const key = `${n.host}:${n.port}`;
  let badge = '';
  if (n.runtime === 'container') {
    badge = ` <span class="badge container" title="${escHtml(n.engine)}: ${escHtml(n.connection || 'default connection')}">${escHtml(n.container_name)}</span>`;
  } else if (n.runtime === 'ssh') {
    badge = ` <span class="badge ssh" title="ssh: ${escHtml(n.ssh_target)}">${escHtml(n.version)}</span>`;
  } else if (n.managed) {
    badge = ` <span class="badge">pid ${n.pid}</span>`;
  } else if (n.unit) {
    badge = ` <span class="badge" title="Found on the VM; not installed by this app">${escHtml(n.unit)}</span>`;
  }
  badge += linkBadge(n.link);
  const r = n.replication;
  if (r && r.role === 'replica') {
    badge += ` <span class="badge repl" title="link ${escHtml(r.link)}">replica of ${escHtml(r.upstream)}</span>`;
  } else if (r && r.replicas.length) {
    badge += ` <span class="badge repl">master · ${r.replicas.length} replica${r.replicas.length > 1 ? 's' : ''}</span>`;
  }
  return `<div class="node-row" data-key="${escHtml(key)}" onclick="toggleDrawer(this.dataset.key)">
      <div class="dot ${n.alive ? 'up' : 'down'}"></div>
      <span class="node-label">${escHtml(key)}</span>${badge}${downLine(n.down_reason)}
    </div>`;
}

async function refreshNodes() {
  const [data] = await Promise.all([api('GET', '/api/nodes'), loadK8sUpstreams()]);
  nodesByKey = Object.fromEntries(data.map(n => [`${n.host}:${n.port}`, n]));
  if (!data.length && !addNodeOpened) addNodeOpened = $('add-node').open = true;
  const html = data.length ? data.map(nodeRow).join('') : '<div class="empty-state">No nodes yet.</div>';
  const el = $('node-list');
  if (el.dataset.html !== html) {
    el.after($('node-drawer'));
    el.innerHTML = el.dataset.html = html;
  }
  renderDrawer();
  fillNodeSelects(data);
  const section = $('cluster-section'), wasHidden = section.hidden;
  section.hidden = !data.some(n => n.cluster);
  if (wasHidden && !section.hidden) refreshTopology();
}

function renderDrawer() {
  const drawer = $('node-drawer'), n = nodesByKey[openKey];
  if (!n) openKey = null;
  let row = null;
  document.querySelectorAll('.node-row').forEach(r => {
    r.classList.toggle('open', r.dataset.key === openKey);
    if (r.dataset.key === openKey) row = r;
  });
  drawer.hidden = !row;
  if (!row) return;
  const actions = ACTIONS.map((a, i) => a.when(n) ? `<button class="btn${a.danger ? ' danger' : ''}"
    ${a.title ? `title="${a.title}"` : ''} onclick="ACTIONS[${i}].run(nodesByKey[openKey])">${a.label}</button>` : '').join('');
  const el = $('drawer-actions');
  if (el.dataset.html !== actions) el.innerHTML = el.dataset.html = actions;
  $('drawer-repl').hidden = !n.alive;
  const down = downLine(n.down_reason), downEl = $('drawer-down');
  if (downEl.dataset.html !== down) downEl.innerHTML = downEl.dataset.html = down;
  // re-inserting would blur inputs and close selects
  if (row.nextElementSibling !== drawer) row.after(drawer);
}

function toggleDrawer(key) {
  openKey = openKey === key ? null : key;
  $('rp-addr').value = '';
  renderDrawer();
  if (!openKey) return;
  fillNodeSelects(Object.values(nodesByKey));
  loadInfo(key);
}

async function loadInfo(key) {
  const [host, port] = splitAddr(key);
  const link = ` <a href="/node/${encodeURIComponent(host)}/${port}" target="_blank">Details ↗</a>`;
  const el = $('drawer-info');
  el.innerHTML = 'Loading…' + link;
  const d = await api('GET', `/api/nodes/${host}/${port}/info`);
  if (openKey !== key) return;
  const text = d.error ? `Error: ${d.error}` : Object.entries(d).map(([k,v]) => `${k}: ${v}`).join('  |  ');
  el.innerHTML = escHtml(text) + link;
}

function fillSelect(s, addrs) {
  const options = addrs.map(a => `<option>${escHtml(a)}</option>`).join('');
  if (s.dataset.options === options) return false;  // rebuilding would close an open dropdown
  const kept = s.value;
  s.innerHTML = s.dataset.options = options;
  s.value = kept;
  if (s.selectedIndex < 0) s.selectedIndex = 0;
  return true;
}

function fillNodeSelects(data) {
  const addr = n => `${n.host}:${n.port}`;
  fillSelect($('rp-upstream'), [...data.map(addr).filter(a => a !== openKey), ...Object.keys(k8sUpstreams).map(l => K8S + l)]);
  upstreamChanged();
  const cluster = data.filter(n => n.cluster).map(addr);
  document.querySelectorAll('.cluster-select').forEach(s => {
    if (fillSelect(s, cluster) && s.id === 'at-new' && s.value === $('at-target').value)
      s.value = cluster.find(a => a !== s.value) ?? s.value;
  });
}

function splitAddr(a) {
  const i = a.lastIndexOf(':');
  return [a.slice(0, i), parseInt(a.slice(i + 1))];
}

const K8S = 'Kubernetes: ';
let k8sUpstreams = {};  // instance label -> its external Service addresses

async function loadK8sUpstreams() {
  const d = await api('GET', '/api/k8s');
  k8sUpstreams = Object.fromEntries((d.scopes || []).flatMap(s => s.instances.map(i =>
    [`${s.context} / ${i.namespace}/${i.name}`, i.external || []])));
}

function upstreamChanged() {
  const v = $('rp-upstream').value || '';
  const ext = v.startsWith(K8S) ? k8sUpstreams[v.slice(K8S.length)] || [] : null;
  $('rp-addr').placeholder = !ext ? 'default: its address in the node list'
    : ext.length ? `default: ${ext[0]}` : 'its Service is ClusterIP: set NodePort or LoadBalancer in Edit';
}

async function replicate() {
  const [host, port] = splitAddr(openKey);
  const v = $('rp-upstream').value;
  const upstream_address = $('rp-addr').value.trim();
  const instance = v.startsWith(K8S) ? v.slice(K8S.length) : null;
  const [upstream_host, upstream_port] = instance ? [null, null] : splitAddr(v);
  if (!confirm(`Make ${host}:${port} a replica of ${instance || v}? Its current data will be replaced.`)) return;
  log(`Replicating ${host}:${port} from ${upstream_address || v}…`);
  const d = await api('POST', '/api/replication/start',
    { host, port, upstream_host, upstream_port, upstream_address, upstream_instance: instance });
  log(d.ok ? `${host}:${port} is now replicating.` : `Failed: ${d.error}`, d.ok);
  refreshNodes();
}

async function pruneNode(host, port, keep) {
  const answer = prompt(`Keep how many of the newest backups on ${host}:${port}? Older ones are deleted.`, keep);
  if (answer === null) return;
  log(`Pruning backups on ${host}:${port}, keeping ${answer}…`);
  const d = await api('POST', '/api/nodes/prune', { host, port, keep: answer.trim() });
  log(d.ok ? d.output : `Prune failed: ${d.error}`, d.ok);
}

async function bgsaveNode(host, port) {
  log(`BGSAVE on ${host}:${port}…`);
  const d = await api('POST', '/api/nodes/bgsave', { host, port });
  log(d.ok ? `BGSAVE on ${host}:${port} done; see its detail page.` : `BGSAVE failed: ${d.error}`, d.ok);
}

async function discoverHost() {
  const host = $('n-discover-host').value.trim();
  log(`Looking for Dragonfly processes on ${host}…`);
  const d = await api('POST', '/api/hosts/discover', { host });
  if (!d.ok) { log(`Failed: ${d.error}`, false); return; }
  const fresh = d.found.filter(f => !f.listed);
  log(`Found ${d.found.length} on ${host}, ${fresh.length} not listed.`, true);
  if (!fresh.length) return;
  const list = fresh.map(f => `${host}:${f.port}  ${f.unit}${f.auth ? '  (password)' : ''}`).join('\\n');
  if (!confirm(`Add for monitoring only?\\n\\n${list}`)) return;
  for (const f of fresh) {
    const res = await api('POST', '/api/nodes/add', { host, port: f.port, unit: f.unit });
    log(res.ok ? `Added ${host}:${f.port} (${f.unit}).` : `Failed: ${res.error}`, res.ok);
    if (f.auth) log(`${host}:${f.port} needs its password: set it with Add node, Existing node.`, false);
  }
  refreshNodes();
}

async function readdressHost() {
  const old_host = $('ra-old').value.trim(), new_host = $('ra-new').value.trim();
  const d = await api('POST', '/api/nodes/readdress', { old_host, new_host });
  if (!d.ok) { log(`Failed: ${d.error}`, false); return; }
  log(`Moved ${d.moved} node${d.moved === 1 ? '' : 's'} from ${old_host} to ${new_host}.`, true);
  refreshNodes();
  if (!d.stranded.length) return;
  const list = d.stranded.map(r => `${r.host}:${r.port} → ${new_host}:${r.upstream_port}`).join('\\n');
  if (!confirm(`These replicas still follow ${old_host}. Repoint them (full resync)?\\n\\n${list}`)) return;
  for (const r of d.stranded) {
    const res = await api('POST', '/api/replication/start',
      { host: r.host, port: r.port, upstream_host: new_host, upstream_port: r.upstream_port });
    log(res.ok ? `${r.host}:${r.port} now replicates from ${new_host}:${r.upstream_port}.` : `Failed: ${res.error}`, res.ok);
  }
}

async function promote(host, port) {
  log(`Promoting ${host}:${port} to master…`);
  const d = await api('POST', '/api/replication/promote', { host, port });
  log(d.ok ? `${host}:${port} is now a master.` : `Failed: ${d.error}`, d.ok);
  refreshNodes();
}

async function refreshTopology() {
  if ($('cluster-section').hidden) return;
  const { source, nodes: data } = await api('GET', '/api/topology');
  const tbody = $('topo-body');
  const status = $('topo-status');
  if (!data.length) {
    tbody.innerHTML = '<tr><td colspan="4" style="color:#484f58">No cluster topology available.</td></tr>';
    status.textContent = '';
    return;
  }
  status.textContent = `${data.length} node(s), as reported by ${source}`;
  tbody.innerHTML = data.map(n =>
    `<tr><td>${escHtml(n.host)}</td><td>${n.port}</td><td>${escHtml(n.role)}</td><td>${escHtml(n.slots)}</td></tr>`
  ).join('');
}

let thresholdFormBuilt = false;

function buildThresholdForm(metrics) {
  $('threshold-form').innerHTML = metrics.filter(m => m.warn_when).map(m => `<div class="field">
    <label>${escHtml(m.label)}: warn if ${m.warn_when}${m.unit ? ' (' + m.unit + ')' : ''}</label>
    <input data-name="${m.name}" value="${m.threshold ?? ''}" placeholder="off">
  </div>`).join('');
  thresholdFormBuilt = true;
}

async function saveThresholds() {
  const body = {};
  document.querySelectorAll('#threshold-form input').forEach(i => { body[i.dataset.name] = i.value.trim(); });
  const d = await api('POST', '/api/thresholds', body);
  log(d.ok ? 'Thresholds saved.' : `Failed: ${d.error}`, d.ok);
  refreshMetrics();
}

async function refreshMetrics() {
  const d = await api('GET', '/api/metrics');
  if (!thresholdFormBuilt) buildThresholdForm(d.metrics);
  const count = d.nodes.reduce((sum, n) => sum + n.warnings.length, 0);
  $('warn-count').textContent = count ? `${count} warning${count > 1 ? 's' : ''}` : '';
  const el = $('metric-cards');
  const empty = '<div class="empty-state">No nodes yet.</div>';
  const nodeCards = d.nodes.map(n => metricCard(d.metrics, n,
    `${escHtml(n.host)}:${n.port}${n.alive ? '' : ' <span class="badge">down or unreachable</span>'}`,
    'Open all metrics for this node in a new tab', downLine(n.down_reason)));
  el.innerHTML = nodeCards.length ? `<div class="metric-cards">${nodeCards.join('')}</div>` : empty;
}

const WHERE = {
  local:    { label: 'Start',    run: startNode },
  container: { label: 'Run',    run: startContainer },
  ssh:      { label: 'Install',  run: installRemote },
  existing: { label: 'Add',      run: addNode },
  discover: { label: 'Discover', run: discoverHost },
};

function showWhere() {
  const where = $('n-where').value;
  document.querySelectorAll('#add-form [data-only], #add-form [data-needs]').forEach(el => {
    const only = el.dataset.only, needs = el.dataset.needs;
    el.hidden = (!!only && !only.split(' ').includes(where)) || (!!needs && !$(needs).value.trim());
  });
  $('n-go').textContent = WHERE[where].label;
}

const launchOpts = () => ({
  port: parseInt($('n-port').value), password: $('n-pw').value,
  cluster_mode: $('n-cluster').checked, cascading: $('n-cascade').checked,
  bgsave_path: $('n-bgpath').value.trim(), bgsave_cron: $('n-bgcron').value.trim(), bgsave_keep: $('n-bgkeep').value.trim(),
});

async function startNode() {
  const body = { ...launchOpts(), maxmemory: $('n-mem').value.trim(), flags: $('n-flags').value.trim() };
  log(`Starting dragonfly on port ${body.port}${body.cluster_mode ? ' in cluster mode' : ''}…`);
  const d = await api('POST', '/api/nodes/start', body);
  if (d.ok) {
    log(`Started pid ${d.pid}: ${d.cmd}`, true);
    refreshNodes();
  } else {
    log(`Failed: ${d.error}`, false);
  }
}

async function addNode() {
  const host = $('n-host').value.trim();
  const port = parseInt($('n-port').value);
  const d = await api('POST', '/api/nodes/add', { host, port, password: $('n-pw').value });
  if (!d.ok) log(`Failed: ${d.error}`, false);
  refreshNodes();
}

async function stopNode(host, port) {
  log(`Stopping ${host}:${port}…`);
  const d = await api('POST', '/api/nodes/stop', { host, port });
  if (d.output) log(d.output, d.ok);
  log(d.ok ? `Stopped ${host}:${port}` : `Error: ${d.error}`, d.ok);
  refreshNodes();
}

async function installRemote() {
  const body = {
    ...launchOpts(),
    ssh_target: $('n-target').value.trim(), host: $('n-addr').value.trim(), ssh_key: $('n-key').value.trim(),
    version: $('n-ver').value.trim(), maxmemory: $('n-mem').value.trim(),
    tiered_gb: $('n-ssd').value.trim(), ssd_path: $('n-ssd-path').value.trim(), flags: $('n-flags').value.trim(),
  };
  log(`Installing dragonfly on ${body.ssh_target} port ${body.port}…`);
  const d = await api('POST', '/api/nodes/install', body);
  if (!d.ok) { log(`Failed: ${d.error}`, false); return; }
  if (!await followJob(d.job)) {
    log('Install failed; the node list was not changed. See the output above for the reason.', false);
    return;
  }
  const host = body.host || body.ssh_target.split('@').pop();
  log(`Added ${host}:${body.port} to the node list.`, true);
  await warnIfUnreachable(host, body.port);
}

// a live connect rather than the poller's last result, which may predate the service starting
async function warnIfUnreachable(host, port) {
  const d = await api('GET', `/api/nodes/${encodeURIComponent(host)}/${port}/info`);
  if (d.error)
    log(`dragonfly-${port} is running on the VM, but ${host}:${port} is not reachable from this machine, so no metrics will show. ` +
        `Open TCP ${port} in the VM's firewall or cloud security group (e.g. an AWS inbound rule).`, false);
}

async function startSsh(host, port) {
  log(`Starting ${host}:${port}…`);
  const d = await api('POST', '/api/nodes/start-ssh', { host, port });
  if (!d.ok) { log(`Failed: ${d.error}`, false); return; }
  if (await followJob(d.job)) await warnIfUnreachable(host, port);
}

async function followJob(id) {
  $('log-drawer').open = true;
  let since = 0;
  for (;;) {
    const d = await api('GET', `/api/jobs/${id}?since=${since}`);
    d.log.forEach(line => log(line));
    since += d.log.length;
    if (d.done) { log(d.ok ? 'Done.' : 'Failed.', d.ok); refreshNodes(); return d.ok; }
    await new Promise(r => setTimeout(r, 1000));
  }
}

async function forgetNode(host, port) {
  await api('POST', '/api/nodes/forget', { host, port });
  refreshNodes();
}

async function uninstallSsh(host, port) {
  if (!confirm(`Uninstall dragonfly on ${host}:${port}? This stops the service and deletes its data on the VM.`)) return;
  log(`Uninstalling ${host}:${port}…`);
  const d = await api('POST', '/api/nodes/uninstall', { host, port });
  if (!d.ok) { log(`Failed: ${d.error}`, false); return; }
  await followJob(d.job);
}

async function startContainer() {
  const body = {
    ...launchOpts(), engine: $('n-engine').value,
    connection: $('n-conn').value.trim(), name: $('n-name').value.trim(), host: $('n-host').value.trim(),
    maxmemory_gb: parseInt($('n-mem-gb').value) || 1, threads: parseInt($('n-threads').value) || 2,
    tiered_gb: $('n-ssd').value.trim(),
  };
  const { engine, connection, name, port } = body;
  log(`Launching ${engine} container "${name}" on ${connection ? `connection "${connection}"` : 'the default connection'} port ${port}…`);
  const d = await api('POST', '/api/nodes/start-container', body);
  if (d.ok) {
    log(`Container started (${d.container_id}): ${d.cmd}`, true);
    refreshNodes();
  } else {
    log(`Failed: ${d.error}${d.cmd ? '\\nCmd: ' + d.cmd : ''}`, false);
  }
}

async function clusterAction(action) {
  let body, path;
  if (action === 'init') {
    const [host, port] = splitAddr($('ci-node').value);
    body = { host, port };
    path = '/api/cluster/init';
    log(`Initialising cluster on ${body.host}:${body.port}…`);
  } else if (action === 'attach') {
    const [target_host, target_port] = splitAddr($('at-target').value);
    const [attach_host, attach_port] = splitAddr($('at-new').value);
    body = { target_host, target_port, attach_host, attach_port };
    path = '/api/cluster/attach';
    log(`Attaching ${body.attach_host}:${body.attach_port} to ${body.target_host}:${body.target_port}…`);
  } else {
    const [target_host, target_port] = splitAddr($('mv-target').value);
    body = {
      target_host, target_port,
      slot_start: parseInt($('mv-ss').value), slot_end: parseInt($('mv-se').value),
    };
    path = '/api/cluster/move';
    log(`Moving slots ${body.slot_start}-${body.slot_end} to ${body.target_host}:${body.target_port}…`);
  }
  const d = await api('POST', path, body);
  if (d.stdout) log(d.stdout.trim(), d.ok);
  if (d.stderr) log(d.stderr.trim(), d.ok ? null : false);
  if (!d.stdout && !d.stderr) log(d.ok ? 'Done.' : 'Failed (no output)', d.ok);
  refreshTopology();
}

// Boot
let addNodeOpened = false;
$('n-where').addEventListener('change', showWhere);
$('add-form').addEventListener('input', showWhere);
showWhere();
refreshNodes();
refreshTopology();
refreshMetrics();
setInterval(refreshNodes, 5000);
setInterval(refreshTopology, 5000);
setInterval(refreshMetrics, 5000);
</script>
</body>
</html>"""


HOME_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<title>Dragonfly Fleet Manager</title>
<style>
""" + PAGE_CSS + """  .home-cards { display: grid; grid-template-columns: 1fr 1fr; gap: 16px; max-width: 1100px; }
  .home-card { display: block; padding: 18px 20px; border: 1px solid #30363d; border-radius: 8px; background: #161b22;
               color: #8b949e; font-size: 13px; text-decoration: none; }
  .home-card:hover { border-color: #58a6ff; }
  .home-card h2 { color: #58a6ff; font-size: 18px; text-transform: none; letter-spacing: 0; margin-bottom: 6px; }
  .home-card .stat { margin-top: 12px; color: #e6edf3; font-size: 14px; }
  .home-card .warn { color: #d29922; }
</style>
</head>
<body>
<h1>Dragonfly Fleet Manager &nbsp;<span>&#x25C6;</span>
  <details id="fleet-cpu" class="fleet-stat"><summary id="cpu-total"></summary>
    <div class="fleet-panel">
      <details id="cpu-k8s"><summary id="cpu-k8s-sum"></summary><div class="inner" id="cpu-k8s-body"></div></details>
      <details id="cpu-other"><summary id="cpu-other-sum"></summary><div class="inner" id="cpu-other-body"></div></details>
      <div class="note">Configured: each instance's thread count, or a pod's CPU limit rounded up.
        Active: V-CPU Count of the instances answering right now.
        Down: configured vCPU of instances not answering, so Configured = Active + Down. A down instance whose thread count was never learned adds nothing and is counted as vCPU unknown.</div>
    </div>
  </details></h1>
<div class="section home-cards">
  <a class="home-card" href="/k8s">
    <h2>Manage Kubernetes →</h2>
    <div>Dragonfly instances run by the dragonfly-operator: watch contexts, create and edit instances, check HA, run failover drills, and set up node remediation.</div>
    <div class="stat" id="k8s-stat">Loading…</div>
  </a>
  <a class="home-card" href="/other">
    <h2>Manage Other →</h2>
    <div>Dragonfly outside Kubernetes: local processes, podman or Docker containers, remote VMs over ssh, and existing instances you add.</div>
    <div class="stat" id="other-stat">Loading…</div>
  </a>
</div>
<script>
""" + PAGE_JS + """
const plural = (n, noun) => `${n} ${noun}${n === 1 ? '' : 's'}`;
const warn = s => `<span class="warn">${s}</span>`;

async function refresh() {
  const [d, k] = await Promise.all([api('GET', '/api/metrics'), api('GET', '/api/k8s')]);
  const sum = vals => vals.reduce((a, b) => a + (b || 0), 0);
  const active = rows => rows.filter(r => r.alive && r.cpu_count != null);
  const usage = rows => `<b>${sum(active(rows).map(r => r.cpu_count))}</b><span class="muted">of ${sum(rows.map(r => r.threads))} configured</span>`;
  const across = (rows, noun) => `<span class="muted">, across ${active(rows).length} of ${rows.length} ${noun}${rows.length === 1 ? '' : 's'}</span>`;
  const line = (label, value) => `<div class="cpu-line"><span>${label}</span><span>${value}</span></div>`;
  const others = d.nodes.map(n => ({...n, cpu_count: n.series.cpu_count.at(-1)}));
  const fleet = others.concat(d.k8s);
  const down = fleet.filter(r => !r.alive);
  const unknown = down.filter(r => r.threads == null).length;
  const amber = s => `<span style="color:#d29922">${s}</span>`;
  const downNote = !down.length ? '' : ` <span class="muted">(</span>${amber(`${down.length} instance${down.length === 1 ? '' : 's'} down`)}${
    unknown ? `<span class="muted">, ${down.length === 1 ? '' : `${unknown} with `}vCPU unknown</span>` : ''}<span class="muted">)</span>`;
  $('cpu-total').innerHTML = `<span>Total Dragonfly vCPU Usage:<b>${sum(fleet.map(r => r.threads))}</b>Configured ·<b>${
    sum(active(fleet).map(r => r.cpu_count))}</b>Active ·<b>${sum(down.map(r => r.threads))}</b>Down${downNote}</span>`;
  $('cpu-k8s').hidden = !d.k8s.length;
  $('cpu-k8s-sum').innerHTML = `<span>K8s Fleet${usage(d.k8s)}${across(d.k8s, 'pod')}</span>`;
  $('cpu-k8s-body').innerHTML = Object.entries(Object.groupBy(d.k8s, r => r.instance))
    .map(([name, rows]) => line(escHtml(name), usage(rows) + across(rows, 'pod'))).join('');
  $('cpu-other-sum').innerHTML = `<span>Other Fleet${usage(others)}${across(others, 'instance')}</span>`;
  $('cpu-other-body').innerHTML = others.map(n => line(`${escHtml(n.host)}:${n.port} <span class="badge">${escHtml(n.runtime)}</span>`,
    `${n.alive ? `<b>${n.cpu_count ?? '–'}</b>` : 'down '}<span class="muted">of ${n.threads ?? '–'} configured</span>`)).join('');
  const instances = k.scopes.flatMap(s => s.instances), pods = instances.flatMap(i => i.pods);
  const ready = instances.reduce((a, i) => a + i.ready, 0), broken = k.scopes.filter(s => s.error).length;
  $('k8s-stat').innerHTML = !k.scopes.length ? 'No contexts watched yet.'
    : `${plural(k.scopes.length, 'context')} watched · ${plural(instances.length, 'instance')} · ${ready} of ${plural(pods.length, 'pod')} ready`
      + (ready < pods.length ? ` · ${warn(`${pods.length - ready} not ready`)}` : '')
      + (broken ? ` · ${warn(`${plural(broken, 'context')} unreachable`)}` : '');
  const up = d.nodes.filter(n => n.alive).length, warnings = d.nodes.reduce((a, n) => a + n.warnings.length, 0);
  $('other-stat').innerHTML = !d.nodes.length ? 'No instances yet.'
    : `${plural(d.nodes.length, 'instance')} · ${up} up` + (up < d.nodes.length ? ` · ${warn(`${d.nodes.length - up} down`)}` : '')
      + (warnings ? ` · ${warn(plural(warnings, 'warning'))}` : '');
}

refresh();
setInterval(refresh, 5000);
</script>
</body>
</html>
"""


K8S_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<title>Dragonfly on Kubernetes</title>
<style>
""" + PAGE_CSS + """  .section { max-width: 1100px; }
  .scope-head { display: flex; align-items: center; gap: 12px; margin-bottom: 10px; }
  .scope-head h2 { margin: 0; flex: 1; text-transform: none; letter-spacing: 0; font-family: monospace; color: #e6edf3; }
  .scope-error { margin-bottom: 10px; padding: 8px 10px; border: 1px solid #f85149; border-radius: 6px; color: #f85149; font-size: 13px; }
  .badge.ready { background: #1f3d2a; color: #3fb950; }
  .badge.busy { background: #3d2f1f; color: #d29922; }
  .badge.bad { background: #3d1a1a; color: #f85149; }
  .scope-head .sub { color: #8b949e; font-size: 12px; font-weight: normal; margin-left: 8px; }
  .node-row .sub { color: #8b949e; font-size: 12px; font-family: monospace; }
  .metric-cards { margin-top: 0; }
  .metric-card-head a { margin-left: auto; color: #58a6ff; font-family: system-ui, sans-serif; font-size: 12px; text-decoration: none; }
  .pod-sub { color: #8b949e; font-size: 11px; font-family: monospace; margin: -4px 0 8px; }
  .ha-list { display: grid; grid-template-columns: max-content max-content 1fr max-content; gap: 4px 10px; align-items: center; margin-bottom: 12px; font-size: 12px; }
  .nr { margin: 4px 0 8px; padding: 8px 10px; border: 1px solid #30363d; border-radius: 6px; font-size: 12px; color: #8b949e; }
  .nr-head { display: flex; align-items: center; gap: 8px; color: #e6edf3; font-size: 13px; margin-bottom: 4px; }
  .nr-head button { margin-left: auto; }
  .nhc-row { display: flex; align-items: flex-start; gap: 8px; margin-top: 4px; }
  .nhc-actions { margin-left: auto; flex: none; display: flex; gap: 6px; }
  .nr a { color: #58a6ff; }
  .ha-list .detail { color: #8b949e; font-family: monospace; }
  .ha-pass { color: #3fb950; } .ha-warn { color: #d29922; } .ha-unknown { color: #8b949e; }
  .c-out { margin-top: 8px; background: #010409; border: 1px solid #30363d; border-radius: 6px; padding: 12px;
           font-family: monospace; font-size: 12px; white-space: pre-wrap; max-height: 360px; overflow-y: auto; }
  .btn:disabled { opacity: .5; cursor: not-allowed; }
  #i-panel { margin-top: 12px; }
  #d-box > summary { color: #f85149; }
  #d-box .inner { border-color: #f85149; font-size: 13px; }
  .note { margin-top: 8px; font-size: 12px; color: #d29922; }
</style>
</head>
<body>
<h1>Dragonfly on Kubernetes &nbsp;<span>&#x25C6;</span><a class="nav" href="/">← Fleet</a></h1>
<div class="section">
  <h2>Watch a context</h2>
  <div class="form-row">
    <div class="field"><label>Context</label><select id="k-context"></select></div>
    <div class="field"><label>Namespace</label><input id="k-ns" placeholder="default" title="* watches all namespaces" style="width:180px"></div>
    <button class="btn primary" onclick="addScope()">Add</button>
    <span id="k-msg" style="font-size:12px;color:#f85149;padding-bottom:6px"></span>
  </div>
  <div style="margin-top:8px;font-size:11px;color:#8b949e">Lists instances of the dragonfly-operator's Dragonfly resource, with live metrics through kubectl port-forward. The operator owns these pods.</div>
</div>
<div class="section">
  <details id="c-create">
    <summary>＋ Create instance</summary>
    <div class="inner" id="c-form">
      <div class="form-row">
        <div class="field"><label>Context</label><select id="c-context"></select></div>
        <div class="field"><label>Namespace</label><input id="c-ns" placeholder="default" style="width:140px"></div>
        <div class="field"><label>Name</label><input id="c-name" placeholder="e.g. cache" title="Lowercase letters, digits and -, at most 40 characters" style="width:160px"></div>
        <div class="field"><label>Instances <span id="c-hint"></span></label><input id="c-instances" value="2" title="Total pods: one master plus replicas" style="width:60px"></div>
        <div class="field"><label>Version</label><input id="c-version" placeholder="operator default" style="width:120px"></div>
        <div class="field"><label>CPUs</label><input id="c-cpus" placeholder="no limit" title="CPU request and limit per pod; Dragonfly runs one thread per CPU" style="width:70px"></div>
        <div class="field"><label>Memory (GB)</label><input id="c-mem" placeholder="no limit" title="Memory request and limit per pod; needs CPUs, 256MB per CPU from 80% of it" style="width:80px"></div>
        <div class="field"><label>SSD (GB)</label><input id="c-ssd" placeholder="none" title="Tiered storage volume per pod, at most 8x Memory" style="width:70px"></div>
        <div class="field"><label>Password</label><input id="c-pw" type="password" placeholder="none" title="Stored as the Secret <name>-password" style="width:110px"></div>
        <div class="field"><label>Snapshot schedule</label><input id="c-cron" list="cron-presets" placeholder="none" title="Cron schedule for snapshots, e.g. 0 * * * * for hourly" style="width:110px"></div>
        <div class="field"><label>Snapshot volume (GB)</label><input id="c-snap-gb" placeholder="none" title="A PersistentVolumeClaim per pod for snapshots" style="width:80px"></div>
      </div>
      <label style="display:block;margin-top:8px;font-size:13px"><input type="checkbox" id="c-ha" checked> HA preset:
        at least 3 instances, spread over nodes and zones, replication readiness gate, IfNotPresent pulls, eviction after 30 s</label>
      <details style="margin-top:8px">
        <summary>Advanced</summary>
        <div class="inner"><div class="form-row">
          <div class="field"><label>Pod start</label><select id="c-policy" title="Cannot be changed after creation">
            <option value="OrderedReady">OrderedReady (one at a time)</option><option value="Parallel">Parallel</option></select></div>
          <div class="field"><label>Service type</label><select id="c-service">
            <option>ClusterIP</option><option>LoadBalancer</option><option>NodePort</option></select></div>
          <div class="field"><label>Image pull policy</label><select id="c-pull" title="IfNotPresent uses images already on the nodes">
            <option>Always</option><option>IfNotPresent</option></select></div>
          <div class="field"><label>Evict after (s)</label><input id="c-evict" placeholder="300 (default)" title="How long pods stay on a failed node before eviction; a dead master fails over only then" style="width:100px"></div>
        </div>
        <div style="margin-top:8px;font-size:11px;color:#8b949e">Pod start cannot be changed after creation.</div></div>
      </details>
      <div class="form-row" style="margin-top:8px">
        <button class="btn" onclick="previewCreate()">Preview</button>
        <button id="c-go" class="btn primary" disabled onclick="createInstance()" title="Preview the current values first">Create</button>
      </div>
      <div id="c-error" style="margin-top:8px;font-size:12px;color:#f85149;white-space:pre-wrap"></div>
      <pre id="c-yaml" class="c-out" hidden></pre>
    </div>
  </details>
  <div id="c-result" class="c-out" hidden></div>
  <div id="n-home"><details id="n-create" style="margin-top:8px" ontoggle="if (this.open) nhcContext(); else { placeNhc(null); setEditing(null); }">
    <summary id="n-title">＋ NodeHealthCheck</summary>
    <div class="inner" id="n-form">
      <div class="form-row">
        <div class="field"><label>Context</label><select id="n-context" onchange="nhcContext()"></select></div>
        <div class="field"><label>Name</label><input id="n-name" value="dragonfly-nodes" style="width:160px"></div>
        <div class="field"><label>Node selector</label><input id="n-selector" title="kubectl style: k=v, k in (a,b), k, !k" style="width:340px"></div>
        <div class="field"><label>Min healthy</label><input id="n-min" value="51%" title="Remediate only while at least this many selected nodes are healthy" style="width:60px"></div>
        <div class="field"><label>Template</label><select id="n-template" title="Remediation templates found in the cluster"></select></div>
        <div class="field"><label>Unhealthy for (s)</label><input id="n-seconds" value="300" title="How long Ready is False or Unknown before remediation" style="width:70px"></div>
      </div>
      <div style="margin-top:8px;font-size:11px;color:#8b949e">Selects nodes by label. The default lists the nodes running Dragonfly pods now, so add new nodes later or use a label.</div>
      <div class="form-row" style="margin-top:8px">
        <button class="btn" onclick="previewNhc()">Preview</button>
        <button id="n-go" class="btn primary" disabled onclick="createNhc()" title="Preview the current values first">Create</button>
      </div>
      <div id="n-error" style="margin-top:8px;font-size:12px;color:#f85149;white-space:pre-wrap"></div>
      <pre id="n-yaml" class="c-out" hidden></pre>
    </div>
  </details>
  <div id="n-result" class="c-out" hidden></div>
  <div id="m-box" hidden style="margin-top:8px">
    <div style="font-size:12px;color:#8b949e">OLM installs these Subscriptions and keeps the operators updated (installPlanApproval: Automatic). Self Node Remediation runs a privileged pod on every node and reboots a node it finds unhealthy, so the operators get their own namespace that allows privileged pods. Afterwards, point a NodeHealthCheck at its template.</div>
    <pre id="m-yaml" class="c-out"></pre>
    <div class="form-row"><button id="m-go" class="btn primary" disabled onclick="installMedik8s()">Install</button>
      <button class="btn" onclick="placeMedik8s(null)">Cancel</button></div>
    <div id="m-error" style="margin-top:8px;font-size:12px;color:#f85149;white-space:pre-wrap"></div>
  </div></div>
</div>
""" + CRON_PRESETS + """<div id="scopes"><div class="section empty-state">Loading…</div></div>
<div id="i-park" hidden><div id="i-panel">
  <details id="e-box" ontoggle="if (this.open) openEdit()">
    <summary>Edit</summary>
    <div class="inner" id="e-form">
      <div class="form-row">
        <div class="field"><label>Instances <span id="e-hint"></span></label><input id="e-instances" title="Total pods: one master plus replicas" style="width:60px"></div>
        <div class="field"><label>Version</label><input id="e-version" placeholder="operator default" style="width:120px"></div>
        <div class="field"><label>CPUs</label><input id="e-cpus" placeholder="no limit" title="CPU request and limit per pod; Dragonfly runs one thread per CPU" style="width:70px"></div>
        <div class="field"><label>Memory (GB)</label><input id="e-mem" placeholder="no limit" title="Memory request and limit per pod; needs CPUs, 256MB per CPU from 80% of it" style="width:80px"></div>
        <div class="field"><label>SSD</label><span id="e-ssd" style="font-size:13px;padding:6px 0"></span></div>
        <div class="field"><label>Snapshot schedule</label><input id="e-cron" list="cron-presets" placeholder="none" title="Cron schedule for snapshots, e.g. 0 * * * * for hourly" style="width:110px"></div>
        <div class="field"><label>Evict after (s)</label><input id="e-evict" placeholder="300 (default)" title="How long pods stay on a failed node before eviction; a dead master fails over only then" style="width:100px"></div>
        <div class="field"><label>Service type</label><select id="e-service" title="NodePort or LoadBalancer lets nodes outside the cluster replicate from it">
          <option>ClusterIP</option><option>LoadBalancer</option><option>NodePort</option></select></div>
        <div class="field"><label>Pod start</label><span id="e-policy" style="font-size:13px;padding:6px 0"></span></div>
      </div>
      <div id="e-custom" hidden style="margin-top:4px;font-size:11px;color:#8b949e;font-family:monospace"></div>
      <div id="e-fixes" hidden style="margin-top:8px;font-size:12px"></div>
      <div class="form-row" style="margin-top:8px">
        <button class="btn" onclick="previewEdit()">Preview</button>
        <button id="e-go" class="btn primary" disabled onclick="applyEdit()" title="Preview the current values first">Apply</button>
      </div>
      <div id="e-error" style="margin-top:8px;font-size:12px;color:#f85149;white-space:pre-wrap"></div>
      <div id="e-changes" class="c-out" hidden></div>
    </div>
  </details>
  <div id="e-result" class="c-out" hidden></div>
  <details id="f-box" ontoggle="if (this.open) followDrill(target)">
    <summary>Failover drill</summary>
    <div class="inner">
      <div>Deletes the master pod of <b id="f-name"></b> and measures how long writes stop and whether acknowledged writes are lost.
        It writes <code>drill:&lt;run&gt;:*</code> keys through a port-forward for 10 seconds, deletes the master, waits up to 120 seconds for a new master, then checks and deletes its keys.
        An unplanned failover can lose the last writes, so run it on a test instance or at a quiet time.</div>
      <div class="form-row" style="margin-top:8px">
        <input id="f-confirm" style="width:220px" oninput="drillChanged()">
        <button id="f-go" class="btn danger" disabled onclick="runDrill()">Run drill</button>
      </div>
      <div id="f-log" class="c-out" hidden></div>
    </div>
  </details>
  <details id="d-box">
    <summary>Delete</summary>
    <div class="inner" id="d-form">
      <div>Deletes the Dragonfly <b id="d-name"></b> and its pods. The password Secret and snapshot and SSD volumes are kept unless you tick the boxes below.</div>
      <label id="d-secret-row" style="display:block;margin-top:8px"><input type="checkbox" id="d-secret"> Also delete Secret <span id="d-secret-name"></span></label>
      <label style="display:block;margin-top:4px"><input type="checkbox" id="d-volumes"> Also delete snapshot and SSD volumes (data is lost)</label>
      <div class="form-row" style="margin-top:8px">
        <input id="d-confirm" style="width:220px">
        <button id="d-go" class="btn danger" disabled onclick="deleteInstance()">Delete</button>
      </div>
      <div id="d-error" style="margin-top:8px;font-size:12px;color:#f85149"></div>
    </div>
  </details>
</div></div>
<script>
""" + PAGE_JS + """
const PHASE_BADGE = { Ready: 'ready', RollingUpdate: 'busy', Configuring: 'busy', NotReady: 'bad' };
let openKey = null;
let lastData = [];
let metricDefs = [];

function podCard(p) {
  const detail = `/node/${encodeURIComponent(p.key)}/9999`;
  return metricCard(metricDefs, p.metrics,
    `${podHead(p.name, p.role, p)}<a href="${detail}" target="_blank" onclick="event.stopPropagation()">Details ↗</a>`,
    'Open all metrics for this pod in a new tab',
    podError(p, p.metrics.alive) + `<div class="pod-sub">${p.ready ? 'ready' : 'not ready'} · ${escHtml(p.ip || 'no IP')} · ${escHtml(p.node || 'unscheduled')}</div>`);
}

const HA_MARK = { pass: '✓', warn: '!', unknown: '?' };

function haBadge(ha) {
  const known = ha.filter(c => c.status !== 'unknown'), warn = ha.some(c => c.status === 'warn');
  const tip = 'HA checks passed, of those that could be read. Open the instance for details.';
  return `<span class="badge ${warn ? 'warn' : 'ready'}" title="${tip}">HA ${known.filter(c => c.status === 'pass').length}/${known.length}</span>`;
}

function haList(ha) {
  const fixable = ha.filter(c => c.fixable && c.status === 'warn').map(c => c.id);
  const fix = ids => `<button class="btn" onclick='fixChecks(${JSON.stringify(ids)})'>${ids.length > 1 ? 'Fix all' : 'Fix'}</button>`;
  return `<div class="ha-list">${ha.map(c => `<span class="ha-${c.status}">${HA_MARK[c.status]}</span>
    <span>${escHtml(c.label)}</span><span class="detail">${escHtml(c.detail)}</span>
    <span>${fixable.includes(c.id) ? fix([c.id]) : ''}</span>`).join('')}</div>${fixable.length > 1 ? `<div style="margin:-4px 0 12px">${fix(fixable)}</div>` : ''}`;
}

function instanceRow(scope, i) {
  const key = [scope.context, scope.namespace, i.namespace, i.name].join('/');
  const open = key === openKey;
  const tag = i.image ? i.image.split('/').pop() : 'operator default image';
  const replicas = Math.max((i.replicas ?? 1) - 1, 0);
  const pods = i.pods.length ? `<div class="metric-cards">${i.pods.map(podCard).join('')}</div>`
    : '<div class="empty-state">No pods found for this instance.</div>';
  return `<div class="node-row${open ? ' open' : ''}" data-key="${escHtml(key)}" data-context="${escHtml(scope.context)}"
      data-namespace="${escHtml(i.namespace)}" data-name="${escHtml(i.name)}" onclick="toggle(this.dataset)">
      <div class="dot ${i.phase === 'Ready' ? 'up' : 'down'}"></div>
      <span class="node-label">${escHtml(i.name)}</span>
      <span class="badge">${escHtml(i.namespace)}</span>
      <span class="badge ${PHASE_BADGE[i.phase] || ''}">${escHtml(i.phase || 'no status')}</span>
      <span class="badge">${i.ready}/${i.replicas ?? '?'} pods ready · 1 master + ${replicas} replica${replicas === 1 ? '' : 's'}</span>
      ${haBadge(i.ha)}
      <span class="sub" style="flex-basis:100%">${escHtml(tag)} · ${escHtml(i.service)}${i.external.length ? ` · outside: ${escHtml(i.external[0])}` : ''}</span>
    </div>${open ? `<div class="node-drawer">${haList(i.ha)}${pods}<div class="i-slot"></div></div>` : ''}`;
}

const NHC_BADGE = { active: 'ready', paused: 'busy', disabled: 'bad', silent: 'busy' };
const MEDIK8S = 'https://github.com/medik8s/node-healthcheck-operator';
const OLM_DOCS = 'https://olm.operatorframework.io/docs/getting-started/';
const OPERATOR_NAMES = { 'node-healthcheck-operator': 'Node Health Check', 'self-node-remediation': 'Self Node Remediation' };
const OPERATOR_BADGE = { running: 'ready', installing: 'busy', degraded: 'busy', missing: 'bad' };

function remediationPanel(scope) {
  const r = scope.remediation;
  if (!r) return '';
  const add = r.installed ? `<button class="btn" data-context="${escHtml(scope.context)}" onclick="openNhc(this.dataset.context)">＋ NodeHealthCheck</button>` : '';
  const ops = Object.entries(r.operators || {});
  const missing = ops.some(([, op]) => op.state === 'missing');
  const opsLine = !ops.length ? '' : `<div class="nhc-row"><div>Operators: ${ops.map(([p, op]) =>
      `${escHtml(OPERATOR_NAMES[p] || p)} <span class="badge ${OPERATOR_BADGE[op.state]}" title="${escHtml(op.detail || '')}">${escHtml(op.state)}</span>`).join(' · ')}
      ${ops.filter(([, op]) => op.detail).map(([p, op]) => `<div class="ha-warn">${escHtml(OPERATOR_NAMES[p] || p)}: ${escHtml(op.detail)}. Check the node agents' DaemonSet events, for example a PodSecurity refusal.</div>`).join('')}
      ${missing && !r.olm ? `<div>Installing them needs OLM, which this cluster lacks. <a href="${OLM_DOCS}" target="_blank">Install OLM ↗</a>, then install them here.</div>` : ''}</div>
      ${missing && r.olm ? `<span class="nhc-actions"><button class="btn" data-context="${escHtml(scope.context)}" onclick="openMedik8s(this.dataset.context)">Install…</button></span>` : ''}</div>`;
  const body = opsLine + (r.error ? `<div style="color:#f85149">${escHtml(r.error)}</div>`
    : r.installed === false ? `medik8s is not installed in this cluster, so pods on a failed node stay stuck until the node is fenced or tainted node.kubernetes.io/out-of-service.
      <a href="${MEDIK8S}" target="_blank">medik8s docs ↗</a>`
    : !r.nhcs.length ? 'No NodeHealthChecks. Pods on a failed node stay stuck until the node is fenced or tainted node.kubernetes.io/out-of-service.'
    : r.nhcs.map(n => `<div class="nhc-row"><div><b style="color:#e6edf3">${escHtml(n.name)}</b>
        <span class="badge ${NHC_BADGE[n.state]}">${escHtml(n.phase || 'not running')}</span>
        ${n.observed == null ? '' : `${n.healthy}/${n.observed} nodes healthy · `}${escHtml(n.selector)} · min healthy ${escHtml(String(n.min_healthy ?? '–'))} · ${escHtml(n.template || 'no template')}
        ${n.unhealthy.length ? `<span class="ha-warn"> · remediating ${escHtml(n.unhealthy.join(', '))}</span>` : ''}
        ${n.phase ? '' : `<div class="ha-warn">No Node Health Check operator has picked up this NHC, so it remediates nothing. Check that the operator is installed and running in this cluster.</div>`}</div>
        <span class="nhc-actions" data-context="${escHtml(scope.context)}" data-name="${escHtml(n.name)}">
          <button class="btn" onclick="editNhc(this.parentNode.dataset)">Edit</button>
          <button class="btn danger" onclick="deleteNhc(this.parentNode.dataset)">Delete</button></span></div>`).join(''));
  return `<div class="nr"><div class="nr-head">Node remediation${add}</div>${body}<div class="nhc-slot" data-context="${escHtml(scope.context)}"></div></div>`;
}

function scopeSection(scope) {
  const label = `${scope.context} / ${scope.namespace === '*' ? 'all namespaces' : scope.namespace}`;
  const body = scope.error ? '' : scope.loading ? '<div class="empty-state">Loading…</div>' : scope.instances.length
    ? scope.instances.map(i => instanceRow(scope, i)).join('')
    : '<div class="empty-state">No Dragonfly instances.</div>';
  return `<div class="section">
    <div class="scope-head"><h2>${escHtml(label)}${linkBadge(scope.link)}
      <span class="sub">${escHtml(scope.server || 'server unknown')}</span></h2>
      <button class="btn danger" data-context="${escHtml(scope.context)}" data-ns="${escHtml(scope.namespace)}"
        onclick="removeScope(this.dataset.context, this.dataset.ns)">Remove</button></div>
    ${scope.error ? `<div class="scope-error">${escHtml(scope.error)}</div>` : ''}${body}${remediationPanel(scope)}
  </div>`;
}

function render() {
  const html = lastData.length ? lastData.map(scopeSection).join('')
    : '<div class="section empty-state">No contexts watched yet. Add one above.</div>';
  const el = $('scopes');
  if (el.dataset.html === html) return;
  // moving the panels keeps typed values and open sections
  const panel = $('i-panel'), active = document.activeElement;
  const focused = (panel.contains(active) || $('n-create').contains(active)) && active;
  $('i-park').append(panel);
  $('n-home').append($('n-create'), $('n-result'), $('m-box'));
  el.innerHTML = el.dataset.html = html;
  el.querySelector('.i-slot')?.append(panel);
  placeNhc(nhcAt);
  placeMedik8s(mAt);
  const open = target && lastData.flatMap(s => s.context === target.context ? s.instances : [])
    .find(i => i.namespace === target.namespace && i.name === target.name);
  $('f-box').hidden = !(open && open.ready >= 2);
  if (focused) focused.focus();
}

let target = null;  // { context, namespace, name } of the open drawer
let specHash = null;
let edited = null;  // edit form JSON that last previewed cleanly with changes

function drillChanged() {
  $('f-go').disabled = !target || $('f-confirm').value !== target.name;
}

async function runDrill() {
  $('f-go').disabled = true;
  const d = await api('POST', '/api/k8s/drill', { ...target, confirm: $('f-confirm').value });
  if (!d.ok) { $('f-log').hidden = false; $('f-log').textContent = d.error; drillChanged(); return; }
  followDrill(target);
}

let following = null;  // the instance whose drill log is polled

async function followDrill(want) {
  if (!want || following === want) return;
  following = want;
  let since = 0;
  $('f-log').innerHTML = '';
  while (following === want && want === target) {
    const d = await api('GET', '/api/k8s/drill?' + new URLSearchParams({ ...want, since }));
    if (!d.ok) break;
    $('f-log').hidden = false;
    $('f-log').innerHTML += d.log.map(l => `<div>${escHtml(l)}</div>`).join('');
    since += d.log.length;
    if (d.done) { $('f-confirm').value = ''; break; }
    await new Promise(r => setTimeout(r, 1000));
  }
  if (following === want) following = null;
  drillChanged();
}

function toggle(row) {
  openKey = openKey === row.key ? null : row.key;
  target = openKey && { context: row.context, namespace: row.namespace, name: row.name };
  for (const id of ['e-box', 'd-box', 'f-box']) $(id).open = false;
  $('f-log').hidden = true;
  $('f-confirm').value = '';
  for (const id of ['e-result', 'e-changes']) $(id).hidden = true;
  for (const id of ['e-error', 'd-error']) $(id).textContent = '';
  $('d-confirm').value = '';
  $('d-secret').checked = $('d-volumes').checked = false;
  if (target) {
    $('d-name').textContent = target.name;
    $('d-confirm').placeholder = $('f-confirm').placeholder = `Type ${target.name} to confirm`;
    $('f-name').textContent = target.name;
    loadInstance();
  }
  render();
}

async function loadInstance() {
  const want = target;
  const d = await api('GET', '/api/k8s/instance?' + new URLSearchParams(want));
  if (want !== target) return null;
  if (!d.ok) { $('e-error').textContent = $('d-error').textContent = d.error; return null; }
  $('d-secret-name').textContent = d.form.app_secret;
  $('d-secret-row').hidden = !d.form.app_secret;
  deleteChanged();
  return d.form;
}

async function openEdit() {
  $('e-error').textContent = 'Loading…';
  $('e-changes').hidden = true;
  const f = await loadInstance();
  if (!f) return;
  $('e-error').textContent = '';
  specHash = f.spec_hash;
  $('e-custom').hidden = !f.custom_image;
  $('e-custom').textContent = `Custom image: ${f.custom_image}; a version here replaces it`;
  $('e-instances').value = f.instances ?? '';
  $('e-version').value = f.version;
  $('e-cpus').value = f.cpus ?? '';
  $('e-mem').value = f.memory_gb ?? '';
  $('e-cron').value = f.snapshot_cron ?? '';
  $('e-evict').value = f.evict_seconds ?? '';
  $('e-service').value = f.service_type;
  $('e-policy').textContent = `${f.pod_policy} (fixed at creation)`;
  $('e-ssd').textContent = f.tiered_gb ? `${f.tiered_gb} GB (fixed at creation)` : 'none';
  edited = null;
  [fixes, nextFixes] = [nextFixes, []];
  showFixes();
  editChanged();
  if (fixes.length) previewEdit();
}

function editForm() {
  return { ...target, spec_hash: specHash, instances: $('e-instances').value.trim(),
    version: $('e-version').value.trim(), cpus: $('e-cpus').value.trim(), memory_gb: $('e-mem').value.trim(),
    snapshot_cron: $('e-cron').value.trim(), evict_seconds: $('e-evict').value.trim(),
    service_type: $('e-service').value, fixes };
}

let fixes = [], nextFixes = [];  // HA check ids for the edit preview

function showFixes() {
  $('e-fixes').hidden = !fixes.length;
  $('e-fixes').innerHTML = `HA fixes: ${escHtml(fixes.join(', '))} <a href="#" onclick="fixes = []; showFixes(); editChanged(); return false">clear</a>`;
}

async function fixChecks(ids) {
  nextFixes = ids;
  if ($('e-box').open) await openEdit();
  else $('e-box').open = true;  // its toggle runs openEdit
}

function editChanged() {
  const n = parseInt($('e-instances').value, 10);
  $('e-hint').textContent = n >= 1 ? `(1 master + ${n - 1} replica${n === 2 ? '' : 's'})` : '';
  $('e-go').disabled = edited !== JSON.stringify(editForm());
}

const RESTART_NOTE = 'Pods restart one at a time, replicas first, then the master fails over.';

async function previewEdit() {
  const body = editForm();
  $('e-result').hidden = true;
  $('e-error').textContent = 'Validating against the cluster…';
  const d = await api('POST', '/api/k8s/change/preview', body);
  $('e-error').textContent = d.error || '';
  const none = v => v ?? 'none';
  $('e-changes').innerHTML = !d.ok ? '' : d.changes.length
    ? d.changes.map(c => `<div>${escHtml(c.field)}: ${escHtml(none(c.old))} → ${escHtml(none(c.new))}${c.restarts ? ' <span class="ha-warn">(restarts pods)</span>' : ''}</div>`).join('')
      + (d.changes.some(c => c.restarts) ? `<div class="note">${RESTART_NOTE}</div>` : '')
    : 'Nothing to change';
  $('e-changes').hidden = !d.ok;
  edited = d.ok && d.changes.length ? JSON.stringify(body) : null;
  editChanged();
}

async function applyEdit() {
  $('e-go').disabled = true;
  const d = await api('POST', '/api/k8s/change/apply', editForm());
  edited = null;
  if (!d.ok) { $('e-error').textContent = d.error; return; }
  $('e-error').textContent = '';
  $('e-changes').hidden = true;
  $('e-box').open = false;
  $('e-result').textContent = d.output;
  $('e-result').hidden = false;
  refresh();
}

function deleteChanged() {
  $('d-go').disabled = !target || $('d-confirm').value !== target.name;
}

async function deleteInstance() {
  $('d-go').disabled = true;
  const d = await api('POST', '/api/k8s/delete', { ...target, confirm: $('d-confirm').value,
    secret: !$('d-secret-row').hidden && $('d-secret').checked, volumes: $('d-volumes').checked });
  if (!d.ok) { $('d-error').textContent = d.error; deleteChanged(); return; }
  toggle({ key: openKey });
  $('c-result').textContent = d.output;
  $('c-result').hidden = false;
  $('c-result').scrollIntoView();
  refresh();
}

$('e-form').addEventListener('input', editChanged);
$('d-confirm').addEventListener('input', deleteChanged);

async function refresh() {
  const d = await api('GET', '/api/k8s');
  lastData = d.scopes;
  metricDefs = d.metrics;
  render();
}

async function loadContexts() {
  const d = await api('GET', '/api/k8s/contexts');
  if (!d.ok) { $('k-msg').textContent = d.error; return; }
  $('k-context').innerHTML = $('c-context').innerHTML = $('n-context').innerHTML = d.contexts.map(c => `<option>${escHtml(c)}</option>`).join('');
  if (!d.contexts.length) $('k-msg').textContent = 'No contexts in your kubeconfig.';
}

async function addScope() {
  const d = await api('POST', '/api/k8s/scopes/add', { context: $('k-context').value, namespace: $('k-ns').value.trim() });
  $('k-msg').textContent = d.ok ? '' : d.error;
  refresh();
}

let previewed = null;  // form JSON that last previewed cleanly

function createForm() {
  return { context: $('c-context').value, namespace: $('c-ns').value.trim(), name: $('c-name').value.trim(),
    instances: $('c-instances').value.trim(), version: $('c-version').value.trim(), cpus: $('c-cpus').value.trim(), memory_gb: $('c-mem').value.trim(),
    tiered_gb: $('c-ssd').value.trim(), password: $('c-pw').value, snapshot_cron: $('c-cron').value.trim(), snapshot_gb: $('c-snap-gb').value.trim(), evict_seconds: $('c-evict').value.trim(),
    pod_policy: $('c-policy').value, service_type: $('c-service').value, pull_policy: $('c-pull').value,
    ha_preset: $('c-ha').checked };
}

function formChanged() {
  const n = parseInt($('c-instances').value, 10);
  $('c-hint').textContent = n >= 1 ? `(1 master + ${n - 1} replica${n === 2 ? '' : 's'})` : '';
  $('c-go').disabled = previewed !== JSON.stringify(createForm());
}

async function previewCreate() {
  const body = createForm();
  $('c-result').hidden = true;
  $('c-error').textContent = 'Validating against the cluster…';
  const d = await api('POST', '/api/k8s/preview', body);
  $('c-error').textContent = d.error || '';
  $('c-yaml').textContent = d.yaml;
  $('c-yaml').hidden = !d.yaml;
  previewed = d.ok ? JSON.stringify(body) : null;
  formChanged();
}

async function createInstance() {
  $('c-go').disabled = true;
  const d = await api('POST', '/api/k8s/create', createForm());
  previewed = null;
  if (!d.ok) { $('c-error').textContent = d.error; return; }
  $('c-error').textContent = '';
  $('c-yaml').hidden = true;
  $('c-create').open = false;
  $('c-result').textContent = d.output;
  $('c-result').hidden = false;
  refresh();
}

$('c-form').addEventListener('input', formChanged);
$('c-form').addEventListener('change', formChanged);

let nhcPreviewed = null;  // form JSON that last previewed cleanly
let nhcEditing = null;  // panel row of the NodeHealthCheck being edited

function nhcForm() {
  let template = null;
  try { template = JSON.parse($('n-template').value); } catch (e) {}
  return { context: $('n-context').value, name: $('n-name').value.trim(), selector: $('n-selector').value.trim(),
    min_healthy: $('n-min').value.trim(), template, unhealthy_seconds: $('n-seconds').value.trim(),
    resource_version: nhcEditing ? nhcEditing.resource_version : null };
}

function setEditing(row) {
  const was = nhcEditing;
  nhcEditing = row;
  $('n-title').textContent = row ? `Edit NodeHealthCheck ${row.name}` : '＋ NodeHealthCheck';
  $('n-go').textContent = row ? 'Save' : 'Create';
  $('n-name').readOnly = $('n-context').disabled = !!row;
  if (!row && was) { $('n-name').value = 'dragonfly-nodes'; $('n-min').value = '51%'; $('n-seconds').value = '300'; }
  $('n-yaml').hidden = true;
  $('n-error').textContent = '';
  nhcPreviewed = null;
}

function nhcRow(where) {
  const r = lastData.find(s => s.context === where.context)?.remediation;
  return r && r.nhcs.find(n => n.name === where.name);
}

function editNhc(where) {
  const row = nhcRow(where);
  if (!row) return;
  setEditing(row);
  $('n-name').value = row.name;
  openNhc(where.context);
}

async function deleteNhc(where) {
  const typed = prompt(`Delete NodeHealthCheck ${where.name}? Nodes it covers stop being remediated. Type ${where.name} to confirm.`);
  if (typed === null) return;
  const d = await api('POST', '/api/k8s/nhc/delete', { ...where, confirm: typed });
  if (!d.ok) return alert(d.error);
  if (nhcEditing && nhcEditing.name === where.name) $('n-create').open = false;
  refresh();
}

function nhcChanged() {
  $('n-go').disabled = nhcPreviewed !== JSON.stringify(nhcForm());
}

async function nhcContext() {
  const context = $('n-context').value;
  const hosts = [...new Set(lastData.filter(s => s.context === context)
    .flatMap(s => s.instances.flatMap(i => i.pods.map(p => p.node))).filter(Boolean))].sort();
  const f = nhcEditing && nhcEditing.form;
  $('n-selector').value = f ? f.selector : hosts.length ? `kubernetes.io/hostname in (${hosts.join(',')})` : '';
  if (f) { $('n-min').value = f.min_healthy; $('n-seconds').value = f.unhealthy_seconds ?? ''; }
  $('n-template').innerHTML = '<option value="">Loading…</option>';
  const d = await api('GET', '/api/k8s/nhc/templates?' + new URLSearchParams({ context }));
  $('n-template').innerHTML = d.templates.length
    ? d.templates.map(t => `<option value="${escHtml(JSON.stringify(t))}">${escHtml(`${t.kind} ${t.namespace}/${t.name}`)}</option>`).join('')
    : '<option value="">No remediation templates found</option>';
  const t = f && f.template;
  if (t) $('n-template').value = [...$('n-template').options].find(o => {
    try { const v = JSON.parse(o.value); return v.kind === t.kind && v.namespace === t.namespace && v.name === t.name; } catch (e) { return false; }
  })?.value ?? $('n-template').value;
  $('n-error').textContent = d.ok ? (d.templates.length ? '' : 'No remediation templates found. Install Self Node Remediation or Fence Agents Remediation first.') : d.error;
  nhcChanged();
}

let nhcAt = null;  // context whose panel holds the NHC form

function placeNhc(context) {
  nhcAt = context;
  const slot = [...document.querySelectorAll('.nhc-slot')].find(s => s.dataset.context === context);
  (slot || $('n-home')).append($('n-create'), $('n-result'));
}

let mAt = null;  // context whose panel holds the install box

function placeMedik8s(context) {
  mAt = context;
  const slot = [...document.querySelectorAll('.nhc-slot')].find(s => s.dataset.context === context);
  $('m-box').hidden = !slot;
  (slot || $('n-home')).append($('m-box'));
}

async function openMedik8s(context) {
  placeMedik8s(context);
  $('m-go').disabled = true;
  $('m-yaml').textContent = '';
  $('m-error').textContent = 'Reading the OLM catalog…';
  const d = await api('POST', '/api/k8s/medik8s/preview', { context });
  $('m-yaml').textContent = d.yaml || '';
  $('m-error').textContent = d.error || '';
  $('m-go').disabled = !d.ok;
}

async function installMedik8s() {
  if (!confirm(`Install the medik8s operators in ${mAt}? Self Node Remediation reboots nodes it finds unhealthy.`)) return;
  $('m-go').disabled = true;
  $('m-error').textContent = 'Installing…';
  const d = await api('POST', '/api/k8s/medik8s/install', { context: mAt });
  if (d.ok) placeMedik8s(null);
  else $('m-error').textContent = d.error;
}

function openNhc(context) {
  $('n-context').value = context;
  placeNhc(context);
  if ($('n-create').open) nhcContext();
  else $('n-create').open = true;  // its toggle runs nhcContext
  $('n-create').scrollIntoView({ block: 'nearest' });
}

async function previewNhc() {
  const body = nhcForm();
  $('n-result').hidden = true;
  $('n-error').textContent = 'Validating against the cluster…';
  const d = await api('POST', '/api/k8s/nhc/preview', body);
  $('n-error').textContent = d.error || '';
  $('n-yaml').textContent = d.yaml;
  $('n-yaml').hidden = !d.yaml;
  nhcPreviewed = d.ok ? JSON.stringify(body) : null;
  nhcChanged();
}

async function createNhc() {
  $('n-go').disabled = true;
  const d = await api('POST', nhcEditing ? '/api/k8s/nhc/update' : '/api/k8s/nhc/create', nhcForm());
  nhcPreviewed = null;
  if (!d.ok) { $('n-error').textContent = d.error; return; }
  $('n-error').textContent = '';
  $('n-yaml').hidden = true;
  $('n-create').open = false;
  $('n-result').textContent = d.output;
  $('n-result').hidden = false;
  refresh();
}

$('n-form').addEventListener('input', nhcChanged);
$('n-form').addEventListener('change', nhcChanged);

async function removeScope(context, namespace) {
  await api('POST', '/api/k8s/scopes/remove', { context, namespace });
  refresh();
}

loadContexts();
formChanged();
refresh();
setInterval(refresh, 5000);
</script>
</body>
</html>"""


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--bottle_listen_port", type=int, default=8080)
    args = parser.parse_args()
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))  # so atexit stops the port-forwards
    threading.Thread(target=poll_nodes, daemon=True).start()
    threading.Thread(target=k8s_loop, daemon=True).start()
    run(app, host="localhost", port=args.bottle_listen_port, debug=True)
