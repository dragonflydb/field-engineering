"""Build report.json and report.html from a run directory.

Usage (also called by main.py at the end of a run):
  python report.py runs/<timestamp>

Every number comes from files in the run directory:
  store.jsonl         one line per store command (store proxy)
  model.jsonl         one line per model call (model proxy)
  bench.json          proxy-overhead round trips
  dragonfly.json      Dragonfly version and COMMAND flags used for read/write
  <run>/window.json, <run>/tasks.json, <run>/{before,after}-info-*.txt
"""

import html
import json
import re
import statistics
import sys
from collections import Counter, defaultdict
from pathlib import Path

import yaml

MB = 1024 * 1024


def load_jsonl(p):
    out = []
    if p.exists():
        for line in p.read_text().splitlines():
            if line.strip():
                try:
                    out.append(json.loads(line))
                except ValueError:
                    pass
    return out


def info(p):
    d = {}
    for line in Path(p).read_text().splitlines():
        if ":" in line and not line.startswith("#"):
            k, v = line.split(":", 1)
            d[k.strip()] = v.strip()
    return d


def cmdstats(p):
    out = {}
    for k, v in info(p).items():
        if k.startswith("cmdstat_"):
            m = re.search(r"calls=(\d+)", v)
            out[k[8:].upper()] = int(m.group(1)) if m else 0
    return out


def keyspace(p):
    keys = expires = 0
    for m in re.finditer(r"keys=(\d+),expires=(\d+)", Path(p).read_text()):
        keys += int(m.group(1))
        expires += int(m.group(2))
    return keys, expires


def pct(vals, q):
    if not vals:
        return None
    vals = sorted(vals)
    return vals[min(len(vals) - 1, int(round(q * (len(vals) - 1))))]


class Prefixes:
    def __init__(self, path):
        doc = yaml.safe_load(Path(path).read_text()) if Path(path).exists() else {}
        self.rules = (doc or {}).get("rules") or []

    def classify(self, cmd, key):
        """(component, background?)"""
        for r in self.rules:
            p = r.get("prefix", "")
            hit = key == p if r.get("exact") else key.startswith(p)
            if hit and (not r.get("commands") or cmd in r["commands"]):
                return r["name"], bool(r.get("background"))
        if not key:
            return "(no key)", False
        return ":".join(key.split(":")[:2]) + ("" if ":" not in key else ":*"), False


def split_kinds(rows):
    c = Counter(e["kind"] for e in rows)
    return {"total": len(rows), "read": c["read"], "write": c["write"], "other": c["other"]}


def latency(rows):
    v = [e["lat_ms"] for e in rows if e.get("lat_ms") is not None and not e.get("blocking")]
    if not v:
        return None
    return {"n": len(v), "p50": round(pct(v, .5), 3), "p99": round(pct(v, .99), 3), "mean": round(statistics.mean(v), 3)}


def summarize(run_dir, name, store, model, pmap, idle_rate):
    d = run_dir / name
    w = json.loads((d / "window.json").read_text())
    tasks = json.loads((d / "tasks.json").read_text()) or []
    t0, t1 = w["t_start"], w["t_end"]
    ops = [e for e in store if t0 <= e["ts"] <= t1]
    for e in ops:
        e["component"], e["background"] = pmap.classify(e["cmd"], e.get("key", ""))
    fg = [e for e in ops if not e["background"]]
    bg = [e for e in ops if e["background"]]
    calls = [m for m in model if t0 <= m["t_start"] <= t1]
    n_tasks = len(tasks)
    window_s = t1 - t0

    by_comp = defaultdict(Counter)
    for e in ops:
        by_comp[(e["component"], e["background"])][e["kind"]] += 1

    # Ground truth: Dragonfly's own counters between the two commandstats reads.
    cb, ca = cmdstats(d / "before-info-commandstats.txt"), cmdstats(d / "after-info-commandstats.txt")
    delta = {k: ca.get(k, 0) - cb.get(k, 0) for k in set(ca) | set(cb)}
    delta = {k: v for k, v in delta.items() if v}
    runner_info = w.get("runner_info_calls_between_commandstats", 1)
    proxied = Counter(e["cmd"] for e in store if w["commandstats_before_ts"] <= e["ts"] <= w["commandstats_after_ts"])
    server_minus_runner = dict(delta)
    if server_minus_runner.get("INFO"):
        server_minus_runner["INFO"] -= min(runner_info, server_minus_runner["INFO"])
    diffs = {k: {"dragonfly": server_minus_runner.get(k, 0), "proxy": proxied.get(k, 0)}
             for k in sorted(set(server_minus_runner) | set(proxied))
             if server_minus_runner.get(k, 0) != proxied.get(k, 0)}

    mb, ma = info(d / "before-info-memory.txt"), info(d / "after-info-memory.txt")
    kb, ka = keyspace(d / "before-info-keyspace.txt"), keyspace(d / "after-info-keyspace.txt")
    mem_delta = int(ma.get("used_memory", 0)) - int(mb.get("used_memory", 0))

    s = {
        "run": name, "kind": w.get("kind"), "agents": w.get("agents"), "window_s": round(window_s, 3),
        "tasks": n_tasks, "tasks_ok": sum(1 for t in tasks if t.get("ok")),
        "task_errors": [t.get("error") for t in tasks if not t.get("ok")],
        "task_duration_s": {"p50": pct([t["duration_s"] for t in tasks], .5),
                            "max": max((t["duration_s"] for t in tasks), default=None)},
        "store_ops_all": split_kinds(ops),
        "store_ops_background": split_kinds(bg),
        "store_ops_per_task_work": split_kinds(fg),
        "by_command": dict(Counter(e["cmd"] for e in fg).most_common()),
        "by_command_background": dict(Counter(e["cmd"] for e in bg).most_common()),
        "by_component": [{"component": c, "background": b, "total": sum(k.values()), **dict(k)}
                         for (c, b), k in sorted(by_comp.items(), key=lambda x: -sum(x[1].values()))],
        "model": {"calls": len(calls), "errors": sum(1 for m in calls if m.get("status") != 200),
                  "input_tokens": sum(m.get("input_tokens", 0) for m in calls),
                  "output_tokens": sum(m.get("output_tokens", 0) for m in calls),
                  "latency_s": {"p50": pct([m["t_end"] - m["t_start"] for m in calls], .5)}},
        "store_latency_ms": {"all": latency(ops), "per_task_work": latency(fg),
                             "by_component": {c: latency([e for e in ops if e["component"] == c])
                                              for c in sorted({e["component"] for e in ops})}},
        "memory": {"used_memory_before": int(mb.get("used_memory", 0)), "used_memory_after": int(ma.get("used_memory", 0)),
                   "used_memory_delta": mem_delta, "keys_before": kb[0], "keys_after": ka[0],
                   "new_keys": ka[0] - kb[0], "new_keys_with_ttl": ka[1] - kb[1]},
        "count_check": {
            "dragonfly_commandstats_delta_total": sum(delta.values()),
            "runner_info_calls_in_window": runner_info,
            "dragonfly_minus_runner": sum(server_minus_runner.values()),
            "proxy_total_same_window": sum(proxied.values()),
            "gap": sum(server_minus_runner.values()) - sum(proxied.values()),
            "commands_that_differ": diffs,
        },
    }
    if n_tasks:
        per = lambda x: round(x / n_tasks, 1)
        s["per_task"] = {
            "store_ops": per(len(fg)), "reads": per(sum(e["kind"] == "read" for e in fg)),
            "writes": per(sum(e["kind"] == "write" for e in fg)),
            "write_share": round(sum(e["kind"] == "write" for e in fg) / len(fg), 3) if fg else None,
            "store_ops_including_background": per(len(ops)),
            "store_ops_minus_idle_rate": per(len(ops) - idle_rate * window_s) if idle_rate is not None else None,
            "model_calls": round(len(calls) / n_tasks, 2),
            "new_memory_bytes": round(mem_delta / n_tasks), "new_keys": per(ka[0] - kb[0]),
            "by_command": {k: per(v) for k, v in Counter(e["cmd"] for e in fg).most_common()},
        }
        # Operations before the first model call: attributable per task only when
        # one agent runs at a time, so tasks don't overlap.
        if w.get("agents") == 1:
            pre = []
            for t in tasks:
                first = min((m["t_start"] for m in calls if t["t_start"] <= m["t_start"] <= t["t_end"]), default=None)
                if first is not None:
                    rows = [e for e in fg if t["t_start"] <= e["ts"] < first]
                    pre.append(split_kinds(rows))
            if pre:
                s["per_task"]["ops_before_first_model_call"] = {
                    k: round(sum(p[k] for p in pre) / len(pre), 1) for k in ("total", "read", "write", "other")}
    return s


def build(run_dir):
    run_dir = Path(run_dir)
    store, model = load_jsonl(run_dir / "store.jsonl"), load_jsonl(run_dir / "model.jsonl")
    pmap = Prefixes(run_dir / "prefix-map.yaml")
    cfg = yaml.safe_load((run_dir / "tasks.yaml").read_text())
    manifest = json.loads((run_dir / "manifest.json").read_text()) if (run_dir / "manifest.json").exists() else {}
    dfly = json.loads((run_dir / "dragonfly.json").read_text()) if (run_dir / "dragonfly.json").exists() else {}
    bench = json.loads((run_dir / "bench.json").read_text()) if (run_dir / "bench.json").exists() else None
    runs = manifest.get("runs", [])

    idle = None
    idle_rate = None
    if "idle" in runs:
        idle = summarize(run_dir, "idle", store, model, pmap, None)
        idle_rate = idle["store_ops_all"]["total"] / idle["window_s"]
        idle["ops_per_s"] = round(idle_rate, 2)
        idle["ops_per_s_by_component"] = {c["component"]: round(c["total"] / idle["window_s"], 2) for c in idle["by_component"]}
    task_runs = [summarize(run_dir, r, store, model, pmap, idle_rate) for r in runs if r.startswith("c")]
    warmup = summarize(run_dir, "warmup", store, model, pmap, idle_rate) if "warmup" in runs else None

    basis = max((r for r in task_runs if r.get("per_task")), key=lambda r: r["agents"] or 0, default=None)
    proj = dict(cfg.get("projection") or {})
    if basis:
        proj.update({"ops_per_task": basis["per_task"]["store_ops"],
                     "bytes_per_task": basis["per_task"]["new_memory_bytes"],
                     "basis_run": basis["run"]})
    lat = None
    if task_runs and bench:
        r = task_runs[-1]
        lat = {"dragonfly_round_trip_seen_by_proxy_ms": r["store_latency_ms"]["all"],
               "proxy_added_ms_p50": bench["added_ms"],
               "note": "The proxy times each command from forwarding it to Dragonfly's reply, so its figures exclude the proxy hop. "
                       "The agent saw that plus the proxy's added round trip, measured in bench.json."}
    report = {
        "dragonfly": dfly.get("version"), "agent": cfg["agent"].get("base_url") or cfg["agent"].get("command"),
        "tasks": [t.get("name") for t in cfg["tasks"]], "concurrency": cfg.get("concurrency"),
        "model_calls_total": len(model), "idle": idle, "warmup": warmup, "runs": task_runs,
        "proxy_bench": bench, "store_latency": lat, "projection": proj,
        "failures": manifest.get("failures", []) + dfly.get("proxy_errors", []),
    }
    (run_dir / "report.json").write_text(json.dumps(report, indent=1))
    (run_dir / "report.html").write_text(render_html(report))
    return report


def render_html(r):
    def fmt(x, nd=1):
        if x is None:
            return "n/a"
        if isinstance(x, float):
            return f"{x:,.{nd}f}"
        return f"{x:,}" if isinstance(x, int) else html.escape(str(x))

    def table(head, rows):
        h = "".join(f"<th>{html.escape(c)}</th>" for c in head)
        b = "".join("<tr>" + "".join(f"<td>{c}</td>" for c in row) + "</tr>" for row in rows)
        return f"<table><thead><tr>{h}</tr></thead><tbody>{b}</tbody></table>"

    runs = r["runs"]
    parts = [f"<h1>Agent load check</h1><p class=meta>Dragonfly {fmt(r['dragonfly'])} &middot; agent "
             f"<code>{fmt(r['agent'])}</code> &middot; tasks: {fmt(', '.join(r['tasks']))} &middot; "
             f"{r['model_calls_total']} model calls in total</p>"]
    if r["failures"]:
        parts.append("<div class=warn><b>Failures recorded during this run:</b><ul>" +
                     "".join(f"<li>{html.escape(str(f))}</li>" for f in r["failures"]) + "</ul></div>")

    parts.append("<h2>Per task</h2><p>Per-task figures leave out background polling, which the agent does whether or "
                 "not a task runs (marked <code>background</code> in the prefix map). The idle section shows it.</p>")
    rows = []
    for x in runs:
        p = x.get("per_task") or {}
        pre = p.get("ops_before_first_model_call") or {}
        rows.append([x["run"], fmt(x["agents"]), f"{x['tasks_ok']} of {x['tasks']}", fmt(p.get("store_ops")),
                     f"{fmt(p.get('reads'))} / {fmt(p.get('writes'))}",
                     "n/a" if p.get("write_share") is None else f"{round(p['write_share'] * 100)}%",
                     fmt(pre.get("total")), fmt(p.get("model_calls"), 2),
                     "n/a" if p.get("new_memory_bytes") is None else f"{p['new_memory_bytes'] / 1024:,.1f} KB",
                     fmt(p.get("store_ops_minus_idle_rate")),
                     "n/a" if x["task_duration_s"]["p50"] is None else f"{x['task_duration_s']['p50']:.2f} s"])
    parts.append(table(["Run", "Agents", "Tasks ok", "Store ops per task", "Reads / writes", "Write share",
                        "Ops before first model call", "Model calls per task", "New memory per task",
                        "Cross-check: all ops minus idle rate", "Task time p50"], rows))

    for x in runs:
        p = x.get("per_task") or {}
        parts.append(f"<h2>Run {x['run']}: commands and components</h2><div class=two><div><h3>Commands per task</h3>" +
                     table(["Command", "Per task"], [[html.escape(k), fmt(v)] for k, v in p.get("by_command", {}).items()]) +
                     "</div><div><h3>Components by key prefix (whole run)</h3>" +
                     table(["Component", "Reads", "Writes", "Other", "Total"],
                           [[html.escape(c["component"]) + (" <span class=tag>background</span>" if c["background"] else ""),
                             fmt(c.get("read", 0)), fmt(c.get("write", 0)), fmt(c.get("other", 0)), fmt(c["total"])]
                            for c in x["by_component"]]) + "</div></div>")

    if r["idle"]:
        i = r["idle"]
        parts.append(f"<h2>Idle polling</h2><p>With no tasks for {fmt(i['window_s'], 0)} s, the agent sent "
                     f"{fmt(i['store_ops_all']['total'])} store commands: <b>{fmt(i['ops_per_s'], 1)} ops/s</b>.</p>" +
                     table(["Component", "Ops/s"], [[html.escape(k), fmt(v, 2)] for k, v in i["ops_per_s_by_component"].items()]))

    if r["store_latency"]:
        l, b = r["store_latency"], r["proxy_bench"]
        a = l["dragonfly_round_trip_seen_by_proxy_ms"] or {}
        parts.append("<h2>Store latency</h2><p>" + html.escape(l["note"]) + "</p>" +
                     table(["Measure", "p50 ms", "p99 ms"],
                           [["Dragonfly round trip, seen by the proxy, last run (non-blocking commands)", fmt(a.get("p50"), 3), fmt(a.get("p99"), 3)]] +
                           [[f"{k}: direct", fmt(b["direct"][k]["p50"], 3), fmt(b["direct"][k]["p99"], 3)] for k in b["direct"]] +
                           [[f"{k}: through the proxy", fmt(b["via_proxy"][k]["p50"], 3), fmt(b["via_proxy"][k]["p99"], 3)] for k in b["via_proxy"]]))

    rows = []
    for x in [r["idle"]] + runs if r["idle"] else runs:
        c = x["count_check"]
        diff = ", ".join(f"{k} {v['dragonfly']} vs {v['proxy']}" for k, v in c["commands_that_differ"].items()) or "none"
        rows.append([x["run"], fmt(c["dragonfly_minus_runner"]), fmt(c["proxy_total_same_window"]), fmt(c["gap"]), html.escape(diff)])
    parts.append("<h2>Count check against Dragonfly</h2><p>Dragonfly's <code>INFO commandstats</code> delta, minus the "
                 "runner's own INFO call, against the proxy's count for the same window.</p>" +
                 table(["Run", "Dragonfly", "Proxy", "Gap", "Commands that differ (Dragonfly vs proxy)"], rows))

    p = r["projection"]
    parts.append(f"""<h2>Projection</h2>
<p class=warn><b>This is a model, not a measurement.</b> It multiplies this run's per-task figures:
operations per second = agents &times; ops per task / seconds per task, and memory =
tasks per second &times; bytes per task &times; retention. Basis: run {fmt(p.get('basis_run'))}.</p>
<div class=inputs>
<label>Agents <input id=agents type=number value="{p.get('agents', 1000)}"></label>
<label>Seconds between tasks <input id=interval type=number value="{p.get('task_interval_s', 30)}"></label>
<label>Retention (days) <input id=retention type=number step=any value="{p.get('retention_days', 7)}"></label>
<label>Ops per task <input id=opt type=number step=any value="{p.get('ops_per_task', 0)}"></label>
<label>Bytes per task <input id=bpt type=number value="{p.get('bytes_per_task', 0)}"></label>
</div>
<p id=out></p><div id=ptable></div>
<script>
const $=id=>document.getElementById(id);
function human(n,u){{const s=[[1e12,'T'],[1e9,'G'],[1e6,'M'],[1e3,'K']];for(const[v,l]of s)if(n>=v)return (n/v).toFixed(1)+' '+l+u;return n.toFixed(0)+' '+u}}
function calc(){{
 const a=+$('agents').value,i=+$('interval').value,r=+$('retention').value*86400,o=+$('opt').value,b=+$('bpt').value;
 const ops=a*o/i, mem=(a/i)*b*r, aOps=1e6*i/o, aMem=1e12*i/(b*r);
 $('out').innerHTML=`<b>${{human(ops,'ops/s')}}</b> and <b>${{human(mem,'B')}}</b> of retained task data for ${{a.toLocaleString()}} agents. `+
  `Crosses 1 million ops/s at about ${{Math.ceil(aOps).toLocaleString()}} agents, and 1 TB (10^12 bytes) at about ${{isFinite(aMem)?Math.ceil(aMem).toLocaleString():'n/a'}} agents.`;
 let rows='';for(const n of [100,1000,10000,100000,1000000,10000000]){{const s=n*o/i,m=(n/i)*b*r;
  rows+=`<tr><td>${{n.toLocaleString()}}</td><td class="${{s>=1e6?'hot':''}}">${{human(s,'ops/s')}}${{s>=1e6?' (over 1M ops/s)':''}}</td><td class="${{m>=1e12?'hot':''}}">${{human(m,'B')}}${{m>=1e12?' (over 1 TB)':''}}</td></tr>`}}
 $('ptable').innerHTML='<table><thead><tr><th>Agents</th><th>Store ops/s</th><th>Retained memory</th></tr></thead><tbody>'+rows+'</tbody></table>';
}}
document.querySelectorAll('input').forEach(e=>e.addEventListener('input',calc));calc();
</script>
<h2>Send this report to Dragonfly</h2>
<p><a href="https://www.dragonflydb.io/LOAD-CHECK-LINK-PLACEHOLDER">Send this report to Dragonfly</a> (link placeholder).
Attach <code>report.json</code> from this run's folder.</p>""")

    css = """:root{--bg:#fff;--fg:#1a1a1a;--mute:#666;--line:#ddd;--warn:#fff4e0;--hot:#c0392b;--tag:#eef}
@media (prefers-color-scheme:dark){:root{--bg:#121212;--fg:#eee;--mute:#aaa;--line:#333;--warn:#3a2c12;--hot:#ff7b6b;--tag:#223}}
body{background:var(--bg);color:var(--fg);font:15px/1.5 system-ui,sans-serif;max-width:1100px;margin:0 auto;padding:16px}
table{border-collapse:collapse;width:100%;margin:8px 0 20px;font-size:14px}th,td{border-bottom:1px solid var(--line);padding:5px 8px;text-align:left}
th{font-weight:600}.meta{color:var(--mute)}.warn{background:var(--warn);padding:10px 14px;border-radius:6px}
.hot{color:var(--hot);font-weight:600}.tag{background:var(--tag);font-size:12px;padding:1px 6px;border-radius:4px}
.two{display:grid;grid-template-columns:1fr 1fr;gap:20px}@media(max-width:700px){.two{grid-template-columns:1fr}}
.inputs{display:flex;flex-wrap:wrap;gap:12px}.inputs input{width:120px}code{font-size:13px}"""
    return (f"<!doctype html><html><head><meta charset=utf-8><meta name=viewport content='width=device-width,initial-scale=1'>"
            f"<title>Agent load check</title><style>{css}</style></head><body>{''.join(parts)}</body></html>")


if __name__ == "__main__":
    rep = build(sys.argv[1])
    print(json.dumps({k: rep[k] for k in ("dragonfly", "model_calls_total", "failures")}))
