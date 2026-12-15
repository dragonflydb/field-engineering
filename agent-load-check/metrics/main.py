"""Entry point for the metrics service: store proxy, model proxy, runner, report.

Writes runs/<UTC timestamp>/ and exits when the report is written, which stops
`docker compose up --exit-code-from metrics`. Set LOADCHECK_MODE=proxy to run
only the two proxies (for driving an agent by hand).
"""

import asyncio
import json
import os
import shutil
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import yaml

import report
from model_proxy import ModelProxy
from runner import Resp, Runner, parse_info
from store_proxy import CommandTable, StoreProxy

DF_HOST = os.environ.get("DRAGONFLY_HOST", "dragonfly")
DF_PORT = int(os.environ.get("DRAGONFLY_PORT", "6379"))
STORE_PORT = int(os.environ.get("STORE_PROXY_PORT", "6379"))
MODEL_PORT = int(os.environ.get("MODEL_PROXY_PORT", "8080"))
UPSTREAM = os.environ.get("MODEL_UPSTREAM", "https://api.anthropic.com")
TASKS = Path(os.environ.get("TASKS_FILE", "/config/tasks.yaml"))
PREFIX_MAP = Path(os.environ.get("PREFIX_MAP_FILE", "/config/prefix-map.yaml"))
RUNS = Path(os.environ.get("RUNS_DIR", "/runs"))


def main():
    run_dir = RUNS / datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
    run_dir.mkdir(parents=True)
    shutil.copy(TASKS, run_dir / "tasks.yaml")
    if PREFIX_MAP.exists():
        shutil.copy(PREFIX_MAP, run_dir / "prefix-map.yaml")
    log_fh = open(run_dir / "runner.log", "a", buffering=1)

    def log(msg):
        line = f"{datetime.now(timezone.utc).isoformat(timespec='seconds')} {msg}"
        print(line, flush=True)
        log_fh.write(line + "\n")

    for _ in range(120):
        try:
            c = Resp(DF_HOST, DF_PORT, name="loadcheck-setup")
            break
        except OSError:
            time.sleep(1)
    else:
        sys.exit(f"Dragonfly at {DF_HOST}:{DF_PORT} not reachable")
    server = parse_info(c.call("INFO", "server"))
    table = CommandTable(c.raw_command_table())
    c.close()
    dfly = {"version": server.get("dragonfly_version"), "redis_version": server.get("redis_version"),
            "info_server": server, "command_flags": table.info}
    (run_dir / "dragonfly.json").write_text(json.dumps(dfly, indent=1))
    log(f"Dragonfly {dfly['version']} at {DF_HOST}:{DF_PORT}; run dir {run_dir}")

    async def amain():
        store = StoreProxy(STORE_PORT, DF_HOST, DF_PORT, run_dir / "store.jsonl", table)
        await store.serve()
        model = ModelProxy(MODEL_PORT, UPSTREAM, run_dir / "model.jsonl")
        await model.serve()
        log(f"store proxy :{STORE_PORT} -> {DF_HOST}:{DF_PORT}; model proxy :{MODEL_PORT} -> {UPSTREAM}")
        if os.environ.get("LOADCHECK_MODE") == "proxy":
            await asyncio.Event().wait()
        cfg = yaml.safe_load(TASKS.read_text())
        runner = Runner(cfg, run_dir, DF_HOST, DF_PORT, STORE_PORT, log)
        try:
            await asyncio.to_thread(runner.run_all)
        except Exception as e:
            runner.fail("runner", f"{type(e).__name__}: {e}")
            (run_dir / "manifest.json").write_text(json.dumps(runner.manifest, indent=1))
        await asyncio.sleep(1)
        await model.close()
        store.log.flush()
        dfly["proxy_errors"] = store.errors[:50]
        dfly["pubsub_push_messages"] = store.push_messages
        (run_dir / "dragonfly.json").write_text(json.dumps(dfly, indent=1))

    asyncio.run(amain())
    rep = report.build(run_dir)
    log(f"report: {run_dir / 'report.html'} ({rep['model_calls_total']} model calls, {len(rep['failures'])} failures)")


if __name__ == "__main__":
    main()
