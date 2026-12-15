# Reproduce the white paper's figures

Dragonfly's white paper "Breaking down the AI agent harness" reports figures from one
run of this load check, made on 2026-12-15. This page shows how to make the same
run yourself and check your numbers against the paper's. The raw files from our run
aren't in this folder, because your run writes the same files: every figure in the paper
comes from a `report.json` that the load check builds from them.

The paper measured an earlier build of the agent than the public one this repo uses. On
2026-12-15 we ran the public build too. Its store operations matched the paper's for one
task, in total and by component, and its 10-agent average was 119.9 against 119.6.

## What the paper's run used

| Part | Version |
|---|---|
| Store | Dragonfly `v2.2.0` (`dragonfly_version:df-v2.2.0`), `--proactor_threads=4`, from `docker-compose.yml` |
| Agent | An earlier build of the conversational agent in [DADS](https://github.com/dragonflydb/dragonfly-examples/tree/b30fa930c09340e41aaf4f8447d6e7ce1a2e8148/dads-dragonfly-agentic-data-service). `docker-compose.yml` pins the public build |
| Agent settings | The `environment` block of the `agent` service in `docker-compose.yml` |
| Model | `claude-sonnet-5-5`, through Anthropic's OpenAI-compatible endpoint |
| Task | `top-five-products` in `tasks.yaml`: "Which five products have the most reviews, and what is the average overall rating for each?" |
| Data | Julian McAuley's Amazon reviews, Musical Instruments 5-core (10,261 reviews), shipped in the harness repo |
| Runs | One warm-up task, a 60-second idle window, one agent, then 10 agents at once |
| Machine | An Apple M5 MacBook (10 cores, 16 GB) with Docker given 10 CPUs and about 10 GB |

Keep `tasks.yaml`, `prefix-map.yaml`, and `docker-compose.yml` as they are. Any change
to them changes what's counted or how it's grouped.

## Run it

You need Docker with Compose 2.17 or later, and an Anthropic API key.

```bash
git clone https://github.com/dragonflydb/field-engineering.git
cd field-engineering/agent-load-check
cp .env.example .env        # then set LLM_API_KEY in .env
docker compose up --build --exit-code-from metrics
```

Open `runs/<timestamp>/report.html` when it finishes.

**Time.** The first run builds the agent from the harness repo and loads the demo data,
including an embedding for every review, computed on CPU. That takes more than an hour.
On our M5 laptop, 9,216 of the 10,261 reviews had embeddings after 60 minutes.
Dragonfly keeps the data in the `load-check_dragonfly-data` volume, so later runs start
in seconds and finish in about three minutes. If the first load is interrupted, the
next start loads again from the beginning.

**Cost.** A run makes about 24 model calls: the warm-up task, the one-agent task, and
10 tasks at 10 agents, at about two calls each.

**Fresh state.** Each run after the first clears the agent's own state from earlier
runs (users, sessions, checkpoints, and logs) and keeps the reviews, so every run starts
from a fresh deployment. `docker compose down -v` deletes everything, including the
demo data.

## Check your numbers

Each paper figure appears in your report. The "Expect" column says how close yours
should be, and why some figures move between runs.

| Paper figure | Our run | Where in your report | Expect |
|---|---|---|---|
| Store operations, one task | 110 | Per task, 1 agent | Within a few operations. The model's answer varies, and so does how long the reply wait (`BLPOP`) blocks. |
| Reads / writes / other, one task | 27 / 78 / 5 | Per task, 1 agent | Close to ours, for the same reasons. |
| Operations before the first model call | 72 (22 reads, 47 writes, 3 other) | Per task, 1 agent | Close to ours. |
| Model calls per task | 2 | Per task | The same, unless the model takes another tool round. |
| Checkpoint operations, one task | 47 (45 writes) | Run c1: commands and components | Close to ours. |
| New keys per task | 27, 21 with a TTL | Per task, 1 agent | The same. |
| New memory per task | 105,084 bytes (1 agent), 97,298 bytes (10 agents) | Per task | Close to ours. It depends on the length of the model's answer. |
| Store operations per task, 10 agents | 119.6 | Per task, 10 agents | Close to ours. Overlapping tasks open new pooled connections, and each one adds a `CLIENT SETINFO`. |
| Idle polling | 5.57 operations per second (362 commands in 65 seconds) | Idle polling | Close to ours. It comes from timers, not from the model. |
| Agents at 1 million operations per second, a task every 30 seconds | about 251,000 | Projection | It moves with your 10-agent per-task figure. It's arithmetic, not a measurement. |
| Median task time, 1 agent | 5.0 s | Per task | It depends on the model API's latency at the time of your run. |
| Median store round trip, 10 agents | 0.238 ms | Store latency | It depends on your machine and Docker's settings. |

Two checks tell you the run itself is sound:

- **Every task succeeded.** The Per task table shows 1 of 1 and 10 of 10. A failed task
  usually means a missing or invalid API key; see `runner.log` in the run folder.
- **The count check matches.** The Count check table compares the proxy's count with
  Dragonfly's own `INFO commandstats`. In our run the gaps were 4, 1, and 3 commands
  for the idle, 1-agent, and 10-agent windows. The README explains the two
  known causes: commands inside Lua scripts, and blocking commands at a window's edges.
  A gap much larger than that means something else is talking to Dragonfly.

## Rebuild the report from raw files

The run folder holds everything the report is built from: `store.jsonl` (one line per
store command), `model.jsonl` (one line per model call), `bench.json`, `dragonfly.json`,
and a folder per window with its `INFO` snapshots, `window.json`, and `tasks.json`. To
rebuild `report.json` and `report.html` from them, for example after editing
`prefix-map.yaml`:

```bash
python metrics/report.py runs/<timestamp>
```

## Then measure your own agent

Swap the `agent` service for your own image and write your own `tasks.yaml`. See
[`agents/template/README.md`](agents/template/README.md).
