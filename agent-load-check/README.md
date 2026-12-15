# Agent load check

The agent load check runs an agent workflow, counts every command the agent sends to
its Redis, Valkey, or Dragonfly store, and writes a report. It's the tool behind the
call to action in Dragonfly's white paper "Breaking down the AI agent harness." Run
the default agent to reproduce the paper's kind of figures, then swap in your own
agent and get the same report.

## What it measures

- **Store operations per task**, split into reads and writes, by command, and by key prefix.
- **Operations before the first model call:** the context-building work an agent
  does before it can ask the model anything.
- **Model calls and tokens per task.**
- **New memory per task**, from Dragonfly's own `INFO memory`.
- **Idle polling:** what the agent sends with no task running.
- **Store latency**, and how much the measuring proxy adds to it.
- **A projection** of operations per second and memory for any number of agents. It's
  arithmetic on the measured figures, and the report labels it as a model.

## Run the default agent

You need Docker (with Compose 2.17 or later) and an Anthropic API key.

1. Copy `.env.example` to `.env` and set `LLM_API_KEY`. The file is gitignored, and
   the key reaches only the agent container, at run time.
2. Run, from this folder:

   ```bash
   docker compose up --build --exit-code-from metrics
   ```

3. Open `runs/<timestamp>/report.html`.

The default agent is the conversational agent from
[DADS](https://github.com/dragonflydb/dragonfly-examples/tree/b30fa930c09340e41aaf4f8447d6e7ce1a2e8148/dads-dragonfly-agentic-data-service), in
`dragonflydb/dragonfly-examples`. Compose builds it from a pinned commit of that repo. The
Dockerfile makes one change: it lets the model choose whether to call a tool on the first
round, because Claude models reject a forced tool call. To test changes to the agent, point
`HARNESS_CONTEXT` at a local checkout:
`HARNESS_CONTEXT=/path/to/dads-dragonfly-agentic-data-service docker compose up --build --exit-code-from metrics`.

To reproduce the figures in the white paper, follow [`REPRODUCE.md`](REPRODUCE.md).

The first run loads the default agent's demo data: 10,261 music instrument reviews
and their embeddings, computed on CPU inside the container. That step takes more than
an hour; on an Apple M5 laptop, 9,216 of the 10,261 had embeddings after 60 minutes.
Dragonfly keeps the data in the `load-check_dragonfly-data` volume, so later runs
start in seconds and finish in about three minutes. If the first load is interrupted,
the next start loads again from the beginning. Each later run clears the agent's own state from earlier
runs (users, sessions, checkpoints, logs) and keeps the reviews, so every run starts
from a fresh deployment. To start over completely, run `docker compose down -v`.

A default run makes about 24 model calls: one warm-up task, one task with one agent,
and ten tasks with ten agents, at about two calls each.

## How it works

Three services run from `docker-compose.yml`:

| Service | What it does |
|---|---|
| `dragonfly` | Dragonfly `v2.2.0` (it reports `df-v2.2.0`), with 4 threads. |
| `metrics` | The store proxy, the model proxy, the runner, and the report (`metrics/`). |
| `agent` | The agent under test. The default is the harness's conversational agent, built by `agents/default/`. |

The agent's `REDIS_URL` points at the **store proxy** (`metrics:6379`), which forwards
every byte to Dragonfly unchanged. A copy of each stream goes through a RESP2/RESP3
parser that logs each command: its time, connection, client name, command, first key,
read or write, and the time Dragonfly took to answer. Read or write comes from
Dragonfly's own `COMMAND` flags, read from the running server, with `FT.*` queries
counted as reads.

The agent's model base URL points at the **model proxy** (`metrics:8080`), which
forwards to the real API, streams the response back as it arrives, and logs each
call's start, end, and token counts. It never logs headers or bodies, so keys stay
out of the run files.

The **runner** reads `tasks.yaml`. It times a run of round trips direct to Dragonfly
and through the proxy, runs a warm-up task, measures a 60-second idle window, and then
runs each concurrency level: N simulated agents start the task list together. Before
and after each window it reads `INFO commandstats`, `memory`, `keyspace`, and `stats`
over its own connection straight to Dragonfly, not through the proxy.

### Per-task figures and background polling

Many agents poll the store on timers whether or not a task is running. `prefix-map.yaml`
marks those commands `background: true`, and per-task figures leave them out. For the
default agent, they're the request-queue workers' and auditor's `XREADGROUP`,
`XGROUP`, and `SMEMBERS` and the scheduler's `EVAL`. The idle section of the report
shows that load on its own. As a cross-check, the report also gives every command in
the window minus the idle rate, divided by tasks.

### Checking the proxy's count

For every window, the report compares the proxy's command count with the change in
Dragonfly's `INFO commandstats`, minus the runner's one `INFO` call inside the window.
They should match within a few commands. Known reasons they differ:

- Dragonfly counts commands a Lua script runs. The proxy sees only the `EVAL`.
- A blocking command that started before the window and finished inside it is counted
  by the proxy when it was sent, and by Dragonfly when it ran.

## Read the report

- **Per task** is the headline table, one row per concurrency level. "Ops before first
  model call" appears only for the one-agent run, because tasks that overlap can't be
  told apart.
- **Commands and components** break each run down by command and by key prefix.
  Background rows are tagged.
- **Idle polling** is the agent's load with no task running, in operations per second.
- **Store latency** gives Dragonfly's round trip as the proxy saw it, and the bench
  of round trips direct to Dragonfly and through the proxy.
- **Count check** compares the proxy with Dragonfly's own counters.
- **Projection** multiplies the largest run's per-task figures by the agent count,
  task interval, and retention you enter, and marks where the result crosses 1 million
  operations per second or 1 TB.

Every figure comes from files in the run folder: `store.jsonl`, `model.jsonl`,
`bench.json`, `dragonfly.json`, and one folder per window with its `INFO` snapshots,
`window.json`, and `tasks.json`. `report.json` holds every number the HTML shows, and
`python metrics/report.py runs/<timestamp>` rebuilds both from the raw files.

## Swap in your own agent

See [`agents/template/README.md`](agents/template/README.md). In short, your agent must
read `REDIS_URL`, read a model base URL, and take a task over HTTP or as a command.
Replace the `agent` service in `docker-compose.yml`, write your own `tasks.yaml`, and
optionally map your key prefixes in `prefix-map.yaml`.

## Limits

- **TLS and cluster mode are out of scope.** The store proxy speaks plain TCP to a
  single Dragonfly node. It doesn't terminate TLS or follow `MOVED`/`ASK` redirects.
  It also doesn't support `CLIENT REPLY OFF|SKIP` or RESP3 streamed strings.
- **Counting at the wire differs from counting in the client.** The proxy sees
  everything the client library sends, including `HELLO`, `CLIENT SETINFO`, `PING`,
  `MULTI`, and `EXEC`, which a client-side wrapper may not.
- **The projection is a model.** It assumes per-task work stays constant as agents
  increase, which the white paper's own 10-agent run showed it doesn't quite do.
- **Latency is measured inside Docker on one machine.** It shows relative cost, not
  production latency.

## License

This project is licensed under the Apache License 2.0. See [`LICENSE`](LICENSE).
