# Run the load check on your own agent

The load check measures any agent that meets three conditions. Your agent doesn't
need to be written in Python, use a particular framework, or know the load check exists.

## The contract

1. **It reads `REDIS_URL`** and sends all its Redis, Valkey, or Dragonfly traffic
   there. The load check sets it to `redis://metrics:6379`, the store proxy, which
   forwards every byte to Dragonfly and logs each command. Plain TCP only: the proxy
   doesn't terminate TLS or follow cluster redirects, so point a single-node client
   at it.
2. **It reads a model base URL** and sends its model calls there. The model proxy
   listens on `http://metrics:8080` and forwards each request, path included, to
   `MODEL_UPSTREAM` (default `https://api.anthropic.com`). Use the variable your
   SDK already reads, for example `OPENAI_BASE_URL=http://metrics:8080/v1` or
   `ANTHROPIC_BASE_URL=http://metrics:8080`. Your API key passes through untouched
   and is never logged.
3. **It accepts a task over HTTP or as a command, and returns when the task is
   done.** The runner times each task from request to answer, so the response, or
   the command's exit, must come after the work is finished.

## Swap it in

1. **Replace the `agent` service** in `docker-compose.yml`:

   ```yaml
   agent:
     image: your-org/your-agent:tag        # or build: {context: ..., dockerfile: ...}
     depends_on: [metrics]
     environment:
       REDIS_URL: redis://metrics:6379
       OPENAI_BASE_URL: http://metrics:8080/v1   # whatever your SDK reads
       OPENAI_API_KEY: ${OPENAI_API_KEY}
   ```

   If your model provider isn't Anthropic, set `MODEL_UPSTREAM` for the `metrics`
   service, for example `MODEL_UPSTREAM=https://api.openai.com docker compose up ...`.

2. **Write your own `tasks.yaml`.** Keep the file's shape and change the `agent` block
   and the `tasks` list.

   An agent with an HTTP endpoint:

   ```yaml
   agent:
     base_url: http://agent:8000
     ready: {method: GET, path: /health, status: [200], timeout_s: 600}
     setup: []                      # optional per-agent steps, e.g. create a user
     task:
       method: POST
       path: /run
       json: {prompt: "{task_input}", session: "{session_id}"}
       timeout_s: 900
       status: [200]
   tasks:
     - name: summarize-ticket
       input: Summarize ticket 4521 and draft a reply.
   ```

   An agent you run as a command. The runner runs it inside the agent container
   through the Docker Engine API, so uncomment the `docker.sock` volume on the
   `metrics` service, and keep the container alive (for example `command: sleep infinity`):

   ```yaml
   agent:
     service: agent                 # compose service to exec into
     command: ["python", "/app/run_task.py", "--session", "{session_id}", "{task_input}"]
   tasks:
     - name: summarize-ticket
       input: Summarize ticket 4521 and draft a reply.
   ```

   A task passes when the HTTP status is in `status` (and `json_ok` matches, if you
   set it), or when the command exits 0.

3. **Map your key prefixes (optional).** `prefix-map.yaml` names the default agent's
   keys. Replace its rules with your own, or delete them. Without rules, the report
   groups keys by their first two colon-separated segments (`myapp:session:*`). Mark
   timer-driven polling with `background: true` so per-task figures leave it out.

4. **Run it:** `docker compose up --build --exit-code-from metrics`, from the `agent-load-check` folder.

## What "per task" means for your agent

The runner starts N simulated agents at once for each level in `concurrency`, and
each one runs every task in `tasks`. Per-task figures are the run's totals divided
by the number of tasks. Each simulated agent gets its own `{agent_id}` and
`{session_id}`, so give each its own session or user if your agent supports that;
otherwise they share state, as real users of one deployment would.
