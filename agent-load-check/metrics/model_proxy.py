"""Model proxy: an HTTP reverse proxy for OpenAI-compatible and Anthropic APIs.

The agent's model base URL points here (for example http://metrics:8080/v1/). Each
request is forwarded to MODEL_UPSTREAM with the same method, path, query, headers,
and body, and the response streams back as it arrives. One JSON line per call:

  t_start, t_end   epoch seconds when the request arrived and the response finished
  path, status     request path and upstream HTTP status
  stream           true for server-sent-event responses
  input_tokens, output_tokens   from the response's usage block, when present
                                (OpenAI prompt/completion_tokens, Anthropic
                                input/output_tokens, in JSON or in the SSE stream)

Headers and bodies are never logged, so API keys stay out of the run files.
The upstream is asked for an uncompressed response (Accept-Encoding: identity) so
the usage block can be read; the bytes the agent receives are the upstream's bytes.
"""

import json
import time

from aiohttp import ClientSession, ClientTimeout, web

HOP = {"connection", "keep-alive", "proxy-authenticate", "proxy-authorization", "te",
       "trailers", "transfer-encoding", "upgrade", "host", "content-length", "accept-encoding"}
USAGE_SCAN_LIMIT = 4 << 20  # bytes of response kept for usage parsing


def _usage(obj, acc):
    if not isinstance(obj, dict):
        return
    for holder in (obj, obj.get("message") if isinstance(obj.get("message"), dict) else None):
        u = holder.get("usage") if holder else None
        if isinstance(u, dict):
            for src, dst in (("prompt_tokens", "input_tokens"), ("input_tokens", "input_tokens"),
                             ("completion_tokens", "output_tokens"), ("output_tokens", "output_tokens")):
                if isinstance(u.get(src), int) and u[src] > 0:
                    acc[dst] = u[src]  # streams report running totals; keep the last


def parse_usage(body, is_stream):
    acc = {}
    try:
        if is_stream:
            for line in body.decode(errors="replace").splitlines():
                if line.startswith("data:"):
                    data = line[5:].strip()
                    if data and data != "[DONE]":
                        try:
                            _usage(json.loads(data), acc)
                        except ValueError:
                            pass
        else:
            _usage(json.loads(body), acc)
    except Exception:
        pass
    return acc


class ModelProxy:
    def __init__(self, port, upstream, log_path):
        self.port = port
        self.upstream = upstream.rstrip("/")
        self.log = open(log_path, "a", buffering=1)
        self.calls = 0

    async def serve(self):
        self.session = ClientSession(timeout=ClientTimeout(total=None, sock_read=900),
                                     auto_decompress=False)
        app = web.Application(client_max_size=64 << 20)
        app.router.add_route("*", "/{tail:.*}", self.handle)
        runner = web.AppRunner(app, access_log=None)
        await runner.setup()
        await web.TCPSite(runner, "0.0.0.0", self.port).start()
        return runner

    async def close(self):
        await self.session.close()

    async def handle(self, request):
        t_start = time.time()
        body = await request.read()
        headers = {k: v for k, v in request.headers.items() if k.lower() not in HOP}
        headers["Accept-Encoding"] = "identity"
        url = self.upstream + request.rel_url.path_qs
        rec = {"t_start": round(t_start, 6), "method": request.method, "path": request.path}
        try:
            async with self.session.request(request.method, url, headers=headers, data=body) as up:
                is_stream = "text/event-stream" in up.headers.get("Content-Type", "")
                resp = web.StreamResponse(status=up.status, headers={
                    k: v for k, v in up.headers.items() if k.lower() not in HOP})
                await resp.prepare(request)
                kept = bytearray()
                async for chunk in up.content.iter_any():
                    await resp.write(chunk)
                    if len(kept) < USAGE_SCAN_LIMIT:
                        kept += chunk
                await resp.write_eof()
                rec.update({"status": up.status, "stream": is_stream, **parse_usage(bytes(kept), is_stream)})
                return resp
        except Exception as e:
            rec.update({"status": None, "error": f"{type(e).__name__}: {e}"[:300]})
            raise
        finally:
            rec["t_end"] = round(time.time(), 6)
            self.calls += 1
            self.log.write(json.dumps(rec) + "\n")
