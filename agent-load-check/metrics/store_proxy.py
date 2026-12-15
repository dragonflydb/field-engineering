"""Store proxy: a transparent TCP proxy for the Redis protocol that logs each command.

The agent connects here instead of to Dragonfly. Bytes are forwarded unchanged in
both directions. A copy of each stream goes through a RESP parser on the side, and
every command produces one JSON line with:

  ts        when the proxy forwarded the command (epoch seconds)
  conn      proxy connection id
  client    client name, from CLIENT SETNAME or HELLO ... SETNAME
  cmd, sub  command name, and subcommand for container commands (CLIENT, XGROUP, ...)
  key       first key, from Dragonfly's COMMAND key positions plus special cases
  kind      read, write, or other, from Dragonfly's COMMAND flags
  blocking  true for commands Dragonfly flags as blocking (BLPOP, XREADGROUP, ...)
  lat_ms    time from forwarding the command to the reply arriving from Dragonfly
  err       true if Dragonfly replied with an error

Replies are matched to commands in order, which is how the protocol works for
pipelining, MULTI/EXEC (each queued command gets +QUEUED), and blocking commands.
Pub/sub messages (RESP2 "message"/"pmessage"/"smessage" arrays in subscribed mode,
and RESP3 push frames) are not replies and are counted separately.

Out of scope: TLS, cluster redirects (MOVED/ASK), CLIENT REPLY OFF|SKIP, and
RESP3 streamed strings and aggregates. See README.md.
"""

import asyncio
import collections
import itertools
import json
import time

# Dragonfly flags FT.* query commands as neither readonly nor write. They only read
# data, so they count as reads.
KIND_OVERRIDES = {c: "read" for c in (
    "FT.SEARCH", "FT.HYBRID", "FT.AGGREGATE", "FT.INFO", "FT._LIST", "FT.TAGVALS",
    "FT.PROFILE", "FT.EXPLAIN")}
CONTAINERS = {"CLIENT", "XGROUP", "XINFO", "CONFIG", "COMMAND", "ACL", "MEMORY", "SCRIPT",
              "CLUSTER", "DEBUG", "FUNCTION", "OBJECT", "PUBSUB", "SLOWLOG", "LATENCY"}
SUBSCRIBE = {"SUBSCRIBE", "PSUBSCRIBE", "SSUBSCRIBE"}
UNSUBSCRIBE = {"UNSUBSCRIBE", "PUNSUBSCRIBE", "SUNSUBSCRIBE"}
PUSH_KINDS = {b"message", b"pmessage", b"smessage"}


class Incomplete(Exception):
    pass


def _line(buf, pos):
    end = buf.find(b"\r\n", pos)
    if end < 0:
        raise Incomplete
    return bytes(buf[pos:end]), end + 2


def parse_reply(buf, pos):
    """Parse one RESP2/RESP3 value at buf[pos:]. Returns (value, newpos, is_push).
    Bulk payloads longer than 64 bytes are returned as None; only short strings
    are needed (pub/sub frame names). Raises Incomplete if more bytes are needed."""
    if pos >= len(buf):
        raise Incomplete
    t = buf[pos:pos + 1]
    line, pos = _line(buf, pos + 1)
    if t in (b"+", b"-", b":", b",", b"(", b"#", b"_"):
        return (("ERR", line) if t == b"-" else line), pos, False
    if t in (b"$", b"=", b"!"):
        n = int(line)
        if n < 0:
            return None, pos, False
        if len(buf) < pos + n + 2:
            raise Incomplete
        v = bytes(buf[pos:pos + n]) if n <= 64 else None
        return (("ERR", v) if t == b"!" else v), pos + n + 2, False
    if t in (b"*", b"~", b">", b"%", b"|"):
        n = int(line)
        if n < 0:
            return None, pos, False
        count = n * 2 if t in (b"%", b"|") else n
        items = []
        for _ in range(count):
            v, pos, _ = parse_reply(buf, pos)
            items.append(v)
        if t == b"|":  # attribute: metadata, then the real reply follows
            return parse_reply(buf, pos)
        return items, pos, t == b">"
    raise ValueError(f"unknown RESP type {t!r}")


def parse_command(buf, pos):
    """Parse one client command (RESP array of bulk strings, or inline). Returns
    (args, newpos) with args as a list of bytes."""
    if pos >= len(buf):
        raise Incomplete
    if buf[pos:pos + 1] != b"*":
        line, pos = _line(buf, pos)
        return line.split(), pos
    line, pos = _line(buf, pos + 1)
    n = int(line)
    args = []
    for _ in range(max(n, 0)):
        if buf[pos:pos + 1] != b"$":
            if pos >= len(buf):
                raise Incomplete
            raise ValueError("expected bulk string in command")
        line, pos = _line(buf, pos + 1)
        ln = int(line)
        if len(buf) < pos + ln + 2:
            raise Incomplete
        args.append(bytes(buf[pos:pos + ln]))
        pos += ln + 2
    return args, pos


class CommandTable:
    """Read/write flags and key positions, from Dragonfly's own COMMAND reply."""

    def __init__(self, command_reply):
        self.info = {}
        for row in command_reply or []:
            if not isinstance(row, list) or len(row) < 6:
                continue
            name = row[0].decode().upper() if isinstance(row[0], bytes) else str(row[0]).upper()
            flags = {f.decode() if isinstance(f, bytes) else str(f) for f in (row[2] or [])}
            self.info[name] = {"flags": sorted(flags), "first_key": int(row[3])}

    def kind(self, cmd):
        if cmd in KIND_OVERRIDES:
            return KIND_OVERRIDES[cmd]
        flags = self.info.get(cmd, {}).get("flags", [])
        return "write" if "write" in flags else "read" if "readonly" in flags else "other"

    def blocking(self, cmd):
        return "blocking" in self.info.get(cmd, {}).get("flags", [])

    def first_key(self, cmd, args):
        try:
            if cmd in ("EVAL", "EVALSHA", "EVAL_RO", "EVALSHA_RO", "FCALL", "FCALL_RO"):
                return args[3] if int(args[2]) > 0 else b""
            if cmd in ("XREAD", "XREADGROUP"):
                up = [a.upper() for a in args]
                return args[up.index(b"STREAMS") + 1]
            if cmd.startswith("FT."):
                return args[1] if len(args) > 1 and cmd != "FT._LIST" else b""
            if cmd in CONTAINERS:
                return args[2] if cmd in ("XGROUP", "XINFO", "MEMORY", "OBJECT") and len(args) > 2 else b""
            pos = self.info.get(cmd, {}).get("first_key", 1 if len(args) > 1 else 0)
            return args[pos] if 0 < pos < len(args) else b""
        except (ValueError, IndexError):
            return b""


class Pending:
    __slots__ = ("rec", "t0", "expect")

    def __init__(self, rec, t0, expect=1):
        self.rec, self.t0, self.expect = rec, t0, expect


class StoreProxy:
    def __init__(self, listen_port, upstream_host, upstream_port, log_path, table):
        self.listen_port = listen_port
        self.up = (upstream_host, upstream_port)
        self.table = table
        self.log = open(log_path, "a", buffering=1 << 16)
        self.ids = itertools.count(1)
        self.counts = collections.Counter()
        self.push_messages = 0
        self.errors = []

    def emit(self, rec):
        self.log.write(json.dumps(rec, separators=(",", ":")) + "\n")
        self.counts[rec["cmd"]] += 1

    async def serve(self):
        srv = await asyncio.start_server(self._handle, "0.0.0.0", self.listen_port)
        asyncio.get_running_loop().create_task(self._flusher())
        return srv

    async def _flusher(self):
        while True:
            await asyncio.sleep(0.5)
            self.log.flush()

    async def _handle(self, c_reader, c_writer):
        conn = next(self.ids)
        state = {"client": "", "subscribed": 0, "pending": collections.deque()}
        try:
            u_reader, u_writer = await asyncio.open_connection(*self.up)
        except OSError as e:
            self.errors.append(f"conn {conn}: upstream connect failed: {e}")
            c_writer.close()
            return
        await asyncio.gather(self._client_to_store(conn, state, c_reader, u_writer),
                             self._store_to_client(conn, state, u_reader, c_writer),
                             return_exceptions=True)
        for p in state["pending"]:  # no reply before close (e.g. QUIT, a cut-off BLPOP)
            p.rec["lat_ms"] = None
            self.emit(p.rec)
        for w in (u_writer, c_writer):
            try:
                w.close()
            except Exception:
                pass

    async def _client_to_store(self, conn, state, reader, writer):
        buf, pos = bytearray(), 0
        try:
            while True:
                chunk = await reader.read(65536)
                if not chunk:
                    break
                t0 = time.time()
                writer.write(chunk)  # forward first, unchanged
                buf += chunk
                while True:
                    try:
                        args, newpos = parse_command(buf, pos)
                    except Incomplete:
                        break
                    except Exception as e:
                        self.errors.append(f"conn {conn}: client parse error: {e!r}")
                        buf, pos = bytearray(), 0
                        break
                    pos = newpos
                    if args:
                        self._on_command(conn, state, args, t0)
                if pos:
                    del buf[:pos]
                    pos = 0
                await writer.drain()
        finally:
            try:
                writer.write_eof()
            except Exception:
                pass

    def _on_command(self, conn, state, args, t0):
        cmd = args[0].decode(errors="replace").upper()
        sub = args[1].decode(errors="replace").upper() if cmd in CONTAINERS and len(args) > 1 else ""
        key = self.table.first_key(cmd, args)
        if cmd == "CLIENT" and sub == "SETNAME" and len(args) > 2:
            state["client"] = args[2].decode(errors="replace")
        if cmd == "HELLO":
            up = [a.upper() for a in args]
            if b"SETNAME" in up and up.index(b"SETNAME") + 1 < len(args):
                state["client"] = args[up.index(b"SETNAME") + 1].decode(errors="replace")
        rec = {"ts": round(t0, 6), "conn": conn, "client": state["client"], "cmd": cmd, "sub": sub,
               "key": key.decode(errors="replace")[:200], "kind": self.table.kind(cmd),
               "blocking": self.table.blocking(cmd)}
        expect = 1
        if cmd in SUBSCRIBE:
            expect = max(len(args) - 1, 1)
        elif cmd in UNSUBSCRIBE:
            expect = len(args) - 1 if len(args) > 1 else -1  # -1: until count reaches 0
        state["pending"].append(Pending(rec, t0, expect))

    async def _store_to_client(self, conn, state, reader, writer):
        buf, pos = bytearray(), 0
        try:
            while True:
                chunk = await reader.read(65536)
                if not chunk:
                    break
                t1 = time.time()
                writer.write(chunk)
                buf += chunk
                while True:
                    try:
                        val, newpos, is_push = parse_reply(buf, pos)
                    except Incomplete:
                        break
                    except Exception as e:
                        self.errors.append(f"conn {conn}: reply parse error: {e!r}")
                        buf, pos = bytearray(), 0
                        break
                    pos = newpos
                    self._on_reply(state, val, is_push, t1)
                if pos:
                    del buf[:pos]
                    pos = 0
                await writer.drain()
        finally:
            try:
                writer.close()
            except Exception:
                pass

    def _on_reply(self, state, val, is_push, t1):
        frame = val[0].lower() if isinstance(val, list) and val and isinstance(val[0], bytes) else b""
        head = state["pending"][0].rec["cmd"] if state["pending"] else ""
        # RESP3 sends (un)subscribe confirmations as push frames; they still
        # answer the pending SUBSCRIBE/UNSUBSCRIBE.
        confirms = frame.endswith(b"subscribe") and (head in SUBSCRIBE or head in UNSUBSCRIBE)
        if is_push and not confirms:
            self.push_messages += 1
            return
        if state["subscribed"] and frame in PUSH_KINDS:
            self.push_messages += 1
            return
        if not state["pending"]:
            return
        p = state["pending"][0]
        if p.rec.get("lat_ms") is None:
            p.rec["lat_ms"] = round((t1 - p.t0) * 1000, 3)
            p.rec["err"] = isinstance(val, tuple) and val[0] == "ERR"
        cmd = p.rec["cmd"]
        if cmd in SUBSCRIBE or cmd in UNSUBSCRIBE:
            # Each channel gets its own confirmation: [kind, channel, count].
            # Track channels, patterns, and shard channels separately so a bare
            # UNSUBSCRIBE expects one confirmation per channel it drops (or one
            # if there are none), not the PUNSUBSCRIBE replies behind it.
            subs = state.setdefault("subs", {"": set(), "P": set(), "S": set()})
            group = subs[cmd[0] if cmd[0] in "PS" else ""] if cmd in SUBSCRIBE else \
                subs[cmd[2] if cmd[2] in "PS" else ""]
            if p.expect == -1:
                p.expect = max(len(group), 1)
            if isinstance(val, list) and len(val) > 2:
                ch = val[1]
                (group.add if cmd in SUBSCRIBE else group.discard)(ch)
                try:
                    state["subscribed"] = int(val[2])
                except (TypeError, ValueError):
                    pass
            p.expect -= 1
            if p.expect > 0:
                return
        state["pending"].popleft()
        self.emit(p.rec)
