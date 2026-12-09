#!/usr/bin/env bash
# Shared helpers for running redis-cli against either a local container (via
# docker/podman exec) or a directly-reachable connection string. Sourced by
# run-r2dfly.sh and populate-test-data.sh - not meant to be run directly.

source "$PROJECT_ROOT/scripts/toolbox-lib.sh"

redis_lib_pick_runtime() {
  if command -v docker >/dev/null 2>&1; then
    RUNTIME=docker
  elif command -v podman >/dev/null 2>&1; then
    RUNTIME=podman
  else
    echo "error: neither docker nor podman found on PATH" >&2
    return 1
  fi
}

# redis_lib_extract_host redis://[:password@]host:port[/db] -> host
# Handles comma-separated cluster-mode connection strings by taking the first node.
redis_lib_extract_host() {
  local s="$1"
  s="${s%%,*}"
  s="${s#*://}"
  s="${s#*@}"
  s="${s%%:*}"
  s="${s%%/*}"
  echo "$s"
}

# redis_lib_extract_port redis://[:password@]host:port[/db] -> port (default 6379 if omitted)
# Handles comma-separated cluster-mode connection strings by taking the first node.
redis_lib_extract_port() {
  local s="$1"
  s="${s%%,*}"
  s="${s#*://}"
  s="${s#*@}"
  s="${s%%/*}"
  if [[ "$s" == *:* ]]; then
    echo "${s#*:}"
  else
    echo "6379"
  fi
}

# redis_cli <container> <connection-string> <redis-cli args...>
# Tries `<runtime> exec -i <container> redis-cli ...` first; only falls back to
# `redis-cli` via the toolbox container (see toolbox-lib.sh) if the exec itself failed to
# reach the container (nonzero exit - e.g. no such container, not running - which is the
# normal case for any real remote/cloud instance rather than a local test container). A
# pre-check like `podman ps | grep` was tried first but proved flaky under many rapid calls
# (occasionally missing a container that was, in fact, running) - trying the real
# exec and only falling back on its actual failure is the reliable signal.
# Per-command Redis errors (e.g. unknown command) still exit 0 from redis-cli
# itself, so they pass through as text for the caller to inspect, not a fallback.
# Extra args are passed straight through to redis-cli (including none, for reading
# a batch of commands from stdin).
# The exec-failed warning is only printed once the toolbox fallback has ALSO been tried and
# failed - most invocations target a real remote/cloud instance, never a local container, so
# unconditionally warning about the exec attempt on every single call (there's no cheaper way
# to know in advance which one applies) would just be noise on the overwhelmingly common path
# where the fallback succeeds straight away.
redis_cli() {
  local container="$1" connstr="$2"; shift 2
  local port out rc=0
  # The server's own port inside its container: a cluster node or any server not on 6379 is
  # otherwise asked on the wrong port and always falls through to the toolbox.
  port="$(redis_lib_extract_port "$connstr")"
  # With no args, redis-cli reads commands from stdin and exits 0 even when it cannot connect
  # (e.g. a container published as -p 16379:6379, where 16379 is not its own port), so a failed
  # exec would swallow stdin and never reach the fallback. Require a PONG from the exec path first.
  if [[ $# -eq 0 && "$($RUNTIME exec "$container" redis-cli -p "$port" PING 2>&1 </dev/null | tr -d '\r')" != "PONG" ]]; then
    out="no PONG from redis-cli -p $port inside the container"
    rc=1
  else
    # The `|| rc=$?` is load-bearing under the callers' `set -e`: a bare `out=$(...)`
    # assignment propagates a failing command's exit status as its own, which would abort the
    # whole script right here instead of ever reaching the fallback below.
    out="$($RUNTIME exec -i "$container" redis-cli -p "$port" "$@" 2>&1)" || rc=$?
  fi
  if [[ $rc -eq 0 ]]; then
    printf '%s\n' "$out"
    return 0
  fi
  # redis-cli's -u only accepts a single URI - a cluster-mode connstr's comma-separated seed
  # list needs the same "take the first node" treatment as redis_lib_extract_host/port above,
  # or this fallback would pass an invalid -u value straight through.
  local fallback_connstr="${connstr%%,*}"
  local fallback_out fallback_rc=0
  # Only stdout is captured here (no 2>&1) - redis-cli's own client-side stderr chatter (e.g.
  # "Warning: Using a password with '-a' or '-u' ..." whenever a caller passes -u itself) must
  # stream straight to the terminal like normal, NOT get bundled into the value callers treat as
  # real command output. Getting this wrong doesn't just look noisy - cluster_lib_dbsize_sum
  # requires its captured DBSIZE to be a bare integer and silently treats anything else as 0, so
  # a stray warning line prepended to the real count broke cluster-mode key totals outright.
  fallback_out="$(toolbox_run redis-cli -u "$fallback_connstr" "$@")" || fallback_rc=$?
  if [[ $fallback_rc -eq 0 ]]; then
    printf '%s\n' "$fallback_out"
    return 0
  fi
  echo "warning: '$RUNTIME exec' into '$container' failed (exit $rc): $out - falling back to redis-cli via the toolbox container against $fallback_connstr" >&2
  echo "warning: toolbox fallback also failed (exit $fallback_rc) - see redis-cli's error above" >&2
  return "$fallback_rc"
}

# check_connection <label> <container> <connstr> - PINGs, retrying twice with backoff, and exits
# the script with redis-cli's own error if no attempt gets PONG. Retried because this exact check
# has failed against a healthy remote host and then succeeded moments later, unchanged.
check_connection() {
  local label="$1" container="$2" connstr="$3" reply attempt delay errfile
  errfile="$(mktemp)"
  for attempt in 1 2 3; do
    # `|| true` is load-bearing under set -e/pipefail: without it a connection failure aborts the
    # script right here, silently, before the deliberate "could not connect" error below runs.
    reply="$(redis_cli "$container" "$connstr" PING 2>"$errfile" | tr -d '\r')" || true
    if [[ "$reply" == "PONG" ]]; then
      rm -f "$errfile"
      echo "  $label: OK"
      return 0
    fi
    if [[ $attempt -lt 3 ]]; then
      delay=$((2 ** attempt))
      echo "  $label: attempt $attempt/3 failed, retrying in ${delay}s..." >&2
      sleep "$delay"
    fi
  done
  # An application-level rejection (bad AUTH, wrong user) is a successful exec that prints its
  # error to stdout, so $errfile stays empty and the final reply is the only diagnostic we have.
  if [[ ! -s "$errfile" && -n "$reply" ]]; then
    printf '%s\n' "$reply" >"$errfile"
  fi
  echo "error: could not connect to $label ($connstr)" >&2
  echo "  last error:" >&2
  sed 's/^/    /' "$errfile" >&2
  rm -f "$errfile"
  exit 1
}

# The six functions below are defined after redis_cli rather than next to the extract_host/
# extract_port string helpers above because they're all built on it - they query a live server.

# redis_lib_detect_product_kind <container> <connstr> -> "dragonfly:<version>", "valkey:<version>",
# "redis:<version>", or "unknown", read from INFO SERVER. Dragonfly reports a dragonfly_version
# field and Valkey a valkey_version one; both are checked BEFORE the plain redis_version field,
# because Valkey still reports a legacy-compat redis_version of its own (confirmed directly
# against real Redis 6/8, Redis Stack, Valkey and Dragonfly), so trying redis_version first would
# misreport Valkey as Redis. Used to label each side's product and to decide --dfly-to-dfly.
redis_lib_detect_product_kind() {
  local container="$1" connstr="$2" info version
  # `|| true`: without it, a connection blip's non-zero exit fails this assignment and aborts the
  # calling script under its set -e/pipefail, instead of degrading to the "unknown" default below.
  info="$(redis_cli "$container" "$connstr" INFO SERVER 2>/dev/null | tr -d '\r')" || true
  version="$(sed -n 's/^dragonfly_version://p' <<< "$info")"
  if [[ -n "$version" ]]; then
    echo "dragonfly:$version"; return 0
  fi
  version="$(sed -n 's/^valkey_version://p' <<< "$info")"
  if [[ -n "$version" ]]; then
    echo "valkey:$version"; return 0
  fi
  version="$(sed -n 's/^redis_version://p' <<< "$info")"
  if [[ -n "$version" ]]; then
    echo "redis:$version"; return 0
  fi
  echo "unknown"
}

# redis_lib_product_label <kind> -> display string for a redis_lib_detect_product_kind result,
# e.g. "dragonfly:1.34.1" -> "Dragonfly 1.34.1".
redis_lib_product_label() {
  local kind="$1"
  case "$kind" in
    dragonfly:*) echo "Dragonfly ${kind#dragonfly:}" ;;
    valkey:*)    echo "Valkey ${kind#valkey:}" ;;
    redis:*)     echo "Redis ${kind#redis:}" ;;
    *)           echo "unknown (could not read INFO SERVER)" ;;
  esac
}

# redis_lib_detect_capabilities <container> <connstr> -> space-separated subset of
# "json search topk bloom cms" that the server actually supports.
# COMMAND INFO <cmd> is the probe: a non-empty reply means the server recognizes the command, an
# empty one means it doesn't. That's product- and version-independent, so this never has to know
# whether a given side ships these as loadable modules (Redis Stack), built in (Redis 8,
# Dragonfly), or not at all (plain Redis 6) - confirmed directly against all four.
# A plain "name:probe-command" list rather than an associative array on purpose: this project has
# to keep working under macOS's stock bash 3.2 (which a restricted-PATH sudo still resolves to),
# and `declare -A` doesn't exist there.
redis_lib_detect_capabilities() {
  local container="$1" connstr="$2" pair name cmd reply caps=""
  for pair in "json:json.get" "search:ft.info" "topk:topk.info" "bloom:bf.exists" "cms:cms.info"; do
    name="${pair%%:*}"
    cmd="${pair#*:}"
    # `|| true`: see redis_lib_detect_product_kind above - an unreachable server degrades to "no
    # capabilities detected" rather than aborting the caller mid-probe.
    reply="$(redis_cli "$container" "$connstr" COMMAND INFO "$cmd" 2>/dev/null | tr -d '[:space:]')" || true
    [[ -n "$reply" ]] && caps="$caps $name"
  done
  echo "${caps# }"
}

# redis_lib_count_search_indexes <container> <connstr> <capabilities> -> how many search indexes
# that server has, or 0 if it has no search support at all.
# Only ever calls FT._LIST once <capabilities> (a redis_lib_detect_capabilities result) has already
# confirmed search support: on a server without it, redis-cli prints "ERR unknown command
# `FT._LIST`, with args beginning with:" to STDOUT, not stderr (command-reply errors always do in
# this project's non-interactive single-command invocation style), so an unconditional call would
# count that one error line as "1 index" on a server that can't do search at all. FT._LIST itself
# is cheap - it enumerates index names, it never scans the keyspace.
redis_lib_count_search_indexes() {
  local container="$1" connstr="$2" caps="$3" count
  if [[ " $caps " != *" search "* ]]; then
    echo 0
    return 0
  fi
  # `|| true` earns its place twice over here: grep -c exits 1 when it counts zero matches, and
  # redis_cli exits non-zero against an unreachable server - either would abort the caller.
  count="$(redis_cli "$container" "$connstr" FT._LIST 2>/dev/null | grep -c . || true)"
  count="$(tr -d '[:space:]' <<< "$count")"
  [[ "$count" =~ ^[0-9]+$ ]] || count=0
  echo "$count"
}

# redis_lib_check_keyspace_events <container> <connstr> -> returns 0 if the server publishes the
# keyspace notifications RedisKeyspaceEventConsumer needs, else echoes the server's current
# notify-keyspace-events value (empty string included - that's what a server with notifications off
# reports) and returns 1. CONFIG GET replies with two lines, the parameter name then its value, so
# the value is line 2.
# The test is "contains A AND contains E", which is exactly what that processor's @OnScheduled
# checks before it will start. Its own error message suggests a narrower class set ('K' or the
# individual g$lshzxet type classes, plus 'E') would do, but its code accepts nothing but a value
# holding both characters - matching the code rather than the message is deliberate, because a
# server configured from that message would pass this check and then fail to schedule.
redis_lib_check_keyspace_events() {
  local container="$1" connstr="$2" out value
  # `|| true`: an unreachable server here must fall through to the "value doesn't qualify" return
  # below (the caller reports it) rather than aborting the calling script under set -e/pipefail.
  out="$(redis_cli "$container" "$connstr" CONFIG GET notify-keyspace-events 2>/dev/null | tr -d '\r')" || true
  # Exit 2 when the reply carries no setting at all (CONFIG blocked or renamed, as on ElastiCache),
  # so callers can tell "unknown" apart from "known to be wrong".
  if [[ "$(sed -n '1p' <<< "$out")" != "notify-keyspace-events" ]]; then
    echo "$out"
    return 2
  fi
  value="$(sed -n '2p' <<< "$out")"
  if [[ "$value" == *A* && "$value" == *E* ]]; then
    return 0
  fi
  echo "$value"
  return 1
}

# redis_lib_warn_capability_gaps <source_caps> <target_caps> <dfly_to_dfly> <source_index_count>
# Warns (on stderr) about module/data types the source can hold that this migration can't
# actually land on the target. Which gap matters differs per type, because ModuleTypeHandler
# rebuilds each one differently (see docs/TUTORIAL.md's "Dragonfly-to-Dragonfly Optimizations"):
# JSON and TopK are reconstructed via JSON.*/TOPK.* commands against any target that has them, so
# the only gap is a target missing the command family outright. Bloom and CMS have no
# type-specific reconstruction path in that processor at all - they only ever move via the
# Dragonfly-to-Dragonfly DUMP/RESTORE fast path - so their gap is "this run isn't dfly-to-dfly",
# whatever the target's own BF.*/CMS.* support happens to look like. Search indexes are rebuilt
# with FT.CREATE, so what matters is whether the source actually holds any: an empty one has
# nothing to lose.
redis_lib_warn_capability_gaps() {
  local source_caps="$1" target_caps="$2" dfly_to_dfly="$3" index_count="$4" warned="false"
  if [[ " $source_caps " == *" json "* && " $target_caps " != *" json "* ]]; then
    echo "  warning: the source supports JSON (ReJSON-RL) keys but the target has no JSON.* commands - any JSON key found will fail to write and be routed to ModuleTypeHandler's 'failure' relationship" >&2
    warned="true"
  fi
  if [[ " $source_caps " == *" topk "* && " $target_caps " != *" topk "* ]]; then
    echo "  warning: the source supports TopK (TopK-TYPE) keys but the target has no TOPK.* commands - any TopK key found will fail to write and be routed to ModuleTypeHandler's 'failure' relationship" >&2
    warned="true"
  fi
  if [[ " $source_caps " == *" bloom "* && "$dfly_to_dfly" != "true" ]]; then
    echo "  warning: the source supports Bloom filter (MBbloom--) keys, but this tool can only migrate them via the Dragonfly-to-Dragonfly DUMP/RESTORE fast path (both sides Dragonfly, matching version), which this run is not using - any Bloom filter key found will fail to write and be routed to ModuleTypeHandler's 'failure' relationship" >&2
    warned="true"
  fi
  if [[ " $source_caps " == *" cms "* && "$dfly_to_dfly" != "true" ]]; then
    echo "  warning: the source supports Count-Min Sketch (CMSk-TYPE) keys, but this tool can only migrate them via the Dragonfly-to-Dragonfly DUMP/RESTORE fast path (both sides Dragonfly, matching version), which this run is not using - any CMS key found will fail to write and be routed to ModuleTypeHandler's 'failure' relationship" >&2
    warned="true"
  fi
  if [[ "$index_count" =~ ^[0-9]+$ && "$index_count" -gt 0 ]] && [[ " $target_caps " != *" search "* ]]; then
    echo "  warning: the source has $index_count search index(es) but the target has no FT.* commands - the indexed documents themselves still migrate, but SearchIndexRehydrator can't recreate those indexes with FT.CREATE on the target" >&2
    warned="true"
  fi
  if [[ "$warned" == "true" ]]; then
    echo "  note: the warnings above come from pre-flight command-support checks on each server, not from a scan of the actual keys - ignore any of them if the source doesn't really hold keys of that type" >&2
  fi
}

# The scan's key-type filter, shared by run-r2dfly.sh and headless-migration.sh. The NiFi flows
# match real Redis type strings, while --key-types and --disallow-key-types also take aliases.
# The default holds every type ModuleTypeHandler accounts for (util/ModuleCopy), so a key of each
# is copied or dead-lettered with its reason, never left out unreported; TopK joins through
# --topk-mode exact.
DEFAULT_KEY_TYPES="string,hash,set,zset,list,stream,ReJSON-RL,MBbloom--,MBbloomCF,CMSk-TYPE,TSDB-TYPE,TDIS-TYPE,graphdata,vectorset,array"

# --key-types accepts friendly/short aliases (case-insensitively) alongside the real Redis type
# strings the rest of this script and the NiFi flow actually match against - translate those
# here, once, so everything downstream (the TopK-TYPE/dfly-to-dfly auto-additions below, the
# processor property, the summary echo) only ever sees real type strings. Anything not in this
# table (e.g. MBbloom--, CMSk-TYPE, or a real type string already) passes through unchanged.
# The lone value "all" is a separate special case - not a per-token alias, since it replaces the
# whole list - expanding to DEFAULT_KEY_TYPES lets the existing topk-mode/dfly-to-dfly
# auto-addition logic below add TopK-TYPE/MBbloom--/CMSk-TYPE on top of it exactly as it already
# does for the plain default, instead of duplicating that conditional logic here.
normalize_key_types() {
  local input="$1" part lower
  local -a parts out=()
  if [[ "$(tr '[:upper:]' '[:lower:]' <<< "$input" | tr -d '[:space:]')" == "all" ]]; then
    echo "$DEFAULT_KEY_TYPES"
    return
  fi
  IFS=',' read -ra parts <<< "$input"
  for part in "${parts[@]}"; do
    lower="$(tr '[:upper:]' '[:lower:]' <<< "$part")"
    case "$lower" in
      json|rejson-rl) out+=("ReJSON-RL") ;;
      topk|topk-type) out+=("TopK-TYPE") ;;
      sortedset|zset) out+=("zset") ;;
      stream|streams) out+=("stream") ;;
      cuckoofilter|cf) out+=("MBbloomCF") ;;
      string|hash|list) out+=("$lower") ;;
      *) out+=("$part") ;;
    esac
  done
  local IFS=','
  echo "${out[*]}"
}

# redis_lib_resolve_key_types - resolves KEY_TYPES in place from KEY_TYPES, DISALLOW_KEY_TYPES,
# TOPK_MODE and DFLY_TO_DFLY; returns 1, with the reason on stderr, when nothing is left.
redis_lib_resolve_key_types() {
  KEY_TYPES="$(normalize_key_types "$KEY_TYPES")"

  # --topk-mode exact (the default) reconstructs TopK keys via RedisScanReader -> ModuleTypeHandler,
  # so it needs TopK-TYPE in the scan filter; off skips them, deliberately leaving TopK-TYPE out so
  # RedisScanReader/ModuleTypeHandler never touch the original key.
  if [[ "$TOPK_MODE" == "exact" ]]; then
    shopt -s nocasematch
    if [[ ",$KEY_TYPES," != *",TopK-TYPE,"* ]]; then
      KEY_TYPES="$KEY_TYPES,TopK-TYPE"
    fi
    shopt -u nocasematch
  fi

  # Bloom (MBbloom--), Cuckoo Filter (MBbloomCF), and CMS (CMSk-TYPE) have no reconstruction path
  # in ModuleTypeHandler other than --dfly-to-dfly's DUMP/RESTORE fast path, so they're only worth
  # including in the scan filter at all once that's enabled - otherwise RedisScanReader would just
  # skip them anyway. Cuckoo Filter support is itself version-gated on Dragonfly's side (confirmed
  # present in df-v1.40.2, absent in df-v1.39.0), same reasoning as Bloom/CMS otherwise - all three
  # verified directly with a real DUMP/RESTORE round-trip between two current Dragonfly instances.
  if [[ "$DFLY_TO_DFLY" == "true" ]]; then
    shopt -s nocasematch
    [[ ",$KEY_TYPES," == *",MBbloom--,"* ]] || KEY_TYPES="$KEY_TYPES,MBbloom--"
    [[ ",$KEY_TYPES," == *",MBbloomCF,"* ]] || KEY_TYPES="$KEY_TYPES,MBbloomCF"
    [[ ",$KEY_TYPES," == *",CMSk-TYPE,"* ]] || KEY_TYPES="$KEY_TYPES,CMSk-TYPE"
    shopt -u nocasematch
  fi

  # --disallow-key-types removes types from the fully-resolved KEY_TYPES (after the default
  # expansion above AND the topk-mode/dfly-to-dfly auto-additions), regardless of how a type ended
  # up there - it's a final subtraction, not just a filter on what --key-types itself listed. Runs
  # through the exact same alias table as --key-types (normalize_key_types) so "topk"/"json"/
  # "sortedset"/etc. mean the same thing on both flags. Applied before the BAD_TYPES validation
  # below so disallowing an unsupported type (e.g. --disallow-key-types cuckoofilter without
  # --dfly-to-dfly) removes it cleanly instead of tripping that check on a type the user just said
  # not to migrate. --disallow-key-types topk and --topk-mode off end up equivalent for TopK-TYPE -
  # both just keep it out of the scan filter.
  if [[ -n "$DISALLOW_KEY_TYPES" ]]; then
    DISALLOW_KEY_TYPES="$(normalize_key_types "$DISALLOW_KEY_TYPES")"
    IFS=',' read -ra _KT_KEEP <<< "$KEY_TYPES"
    IFS=',' read -ra _KT_DENY <<< "$DISALLOW_KEY_TYPES"
    _KT_OUT=()
    shopt -s nocasematch
    for _kt in "${_KT_KEEP[@]}"; do
      _kt_denied=false
      for _dt in "${_KT_DENY[@]}"; do
        [[ "$_kt" == "$_dt" ]] && { _kt_denied=true; break; }
      done
      [[ "$_kt_denied" == "true" ]] || _KT_OUT+=("$_kt")
    done
    shopt -u nocasematch
    # `${_KT_OUT[*]}` under this script's `set -u` throws "unbound variable" when _KT_OUT has zero
    # elements (every type got denied) - a real bash quirk with empty arrays, not something a
    # length check can be skipped for. Handled explicitly rather than expanding the array at all
    # in that case. `$(...)` runs in a subshell for the non-empty case, so the `IFS=','` used to
    # join with commas doesn't leak out and change word-splitting for the rest of this script -
    # unlike a bare `IFS=',' KEY_TYPES=...` prefix assignment with no command, which would set IFS
    # permanently in the current shell.
    if [[ ${#_KT_OUT[@]} -eq 0 ]]; then
      KEY_TYPES=""
    else
      KEY_TYPES="$(IFS=','; echo "${_KT_OUT[*]}")"
    fi
    unset _KT_KEEP _KT_DENY _KT_OUT _kt _kt_denied _dt
    if [[ -z "$KEY_TYPES" ]]; then
      echo "error: --disallow-key-types removed every type --key-types would otherwise have included - nothing left to migrate" >&2
      return 1
    fi
  fi
}
