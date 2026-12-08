#!/usr/bin/env bash
# Shared helpers for talking to the local NiFi dev container via its CLI/REST API.
# Sourced by deploy-to-nifi.sh and run-r2dfly.sh - not meant to be run directly.
#
# Callers must set CONTAINER_NAME before calling nifi_lib_init, and either
# NIFI_TOKEN, or both NIFI_USER and NIFI_PASS, for it to authenticate.

source "$PROJECT_ROOT/scripts/toolbox-lib.sh"

nifi_lib_pick_runtime() {
  if command -v docker >/dev/null 2>&1; then
    RUNTIME=docker
  elif command -v podman >/dev/null 2>&1; then
    RUNTIME=podman
  else
    echo "error: neither docker nor podman found on PATH" >&2
    return 1
  fi
}

# nifi_lib_check_disk_space [threshold-percent, default 75] - warns (does not abort) if the
# filesystem backing $RUNTIME's storage is at or above the given percent used. Checks the
# container runtime's own storage root (via `$RUNTIME info`), not blindly "/" - that's where
# NiFi's actual data (content/flowfile/provenance repositories, inside the container's own
# writable layer) and this project's build artifacts (pulled image layers, the Maven dependency
# cache volume) really accumulate - falling back to "/" if that lookup fails for any reason
# (e.g. an unsupported info format on some runtime version). Added after a real incident: a
# 7.6G test host filled completely from accumulated image layers/build cache/NiFi's own content
# repository across many repeated migration runs, which didn't just fail loudly - it silently
# corrupted NiFi's FlowFile repository (a failed swap-file write mid-run) before anyone noticed.
nifi_lib_check_disk_space() {
  local threshold="${1:-75}" storage_root df_fields used_pct avail_human
  storage_root="$("$RUNTIME" info --format '{{.Store.GraphRoot}}' 2>/dev/null || "$RUNTIME" info --format '{{.DockerRootDir}}' 2>/dev/null || true)"
  [[ -d "$storage_root" ]] || storage_root="/"
  # -Ph gives both the percent (unaffected by -h) and a human-readable avail size in one call,
  # so the warning branch below never needs a second df.
  df_fields="$(df -Ph "$storage_root" 2>/dev/null | awk 'NR==2 {gsub("%","",$5); print $5, $4}')"
  used_pct="${df_fields%% *}"
  avail_human="${df_fields#* }"
  [[ "$used_pct" =~ ^[0-9]+$ ]] || return 0
  if (( used_pct >= threshold )); then
    echo "warning: disk backing $RUNTIME's storage ($storage_root) is ${used_pct}% full (${avail_human:-?} free) - a migration run can fill the rest of it and corrupt NiFi's FlowFile repository (confirmed directly: a full disk silently failed a swap-file write mid-run, not just a clean out-of-space error). Consider freeing space now ($RUNTIME image prune, journalctl --vacuum-size, clearing old content_repository archives) or resizing the volume before continuing." >&2
  fi
}

# Wraps `$RUNTIME exec` with a retry for podman's own host-side race, not for
# genuine command failures: podman has been observed to time out waiting for
# conmon's exit-file ("Error: timed out waiting for file ...: internal libpod
# error") even though the exec'd command already completed successfully inside
# the container - confirmed by re-running reset-r2dfly-flow.sh, which succeeded
# on retry with no other change. Only that exact runtime error text triggers a
# retry; a real failure from the command itself is returned as-is.
runtime_exec() {
  local attempt out err rc
  for attempt in 1 2 3; do
    err="$(mktemp)"
    rc=0
    # `|| rc=$?` (one compound statement, not `out=$(...); rc=$?` as two) is load-bearing under
    # set -e: a failing assignment kills the whole function right there before `rc=$?` (as its
    # own separate statement) ever runs - which would silently defeat both the podman-race retry
    # below and the final `cat "$err"` error dump for every unguarded caller of this function
    # (the vast majority - nifi_cli/nifi_api_get etc. are rarely wrapped in `|| true` at their
    # call sites).
    out="$("$RUNTIME" exec "$@" 2>"$err")" || rc=$?
    if [[ $rc -eq 0 ]]; then
      printf '%s' "$out"
      rm -f "$err"
      return 0
    fi
    if [[ $attempt -lt 3 ]] && grep -qi "internal libpod error" "$err"; then
      echo "warning: podman exec hit a host-side exit-file race (attempt $attempt/3) - retrying" >&2
      rm -f "$err"
      sleep 2
      continue
    fi
    cat "$err" >&2
    rm -f "$err"
    return "$rc"
  done
}

# Resolves the container's real bind address and authenticates, leaving
# NIFI_CLI, NIFI_TRUSTSTORE, NIFI_INTERNAL_URL, NIFI_TS_PASS, and NIFI_TOKEN set.
nifi_lib_init() {
  NIFI_CLI="/opt/nifi/nifi-toolkit-current/bin/cli.sh"
  NIFI_TRUSTSTORE="/opt/nifi/nifi-current/conf/truststore.p12"

  NIFI_TS_PASS="$(runtime_exec "$CONTAINER_NAME" grep 'nifi.security.truststorePasswd' /opt/nifi/nifi-current/conf/nifi.properties | cut -d= -f2 || true)"
  if [[ -z "$NIFI_TS_PASS" ]]; then
    echo "error: could not read truststore password from container '$CONTAINER_NAME' - is it running?" >&2
    return 1
  fi

  local container_hostname
  container_hostname="$(runtime_exec "$CONTAINER_NAME" hostname || true)"
  if [[ -z "$container_hostname" ]]; then
    echo "error: could not read hostname from container '$CONTAINER_NAME' - is it running?" >&2
    return 1
  fi
  # NiFi binds its HTTPS listener to nifi.web.https.host (the container's own hostname), not
  # localhost - so commands run via `exec` inside the container's network namespace must target
  # that hostname rather than localhost:8443 (which only the host's published-port mapping serves).
  NIFI_INTERNAL_URL="https://${container_hostname}:8443"

  if [[ -n "${NIFI_TOKEN:-}" ]]; then
    return 0
  fi
  if [[ -z "${NIFI_USER:-}" || -z "${NIFI_PASS:-}" ]]; then
    echo "error: NiFi credentials required - set NIFI_TOKEN, or both NIFI_USER and NIFI_PASS" >&2
    return 1
  fi
  NIFI_TOKEN="$(runtime_exec "$CONTAINER_NAME" "$NIFI_CLI" nifi get-access-token \
    -u "$NIFI_INTERNAL_URL" -ts "$NIFI_TRUSTSTORE" -tst PKCS12 -tsp "$NIFI_TS_PASS" \
    -usr "$NIFI_USER" -pwd "$NIFI_PASS" || true)"
  if [[ -z "$NIFI_TOKEN" ]]; then
    echo "error: NiFi authentication failed" >&2
    return 1
  fi
}

# Where migration connection details get stashed inside the NiFi container (see
# nifi_lib_save_state/nifi_lib_load_state below) so a later, separate invocation - e.g.
# simple-troubleshoot.sh - can recover them without re-prompting the user. Lives inside the
# container rather than the project directory: it travels with the container regardless of
# where a script runs from, and doesn't add a file to the project workspace.
NIFI_STATE_FILE_PATH="/tmp/r2dfly-migration-state.env"

# Where the container's own auto-generated single-user credentials get stashed, by
# deploy-to-nifi.sh, the one script that sees them while they're still fresh in the container's
# logs (NiFi prints them exactly once, on first startup, and the log driver eventually rotates
# that line out entirely). A separate file from NIFI_STATE_FILE_PATH because the two have
# different lifecycles - credentials are fixed for the container's whole life, while migration
# state is fully overwritten by every new migration run - and nifi_lib_save_state replaces its
# entire target file on each call, so sharing one file would let a later state-save silently
# erase the saved credentials, or a credentials-save erase the migration state.
NIFI_CREDS_FILE_PATH="/tmp/r2dfly-nifi-credentials.env"

# nifi_lib_save_state <container> <file> <VAR>... - persists the CURRENT VALUE of each named
# shell variable into <container> at <file> (a container-side path, e.g. NIFI_STATE_FILE_PATH or
# NIFI_CREDS_FILE_PATH), as %q-shell-quoted VAR=value assignments nifi_lib_load_state can later
# `eval` back safely. Replaces <file> wholesale, so every call must pass the full set of
# variables that file is meant to hold. Needed because NiFi's own REST API never returns a
# `sensitive` property (e.g. connection-string) once set, and never returns the generated
# credentials at all - there is no other way to recover either from a running container.
nifi_lib_save_state() {
  local container="$1" state_file="$2"; shift 2
  local var content="" b64
  for var in "$@"; do
    content+="$var=$(printf '%q' "${!var}")"$'\n'
  done
  b64="$(printf '%s' "$content" | base64 | tr -d '\n')"
  # `||`: a failed save here would otherwise abort the whole calling script via set -e - this is
  # a best-effort convenience for a later, separate invocation (simple-troubleshoot.sh and
  # friends), not something the current run depends on, so a warning and continuing is the right
  # degradation, not a hard stop.
  runtime_exec "$container" sh -c "printf '%s' '$b64' | base64 -d > $state_file" >/dev/null ||
    echo "warning: could not save $state_file to '$container' for later runs" >&2
}

# nifi_lib_load_state <container> <file> - reads back state saved by nifi_lib_save_state to
# <file> in <container>, if any, and eval's it into the caller's shell. A no-op (nothing set) if
# <file> isn't there - e.g. it was never written, or the container was recreated since.
nifi_lib_load_state() {
  local container="$1" state_file="$2" content
  content="$(runtime_exec "$container" cat "$state_file" 2>/dev/null)" || return 0
  [[ -n "$content" ]] && eval "$content"
}

# nifi_lib_require_credentials <container> - fills in whichever of NIFI_USER/NIFI_PASS is unset,
# first from the container's logs (NiFi prints them once, on first creation), then from the copy
# deploy-to-nifi.sh saved inside the container, and exits with an error if they are still missing.
# A NIFI_TOKEN needs neither. Call it after nifi_lib_pick_runtime.
nifi_lib_require_credentials() {
  local container="$1" creds
  [[ -n "${NIFI_TOKEN:-}" || ( -n "${NIFI_USER:-}" && -n "${NIFI_PASS:-}" ) ]] && return 0
  creds="$($RUNTIME logs "$container" 2>&1 | grep -A1 "Generated Username" | tail -2)" || true
  NIFI_USER="${NIFI_USER:-$(sed -n '1s/.*\[\(.*\)\]/\1/p' <<< "$creds")}"
  NIFI_PASS="${NIFI_PASS:-$(sed -n '2s/.*\[\(.*\)\]/\1/p' <<< "$creds")}"
  if [[ -z "$NIFI_USER" || -z "$NIFI_PASS" ]]; then
    nifi_lib_load_state "$container" "$NIFI_CREDS_FILE_PATH"
  fi
  if [[ -z "${NIFI_USER:-}" || -z "${NIFI_PASS:-}" ]]; then
    echo "error: no NiFi credentials given, and none could be read from '$container' (its logs print" >&2
    echo "       them once, on first creation) or from the copy saved inside it. Pass --nifi-user and" >&2
    echo "       --nifi-password, or --nifi-token." >&2
    exit 1
  fi
}

# nifi_lib_type_filter_skips - "<type> <count>" per line: keys a scan or a live fetch left out
# because of the key-type filter, summed over components. NiFi's counters add up for as long as
# NiFi runs, so a run's own count is the difference between two of these.
nifi_lib_type_filter_skips() {
  nifi_api_get "counters" | py3 "
import json, re, sys
totals = {}
for c in json.load(sys.stdin)['counters']['aggregateSnapshot']['counters']:
    m = re.fullmatch(r'(?:Scan )?Keys Skipped by Type Filter \((.*)\)', c['name'])
    if m and not c['context'].startswith('All '):
        totals[m.group(1)] = totals.get(m.group(1), 0) + int(c['valueCount'])
for kind, count in sorted(totals.items()):
    print(kind, count)
" || true
}

# nifi_lib_report_type_filter_skips <before> - the summary line for keys the type filter left out
# since <before> (an earlier nifi_lib_type_filter_skips), or nothing when there were none.
nifi_lib_report_type_filter_skips() {
  local skipped
  # The earlier snapshot is the first file (NR == FNR), the current counters the second.
  skipped="$(nifi_lib_type_filter_skips | awk '
    NR == FNR { b[$1] = $2; next }
    { d = $2 - b[$1]; if (d > 0) { list = list (list ? ", " : "") $1 " " d; total += d } }
    END { if (total) print total " (" list ")" }' <(printf '%s\n' "$1") -)"
  [[ -n "$skipped" ]] || return 0
  echo "  keys left out by the key-type filter: $skipped - neither copied nor dead-lettered;"
  echo "    widen --key-types, or drop them from --disallow-key-types, to include them"
}

nifi_cli() {
  runtime_exec "$CONTAINER_NAME" "$NIFI_CLI" nifi "$@" \
    -u "$NIFI_INTERNAL_URL" -ts "$NIFI_TRUSTSTORE" -tst PKCS12 -tsp "$NIFI_TS_PASS" -btk "$NIFI_TOKEN"
}

nifi_api_get() {
  runtime_exec "$CONTAINER_NAME" curl -sk -H "Authorization: Bearer $NIFI_TOKEN" "$NIFI_INTERNAL_URL/nifi-api/$1"
}

nifi_api_put() {
  runtime_exec "$CONTAINER_NAME" curl -sk -X PUT -H "Authorization: Bearer $NIFI_TOKEN" \
    -H "Content-Type: application/json" -d "$2" "$NIFI_INTERNAL_URL/nifi-api/$1"
}

# nifi_api_put_checked <path> <body> - like nifi_api_put, but treats a non-JSON response (NiFi
# returns a plain-text body, not JSON, for some rejections - e.g. "Cannot modify configuration of
# ... because it is currently not disabled") as a hard failure instead of silently discarding it.
nifi_api_put_checked() {
  local path="$1" body="$2" resp
  # `|| true`: a bare connectivity failure here (as opposed to the non-JSON rejection body this
  # function exists to catch) would otherwise abort the script before reaching the check below -
  # an empty $resp fails that same json.load anyway, so it cascades into the right error.
  resp="$(nifi_api_put "$path" "$body")" || true
  if ! echo "$resp" | py3 "import json,sys; json.load(sys.stdin)" >/dev/null 2>&1; then
    echo "error: PUT $path was rejected: $resp" >&2
    exit 1
  fi
  echo "$resp"
}

nifi_api_post() {
  runtime_exec "$CONTAINER_NAME" curl -sk -X POST -H "Authorization: Bearer $NIFI_TOKEN" \
    -H "Content-Type: application/json" -d "$2" "$NIFI_INTERNAL_URL/nifi-api/$1"
}

nifi_api_delete() {
  runtime_exec "$CONTAINER_NAME" curl -sk -X DELETE -H "Authorization: Bearer $NIFI_TOKEN" \
    "$NIFI_INTERNAL_URL/nifi-api/$1"
}

# nifi_current_version <rest-path, e.g. "controller-services/<id>">
nifi_current_version() {
  nifi_api_get "$1" | py3 "import json,sys; print(json.load(sys.stdin)['revision']['version'])"
}

# json_or_null <value> - "null" (unquoted, NiFi's way of explicitly clearing an optional property
# back to its own default) or the value quoted as a JSON string. NiFi's processor-property PUT is
# a partial merge, not a full replace: a key absent from the body keeps whatever value a PREVIOUS
# run left there, so every optional property goes into every PUT body one way or the other.
json_or_null() {
  if [[ -n "$1" ]]; then echo "\"$1\""; else echo "null"; fi
}

# proc_config_body <id> <revision-version> <properties-json-members> <auto-terminated-json-members>
# [extra-config-json-members]
# <properties-json-members> is the inside of the properties object ("k":"v",...) and
# <auto-terminated-json-members> the inside of the array ("failure",...), so callers keep control
# of which values are quoted strings and which are unquoted JSON null.
# [extra-config-json-members] are further ProcessorConfigDTO fields (",\"retryCount\":10"), or nothing.
proc_config_body() {
  printf '{"revision":{"version":%s},"component":{"id":"%s","config":{"properties":{%s},"autoTerminatedRelationships":[%s]%s}}}' \
    "$2" "$1" "$3" "$4" "${5:-}"
}

# configure_processor <id> <label> <properties-json-members> <auto-terminated-json-members>
# [extra-config-json-members]
configure_processor() {
  local id="$1" label="$2" ver
  ver="$(nifi_current_version "processors/$id")" || true
  if [[ -z "$ver" ]]; then
    echo "error: could not read the current revision of $label (processors/$id)" >&2
    exit 1
  fi
  nifi_api_put_checked "processors/$id" "$(proc_config_body "$id" "$ver" "$3" "$4" "${5:-}")" > /dev/null
}

# conn_create_body <pg-id> <source-proc-id> <destination-id> <relationships-json-members>
# [destination-type]
# [destination-type] is one of NiFi's ConnectableDTO types (PROCESSOR, FUNNEL, INPUT_PORT, ...) and
# has to name what the destination id actually is, or NiFi rejects the connection. Default PROCESSOR.
conn_create_body() {
  printf '{"revision":{"version":0},"component":{"source":{"id":"%s","groupId":"%s","type":"PROCESSOR"},"destination":{"id":"%s","groupId":"%s","type":"%s"},"selectedRelationships":[%s],"flowFileExpiration":"0 sec","backPressureObjectThreshold":10000,"backPressureDataSizeThreshold":"1 GB"}}' \
    "$2" "$1" "$3" "$1" "${5:-PROCESSOR}" "$4"
}

# wait_for_processors_stopped <pg-id> [timeout-seconds] - returns 0 once no processor in the group
# is running and its activeThreadCount is 0, or warns and returns 1 after the timeout (default 30).
# pg-stop returns as soon as NiFi accepts the request, and runStatus flips to Stopped as soon as the
# scheduler stops issuing triggers, but an onTrigger() already in flight keeps running. NiFi rejects
# property PUTs, new connections and deletes until activeThreadCount reaches 0, so poll both.
wait_for_processors_stopped() {
  local pgid="$1" timeout="${2:-30}" waited=0 running threads rc
  while true; do
    # rc is checked explicitly rather than `|| true`'d away so a transient API failure reads as
    # "couldn't tell this round, keep polling" instead of being indistinguishable from `running`
    # legitimately coming back empty, which means "confirmed nothing running".
    rc=0
    running="$(nifi_api_get "process-groups/$pgid/processors" | py3 "
import json, sys
d = json.load(sys.stdin)
print(','.join(p['component']['name'] for p in d['processors'] if p.get('status', {}).get('runStatus') == 'Running'))
")" || rc=$?
    threads="$(nifi_api_get "flow/process-groups/$pgid/status" | py3 "
import json, sys
d = json.load(sys.stdin)
print(d['processGroupStatus']['aggregateSnapshot']['activeThreadCount'])
")" || rc=$?
    [[ $rc -eq 0 && -z "$running" && "$threads" == "0" ]] && return 0
    if [[ "$waited" -ge "$timeout" ]]; then
      if [[ $rc -ne 0 ]]; then
        echo "warning: could not confirm processor status after ${timeout}s (NiFi API call failing) - proceeding anyway" >&2
      else
        echo "warning: still running after ${timeout}s: running=[$running] activeThreadCount=$threads - proceeding anyway (NiFi may reject the next change)" >&2
      fi
      return 1
    fi
    sleep 2
    waited=$((waited + 2))
  done
}

# wait_for_services_disabled <pg-id> [timeout-seconds] - returns 0 once every controller service in
# the group is DISABLED, or warns and returns 1 after the timeout (default 30).
wait_for_services_disabled() {
  local pgid="$1" timeout="${2:-30}" waited=0 enabled rc
  while true; do
    # See wait_for_processors_stopped for why rc is checked explicitly.
    rc=0
    enabled="$(nifi_api_get "flow/process-groups/$pgid/controller-services" | py3 "
import json, sys
d = json.load(sys.stdin)
print(','.join(s['component']['name'] for s in d['controllerServices'] if s['component'].get('state') != 'DISABLED'))
")" || rc=$?
    [[ $rc -eq 0 && -z "$enabled" ]] && return 0
    if [[ "$waited" -ge "$timeout" ]]; then
      if [[ $rc -ne 0 ]]; then
        echo "warning: could not confirm controller-service status after ${timeout}s (NiFi API call failing) - proceeding anyway" >&2
      else
        echo "warning: still not disabled after ${timeout}s: $enabled - proceeding anyway (NiFi may reject the next change)" >&2
      fi
      return 1
    fi
    sleep 2
    waited=$((waited + 2))
  done
}

# nifi_probe_ping <redis-uri> - a real PING against <redis-uri> from inside the NiFi container's
# own network namespace, echoing the reply stripped of \r so the caller can require exactly
# "PONG". A bare TCP connect isn't proof: NiFi's own Site-to-Site socket can share a port number
# with an unrelated Redis elsewhere and accepts the connection itself.
#
# Runs the toolbox image's redis-cli with `--network container:$NIFI_CONTAINER_NAME`, so
# "localhost" means exactly what it means to NiFi's JVM. redis_cli() from redis-lib.sh can't
# answer this: the apache/nifi image has no redis-cli, and redis_cli's fallback runs on
# --network host, which tests reachability from this host - the bridge-networked NiFi container
# can disagree, and that disagreement is the blind spot this check exists to close.
nifi_probe_ping() {
  local uri="$1"
  toolbox_lib_ensure_image
  $RUNTIME run --rm --network "container:$NIFI_CONTAINER_NAME" "$TOOLBOX_IMAGE" \
    redis-cli -u "$uri" PING 2>/dev/null | tr -d '\r'
}

# adapt_one_connstr_for_nifi <label> <connstr> - a localhost/127.0.0.1 connstr that NiFi can't
# reach from its own container is rewritten to the first of the caller's FALLBACK_HOSTS that
# answers PING from there. Any other host is returned unchanged.
adapt_one_connstr_for_nifi() {
  local label="$1" connstr="$2" host port candidate fixed reply
  host="$(redis_lib_extract_host "$connstr")"
  if [[ "$host" != "localhost" && "$host" != "127.0.0.1" ]]; then
    echo "$connstr"
    return 0
  fi
  port="$(redis_lib_extract_port "$connstr")"
  # `|| true`: a probe failure (refused, TLS garbage, timeout) must degrade to "try the next
  # candidate" rather than aborting under set -e/pipefail.
  reply="$(nifi_probe_ping "$connstr")" || true
  if [[ "$reply" == "PONG" ]]; then
    echo "  $label ($host:$port): answered PING from the NiFi container - leaving as-is" >&2
    echo "$connstr"
    return 0
  fi
  echo "  $label ($host:$port): did NOT answer PING from the NiFi container - trying ${FALLBACK_HOSTS[*]}" >&2
  for candidate in "${FALLBACK_HOSTS[@]}"; do
    fixed="${connstr/$host/$candidate}"
    reply="$(nifi_probe_ping "$fixed")" || true
    if [[ "$reply" == "PONG" ]]; then
      echo "  $label: $candidate:$port answered PING - using it instead" >&2
      echo "$fixed"
      return 0
    fi
  done
  echo "  warning: none of {${FALLBACK_HOSTS[*]}}:$port answered PING from the NiFi container - leaving $label URL unchanged; the migration will likely fail to connect" >&2
  echo "$connstr"
}

# adapt_connection_string_for_nifi <label> <connstr> - applies adapt_one_connstr_for_nifi to
# each comma-separated node, so a cluster seed list gets each node rewritten independently.
adapt_connection_string_for_nifi() {
  local label="$1" connstr="$2" part
  local -a parts out=()
  IFS=',' read -ra parts <<< "$connstr"
  for part in "${parts[@]}"; do
    out+=("$(adapt_one_connstr_for_nifi "$label" "$part")")
  done
  local IFS=','
  echo "${out[*]}"
}

# derive_heap_mb <docker/podman --memory value, e.g. "4g", "2048m", "512000000"> -> prints an
# integer MB heap size on stdout (~75% of the limit, leaving headroom for the JVM's own
# off-heap/metaspace overhead) and returns 0, or returns 1 with nothing printed if the value
# doesn't parse. Used to size NIFI_JVM_HEAP_MAX from a container memory limit - a bigger
# container is wasted on NiFi's small default heap unless the heap grows to match.
derive_heap_mb() {
  local mem="$1" num unit mb
  if [[ "$mem" =~ ^([0-9]+)([kKmMgG][bB]?)?$ ]]; then
    num="${BASH_REMATCH[1]}"
    unit="${BASH_REMATCH[2],,}"
    case "$unit" in
      k|kb) mb=$(( num / 1024 )) ;;
      m|mb) mb=$num ;;
      g|gb) mb=$(( num * 1024 )) ;;
      "") mb=$(( num / 1024 / 1024 )) ;;
      *) return 1 ;;
    esac
    (( mb > 0 )) || return 1
    echo $(( mb * 3 / 4 ))
    return 0
  fi
  return 1
}
