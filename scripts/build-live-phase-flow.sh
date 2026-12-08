#!/usr/bin/env bash
# Adds the Live Phase to an already-deployed "R2Dfly Migration" flow: RedisKeyspaceEventConsumer
# -> RedisSingleKeyFetch -> the flow's existing RedisBatchWriter for creates/updates (and its
# existing ModuleTypeHandler for JSON and other module types), and RedisKeyspaceEventConsumer ->
# DeleteRedisKey for deletes, expiries and the old name of a renamed key. A key that is gone by the
# time RedisSingleKeyFetch reads it also goes to DeleteRedisKey. Reuses the flow's own two
# connection-pool controller services, writer and module handler rather than creating parallel
# copies. Idempotent: it creates only what's missing and converges a half-built flow (e.g. a
# previous run that died between creating the processors and wiring them) on re-run. It wires and
# validates; it never starts anything. The Live Phase comes up with the rest of the process group
# when a migration run starts the flow - it can't start before that anyway, since NiFi refuses to
# start a processor whose connection-pool controller service is still disabled.
set -euo pipefail

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "$PROJECT_ROOT/scripts/version.sh"
echo "==> r2dfly version $R2DFLY_VERSION"
source "$PROJECT_ROOT/scripts/nifi-lib.sh"

usage() {
  cat <<EOF
Usage: $(basename "$0") [options]

NiFi connection/auth:
  --nifi-container NAME        container running NiFi (env NIFI_CONTAINER_NAME, default: nifi-redis-migration)
  --nifi-user USER             NiFi single-user login username (env NIFI_USER)
  --nifi-password PASSWORD     NiFi single-user login password (env NIFI_PASS)
  --nifi-token TOKEN           use an existing bearer token instead of user/password (env NIFI_TOKEN)

Options:
  --live-source SOURCE         keyspace (default) or replication. keyspace subscribes to keyspace
                                notifications (RedisKeyspaceEventConsumer -> RedisSingleKeyFetch).
                                replication connects to the source as a replica with PSYNC
                                (RedisReplicationReader -> "RedisTypeDeserializer (live)"), which
                                sees every write, resumes after a restart, and takes its own snapshot,
                                so RedisScanReader is DISABLED in this mode. Needs a source that
                                accepts PSYNC from this client; the flow must be stopped.
                                reconcile has no change stream at all: MigrationReconciler's passes
                                find every difference and repair it, and RedisKeyspaceEventConsumer
                                is DISABLED. It is the rollback path from Dragonfly back to Redis,
                                since Dragonfly publishes only expiry notifications and serves no PSYNC.
  --no-export-baseline         don't re-export the updated flow over artifacts/r2dfly.json
                                (the export is taken from the live flow, so it carries whatever
                                properties the running flow currently has - including a previous
                                migration run's migration-id)
  --reconciliation-signals     route RedisKeyspaceEventConsumer's topology_drift relationship to a
                                NiFi funnel instead of auto-terminating it, so drift signals queue
                                up durably and can be read back over NiFi's REST API
                                (flowfile-queues/<connection-id>/listing-requests). Default: off.
                                Nothing consumes that queue - there is no reconciliation pass in
                                this project yet - so this only keeps the signals for inspection.
                                Re-running without the flag deletes the queue, which NiFi refuses
                                while FlowFiles are still sitting in it.
  -h, --help                   this help

Normally you don't run this directly - continuous-migration.sh calls it with the credentials it
already has. Run it by hand to wire the Live Phase into a flow without starting a migration.

Example:
  NIFI_USER=... NIFI_PASS=... $(basename "$0")
EOF
}

CONTAINER_NAME="${NIFI_CONTAINER_NAME:-nifi-redis-migration}"
NIFI_USER="${NIFI_USER:-}"
NIFI_PASS="${NIFI_PASS:-}"
NIFI_TOKEN="${NIFI_TOKEN:-}"
EXPORT_BASELINE="true"
RECONCILIATION_SIGNALS="false"
LIVE_SOURCE="keyspace"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --nifi-container) CONTAINER_NAME="$2"; shift 2 ;;
    --nifi-user) NIFI_USER="$2"; shift 2 ;;
    --nifi-password) NIFI_PASS="$2"; shift 2 ;;
    --nifi-token) NIFI_TOKEN="$2"; shift 2 ;;
    --no-export-baseline) EXPORT_BASELINE="false"; shift ;;
    --reconciliation-signals) RECONCILIATION_SIGNALS="true"; shift ;;
    --live-source) LIVE_SOURCE="$2"; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "unknown argument: $1" >&2; usage; exit 1 ;;
  esac
done

case "$LIVE_SOURCE" in
  keyspace|replication|reconcile) ;;
  *) echo "error: --live-source must be keyspace, replication or reconcile (got '$LIVE_SOURCE')" >&2; usage; exit 1 ;;
esac

if [[ -z "$NIFI_TOKEN" && ( -z "$NIFI_USER" || -z "$NIFI_PASS" ) ]]; then
  echo "error: NiFi credentials required - pass --nifi-token, or both --nifi-user and --nifi-password" >&2; usage; exit 1
fi

# Mirrored to a file as well as the terminal, same as run-r2dfly.sh does for a migration run:
# what this script creates is a one-time structural change to the flow, and the validation errors
# it prints are the only record of why a wiring attempt failed once the scrollback is gone.
LOG_DIR="$PROJECT_ROOT/logs"
mkdir -p "$LOG_DIR"
BUILD_LOG="$LOG_DIR/build-live-phase-flow-$(date +%s).log"
exec > >(tee -a "$BUILD_LOG") 2>&1
echo "==> logging this run to $BUILD_LOG"

# --- JSON body builders. Pure string functions with no dependency on anything above, so the
#     exact bytes sent to NiFi can be produced and checked without a running NiFi. ---

# proc_create_body <type> <name> <x> <y>
proc_create_body() {
  printf '{"revision":{"version":0},"component":{"type":"%s","bundle":{"group":"io.dragonfly.nifi.redis","artifact":"nifi-redis-migration-nar","version":"1.0.0-SNAPSHOT"},"name":"%s","position":{"x":%s,"y":%s}}}' \
    "$1" "$2" "$3" "$4"
}

# proc_config_body <id> <revision-version> <properties-json-members> <auto-terminated-json-members>
# <properties-json-members> is the inside of the properties object ("k":"v",...) and
# <auto-terminated-json-members> the inside of the array ("failure",...), so callers keep control
# of which values are quoted strings and which are unquoted JSON null.
# [extra-config-json-members] are further ProcessorConfigDTO fields (",\"retryCount\":10"), or nothing.
proc_config_body() {
  printf '{"revision":{"version":%s},"component":{"id":"%s","config":{"properties":{%s},"autoTerminatedRelationships":[%s]%s}}}' \
    "$2" "$1" "$3" "$4" "${5:-}"
}

# conn_create_body <pg-id> <source-proc-id> <destination-id> <relationships-json-members> [destination-type]
# [destination-type] is one of NiFi's ConnectableDTO types (PROCESSOR, FUNNEL, INPUT_PORT, ...) and
# has to name what the destination id actually is, or NiFi rejects the connection. It defaults to
# PROCESSOR so the three Live Phase connections below stay byte-for-byte what they always were;
# only the reconciliation-signals queue, which ends at a funnel, passes anything else.
conn_create_body() {
  printf '{"revision":{"version":0},"component":{"source":{"id":"%s","groupId":"%s","type":"PROCESSOR"},"destination":{"id":"%s","groupId":"%s","type":"%s"},"selectedRelationships":[%s],"flowFileExpiration":"0 sec","backPressureObjectThreshold":10000,"backPressureDataSizeThreshold":"1 GB"}}' \
    "$2" "$1" "$3" "$1" "${5:-PROCESSOR}" "$4"
}

# funnel_create_body <x> <y> - no name and no properties, because a funnel has none: NiFi's
# FunnelDTO adds nothing to the id and position every component carries.
funnel_create_body() {
  printf '{"revision":{"version":0},"component":{"position":{"x":%s,"y":%s}}}' "$1" "$2"
}

nifi_lib_pick_runtime
nifi_lib_init

echo "==> locating the R2Dfly Migration process group"
# `|| true` throughout the discovery below: under set -e/pipefail any NiFi API hiccup would
# otherwise abort the script silently right at the failing assignment, before the deliberate
# `-z`/error checks below ever get a chance to run.
ROOT_ID="$(nifi_cli get-root-id -ot simple | tr -d '[:space:]')" || true
if [[ -z "$ROOT_ID" ]]; then
  echo "error: could not reach NiFi's REST API to determine the root process group id (check NiFi container health/logs)" >&2
  exit 1
fi
PG_ID="$(nifi_api_get "flow/process-groups/$ROOT_ID" | py3 "
import json, sys
d = json.load(sys.stdin)
for g in d['processGroupFlow']['flow']['processGroups']:
    if g['component']['name'] == 'R2Dfly Migration':
        print(g['component']['id'])
        break
")" || true
if [[ -z "$PG_ID" ]]; then
  echo "error: no 'R2Dfly Migration' process group found under root. Run ./deploy-to-nifi.sh first." >&2
  exit 1
fi
echo "found process group: $PG_ID"

echo "==> locating the source/target connection-pool controller services"
SVC_IDS="$(nifi_api_get "flow/process-groups/$PG_ID/controller-services" | py3 "
import json, sys
d = json.load(sys.stdin)
src = tgt = src_state = tgt_state = ''
for s in d['controllerServices']:
    c = s['component']
    if not src and c['type'].endswith('StandardRedisConnectionPoolService'):
        src, src_state = s['id'], c.get('state', '')
    elif not tgt and c['type'].endswith('StandardDragonflyConnectionPoolService'):
        tgt, tgt_state = s['id'], c.get('state', '')
print(f'{src}|{tgt}|{src_state}|{tgt_state}')
")" || true
IFS='|' read -r SVC_SOURCE SVC_TARGET SVC_SOURCE_STATE SVC_TARGET_STATE <<< "$SVC_IDS"
if [[ -z "$SVC_SOURCE" ]]; then
  echo "error: could not find the source Redis connection-pool service in $PG_ID" >&2; exit 1
fi
if [[ -z "$SVC_TARGET" ]]; then
  echo "error: could not find the target Dragonfly connection-pool service in $PG_ID" >&2; exit 1
fi
# NiFi marks a processor INVALID while a controller service it requires is disabled, and the two
# pools stay blank and DISABLED from deploy-to-nifi.sh until a migration run sets their connection
# strings. So "the Live Phase processors are invalid" only means something has actually gone wrong
# once both pools are ENABLED - checking their state directly beats reading NiFi's error strings.
POOLS_ENABLED="false"
if [[ "$SVC_SOURCE_STATE" == "ENABLED" && "$SVC_TARGET_STATE" == "ENABLED" ]]; then
  POOLS_ENABLED="true"
fi

echo "==> looking for the writer, the module handler and the three Live Phase processors"
# One pass for all five ids rather than five toolbox execs over the same JSON. Every name is
# pre-seeded to '' so the joined field count stays constant however many are actually present -
# otherwise a missing processor would shift every id one field to the left on the read below.
PROC_IDS="$(nifi_api_get "process-groups/$PG_ID/processors" | py3 "
import json, sys
d = json.load(sys.stdin)
order = ['RedisBatchWriter', 'ModuleTypeHandler', 'RedisKeyspaceEventConsumer', 'RedisSingleKeyFetch', 'DeleteRedisKey',
         'MigrationReconciler', 'RedisTypeDeserializer (live)', 'RedisDeadLetterWriter']
ids = {name: '' for name in order}
for p in d['processors']:
    t = p['component']['type']
    if t.endswith('RedisTypeDeserializer') and p['component']['name'] == 'RedisTypeDeserializer (live)':
        ids['RedisTypeDeserializer (live)'] = p['component']['id']
        continue
    for name in order:
        if not ids[name] and t.endswith(name):
            ids[name] = p['component']['id']
            break
print('|'.join(ids[name] for name in order))
")" || true
IFS='|' read -r PROC_WRITER PROC_MODULE PROC_CONSUMER PROC_FETCH PROC_DELETE PROC_RECONCILER PROC_LIVE_DESER_FOUND PROC_DEAD_LETTER <<< "$PROC_IDS"
if [[ -z "$PROC_WRITER" ]]; then
  echo "error: could not find the RedisBatchWriter processor in $PG_ID - the Live Phase reuses the scan path's writer rather than creating its own. Run ./deploy-to-nifi.sh first." >&2
  exit 1
fi
if [[ -z "$PROC_DEAD_LETTER" ]]; then
  echo "error: could not find the RedisDeadLetterWriter processor in $PG_ID - every Live Phase failure ends there. Run ./deploy-to-nifi.sh first." >&2
  exit 1
fi
if [[ -z "$PROC_MODULE" ]]; then
  echo "error: could not find the ModuleTypeHandler processor in $PG_ID - the Live Phase sends JSON and other module-type changes to the scan path's handler. Run ./deploy-to-nifi.sh first." >&2
  exit 1
fi

# Read once and reused for every check below: creating one connection can't change whether a
# different one already exists, so re-fetching per check would only cost extra toolbox execs.
# The topology_drift connection is picked out of this same response rather than by a second GET;
# its id and its destination (the funnel) come back on a leading line, ahead of the src>dst pairs.
# The consumer's id is interpolated into the program because py3 takes a program and nothing else,
# so there is no argv to hand it through - it is a NiFi-generated uuid, and an empty one (nothing
# created yet, first run) simply matches nothing.
CONN_INFO="$(nifi_api_get "process-groups/$PG_ID/connections" | py3 "
import json, sys
d = json.load(sys.stdin)
consumer = '$PROC_CONSUMER'
drift = '|'
for c in d['connections']:
    comp = c['component']
    if consumer and comp['source']['id'] == consumer and 'topology_drift' in (comp.get('selectedRelationships') or []):
        drift = comp['id'] + '|' + comp['destination']['id']
        break
print(drift)
for c in d['connections']:
    print(c['component']['source']['id'] + '>' + c['component']['destination']['id'])
")" || true
IFS='|' read -r DRIFT_CONN_ID DRIFT_FUNNEL_ID <<< "$(head -n 1 <<< "$CONN_INFO")"
CONN_PAIRS="$(tail -n +2 <<< "$CONN_INFO")"

# The flag and the flow's actual state give exactly three actions, so the decision is taken once,
# here, instead of being re-derived at each of the two places that act on it (the delete has to
# happen before the consumer's auto-terminated list is PUT back, the create after it).
DRIFT_ACTION="none"
if [[ "$RECONCILIATION_SIGNALS" == "true" && -z "$DRIFT_CONN_ID" ]]; then
  DRIFT_ACTION="wire"
elif [[ "$RECONCILIATION_SIGNALS" != "true" && -n "$DRIFT_CONN_ID" ]]; then
  DRIFT_ACTION="unwire"
fi

connection_present() {
  [[ -n "$1" && -n "$2" ]] && grep -Fqx -- "$1>$2" <<< "$CONN_PAIRS"
}

# set_run_status <id> <label> <STOPPED|DISABLED> - NiFi only moves a stopped processor to DISABLED
# and back, so a running flow fails here with NiFi's own message rather than half-applying.
set_run_status() {
  local id="$1" label="$2" state="$3" ver resp
  ver="$(nifi_current_version "processors/$id")" || true
  resp="$(nifi_api_put "processors/$id/run-status" "{\"revision\":{\"version\":$ver},\"state\":\"$state\"}")" || true
  if ! py3 "import json,sys; sys.exit(0 if json.load(sys.stdin).get('id') else 1)" <<< "$resp" >/dev/null 2>&1; then
    echo "error: could not set $label to $state (stop the flow first). NiFi's response: $resp" >&2
    exit 1
  fi
}


# Back on the keyspace path after a replication run, the two processors that mode disabled come
# back, and the replication reader stands down so only one live source feeds the flow. Applied
# once the flow is stopped below: NiFi only changes DISABLED on a stopped processor.
# --live-source reconcile keeps the consumer disabled too: the reconciler's passes are its only
# change source.
SWITCH_IDS="$(nifi_api_get "process-groups/$PG_ID/processors" | py3 "
import json, sys
d = json.load(sys.stdin)
for p in d['processors']:
    c = p['component']
    disabled = c.get('state') == 'DISABLED'
    consumer = c['type'].endswith('RedisKeyspaceEventConsumer')
    wanted = c['type'].endswith('RedisScanReader') or consumer and '$LIVE_SOURCE' == 'keyspace'
    if disabled and wanted:
        print('STOPPED ' + c['id'])
    elif not disabled and not wanted and (consumer or c['type'].endswith('RedisReplicationReader')):
        print('DISABLED ' + c['id'])
")" || true

# Processors present but unconnected is a real state to land in: a run that died between creating
# them and wiring them leaves exactly that. Treating "all three exist" as "already wired" would
# make that state permanently unrepairable by re-running, so the connections are checked too.
NEEDS_WORK="false"
if [[ -z "$PROC_CONSUMER" || -z "$PROC_FETCH" || -z "$PROC_DELETE" ]]; then
  NEEDS_WORK="true"
elif ! connection_present "$PROC_CONSUMER" "$PROC_FETCH" ||
     ! connection_present "$PROC_CONSUMER" "$PROC_DELETE" ||
     ! connection_present "$PROC_FETCH" "$PROC_WRITER"; then
  NEEDS_WORK="true"
# A pending --reconciliation-signals toggle counts as work for the same reason: the "already
# wired" path below exits without stopping the flow, and NiFi will not add or delete a connection,
# or change a processor's auto-terminated relationships, while the flow is running.
elif [[ "$DRIFT_ACTION" != "none" ]]; then
  NEEDS_WORK="true"
elif [[ -z "$PROC_RECONCILER" ]] || ! connection_present "$PROC_RECONCILER" "$PROC_FETCH"; then
  NEEDS_WORK="true"
elif ! connection_present "$PROC_FETCH" "$PROC_DEAD_LETTER" || ! connection_present "$PROC_WRITER" "$PROC_DEAD_LETTER"; then
  NEEDS_WORK="true"
fi
# The replication branch below converges idempotently, and the "already wired" exit would skip it
# for a flow whose keyspace Live Phase was wired earlier.
[[ "$LIVE_SOURCE" == "replication" ]] && NEEDS_WORK="true"
[[ "$LIVE_SOURCE" != "replication" && -n "$SWITCH_IDS" ]] && NEEDS_WORK="true"

# live_validation_report - per-processor PASS/FAIL for the three Live Phase processors plus every
# validation error verbatim, returning non-zero unless all three are VALID. Matched on the type
# suffix rather than the ids discovered above so it reads the same whether it runs before or after
# this script creates anything.
live_validation_report() {
  local rc=0
  nifi_api_get "process-groups/$PG_ID/processors" | py3 "
import json, sys
targets = ['RedisKeyspaceEventConsumer', 'RedisSingleKeyFetch', 'DeleteRedisKey']
d = json.load(sys.stdin)
found = {}
for p in d['processors']:
    c = p['component']
    for name in targets:
        if name not in found and c['type'].endswith(name):
            found[name] = c
ok = True
for name in targets:
    c = found.get(name)
    if c is None:
        print(f'  FAIL {name}: not present in the process group')
        ok = False
        continue
    status = c.get('validationStatus')
    print(f\"  {'PASS' if status == 'VALID' else 'FAIL'} {name}: {status}\")
    if status != 'VALID':
        ok = False
    for e in (c.get('validationErrors') or []):
        print(f'    - {e}')
sys.exit(0 if ok else 1)
" || rc=$?
  return $rc
}

# NiFi reports a just-created processor as VALIDATING for a moment before it settles, so a single
# read straight after the last PUT would report a false INVALID. Polls quietly and leaves the
# actual report to the caller.
wait_for_live_validation() {
  local timeout="${1:-60}" waited=0
  while true; do
    if live_validation_report >/dev/null 2>&1; then
      return 0
    fi
    if [[ "$waited" -ge "$timeout" ]]; then
      return 1
    fi
    sleep 2
    waited=$((waited + 2))
  done
}

print_validation_summary() {
  local rc=0
  echo
  echo "==> Live Phase validation"
  wait_for_live_validation 60 || rc=1
  live_validation_report || true
  if [[ $rc -eq 0 ]]; then
    return 0
  fi
  if [[ "$POOLS_ENABLED" != "true" ]]; then
    echo "  the two connection-pool services are still $SVC_SOURCE_STATE/$SVC_TARGET_STATE, so the processors above"
    echo "  cannot validate yet. They will once a migration run sets the connection strings and enables the pools."
    return 0
  fi
  echo "error: the Live Phase processors above are not all VALID even though both connection pools are enabled." >&2
  return 1
}

# Reported on both exit paths: with the flag folded into NEEDS_WORK above, a run that finds
# nothing to do is exactly a run whose reconciliation-signals state already matches what was
# asked for, and that is worth saying out loud rather than leaving the operator to guess.
report_reconciliation_signals() {
  if [[ "$RECONCILIATION_SIGNALS" == "true" ]]; then
    echo "  reconciliation signals: topology_drift queues at funnel $DRIFT_FUNNEL_ID - nothing drains it;"
    echo "                          read it with GET/POST flowfile-queues/$DRIFT_CONN_ID/listing-requests"
  else
    echo "  reconciliation signals: off - topology_drift is auto-terminated (pass --reconciliation-signals to queue it)"
  fi
}

if [[ "$NEEDS_WORK" != "true" ]]; then
  echo "==> the Live Phase is already wired into this flow; leaving it as it is"
  echo "  RedisKeyspaceEventConsumer: $PROC_CONSUMER"
  echo "  RedisSingleKeyFetch:        $PROC_FETCH"
  echo "  DeleteRedisKey:             $PROC_DELETE"
  report_reconciliation_signals
  print_validation_summary || exit 1
  echo
  echo "Next: ./continuous-migration.sh --source-connection-string ... --target-connection-string ..."
  exit 0
fi

# pg-stop returns as soon as NiFi accepts the request, not once every processor has actually
# finished transitioning, and NiFi refuses to add a connection to a running processor - so poll
# the real state rather than assuming pg-stop completed synchronously (the same trap run-r2dfly.sh
# hit with a property PUT rejected as "... while the Processor is running"). runStatus alone is
# not enough: it flips to Stopped as soon as the scheduler stops issuing new triggers, but a
# processor mid-onTrigger() keeps its activeThreadCount above 0 for a while after, and NiFi
# rejects config/wiring changes while any thread is still active, independent of runStatus.
wait_for_processors_stopped() {
  local timeout="${1:-30}" waited=0 running threads rc
  while true; do
    # rc is checked explicitly rather than `|| true`'d away so a transient API failure reads as
    # "couldn't tell this round, keep polling" instead of being indistinguishable from `running`
    # legitimately coming back empty, which means "confirmed nothing running".
    rc=0
    running="$(nifi_api_get "process-groups/$PG_ID/processors" | py3 "
import json, sys
d = json.load(sys.stdin)
print(','.join(p['component']['name'] for p in d['processors'] if p.get('status', {}).get('runStatus') == 'Running'))
")" || rc=$?
    threads="$(nifi_api_get "flow/process-groups/$PG_ID/status" | py3 "
import json, sys
d = json.load(sys.stdin)
print(d['processGroupStatus']['aggregateSnapshot']['activeThreadCount'])
")" || rc=$?
    [[ $rc -eq 0 && -z "$running" && "$threads" == "0" ]] && return 0
    if [[ "$waited" -ge "$timeout" ]]; then
      if [[ $rc -ne 0 ]]; then
        echo "warning: could not confirm processor status after ${timeout}s (NiFi API call failing) - proceeding anyway" >&2
      else
        echo "warning: still running after ${timeout}s: running=[$running] activeThreadCount=$threads - proceeding anyway (NiFi may reject the connections below)" >&2
      fi
      return 1
    fi
    sleep 2
    waited=$((waited + 2))
  done
}

echo "==> stopping the flow so NiFi will accept the new processors and connections"
nifi_cli pg-stop -pgid "$PG_ID" || true
# Its warning says the run proceeds, so it must: under set -e its non-zero return ended the run
# there, silently, whenever a stopping processor still held a thread after 30 s.
wait_for_processors_stopped || true
if [[ "$LIVE_SOURCE" != "replication" ]]; then
  while read -r switch_state switch_id; do
    [[ -n "$switch_id" ]] && set_run_status "$switch_id" "processor $switch_id" "$switch_state"
  done <<< "$SWITCH_IDS"
fi

# create_processor <type> <name> <x> <y> - prints the new processor's id. Callers append
# `|| exit 1`: this runs inside a command substitution, so its own failure has to surface as the
# assignment's exit status rather than as an exit that would only kill the subshell.
create_processor() {
  local proc_type="$1" name="$2" x="$3" y="$4" resp id
  resp="$(nifi_api_post "process-groups/$PG_ID/processors" "$(proc_create_body "$proc_type" "$name" "$x" "$y")")" || true
  id="$(py3 "import json,sys; print(json.load(sys.stdin).get('component',{}).get('id',''))" <<< "$resp" 2>/dev/null)" || true
  if [[ -z "$id" ]]; then
    echo "error: could not create the $name processor ($proc_type). NiFi's response: $resp" >&2
    return 1
  fi
  echo "$id"
}

# configure_processor <id> <label> <properties-json-members> <auto-terminated-json-members> [extra-config-json-members]
configure_processor() {
  local id="$1" label="$2" ver
  ver="$(nifi_current_version "processors/$id")" || true
  if [[ -z "$ver" ]]; then
    echo "error: could not read the current revision of $label (processors/$id)" >&2
    exit 1
  fi
  nifi_api_put_checked "processors/$id" "$(proc_config_body "$id" "$ver" "$3" "$4" "${5:-}")" > /dev/null
}

# ensure_connection <source-id> <destination-id> <label> <relationships-json-members> - creates
# the connection only if one between the same two processors isn't already there, so a re-run
# after a run that died between creating the processors and wiring them converges instead of
# stacking a duplicate connection alongside the original.
ensure_connection() {
  local src="$1" dst="$2" label="$3" rels="$4" resp
  if connection_present "$src" "$dst"; then
    echo "  already connected: $label"
    return 0
  fi
  resp="$(nifi_api_post "process-groups/$PG_ID/connections" "$(conn_create_body "$PG_ID" "$src" "$dst" "$rels")")" || true
  if ! py3 "import json,sys; sys.exit(0 if json.load(sys.stdin).get('id') else 1)" <<< "$resp" >/dev/null 2>&1; then
    echo "error: could not create the connection $label. NiFi's response: $resp" >&2
    exit 1
  fi
  echo "  connected: $label"
}

# remove_connection <source-id> <destination-id> <label> - drops a connection left by the other live
# mode. NiFi refuses while it still has FlowFiles queued; continuous-migration.sh drains first.
remove_connection() {
  local src="$1" dst="$2" label="$3" found conn ver resp
  if [[ -z "$src" || -z "$dst" ]]; then
    return 0
  fi
  found="$(nifi_api_get "process-groups/$PG_ID/connections" | py3 "
import json, sys
for c in json.load(sys.stdin)['connections']:
    comp = c['component']
    if comp['source']['id'] == '$src' and comp['destination']['id'] == '$dst':
        print(comp['id'] + '|' + str(c['revision']['version']))
        break
")" || true
  if [[ -z "$found" ]]; then
    return 0
  fi
  IFS='|' read -r conn ver <<< "$found"
  resp="$(nifi_api_delete "connections/$conn?version=$ver&clientId=build-live-phase-$$")" || true
  if ! py3 "import json,sys; sys.exit(0 if json.load(sys.stdin).get('id') else 1)" <<< "$resp" >/dev/null 2>&1; then
    echo "error: could not remove the connection $label ($conn). NiFi's response: $resp" >&2
    exit 1
  fi
  echo "  removed: $label"
}

# wire_reconciler <repair-destination-id> <label> - MigrationReconciler sends each key it finds
# different to the processor that copies a key's current value in this live mode. Its report is
# auto-terminated: every pass also logs a summary and updates the Reconcile counters.
wire_reconciler() {
  if [[ -z "$PROC_RECONCILER" ]]; then
    echo "==> creating MigrationReconciler"
    PROC_RECONCILER="$(create_processor "io.dragonfly.nifi.redis.processors.MigrationReconciler" "MigrationReconciler" 800 1600)" || exit 1
  fi
  configure_processor "$PROC_RECONCILER" "MigrationReconciler" \
    "\"source-connection-pool\":\"$SVC_SOURCE\",\"target-connection-pool\":\"$SVC_TARGET\"" '"report"'
  ensure_connection "$PROC_RECONCILER" "$1" "MigrationReconciler repair -> $2" '"repair"'
}

# route_to_dead_letter <proc-id> <label> <relationship> - takes the relationship off the
# processor's auto-terminated list and connects it to RedisDeadLetterWriter, adding it to a
# connection the pair already has (ModuleTypeHandler's unsupported one) rather than a second.
route_to_dead_letter() {
  local id="$1" label="$2" rel="$3" auto conn resp conn_id conn_ver conn_rels
  auto="$(nifi_api_get "processors/$id" | py3 "
import json, sys
rels = json.load(sys.stdin)['component']['config'].get('autoTerminatedRelationships') or []
print(('drop|' if '$rel' in rels else 'keep|') + ','.join('\"' + r + '\"' for r in rels if r != '$rel'))
")" || exit 1
  [[ "${auto%%|*}" == "drop" ]] && configure_processor "$id" "$label" "" "${auto#*|}"
  conn="$(nifi_api_get "process-groups/$PG_ID/connections" | py3 "
import json, sys
for c in json.load(sys.stdin)['connections']:
    comp = c['component']
    if comp['source']['id'] == '$id' and comp['destination']['id'] == '$PROC_DEAD_LETTER':
        rels = comp.get('selectedRelationships') or []
        print(comp['id'] + '|' + str(c['revision']['version']) + '|' + ('has' if '$rel' in rels else ','.join('\"' + r + '\"' for r in rels + ['$rel'])))
        break
")" || exit 1
  if [[ -z "$conn" ]]; then
    resp="$(nifi_api_post "process-groups/$PG_ID/connections" "$(conn_create_body "$PG_ID" "$id" "$PROC_DEAD_LETTER" "\"$rel\"")")" || true
    if ! py3 "import json,sys; sys.exit(0 if json.load(sys.stdin).get('id') else 1)" <<< "$resp" >/dev/null 2>&1; then
      echo "error: could not connect $label $rel to RedisDeadLetterWriter. NiFi's response: $resp" >&2
      exit 1
    fi
    echo "  connected: $label $rel -> RedisDeadLetterWriter"
  elif [[ "${conn##*|}" != "has" ]]; then
    IFS='|' read -r conn_id conn_ver conn_rels <<< "$conn"
    nifi_api_put_checked "connections/$conn_id" \
      "{\"revision\":{\"version\":$conn_ver},\"component\":{\"id\":\"$conn_id\",\"selectedRelationships\":[$conn_rels]}}" > /dev/null
    echo "  connected: $label $rel -> RedisDeadLetterWriter"
  fi
}

# Shared by both live modes: the writer and the module handler that every live path feeds.
route_to_dead_letter "$PROC_WRITER" "RedisBatchWriter" "failure"
route_to_dead_letter "$PROC_MODULE" "ModuleTypeHandler" "failure"

if [[ "$LIVE_SOURCE" == "replication" ]]; then
  echo "==> wiring the replication Live Phase"
  REPL_IDS="$(nifi_api_get "process-groups/$PG_ID/processors" | py3 "
import json, sys
d = json.load(sys.stdin)
ids = {'reader': '', 'deser': '', 'scan': '', 'consumer': '', 'scan_state': '', 'consumer_state': '', 'reader_state': ''}
for p in d['processors']:
    c = p['component']
    if c['type'].endswith('RedisReplicationReader'):
        ids['reader'], ids['reader_state'] = c['id'], c.get('state', '')
    elif c['type'].endswith('RedisTypeDeserializer') and c['name'] == 'RedisTypeDeserializer (live)':
        ids['deser'] = c['id']
    elif c['type'].endswith('RedisScanReader'):
        ids['scan'], ids['scan_state'] = c['id'], c.get('state', '')
    elif c['type'].endswith('RedisKeyspaceEventConsumer'):
        ids['consumer'], ids['consumer_state'] = c['id'], c.get('state', '')
print('|'.join(ids[k] for k in ['reader', 'deser', 'scan', 'consumer', 'scan_state', 'consumer_state', 'reader_state']))
")" || true
  IFS='|' read -r PROC_READER PROC_LIVE_DESER PROC_SCAN PROC_KSN PROC_SCAN_STATE PROC_KSN_STATE PROC_READER_STATE <<< "$REPL_IDS"
  # A keyspace-mode run in between disabled it.
  [[ -n "$PROC_READER" && "$PROC_READER_STATE" == "DISABLED" ]] && set_run_status "$PROC_READER" "RedisReplicationReader" STOPPED
  if [[ -z "$PROC_READER" ]]; then
    echo "==> creating RedisReplicationReader"
    PROC_READER="$(create_processor "io.dragonfly.nifi.redis.processors.RedisReplicationReader" "RedisReplicationReader" 0 1600)" || exit 1
  fi
  if [[ -z "$PROC_LIVE_DESER" ]]; then
    echo "==> creating RedisTypeDeserializer (live)"
    PROC_LIVE_DESER="$(create_processor "io.dragonfly.nifi.redis.processors.RedisTypeDeserializer" "RedisTypeDeserializer (live)" 400 1600)" || exit 1
  fi
  # flush is auto-terminated: MigrationReconciler cannot take an input (it runs on the primary node
  # only), and it notices a flush by the DBSIZE drop instead. Earlier runs of this script connected
  # flush to it, which NiFi then reports INVALID; that connection goes first, since NiFi rejects a
  # relationship that is both connected and auto-terminated.
  remove_connection "$PROC_READER" "$PROC_RECONCILER" "RedisReplicationReader flush -> MigrationReconciler"
  configure_processor "$PROC_READER" "RedisReplicationReader" \
    "\"redis-connection-pool\":\"$SVC_SOURCE\"" '"flush"'
  # key_missing never fires for the reader's FlowFiles (a vanished key becomes a tombstone on
  # success), and failure matches the scan path's deserializer.
  # failure loops back, penalized, rather than being dropped: the reader has already saved its
  # offset past this key, so a dropped FlowFile is a change lost until the key changes again.
  configure_processor "$PROC_LIVE_DESER" "RedisTypeDeserializer (live)" \
    "\"redis-connection-pool\":\"$SVC_SOURCE\",\"restore-probe-target\":\"$SVC_TARGET\",\"hash-field-batch-size\":\"10000\",\"list-chunk-size\":\"5000\",\"stream-read-count\":\"1000\",\"include-consumer-groups\":\"true\"" \
    '"key_missing"'
  ensure_connection "$PROC_LIVE_DESER" "$PROC_LIVE_DESER" "RedisTypeDeserializer (live) failure -> itself" '"failure"'
  # RedisBatchWriter's retry is meant to loop back to it; flows imported before artifacts/r2dfly.json
  # did that auto-terminate it, which drops every write that fails transiently.
  if ! connection_present "$PROC_WRITER" "$PROC_WRITER"; then
    WRITER_AUTO_TERMINATED="$(nifi_api_get "processors/$PROC_WRITER" | py3 "
import json, sys
rels = json.load(sys.stdin)['component']['config'].get('autoTerminatedRelationships') or []
print(','.join('\"' + r + '\"' for r in rels if r != 'retry'))
")" || exit 1
    configure_processor "$PROC_WRITER" "RedisBatchWriter" "" "$WRITER_AUTO_TERMINATED"
    ensure_connection "$PROC_WRITER" "$PROC_WRITER" "RedisBatchWriter retry -> itself" '"retry"'
  fi
  ensure_connection "$PROC_READER" "$PROC_LIVE_DESER" "RedisReplicationReader key_changed -> RedisTypeDeserializer (live)" '"key_changed"'
  ensure_connection "$PROC_LIVE_DESER" "$PROC_WRITER" "RedisTypeDeserializer (live) success -> RedisBatchWriter" '"success"'
  ensure_connection "$PROC_LIVE_DESER" "$PROC_MODULE" "RedisTypeDeserializer (live) module_type -> ModuleTypeHandler" '"module_type"'
  wire_reconciler "$PROC_LIVE_DESER" "RedisTypeDeserializer (live)"
  remove_connection "$PROC_RECONCILER" "$PROC_FETCH" "MigrationReconciler repair -> RedisSingleKeyFetch"
  # Two writers of one key can land an older read after a newer one, so the scan path and the
  # keyspace consumer stand down while the reader, which takes its own snapshot, is in charge.
  [[ -n "$PROC_SCAN" && "$PROC_SCAN_STATE" != "DISABLED" ]] && set_run_status "$PROC_SCAN" "RedisScanReader" DISABLED
  [[ -n "$PROC_KSN" && "$PROC_KSN_STATE" != "DISABLED" ]] && set_run_status "$PROC_KSN" "RedisKeyspaceEventConsumer" DISABLED
  echo "  RedisReplicationReader:        $PROC_READER"
  echo "  RedisTypeDeserializer (live):  $PROC_LIVE_DESER"
  echo "  RedisScanReader and RedisKeyspaceEventConsumer: DISABLED (re-run with --live-source keyspace to restore them)"
  echo "  MigrationReconciler:           $PROC_RECONCILER (a source FLUSHALL/FLUSHDB shows as a DBSIZE drop and starts a full pass)"
  exit 0
fi

# drift_wire_failed <what-failed> <nifi-response> - both halves of wiring the signals queue can
# fail into the same partial state, and it must never be silent: by the time either runs, the
# consumer's auto-terminated list has already been PUT without topology_drift.
drift_wire_failed() {
  echo "error: $1. NiFi's response: $2" >&2
  echo "       topology_drift is now neither auto-terminated nor connected, so RedisKeyspaceEventConsumer" >&2
  echo "       will read INVALID until this script is re-run to converge (with or without the flag)." >&2
  exit 1
}

CREATED_CONSUMER="false"
CREATED_FETCH="false"
CREATED_DELETE="false"

# y=1000 keeps all three clear of the six processors the baseline flow already places at
# y in {0, 300, 600}, so the Live Phase reads as its own row on the canvas.
if [[ -z "$PROC_CONSUMER" ]]; then
  echo "==> creating RedisKeyspaceEventConsumer"
  PROC_CONSUMER="$(create_processor "io.dragonfly.nifi.redis.processors.RedisKeyspaceEventConsumer" "RedisKeyspaceEventConsumer" 0 1000)" || exit 1
  CREATED_CONSUMER="true"
fi
if [[ -z "$PROC_FETCH" ]]; then
  echo "==> creating RedisSingleKeyFetch"
  PROC_FETCH="$(create_processor "io.dragonfly.nifi.redis.processors.RedisSingleKeyFetch" "RedisSingleKeyFetch" 400 1000)" || exit 1
  CREATED_FETCH="true"
fi
if [[ -z "$PROC_DELETE" ]]; then
  echo "==> creating DeleteRedisKey"
  PROC_DELETE="$(create_processor "io.dragonfly.nifi.redis.processors.DeleteRedisKey" "DeleteRedisKey" 800 1000)" || exit 1
  CREATED_DELETE="true"
fi

# Ahead of the configure_processor block below, not after it: that block PUTs topology_drift back
# into the consumer's auto-terminated list, and NiFi rejects a relationship that is both
# auto-terminated and connected.
if [[ "$DRIFT_ACTION" == "unwire" ]]; then
  echo "==> removing the reconciliation-signals queue"
  DRIFT_CONN_VERSION="$(nifi_current_version "connections/$DRIFT_CONN_ID")" || true
  DRIFT_DELETE_RESP="$(nifi_api_delete "connections/$DRIFT_CONN_ID?version=$DRIFT_CONN_VERSION&clientId=build-live-phase-$$")" || true
  # Don't trust the delete response body - confirm against the connection list, the same lesson
  # reset-r2dfly-flow.sh learned for its process-group delete. Asked for the connection directly,
  # NiFi answers a deleted one with a plain-text 404 body that no JSON check can read.
  DRIFT_STILL_THERE="$(nifi_api_get "process-groups/$PG_ID/connections" | py3 "
import json, sys
d = json.load(sys.stdin)
print('yes' if any(c['component']['id'] == '$DRIFT_CONN_ID' for c in d['connections']) else 'no')
")" || true
  if [[ "$DRIFT_STILL_THERE" != "no" ]]; then
    echo "error: could not confirm the topology_drift connection ($DRIFT_CONN_ID) was deleted. NiFi's response: $DRIFT_DELETE_RESP" >&2
    echo "       NiFi refuses to delete a connection that still has FlowFiles queued, which is the expected state" >&2
    echo "       for this one - nothing drains it. Your next step is either to drop its contents yourself" >&2
    echo "       (POST flowfile-queues/$DRIFT_CONN_ID/drop-requests) and re-run, or to leave --reconciliation-signals on." >&2
    echo "       This script will not drop the queue for you: those signals were made durable on purpose." >&2
    exit 1
  fi
  # The funnel is only reachable through the connection that just went away, so leaving it behind
  # would strand it on the canvas and make every later off->on cycle add another one. Worth a
  # warning, not a failure: the queue itself, the thing the flag is about, is already gone.
  if [[ -n "$DRIFT_FUNNEL_ID" ]]; then
    DRIFT_FUNNEL_VERSION="$(nifi_current_version "funnels/$DRIFT_FUNNEL_ID")" || true
    DRIFT_FUNNEL_RESP="$(nifi_api_delete "funnels/$DRIFT_FUNNEL_ID?version=$DRIFT_FUNNEL_VERSION&clientId=build-live-phase-$$")" || true
    if ! py3 "import json,sys; sys.exit(0 if json.load(sys.stdin).get('id') else 1)" <<< "$DRIFT_FUNNEL_RESP" >/dev/null 2>&1; then
      echo "warning: the topology_drift queue is gone but its funnel ($DRIFT_FUNNEL_ID) is still on the canvas. NiFi's response: $DRIFT_FUNNEL_RESP" >&2
      echo "         Delete it by hand, or a later --reconciliation-signals run will add a second one beside it." >&2
    fi
  fi
fi

# The auto-terminated lists below are fixed, never derived from "every relationship minus the
# wired ones": NiFi rejects a relationship that is both auto-terminated and connected, and a list
# computed from a half-built flow would get exactly that wrong on a re-run. key_changed,
# key_deleted and key_expired are wired below, so none of them ever appears here - and neither
# does topology_drift under --reconciliation-signals, which connects it to a funnel instead.
CONSUMER_AUTO_TERMINATED='"topology_drift"'
if [[ "$RECONCILIATION_SIGNALS" == "true" ]]; then
  CONSUMER_AUTO_TERMINATED=''
fi
# A fetch or a delete that fails is retried by NiFi itself, with backoff, before it is
# dead-lettered: most of those failures are a source or target that is briefly unreachable.
RETRY_THEN_DEAD_LETTER=',"retriedRelationships":["failure"],"retryCount":10,"backoffMechanism":"PENALIZE_FLOWFILE","maxBackoffPeriod":"10 mins"'

echo "==> configuring the Live Phase processors"
# topology-state-cache is deliberately left unset: nothing consumes topology_drift, whether it is
# auto-terminated or queued at a funnel no downstream processor reads, so pointing the consumer at
# the shared cursor cache would only add a dependency for a signal nothing acts on.
configure_processor "$PROC_CONSUMER" "RedisKeyspaceEventConsumer" \
  "\"redis-connection-pool\":\"$SVC_SOURCE\"" \
  "$CONSUMER_AUTO_TERMINATED"
# The same five properties RedisTypeDeserializer carries in the deployed flow - RedisSingleKeyFetch
# is the single-key twin of that processor and shares its serialisation, so the two have to agree
# or a live-path key would land on the target shaped differently from a scanned one.
configure_processor "$PROC_FETCH" "RedisSingleKeyFetch" \
  "\"redis-connection-pool\":\"$SVC_SOURCE\",\"hash-field-batch-size\":\"10000\",\"list-chunk-size\":\"5000\",\"stream-read-count\":\"1000\",\"include-consumer-groups\":\"true\"" \
  '' "$RETRY_THEN_DEAD_LETTER"
configure_processor "$PROC_DELETE" "DeleteRedisKey" \
  "\"dragonfly-connection-pool\":\"$SVC_TARGET\"" \
  '"success"' "$RETRY_THEN_DEAD_LETTER"

echo "==> wiring the Live Phase"
ensure_connection "$PROC_CONSUMER" "$PROC_FETCH" "RedisKeyspaceEventConsumer key_changed -> RedisSingleKeyFetch" \
  '"key_changed"'
# One connection carrying both relationships, not two: DeleteRedisKey treats a delete and an
# expiry identically (DEL on the target), so splitting them would only add a second queue to watch.
ensure_connection "$PROC_CONSUMER" "$PROC_DELETE" "RedisKeyspaceEventConsumer key_deleted/key_expired -> DeleteRedisKey" \
  '"key_deleted","key_expired"'
ensure_connection "$PROC_FETCH" "$PROC_WRITER" "RedisSingleKeyFetch success -> RedisBatchWriter" \
  '"success"'
ensure_connection "$PROC_FETCH" "$PROC_MODULE" "RedisSingleKeyFetch module_type -> ModuleTypeHandler" \
  '"module_type"'
# A key deleted between its change event and the fetch still has to leave the target.
ensure_connection "$PROC_FETCH" "$PROC_DELETE" "RedisSingleKeyFetch key_missing -> DeleteRedisKey" \
  '"key_missing"'
route_to_dead_letter "$PROC_CONSUMER" "RedisKeyspaceEventConsumer" "failure"
route_to_dead_letter "$PROC_FETCH" "RedisSingleKeyFetch" "failure"
route_to_dead_letter "$PROC_DELETE" "DeleteRedisKey" "failure"
wire_reconciler "$PROC_FETCH" "RedisSingleKeyFetch"
remove_connection "$PROC_RECONCILER" "$PROC_LIVE_DESER_FOUND" "MigrationReconciler repair -> RedisTypeDeserializer (live)"

# After the configure_processor block above, which has already PUT the consumer's auto-terminated
# list without topology_drift - NiFi rejects a relationship that is both auto-terminated and
# connected, so the create has to follow that PUT exactly as the delete above has to precede it.
if [[ "$DRIFT_ACTION" == "wire" ]]; then
  # y=1300 keeps the funnel clear of the three Live Phase processors sitting at y=1000.
  DRIFT_FUNNEL_RESP="$(nifi_api_post "process-groups/$PG_ID/funnels" "$(funnel_create_body 400 1300)")" || true
  DRIFT_FUNNEL_ID="$(py3 "import json,sys; print(json.load(sys.stdin).get('component',{}).get('id',''))" <<< "$DRIFT_FUNNEL_RESP" 2>/dev/null)" || true
  if [[ -z "$DRIFT_FUNNEL_ID" ]]; then
    drift_wire_failed "could not create the funnel for the reconciliation-signals queue" "$DRIFT_FUNNEL_RESP"
  fi
  DRIFT_CONN_RESP="$(nifi_api_post "process-groups/$PG_ID/connections" \
    "$(conn_create_body "$PG_ID" "$PROC_CONSUMER" "$DRIFT_FUNNEL_ID" '"topology_drift"' "FUNNEL")")" || true
  DRIFT_CONN_ID="$(py3 "import json,sys; print(json.load(sys.stdin).get('id',''))" <<< "$DRIFT_CONN_RESP" 2>/dev/null)" || true
  if [[ -z "$DRIFT_CONN_ID" ]]; then
    drift_wire_failed "could not connect RedisKeyspaceEventConsumer topology_drift to funnel $DRIFT_FUNNEL_ID" "$DRIFT_CONN_RESP"
  fi
  echo "  connected: RedisKeyspaceEventConsumer topology_drift -> reconciliation-signals funnel"
fi

# Gates the export below: a flow whose processors are genuinely broken must not become the
# baseline every future deploy-to-nifi.sh import starts from.
print_validation_summary || exit 1

if [[ "$EXPORT_BASELINE" == "true" ]]; then
  echo
  echo "==> re-exporting the flow definition over artifacts/r2dfly.json"
  BASELINE="$PROJECT_ROOT/artifacts/r2dfly.json"
  EXPORTED="$(mktemp)"
  nifi_cli pg-export -pgid "$PG_ID" -o /tmp/r2dfly-updated.json > /dev/null || true
  "$RUNTIME" cp "$CONTAINER_NAME:/tmp/r2dfly-updated.json" "$EXPORTED" || true
  EXPORT_RC=0
  py3 "
import json, sys
expected = ['RedisScanReader', 'RedisTypeDeserializer', 'ModuleTypeHandler', 'RedisBatchWriter',
            'SearchIndexExporter', 'SearchIndexRehydrator', 'RedisKeyspaceEventConsumer',
            'RedisSingleKeyFetch', 'DeleteRedisKey']
try:
    d = json.load(sys.stdin)
except Exception as e:
    print(f'  the export is not valid JSON: {e}')
    sys.exit(1)
contents = d.get('flowContents', {})
name = contents.get('name')
if name != 'R2Dfly Migration':
    print(f'  flowContents.name is {name!r}, not \"R2Dfly Migration\"')
    sys.exit(1)
types = [p.get('type', '') for p in contents.get('processors', [])]
missing = [n for n in expected if not any(t.endswith(n) for t in types)]
if missing:
    print('  the export is missing: ' + ', '.join(missing))
    sys.exit(1)
" < "$EXPORTED" || EXPORT_RC=$?
  if [[ $EXPORT_RC -ne 0 ]]; then
    echo "error: refusing to overwrite $BASELINE - the exported flow failed the checks above." >&2
    echo "       The export is at $EXPORTED if you want to look at it." >&2
    exit 1
  fi
  # An export is taken from the LIVE flow, so every property a migration run has set is baked into
  # it - migration-id in particular, which RedisScanReader checkpoints against and
  # SearchIndexExporter/Rehydrator namespace their cached definitions with. A baseline carrying a
  # real one makes the next deploy-to-nifi.sh import start out already "checkpointed" for a run
  # that has nothing to do with it.
  BAKED_IDS="$(py3 "
import json, sys
d = json.load(sys.stdin)
for p in d.get('flowContents', {}).get('processors', []):
    value = (p.get('properties') or {}).get('migration-id')
    if value:
        print(f\"    {p.get('name')}: {value}\")
" < "$EXPORTED")" || true
  cp "$BASELINE" "$BASELINE.bak"
  cp "$EXPORTED" "$BASELINE"
  rm -f "$EXPORTED"
  echo "  previous baseline saved to $BASELINE.bak"
  echo "  wrote $BASELINE"
  if [[ -n "$BAKED_IDS" ]]; then
    echo "warning: the new baseline has a previous run's migration-id baked into it:" >&2
    echo "$BAKED_IDS" >&2
    echo "warning: every flow imported from it will start out checkpointed against that run. Restore the" >&2
    echo "         previous baseline with: cp $BASELINE.bak $BASELINE" >&2
  fi
fi

echo
echo "=================================================="
echo "[$(date '+%Y-%m-%d %H:%M:%S %Z')] Live Phase wiring summary"
echo "=================================================="
report_processor() {
  if [[ "$1" == "true" ]]; then
    echo "  $2 created ($3)"
  else
    echo "  $2 already present ($3)"
  fi
}
report_processor "$CREATED_CONSUMER" "RedisKeyspaceEventConsumer:" "$PROC_CONSUMER"
report_processor "$CREATED_FETCH" "RedisSingleKeyFetch:       " "$PROC_FETCH"
report_processor "$CREATED_DELETE" "DeleteRedisKey:            " "$PROC_DELETE"
echo "  RedisBatchWriter reused as the live path's writer ($PROC_WRITER)"
report_reconciliation_signals
echo
echo "Nothing was started - the Live Phase comes up with the rest of the flow. Next:"
echo "  ./continuous-migration.sh --source-connection-string redis://... --target-connection-string rediss://..."
