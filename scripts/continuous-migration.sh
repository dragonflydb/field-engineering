#!/usr/bin/env bash
# One-command Redis -> Dragonfly continuous migration: validates source/target connectivity,
# reports each side's product and version (INFO SERVER) - which also decides whether to enable the
# --dfly-to-dfly fast path - confirms the source actually emits keyspace notifications, builds and
# deploys the processor NAR, starts NiFi if needed, wires a Live Phase into the flow (keyspace
# notifications by default, PSYNC replication with --live-source replication, or reconcile passes
# alone with --live-source reconcile), and then runs the same initial snapshot simple-migration.sh
# runs - which is what starts the whole flow, Live Phase included. It exits with NiFi still
# running: the Live Phase and MigrationReconciler keep applying source changes to the target until
# stop-continuous-migration.sh stops them.
#
# simple-migration.sh is the snapshot-only tool - use that one when a single one-time copy is all
# you want and nothing should keep running afterward.
#
# With the keyspace live source, events lost while the pub/sub connection is down or the
# consumer's queue is full are counted but never replayed; MigrationReconciler's passes repair
# that gap (a SAMPLE pass finds part of it each time, a FULL pass all of it). Read the LIMITATIONS
# section in --help before planning a cutover, and use cutover.sh to check it is safe to switch.
set -euo pipefail

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "$PROJECT_ROOT/scripts/version.sh"
echo "==> r2dfly version $R2DFLY_VERSION"
source "$PROJECT_ROOT/scripts/redis-lib.sh"
source "$PROJECT_ROOT/scripts/nifi-lib.sh"
source "$PROJECT_ROOT/scripts/cluster-lib.sh"

usage() {
  cat <<EOF
Usage: $(basename "$0") --source-connection-string S --target-connection-string S [options]

Runs an initial snapshot AND leaves a keyspace-notification-driven Live Phase running, so
changes made on the source after the snapshot keep landing on the target. Stop it with
stop-continuous-migration.sh. For a one-time copy that exits when it's done, use
simple-migration.sh instead.

Required:
  --source-connection-string S  redis://[:password@]host:port[/db] (or rediss:// for TLS -
                                 a rediss:// scheme automatically enables TLS to that side,
                                 no separate flag needed). For --source-connection-mode
                                 cluster, a comma-separated seed-node list instead, e.g.
                                 redis://host1:port1,redis://host2:port2
  --target-connection-string S  same format, for the Dragonfly target

Live Phase options:
  --reconcile-mode MODE          SAMPLE (default) or FULL, MigrationReconciler's standing check (env
                                 RECONCILE_MODE; FULL is the default with --live-source reconcile).
                                 A DBSIZE drop always starts a FULL pass.
  --reconcile-interval-ms N      time between reconcile passes (env RECONCILE_INTERVAL_MS, default: 600000)
  --reconcile-sample-size N      keys drawn from each side per SAMPLE pass (env RECONCILE_SAMPLE_SIZE,
                                 default: 1000)
  --reconcile-spare-target-keys MODE
                                 which target keys with no source key the reconciler leaves in place
                                 instead of deleting (env RECONCILE_SPARE_TARGET_KEYS): NONE (default,
                                 delete them all, which is how a source FLUSHALL reaches the target),
                                 ALL_KEYS, SPARED_PREFIXES or SPARED_TYPES. Use it when the target held
                                 data of its own before the migration.
  --reconcile-spared-prefixes L  comma-separated target key prefixes kept with SPARED_PREFIXES (env
                                 RECONCILE_SPARED_PREFIXES)
  --reconcile-spared-types L     comma-separated types kept with SPARED_TYPES, e.g. hash,ReJSON-RL (env
                                 RECONCILE_SPARED_TYPES)
  --live-source SOURCE           keyspace (default) or replication (env LIVE_SOURCE). replication
                                 follows the source as a replica (PSYNC): it sees every write,
                                 including JSON/TopK/Bloom module commands that publish no keyspace
                                 notification, resumes after a restart with a partial resync, and
                                 takes its own snapshot instead of RedisScanReader. A cluster source
                                 gets one replica connection per master; a failover continues the
                                 shard's stream on the promoted replica, a new master gets a snapshot
                                 of its own keys, and resharded keys are copied as they move. The
                                 source must accept PSYNC from NiFi (managed services often block it).
                                 reconcile has no change stream: each reconcile pass copies what
                                 differs, so changes land within one --reconcile-interval-ms. It is
                                 the rollback path after cutover, with Dragonfly as the source and
                                 the old Redis as the target (Dragonfly publishes only expiry
                                 notifications and does not serve PSYNC). See cutover.sh --help.
  --keyspace-pattern P           pub/sub channel pattern the keyspace-event consumer subscribes
                                 to (env KEYSPACE_PATTERN, default: the processor's own default,
                                 __keyevent@*__:*, which covers every database on the source).
                                 Narrow it only if you know exactly which keyevent channels you
                                 need - anything it doesn't match is never seen at all.
  --event-types LIST             comma-separated keyspace event types to act on, e.g. set,del,expired
                                 (env EVENT_TYPES, default: unset - every event type the pattern
                                 delivers)
  --max-queue-depth N            how many events the consumer buffers internally before it starts
                                 dropping them (env MAX_QUEUE_DEPTH, default: the processor's own
                                 default, 10000). Dropped events are counted as "Keyspace Events
                                 Dropped (Queue Full)" and are NOT replayed later.
  --skip-keyspace-check          skip STAGE 1's notify-keyspace-events pre-flight on the source
                                 (env SKIP_KEYSPACE_CHECK, default: false). The check is the only
                                 thing that turns a misconfigured source into a clear error here
                                 rather than a processor that never starts. Skip it for a source
                                 that blocks CONFIG (ElastiCache): the consumer then only warns
                                 that it could not read the setting and starts anyway. A readable
                                 setting without 'A' and 'E' still stops the consumer at schedule
                                 time in STAGE 8, which surfaces only as a NiFi bulletin.
  --require-config-check         make the consumer refuse to start when it cannot read
                                 notify-keyspace-events (env REQUIRE_CONFIG_CHECK, default: false,
                                 which only warns)
  --reconciliation-signals       route the consumer's topology_drift relationship to a NiFi funnel
                                 queue instead of auto-terminating it (env RECONCILIATION_SIGNALS,
                                 default: false). The queue is durable and can be read back over
                                 NiFi's REST API, but nothing consumes it - limitation 4 below is
                                 still open - so this keeps the drift signals for inspection and
                                 nothing more. Re-running without the flag deletes the queue,
                                 which NiFi refuses while FlowFiles are still sitting in it.

Optional:
  --toml-file FILE               load settings from a TOML config file instead of/alongside
                                 flags (env TOML_FILE). FILE is looked up as given first (a
                                 path relative to the current directory, or absolute); if
                                 that doesn't exist, it's looked up in scripts/config/ next -
                                 that's where the sample configs below live, and the natural
                                 place to keep your own. Any flag also given on the command
                                 line overrides the corresponding TOML setting, regardless of
                                 where --toml-file appears among the other flags. See
                                 scripts/config/*.toml for annotated examples (a hefty-box
                                 cluster-source config, a prefix-filtered one) and
                                 docs/quickstart.md for the full key reference. The Live Phase
                                 settings above live in a [live] section of that file.
  --source-connection-mode M    standalone, sentinel, or cluster (env SOURCE_CONNECTION_MODE,
                                 default: standalone). cluster runs a pre-flight topology
                                 health check and cluster-aware key-count reconciliation
                                 (full 16384-slot coverage, no failed/mid-migration nodes)
                                 before anything is configured or started.
  --target-connection-mode M    same, for the target. A pre-provisioned Dragonfly cluster
                                 ("swarm") target only - this tool verifies the target
                                 cluster's slots are already fully assigned and healthy, it
                                 never bootstraps/provisions them.
  --source-require-tls          force TLS to the source (implied automatically by a
                                 rediss:// source connection string)
  --target-require-tls          force TLS to the target (implied automatically by a
                                 rediss:// target connection string)
  --nifi-container NAME         container to run NiFi in (env NIFI_CONTAINER_NAME,
                                 default: nifi-redis-migration)
  --migration-id ID              checkpoint id forwarded to run-r2dfly.sh (env MIGRATION_ID,
                                 default: a fresh id each run, e.g. r2dfly-1717000000) - also
                                 namespaces SearchIndexExporter/SearchIndexRehydrator's cached
                                 definitions, so overriding it only makes sense alongside
                                 --nifi-user/--nifi-password for resuming a specific prior run's
                                 checkpoint
  --nifi-user USER              use existing NiFi credentials instead of reading the
  --nifi-password PASSWORD      auto-generated ones from the container's logs
  --cpus N                      CPU limit for the NiFi container (env NIFI_CPUS, default: none -
                                 only applies when the container is first created)
  --memory SIZE                 memory limit for the NiFi container, e.g. 4g (env NIFI_MEMORY,
                                 default: none - only applies when the container is first
                                 created; NiFi's JVM max heap is derived from this automatically
                                 unless NIFI_JVM_HEAP_MAX is also set)
  --parallelism N                concurrent tasks driven through the scan/read side of the flow
                                 (RedisScanReader/RedisTypeDeserializer/ModuleTypeHandler) and
                                 RedisScanReader's Partition Count (env PARALLELISM, default: 1)
  --writer-concurrency N          concurrent tasks for RedisBatchWriter, the write side (env
                                 WRITER_CONCURRENCY, default: 1)
  --key-types LIST               comma-separated Redis types to scan/migrate, forwarded as-is
                                 to run-r2dfly.sh (env KEY_TYPES, default: run-r2dfly.sh's own
                                 default - every core and module type, each copied or
                                 dead-lettered with its reason). Accepts
                                 the real Redis type strings, or case-insensitive aliases: json
                                 (ReJSON-RL), topk (TopK-TYPE), sortedset (zset), streams
                                 (stream). See run-r2dfly.sh --help for the full type/TopK
                                 handling notes.
  --disallow-key-types LIST       comma-separated Redis types to exclude from whatever
                                 --key-types would otherwise include, forwarded as-is to
                                 run-r2dfly.sh (env DISALLOW_KEY_TYPES, default: unset/none
                                 excluded). Accepts the same type strings/aliases as --key-types
                                 above. See run-r2dfly.sh --help for exactly when this is applied
                                 relative to --topk-mode/--dfly-to-dfly.
  --prefix-deny-list LIST         comma-separated key prefixes to exclude, forwarded as-is to
                                 run-r2dfly.sh (env PREFIX_DENY_LIST, default: unset/no prefixes
                                 excluded). Checked before --prefix-only-list.
  --prefix-only-list LIST         comma-separated key prefixes to exclusively migrate, forwarded
                                 as-is to run-r2dfly.sh (env PREFIX_ONLY_LIST, default: unset/all
                                 prefixes). See run-r2dfly.sh --help for the full prefix-filter
                                 semantics.
  --topk-mode MODE               how to migrate TopK keys, forwarded as-is to run-r2dfly.sh
                                 (env TOPK_MODE, default: run-r2dfly.sh's own default - exact).
                                 See run-r2dfly.sh --help for the full exact/off explanation.
  --dfly-to-dfly                 force-enable run-r2dfly.sh's DUMP/RESTORE fast path (env
                                 DFLY_TO_DFLY=true). Normally decided automatically: STAGE 1
                                 below queries INFO SERVER on both sides and enables this on its
                                 own when both report the exact same dragonfly_version - pass
                                 this explicitly to force it on anyway (e.g. despite a detected
                                 version mismatch - DUMP payloads aren't portable across
                                 mismatched Dragonfly versions, so that's a real risk, not just
                                 a formality).
  --no-dfly-to-dfly              force-disable it instead, even if both sides auto-detect as
                                 matching-version Dragonfly (env DFLY_TO_DFLY=false)
  --max-source-latency-ms N      pause the scan while a page takes longer than N ms, forwarded to
                                 run-r2dfly.sh (env MAX_SOURCE_LATENCY_MS, default: 0, off)
  --max-source-ops-per-sec N     pause the scan while the source is above N ops/s, forwarded to
                                 run-r2dfly.sh (env MAX_SOURCE_OPS_PER_SEC, default: 0, off)
  --no-read-encoding             skip OBJECT ENCODING per scanned key, forwarded to run-r2dfly.sh
                                 (env READ_ENCODING=false)
  --claim-timeout-ms N           take over a dead node's scan partition after N ms, forwarded to
                                 run-r2dfly.sh (env CLAIM_TIMEOUT_MS, default: 300000)
  --source-read-from WHERE       master only (env SOURCE_READ_FROM, default: master). replica is
                                 refused here: a replica lags its master, so the Live Phase and the
                                 reconciler would copy values the stream has already moved past.
                                 Use simple-migration.sh for a replica-read one-time copy.
  --no-restore-fast-path         copy every core-type key with the typed read and write, forwarded
                                 to run-r2dfly.sh (env RESTORE_FAST_PATH=false, default: true -
                                 probe the target and use DUMP/RESTORE where it passes). See
                                 run-r2dfly.sh --help.
  --batch-size N                 RedisBatchWriter's default batch size, forwarded as-is to
                                 run-r2dfly.sh (env BATCH_SIZE, default: run-r2dfly.sh's own
                                 default - 50). See run-r2dfly.sh --help for the full per-type
                                 override list below and how they interact with this default.
  --batch-size-string N           override --batch-size for string keys only (env BATCH_SIZE_STRING)
  --batch-size-hash N             same, for hash keys (env BATCH_SIZE_HASH)
  --batch-size-list N             same, for list keys (env BATCH_SIZE_LIST)
  --batch-size-set N              same, for set keys (env BATCH_SIZE_SET)
  --batch-size-zset N             same, for sorted set (zset) keys (env BATCH_SIZE_ZSET)
  --batch-size-stream N           same, for stream keys (env BATCH_SIZE_STREAM)
  --module-batch-size N          ModuleTypeHandler's default batch size, forwarded as-is to
                                 run-r2dfly.sh (env MODULE_BATCH_SIZE, default: run-r2dfly.sh's
                                 own default - 50)
  --batch-size-json N              override --module-batch-size for ReJSON-RL keys only (env
                                 BATCH_SIZE_JSON)
  --batch-size-topk N              same, for TopK keys under --topk-mode exact, the default (env
                                 BATCH_SIZE_TOPK)
  --batch-size-bloom-cms N         same, for Bloom/Cuckoo Filter/CMS keys under --dfly-to-dfly
                                 (env BATCH_SIZE_BLOOM_CMS)
  --rename-prefix RULES         comma-separated old=new key prefix rules, e.g. user:=account:
                                 (env RENAME_PREFIX). Applied to the copy, the live phase, the
                                 reconciler and search index prefixes alike.
                                 See the Transforms section of docs/quickstart.md.
  --ttl-strategy S              preserve (default), strip or reset (env TTL_STRATEGY)
  --ttl-reset-offset-ms N       milliseconds added to each TTL under --ttl-strategy reset (env
                                 TTL_RESET_OFFSET_MS, default: 0)
  --transform-script FILE       a Groovy script run on every key record before it is written (env
                                 TRANSFORM_SCRIPT).
                                 See the Transforms section of docs/quickstart.md.
  --defaults                    skip the interactive resource/parallelism prompt and use the
                                 defaults above (env ASSUME_DEFAULTS)
  --disable-provenance          cap NiFi's provenance repository to a small fixed footprint
                                 instead of its 10GB-default cap (env DISABLE_PROVENANCE=true,
                                 default: true - already the default, this flag exists mainly
                                 for symmetry/explicitness). NiFi's provenance repository logs
                                 fine-grained per-FlowFile lineage events, so its disk usage
                                 grows with FlowFile *count*, independent of whether the
                                 migration is actually making progress - confirmed directly as
                                 the root cause of a real stuck migration, where a 7.6GB host's
                                 disk filled entirely (well before RedisBatchWriter itself ran
                                 out of room) and every write path in NiFi started failing with
                                 "No space left on device" in a loop, silently, with the target
                                 sitting at 0 keys/0 bytes written the whole time and no clearer
                                 error surfaced anywhere else. Matters more here than for a
                                 snapshot run: the Live Phase keeps producing FlowFiles for as
                                 long as it's left running. Restarts the NiFi container to apply
                                 the cap if it isn't already set (skipped if it already is -
                                 safe to pass on every run). See deploy-to-nifi.sh for the exact
                                 properties this changes.
  --no-disable-provenance        restore this project's own provenance repository defaults (1GB, full
                                 lineage/audit history) instead - only worth it if you actually
                                 want that history and the migration host has the disk for it
                                 (env DISABLE_PROVENANCE=false). Also restarts the container if
                                 a previous default-on run already capped it.
  --verbose                     show real container image pull/build/download output instead
                                 of a progress bar (env VERBOSE)
  -y, --yes                     don't prompt before stopping/clearing a pre-existing migration
  -h, --help                    this help

LIMITATIONS - read these before planning a cutover around continuous mode:
  1. If the keyspace pub/sub connection drops, events during the outage are lost; the consumer
     records "Keyspace Pub/Sub Disconnects" and "Keyspace Pub/Sub Downtime (ms)". Only
     MigrationReconciler repairs that gap: a SAMPLE pass finds part of it each time, a FULL pass
     all of it. cutover.sh ends with a clean FULL pass before it calls a cutover safe.
  2. If the consumer's internal queue fills (--max-queue-depth), events are dropped and counted
     as "Keyspace Events Dropped (Queue Full)", and repaired the same way.
  3. During the initial snapshot the Live Phase and the scanner both write to the target. The
     live path fetches the key's CURRENT value, so a live update can be overwritten by the
     scanner's older in-flight batch for the same key. That key stays stale until it changes
     again. This is a known narrow window in this first wiring pass.
  4. With --live-source keyspace, cluster topology drift is detected and counted, but nothing
     acts on it. The topology_drift relationship is auto-terminated by default;
     --reconciliation-signals queues it at a funnel instead, which keeps the signals but still
     leaves nothing reading them. --live-source replication follows failovers, resharding and
     new shards itself.
  5. The Live Phase starts together with the initial scan, when run-r2dfly.sh starts the flow,
     so changes made on the source between this script starting and that moment are not captured
     by the Live Phase (the initial snapshot covers whatever is on the source when it scans).
     Additionally, run-r2dfly.sh stops and starts the whole process group to apply
     configuration, so re-running a migration against a flow whose Live Phase was already
     running tears the pub/sub subscription down for that reconfigure window, and events during
     it are lost.
  6. RedisBatchWriter batches its writes: its deployed defaults are batch-size 50 and
     batch-timeout-ms 30000, so a single live change can wait up to 30 seconds on the target
     before it lands. That is throughput tuning, not a correctness bug, but it means
     "continuous" is not "immediate".

Example:
  $(basename "$0") \\
    --source-connection-string redis://source-host:6379 \\
    --target-connection-string rediss://default:password@target-host:6385
EOF
}

SOURCE_CONNECTION_STRING=""
TARGET_CONNECTION_STRING=""
SOURCE_CONNECTION_MODE="${SOURCE_CONNECTION_MODE:-standalone}"
TARGET_CONNECTION_MODE="${TARGET_CONNECTION_MODE:-standalone}"
SOURCE_REQUIRE_TLS="false"
TARGET_REQUIRE_TLS="false"
NIFI_CONTAINER_NAME="${NIFI_CONTAINER_NAME:-nifi-redis-migration}"
NIFI_USER="${NIFI_USER:-}"
NIFI_PASS="${NIFI_PASS:-}"
NIFI_CPUS="${NIFI_CPUS:-}"
NIFI_MEMORY="${NIFI_MEMORY:-}"
PARALLELISM="${PARALLELISM:-1}"
WRITER_CONCURRENCY="${WRITER_CONCURRENCY:-1}"
KEY_TYPES="${KEY_TYPES:-}"
DISALLOW_KEY_TYPES="${DISALLOW_KEY_TYPES:-}"
PREFIX_DENY_LIST="${PREFIX_DENY_LIST:-}"
PREFIX_ONLY_LIST="${PREFIX_ONLY_LIST:-}"
TOPK_MODE="${TOPK_MODE:-}"
# Left unset (as opposed to "true"/"false") means "decide automatically from the STAGE 1
# server-type detection below"; --dfly-to-dfly/--no-dfly-to-dfly (or the env var) pin it instead.
DFLY_TO_DFLY="${DFLY_TO_DFLY:-}"
RESTORE_FAST_PATH="${RESTORE_FAST_PATH:-true}"
MAX_SOURCE_LATENCY_MS="${MAX_SOURCE_LATENCY_MS:-0}"
MAX_SOURCE_OPS_PER_SEC="${MAX_SOURCE_OPS_PER_SEC:-0}"
READ_ENCODING="${READ_ENCODING:-true}"
CLAIM_TIMEOUT_MS="${CLAIM_TIMEOUT_MS:-300000}"
SOURCE_READ_FROM="${SOURCE_READ_FROM:-master}"
# All left unset by default (as opposed to run-r2dfly.sh's own global --batch-size/
# --module-batch-size, which do have real numeric defaults) - unset here means "let
# run-r2dfly.sh apply its own default", forwarded only when actually set (see RUN_ARGS below).
BATCH_SIZE="${BATCH_SIZE:-}"
BATCH_SIZE_STRING="${BATCH_SIZE_STRING:-}"
BATCH_SIZE_HASH="${BATCH_SIZE_HASH:-}"
BATCH_SIZE_LIST="${BATCH_SIZE_LIST:-}"
BATCH_SIZE_SET="${BATCH_SIZE_SET:-}"
BATCH_SIZE_ZSET="${BATCH_SIZE_ZSET:-}"
BATCH_SIZE_STREAM="${BATCH_SIZE_STREAM:-}"
MODULE_BATCH_SIZE="${MODULE_BATCH_SIZE:-}"
BATCH_SIZE_JSON="${BATCH_SIZE_JSON:-}"
BATCH_SIZE_TOPK="${BATCH_SIZE_TOPK:-}"
BATCH_SIZE_BLOOM_CMS="${BATCH_SIZE_BLOOM_CMS:-}"
RENAME_PREFIX="${RENAME_PREFIX:-}"
TTL_STRATEGY="${TTL_STRATEGY:-}"
TTL_RESET_OFFSET_MS="${TTL_RESET_OFFSET_MS:-}"
TRANSFORM_SCRIPT="${TRANSFORM_SCRIPT:-}"
# Unset means "leave the RedisKeyspaceEventConsumer processor's own default in place" - STAGE 7
# sends JSON null for each of these, which is how the NiFi API explicitly clears an optional
# property back to its default rather than inheriting a previous run's value.
KEYSPACE_PATTERN="${KEYSPACE_PATTERN:-}"
EVENT_TYPES="${EVENT_TYPES:-}"
MAX_QUEUE_DEPTH="${MAX_QUEUE_DEPTH:-}"
SKIP_KEYSPACE_CHECK="${SKIP_KEYSPACE_CHECK:-false}"
REQUIRE_CONFIG_CHECK="${REQUIRE_CONFIG_CHECK:-false}"
LIVE_SOURCE="${LIVE_SOURCE:-keyspace}"
RECONCILE_MODE="${RECONCILE_MODE:-}"
RECONCILE_INTERVAL_MS="${RECONCILE_INTERVAL_MS:-600000}"
RECONCILE_SAMPLE_SIZE="${RECONCILE_SAMPLE_SIZE:-1000}"
RECONCILE_SPARE_TARGET_KEYS="${RECONCILE_SPARE_TARGET_KEYS:-NONE}"
RECONCILE_SPARED_PREFIXES="${RECONCILE_SPARED_PREFIXES:-}"
RECONCILE_SPARED_TYPES="${RECONCILE_SPARED_TYPES:-}"
RECONCILIATION_SIGNALS="${RECONCILIATION_SIGNALS:-false}"
ASSUME_DEFAULTS="${ASSUME_DEFAULTS:-false}"
DISABLE_PROVENANCE="${DISABLE_PROVENANCE:-true}"
RESOURCE_FLAGS_GIVEN="false"
VERBOSE="${VERBOSE:-false}"
ASSUME_YES="false"
TOML_FILE="${TOML_FILE:-}"
MIGRATION_ID="${MIGRATION_ID:-r2dfly-$(date +%s)}"

# Gives a clear error for a flag missing its value (e.g. a copy-paste that dropped an
# argument) instead of a raw "$2: unbound variable" from set -u.
require_value() {
  if [[ $# -lt 2 ]]; then
    echo "error: $1 requires a value" >&2
    usage; exit 1
  fi
}

# resolve_toml_path <file> - <file> as given first (relative to cwd, or absolute), else
# scripts/config/<file> - that's the "default place to look" the sample configs live in.
resolve_toml_path() {
  local f="$1"
  if [[ -f "$f" ]]; then
    echo "$f"; return 0
  fi
  if [[ -f "$PROJECT_ROOT/scripts/config/$f" ]]; then
    echo "$PROJECT_ROOT/scripts/config/$f"; return 0
  fi
  return 1
}

# load_toml_config <path> - parses a TOML config (via the toolbox image's python3, which has
# tomllib built in - verified against the actual alpine:3.20 base this project's toolbox image
# uses, python 3.12) and eval's the settings it contains as this script's own variables, using
# the exact same names the flags below assign to - so a TOML setting behaves identically to
# having passed the equivalent flag, just applied earlier (any flag given on the command line
# still overrides it, since the normal flag-parsing loop runs after this and simply reassigns).
# Unknown sections/keys are warned about on stderr (likely a typo) rather than silently ignored.
load_toml_config() {
  local path="$1" out
  if ! out="$(toolbox_run python3 -c "$(cat <<'PYEOF'
import sys, tomllib, shlex

MAPPING = {
    ("source", "connection-string"): "SOURCE_CONNECTION_STRING",
    ("source", "connection-mode"): "SOURCE_CONNECTION_MODE",
    ("source", "require-tls"): "SOURCE_REQUIRE_TLS",
    ("target", "connection-string"): "TARGET_CONNECTION_STRING",
    ("target", "connection-mode"): "TARGET_CONNECTION_MODE",
    ("target", "require-tls"): "TARGET_REQUIRE_TLS",
    ("nifi", "container"): "NIFI_CONTAINER_NAME",
    ("nifi", "user"): "NIFI_USER",
    ("nifi", "password"): "NIFI_PASS",
    ("resources", "cpus"): "NIFI_CPUS",
    ("resources", "memory"): "NIFI_MEMORY",
    ("resources", "parallelism"): "PARALLELISM",
    ("resources", "writer-concurrency"): "WRITER_CONCURRENCY",
    ("migration", "key-types"): "KEY_TYPES",
    ("migration", "disallow-key-types"): "DISALLOW_KEY_TYPES",
    ("migration", "prefix-deny-list"): "PREFIX_DENY_LIST",
    ("migration", "prefix-only-list"): "PREFIX_ONLY_LIST",
    ("migration", "topk-mode"): "TOPK_MODE",
    ("migration", "dfly-to-dfly"): "DFLY_TO_DFLY",
    ("migration", "restore-fast-path"): "RESTORE_FAST_PATH",
    ("migration", "max-source-latency-ms"): "MAX_SOURCE_LATENCY_MS",
    ("migration", "max-source-ops-per-sec"): "MAX_SOURCE_OPS_PER_SEC",
    ("migration", "read-encoding"): "READ_ENCODING",
    ("migration", "claim-timeout-ms"): "CLAIM_TIMEOUT_MS",
    ("source", "read-from"): "SOURCE_READ_FROM",
    ("migration", "batch-size"): "BATCH_SIZE",
    ("migration", "batch-size-string"): "BATCH_SIZE_STRING",
    ("migration", "batch-size-hash"): "BATCH_SIZE_HASH",
    ("migration", "batch-size-list"): "BATCH_SIZE_LIST",
    ("migration", "batch-size-set"): "BATCH_SIZE_SET",
    ("migration", "batch-size-zset"): "BATCH_SIZE_ZSET",
    ("migration", "batch-size-stream"): "BATCH_SIZE_STREAM",
    ("migration", "module-batch-size"): "MODULE_BATCH_SIZE",
    ("migration", "batch-size-json"): "BATCH_SIZE_JSON",
    ("migration", "batch-size-topk"): "BATCH_SIZE_TOPK",
    ("migration", "batch-size-bloom-cms"): "BATCH_SIZE_BLOOM_CMS",
    ("transform", "rename-prefix"): "RENAME_PREFIX",
    ("transform", "ttl-strategy"): "TTL_STRATEGY",
    ("transform", "ttl-reset-offset-ms"): "TTL_RESET_OFFSET_MS",
    ("transform", "script"): "TRANSFORM_SCRIPT",
    ("live", "keyspace-pattern"): "KEYSPACE_PATTERN",
    ("live", "event-types"): "EVENT_TYPES",
    ("live", "max-queue-depth"): "MAX_QUEUE_DEPTH",
    ("live", "skip-keyspace-check"): "SKIP_KEYSPACE_CHECK",
    ("live", "require-config-check"): "REQUIRE_CONFIG_CHECK",
    ("live", "source"): "LIVE_SOURCE",
    ("live", "reconcile-mode"): "RECONCILE_MODE",
    ("live", "reconcile-interval-ms"): "RECONCILE_INTERVAL_MS",
    ("live", "reconcile-sample-size"): "RECONCILE_SAMPLE_SIZE",
    ("live", "reconcile-spare-target-keys"): "RECONCILE_SPARE_TARGET_KEYS",
    ("live", "reconcile-spared-prefixes"): "RECONCILE_SPARED_PREFIXES",
    ("live", "reconcile-spared-types"): "RECONCILE_SPARED_TYPES",
    ("live", "reconciliation-signals"): "RECONCILIATION_SIGNALS",
    ("run", "defaults"): "ASSUME_DEFAULTS",
    ("run", "verbose"): "VERBOSE",
    ("run", "yes"): "ASSUME_YES",
    ("run", "migration-id"): "MIGRATION_ID",
    ("run", "disable-provenance"): "DISABLE_PROVENANCE",
}
RESOURCE_KEYS = {("resources", k) for k in ("cpus", "memory", "parallelism", "writer-concurrency")}

try:
    data = tomllib.load(sys.stdin.buffer)
except tomllib.TOMLDecodeError as e:
    print(f"invalid TOML: {e}", file=sys.stderr)
    sys.exit(1)

resource_field_present = False
for (section, key), varname in MAPPING.items():
    section_data = data.get(section)
    if not isinstance(section_data, dict) or key not in section_data:
        continue
    value = section_data[key]
    value = "true" if value is True else "false" if value is False else str(value)
    print(f"{varname}={shlex.quote(value)}")
    if (section, key) in RESOURCE_KEYS:
        resource_field_present = True

if resource_field_present:
    print("RESOURCE_FLAGS_GIVEN=true")

known_keys_by_section = {}
for section, key in MAPPING:
    known_keys_by_section.setdefault(section, set()).add(key)
for section, contents in data.items():
    if section not in known_keys_by_section:
        print(f"warning: unrecognized TOML section [{section}] in config - ignored", file=sys.stderr)
        continue
    if not isinstance(contents, dict):
        continue
    for key in contents:
        if key not in known_keys_by_section[section]:
            print(f"warning: unrecognized TOML key '{key}' in [{section}] - ignored", file=sys.stderr)
PYEOF
)" < "$path")"; then
    echo "error: failed to parse TOML config '$path'" >&2
    exit 1
  fi
  eval "$out"
}

# --toml-file is handled as its own pre-pass, stripped out of "$@" here, so the settings it
# loads become this script's baseline BEFORE the normal flag-parsing loop below runs - any
# other flag (wherever it appears in the actual command line) then simply overrides that
# baseline the same way it always would, since the loop doesn't know or care where a value
# came from.
ARGS=("$@")
FILTERED_ARGS=()
i=0
while [[ $i -lt ${#ARGS[@]} ]]; do
  if [[ "${ARGS[$i]}" == "--toml-file" ]]; then
    if [[ $((i + 1)) -ge ${#ARGS[@]} ]]; then
      echo "error: --toml-file requires a value" >&2; usage; exit 1
    fi
    TOML_FILE="${ARGS[$((i + 1))]}"
    i=$((i + 2))
    continue
  fi
  FILTERED_ARGS+=("${ARGS[$i]}")
  i=$((i + 1))
done
# A zero-element array expanded as "${arr[@]}" trips "unbound variable" under set -u on this
# project's oldest supported bash (macOS's stock 3.2) - only fixed in bash 4.4+. Guard it
# instead of assuming --toml-file always leaves other args behind (e.g. `--toml-file f.toml`
# alone, with nothing else on the command line, is a valid and expected way to run this).
if [[ ${#FILTERED_ARGS[@]} -gt 0 ]]; then
  set -- "${FILTERED_ARGS[@]}"
else
  set --
fi

if [[ -n "$TOML_FILE" ]]; then
  TOML_PATH="$(resolve_toml_path "$TOML_FILE")" || {
    echo "error: TOML config '$TOML_FILE' not found (looked for it as given, and under $PROJECT_ROOT/scripts/config/)" >&2
    exit 1
  }
  echo "==> loading settings from $TOML_PATH"
  redis_lib_pick_runtime
  load_toml_config "$TOML_PATH"
fi

while [[ $# -gt 0 ]]; do
  case "$1" in
    --source-connection-string) require_value "$@"; SOURCE_CONNECTION_STRING="$2"; shift 2 ;;
    --target-connection-string) require_value "$@"; TARGET_CONNECTION_STRING="$2"; shift 2 ;;
    --source-connection-mode) require_value "$@"; SOURCE_CONNECTION_MODE="$2"; shift 2 ;;
    --target-connection-mode) require_value "$@"; TARGET_CONNECTION_MODE="$2"; shift 2 ;;
    --source-require-tls) SOURCE_REQUIRE_TLS="true"; shift ;;
    --target-require-tls) TARGET_REQUIRE_TLS="true"; shift ;;
    --nifi-container) require_value "$@"; NIFI_CONTAINER_NAME="$2"; shift 2 ;;
    --migration-id) require_value "$@"; MIGRATION_ID="$2"; shift 2 ;;
    --nifi-user) require_value "$@"; NIFI_USER="$2"; shift 2 ;;
    --nifi-password) require_value "$@"; NIFI_PASS="$2"; shift 2 ;;
    --cpus) require_value "$@"; NIFI_CPUS="$2"; RESOURCE_FLAGS_GIVEN="true"; shift 2 ;;
    --memory) require_value "$@"; NIFI_MEMORY="$2"; RESOURCE_FLAGS_GIVEN="true"; shift 2 ;;
    --parallelism) require_value "$@"; PARALLELISM="$2"; RESOURCE_FLAGS_GIVEN="true"; shift 2 ;;
    --writer-concurrency) require_value "$@"; WRITER_CONCURRENCY="$2"; RESOURCE_FLAGS_GIVEN="true"; shift 2 ;;
    --key-types) require_value "$@"; KEY_TYPES="$2"; shift 2 ;;
    --disallow-key-types) require_value "$@"; DISALLOW_KEY_TYPES="$2"; shift 2 ;;
    --prefix-deny-list) require_value "$@"; PREFIX_DENY_LIST="$2"; shift 2 ;;
    --prefix-only-list) require_value "$@"; PREFIX_ONLY_LIST="$2"; shift 2 ;;
    --topk-mode) require_value "$@"; TOPK_MODE="$2"; shift 2 ;;
    --dfly-to-dfly) DFLY_TO_DFLY="true"; shift ;;
    --no-dfly-to-dfly) DFLY_TO_DFLY="false"; shift ;;
    --no-restore-fast-path) RESTORE_FAST_PATH="false"; shift ;;
    --max-source-latency-ms) require_value "$@"; MAX_SOURCE_LATENCY_MS="$2"; shift 2 ;;
    --max-source-ops-per-sec) require_value "$@"; MAX_SOURCE_OPS_PER_SEC="$2"; shift 2 ;;
    --no-read-encoding) READ_ENCODING="false"; shift ;;
    --claim-timeout-ms) require_value "$@"; CLAIM_TIMEOUT_MS="$2"; shift 2 ;;
    --source-read-from) require_value "$@"; SOURCE_READ_FROM="$2"; shift 2 ;;
    --batch-size) require_value "$@"; BATCH_SIZE="$2"; shift 2 ;;
    --batch-size-string) require_value "$@"; BATCH_SIZE_STRING="$2"; shift 2 ;;
    --batch-size-hash) require_value "$@"; BATCH_SIZE_HASH="$2"; shift 2 ;;
    --batch-size-list) require_value "$@"; BATCH_SIZE_LIST="$2"; shift 2 ;;
    --batch-size-set) require_value "$@"; BATCH_SIZE_SET="$2"; shift 2 ;;
    --batch-size-zset) require_value "$@"; BATCH_SIZE_ZSET="$2"; shift 2 ;;
    --batch-size-stream) require_value "$@"; BATCH_SIZE_STREAM="$2"; shift 2 ;;
    --module-batch-size) require_value "$@"; MODULE_BATCH_SIZE="$2"; shift 2 ;;
    --batch-size-json) require_value "$@"; BATCH_SIZE_JSON="$2"; shift 2 ;;
    --batch-size-topk) require_value "$@"; BATCH_SIZE_TOPK="$2"; shift 2 ;;
    --batch-size-bloom-cms) require_value "$@"; BATCH_SIZE_BLOOM_CMS="$2"; shift 2 ;;
    --rename-prefix) require_value "$@"; RENAME_PREFIX="$2"; shift 2 ;;
    --ttl-strategy) require_value "$@"; TTL_STRATEGY="$2"; shift 2 ;;
    --ttl-reset-offset-ms) require_value "$@"; TTL_RESET_OFFSET_MS="$2"; shift 2 ;;
    --transform-script) require_value "$@"; TRANSFORM_SCRIPT="$2"; shift 2 ;;
    --keyspace-pattern) require_value "$@"; KEYSPACE_PATTERN="$2"; shift 2 ;;
    --event-types) require_value "$@"; EVENT_TYPES="$2"; shift 2 ;;
    --max-queue-depth) require_value "$@"; MAX_QUEUE_DEPTH="$2"; shift 2 ;;
    --skip-keyspace-check) SKIP_KEYSPACE_CHECK="true"; shift ;;
    --require-config-check) REQUIRE_CONFIG_CHECK="true"; shift ;;
    --live-source) require_value "$@"; LIVE_SOURCE="$2"; shift 2 ;;
    --reconcile-mode) require_value "$@"; RECONCILE_MODE="$2"; shift 2 ;;
    --reconcile-interval-ms) require_value "$@"; RECONCILE_INTERVAL_MS="$2"; shift 2 ;;
    --reconcile-sample-size) require_value "$@"; RECONCILE_SAMPLE_SIZE="$2"; shift 2 ;;
    --reconcile-spare-target-keys) require_value "$@"; RECONCILE_SPARE_TARGET_KEYS="$2"; shift 2 ;;
    --reconcile-spared-prefixes) require_value "$@"; RECONCILE_SPARED_PREFIXES="$2"; shift 2 ;;
    --reconcile-spared-types) require_value "$@"; RECONCILE_SPARED_TYPES="$2"; shift 2 ;;
    --reconciliation-signals) RECONCILIATION_SIGNALS="true"; shift ;;
    --defaults) ASSUME_DEFAULTS="true"; shift ;;
    --disable-provenance) DISABLE_PROVENANCE="true"; shift ;;
    --no-disable-provenance) DISABLE_PROVENANCE="false"; shift ;;
    --verbose) VERBOSE="true"; shift ;;
    -y|--yes) ASSUME_YES="true"; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "unknown argument: $1" >&2; usage; exit 1 ;;
  esac
done

echo "==> mode: continuous (initial snapshot, then an ongoing keyspace-notification sync that keeps running after this script exits - stop it with stop-continuous-migration.sh)"
if [[ -z "$SOURCE_CONNECTION_STRING" || -z "$TARGET_CONNECTION_STRING" ]]; then
  echo "error: --source-connection-string and --target-connection-string are required" >&2
  usage; exit 1
fi
if ! [[ "$PARALLELISM" =~ ^[0-9]+$ ]] || [[ "$PARALLELISM" -lt 1 ]]; then
  echo "error: --parallelism must be a positive integer (got '$PARALLELISM')" >&2
  usage; exit 1
fi
if ! [[ "$WRITER_CONCURRENCY" =~ ^[0-9]+$ ]] || [[ "$WRITER_CONCURRENCY" -lt 1 ]]; then
  echo "error: --writer-concurrency must be a positive integer (got '$WRITER_CONCURRENCY')" >&2
  usage; exit 1
fi
# A sample can miss a change, and with --live-source reconcile the passes are the only change source.
if [[ -z "$RECONCILE_MODE" ]]; then
  if [[ "$LIVE_SOURCE" == "reconcile" ]]; then RECONCILE_MODE="FULL"; else RECONCILE_MODE="SAMPLE"; fi
fi
RECONCILE_SPARE_TARGET_KEYS="$(tr '[:lower:]' '[:upper:]' <<< "$RECONCILE_SPARE_TARGET_KEYS")"
case "$RECONCILE_SPARE_TARGET_KEYS" in
  NONE|ALL_KEYS) ;;
  SPARED_PREFIXES) [[ -n "$RECONCILE_SPARED_PREFIXES" ]] || { echo "error: --reconcile-spare-target-keys SPARED_PREFIXES needs --reconcile-spared-prefixes" >&2; exit 1; } ;;
  SPARED_TYPES) [[ -n "$RECONCILE_SPARED_TYPES" ]] || { echo "error: --reconcile-spare-target-keys SPARED_TYPES needs --reconcile-spared-types" >&2; exit 1; } ;;
  *) echo "error: --reconcile-spare-target-keys must be NONE, ALL_KEYS, SPARED_PREFIXES or SPARED_TYPES (got '$RECONCILE_SPARE_TARGET_KEYS')" >&2; usage; exit 1 ;;
esac
if [[ "$SOURCE_READ_FROM" != "master" ]]; then
  echo "error: --source-read-from $SOURCE_READ_FROM is not allowed with a Live Phase: a replica lags its master, so" >&2
  echo "       a key re-read after a change can come back with the value from before it. Use simple-migration.sh" >&2
  echo "       --source-read-from replica for a one-time copy." >&2
  exit 1
fi
if [[ -n "$MAX_QUEUE_DEPTH" ]]; then
  if ! [[ "$MAX_QUEUE_DEPTH" =~ ^[0-9]+$ ]] || [[ "$MAX_QUEUE_DEPTH" -lt 1 ]]; then
    echo "error: --max-queue-depth must be a positive integer (got '$MAX_QUEUE_DEPTH')" >&2
    usage; exit 1
  fi
fi
SKIP_KEYSPACE_CHECK="$(tr '[:upper:]' '[:lower:]' <<< "$SKIP_KEYSPACE_CHECK")"
RECONCILIATION_SIGNALS="$(tr '[:upper:]' '[:lower:]' <<< "$RECONCILIATION_SIGNALS")"
SOURCE_CONNECTION_MODE="$(tr '[:upper:]' '[:lower:]' <<< "$SOURCE_CONNECTION_MODE")"
TARGET_CONNECTION_MODE="$(tr '[:upper:]' '[:lower:]' <<< "$TARGET_CONNECTION_MODE")"
case "$SOURCE_CONNECTION_MODE" in
  standalone|sentinel|cluster) ;;
  *) echo "error: --source-connection-mode must be standalone, sentinel, or cluster (got '$SOURCE_CONNECTION_MODE')" >&2; usage; exit 1 ;;
esac
case "$TARGET_CONNECTION_MODE" in
  standalone|sentinel|cluster) ;;
  *) echo "error: --target-connection-mode must be standalone, sentinel, or cluster (got '$TARGET_CONNECTION_MODE')" >&2; usage; exit 1 ;;
esac

# A rediss:// scheme already says TLS is required - no need to also pass
# --source-require-tls/--target-require-tls separately in that case.
if [[ "$SOURCE_CONNECTION_STRING" == rediss://* ]]; then
  SOURCE_REQUIRE_TLS="true"
fi
if [[ "$TARGET_CONNECTION_STRING" == rediss://* ]]; then
  TARGET_REQUIRE_TLS="true"
fi

export NIFI_CONTAINER_NAME
export VERBOSE
export DISABLE_PROVENANCE
redis_lib_pick_runtime
nifi_lib_check_disk_space

SOURCE_CONTAINER="$(redis_lib_extract_host "$SOURCE_CONNECTION_STRING")"
TARGET_CONTAINER="$(redis_lib_extract_host "$TARGET_CONNECTION_STRING")"

redis_dbsize() {
  local out
  # Guard + fallback-to-0 mirrors cluster-lib.sh's own DBSIZE handling (cluster_lib_verify,
  # cluster_lib_dbsize_sum_nodes) and this script's own TOTAL_QUEUED below: a transient
  # connection blip here would otherwise abort the whole script under set -e/pipefail.
  out="$(redis_cli "$1" "$2" DBSIZE 2>/dev/null | tr -d '\r')" || true
  [[ "$out" =~ ^[0-9]+$ ]] || out=0
  echo "$out"
}

echo "=================================================="
echo "[$(date '+%Y-%m-%d %H:%M:%S %Z')] STAGE 1/9: Validating source and target connectivity, detecting server type, checking keyspace notifications"
echo "=================================================="
check_connection "source" "$SOURCE_CONTAINER" "$SOURCE_CONNECTION_STRING"
check_connection "target" "$TARGET_CONTAINER" "$TARGET_CONNECTION_STRING"

SOURCE_SERVER_KIND="$(redis_lib_detect_product_kind "$SOURCE_CONTAINER" "$SOURCE_CONNECTION_STRING")"
TARGET_SERVER_KIND="$(redis_lib_detect_product_kind "$TARGET_CONTAINER" "$TARGET_CONNECTION_STRING")"
echo "  source: $(redis_lib_product_label "$SOURCE_SERVER_KIND")"
echo "  target: $(redis_lib_product_label "$TARGET_SERVER_KIND")"

if [[ -z "$DFLY_TO_DFLY" ]]; then
  if [[ "$SOURCE_SERVER_KIND" == dragonfly:* && "$TARGET_SERVER_KIND" == dragonfly:* ]]; then
    SOURCE_DFLY_VERSION="${SOURCE_SERVER_KIND#dragonfly:}"
    TARGET_DFLY_VERSION="${TARGET_SERVER_KIND#dragonfly:}"
    if [[ "$SOURCE_DFLY_VERSION" == "$TARGET_DFLY_VERSION" ]]; then
      DFLY_TO_DFLY="true"
      echo "  both sides are Dragonfly $SOURCE_DFLY_VERSION - enabling --dfly-to-dfly (DUMP/RESTORE fast path for ReJSON-RL/TopK/Bloom/CMS keys)"
    else
      DFLY_TO_DFLY="false"
      echo "  both sides are Dragonfly but versions differ ($SOURCE_DFLY_VERSION vs $TARGET_DFLY_VERSION) - NOT auto-enabling --dfly-to-dfly (DUMP payloads aren't portable across mismatched versions); pass --dfly-to-dfly explicitly to force it anyway"
    fi
  else
    DFLY_TO_DFLY="false"
  fi
fi

# Runs after the --dfly-to-dfly decision above because two of the gaps this warns about (Bloom
# and CMS) depend on it rather than on the target's own command support - see
# redis_lib_warn_capability_gaps. Warnings go to stderr and never abort the run: a capable source
# paired with a less capable target is a legitimate migration for every other key type.
SOURCE_CAPS="$(redis_lib_detect_capabilities "$SOURCE_CONTAINER" "$SOURCE_CONNECTION_STRING")"
TARGET_CAPS="$(redis_lib_detect_capabilities "$TARGET_CONTAINER" "$TARGET_CONNECTION_STRING")"
SOURCE_INDEX_COUNT="$(redis_lib_count_search_indexes "$SOURCE_CONTAINER" "$SOURCE_CONNECTION_STRING" "$SOURCE_CAPS")"
echo "  source module support: ${SOURCE_CAPS:-none detected}  (search indexes: $SOURCE_INDEX_COUNT)"
echo "  target module support: ${TARGET_CAPS:-none detected}"
redis_lib_warn_capability_gaps "$SOURCE_CAPS" "$TARGET_CAPS" "$DFLY_TO_DFLY" "$SOURCE_INDEX_COUNT"

# get_dbsize <mode> <container> <connstr> - lightweight key count, cluster-aware (sums across
# masters) when mode is "cluster". Used below for the end-of-run summary, where topology
# health has already been gated by cluster_lib_verify at the start of this stage.
get_dbsize() {
  local mode="$1" container="$2" connstr="$3"
  if [[ "$mode" == "cluster" ]]; then
    cluster_lib_dbsize_sum "$container" "$connstr"
  else
    redis_dbsize "$container" "$connstr"
  fi
}

# A cluster side gets a full pre-flight check (topology health + full slot coverage), not just
# a key count - cluster_lib_verify aborts the script (via set -e, since it returns 1 on
# failure) before anything is configured or started if the cluster isn't healthy.
if [[ "$SOURCE_CONNECTION_MODE" == "cluster" ]]; then
  echo "  verifying source cluster topology"
  SOURCE_DBSIZE_START="$(cluster_lib_verify "source" "$SOURCE_CONTAINER" "$SOURCE_CONNECTION_STRING")"
else
  SOURCE_DBSIZE_START="$(redis_dbsize "$SOURCE_CONTAINER" "$SOURCE_CONNECTION_STRING")"
fi
if [[ "$TARGET_CONNECTION_MODE" == "cluster" ]]; then
  echo "  verifying target cluster topology"
  TARGET_DBSIZE_START="$(cluster_lib_verify "target" "$TARGET_CONTAINER" "$TARGET_CONNECTION_STRING")"
else
  TARGET_DBSIZE_START="$(redis_dbsize "$TARGET_CONTAINER" "$TARGET_CONNECTION_STRING")"
fi
echo "  source currently has $SOURCE_DBSIZE_START keys"
echo "  target currently has $TARGET_DBSIZE_START keys"

case "$LIVE_SOURCE" in
  keyspace|replication|reconcile) ;;
  *) echo "error: --live-source must be keyspace, replication or reconcile (got '$LIVE_SOURCE')" >&2; exit 1 ;;
esac
if [[ "$LIVE_SOURCE" != "keyspace" ]]; then
  echo "  live source: $LIVE_SOURCE - keyspace notifications are not needed"
elif [[ "$SKIP_KEYSPACE_CHECK" != "true" ]]; then
  KEYSPACE_CHECK_RC=0
  KEYSPACE_EVENTS_VALUE="$(redis_lib_check_keyspace_events "$SOURCE_CONTAINER" "$SOURCE_CONNECTION_STRING")" || KEYSPACE_CHECK_RC=$?
  if [[ $KEYSPACE_CHECK_RC -eq 0 ]]; then
    echo "  source keyspace notifications: OK"
  elif [[ $KEYSPACE_CHECK_RC -eq 2 && "$REQUIRE_CONFIG_CHECK" != "true" ]]; then
    echo "warning: could not read the source's notify-keyspace-events (CONFIG GET answered: ${KEYSPACE_EVENTS_VALUE:-<nothing>})." >&2
    echo "         Continuing on the assumption that a managed service enables it in its parameter group." >&2
    echo "         If the Live Phase copies nothing, check that setting first. --require-config-check makes this an error." >&2
  else
    echo "error: the source's notify-keyspace-events is '${KEYSPACE_EVENTS_VALUE:-<empty>}' - the Live Phase needs it to contain both 'A' (every key-event class) and 'E' (keyevent channels), or it sees nothing at all" >&2
    echo "       Enable it with: CONFIG SET notify-keyspace-events AE" >&2
    echo "       Managed services (ElastiCache, MemoryDB and friends) reject CONFIG SET - set the" >&2
    echo "       equivalent parameter-group value there instead and wait for it to apply." >&2
    echo "       The setting must also persist across restarts (redis.conf / the parameter group," >&2
    echo "       not just a runtime CONFIG SET): a source that loses it on a failover silently" >&2
    echo "       stops feeding the Live Phase, with no error on either side." >&2
    echo "       --skip-keyspace-check bypasses this check, but it doesn't make the requirement go" >&2
    echo "       away - it just moves the failure to STAGE 8, where a misconfigured source shows up" >&2
    echo "       only as a NiFi bulletin on a processor that never reaches RUNNING." >&2
    exit 1
  fi
else
  echo "warning: --skip-keyspace-check given - the source's notify-keyspace-events setting was not verified. If it is readable and lacks 'A' or 'E', RedisKeyspaceEventConsumer will fail at schedule time in STAGE 8 instead; if CONFIG is blocked, it starts with a warning." >&2
fi

echo
echo "=================================================="
echo "[$(date '+%Y-%m-%d %H:%M:%S %Z')] STAGE 2/9: Container resources and migration parallelism"
echo "=================================================="
if [[ "$RESOURCE_FLAGS_GIVEN" != "true" && "$ASSUME_DEFAULTS" != "true" ]]; then
  if [[ -t 0 ]]; then
    read -r -p "Use default container resources (no CPU/memory limit) and parallelism (1x)? [Y/n] " REPLY
    if [[ "$REPLY" == [nN]* ]]; then
      read -r -p "  CPU limit for the NiFi container, e.g. 2 (blank = no limit): " NIFI_CPUS
      read -r -p "  Memory limit for the NiFi container, e.g. 4g (blank = no limit): " NIFI_MEMORY
      read -r -p "  Migration parallelism / partition count [1]: " REPLY_PARALLELISM
      PARALLELISM="${REPLY_PARALLELISM:-1}"
      read -r -p "  Writer concurrency [1]: " REPLY_WRITER
      WRITER_CONCURRENCY="${REPLY_WRITER:-1}"
      if ! [[ "$PARALLELISM" =~ ^[0-9]+$ ]] || [[ "$PARALLELISM" -lt 1 ]]; then
        echo "error: parallelism must be a positive integer (got '$PARALLELISM')" >&2; exit 1
      fi
      if ! [[ "$WRITER_CONCURRENCY" =~ ^[0-9]+$ ]] || [[ "$WRITER_CONCURRENCY" -lt 1 ]]; then
        echo "error: writer concurrency must be a positive integer (got '$WRITER_CONCURRENCY')" >&2; exit 1
      fi
    fi
  else
    echo "  non-interactive shell - using defaults (pass --cpus/--memory/--parallelism/--writer-concurrency to customize)"
  fi
fi
export NIFI_CPUS NIFI_MEMORY
echo "  cpus=${NIFI_CPUS:-<none>}  memory=${NIFI_MEMORY:-<none>}  parallelism=$PARALLELISM  writer-concurrency=$WRITER_CONCURRENCY"

echo
echo "=================================================="
echo "[$(date '+%Y-%m-%d %H:%M:%S %Z')] STAGE 3/9: Starting NiFi and deploying the processor NAR"
echo "=================================================="
"$PROJECT_ROOT/scripts/deploy-to-nifi.sh"

# Read now, not at STAGE 5, so the connection-info message below can show how to log in.
nifi_lib_require_credentials "$NIFI_CONTAINER_NAME"

# NiFi's self-signed cert's SAN list only covers localhost/127.0.0.1/the container's own
# internal hostname (see docs/TUTORIAL.md) - a browser on a different machine than this one
# (e.g. you're SSH'd into a remote migration host) needs that exact hostname mapped to this
# machine's IP in its own /etc/hosts, or it hits "Invalid SNI" rather than reaching NiFi at
# all. Printed unconditionally since it's harmless when everything's local (you can just
# ignore it and use localhost:8443 as usual).
#
# The suggested IP has to be this machine's *public*, internet-routable address, not a local/
# private one - the whole point is a browser on a genuinely different machine (e.g. a laptop
# reaching a remote EC2 migration host over SSH) resolving the hostname to something it can
# actually route to, and a private IP (what hostname -I/ipconfig getifaddr report) is only
# reachable from inside the same private network. curl ifconfig.me asks an external service
# what address this host's traffic is actually seen coming from, which is the same address a
# browser anywhere else on the internet would need to reach it at. Falls back to the
# private-IP detection (still useful if this really is a same-machine/same-LAN setup, or
# ifconfig.me is unreachable - e.g. no outbound internet from this host) rather than leaving
# the placeholder unconditionally.
NIFI_INTERNAL_HOSTNAME="$(runtime_exec "$NIFI_CONTAINER_NAME" hostname || true)"
THIS_HOST_IP="$(curl -s --max-time 3 ifconfig.me 2>/dev/null || true)"
[[ "$THIS_HOST_IP" =~ ^[0-9]{1,3}(\.[0-9]{1,3}){3}$ ]] || THIS_HOST_IP=""
# `|| true` right before the closing paren (not just on `hostname`'s own redirect) - under
# pipefail, a host without GNU hostname's -I flag (e.g. macOS's BSD hostname) makes the whole
# pipeline "fail" even though awk itself succeeds trivially on empty input, and this assignment
# sits as the right-hand side of `&&` - the one list position set -e does NOT exempt - so
# without this, a plain fallback failing would abort the whole script instead of falling
# through to the next line.
[[ -z "$THIS_HOST_IP" ]] && THIS_HOST_IP="$(hostname -I 2>/dev/null | awk '{print $1}' || true)"
[[ -z "$THIS_HOST_IP" ]] && THIS_HOST_IP="$(ipconfig getifaddr en0 2>/dev/null || true)"
[[ -z "$THIS_HOST_IP" ]] && THIS_HOST_IP="<this machine's IP>"
if [[ -n "$NIFI_INTERNAL_HOSTNAME" ]]; then
  echo
  echo "To connect to the NiFi server please add $NIFI_INTERNAL_HOSTNAME to your /etc/hosts file mapping it to $THIS_HOST_IP and use this URL: https://$NIFI_INTERNAL_HOSTNAME:8443  You can authenticate with USER: $NIFI_USER and PASSWORD: $NIFI_PASS"
fi

echo
if [[ -t 0 ]]; then
  read -r -p "Press Enter once you've confirmed you can reach the NiFi UI to continue... " _
else
  echo "  non-interactive shell - continuing without waiting for UI confirmation"
fi

# Stashed now, before STAGE 4 below rewrites localhost/127.0.0.1 to the NiFi container's own
# host-gateway alias: simple-troubleshoot.sh's reachability checks run from the host/toolbox
# side (see redis_cli in redis-lib.sh), same as this script's own STAGE 1 check_connection
# above, so they need the original, host-reachable connection strings, not the
# container-network-namespace-adapted ones.
nifi_lib_save_state "$NIFI_CONTAINER_NAME" "$NIFI_STATE_FILE_PATH" \
  SOURCE_CONNECTION_STRING SOURCE_CONNECTION_MODE \
  TARGET_CONNECTION_STRING TARGET_CONNECTION_MODE \
  MIGRATION_ID

echo
echo "=================================================="
echo "[$(date '+%Y-%m-%d %H:%M:%S %Z')] STAGE 4/9: Adapting localhost URLs for the NiFi container"
echo "=================================================="
# NiFi runs in its own container with its own network namespace, so "localhost"/"127.0.0.1"
# in a connection string means "the host machine" from where this script runs, but means
# "myself" from inside the NiFi container. Detect that mismatch by actually testing whether
# the NiFi container can open a TCP connection to the address as given, and only rewrite it
# (to the runtime's own host-gateway alias - host.containers.internal for podman,
# host.docker.internal for docker, see deploy-to-nifi.sh's --add-host for the Docker Engine
# on Linux case) if that test fails.
HOST_GATEWAY_ALIAS="host.containers.internal"
[[ "$RUNTIME" == "docker" ]] && HOST_GATEWAY_ALIAS="host.docker.internal"
# The gateway alias isn't always reachable - confirmed directly on a rootless-podman/EC2 box
# using the default slirp4netns network: host.containers.internal resolved fine in the
# container's own /etc/hosts, but a TCP dial to it failed with "Network is unreachable" (not
# just "refused"), so the migration silently stayed pointed at localhost, unable to connect at
# all. This machine's own real IP(s) (what a genuinely separate machine on the network would use
# to reach it) worked instead, so try those next before giving up. `hostname -I` covers Linux;
# `ipconfig getifaddr en0` covers macOS (BSD hostname has no -I flag) for the case this script
# itself runs on a Mac talking to a local podman/docker daemon.
declare -a FALLBACK_HOSTS=("$HOST_GATEWAY_ALIAS")
for ip in $(hostname -I 2>/dev/null || true); do
  FALLBACK_HOSTS+=("$ip")
done
MAC_IP="$(ipconfig getifaddr en0 2>/dev/null || true)"
[[ -n "$MAC_IP" ]] && FALLBACK_HOSTS+=("$MAC_IP")
SOURCE_CONNECTION_STRING="$(adapt_connection_string_for_nifi source "$SOURCE_CONNECTION_STRING")"
TARGET_CONNECTION_STRING="$(adapt_connection_string_for_nifi target "$TARGET_CONNECTION_STRING")"

echo
echo "=================================================="
echo "[$(date '+%Y-%m-%d %H:%M:%S %Z')] STAGE 5/9: Authenticating with NiFi"
echo "=================================================="
echo "  authenticated as $NIFI_USER"
CONTAINER_NAME="$NIFI_CONTAINER_NAME"
nifi_lib_init

echo
echo "=================================================="
echo "[$(date '+%Y-%m-%d %H:%M:%S %Z')] STAGE 6/9: Checking for a pre-existing migration"
echo "=================================================="
# This has to happen BEFORE the Live Phase is wired and started (STAGES 7 and 8): clearing a
# pre-existing migration drops every queued FlowFile in the process group, and the Live Phase's
# captured keyspace events sit in those same queues. Run it afterwards and it would throw away
# exactly the events the Live Phase exists to collect.
#
# `|| true` throughout STAGE 6: under set -e/pipefail, a transient NiFi API hiccup would
# otherwise abort the script silently at whichever assignment hit it, before the deliberate
# error checks below (or the equally deliberate "no queue" fallback) ever get a chance to run.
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
  echo "error: no 'R2Dfly Migration' process group found - deploy-to-nifi.sh should have created it" >&2
  exit 1
fi

CONN_JSON="$(nifi_api_get "process-groups/$PG_ID/connections")" || true
TOTAL_QUEUED="$(py3 "
import json, sys
d = json.load(sys.stdin)
# queuedCount is a JSON string, and NiFi comma-formats it once it's large enough (e.g. '6,930'),
# not just the plain digit string ('0') int() alone can handle - strip separators first.
def queued(c):
    return int(c['status']['aggregateSnapshot']['queuedCount'].replace(',', ''))
print(sum(queued(c) for c in d['connections']))
" <<< "$CONN_JSON")" || true
[[ "$TOTAL_QUEUED" =~ ^[0-9]+$ ]] || TOTAL_QUEUED=0

if [[ "$TOTAL_QUEUED" -gt 0 ]]; then
  echo "  found $TOTAL_QUEUED FlowFiles queued from a previous run:"
  py3 "
import json, sys
d = json.load(sys.stdin)
for c in d['connections']:
    size = int(c['status']['aggregateSnapshot']['queuedCount'].replace(',', ''))
    if size > 0:
        name = c['component'].get('name') or (c['component']['source']['name'] + ' -> ' + c['component']['destination']['name'])
        print(f'    {name}: {size} queued')
" <<< "$CONN_JSON" || true
  if [[ "$ASSUME_YES" != "true" ]]; then
    if [[ -t 0 ]]; then
      read -r -p "  Any pre-existing migration will be stopped and its queued data cleared. Proceed? [Y/n] " REPLY
      if [[ "$REPLY" == [nN]* ]]; then
        echo "  aborted - nothing was changed."
        exit 1
      fi
    else
      echo "  non-interactive shell - proceeding automatically (pass --yes to suppress this notice)"
    fi
  fi

  echo "  stopping the flow and clearing queues"
  nifi_cli pg-stop -pgid "$PG_ID" || true
  sleep 3

  CONN_IDS_FILE="$(mktemp)"
  py3 "
import json, sys
d = json.load(sys.stdin)
for c in d['connections']:
    print(c['id'])
" > "$CONN_IDS_FILE" <<< "$CONN_JSON" || true
  while IFS= read -r conn_id; do
    [[ -n "$conn_id" ]] || continue
    RESP="$(nifi_api_post "flowfile-queues/$conn_id/drop-requests" '{}')" || true
    DROP_ID="$(py3 "import json,sys; print(json.load(sys.stdin)['dropRequest']['id'])" 2>/dev/null <<< "$RESP" || true)"
    if [[ -n "$DROP_ID" ]]; then
      for i in {1..15}; do
        STATUS="$(nifi_api_get "flowfile-queues/$conn_id/drop-requests/$DROP_ID" | py3 "import json,sys; d=json.load(sys.stdin)['dropRequest']; print('done' if d['finished'] else 'pending')" 2>/dev/null || true)"
        if [[ "$STATUS" == "done" ]]; then
          break
        fi
        sleep 1
      done
    fi
  done < "$CONN_IDS_FILE"
  rm -f "$CONN_IDS_FILE"
  echo "  queues cleared"
else
  echo "  no pre-existing migration state found"
fi

echo
echo "=================================================="
echo "[$(date '+%Y-%m-%d %H:%M:%S %Z')] STAGE 7/9: Wiring the Live Phase"
echo "=================================================="
# --no-export-baseline: the builder can write the project's own artifacts/r2dfly.json baseline as
# a side effect, and a user's migration run has no business rewriting a checked-in project
# artifact. An export taken mid-run would also have this run's connection strings, parallelism and
# Live Phase tuning baked into it, which is not what that baseline is supposed to represent.
BUILD_LIVE_ARGS=(--live-source "$LIVE_SOURCE")
[[ "$RECONCILIATION_SIGNALS" == "true" ]] && BUILD_LIVE_ARGS+=(--reconciliation-signals)
# ${arr+"${arr[@]}"}: expanding an empty array as "${arr[@]}" is an unbound-variable error under
# set -u on bash 3.2, the same trap the --toml-file filtering above guards against.
"$PROJECT_ROOT/scripts/build-live-phase-flow.sh" \
  --nifi-container "$NIFI_CONTAINER_NAME" \
  --nifi-user "$NIFI_USER" --nifi-password "$NIFI_PASS" \
  --no-export-baseline ${BUILD_LIVE_ARGS+"${BUILD_LIVE_ARGS[@]}"}

# One pass over the processor list for all three ids (instead of three separate py3 invocations
# re-parsing the same JSON) - each py3 call is a container exec via the toolbox, not free.
# Pre-seeding every name to '' keeps the '|'-joined field count constant, so the read below
# always lands each id in the right variable even when one processor is missing.
if [[ "$LIVE_SOURCE" != "replication" ]]; then
LIVE_PROC_LIST_JSON="$(nifi_api_get "process-groups/$PG_ID/processors")" || true
LIVE_PROC_IDS="$(echo "$LIVE_PROC_LIST_JSON" | py3 "
import json, sys
d = json.load(sys.stdin)
order = ['RedisKeyspaceEventConsumer', 'RedisSingleKeyFetch', 'DeleteRedisKey']
ids = {name: '' for name in order}
for p in d['processors']:
    t = p['component']['type']
    for name in order:
        if not ids[name] and t.endswith(name):
            ids[name] = p['component']['id']
            break
print('|'.join(ids[name] for name in order))
")" || true
IFS='|' read -r PROC_KEYSPACE PROC_FETCH PROC_DELETE <<< "$LIVE_PROC_IDS"
if [[ -z "$PROC_KEYSPACE" && "$LIVE_SOURCE" == "keyspace" ]]; then
  echo "error: could not find the RedisKeyspaceEventConsumer processor in $PG_ID - build-live-phase-flow.sh should have created it" >&2; exit 1
fi
if [[ -z "$PROC_FETCH" ]]; then
  echo "error: could not find the RedisSingleKeyFetch processor in $PG_ID - build-live-phase-flow.sh should have created it" >&2; exit 1
fi
if [[ -z "$PROC_DELETE" ]]; then
  echo "error: could not find the DeleteRedisKey processor in $PG_ID - build-live-phase-flow.sh should have created it" >&2; exit 1
fi
LIVE_PROCS_DOWNSTREAM_FIRST=("$PROC_DELETE:DeleteRedisKey" "$PROC_FETCH:RedisSingleKeyFetch")
[[ "$LIVE_SOURCE" == "keyspace" ]] && LIVE_PROCS_DOWNSTREAM_FIRST+=("$PROC_KEYSPACE:RedisKeyspaceEventConsumer")
else
REPL_PROC_IDS="$(nifi_api_get "process-groups/$PG_ID/processors" | py3 "
import json, sys
d = json.load(sys.stdin)
reader = deser = ''
for p in d['processors']:
    c = p['component']
    if c['type'].endswith('RedisReplicationReader'):
        reader = c['id']
    elif c['type'].endswith('RedisTypeDeserializer') and c['name'] == 'RedisTypeDeserializer (live)':
        deser = c['id']
print(reader + '|' + deser)
")" || true
IFS='|' read -r PROC_READER PROC_LIVE_DESER <<< "$REPL_PROC_IDS"
if [[ -z "$PROC_READER" || -z "$PROC_LIVE_DESER" ]]; then
  echo "error: could not find RedisReplicationReader and RedisTypeDeserializer (live) in $PG_ID - build-live-phase-flow.sh should have created them" >&2; exit 1
fi
LIVE_PROCS_DOWNSTREAM_FIRST=("$PROC_LIVE_DESER:RedisTypeDeserializer (live)" "$PROC_READER:RedisReplicationReader")
# Each run starts from a full snapshot. The saved offset only means something together with the
# keys queued behind it, and STAGE 6 has just dropped those (and the target may be a new one).
CLEAR_RESP="$(nifi_api_post "processors/$PROC_READER/state/clear-requests" '{}')" || true
if ! echo "$CLEAR_RESP" | py3 "import json,sys; json.load(sys.stdin)" >/dev/null 2>&1; then
  echo "error: could not clear RedisReplicationReader's saved replication offset: $CLEAR_RESP" >&2; exit 1
fi
echo "  cleared RedisReplicationReader's saved offset; this run starts with a full snapshot"
if [[ "$WRITER_CONCURRENCY" -gt 1 ]]; then
  echo "warning: --writer-concurrency $WRITER_CONCURRENCY lets two reads of one key be written out of order by" >&2
  echo "         different writer tasks; with --live-source replication, 1 is the setting that keeps every key exact." >&2
fi
fi
# The reconciler is what removes keys a FLUSHALL deleted, and it must not quietly sit INVALID while
# this run reports a healthy Live Phase, so it is checked with the rest.
PROC_RECONCILER="$(nifi_api_get "process-groups/$PG_ID/processors" | py3 "
import json, sys
print(next((p['component']['id'] for p in json.load(sys.stdin)['processors'] if p['component']['type'].endswith('MigrationReconciler')), ''))
")" || true
if [[ -z "$PROC_RECONCILER" ]]; then
  echo "error: could not find MigrationReconciler in $PG_ID - build-live-phase-flow.sh should have created it" >&2; exit 1
fi
# With --live-source replication the reconciler starts only once the reader's streams are connected, below.
[[ "$LIVE_SOURCE" != "replication" ]] && LIVE_PROCS_DOWNSTREAM_FIRST+=("$PROC_RECONCILER:MigrationReconciler")

if [[ "$LIVE_SOURCE" == "keyspace" ]]; then
echo "  keyspace-pattern=${KEYSPACE_PATTERN:-<processor default>}  event-types=${EVENT_TYPES:-<all>}  max-queue-depth=${MAX_QUEUE_DEPTH:-<processor default>}"
CONSUMER_VER="$(nifi_current_version "processors/$PROC_KEYSPACE")" || true
LIVE_PROPS="\"keyspace-pattern\":$(json_or_null "$KEYSPACE_PATTERN")"
LIVE_PROPS="$LIVE_PROPS,\"event-types\":$(json_or_null "$EVENT_TYPES")"
LIVE_PROPS="$LIVE_PROPS,\"max-queue-depth\":$(json_or_null "$MAX_QUEUE_DEPTH")"
LIVE_PROPS="$LIVE_PROPS,\"require-config-check\":\"$REQUIRE_CONFIG_CHECK\""
LIVE_BODY="{\"revision\":{\"version\":$CONSUMER_VER},\"component\":{\"id\":\"$PROC_KEYSPACE\",\"config\":{\"properties\":{$LIVE_PROPS}}}}"
nifi_api_put_checked "processors/$PROC_KEYSPACE" "$LIVE_BODY" > /dev/null
fi
echo "  reconcile-mode=$RECONCILE_MODE  reconcile-interval-ms=$RECONCILE_INTERVAL_MS  reconcile-sample-size=$RECONCILE_SAMPLE_SIZE"
echo "  reconcile-spare-target-keys=$RECONCILE_SPARE_TARGET_KEYS${RECONCILE_SPARED_PREFIXES:+  spared-prefixes=$RECONCILE_SPARED_PREFIXES}${RECONCILE_SPARED_TYPES:+  spared-types=$RECONCILE_SPARED_TYPES}"
RECONCILER_VER="$(nifi_current_version "processors/$PROC_RECONCILER")" || true
RECONCILER_PROPS="\"mode\":\"$RECONCILE_MODE\",\"pass-interval-ms\":\"$RECONCILE_INTERVAL_MS\",\"sample-size\":\"$RECONCILE_SAMPLE_SIZE\""
RECONCILER_PROPS="$RECONCILER_PROPS,\"spare-target-only-keys\":\"$RECONCILE_SPARE_TARGET_KEYS\""
RECONCILER_PROPS="$RECONCILER_PROPS,\"spared-prefixes\":$(json_or_null "$RECONCILE_SPARED_PREFIXES"),\"spared-types\":$(json_or_null "$RECONCILE_SPARED_TYPES")"
nifi_api_put_checked "processors/$PROC_RECONCILER" \
  "{\"revision\":{\"version\":$RECONCILER_VER},\"component\":{\"id\":\"$PROC_RECONCILER\",\"config\":{\"properties\":{$RECONCILER_PROPS}}}}" > /dev/null

# set_processor_state <proc-id> <STOPPED|DISABLED>
set_processor_state() {
  local ver
  ver="$(nifi_current_version "processors/$1")" || true
  nifi_api_put_checked "processors/$1/run-status" "{\"revision\":{\"version\":$ver},\"state\":\"$2\",\"disconnectedNodeAcknowledged\":false}" > /dev/null
}

# A repair sent before the replication reader's handshake can copy a key that is deleted before the
# handshake, and neither the reader's snapshot nor its stream would then remove it. So with
# --live-source replication the reconciler stays DISABLED through run-r2dfly.sh's pg-start and is
# started once every stream is connected. Every run sets the state it needs, so a run that stopped
# early cannot leave the reconciler disabled for the next one.
RECONCILER_WANTED="STOPPED"
[[ "$LIVE_SOURCE" == "replication" ]] && RECONCILER_WANTED="DISABLED"
RECONCILER_STATE="$(nifi_api_get "processors/$PROC_RECONCILER" | py3 "import json, sys; print(json.load(sys.stdin)['component']['state'])")" || true
[[ "$RECONCILER_STATE" != "$RECONCILER_WANTED" ]] && set_processor_state "$PROC_RECONCILER" "$RECONCILER_WANTED"
# A one-time copy (simple-migration.sh) disables the Live Phase processors; pg-start skips them until they are enabled.
for live_proc in "${LIVE_PROCS_DOWNSTREAM_FIRST[@]}"; do
  LIVE_PROC_ID="${live_proc%%:*}"
  if [[ "$(nifi_api_get "processors/$LIVE_PROC_ID" | py3 "import json, sys; print(json.load(sys.stdin)['component']['state'])")" == "DISABLED" ]]; then
    set_processor_state "$LIVE_PROC_ID" STOPPED
    echo "  ${live_proc#*:}: enabled again after a one-time copy"
  fi
done

# Wired, not started. The two connection-pool controller services these processors depend on are
# still blank and DISABLED at this point - deploy-to-nifi.sh leaves them that way deliberately
# (its "the two connection-pool services are expected to stay DISABLED/INVALID here" comment), and
# nothing configures or enables them until STAGE 8's run-r2dfly.sh does. NiFi refuses to start a
# processor whose required controller service is disabled and reports it INVALID, so trying to
# start the Live Phase here would fail outright on a first run. run-r2dfly.sh's own pg-start
# brings the whole process group up at the end, the three Live Phase processors included, which
# is where they actually come alive.
echo "  Live Phase wired - it starts with the rest of the flow in STAGE 8, once the connection pools are configured and enabled"

echo
echo "=================================================="
echo "[$(date '+%Y-%m-%d %H:%M:%S %Z')] STAGE 8/9: Initial snapshot and Live Phase start"
echo "=================================================="
RUN_ARGS=(
  --nifi-container "$NIFI_CONTAINER_NAME"
  --nifi-user "$NIFI_USER" --nifi-password "$NIFI_PASS"
  --migration-id "$MIGRATION_ID"
  --source-connection-string "$SOURCE_CONNECTION_STRING"
  --source-connection-mode "$SOURCE_CONNECTION_MODE"
  --target-connection-string "$TARGET_CONNECTION_STRING"
  --target-connection-mode "$TARGET_CONNECTION_MODE"
  --parallelism "$PARALLELISM"
  --writer-concurrency "$WRITER_CONCURRENCY"
  --start
)
[[ "$SOURCE_REQUIRE_TLS" == "true" ]] && RUN_ARGS+=(--source-require-tls)
[[ "$TARGET_REQUIRE_TLS" == "true" ]] && RUN_ARGS+=(--target-require-tls)
[[ -n "$KEY_TYPES" ]] && RUN_ARGS+=(--key-types "$KEY_TYPES")
[[ -n "$DISALLOW_KEY_TYPES" ]] && RUN_ARGS+=(--disallow-key-types "$DISALLOW_KEY_TYPES")
[[ -n "$PREFIX_DENY_LIST" ]] && RUN_ARGS+=(--prefix-deny-list "$PREFIX_DENY_LIST")
[[ -n "$PREFIX_ONLY_LIST" ]] && RUN_ARGS+=(--prefix-only-list "$PREFIX_ONLY_LIST")
[[ -n "$TOPK_MODE" ]] && RUN_ARGS+=(--topk-mode "$TOPK_MODE")
[[ "$DFLY_TO_DFLY" == "true" ]] && RUN_ARGS+=(--dfly-to-dfly)
[[ "$RESTORE_FAST_PATH" == "false" ]] && RUN_ARGS+=(--no-restore-fast-path)
RUN_ARGS+=(--max-source-latency-ms "$MAX_SOURCE_LATENCY_MS" --max-source-ops-per-sec "$MAX_SOURCE_OPS_PER_SEC")
RUN_ARGS+=(--claim-timeout-ms "$CLAIM_TIMEOUT_MS" --source-read-from "$SOURCE_READ_FROM")
[[ "$READ_ENCODING" == "false" ]] && RUN_ARGS+=(--no-read-encoding)
[[ -n "$BATCH_SIZE" ]] && RUN_ARGS+=(--batch-size "$BATCH_SIZE")
[[ -n "$BATCH_SIZE_STRING" ]] && RUN_ARGS+=(--batch-size-string "$BATCH_SIZE_STRING")
[[ -n "$BATCH_SIZE_HASH" ]] && RUN_ARGS+=(--batch-size-hash "$BATCH_SIZE_HASH")
[[ -n "$BATCH_SIZE_LIST" ]] && RUN_ARGS+=(--batch-size-list "$BATCH_SIZE_LIST")
[[ -n "$BATCH_SIZE_SET" ]] && RUN_ARGS+=(--batch-size-set "$BATCH_SIZE_SET")
[[ -n "$BATCH_SIZE_ZSET" ]] && RUN_ARGS+=(--batch-size-zset "$BATCH_SIZE_ZSET")
[[ -n "$BATCH_SIZE_STREAM" ]] && RUN_ARGS+=(--batch-size-stream "$BATCH_SIZE_STREAM")
[[ -n "$MODULE_BATCH_SIZE" ]] && RUN_ARGS+=(--module-batch-size "$MODULE_BATCH_SIZE")
[[ -n "$BATCH_SIZE_JSON" ]] && RUN_ARGS+=(--batch-size-json "$BATCH_SIZE_JSON")
[[ -n "$BATCH_SIZE_TOPK" ]] && RUN_ARGS+=(--batch-size-topk "$BATCH_SIZE_TOPK")
[[ -n "$BATCH_SIZE_BLOOM_CMS" ]] && RUN_ARGS+=(--batch-size-bloom-cms "$BATCH_SIZE_BLOOM_CMS")
[[ -n "$RENAME_PREFIX" ]] && RUN_ARGS+=(--rename-prefix "$RENAME_PREFIX")
[[ -n "$TTL_STRATEGY" ]] && RUN_ARGS+=(--ttl-strategy "$TTL_STRATEGY")
[[ -n "$TTL_RESET_OFFSET_MS" ]] && RUN_ARGS+=(--ttl-reset-offset-ms "$TTL_RESET_OFFSET_MS")
[[ -n "$TRANSFORM_SCRIPT" ]] && RUN_ARGS+=(--transform-script "$TRANSFORM_SCRIPT")

# Read from NiFi's own clock, which the reader's "connected at" gauge also uses.
NIFI_STARTED_AT="$(runtime_exec "$NIFI_CONTAINER_NAME" date +%s | tr -d '[:space:]')" || true
if ! [[ "$NIFI_STARTED_AT" =~ ^[0-9]+$ ]]; then
  echo "error: could not read the time inside $NIFI_CONTAINER_NAME (got '$NIFI_STARTED_AT')" >&2; exit 1
fi
RUN_MARKER="/tmp/r2dfly-run-$MIGRATION_ID"
runtime_exec "$NIFI_CONTAINER_NAME" touch "$RUN_MARKER" || true
TYPE_SKIPS_BEFORE="$(nifi_lib_type_filter_skips)"
"$PROJECT_ROOT/scripts/run-r2dfly.sh" "${RUN_ARGS[@]}"

processor_run_status() {
  nifi_api_get "processors/$1" | py3 "
import json, sys
d = json.load(sys.stdin)
print(d.get('status', {}).get('runStatus', ''))
"
}

# report_processor_failure <proc-id> <label> - dumps both validation errors AND recent bulletins
# for a processor that wouldn't start. Bulletins are the load-bearing half: a processor whose
# @OnScheduled throws never reaches RUNNING and has no validation errors at all, which is exactly
# what RedisKeyspaceEventConsumer does when the source's notify-keyspace-events setting is wrong.
# Without the bulletins that failure looks like a bare timeout with nothing to act on.
report_processor_failure() {
  local proc_id="$1" label="$2"
  echo "  $label validation errors:" >&2
  nifi_api_get "processors/$proc_id" | py3 "
import json, sys
d = json.load(sys.stdin)
errs = d.get('component', {}).get('validationErrors') or []
for e in errs:
    print(f'    {e}')
if not errs:
    print('    (none reported - see the bulletins below)')
" >&2 || true
  echo "  $label recent bulletins:" >&2
  nifi_api_get "flow/bulletin-board?limit=100" | py3 "
import json, sys
d = json.load(sys.stdin)
found = False
for b in d.get('bulletinBoard', {}).get('bulletins', []):
    inner = b.get('bulletin', {})
    if b.get('sourceId') == '$proc_id' or inner.get('sourceId') == '$proc_id':
        found = True
        print(f\"    [{inner.get('level', '')}] {inner.get('timestamp', '')} {inner.get('message', '')}\")
if not found:
    print('    (none)')
" >&2 || true
}

# start_and_wait_running <proc-id> <label> [timeout-seconds] - starts a processor and polls until
# NiFi actually reports it Running. The revision is re-read immediately before the write because
# every write to a component increments it and a stale one is rejected outright. Returns 1 on
# timeout so the caller decides what a failure means.
start_and_wait_running() {
  local proc_id="$1" label="$2" timeout="${3:-60}" waited=0 ver status
  ver="$(nifi_current_version "processors/$proc_id")" || true
  nifi_api_put "processors/$proc_id/run-status" "{\"revision\":{\"version\":$ver},\"state\":\"RUNNING\",\"disconnectedNodeAcknowledged\":false}" > /dev/null
  while true; do
    status="$(processor_run_status "$proc_id")" || status=""
    if [[ "$status" == "Running" ]]; then
      echo "  $label: Running"
      return 0
    fi
    if [[ "$waited" -ge "$timeout" ]]; then
      echo "error: $label did not reach RUNNING within ${timeout}s (last status: ${status:-unknown})" >&2
      return 1
    fi
    sleep 2
    waited=$((waited + 2))
  done
}

# run-r2dfly.sh stops the WHOLE process group to apply its configuration (`nifi_cli pg-stop -pgid
# $PG_ID`, its line 727) and starts it again at the end (`pg-start`, its line 1304), so the Live
# Phase comes up underneath this script rather than by anything here. This pass confirms it
# actually did, instead of assuming it. Checked downstream-first, and anything still stopped is
# started in that same order, so the consumer never emits a keyspace event into a chain whose next
# processor is stopped.
echo
echo "  verifying the Live Phase came up with the flow"
for live_proc in "${LIVE_PROCS_DOWNSTREAM_FIRST[@]}"; do
  LIVE_PROC_ID="${live_proc%%:*}"
  LIVE_PROC_LABEL="${live_proc#*:}"
  LIVE_PROC_STATUS="$(processor_run_status "$LIVE_PROC_ID")" || LIVE_PROC_STATUS=""
  if [[ "$LIVE_PROC_STATUS" == "Running" ]]; then
    echo "  $LIVE_PROC_LABEL: Running"
    continue
  fi
  echo "  $LIVE_PROC_LABEL: ${LIVE_PROC_STATUS:-unknown} - starting it"
  # A hard failure, never a warning: a consumer that silently isn't running is precisely the
  # failure continuous mode exists to avoid, and it would look identical to a quiet source.
  if ! start_and_wait_running "$LIVE_PROC_ID" "$LIVE_PROC_LABEL"; then
    report_processor_failure "$LIVE_PROC_ID" "$LIVE_PROC_LABEL"
    echo "error: the Live Phase is not running, so source changes are NOT being applied to the target. The initial snapshot above did complete. Run diagnose-r2dfly.sh for the full component state." >&2
    exit 1
  fi
done

if [[ "$LIVE_SOURCE" == "replication" ]]; then
  echo "  waiting for RedisReplicationReader's streams to connect before starting MigrationReconciler"
  replication_connected_at() {
    nifi_api_get "counters" | py3 "
import json, sys
print(max([int(c['valueCount']) for c in json.load(sys.stdin)['counters']['aggregateSnapshot']['counters']
           if c['name'] == 'Replication Streams Connected At (epoch seconds)' and not c['context'].startswith('All ')] or [0]))
"
  }
  CONNECT_WAITED=0
  until [[ "$(replication_connected_at || echo 0)" -ge "$NIFI_STARTED_AT" ]]; do
    if [[ "$CONNECT_WAITED" -ge 300 ]]; then
      report_processor_failure "$PROC_READER" "RedisReplicationReader"
      echo "error: RedisReplicationReader did not connect to every source master within 300s, so MigrationReconciler was not started." >&2
      exit 1
    fi
    sleep 2
    CONNECT_WAITED=$((CONNECT_WAITED + 2))
  done
  set_processor_state "$PROC_RECONCILER" STOPPED
  if ! start_and_wait_running "$PROC_RECONCILER" "MigrationReconciler"; then
    report_processor_failure "$PROC_RECONCILER" "MigrationReconciler"
    echo "error: MigrationReconciler is not running, so nothing repairs drift the replication stream cannot see." >&2
    exit 1
  fi
fi

echo
echo "=================================================="
echo "[$(date '+%Y-%m-%d %H:%M:%S %Z')] STAGE 9/9: Migration summary"
echo "=================================================="
SOURCE_DBSIZE_END="$(get_dbsize "$SOURCE_CONNECTION_MODE" "$SOURCE_CONTAINER" "$SOURCE_CONNECTION_STRING")"
TARGET_DBSIZE_END="$(get_dbsize "$TARGET_CONNECTION_MODE" "$TARGET_CONTAINER" "$TARGET_CONNECTION_STRING")"
MIGRATED=$(( TARGET_DBSIZE_END - TARGET_DBSIZE_START ))
echo "  mode: continuous"
echo "  source keys: $SOURCE_DBSIZE_END"
echo "  target keys: $TARGET_DBSIZE_END (was $TARGET_DBSIZE_START before this run)"
echo "  keys migrated this run: $MIGRATED"
# RedisDeadLetterWriter keeps one record per key it could not copy (a time series, a Bloom filter
# from Redis, a write that kept failing, ...), each with its reason.
# Records written since this run started, against the marker set before it; older ones are reported apart.
DEAD_LETTERS="$(runtime_exec "$NIFI_CONTAINER_NAME" sh -c "find /opt/nifi/nifi-current/r2dfly-dead-letter -type f -newer $RUN_MARKER 2>/dev/null | wc -l" | tr -d '[:space:]')" || true
DEAD_LETTERS_ALL="$(runtime_exec "$NIFI_CONTAINER_NAME" sh -c 'ls /opt/nifi/nifi-current/r2dfly-dead-letter 2>/dev/null | wc -l' | tr -d '[:space:]')" || true
if [[ "${DEAD_LETTERS:-0}" -gt 0 ]]; then
  echo "  keys NOT copied this run: $DEAD_LETTERS - one JSON record each, with the reason, in"
  echo "    $NIFI_CONTAINER_NAME:/opt/nifi/nifi-current/r2dfly-dead-letter"
fi
if [[ "${DEAD_LETTERS_ALL:-0}" -gt "${DEAD_LETTERS:-0}" ]]; then
  echo "  $(( DEAD_LETTERS_ALL - ${DEAD_LETTERS:-0} )) older dead-letter records from earlier runs are still in that directory"
fi
nifi_lib_report_type_filter_skips "$TYPE_SKIPS_BEFORE"
echo "  the initial snapshot is complete, and the Live Phase is still running."
echo "  NiFi keeps running unsupervised after this script exits, and the Live Phase keeps applying"
echo "  source changes to the target until it is stopped."
echo
echo "  LIMITATIONS - these are real:"
echo "    1. If the keyspace pub/sub connection drops, events during the outage are lost; the"
echo "       consumer records 'Keyspace Pub/Sub Disconnects' and 'Keyspace Pub/Sub Downtime (ms)'."
echo "       Only MigrationReconciler repairs that gap: a SAMPLE pass finds part of it each time, a"
echo "       FULL pass all of it. cutover.sh ends with a clean FULL pass before it calls a cutover safe."
echo "    2. If the consumer's internal queue fills (--max-queue-depth), events are dropped and"
echo "       counted as 'Keyspace Events Dropped (Queue Full)', and repaired the same way."
echo "    3. During the initial snapshot the Live Phase and the scanner both write to the target."
echo "       The live path fetches the key's CURRENT value, so a live update can be overwritten by"
echo "       the scanner's older in-flight batch for the same key. That key stays stale until it"
echo "       changes again. This is a known narrow window in this first wiring pass."
echo "    4. With --live-source keyspace, cluster topology drift is detected and counted but the"
echo "       topology_drift relationship is auto-terminated - nothing acts on it. --live-source"
echo "       replication follows failovers, resharding and new shards itself."
echo "    5. The Live Phase starts together with the initial scan, when run-r2dfly.sh starts the"
echo "       flow, so changes made on the source between this script starting and that moment are"
echo "       not captured by the Live Phase (the initial snapshot covers whatever is on the source"
echo "       when it scans). Additionally, run-r2dfly.sh stops and starts the whole process group"
echo "       to apply configuration, so re-running a migration against a flow whose Live Phase was"
echo "       already running tears the pub/sub subscription down for that reconfigure window, and"
echo "       events during it are lost."
echo "    6. RedisBatchWriter batches its writes: its deployed defaults are batch-size 50 and"
echo "       batch-timeout-ms 30000, so a single live change can wait up to 30 seconds on the"
echo "       target before it lands. That is throughput tuning, not a correctness bug, but it"
echo "       means 'continuous' is not 'immediate'."
echo
echo "  Stop the Live Phase with:"
echo "    ./stop-continuous-migration.sh --nifi-container $NIFI_CONTAINER_NAME --nifi-user $NIFI_USER --nifi-password <the password you used>"

echo
echo "Run simple-troubleshoot.sh if there appears to be any issue with the migration."
echo
echo "Done."
