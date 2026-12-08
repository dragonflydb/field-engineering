#!/usr/bin/env bash
# Configures the source/target connection details on an already-imported "R2Dfly
# Migration" flow (see deploy-to-nifi.sh / r2dfly.json), enables the resulting
# controller services, and offers to start the flow.
set -euo pipefail

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "$PROJECT_ROOT/scripts/version.sh"
echo "==> r2dfly version $R2DFLY_VERSION"
source "$PROJECT_ROOT/scripts/nifi-lib.sh"
source "$PROJECT_ROOT/scripts/redis-lib.sh"
source "$PROJECT_ROOT/scripts/cluster-lib.sh"
# Must be called from this true top level, before any trap of this script's own - see
# toolbox_lib_enable_reuse's comment in toolbox-lib.sh. Makes the DBSIZE poll loop below (and
# any per-node cluster call) reuse one toolbox container instead of spinning a fresh one per
# call, for any target not reachable via a local container exec (i.e. any real remote/cloud
# target).
toolbox_lib_enable_reuse

usage() {
  cat <<EOF
Usage: $(basename "$0") [options]

NiFi connection/auth:
  --nifi-container NAME        container running NiFi (env NIFI_CONTAINER_NAME, default: nifi-redis-migration)
  --nifi-user USER             NiFi single-user login username (env NIFI_USER)
  --nifi-password PASSWORD     NiFi single-user login password (env NIFI_PASS)
  --nifi-token TOKEN           use an existing bearer token instead of user/password (env NIFI_TOKEN)

Source:
  --source-connection-string S  e.g. redis://[:password@]host:port[/db] (env SOURCE_CONNECTION_STRING).
                                 For --source-connection-mode cluster, a comma-separated list of
                                 seed nodes instead, e.g. redis://host1:port1,redis://host2:port2
  --source-connection-mode M    standalone, sentinel, or cluster (env SOURCE_CONNECTION_MODE,
                                 default: standalone)
  --source-require-tls          require TLS to the source (env SOURCE_REQUIRE_TLS, default: false)

Files (paths inside the NiFi container; simple-migration.sh copies files in and out):
  --source-file PATH            read key records from a JSON-lines file instead of a source
                                 (env SOURCE_FILE). KeyRecordFileReader feeds RedisBatchWriter.
  --target-file PATH            write key records to a file instead of a target (env TARGET_FILE).
                                 KeyRecordFileWriter takes RedisBatchWriter's place. Module keys
                                 cannot be written to a file, so --key-types keeps only core types.
  --target-file-format F        jsonl (default) or resp (env TARGET_FILE_FORMAT)

Transforms, applied wherever keys are written, deleted, compared or indexed:
  --rename-prefix RULES         comma-separated old=new key prefix rules, e.g. user:=account:
                                 (env RENAME_PREFIX, default: none). The longest matching old prefix
                                 wins; a source key already under a new prefix is dead-lettered,
                                 since a renamed key would overwrite it.
  --ttl-strategy S              preserve (default), strip (no TTLs on the target) or reset (add
                                 --ttl-reset-offset-ms to each TTL) (env TTL_STRATEGY)
  --ttl-reset-offset-ms N       milliseconds added under --ttl-strategy reset (env
                                 TTL_RESET_OFFSET_MS, default: 0)
  --transform-script FILE       a Groovy script run on every key record before it is written, in a
                                 "Transform Hook" ExecuteGroovyScript processor placed in front of
                                 RedisBatchWriter (env TRANSFORM_SCRIPT).
                                 See the Transforms section of docs/quickstart.md.
                                 Turns off the RESTORE fast path, so every record is JSON.

Scan behavior:
  --key-types LIST              comma-separated Redis types to scan/migrate (env KEY_TYPES,
                                 default: every type below; each key is copied or dead-lettered
                                 with its reason: string,hash,set,zset,list,stream, and the module
                                 types ReJSON-RL,MBbloom--,MBbloomCF,CMSk-TYPE,TSDB-TYPE,TDIS-TYPE,
                                 graphdata,vectorset, which route through ModuleTypeHandler. TopK
                                 is handled separately, see --topk-mode). Accepts the real
                                 Redis type strings, or these case-insensitive aliases: json
                                 (ReJSON-RL), topk (TopK-TYPE), sortedset (zset), streams
                                 (stream), cuckoofilter/cf (MBbloomCF) - string/hash/list match
                                 themselves either way. The single value "all" (used alone, not
                                 combined with other types) expands to the default list above,
                                 which --topk-mode/--dfly-to-dfly then extend exactly as they
                                 would for the plain default (see below).
                                 Without --dfly-to-dfly, any type other than the default list
                                 above is rejected up front: MBbloom--/MBbloomCF/CMSk-TYPE
                                 (Bloom/Cuckoo Filter/CMS) only reconstruct via
                                 --dfly-to-dfly's DUMP/RESTORE fast path (verified directly,
                                 including a real DUMP/RESTORE round-trip of a Cuckoo Filter key
                                 between two current Dragonfly instances - note Cuckoo Filter
                                 support is itself version-gated on Dragonfly's side, e.g.
                                 present in df-v1.40.2 but not df-v1.39.0). With --dfly-to-dfly
                                 on, nothing is rejected here - an unsupported type just fails
                                 safely per-key at the processor instead
                                 (redis.incompatible.reason), the same runtime safety net
                                 Bloom/Cuckoo Filter/CMS already rely on.
  --disallow-key-types LIST      comma-separated Redis types to exclude from whatever
                                 --key-types would otherwise include (env DISALLOW_KEY_TYPES,
                                 default: unset/none excluded). Accepts the exact same real type
                                 strings/aliases as --key-types above, including "all". Applied
                                 as a final subtraction after --key-types' own default/"all"
                                 expansion AND the --topk-mode/--dfly-to-dfly auto-additions
                                 below, regardless of how a type got included - e.g. --key-types
                                 all --disallow-key-types stream,cf migrates everything the
                                 default list would, minus streams and Cuckoo Filter keys.
                                 Equivalent to --topk-mode off for TopK-TYPE specifically, since
                                 both just keep it out of the scan filter.
  --migration-id ID              checkpoint id RedisScanReader uses in the Cursor State Cache
                                 (env MIGRATION_ID, default: a fresh id each run, e.g.
                                 r2dfly-<timestamp>). Re-using an old id resumes/no-ops against
                                 a scan already marked complete for that id - see TUTORIAL.md's
                                 troubleshooting section. Pass one explicitly to intentionally
                                 resume an interrupted scan. Also names this run's log file,
                                 ../logs/<migration-id>.log (one level up from scripts/) - a
                                 mirror of every settings/activity line this script prints,
                                 kept after the terminal scrollback is gone.
  --prefix-deny-list LIST        comma-separated key prefixes to exclude (env PREFIX_DENY_LIST,
                                 default: unset/none). A key is skipped if it starts with any
                                 of these prefixes. Checked before --prefix-only-list.
  --prefix-only-list LIST        comma-separated key prefixes to exclusively migrate (env
                                 PREFIX_ONLY_LIST, default: unset/all prefixes). If set, a key
                                 is skipped unless it starts with one of these prefixes. Search
                                 index migration below is unaffected by this - it never touches
                                 the actual keyspace, so there's no temp-key prefix to worry
                                 about pairing this with anymore.
  --topk-mode MODE               how to migrate TopK keys (env TOPK_MODE, default: exact):
                                   exact - adds TopK-TYPE to the scan filter and lets
                                           ModuleTypeHandler reconstruct each key directly as it
                                           flows through the normal pipeline: exact counts via
                                           TOPK.INCRBY (chunked into <=100000-sized increments per
                                           item, since a real item's exact count can exceed
                                           TOPK.INCRBY's own per-call limit - verified live against
                                           production-scale data), or under --dfly-to-dfly, its
                                           DUMP/RESTORE fast path instead (also exact, and falls
                                           back to TOPK.INCRBY for any individual key where
                                           DUMP/RESTORE itself fails)
                                   off   - skip TopK keys entirely
                                 (There used to be a separate "approximate" mode reconstructing
                                 via TOPK.ADD, membership only, plus an "exact" mode that routed
                                 TopK-TYPE around this entirely via a Lua/zset-hash round-trip on
                                 the side - both retired once ModuleTypeHandler's own
                                 reconstruction became exact-count natively, making the
                                 distinction pointless.)
  --ignore-search-indexes        skip search index migration entirely (env
                                 IGNORE_SEARCH_INDEXES=true, default: false - search indexes
                                 are migrated by default). Driven by two NiFi processors already
                                 in the flow, run before the main flow starts (not after, unlike
                                 the old design - see SearchIndexRehydrator's own class doc for
                                 why that dependency went away): SearchIndexExporter runs
                                 FT._LIST/FT.INFO on the source and caches a normalized
                                 definition of each index (identical to what --topk-mode exact's
                                 doc above says about ModuleTypeHandler - all done directly in
                                 Java now, no Lua/temp keys involved); SearchIndexRehydrator
                                 reads the cache back and rebuilds each index with FT.CREATE on
                                 the target, broadcasting to every master node in cluster mode.
                                 Covers TEXT/NUMERIC/TAG/GEO/VECTOR fields - a VECTOR field
                                 FT.INFO didn't report a reconstructable algorithm/data_type/
                                 dim/distance_metric for is skipped, with a warning, but that's
                                 the only case that's not currently migrated.
  --index-overwrite BOOL         whether SearchIndexRehydrator rebuilds a target index that
                                 already exists (env INDEX_OVERWRITE, default: false): true
                                 drops it with FT.DROPINDEX and recreates it with FT.CREATE from
                                 the source's cached definition, false leaves the pre-existing
                                 target index as-is. Either way the conflict is logged as an
                                 error on the NiFi side, since it means the source and target
                                 definitions may differ.

Target:
  --target-connection-string S   same format as above (env TARGET_CONNECTION_STRING)
  --target-connection-mode M     standalone, sentinel, or cluster (env TARGET_CONNECTION_MODE,
                                 default: standalone) - a pre-provisioned Dragonfly cluster
                                 ("swarm") target only: this tool never bootstraps a target
                                 cluster's slot layout, only verifies it (see cluster-lib.sh)
  --target-require-tls           require TLS to the target (env TARGET_REQUIRE_TLS, default: false)

Parallelism (default configuration below runs everything single-threaded; raise these to drive
more throughput through the flow - see NIFI_REDIS_MIGRATION_SPEC.md section 7 for sizing
guidance, e.g. N <= source Redis / NiFi container CPU headroom, W <= target Dragonfly core count):
  --parallelism N                 concurrent tasks for RedisScanReader, RedisTypeDeserializer,
                                 and ModuleTypeHandler - the scan/read side of the flow (env
                                 PARALLELISM, default: 1). Also sets RedisScanReader's Partition
                                 Count to N, since the two must match. A standalone or Sentinel
                                 source is still scanned once, by one task; the other tasks read
                                 and decode values in parallel. A cluster source's masters are
                                 dealt out among the N scan tasks, each master scanned once.
  --writer-concurrency N          concurrent tasks for RedisBatchWriter - the write side (env
                                 WRITER_CONCURRENCY, default: 1). Independent of --parallelism;
                                 no benefit raising it past the target Dragonfly's core count.

Batch tuning (both default to the same values the processors themselves default to; raise
these for a remote target where the default may leave throughput on the table, e.g. a real
network round trip per pipeline flush rather than a near-zero-latency local one):
  --batch-size N                 RedisBatchWriter's default batch size, i.e. how many keys of a
                                  given core type (string/hash/list/set/zset/stream) it pipelines
                                  per write flush, for any type without its own --batch-size-<type>
                                  override below (env BATCH_SIZE, default: 50)
  --batch-size-string N           override --batch-size for string keys only, independent of every
                                  other type (env BATCH_SIZE_STRING, default: unset - uses --batch-size)
  --batch-size-hash N             same, for hash keys (env BATCH_SIZE_HASH)
  --batch-size-list N             same, for list keys (env BATCH_SIZE_LIST)
  --batch-size-set N              same, for set keys (env BATCH_SIZE_SET)
  --batch-size-zset N             same, for sorted set (zset) keys (env BATCH_SIZE_ZSET)
  --batch-size-stream N           same, for stream keys (env BATCH_SIZE_STREAM)
  --batch-timeout-ms N           how long RedisBatchWriter awaits one batch's pipeline
                                  (env BATCH_TIMEOUT_MS, default: 30000)
  --module-batch-size N          ModuleTypeHandler's default batch size, i.e. how many keys of a
                                  given module-key category (json/topk, and bloom-cms under
                                  --dfly-to-dfly) it pipelines per read/write flush, for any
                                  category without its own --batch-size-<category> override below
                                  (env MODULE_BATCH_SIZE, default: 50)
  --batch-size-json N              override --module-batch-size for ReJSON-RL keys only (env
                                  BATCH_SIZE_JSON, default: unset - uses --module-batch-size)
  --batch-size-topk N              same, for TopK keys (env BATCH_SIZE_TOPK) - only applies
                                  under --topk-mode exact, the default; no effect with --topk-mode off
  --batch-size-bloom-cms N         same, for Bloom/Cuckoo Filter/CMS keys, only ever migrated at
                                  all under --dfly-to-dfly (env BATCH_SIZE_BLOOM_CMS)
  --no-restore-fast-path         copy every core-type key with the typed read and write (env
                                  RESTORE_FAST_PATH=false). By default RedisTypeDeserializer probes
                                  the target once per type and encoding (DUMP a real key, RESTORE it
                                  to a scratch key, compare) and copies the keys whose probe passed
                                  with DUMP/RESTORE, which keeps stream consumers and pending entries
                                  and is about 4x faster for large hashes and sorted sets. The
                                  verdicts are logged in nifi-app.log ("RESTORE probe for ...").
  --max-source-latency-ms N      pause RedisScanReader between pages while a page takes longer
                                  than N ms, backing off up to a second (env MAX_SOURCE_LATENCY_MS,
                                  default: 0, off)
  --max-source-ops-per-sec N     pause RedisScanReader between pages while the source's
                                  instantaneous_ops_per_sec is above N (env MAX_SOURCE_OPS_PER_SEC,
                                  default: 0, off)
  --no-read-encoding             skip OBJECT ENCODING per scanned key (env READ_ENCODING=false). The
                                  RESTORE probe then judges per type only, so a Redis 7.4 hash with
                                  field TTLs goes through the restore_rejected loop.
  --claim-timeout-ms N           take over a scan partition whose claim has not been refreshed for
                                  N ms, left by a NiFi node that died (env CLAIM_TIMEOUT_MS,
                                  default: 300000)
  --source-read-from WHERE       master (default) or replica (env SOURCE_READ_FROM). replica scans
                                  and reads from the source's replicas, taking the load off the
                                  master; one-time copies only, since a replica lags its master.
  --module-batch-timeout-ms N    how long ModuleTypeHandler awaits one batch's pipeline
                                  (env MODULE_BATCH_TIMEOUT_MS, default: 10000)
  --dfly-to-dfly                 enable when BOTH source and target are Dragonfly (env
                                 DFLY_TO_DFLY=true, default: false). Uses DUMP/RESTORE - a
                                 byte-for-byte copy of a key's internal serialization - instead
                                 of type-specific read/reconstruct commands, for ReJSON-RL,
                                 TopK-TYPE (its normal TOPK.INCRBY-based reconstruction is
                                 already exact counts, same as this path), MBbloom-- (Bloom filter), MBbloomCF
                                 (Cuckoo Filter), and CMSk-TYPE (Count-Min Sketch) keys via
                                 ModuleTypeHandler, AND string/hash/list/set/zset keys via
                                 RedisTypeDeserializer/RedisBatchWriter - roughly halves round
                                 trips per key, and for the latter group also avoids a write
                                 command whose argument count scales with the key's own size
                                 (RESTORE's argument count is fixed regardless of element count,
                                 unlike ZADD/SADD/RPUSH/HSET - relevant for any multi-million-
                                 element aggregate). ReJSON-RL/TopK-TYPE fall back to their
                                 normal reconstruction if DUMP/RESTORE fails for a given key;
                                 string/hash/list/set/zset keys fall back to the normal type-
                                 specific read if the DUMP payload exceeds --max-dump-payload-
                                 bytes; Bloom, Cuckoo Filter, and CMS have no other reconstruction
                                 path, so they're only migrated at all when this is set (auto-
                                 added to --key-types). Verified directly between two real
                                 Dragonfly instances - NOT safe against a real Redis source/
                                 target, or mismatched Dragonfly versions, since DUMP payloads
                                 aren't a portable format (Cuckoo Filter support itself is
                                 version-gated on Dragonfly's side too - e.g. present in
                                 df-v1.40.2, absent in df-v1.39.0 - one more reason the version
                                 match this flag depends on has to be exact, not just "both sides
                                 are Dragonfly").
  --max-dump-payload-bytes N      under --dfly-to-dfly, a string/hash/list/set/zset key whose
                                 DUMP payload exceeds this many bytes falls back to the normal
                                 type-specific read instead - a defensive cap against the
                                 target's max-bulk-string-length limit, independent of how many
                                 elements the key contains (env MAX_DUMP_PAYLOAD_BYTES, default:
                                 67108864, i.e. 64 MiB)

Starting the flow:
  --start                      start the flow automatically, no prompt
  --no-start                   never start the flow, no prompt
  --one-time                   a one-time copy: enable RedisScanReader and disable the Live Phase
                               processors an earlier continuous run left, so pg-start runs the scan
                               and nothing else (simple-migration.sh passes it)
  (default: ask interactively; non-interactive shells default to not starting)

Progress tracking (only runs if the flow gets started; each round also prints a line of NiFi's
own live flow status alongside the DBSIZE numbers - queued FlowFiles/bytes, active thread
count, and recent bytes written, straight from the flow's own status API):
  --source-container NAME      container to run 'redis-cli DBSIZE' against for the source
                               (env SOURCE_CONTAINER, default: guessed from the connection
                               string's hostname)
  --target-container NAME      same, for the target (env TARGET_CONTAINER)
  --poll-interval SECONDS      how often to check DBSIZE (env POLL_INTERVAL, default: 2)
  --poll-timeout SECONDS       give up if target's key count hasn't grown at all for this many
                                seconds (env POLL_TIMEOUT, default: 300, UNLESS auto-tuned - see
                                below) - a STALL timeout, not a total-time one: a migration
                                that's still actively growing the target (at any rate) is never
                                cut off by this, no matter how long it takes in total. Passing
                                this explicitly (flag or env var) disables auto-tuning for it.
  --poll-max-duration SECONDS  hard ceiling on total polling time regardless of ongoing
                                progress, as a backstop (env POLL_MAX_DURATION, default: 3600,
                                UNLESS auto-tuned - see below). Passing this explicitly (flag or
                                env var) disables auto-tuning for it.
  --poll-quiet-rounds N        treat the scan as complete after this many consecutive
                                unchanged target counts (env POLL_QUIET_ROUNDS, default: 3) -
                                needed because a --key-types filter means target will never
                                reach source's full count. Raise this for a large migration
                                where a slow batch could look like a stall for a few rounds.
  --no-poll                    don't track/report DBSIZE after starting the flow (also skips
                                the latency probe/auto-tuning below, since neither matters if
                                nothing is being polled)

Auto-tuned poll timeouts: unless --poll-timeout/--poll-max-duration (or their env vars) are
passed explicitly, this measures round-trip latency to source and target (50 back-to-back
PINGs in one redis-cli call each, timed - not redis-cli's own --latency, which never
terminates on its own and has no portable way to bound it: this project must run unmodified on
a bare macOS host, which has neither GNU coreutils' timeout nor gtimeout), combines that with
the source's current key count and this run's --batch-size/--writer-concurrency, and - only
ever upward, never below the plain defaults above - raises --poll-max-duration (and, capped
more conservatively, --poll-timeout) to something sized for the actual migration instead of a
one-size-fits-all constant. It's a rough, openly-approximate estimate (round trips ~= keys /
(batch-size * writer-concurrency), times measured latency, times a 5x safety margin for
payload transfer time/processing/per-type reconstruction overhead none of this measures) -
skipped silently, falling back to the plain defaults, if either side's latency can't be
measured at all.

Passing secrets as environment variables instead of arguments avoids putting them in
shell history. Flags take precedence over environment variables.

Example:
  NIFI_USER=... NIFI_PASS=... $(basename "$0") \\
    --source-connection-string redis://source-redis:6379 \\
    --target-connection-string redis://target-dragonfly:6379
EOF
}

CONTAINER_NAME="${NIFI_CONTAINER_NAME:-nifi-redis-migration}"
NIFI_USER="${NIFI_USER:-}"
NIFI_PASS="${NIFI_PASS:-}"
NIFI_TOKEN="${NIFI_TOKEN:-}"
SOURCE_CONNECTION_STRING="${SOURCE_CONNECTION_STRING:-}"
SOURCE_CONNECTION_MODE="${SOURCE_CONNECTION_MODE:-standalone}"
SOURCE_REQUIRE_TLS="${SOURCE_REQUIRE_TLS:-false}"
TARGET_CONNECTION_STRING="${TARGET_CONNECTION_STRING:-}"
TARGET_CONNECTION_MODE="${TARGET_CONNECTION_MODE:-standalone}"
TARGET_REQUIRE_TLS="${TARGET_REQUIRE_TLS:-false}"
SOURCE_FILE="${SOURCE_FILE:-}"
TARGET_FILE="${TARGET_FILE:-}"
TARGET_FILE_FORMAT="${TARGET_FILE_FORMAT:-jsonl}"
START_MODE="ask"
ONE_TIME="false"
SOURCE_CONTAINER="${SOURCE_CONTAINER:-}"
TARGET_CONTAINER="${TARGET_CONTAINER:-}"
POLL_INTERVAL="${POLL_INTERVAL:-2}"
POLL_TIMEOUT_EXPLICIT=false
[[ -n "${POLL_TIMEOUT:-}" ]] && POLL_TIMEOUT_EXPLICIT=true
POLL_TIMEOUT="${POLL_TIMEOUT:-300}"
POLL_MAX_DURATION_EXPLICIT=false
[[ -n "${POLL_MAX_DURATION:-}" ]] && POLL_MAX_DURATION_EXPLICIT=true
POLL_MAX_DURATION="${POLL_MAX_DURATION:-3600}"
POLL_QUIET_ROUNDS="${POLL_QUIET_ROUNDS:-90}"
POLL_MODE="yes"
# The universal set - every one of these has a real reconstruction path regardless of
# --dfly-to-dfly, with exact counts either way (TopK-TYPE included - see --topk-mode above).
# Anything else (MBbloom--, CMSk-TYPE, MBbloomCF/cuckoofilter) only has a reconstruction path via
# --dfly-to-dfly's DUMP/RESTORE fast path - see the validation block below.
KEY_TYPES_GIVEN="${KEY_TYPES:+true}"
KEY_TYPES="${KEY_TYPES:-$DEFAULT_KEY_TYPES}"
DISALLOW_KEY_TYPES="${DISALLOW_KEY_TYPES:-}"
PREFIX_DENY_LIST="${PREFIX_DENY_LIST:-}"
PREFIX_ONLY_LIST="${PREFIX_ONLY_LIST:-}"
MIGRATION_ID="${MIGRATION_ID:-}"
TOPK_MODE="${TOPK_MODE:-exact}"
IGNORE_SEARCH_INDEXES="${IGNORE_SEARCH_INDEXES:-false}"
INDEX_OVERWRITE="${INDEX_OVERWRITE:-false}"
BATCH_SIZE="${BATCH_SIZE:-50}"
BATCH_SIZE_STRING="${BATCH_SIZE_STRING:-}"
BATCH_SIZE_HASH="${BATCH_SIZE_HASH:-}"
BATCH_SIZE_LIST="${BATCH_SIZE_LIST:-}"
BATCH_SIZE_SET="${BATCH_SIZE_SET:-}"
BATCH_SIZE_ZSET="${BATCH_SIZE_ZSET:-}"
BATCH_SIZE_STREAM="${BATCH_SIZE_STREAM:-}"
BATCH_TIMEOUT_MS="${BATCH_TIMEOUT_MS:-30000}"
MODULE_BATCH_SIZE="${MODULE_BATCH_SIZE:-50}"
BATCH_SIZE_JSON="${BATCH_SIZE_JSON:-}"
BATCH_SIZE_TOPK="${BATCH_SIZE_TOPK:-}"
BATCH_SIZE_BLOOM_CMS="${BATCH_SIZE_BLOOM_CMS:-}"
MODULE_BATCH_TIMEOUT_MS="${MODULE_BATCH_TIMEOUT_MS:-10000}"
DFLY_TO_DFLY="${DFLY_TO_DFLY:-false}"
RESTORE_FAST_PATH="${RESTORE_FAST_PATH:-true}"
MAX_SOURCE_LATENCY_MS="${MAX_SOURCE_LATENCY_MS:-0}"
MAX_SOURCE_OPS_PER_SEC="${MAX_SOURCE_OPS_PER_SEC:-0}"
READ_ENCODING="${READ_ENCODING:-true}"
CLAIM_TIMEOUT_MS="${CLAIM_TIMEOUT_MS:-300000}"
SOURCE_READ_FROM="${SOURCE_READ_FROM:-master}"
MAX_DUMP_PAYLOAD_BYTES="${MAX_DUMP_PAYLOAD_BYTES:-67108864}"
PARALLELISM="${PARALLELISM:-1}"
WRITER_CONCURRENCY="${WRITER_CONCURRENCY:-1}"
RENAME_PREFIX="${RENAME_PREFIX:-}"
TTL_STRATEGY="${TTL_STRATEGY:-preserve}"
TTL_RESET_OFFSET_MS="${TTL_RESET_OFFSET_MS:-0}"
TRANSFORM_SCRIPT="${TRANSFORM_SCRIPT:-}"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --nifi-container) CONTAINER_NAME="$2"; shift 2 ;;
    --nifi-user) NIFI_USER="$2"; shift 2 ;;
    --nifi-password) NIFI_PASS="$2"; shift 2 ;;
    --nifi-token) NIFI_TOKEN="$2"; shift 2 ;;
    --source-connection-string) SOURCE_CONNECTION_STRING="$2"; shift 2 ;;
    --source-connection-mode) SOURCE_CONNECTION_MODE="$2"; shift 2 ;;
    --source-require-tls) SOURCE_REQUIRE_TLS="true"; shift ;;
    --target-connection-string) TARGET_CONNECTION_STRING="$2"; shift 2 ;;
    --target-connection-mode) TARGET_CONNECTION_MODE="$2"; shift 2 ;;
    --target-require-tls) TARGET_REQUIRE_TLS="true"; shift ;;
    --source-file) SOURCE_FILE="$2"; shift 2 ;;
    --target-file) TARGET_FILE="$2"; shift 2 ;;
    --target-file-format) TARGET_FILE_FORMAT="$2"; shift 2 ;;
    --start) START_MODE="yes"; shift ;;
    --no-start) START_MODE="no"; shift ;;
    --one-time) ONE_TIME="true"; shift ;;
    --source-container) SOURCE_CONTAINER="$2"; shift 2 ;;
    --target-container) TARGET_CONTAINER="$2"; shift 2 ;;
    --poll-interval) POLL_INTERVAL="$2"; shift 2 ;;
    --poll-timeout) POLL_TIMEOUT="$2"; POLL_TIMEOUT_EXPLICIT=true; shift 2 ;;
    --poll-max-duration) POLL_MAX_DURATION="$2"; POLL_MAX_DURATION_EXPLICIT=true; shift 2 ;;
    --poll-quiet-rounds) POLL_QUIET_ROUNDS="$2"; shift 2 ;;
    --no-poll) POLL_MODE="no"; shift ;;
    --key-types) KEY_TYPES="$2"; shift 2 ;;
    --disallow-key-types) DISALLOW_KEY_TYPES="$2"; shift 2 ;;
    --prefix-deny-list) PREFIX_DENY_LIST="$2"; shift 2 ;;
    --prefix-only-list) PREFIX_ONLY_LIST="$2"; shift 2 ;;
    --migration-id) MIGRATION_ID="$2"; shift 2 ;;
    --topk-mode) TOPK_MODE="$2"; shift 2 ;;
    --ignore-search-indexes) IGNORE_SEARCH_INDEXES="true"; shift ;;
    --index-overwrite) INDEX_OVERWRITE="$2"; shift 2 ;;
    --batch-size) BATCH_SIZE="$2"; shift 2 ;;
    --batch-size-string) BATCH_SIZE_STRING="$2"; shift 2 ;;
    --batch-size-hash) BATCH_SIZE_HASH="$2"; shift 2 ;;
    --batch-size-list) BATCH_SIZE_LIST="$2"; shift 2 ;;
    --batch-size-set) BATCH_SIZE_SET="$2"; shift 2 ;;
    --batch-size-zset) BATCH_SIZE_ZSET="$2"; shift 2 ;;
    --batch-size-stream) BATCH_SIZE_STREAM="$2"; shift 2 ;;
    --batch-timeout-ms) BATCH_TIMEOUT_MS="$2"; shift 2 ;;
    --module-batch-size) MODULE_BATCH_SIZE="$2"; shift 2 ;;
    --batch-size-json) BATCH_SIZE_JSON="$2"; shift 2 ;;
    --batch-size-topk) BATCH_SIZE_TOPK="$2"; shift 2 ;;
    --batch-size-bloom-cms) BATCH_SIZE_BLOOM_CMS="$2"; shift 2 ;;
    --module-batch-timeout-ms) MODULE_BATCH_TIMEOUT_MS="$2"; shift 2 ;;
    --dfly-to-dfly) DFLY_TO_DFLY="true"; shift ;;
    --no-restore-fast-path) RESTORE_FAST_PATH="false"; shift ;;
    --max-source-latency-ms) MAX_SOURCE_LATENCY_MS="$2"; shift 2 ;;
    --max-source-ops-per-sec) MAX_SOURCE_OPS_PER_SEC="$2"; shift 2 ;;
    --no-read-encoding) READ_ENCODING="false"; shift ;;
    --claim-timeout-ms) CLAIM_TIMEOUT_MS="$2"; shift 2 ;;
    --source-read-from) SOURCE_READ_FROM="$2"; shift 2 ;;
    --max-dump-payload-bytes) MAX_DUMP_PAYLOAD_BYTES="$2"; shift 2 ;;
    --parallelism) PARALLELISM="$2"; shift 2 ;;
    --writer-concurrency) WRITER_CONCURRENCY="$2"; shift 2 ;;
    --rename-prefix) RENAME_PREFIX="$2"; shift 2 ;;
    --ttl-strategy) TTL_STRATEGY="$2"; shift 2 ;;
    --ttl-reset-offset-ms) TTL_RESET_OFFSET_MS="$2"; shift 2 ;;
    --transform-script) TRANSFORM_SCRIPT="$2"; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "unknown argument: $1" >&2; usage; exit 1 ;;
  esac
done

if [[ -z "$SOURCE_CONNECTION_STRING" && -z "$SOURCE_FILE" ]]; then
  echo "error: --source-connection-string (or SOURCE_CONNECTION_STRING) or --source-file is required" >&2; usage; exit 1
fi
if [[ -z "$TARGET_CONNECTION_STRING" && -z "$TARGET_FILE" ]]; then
  echo "error: --target-connection-string (or TARGET_CONNECTION_STRING) or --target-file is required" >&2; usage; exit 1
fi
if [[ -n "$SOURCE_FILE" && -n "$TARGET_FILE" ]]; then
  echo "error: --source-file and --target-file cannot be used together" >&2; usage; exit 1
fi
TTL_STRATEGY="$(tr '[:lower:]' '[:upper:]' <<< "$TTL_STRATEGY")"
case "$TTL_STRATEGY" in
  PRESERVE|STRIP|RESET) ;;
  *) echo "error: --ttl-strategy must be preserve, strip or reset (got '$TTL_STRATEGY')" >&2; usage; exit 1 ;;
esac
if ! [[ "$TTL_RESET_OFFSET_MS" =~ ^[0-9]+$ ]]; then
  echo "error: --ttl-reset-offset-ms must be a non-negative integer (got '$TTL_RESET_OFFSET_MS')" >&2; usage; exit 1
fi
IFS=',' read -ra _RULES <<< "$RENAME_PREFIX"
for _rule in ${_RULES[@]+"${_RULES[@]}"}; do
  [[ -z "${_rule// /}" ]] && continue
  if [[ "$_rule" != *=* || -z "${_rule#*=}" ]]; then
    echo "error: --rename-prefix rule '$_rule' is not old=new with a non-empty new prefix" >&2; usage; exit 1
  fi
done
unset _RULES _rule
# A file holds records as read; the transforms run in the writer and the hook in front of it.
if [[ -n "$TARGET_FILE" && ( -n "$RENAME_PREFIX$TRANSFORM_SCRIPT" || "$TTL_STRATEGY" != "PRESERVE" ) ]]; then
  echo "error: --target-file writes keys as the source holds them; --rename-prefix, --ttl-strategy and --transform-script apply when the file is loaded into a target instead" >&2
  exit 1
fi
if [[ -n "$TRANSFORM_SCRIPT" && ! -f "$TRANSFORM_SCRIPT" ]]; then
  echo "error: --transform-script $TRANSFORM_SCRIPT does not exist" >&2; exit 1
fi
# The hook edits key records, and a DUMP payload is not one.
[[ -n "$TRANSFORM_SCRIPT" ]] && RESTORE_FAST_PATH="false"
case "$TARGET_FILE_FORMAT" in
  jsonl|resp) ;;
  *) echo "error: --target-file-format must be jsonl or resp (got '$TARGET_FILE_FORMAT')" >&2; usage; exit 1 ;;
esac
# A file holds no search indexes, and a key written to a file must be a key record, not a DUMP payload.
if [[ -n "$SOURCE_FILE" || -n "$TARGET_FILE" ]]; then
  IGNORE_SEARCH_INDEXES="true"
fi
[[ -n "$TARGET_FILE" ]] && RESTORE_FAST_PATH="false"
if [[ -z "$NIFI_TOKEN" && ( -z "$NIFI_USER" || -z "$NIFI_PASS" ) ]]; then
  echo "error: NiFi credentials required - pass --nifi-token, or both --nifi-user and --nifi-password" >&2; usage; exit 1
fi

# A fresh id each run means each `run-r2dfly.sh` invocation does a real scan instead of
# silently no-op'ing against a prior run's "partition already complete" checkpoint. Established
# this early (right after argument parsing) so the migration log below can be named after it
# and capture everything from here on, including the --topk-mode validation right below.
[[ -n "$MIGRATION_ID" ]] || MIGRATION_ID="r2dfly-$(date +%s)"

# Every run's settings and activity get mirrored into a per-migration log file, in addition to
# the terminal, so a summary of what a given migration run did/was configured with survives
# after the terminal scrollback is gone. Named after MIGRATION_ID so it lines up with the same
# id used for checkpointing and the search-index temp-key namespacing above.
LOG_DIR="$PROJECT_ROOT/logs"
mkdir -p "$LOG_DIR"
MIGRATION_LOG="$LOG_DIR/${MIGRATION_ID}.log"
exec > >(tee -a "$MIGRATION_LOG") 2>&1
echo "==> r2dfly version $R2DFLY_VERSION"
echo "==> logging this migration run to $MIGRATION_LOG"

case "$SOURCE_READ_FROM" in
  master) SOURCE_READ_FROM_PROPERTY="MASTER" ;;
  replica) SOURCE_READ_FROM_PROPERTY="REPLICA_PREFERRED" ;;
  *) echo "error: --source-read-from must be master or replica (got '$SOURCE_READ_FROM')" >&2; usage; exit 1 ;;
esac
case "$TOPK_MODE" in
  exact|off) ;;
  *) echo "error: --topk-mode must be exact or off (got '$TOPK_MODE')" >&2; usage; exit 1 ;;
esac

if ! [[ "$PARALLELISM" =~ ^[0-9]+$ ]] || [[ "$PARALLELISM" -lt 1 ]]; then
  echo "error: --parallelism must be a positive integer (got '$PARALLELISM')" >&2; usage; exit 1
fi
if ! [[ "$WRITER_CONCURRENCY" =~ ^[0-9]+$ ]] || [[ "$WRITER_CONCURRENCY" -lt 1 ]]; then
  echo "error: --writer-concurrency must be a positive integer (got '$WRITER_CONCURRENCY')" >&2; usage; exit 1
fi
# `${var,,}` (bash 4+ lowercasing) is deliberately avoided here - this project's scripts must
# stay usable under macOS's stock bash 3.2 (see redis-lib.sh/cluster-lib.sh's own notes on this),
# so `tr` does the lowercase+dash conversion instead, same as everywhere else in this file.
for _bs_flag in BATCH_SIZE_STRING BATCH_SIZE_HASH BATCH_SIZE_LIST BATCH_SIZE_SET BATCH_SIZE_ZSET \
    BATCH_SIZE_STREAM BATCH_SIZE_JSON BATCH_SIZE_TOPK BATCH_SIZE_BLOOM_CMS; do
  _bs_val="${!_bs_flag}"
  if [[ -n "$_bs_val" ]] && { ! [[ "$_bs_val" =~ ^[0-9]+$ ]] || [[ "$_bs_val" -lt 1 ]]; }; then
    _bs_flag_disp="--$(tr '[:upper:]_' '[:lower:]-' <<< "$_bs_flag")"
    echo "error: $_bs_flag_disp must be a positive integer (got '$_bs_val')" >&2; usage; exit 1
  fi
done
unset _bs_flag _bs_val _bs_flag_disp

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

[[ -n "$SOURCE_CONTAINER" ]] || SOURCE_CONTAINER="$(redis_lib_extract_host "$SOURCE_CONNECTION_STRING")"
[[ -n "$TARGET_CONTAINER" ]] || TARGET_CONTAINER="$(redis_lib_extract_host "$TARGET_CONNECTION_STRING")"

redis_lib_resolve_key_types || { usage; exit 1; }

# Say up front which --key-types tokens have no rebuild path from a non-Dragonfly source. They are
# still migrated where possible: ModuleTypeHandler tries each with DUMP/RESTORE and sends what the
# target rejects (or cannot hold at all) to RedisDeadLetterWriter with redis.incompatible.reason,
# so the run continues and every such key is accounted for in the summary.
if [[ -n "$TARGET_FILE" ]]; then
  IFS=',' read -ra _KT_ALL <<< "$KEY_TYPES"
  _KT_CORE=()
  _KT_DROPPED=()
  for _kt in "${_KT_ALL[@]}"; do
    case "$(tr '[:upper:]' '[:lower:]' <<< "$_kt")" in
      string|hash|list|set|zset|stream) _KT_CORE+=("$_kt") ;;
      *) _KT_DROPPED+=("$_kt") ;;
    esac
  done
  if [[ ${#_KT_CORE[@]} -eq 0 ]]; then
    echo "error: none of --key-types ($KEY_TYPES) can be written to a file" >&2; exit 1
  fi
  if [[ ${#_KT_DROPPED[@]} -gt 0 ]]; then
    echo "warning: module keys cannot be written to a file; skipping $(IFS=','; echo "${_KT_DROPPED[*]}") keys (counted as Scan Keys Skipped by Type Filter)" >&2
  fi
  KEY_TYPES="$(IFS=','; echo "${_KT_CORE[*]}")"
  unset _KT_ALL _KT_CORE _KT_DROPPED _kt
fi

# Only for a list the user gave: the default names these types on purpose, and the summary counts
# their dead-lettered keys.
if [[ "$DFLY_TO_DFLY" != "true" && "$KEY_TYPES_GIVEN" == "true" ]]; then
  UNIVERSAL_KEY_TYPES=(string hash set zset list stream rejson-rl topk-type)
  IFS=',' read -ra KEY_TYPES_CHECK <<< "$KEY_TYPES"
  for kt in "${KEY_TYPES_CHECK[@]}"; do
    kt_lower="$(tr '[:upper:]' '[:lower:]' <<< "$kt")"
    match=false
    for u in "${UNIVERSAL_KEY_TYPES[@]}"; do
      [[ "$kt_lower" == "$u" ]] && { match=true; break; }
    done
    [[ "$match" == "true" ]] && continue
    case "$kt_lower" in
      mbbloom--|mbbloomcf|cmsk-type)
        echo "warning: $kt keys are copied only by DUMP/RESTORE, which Dragonfly 2.0.2 rejects from Redis; rejected keys are dead-lettered with the reason" >&2 ;;
      tsdb-type|tdis-type|graphdata|vectorset)
        echo "warning: $kt is not supported by Dragonfly; its keys are dead-lettered, not copied" >&2 ;;
      *)
        echo "warning: $kt is not a type this tool rebuilds; its keys are tried with DUMP/RESTORE and dead-lettered if the target rejects them" >&2 ;;
    esac
  done
fi

# Connection strings deliberately excluded (may carry passwords) - everything else here is
# the fully-resolved configuration for this run, gathered in one place for the migration log
# even though most of it is also echoed individually as each setting gets applied below.
echo "==> migration settings for '$MIGRATION_ID':"
echo "  source-connection-mode=$SOURCE_CONNECTION_MODE  source-require-tls=$SOURCE_REQUIRE_TLS"
echo "  target-connection-mode=$TARGET_CONNECTION_MODE  target-require-tls=$TARGET_REQUIRE_TLS"
echo "  key-types=$KEY_TYPES  disallow-key-types=${DISALLOW_KEY_TYPES:-<none>}"
echo "  topk-mode=$TOPK_MODE  ignore-search-indexes=$IGNORE_SEARCH_INDEXES  index-overwrite=$INDEX_OVERWRITE  dfly-to-dfly=$DFLY_TO_DFLY"
echo "  prefix-deny-list=${PREFIX_DENY_LIST:-<none>}  prefix-only-list=${PREFIX_ONLY_LIST:-<none>}"
echo "  parallelism=$PARALLELISM  writer-concurrency=$WRITER_CONCURRENCY"
echo "  batch-size=$BATCH_SIZE (string=${BATCH_SIZE_STRING:-default} hash=${BATCH_SIZE_HASH:-default} list=${BATCH_SIZE_LIST:-default} set=${BATCH_SIZE_SET:-default} zset=${BATCH_SIZE_ZSET:-default} stream=${BATCH_SIZE_STREAM:-default})  batch-timeout-ms=$BATCH_TIMEOUT_MS"
echo "  module-batch-size=$MODULE_BATCH_SIZE (json=${BATCH_SIZE_JSON:-default} topk=${BATCH_SIZE_TOPK:-default} bloom-cms=${BATCH_SIZE_BLOOM_CMS:-default})  module-batch-timeout-ms=$MODULE_BATCH_TIMEOUT_MS"

nifi_lib_pick_runtime
nifi_lib_init

echo "==> locating the R2Dfly Migration process group"
# `|| true` throughout this section: under set -e/pipefail, any NiFi API hiccup (transient
# connectivity, a non-JSON response) would otherwise abort the script silently right at the
# failing assignment, before the deliberate `-z`/error checks below ever get a chance to run.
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
SVC_LIST_JSON="$(nifi_api_get "flow/process-groups/$PG_ID/controller-services")" || true
SVC_IDS="$(echo "$SVC_LIST_JSON" | py3 "
import json, sys
d = json.load(sys.stdin)
src = tgt = ''
for s in d['controllerServices']:
    t = s['component']['type']
    if not src and t.endswith('StandardRedisConnectionPoolService'):
        src = s['id']
    elif not tgt and t.endswith('StandardDragonflyConnectionPoolService'):
        tgt = s['id']
print(f'{src}|{tgt}')
")" || true
IFS='|' read -r SVC_SOURCE SVC_TARGET <<< "$SVC_IDS"
if [[ -z "$SVC_SOURCE" ]]; then
  echo "error: could not find the source Redis connection-pool service in $PG_ID" >&2; exit 1
fi
if [[ -z "$SVC_TARGET" ]]; then
  echo "error: could not find the target Dragonfly connection-pool service in $PG_ID" >&2; exit 1
fi

echo "==> locating the RedisScanReader, RedisBatchWriter, and ModuleTypeHandler processors"
PROC_LIST_JSON="$(nifi_api_get "process-groups/$PG_ID/processors")" || true
# One pass over PROC_LIST_JSON for all six processor ids (instead of six separate py3
# invocations re-parsing the same JSON) - each py3 call is a container exec via the toolbox,
# not free. PROC_MTH/PROC_SIDX_EXPORT/PROC_SIDX_REHYDRATE intentionally have no error check
# below - an empty result is handled as "older flow definition without these, skip that step"
# further down, so a transient API failure just falls into that same pre-existing tolerance.
PROC_IDS="$(echo "$PROC_LIST_JSON" | py3 "
import json, sys
d = json.load(sys.stdin)
order = ['RedisScanReader', 'RedisBatchWriter', 'ModuleTypeHandler', 'RedisTypeDeserializer', 'SearchIndexExporter', 'SearchIndexRehydrator',
         'RedisKeyspaceEventConsumer', 'RedisSingleKeyFetch', 'RedisReplicationReader', 'RedisTypeDeserializer (live)',
         'MigrationReconciler', 'RedisDeadLetterWriter', 'KeyRecordFileWriter', 'KeyRecordFileReader', 'DeleteRedisKey', 'ExecuteGroovyScript']
ids = {name: '' for name in order}
for p in d['processors']:
    t = p['component']['type']
    # The replication Live Phase adds a second deserializer, told apart from the scan path's by name.
    if t.endswith('RedisTypeDeserializer') and p['component']['name'] == 'RedisTypeDeserializer (live)':
        ids['RedisTypeDeserializer (live)'] = p['component']['id']
        continue
    for name in order:
        if not ids[name] and t.endswith(name):
            ids[name] = p['component']['id']
            break
print('|'.join(ids[name] for name in order))
")" || true
IFS='|' read -r PROC_SCAN PROC_WRITER PROC_MTH PROC_DESER PROC_SIDX_EXPORT PROC_SIDX_REHYDRATE PROC_LIVE_CONSUMER PROC_LIVE_FETCH PROC_REPL_READER PROC_REPL_DESER PROC_RECONCILER PROC_DEAD_LETTER PROC_FILE_WRITER PROC_FILE_READER PROC_DELETE PROC_HOOK <<< "$PROC_IDS"
if [[ -z "$PROC_SCAN" ]]; then
  echo "error: could not find the RedisScanReader processor in $PG_ID" >&2; exit 1
fi
if [[ -z "$PROC_WRITER" ]]; then
  echo "error: could not find the RedisBatchWriter processor in $PG_ID" >&2; exit 1
fi
if [[ -z "$PROC_DESER" ]]; then
  echo "error: could not find the RedisTypeDeserializer processor in $PG_ID" >&2; exit 1
fi

# pg-stop/pg-disable-services return as soon as NiFi *accepts* the request, not once every
# processor/service has actually finished transitioning - a processor mid-onTrigger() (e.g.
# RedisScanReader blocked borrowing a connection) keeps running for a while after pg-stop
# returns. Found in practice: a later property PUT was rejected with "... while the Processor
# is running" even though pg-stop had already been called and returned successfully, AND
# runStatus had already flipped to Stopped - NiFi flips runStatus to Stopped as soon as the
# scheduler stops issuing new triggers, but rejects a config PUT until every already-running
# onTrigger() thread actually finishes (activeThreadCount reaches 0), which can lag runStatus
# by several seconds. Checking runStatus alone is therefore not sufficient; the process
# group's aggregate activeThreadCount must also be polled down to 0.
wait_for_processors_stopped() {
  local pgid="$1" timeout="${2:-30}" waited=0 running threads rc
  while true; do
    # rc is checked explicitly (not just `|| true`'d away) so a transient API failure is treated
    # as "unknown, keep polling" rather than being indistinguishable from `running` legitimately
    # coming back empty - the latter means "confirmed nothing running", the former means we
    # simply couldn't tell this round. Conflating them would let a bad poll falsely report
    # success and let the caller proceed to reconfigure/restart processors that might still
    # actually be running - precisely the silent-misconfiguration bug described above.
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
        echo "warning: still running after ${timeout}s: running=[$running] activeThreadCount=$threads - proceeding anyway (a later property PUT may be rejected)" >&2
      fi
      return 1
    fi
    sleep 2
    waited=$((waited + 2))
  done
}

wait_for_services_disabled() {
  local pgid="$1" timeout="${2:-30}" waited=0 enabled rc
  while true; do
    # See wait_for_processors_stopped above for why rc is checked explicitly rather than just
    # `|| true`'d away.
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
        echo "warning: still not disabled after ${timeout}s: $enabled - proceeding anyway (a later property PUT may be rejected)" >&2
      fi
      return 1
    fi
    sleep 2
    waited=$((waited + 2))
  done
}

# Stop first (a no-op if already stopped) - NiFi refuses to change a running processor's
# properties, and RedisScanReader may still be running from a previous configure/start.
echo "==> stopping the flow to apply configuration changes"
nifi_cli pg-stop -pgid "$PG_ID" || true
# `|| true`: it returns 1 on timeout after warning that the run proceeds, as in reset-r2dfly-flow.sh.
wait_for_processors_stopped "$PG_ID" || true

# set_processor_state <id> <RUNNING|STOPPED|DISABLED>
set_processor_state() {
  local ver
  ver="$(nifi_current_version "processors/$1")" || true
  nifi_api_put "processors/$1/run-status" "{\"revision\":{\"version\":$ver},\"state\":\"$2\",\"disconnectedNodeAcknowledged\":false}" >/dev/null || true
}

# A replication run leaves RedisScanReader DISABLED, and pg-start starts every processor that is
# not: without this a one-time copy would run the Live Phase instead of the scan.
if [[ "$ONE_TIME" == "true" ]]; then
  ONE_TIME_CHANGES="$(nifi_api_get "process-groups/$PG_ID/processors" | py3 "
import json, sys
live = ('RedisKeyspaceEventConsumer', 'RedisSingleKeyFetch', 'DeleteRedisKey', 'RedisReplicationReader', 'MigrationReconciler')
for p in json.load(sys.stdin)['processors']:
    c = p['component']
    is_live = c['type'].endswith(live) or c['name'] == 'RedisTypeDeserializer (live)'
    if is_live and c['state'] != 'DISABLED':
        print('DISABLED ' + c['id'] + ' ' + c['name'])
    elif c['type'].endswith('RedisScanReader') and c['state'] == 'DISABLED':
        print('STOPPED ' + c['id'] + ' ' + c['name'])
")" || true
  while read -r state id name; do
    [[ -z "$id" ]] && continue
    set_processor_state "$id" "$state"
    echo "  one-time copy: $name set to $state"
  done <<< "$ONE_TIME_CHANGES"
  if grep -q '^DISABLED' <<< "$ONE_TIME_CHANGES"; then
    echo "  the Live Phase of an earlier continuous run is now off; continuous-migration.sh turns it back on"
  fi
fi

# Same requirement applies to controller services, but for *enabled*, not running: NiFi
# rejects a property PUT to an enabled service outright (a real bug found in practice - every
# run-r2dfly.sh run after the very first silently failed to update connection-string,
# since pg-stop only covers processors and nothing here ever disabled the services first, or
# checked whether the PUT actually succeeded; RedisBatchWriter kept quietly writing wherever
# it was first pointed at, no matter what --target-connection-string said afterward).
echo "==> disabling controller services to apply configuration changes"
nifi_cli pg-disable-services -pgid "$PG_ID" || true
wait_for_services_disabled "$PG_ID"

echo "==> setting RedisScanReader's key type filter, prefix filters, migration id, and parallelism"
echo "  key-type-filter=$KEY_TYPES  migration-id=$MIGRATION_ID  parallelism=$PARALLELISM"
echo "  prefix-deny-list=${PREFIX_DENY_LIST:-<none>}  prefix-only-list=${PREFIX_ONLY_LIST:-<none>}"
PROC_VER="$(nifi_current_version "processors/$PROC_SCAN")" || true
# Both are optional properties, but NiFi's processor-property PUT is a partial merge, not a
# full replace: a key simply absent from this JSON body leaves whatever value a PREVIOUS run
# left there untouched (discovered the hard way - a stale --prefix-only-list from an earlier,
# unrelated run silently filtered out an entire later migration's keys, with zero errors or
# failures logged, since "didn't match the only-list" and "not scanned" look identical).
# Passing JSON null (not an empty string, which the property's own validator rejects) is how
# to explicitly clear an optional property via this API - always set both, every run.
PREFIX_DENY_JSON="null"
[[ -n "$PREFIX_DENY_LIST" ]] && PREFIX_DENY_JSON="\"$PREFIX_DENY_LIST\""
PREFIX_ONLY_JSON="null"
[[ -n "$PREFIX_ONLY_LIST" ]] && PREFIX_ONLY_JSON="\"$PREFIX_ONLY_LIST\""
# partition-count must match concurrentlySchedulableTaskCount (NiFi's "Concurrent Tasks") for
# RedisScanReader's hash-slot partitioning to actually claim one partition per task - always
# drive both from the same --parallelism value so they can't drift out of sync.
PROC_PROPS="\"key-type-filter\":\"$KEY_TYPES\",\"migration-id\":\"$MIGRATION_ID\",\"prefix-deny-list\":$PREFIX_DENY_JSON,\"prefix-only-list\":$PREFIX_ONLY_JSON,\"partition-count\":\"$PARALLELISM\""
PROC_PROPS="$PROC_PROPS,\"max-source-latency-ms\":\"$MAX_SOURCE_LATENCY_MS\",\"max-source-ops-per-sec\":\"$MAX_SOURCE_OPS_PER_SEC\""
PROC_PROPS="$PROC_PROPS,\"read-encoding\":\"$READ_ENCODING\",\"claim-timeout-ms\":\"$CLAIM_TIMEOUT_MS\""
PROC_BODY="{\"revision\":{\"version\":$PROC_VER},\"component\":{\"id\":\"$PROC_SCAN\",\"config\":{\"properties\":{$PROC_PROPS},\"concurrentlySchedulableTaskCount\":$PARALLELISM}}}"
nifi_api_put_checked "processors/$PROC_SCAN" "$PROC_BODY" > /dev/null

# Present only once continuous-migration.sh (build-live-phase-flow.sh) has added the Live Phase. It
# gets the same filters as the scan, so a key the scan skips is never copied by a live change either.
if [[ -n "$PROC_LIVE_CONSUMER" && -n "$PROC_LIVE_FETCH" ]]; then
  echo "==> applying the same prefix and type filters to the Live Phase"
  PROC_VER="$(nifi_current_version "processors/$PROC_LIVE_CONSUMER")" || true
  PROC_BODY="{\"revision\":{\"version\":$PROC_VER},\"component\":{\"id\":\"$PROC_LIVE_CONSUMER\",\"config\":{\"properties\":{\"prefix-deny-list\":$PREFIX_DENY_JSON,\"prefix-only-list\":$PREFIX_ONLY_JSON}}}}"
  nifi_api_put_checked "processors/$PROC_LIVE_CONSUMER" "$PROC_BODY" > /dev/null
  PROC_VER="$(nifi_current_version "processors/$PROC_LIVE_FETCH")" || true
  PROC_BODY="{\"revision\":{\"version\":$PROC_VER},\"component\":{\"id\":\"$PROC_LIVE_FETCH\",\"config\":{\"properties\":{\"key-type-filter\":\"$KEY_TYPES\"}}}}"
  nifi_api_put_checked "processors/$PROC_LIVE_FETCH" "$PROC_BODY" > /dev/null
fi
# Without them it would report every key the migration skipped as missing on the target, and send it to be copied.
if [[ -n "$PROC_RECONCILER" ]]; then
  echo "==> applying the same prefix and type filters to MigrationReconciler"
  PROC_VER="$(nifi_current_version "processors/$PROC_RECONCILER")" || true
  PROC_BODY="{\"revision\":{\"version\":$PROC_VER},\"component\":{\"id\":\"$PROC_RECONCILER\",\"config\":{\"properties\":{\"prefix-deny-list\":$PREFIX_DENY_JSON,\"prefix-only-list\":$PREFIX_ONLY_JSON,\"key-type-filter\":\"$KEY_TYPES\"}}}}"
  nifi_api_put_checked "processors/$PROC_RECONCILER" "$PROC_BODY" > /dev/null
fi
if [[ -n "$PROC_REPL_READER" && -n "$PROC_REPL_DESER" ]]; then
  echo "==> applying the same prefix and type filters to the replication Live Phase"
  PROC_VER="$(nifi_current_version "processors/$PROC_REPL_READER")" || true
  PROC_BODY="{\"revision\":{\"version\":$PROC_VER},\"component\":{\"id\":\"$PROC_REPL_READER\",\"config\":{\"properties\":{\"prefix-deny-list\":$PREFIX_DENY_JSON,\"prefix-only-list\":$PREFIX_ONLY_JSON}}}}"
  nifi_api_put_checked "processors/$PROC_REPL_READER" "$PROC_BODY" > /dev/null
  PROC_VER="$(nifi_current_version "processors/$PROC_REPL_DESER")" || true
  PROC_BODY="{\"revision\":{\"version\":$PROC_VER},\"component\":{\"id\":\"$PROC_REPL_DESER\",\"config\":{\"properties\":{\"key-type-filter\":\"$KEY_TYPES\"}}}}"
  nifi_api_put_checked "processors/$PROC_REPL_DESER" "$PROC_BODY" > /dev/null
fi

echo "==> setting RedisTypeDeserializer's parallelism and dfly-to-dfly optimizations"
echo "  parallelism=$PARALLELISM  dfly-to-dfly=$DFLY_TO_DFLY  max-dump-payload-bytes=$MAX_DUMP_PAYLOAD_BYTES"
PROC_VER="$(nifi_current_version "processors/$PROC_DESER")" || true
# The probe target is set only when the writer's restore_rejected loop back to the deserializer
# exists: without it a payload the target rejects lands on the writer's auto-terminated failure.
# Flows imported before the loop was added to artifacts/r2dfly.json don't have it.
PROBE_TARGET_JSON="null"
if [[ "$RESTORE_FAST_PATH" == "true" ]]; then
  HAS_RESTORE_LOOP="$(nifi_api_get "process-groups/$PG_ID/connections" | py3 "
import json, sys
d = json.load(sys.stdin)
print('yes' if any(c['component']['source']['id'] == '$PROC_WRITER' and c['component']['destination']['id'] == '$PROC_DESER'
                   and 'restore_rejected' in (c['component'].get('selectedRelationships') or []) for c in d['connections']) else 'no')
")" || true
  if [[ "$HAS_RESTORE_LOOP" == "yes" ]]; then
    PROBE_TARGET_JSON="\"$SVC_TARGET\""
  else
    echo "  note: this flow predates the RESTORE fast path (no RedisBatchWriter restore_rejected -> RedisTypeDeserializer"
    echo "        connection), so every key uses the typed read. Re-import the baseline with reset-r2dfly-flow.sh to enable it."
  fi
fi
echo "  restore-fast-path=$RESTORE_FAST_PATH  probe-target=$PROBE_TARGET_JSON"
DESER_PROPS="\"dfly-to-dfly\":\"$DFLY_TO_DFLY\",\"max-dump-payload-bytes\":\"$MAX_DUMP_PAYLOAD_BYTES\",\"restore-probe-target\":$PROBE_TARGET_JSON"
PROC_BODY="{\"revision\":{\"version\":$PROC_VER},\"component\":{\"id\":\"$PROC_DESER\",\"config\":{\"properties\":{$DESER_PROPS},\"concurrentlySchedulableTaskCount\":$PARALLELISM}}}"
nifi_api_put_checked "processors/$PROC_DESER" "$PROC_BODY" > /dev/null
# Its rejected payloads take the same restore_rejected loop, so the same probe decision applies.
if [[ -n "$PROC_REPL_DESER" ]]; then
  PROC_VER="$(nifi_current_version "processors/$PROC_REPL_DESER")" || true
  PROC_BODY="{\"revision\":{\"version\":$PROC_VER},\"component\":{\"id\":\"$PROC_REPL_DESER\",\"config\":{\"properties\":{$DESER_PROPS}}}}"
  nifi_api_put_checked "processors/$PROC_REPL_DESER" "$PROC_BODY" > /dev/null
fi

echo "==> setting RedisBatchWriter's batch size (default + per-type overrides), timeout, and writer concurrency"
echo "  batch-size=$BATCH_SIZE  batch-timeout-ms=$BATCH_TIMEOUT_MS  writer-concurrency=$WRITER_CONCURRENCY"
echo "  batch-size-string=${BATCH_SIZE_STRING:-<none>}  batch-size-hash=${BATCH_SIZE_HASH:-<none>}  batch-size-list=${BATCH_SIZE_LIST:-<none>}"
echo "  batch-size-set=${BATCH_SIZE_SET:-<none>}  batch-size-zset=${BATCH_SIZE_ZSET:-<none>}  batch-size-stream=${BATCH_SIZE_STREAM:-<none>}"
PROC_VER="$(nifi_current_version "processors/$PROC_WRITER")" || true
# Every processor that writes, deletes, compares or indexes target keys gets the same mapping.
RENAME_PROPS="\"key-prefix-rename\":$(json_or_null "$RENAME_PREFIX")"
TTL_PROPS="\"ttl-strategy\":\"$TTL_STRATEGY\",\"ttl-reset-offset-ms\":\"$TTL_RESET_OFFSET_MS\""
echo "  rename-prefix=${RENAME_PREFIX:-<none>}  ttl-strategy=$TTL_STRATEGY  ttl-reset-offset-ms=$TTL_RESET_OFFSET_MS"
WRITER_PROPS="\"batch-size\":\"$BATCH_SIZE\",\"batch-timeout-ms\":\"$BATCH_TIMEOUT_MS\",$RENAME_PROPS,$TTL_PROPS"
WRITER_PROPS="$WRITER_PROPS,\"batch-size-string\":$(json_or_null "$BATCH_SIZE_STRING")"
WRITER_PROPS="$WRITER_PROPS,\"batch-size-hash\":$(json_or_null "$BATCH_SIZE_HASH")"
WRITER_PROPS="$WRITER_PROPS,\"batch-size-list\":$(json_or_null "$BATCH_SIZE_LIST")"
WRITER_PROPS="$WRITER_PROPS,\"batch-size-set\":$(json_or_null "$BATCH_SIZE_SET")"
WRITER_PROPS="$WRITER_PROPS,\"batch-size-zset\":$(json_or_null "$BATCH_SIZE_ZSET")"
WRITER_PROPS="$WRITER_PROPS,\"batch-size-stream\":$(json_or_null "$BATCH_SIZE_STREAM")"
PROC_BODY="{\"revision\":{\"version\":$PROC_VER},\"component\":{\"id\":\"$PROC_WRITER\",\"config\":{\"properties\":{$WRITER_PROPS},\"concurrentlySchedulableTaskCount\":$WRITER_CONCURRENCY}}}"
nifi_api_put_checked "processors/$PROC_WRITER" "$PROC_BODY" > /dev/null

if [[ -n "$PROC_MTH" ]]; then
  echo "==> setting ModuleTypeHandler's batch size (default + per-category overrides), timeout, dfly-to-dfly optimizations, and parallelism"
  echo "  batch-size=$MODULE_BATCH_SIZE  batch-timeout-ms=$MODULE_BATCH_TIMEOUT_MS  dfly-to-dfly=$DFLY_TO_DFLY  parallelism=$PARALLELISM"
  echo "  batch-size-json=${BATCH_SIZE_JSON:-<none>}  batch-size-topk=${BATCH_SIZE_TOPK:-<none>}  batch-size-bloom-cms=${BATCH_SIZE_BLOOM_CMS:-<none>}"
  PROC_VER="$(nifi_current_version "processors/$PROC_MTH")" || true
  MTH_PROPS="\"batch-size\":\"$MODULE_BATCH_SIZE\",\"batch-timeout-ms\":\"$MODULE_BATCH_TIMEOUT_MS\",\"dfly-to-dfly\":\"$DFLY_TO_DFLY\",$RENAME_PROPS,$TTL_PROPS"
  MTH_PROPS="$MTH_PROPS,\"batch-size-json\":$(json_or_null "$BATCH_SIZE_JSON")"
  MTH_PROPS="$MTH_PROPS,\"batch-size-topk\":$(json_or_null "$BATCH_SIZE_TOPK")"
  MTH_PROPS="$MTH_PROPS,\"batch-size-bloom-cms\":$(json_or_null "$BATCH_SIZE_BLOOM_CMS")"
  PROC_BODY="{\"revision\":{\"version\":$PROC_VER},\"component\":{\"id\":\"$PROC_MTH\",\"config\":{\"properties\":{$MTH_PROPS},\"concurrentlySchedulableTaskCount\":$PARALLELISM}}}"
  nifi_api_put_checked "processors/$PROC_MTH" "$PROC_BODY" > /dev/null
else
  echo "==> ModuleTypeHandler processor not found; skipping its batch tuning (older flow definition?)"
fi

# The live phase's delete and the reconciler's comparison must name each key the way the writer does.
if [[ -n "$PROC_DELETE" ]]; then
  PROC_VER="$(nifi_current_version "processors/$PROC_DELETE")" || true
  nifi_api_put_checked "processors/$PROC_DELETE" "{\"revision\":{\"version\":$PROC_VER},\"component\":{\"id\":\"$PROC_DELETE\",\"config\":{\"properties\":{$RENAME_PROPS}}}}" > /dev/null
fi
if [[ -n "$PROC_RECONCILER" ]]; then
  PROC_VER="$(nifi_current_version "processors/$PROC_RECONCILER")" || true
  nifi_api_put_checked "processors/$PROC_RECONCILER" "{\"revision\":{\"version\":$PROC_VER},\"component\":{\"id\":\"$PROC_RECONCILER\",\"config\":{\"properties\":{$RENAME_PROPS,$TTL_PROPS}}}}" > /dev/null
fi

# ensure_ssl_context_service - reuses an existing SSL Context Service in this process group if
# one's already there, else creates one pointed at the NiFi container's own JVM default
# truststore (found via $JAVA_HOME, not a hardcoded JDK version string, since that changes
# with image updates) - it already trusts publicly-CA-signed endpoints like DragonflyDB
# Cloud's out of the box, no client certificate needed. NiFi's StandardSSLContextService
# requires *some* keystore or truststore to be populated (a bare instance with neither is
# invalid), so a "just trust the system CAs" bare config isn't an option here.
# Prints the service's id on success. Both connection pools' require-tls=true needs this,
# per AbstractRedisConnectionPoolService's customValidate - required=true and no default, so
# NiFi refuses to validate the service without one.
SSL_CONTEXT_SVC=""
ensure_ssl_context_service() {
  if [[ -n "$SSL_CONTEXT_SVC" ]]; then
    echo "$SSL_CONTEXT_SVC"
    return
  fi

  local svc_id resp
  # `|| true`: a lookup failure here falls through to the "not found, create one" branch below
  # exactly like a genuine not-found does today - consistent with this function's existing
  # design, which already treats the two the same way.
  svc_id="$(echo "$SVC_LIST_JSON" | py3 "
import json, sys
d = json.load(sys.stdin)
for s in d['controllerServices']:
    for api in s['component'].get('controllerServiceApis', []):
        if 'SSLContextService' in api.get('type', ''):
            print(s['id']); sys.exit()
")" || true

  if [[ -z "$svc_id" ]]; then
    echo "==> creating an SSL Context Service" >&2
    # `|| true`: without it, a bare connectivity failure would abort the script here instead of
    # reaching the deliberate "-z svc_id" error check right below, which already exists to
    # handle exactly this (a non-JSON/empty response).
    resp="$(nifi_api_post "process-groups/$PG_ID/controller-services" \
      '{"revision":{"version":0},"component":{"type":"org.apache.nifi.ssl.StandardSSLContextService","bundle":{"group":"org.apache.nifi","artifact":"nifi-ssl-context-service-nar","version":"'"$NIFI_VERSION"'"}}}')" || true
    svc_id="$(echo "$resp" | py3 "import json,sys
d = json.load(sys.stdin)
print(d.get('component', {}).get('id', ''))" 2>/dev/null)"
    if [[ -z "$svc_id" ]]; then
      echo "error: could not create an SSL Context Service - raw API response: $resp" >&2
      exit 1
    fi
  fi

  # Applied unconditionally every run, whether the service was just created or already existed
  # from a prior run - see this function's own doc comment above for why a truststore is needed.
  local java_home cacerts_path ver body
  # Checked explicitly (not just `|| true`) rather than silently falling through: an empty
  # java_home would still produce a plausible-looking (but wrong) cacerts_path, silently
  # misconfiguring the SSL Context Service's truststore path instead of failing loudly - worse
  # than the plain crash this is replacing.
  java_home="$(runtime_exec "$CONTAINER_NAME" sh -c 'echo $JAVA_HOME')" || true
  if [[ -z "$java_home" ]]; then
    echo "error: could not read \$JAVA_HOME from container '$CONTAINER_NAME'" >&2
    exit 1
  fi
  cacerts_path="${java_home}/lib/security/cacerts"
  echo "==> pointing the SSL Context Service at the container's JVM default truststore ($cacerts_path)" >&2
  ver="$(nifi_current_version "controller-services/$svc_id")" || true
  body="{\"revision\":{\"version\":$ver},\"component\":{\"id\":\"$svc_id\",\"properties\":{\"Truststore Filename\":\"$cacerts_path\",\"Truststore Password\":\"changeit\",\"Truststore Type\":\"PKCS12\"}}}"
  resp="$(nifi_api_put_checked "controller-services/$svc_id" "$body")"

  # In case the guessed property names above are wrong, print what NiFi actually expects so a
  # fix is a one-line change instead of another round-trip.
  echo "$resp" | py3 "
import json, sys
try:
    d = json.load(sys.stdin)
except Exception:
    sys.exit()
print('  SSL Context Service properties (name -> current value):', file=sys.stderr)
for name, value in d.get('component', {}).get('properties', {}).items():
    print(f'    {name!r}: {value!r}', file=sys.stderr)
" >&2

  SSL_CONTEXT_SVC="$svc_id"
  echo "$SSL_CONTEXT_SVC"
}

# set_pool_properties <svc_id> <conn_str> <require_tls> <connection_mode> - connection-mode is
# always included explicitly (never conditionally omitted), same reasoning as
# prefix-deny-list/prefix-only-list above: NiFi's property PUT is a partial merge, so leaving
# it out would leave whatever mode a previous run left in place instead of resetting it.
set_pool_properties() {
  local svc_id="$1" conn_str="$2" require_tls="$3" connection_mode="$4" read_from="$5"
  local mode_upper ver body
  mode_upper="$(tr '[:lower:]' '[:upper:]' <<< "$connection_mode")"
  ver="$(nifi_current_version "controller-services/$svc_id")" || true
  if [[ "$require_tls" == "true" ]]; then
    local ssl_id
    ssl_id="$(ensure_ssl_context_service)"
    body="{\"revision\":{\"version\":$ver},\"component\":{\"id\":\"$svc_id\",\"properties\":{\"connection-string\":\"$conn_str\",\"require-tls\":\"$require_tls\",\"ssl-context-service\":\"$ssl_id\",\"connection-mode\":\"$mode_upper\",\"read-from\":\"$read_from\"}}}"
  else
    body="{\"revision\":{\"version\":$ver},\"component\":{\"id\":\"$svc_id\",\"properties\":{\"connection-string\":\"$conn_str\",\"require-tls\":\"$require_tls\",\"connection-mode\":\"$mode_upper\",\"read-from\":\"$read_from\"}}}"
  fi
  nifi_api_put_checked "controller-services/$svc_id" "$body" > /dev/null
}

# The side that is a file has no server, so its pool keeps whatever it held and goes unused.
UNUSED_SVC=""
if [[ -n "$SOURCE_FILE" ]]; then
  UNUSED_SVC="$SVC_SOURCE"
else
  echo "==> setting source Redis connection details (mode=$SOURCE_CONNECTION_MODE)"
  set_pool_properties "$SVC_SOURCE" "$SOURCE_CONNECTION_STRING" "$SOURCE_REQUIRE_TLS" "$SOURCE_CONNECTION_MODE" "$SOURCE_READ_FROM_PROPERTY"
fi

if [[ -n "$TARGET_FILE" ]]; then
  UNUSED_SVC="$SVC_TARGET"
else
  echo "==> setting target Dragonfly connection details (mode=$TARGET_CONNECTION_MODE)"
  set_pool_properties "$SVC_TARGET" "$TARGET_CONNECTION_STRING" "$TARGET_REQUIRE_TLS" "$TARGET_CONNECTION_MODE" MASTER
fi

echo "==> enabling controller services"
nifi_cli pg-enable-services -pgid "$PG_ID" || true

echo "==> controller service status"
SERVICES_OK=true
nifi_api_get "flow/process-groups/$PG_ID/controller-services" | py3 "
import json, sys
d = json.load(sys.stdin)
bad = False
for s in d['controllerServices']:
    c = s['component']
    if s['id'] == '$UNUSED_SVC':
        continue
    print(f\"  {c['name']}: state={c.get('state')} validation={c.get('validationStatus')}\")
    if c.get('validationStatus') != 'VALID':
        bad = True
        for e in (c.get('validationErrors') or []):
            print(f'    - {e}')
sys.exit(1 if bad else 0)
" || SERVICES_OK=false

echo "==> processor status"
# `|| true`: this is a read-only display, same as the controller-service check above (which
# already guards itself via `|| SERVICES_OK=false`) - a transient API failure here shouldn't
# abort the rest of the script, just skip this one report.
nifi_api_get "process-groups/$PG_ID/processors" | py3 "
import json, sys
d = json.load(sys.stdin)
for p in d['processors']:
    c = p['component']
    print(f\"  {c['name']}: {c.get('validationStatus')}\")
    for e in (c.get('validationErrors') or []):
        print(f'    - {e}')
" || true

if [[ "$SERVICES_OK" != "true" ]]; then
  echo "warning: one or more controller services are still invalid; the flow will not run cleanly until that's fixed." >&2
fi

# run_oneshot_processor <proc-id> <label> [timeout-seconds] [extra-props] - sets this run's
# migration-id (plus <extra-props>, a literal ",\"name\":\"value\"" JSON fragment, for whatever
# else that one processor needs) on the given processor, starts it, waits for it to reach
# RUNNING, then stops it again. All the real work for SearchIndexExporter/SearchIndexRehydrator
# happens once, synchronously, in their own @OnScheduled method - a processor only reaches
# RUNNING once that returns, so polling for RUNNING is a genuine "did the one-shot work finish"
# signal, not just "did NiFi accept the request" (same distinction wait_for_processors_stopped's
# own comment makes for pg-stop).
# Stopping it again afterward resets it to pick up a fresh migration-id (and re-run its
# @OnScheduled) the next time this script runs. A processor whose @OnScheduled throws never
# reaches RUNNING - NiFi just keeps retrying it administratively forever - so this gives up after
# <timeout-seconds> and reports whatever status NiFi currently shows, rather than hanging.
run_oneshot_processor() {
  local proc_id="$1" label="$2" timeout="${3:-120}" extra_props="${4:-}" waited=0 status ver body
  ver="$(nifi_current_version "processors/$proc_id")" || true
  body="{\"revision\":{\"version\":$ver},\"component\":{\"id\":\"$proc_id\",\"config\":{\"properties\":{\"migration-id\":\"$MIGRATION_ID\"$extra_props}}}}"
  nifi_api_put_checked "processors/$proc_id" "$body" > /dev/null

  ver="$(nifi_current_version "processors/$proc_id")" || true
  nifi_api_put "processors/$proc_id/run-status" "{\"revision\":{\"version\":$ver},\"state\":\"RUNNING\",\"disconnectedNodeAcknowledged\":false}" > /dev/null

  while true; do
    status="$(nifi_api_get "processors/$proc_id" | py3 "
import json, sys
d = json.load(sys.stdin)
print(d.get('status', {}).get('runStatus', ''))
")" || status=""
    [[ "$status" == "Running" ]] && break
    if [[ "$waited" -ge "$timeout" ]]; then
      echo "warning: $label did not reach RUNNING within ${timeout}s (last status: ${status:-unknown}) - check its bulletins/validation errors in the NiFi UI or nifi-app.log; leaving it running so it keeps retrying" >&2
      return 1
    fi
    sleep 2
    waited=$((waited + 2))
  done

  ver="$(nifi_current_version "processors/$proc_id")" || true
  nifi_api_put "processors/$proc_id/run-status" "{\"revision\":{\"version\":$ver},\"state\":\"STOPPED\",\"disconnectedNodeAcknowledged\":false}" > /dev/null
  echo "  $label completed"
}

# Runs before the main flow starts, not after it finishes: unlike the original Lua/temp-key
# design, SearchIndexRehydrator reads definitions back from the shared Cursor State Cache
# (SearchIndexExporter's own hand-off, not the migrated data itself), so it has no dependency on
# any key having actually migrated yet. Creating an index this early just means it starts out
# empty (or partially populated) and gets kept current by the search module's own normal
# on-write indexing as ModuleTypeHandler/RedisBatchWriter write matching documents during the
# migration - functionally equivalent to creating it after the fact, without needing to wait for
# (or risk skipping, if sync polling couldn't confirm completion) DBSIZE/NiFi-idle confirmation
# the way the old design had to.
if [[ "$IGNORE_SEARCH_INDEXES" != "true" ]]; then
  if [[ -n "$PROC_SIDX_EXPORT" && -n "$PROC_SIDX_REHYDRATE" ]]; then
    echo "==> exporting search index definitions on the source (SearchIndexExporter)"
    run_oneshot_processor "$PROC_SIDX_EXPORT" "SearchIndexExporter" || true
    echo "==> rebuilding search indexes on the target (SearchIndexRehydrator)"
    run_oneshot_processor "$PROC_SIDX_REHYDRATE" "SearchIndexRehydrator" "" ",\"index-overwrite\":\"$INDEX_OVERWRITE\",$RENAME_PROPS" || true
  else
    echo "warning: SearchIndexExporter/SearchIndexRehydrator not found in this flow (older flow definition?) - search index migration skipped. Delete and re-import the process group (reset-r2dfly-flow.sh, then deploy-to-nifi.sh) to pick them up, or pass --ignore-search-indexes to silence this." >&2
  fi
fi

# --- File modes. KeyRecordFileWriter takes RedisBatchWriter's place after the deserializer, and
#     KeyRecordFileReader feeds RedisBatchWriter in the scan's place. Both are created on first use
#     and left DISABLED afterwards, so the whole-group start of a normal run never starts them. ---
NAR_BUNDLE='{"group":"io.dragonfly.nifi.redis","artifact":"nifi-redis-migration-nar","version":"1.0.0-SNAPSHOT"}'

# ensure_processor <type> <x> <y> - the id of this group's processor of that type, created if missing.
ensure_processor() {
  local type="$1" id
  id="$(nifi_api_post "process-groups/$PG_ID/processors" "{\"revision\":{\"version\":0},\"component\":{\"type\":\"io.dragonfly.nifi.redis.processors.$type\",\"bundle\":$NAR_BUNDLE,\"name\":\"$type\",\"position\":{\"x\":$2,\"y\":$3}}}" \
    | py3 "import json,sys; print(json.load(sys.stdin)['id'])")" || true
  if [[ -z "$id" ]]; then
    echo "error: could not create $type in $PG_ID" >&2; exit 1
  fi
  echo "$id"
}

# connection_id <source-id> <destination-id> <relationship>
connection_id() {
  nifi_api_get "process-groups/$PG_ID/connections" | py3 "
import json, sys
for c in json.load(sys.stdin)['connections']:
    k = c['component']
    if k['source']['id'] == '$1' and k['destination']['id'] == '$2' and '$3' in (k.get('selectedRelationships') or []):
        print(c['id'])
        break
" || true
}

connect_processors() {
  [[ -n "$(connection_id "$1" "$2" "$3")" ]] && return 0
  nifi_api_post "process-groups/$PG_ID/connections" "{\"revision\":{\"version\":0},\"component\":{\"source\":{\"id\":\"$1\",\"groupId\":\"$PG_ID\",\"type\":\"PROCESSOR\"},\"destination\":{\"id\":\"$2\",\"groupId\":\"$PG_ID\",\"type\":\"PROCESSOR\"},\"selectedRelationships\":[\"$3\"],\"backPressureObjectThreshold\":10000,\"backPressureDataSizeThreshold\":\"1 GB\"}}" \
    | py3 "import json,sys; json.load(sys.stdin)['id']" >/dev/null || { echo "error: could not connect $1 to $2 ($3)" >&2; exit 1; }
}

# disconnect_processors <source-id> <destination-id> <relationship> - drops what is queued first,
# since NiFi deletes only an empty connection.
disconnect_processors() {
  local id drop i
  id="$(connection_id "$1" "$2" "$3")"
  [[ -n "$id" ]] || return 0
  drop="$(nifi_api_post "flowfile-queues/$id/drop-requests" '{}' | py3 "import json,sys; print(json.load(sys.stdin)['dropRequest']['id'])")" || true
  for i in 1 2 3 4 5 6 7 8 9 10; do
    [[ -n "$drop" ]] || break
    nifi_api_get "flowfile-queues/$id/drop-requests/$drop" | py3 "import json,sys; sys.exit(0 if json.load(sys.stdin)['dropRequest']['finished'] else 1)" && break
    sleep 1
  done
  nifi_api_delete "connections/$id?version=$(nifi_current_version "connections/$id")" >/dev/null || true
  [[ -z "$(connection_id "$1" "$2" "$3")" ]] || { echo "error: could not remove the connection $id" >&2; exit 1; }
}

FILE_PROCESSORS_TO_START=()
FILE_RECORDS_BASE=0
KEYS_WRITTEN_BASE=0
SOURCE_FILE_RECORDS=0
if [[ -n "$SOURCE_FILE$TARGET_FILE$TRANSFORM_SCRIPT" && -z "$PROC_DEAD_LETTER" ]]; then
  echo "error: could not find the RedisDeadLetterWriter processor in $PG_ID. Re-import the baseline with reset-r2dfly-flow.sh." >&2; exit 1
fi
if [[ -n "$TARGET_FILE" ]]; then
  [[ -n "$PROC_FILE_WRITER" ]] || PROC_FILE_WRITER="$(ensure_processor KeyRecordFileWriter 1200 400)"
  PROC_VER="$(nifi_current_version "processors/$PROC_FILE_WRITER")" || true
  nifi_api_put_checked "processors/$PROC_FILE_WRITER" "{\"revision\":{\"version\":$PROC_VER},\"component\":{\"id\":\"$PROC_FILE_WRITER\",\"config\":{\"properties\":{\"file\":\"$TARGET_FILE\",\"format\":\"$TARGET_FILE_FORMAT\"}}}}" > /dev/null
  connect_processors "$PROC_FILE_WRITER" "$PROC_DEAD_LETTER" failure
  connect_processors "$PROC_DESER" "$PROC_FILE_WRITER" success
  disconnect_processors "$PROC_DESER" "$PROC_WRITER" success
  [[ -n "$PROC_HOOK" ]] && disconnect_processors "$PROC_DESER" "$PROC_HOOK" success
  FILE_PROCESSORS_TO_START=("$PROC_SCAN" "$PROC_DESER" "$PROC_FILE_WRITER" "$PROC_DEAD_LETTER")
elif [[ -n "$PROC_FILE_WRITER" ]]; then
  # Through the transform hook when there is one; the hook block below handles that case.
  [[ -n "$(connection_id "$PROC_DESER" "${PROC_HOOK:-none}" success)" ]] || connect_processors "$PROC_DESER" "$PROC_WRITER" success
  disconnect_processors "$PROC_DESER" "$PROC_FILE_WRITER" success
fi
if [[ -n "$SOURCE_FILE" ]]; then
  [[ -n "$PROC_FILE_READER" ]] || PROC_FILE_READER="$(ensure_processor KeyRecordFileReader 1200 0)"
  PROC_VER="$(nifi_current_version "processors/$PROC_FILE_READER")" || true
  nifi_api_put_checked "processors/$PROC_FILE_READER" "{\"revision\":{\"version\":$PROC_VER},\"component\":{\"id\":\"$PROC_FILE_READER\",\"config\":{\"properties\":{\"file\":\"$SOURCE_FILE\"}}}}" > /dev/null
  # A file read before under the same path would otherwise resume at its end.
  nifi_api_post "processors/$PROC_FILE_READER/state/clear-requests" '{}' > /dev/null || true
  connect_processors "$PROC_FILE_READER" "$PROC_WRITER" success
  connect_processors "$PROC_FILE_READER" "$PROC_DEAD_LETTER" failure
  FILE_PROCESSORS_TO_START=("$PROC_FILE_READER" "$PROC_WRITER" "$PROC_DEAD_LETTER")
fi
# Left disabled whatever this run does: a file run starts only its own processors, below.
[[ -n "$PROC_FILE_WRITER" ]] && set_processor_state "$PROC_FILE_WRITER" DISABLED
[[ -n "$PROC_FILE_READER" ]] && set_processor_state "$PROC_FILE_READER" DISABLED

# --- The transform hook: an ExecuteGroovyScript named "Transform Hook" in front of RedisBatchWriter.
#     Every connection into the writer, other than its own retry loop, is redirected to the hook, so
#     the scan, the live phase, the reconciler's repairs and a file import all pass through it.
#     Redirecting a connection keeps whatever is queued on it. Without --transform-script, a hook
#     left by an earlier run is bypassed and disabled. ---

# redirect_inputs <from-id> <to-id> - every connection into one processor, sent to another instead.
# A connection that would duplicate one already there is removed, so a record is never copied twice.
redirect_inputs() {
  local from="$1" to="$2" id src rels
  while IFS='|' read -r id src rels; do
    [[ -n "$id" ]] || continue
    if [[ -n "$(connection_id "$src" "$to" "${rels%%,*}")" ]]; then
      disconnect_processors "$src" "$from" "${rels%%,*}"
      continue
    fi
    nifi_api_put_checked "connections/$id" "{\"revision\":{\"version\":$(nifi_current_version "connections/$id")},\"component\":{\"id\":\"$id\",\"destination\":{\"id\":\"$to\",\"groupId\":\"$PG_ID\",\"type\":\"PROCESSOR\"}}}" > /dev/null
  done <<< "$(nifi_api_get "process-groups/$PG_ID/connections" | py3 "
import json, sys
for c in json.load(sys.stdin)['connections']:
    k = c['component']
    if k['destination']['id'] == '$from' and k['source']['id'] not in ('$from', '$to'):
        print(c['id'] + '|' + k['source']['id'] + '|' + ','.join(k.get('selectedRelationships') or []))
")"
}

if [[ -n "$TRANSFORM_SCRIPT" ]]; then
  HOOK_FILE="/opt/nifi/nifi-current/r2dfly-files/transform.groovy"
  runtime_exec "$CONTAINER_NAME" mkdir -p "$(dirname "$HOOK_FILE")"
  "$RUNTIME" cp "$TRANSFORM_SCRIPT" "$CONTAINER_NAME:$HOOK_FILE"
  if [[ -z "$PROC_HOOK" ]]; then
    PROC_HOOK="$(nifi_api_post "process-groups/$PG_ID/processors" '{"revision":{"version":0},"component":{"type":"org.apache.nifi.processors.groovyx.ExecuteGroovyScript","bundle":{"group":"org.apache.nifi","artifact":"nifi-groovyx-nar","version":"'"$NIFI_VERSION"'"},"name":"Transform Hook","position":{"x":1600,"y":400}}}' \
      | py3 "import json,sys; print(json.load(sys.stdin)['id'])")" || true
    [[ -n "$PROC_HOOK" ]] || { echo "error: could not create the Transform Hook processor" >&2; exit 1; }
  fi
  # DB is the source database, RedisShake's DB variable; a file source has none.
  SOURCE_DB="$(sed -n 's|^rediss\{0,1\}://[^/]*/\([0-9][0-9]*\).*|\1|p' <<< "${SOURCE_CONNECTION_STRING%%,*}")"
  echo "==> placing the transform hook in front of RedisBatchWriter ($TRANSFORM_SCRIPT, DB=${SOURCE_DB:-0})"
  set_processor_state "$PROC_HOOK" STOPPED
  PROC_VER="$(nifi_current_version "processors/$PROC_HOOK")" || true
  nifi_api_put_checked "processors/$PROC_HOOK" "{\"revision\":{\"version\":$PROC_VER},\"component\":{\"id\":\"$PROC_HOOK\",\"config\":{\"properties\":{\"Script File\":\"$HOOK_FILE\",\"Failure Strategy\":\"transfer to failure\",\"DB\":\"${SOURCE_DB:-0}\"}}}}" > /dev/null
  redirect_inputs "$PROC_WRITER" "$PROC_HOOK"
  connect_processors "$PROC_HOOK" "$PROC_WRITER" success
  connect_processors "$PROC_HOOK" "$PROC_DEAD_LETTER" failure
  # Every record waits in front of an invalid hook, so a script NiFi rejects stops the run here.
  for _ in 1 2 3 4 5 6 7 8 9 10; do
    HOOK_STATUS="$(nifi_api_get "processors/$PROC_HOOK" | py3 "
import json, sys
c = json.load(sys.stdin)['component']
print(c.get('validationStatus', '') + '|' + '; '.join(c.get('validationErrors') or []))
")" || true
    [[ "${HOOK_STATUS%%|*}" == "VALIDATING" || -z "$HOOK_STATUS" ]] || break
    sleep 1
  done
  if [[ "${HOOK_STATUS%%|*}" != "VALID" ]]; then
    echo "error: NiFi rejected the transform hook: ${HOOK_STATUS#*|}" >&2; exit 1
  fi
  [[ ${#FILE_PROCESSORS_TO_START[@]} -gt 0 ]] && FILE_PROCESSORS_TO_START+=("$PROC_HOOK")
elif [[ -n "$PROC_HOOK" ]]; then
  echo "==> bypassing the transform hook left by an earlier run"
  redirect_inputs "$PROC_HOOK" "$PROC_WRITER"
  set_processor_state "$PROC_HOOK" DISABLED
fi

# nifi_counter <name> - the counter summed across processors, 0 if never incremented.
nifi_counter() {
  nifi_api_get "counters" | py3 "
import json, sys
total = 0
for c in json.load(sys.stdin).get('counters', {}).get('aggregateSnapshot', {}).get('counters', []):
    # NiFi lists each counter twice: per processor, and again under \"All <type>'s\".
    if c.get('name') == '$1' and not c.get('context', '').startswith('All '):
        total += int(c.get('valueCount') or 0)
print(total)
" 2>/dev/null || echo 0
}

should_start() {
  case "$START_MODE" in
    yes) return 0 ;;
    no) return 1 ;;
    ask)
      if [[ ! -t 0 ]]; then
        echo "==> non-interactive shell; not starting the flow (pass --start to start automatically)"
        return 1
      fi
      read -r -p "Start the R2Dfly Migration flow now? [y/N] " reply
      [[ "$reply" =~ ^[Yy]$ ]]
      ;;
  esac
}

# redis_dbsize <container> <connection-string> <connection-mode> [cached-node-list] - see
# redis_cli in redis-lib.sh for how the container-vs-local fallback works. Prints nothing
# (caller treats empty as "couldn't read it") if neither a matching container nor a local
# redis-cli binary is available. connection-mode "cluster" sums DBSIZE across all master nodes
# (cluster-lib.sh) instead of querying a single node, which would otherwise only reflect that
# node's own shard. The optional 4th arg is a node list already fetched via
# cluster_lib_each_master (see SOURCE_CLUSTER_NODES/TARGET_CLUSTER_NODES below) - when given,
# this sums DBSIZE directly over it (cluster_lib_dbsize_sum_nodes) instead of re-running
# CLUSTER NODES from scratch (cluster_lib_dbsize_sum) - callers that poll repeatedly (like
# poll_until_synced, every few seconds for the whole migration) should always pass it, since
# cluster topology essentially never changes mid-migration.
redis_dbsize() {
  local container="$1" connstr="$2" mode="${3:-standalone}" cached_nodes="${4:-}"
  # `|| true` on both branches: this function's own doc comment promises "prints nothing ...
  # caller treats empty as couldn't read it" on failure - without it, a connection failure
  # would abort the whole script under set -e instead of actually reaching that documented,
  # already-handled-by-callers behavior.
  if [[ "$mode" == "cluster" ]]; then
    if [[ -n "$cached_nodes" ]]; then
      cluster_lib_dbsize_sum_nodes "$cached_nodes" 2>/dev/null || true
    else
      cluster_lib_dbsize_sum "$container" "$connstr" 2>/dev/null || true
    fi
  else
    redis_cli "$container" "$connstr" DBSIZE 2>/dev/null | tr -d '\r' || true
  fi
}

# probe_round_trip_ms <container> <connstr> - measures round-trip latency as PROBE_PINGS
# back-to-back PINGs inside a SINGLE redis-cli invocation (`-r N`), not one redis_cli() call per
# ping - this project's own container-exec/toolbox-fallback overhead (spinning up a whole
# container per call on the fallback path) would otherwise swamp the real number entirely.
# Deliberately not redis-cli's own --latency: it never terminates on its own (loops forever
# over one \r-updated line) and there's no portable way to bound it here - this project must
# run unmodified on a bare macOS host, which has neither GNU coreutils' `timeout` nor
# `gtimeout` (confirmed directly - neither exists there by default). Timed with bash's own
# `time` builtin (TIMEFORMAT) instead of `date +%N`, for the same bare-macOS-portability reason.
# Tries the named container first, then the toolbox fallback - same order as redis_cli() in
# redis-lib.sh, but that function can't be reused here since it buffers a single reply via
# command substitution, not a timed multi-rep run. Prints an integer milliseconds estimate, or
# nothing (and a nonzero return) if neither path could reach it at all.
PROBE_PINGS=50
probe_round_trip_ms() {
  local container="$1" connstr="$2" elapsed rc
  local TIMEFORMAT='%R'
  # `|| rc=$?` (one compound statement, not two) is load-bearing under set -e: `elapsed=$(...);
  # rc=$?` as separate statements dies on the first exec attempt's failure before `rc=$?` ever
  # runs, defeating the toolbox-fallback logic right below for the common case (a real remote
  # Redis not locally exec-able) instead of just falling through to it.
  rc=0
  elapsed="$( { time "$RUNTIME" exec -i "$container" redis-cli -r "$PROBE_PINGS" PING >/dev/null 2>/dev/null; } 2>&1 )" || rc=$?
  if [[ $rc -ne 0 ]]; then
    rc=0
    local fallback_connstr="${connstr%%,*}"
    elapsed="$( { time toolbox_run redis-cli -u "$fallback_connstr" -r "$PROBE_PINGS" PING >/dev/null 2>/dev/null; } 2>&1 )" || rc=$?
    [[ $rc -eq 0 ]] || return 1
  fi
  awk -v e="$elapsed" -v n="$PROBE_PINGS" 'BEGIN { v = (e * 1000 / n) + 0.5; if (v < 1) v = 1; printf "%d", int(v) }'
}

# auto_tune_poll_durations - best-effort: extends (never shrinks) --poll-timeout/
# --poll-max-duration to fit the actual migration's size, instead of leaving a one-size-fits-
# all constant that a genuinely large migration would trip while perfectly healthy. Skips
# itself entirely - silently keeping the plain defaults/whatever was explicitly passed - if the
# user already gave both flags explicitly, or if either side's latency can't be measured.
# The model is deliberately rough (see --help): round trips ~= keys / (batch-size *
# writer-concurrency), each costing about the slower side's measured latency, times a flat
# safety multiplier for everything a bare PING round trip can't capture at all - real payload
# transfer time, per-type (JSON/TopK/search-index) reconstruction overhead, general processing.
auto_tune_poll_durations() {
  if [[ "$POLL_TIMEOUT_EXPLICIT" == "true" && "$POLL_MAX_DURATION_EXPLICIT" == "true" ]]; then
    return 0
  fi

  echo "==> estimating a generous poll timeout: probing round-trip latency to source/target (${PROBE_PINGS:-3} pings each)"
  local src_ms tgt_ms
  
  if ! src_ms="$(probe_round_trip_ms "$SOURCE_CONTAINER" "$SOURCE_CONNECTION_STRING")"; then
    echo "  couldn't measure source latency - keeping plain defaults" >&2
    return 0
  fi
  if ! tgt_ms="$(probe_round_trip_ms "$TARGET_CONTAINER" "$TARGET_CONNECTION_STRING")"; then
    echo "  couldn't measure target latency - keeping plain defaults" >&2
    return 0
  fi

  local rtt_ms=$(( src_ms > tgt_ms ? src_ms : tgt_ms ))
  
  local src_count
  src_count="$(redis_dbsize "$SOURCE_CONTAINER" "$SOURCE_CONNECTION_STRING" "$SOURCE_CONNECTION_MODE" "${SOURCE_CLUSTER_NODES:-}")" || true
  if [[ -z "$src_count" ]]; then
    echo "  couldn't read source DBSIZE - keeping plain defaults" >&2
    return 0
  fi

  local safety_multiplier=5
  local batch_sz=${BATCH_SIZE:-50}
  local concurrency=${WRITER_CONCURRENCY:-1}
  
  local per_round=$(( batch_sz * concurrency ))
  [[ $per_round -lt 1 ]] && per_round=1
  
  local batches=$(( (src_count + per_round - 1) / per_round ))
  [[ $batches -lt 1 ]] && batches=1

  local estimated_seconds=$(( (batches * rtt_ms * safety_multiplier) / 1000 ))
  [[ $estimated_seconds -lt 60 ]] && estimated_seconds=60

  echo "  source=$src_count keys, round-trip~=${rtt_ms}ms, batch-size=$batch_sz, writer-concurrency=$concurrency -> ~${estimated_seconds}s estimated duration cap"

  if [[ "$POLL_MAX_DURATION_EXPLICIT" != "true" && $estimated_seconds -gt $POLL_MAX_DURATION ]]; then
    echo "  raising --poll-max-duration from ${POLL_MAX_DURATION}s to ${estimated_seconds}s to match"
    POLL_MAX_DURATION=$estimated_seconds
  fi

  local stall_estimate=$(( estimated_seconds / 4 ))
  [[ $stall_estimate -lt 30 ]] && stall_estimate=30
  [[ $stall_estimate -gt 1800 ]] && stall_estimate=1800
  
  if [[ "$POLL_TIMEOUT_EXPLICIT" != "true" && $stall_estimate -gt $POLL_TIMEOUT ]]; then
    echo "  raising --poll-timeout from ${POLL_TIMEOUT}s to ${stall_estimate}s to match"
    POLL_TIMEOUT=$stall_estimate
  fi
}

# nifi_poll_stats <pg_id> - one-line, best-effort supplement to the DBSIZE numbers above, from
# the flow's own live status: queued FlowFiles/bytes and active thread count are real-time
# gauges (not a rolling window), so they're a genuinely useful "is the pipeline backed up or
# keeping up" signal DBSIZE alone can't show. bytesWritten/"written" IS a rolling ~5-minute
# window (NiFi's own convention, same as its UI's "5 min" stats) rather than a since-start
# cumulative total - labeled "recent" in the printed line so it isn't mistaken for one. Prints
# nothing (caller just skips the line) if the API call fails for any reason - this is a
# supplementary display, never worth failing the actual poll loop over.
nifi_poll_stats() {
  local pgid="$1"
  # `|| true`: this function's own doc comment promises "prints nothing ... if the API call
  # fails for any reason" - the python side already swallows its own parsing errors via
  # try/except, but a bare nifi_api_get connectivity failure still needs this to actually reach
  # that documented behavior instead of aborting the whole poll loop under set -e.
  nifi_api_get "flow/process-groups/$pgid/status" 2>/dev/null | py3 "
import json, sys
try:
    d = json.load(sys.stdin)
    s = d['processGroupStatus']['aggregateSnapshot']
    print(f\"{s['queuedCount']}|{s['queuedSize']}|{s['activeThreadCount']}|{s['written']}\")
except Exception:
    pass
" 2>/dev/null || true
}

# print_timeout_warning - shared by both give-up paths below: --poll-timeout/--poll-max-duration
# are both somewhat arbitrary backstops on OUR polling loop, not on the flow itself - NiFi keeps
# migrating regardless of whether this script is still watching, so giving up here is not the
# same thing as the migration being done or stuck.
print_timeout_warning() {
  echo "warning: the flow of keys from source to target may continue past this script's timeout (the timeout is somewhat arbitrary in length). Please continue to check your target server, or check the NiFi flows for migrating keys, if some keys seem missing at first." >&2
  echo "warning: run simple-troubleshoot.sh if there appears to be any issue with the migration." >&2
}

# A file side is counted in key records: the lines of the file read, or the records written so far.
source_count() {
  if [[ -n "$SOURCE_FILE" ]]; then
    echo "$SOURCE_FILE_RECORDS"
  else
    redis_dbsize "$SOURCE_CONTAINER" "$SOURCE_CONNECTION_STRING" "$SOURCE_CONNECTION_MODE" "${SOURCE_CLUSTER_NODES:-}"
  fi
}
target_count() {
  if [[ -n "$TARGET_FILE" ]]; then
    echo $(( $(nifi_counter "File Records Written") - FILE_RECORDS_BASE ))
  elif [[ -n "$SOURCE_FILE" ]]; then
    # Keys already on the target would make its DBSIZE look like the import was done.
    echo $(( $(nifi_counter "Keys Written") - KEYS_WRITTEN_BASE ))
  else
    redis_dbsize "$TARGET_CONTAINER" "$TARGET_CONNECTION_STRING" "$TARGET_CONNECTION_MODE" "${TARGET_CLUSTER_NODES:-}"
  fi
}

poll_until_synced() {
  local interval="${POLL_INTERVAL:-5}"
  local timeout="${POLL_TIMEOUT:-300}"
  local max_duration="${POLL_MAX_DURATION:-3600}"
  local max_quiet="${POLL_QUIET_ROUNDS:-3}"

  echo "==> tracking ${SOURCE_FILE:-DBSIZE on '$SOURCE_CONTAINER'} (source) and ${TARGET_FILE:-DBSIZE on '$TARGET_CONTAINER'} (target) every ${interval}s"
  echo "    (gives up after ${timeout}s with no forward progress, or ${max_duration}s total either way)"
  
  local elapsed=0 last_progress_elapsed=0 src tgt last_tgt="" quiet_rounds=0 rate pct
  
  while true; do
    src="$(source_count)" || true
    tgt="$(target_count)" || true
    
    if [[ -z "$src" || -z "$tgt" ]]; then
      echo "  could not read DBSIZE (source='$src' target='$tgt') - check your redis-cli path. Giving up." >&2
      return 1
    fi

    pct=0
    [[ "$src" -gt 0 ]] && pct=$((tgt * 100 / src))
    
    rate=0
    if [[ -n "$last_tgt" && "$interval" -gt 0 ]]; then
      # Multiplied by 10 to give 1 decimal place of accuracy (e.g., 15 means 1.5 keys/s)
      local raw_rate=$(( ((tgt - last_tgt) * 10) / interval ))
      rate="$(awk -v r="$raw_rate" 'BEGIN {print r/10}')"
    fi
    
    echo "  source=$src  target=$tgt  (${pct}%, ${rate} keys/s)"

    local nifi_stats queued_count queued_size active_threads written
    nifi_stats="$(nifi_poll_stats "$PG_ID")" || true
    if [[ -n "$nifi_stats" ]]; then
      IFS='|' read -r queued_count queued_size active_threads written <<< "$nifi_stats"
      echo "    nifi: ${queued_count} FlowFiles queued (${queued_size}), ${active_threads} active threads, ${written} written (recent)"
    fi

    # nifi_idle gates both completion conditions below - DBSIZE alone isn't proof the flow is
    # actually done: other in-flight FlowFiles may just not have reached
    # RedisBatchWriter/ModuleTypeHandler yet even though the target's DBSIZE has caught up or
    # gone quiet, or (for the Stable Plateau heuristic specifically, built for prefix-filtered
    # migrations) DBSIZE simply isn't moving this tick because the scan is churning through a run
    # of filtered-out keys. Only actually gate on this when the NiFi stats call itself succeeded
    # this tick - if it didn't, fall back to DBSIZE alone (today's behavior) rather than stalling
    # forever on a signal we can't read.
    local nifi_idle=true
    if [[ -n "$nifi_stats" && "$queued_count" =~ ^[0-9]+$ && "$active_threads" =~ ^[0-9]+$ ]]; then
      [[ "$queued_count" -eq 0 && "$active_threads" -eq 0 ]] || nifi_idle=false
    fi

    # Completion Condition 1: Direct Catchup
    if [[ "$tgt" -ge "$src" ]]; then
      if [[ "$nifi_idle" == "true" ]]; then
        echo "==> target has caught up to source ($tgt/$src keys, 100%) - migration appears complete"
        return 0
      fi
      echo "    target has caught up on DBSIZE, but NiFi still shows ${queued_count} queued / ${active_threads} active - waiting for the flow to drain before treating this as synced"
      last_progress_elapsed=$elapsed
      quiet_rounds=0
    # Completion Condition 2: Stable Plateau (Heuristic for filtered migrations) - only
    # evaluated once Condition 1 hasn't already caught (and isn't itself just waiting on NiFi
    # to drain), so a caught-up-but-draining tick doesn't also spam this heuristic's own
    # "waiting to drain" message right below it.
    elif [[ -n "$last_tgt" && "$tgt" -eq "$last_tgt" && "$tgt" -gt 0 ]]; then
      quiet_rounds=$((quiet_rounds + 1))
      if [[ "$quiet_rounds" -ge "$max_quiet" ]]; then
        if [[ "$nifi_idle" == "true" ]]; then
          echo "==> target stopped growing at $tgt keys (${pct}% of source) - treating scan as complete"
          return 0
        fi
        echo "    target has been stable at $tgt keys for ${quiet_rounds} rounds, but NiFi still shows ${queued_count} queued / ${active_threads} active - waiting for the flow to drain before treating this as synced"
        last_progress_elapsed=$elapsed
      fi
    elif [[ "$tgt" != "$last_tgt" ]]; then
      quiet_rounds=0
      last_progress_elapsed=$elapsed
    fi
    last_tgt="$tgt"

    local stalled_for=$((elapsed - last_progress_elapsed))
    if [[ "$stalled_for" -ge "$timeout" ]]; then
      echo "==> gave up after ${stalled_for}s with no growth (target stuck at $tgt/$src keys)."
      print_timeout_warning
      return 1
    fi
    
    if [[ "$elapsed" -ge "$max_duration" ]]; then
      echo "==> gave up after ${max_duration}s total duration limit reached."
      print_timeout_warning
      return 1
    fi

    sleep "$interval"
    elapsed=$((elapsed + interval))
  done
}


if should_start; then
  if [[ ${#FILE_PROCESSORS_TO_START[@]} -gt 0 ]]; then
    echo "==> starting only the processors this file run uses"
    FILE_RECORDS_BASE="$(nifi_counter "File Records Written")"
    KEYS_WRITTEN_BASE="$(nifi_counter "Keys Written")"
    if [[ -n "$SOURCE_FILE" ]]; then
      SOURCE_FILE_RECORDS="$(runtime_exec "$CONTAINER_NAME" grep -c . "$SOURCE_FILE" | tr -d '[:space:]')" || true
      echo "  $SOURCE_FILE holds ${SOURCE_FILE_RECORDS:=0} key records"
    fi
    for proc_id in "${FILE_PROCESSORS_TO_START[@]}"; do
      set_processor_state "$proc_id" STOPPED
      set_processor_state "$proc_id" RUNNING
    done
  else
    echo "==> starting the flow"
    nifi_cli pg-start -pgid "$PG_ID"
  fi
  echo "==> flow started"
  if [[ "$POLL_MODE" == "yes" ]]; then
    # Fetched once here (CLUSTER NODES, on whichever side is cluster-mode) and reused for every
    # DBSIZE call auto_tune_poll_durations/poll_until_synced make below - see redis_dbsize's own
    # comment for why re-deriving this from scratch on every poll tick would be wasteful.
    SOURCE_CLUSTER_NODES=""
    TARGET_CLUSTER_NODES=""
    [[ "$SOURCE_CONNECTION_MODE" == "cluster" ]] && SOURCE_CLUSTER_NODES="$(cluster_lib_each_master "$SOURCE_CONTAINER" "$SOURCE_CONNECTION_STRING")"
    [[ "$TARGET_CONNECTION_MODE" == "cluster" ]] && TARGET_CLUSTER_NODES="$(cluster_lib_each_master "$TARGET_CONTAINER" "$TARGET_CONNECTION_STRING")"
    POLL_OK=true
    if [[ ${#FILE_PROCESSORS_TO_START[@]} -gt 0 ]]; then
      # Stopping a file run early would leave a partial file, so only a stall ends the wait.
      [[ "$POLL_MAX_DURATION_EXPLICIT" == "true" ]] || POLL_MAX_DURATION=31536000
    else
      auto_tune_poll_durations
    fi
    poll_until_synced || POLL_OK=false
    if [[ "$POLL_OK" != "true" && ${#FILE_PROCESSORS_TO_START[@]} -gt 0 ]]; then
      echo "error: the file run did not finish; its processors are left running. Check the flow, then rerun." >&2
      exit 1
    fi
  fi
  if [[ ${#FILE_PROCESSORS_TO_START[@]} -gt 0 && "$POLL_MODE" == "yes" ]]; then
    echo "==> stopping the file run's processors"
    for proc_id in "${FILE_PROCESSORS_TO_START[@]}"; do
      set_processor_state "$proc_id" STOPPED
    done
    wait_for_processors_stopped "$PG_ID" || true
    [[ -n "$PROC_FILE_WRITER" ]] && set_processor_state "$PROC_FILE_WRITER" DISABLED
    [[ -n "$PROC_FILE_READER" ]] && set_processor_state "$PROC_FILE_READER" DISABLED
    [[ -n "$TARGET_FILE" ]] && echo "    key records written to $TARGET_FILE: $(target_count)"
  fi
else
  echo "==> flow left stopped. Start it later with: nifi pg-start -pgid $PG_ID (via the NiFi CLI), or from the canvas."
fi

echo "==> migration run '$MIGRATION_ID' finished; full settings/activity log at $MIGRATION_LOG"
