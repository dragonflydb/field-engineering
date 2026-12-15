#!/bin/sh
# Start the harness's conversational agent against REDIS_URL (the store proxy).
# On first start, load the demo data the default task queries: the music
# instrument reviews, their embeddings, the search index, and the seed knowledge.
# Computing the embeddings on CPU takes most of an hour; Dragonfly keeps them in
# its volume, and the key loadcheck:demo-data-complete marks a finished load. On
# later starts, delete everything except the reviews and that marker, and reseed
# the knowledge, so each run starts from a fresh deployment's state.
set -e
cd /app/conversational-agent

MODE=$(python - <<'EOF'
import os, time, redis
r = redis.Redis.from_url(os.environ["REDIS_URL"], protocol=2)
for _ in range(300):
    try:
        r.ping(); break
    except Exception:
        time.sleep(1)
else:
    raise SystemExit("store not reachable at " + os.environ["REDIS_URL"])
if not r.exists("loadcheck:demo-data-complete"):
    print("load")             # first start, or an earlier load was interrupted
elif b"idx_musicequipment_reviews" in r.execute_command("FT._LIST"):
    print("reset")
else:
    print("reset-index")      # data restored from a snapshot without its index
EOF
)

if [ "$MODE" = load ]; then
  echo "loading demo data (first start only; the embeddings take most of an hour on CPU)"
  python ../load_reviews.py -U "$REDIS_URL"
  python ../add_embeddings.py -U "$REDIS_URL"
else
  echo "demo data present; clearing the agent's state from earlier runs"
  python - <<'EOF'
import os, redis
r = redis.Redis.from_url(os.environ["REDIS_URL"], protocol=2)
n = 0
for k in r.scan_iter(count=1000):
    if not k.startswith((b"review:", b"loadcheck:")):
        r.unlink(k); n += 1
print(f"deleted {n} keys; kept {r.dbsize()}")
EOF
fi
if [ "$MODE" != reset ]; then
  python ../build_search_index.py -U "$REDIS_URL"
fi
if [ "$MODE" = load ]; then
  python -c "import os, redis; redis.Redis.from_url(os.environ['REDIS_URL']).set('loadcheck:demo-data-complete', '1')"
fi
python seed_knowledge.py -U "$REDIS_URL"

exec python app.py --web-port 9026 -U "$REDIS_URL"
