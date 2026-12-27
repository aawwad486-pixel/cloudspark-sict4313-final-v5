#!/usr/bin/env bash
# Run the whole project on a cloud machine with Docker (for example a GitHub
# Codespace) and pack the evidence for the report into cloud_evidence.zip.
#   bash scripts/cloud_demo.sh          # workers = CPU cores, at most 4
#   bash scripts/cloud_demo.sh 2        # two workers
set -uo pipefail
cd "$(dirname "$0")/.."
CORES="$(nproc)"
WORKERS="${1:-$(( CORES < 4 ? CORES : 4 ))}"
export SPARK_WORKERS="$WORKERS"
CONFIGS=1; [ "$WORKERS" -ge 2 ] && CONFIGS=1,2; [ "$WORKERS" -ge 4 ] && CONFIGS=1,2,4
OUT=cloud_evidence
rm -rf "$OUT" "$OUT.zip"; mkdir -p "$OUT"
STATUS=0
in_app() { docker compose exec -T app "$@"; }

echo "== 1/5 building and starting: MinIO, Spark master, $WORKERS worker(s), web app"
docker compose build app && docker compose up -d || exit 1
for _ in $(seq 60); do curl -fs localhost:8000/healthz >/dev/null && break; sleep 2; done
curl -fs localhost:8000/healthz >/dev/null || { docker compose logs --tail 50 app; exit 1; }
for _ in $(seq 60); do
  ALIVE="$(curl -fs localhost:8080/json/ | python3 -c 'import json,sys; print(json.load(sys.stdin)["aliveworkers"])' 2>/dev/null || echo 0)"
  [ "$ALIVE" = "$WORKERS" ] && break; sleep 2
done
echo "workers alive: $ALIVE of $WORKERS"
[ "$ALIVE" = "$WORKERS" ] || { docker compose logs --tail 50 spark-master spark-worker; exit 1; }

echo "== 2/5 dataset"
in_app python scripts/prepare_dataset.py || exit 1

echo "== 3/5 upload, preparation and the four tasks through the web interface"
in_app python scripts/cloud_run.py 2>&1 | tee "$OUT/cloud_run.log" || STATUS=1

echo "== 4/5 performance study: K-Means and the classifier at $CONFIGS worker(s)"
URI="$(in_app cat data/evidence/dataset_uri.txt | tr -d '\r')"
in_app env BENCH_RESULTS_DIR=/app/data/evidence/bench python bench/run_bench.py --mode cluster \
  --configs "$CONFIGS" --scale "${BENCH_SCALE:-3}" --dataset "$URI" 2>&1 | tee "$OUT/bench.log" || STATUS=1
in_app env BENCH_RESULTS_DIR=/app/data/evidence/bench python bench/analyze.py || STATUS=1

echo "== 5/5 collecting evidence"
docker compose cp app:/app/data/evidence/. "$OUT/" || STATUS=1
docker compose ps > "$OUT/containers.txt"
curl -fs localhost:8080/json/ > "$OUT/spark_master.json"
{ echo "date: $(date -u +%FT%TZ)"; echo "codespace: ${CODESPACE_NAME:-no}"; echo "cores: $CORES"
  echo "workers: $WORKERS"; free -h; lscpu | grep 'Model name'; docker --version
  echo "commit: $(git rev-parse HEAD 2>/dev/null)"; } > "$OUT/environment.txt"
python3 -m zipfile -c "$OUT.zip" "$OUT"
echo
[ "$STATUS" = 0 ] && echo "ALL STEPS PASSED" || echo "SOME STEPS FAILED - see $OUT/cloud_run.log and $OUT/bench.log"
echo "Evidence: $OUT.zip   App: port 8000   Spark: port 8080   MinIO: port 9001"
exit "$STATUS"
