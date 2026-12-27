#!/usr/bin/env bash
# Start a Spark standalone cluster (1 master + N one-core workers) as processes on
# this machine, without Docker. The pip package of PySpark has no sbin/ scripts, so
# the daemons are started through spark-class.
#   ./scripts/start_cluster.sh 4      # master + 4 workers; stop with Ctrl+C
set -euo pipefail
WORKERS="${1:-2}"
HOST="${SPARK_HOST:-127.0.0.1}"
SPARK_HOME="${SPARK_HOME:-$(python3 -c 'import pyspark, os; print(os.path.dirname(pyspark.__file__))')}"
export SPARK_HOME SPARK_LOCAL_IP="${SPARK_LOCAL_IP:-$HOST}"
WORK_DIR="$(mktemp -d)"
trap 'kill $(jobs -p) 2>/dev/null || true' EXIT
"${SPARK_HOME}/bin/spark-class" org.apache.spark.deploy.master.Master --host "$HOST" --port 7077 --webui-port 8080 &
sleep 4
for index in $(seq 1 "${WORKERS}"); do
  "${SPARK_HOME}/bin/spark-class" org.apache.spark.deploy.worker.Worker --cores 1 --memory 1g \
    --work-dir "${WORK_DIR}/worker-${index}" "spark://${HOST}:7077" &
done
echo "master: spark://${HOST}:7077  workers: ${WORKERS}"
wait
