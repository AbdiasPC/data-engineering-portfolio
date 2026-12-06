#!/usr/bin/env bash
# Wait until the retail_daily DAG has a finished run: exit 0 on success,
# 1 on a failed run or after TIMEOUT seconds. Used by CI after
# `make airflow-trigger`; handy locally too.
set -euo pipefail

NAMESPACE=${AIRFLOW_NS:-airflow}
KUBECTL=${KUBECTL:-kubectl}
TIMEOUT=${TIMEOUT:-900}
deadline=$((SECONDS + TIMEOUT))

pod=$("$KUBECTL" get pod --namespace "$NAMESPACE" -l component=scheduler -o name | head -1)
runs() {
  "$KUBECTL" exec --namespace "$NAMESPACE" "$pod" -c scheduler -- \
    airflow dags list-runs retail_daily --state "$1" -o plain 2>/dev/null | grep -c retail_daily || true
}

while ((SECONDS < deadline)); do
  if (($(runs failed) > 0)); then
    echo "A retail_daily run failed."
    exit 1
  fi
  if (($(runs success) > 0)); then
    echo "retail_daily finished a run successfully."
    exit 0
  fi
  echo "Waiting for retail_daily... ($((deadline - SECONDS))s left)"
  sleep 15
done
echo "Timed out after ${TIMEOUT}s."
exit 1
