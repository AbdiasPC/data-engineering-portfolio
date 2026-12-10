#!/usr/bin/env bash
# Wait for one retail_daily run, by its run ID: exit 0 when it succeeds,
# 1 when it fails or after TIMEOUT seconds. `make airflow-trigger` saves the ID
# of the run it starts and `make airflow-wait` passes it here as RUN_ID, so
# older runs in the history (a success from yesterday, a failure fixed since)
# never decide the outcome.
set -euo pipefail

: "${RUN_ID:?set RUN_ID to the run to wait for (make airflow-trigger saves it)}"
NAMESPACE=${AIRFLOW_NS:-airflow}
KUBECTL=${KUBECTL:-kubectl}
TIMEOUT=${TIMEOUT:-900}
deadline=$((SECONDS + TIMEOUT))

pod=$("$KUBECTL" get pod --namespace "$NAMESPACE" -l component=scheduler -o name | head -1)
state() {
  "$KUBECTL" exec --namespace "$NAMESPACE" "$pod" -c scheduler -- \
    airflow dags list-runs retail_daily -o plain 2>/dev/null |
    awk -v id="$RUN_ID" '$1 == "retail_daily" && $2 == id { print $3 }' || true
}

while ((SECONDS < deadline)); do
  current=$(state)
  case "$current" in
    success)
      echo "retail_daily run $RUN_ID succeeded."
      exit 0
      ;;
    failed)
      echo "retail_daily run $RUN_ID failed."
      exit 1
      ;;
  esac
  echo "Waiting for retail_daily run $RUN_ID (${current:-not listed yet})... ($((deadline - SECONDS))s left)"
  sleep 15
done
echo "Timed out after ${TIMEOUT}s waiting for run $RUN_ID."
exit 1
