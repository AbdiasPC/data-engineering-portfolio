#!/usr/bin/env bash
# Wait for one retail_daily run, by its run ID: exit 0 when it succeeds,
# 1 when it fails or after TIMEOUT seconds. `make airflow-trigger` saves the ID
# of the run it starts and `make airflow-wait` passes it here as RUN_ID, so
# older runs in the history (a success from yesterday, a failure fixed since)
# never decide the outcome. AIRFLOW is the command that runs the Airflow CLI
# (make passes `docker compose ... exec -T airflow-scheduler airflow`).
set -euo pipefail

: "${RUN_ID:?set RUN_ID to the run to wait for (make airflow-trigger saves it)}"
: "${AIRFLOW:?set AIRFLOW to the command that runs the Airflow CLI}"
TIMEOUT=${TIMEOUT:-900}
deadline=$((SECONDS + TIMEOUT))

state() {
  # shellcheck disable=SC2086 # AIRFLOW is a command line, split on purpose
  $AIRFLOW dags list-runs retail_daily -o plain 2>/dev/null |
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
