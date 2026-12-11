#!/usr/bin/env bash
set -euo pipefail
export MSYS_NO_PATHCONV=1

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
CONTEXT="${K8S_CONTEXT:-kind-noaa-cluster}"
NAMESPACE="${K8S_NAMESPACE:-noaa-platform}"

SMOKE=false
EXECUTORS=4
TASK_SLEEP_MS=0
while [[ $# -gt 0 ]]; do
  case "$1" in
    --smoke)
      SMOKE=true
      EXECUTORS=2
      TASK_SLEEP_MS=1200
      shift
      ;;
    --executors)
      EXECUTORS="${2:?Missing value for --executors}"
      shift 2
      ;;
    --task-sleep-ms)
      TASK_SLEEP_MS="${2:?Missing value for --task-sleep-ms}"
      shift 2
      ;;
    *)
      echo "Unknown option: $1" >&2
      echo "Usage: $0 [--smoke] [--executors N] [--task-sleep-ms MS]" >&2
      exit 1
      ;;
  esac
done

POD="$(kubectl --context "${CONTEXT}" -n "${NAMESPACE}" get pods -l app=spark-client -o jsonpath='{.items[0].metadata.name}')"
if [[ -z "${POD}" ]]; then
  echo "ERROR: spark-client pod not found in namespace ${NAMESPACE}." >&2
  exit 1
fi

REMOTE_CSV="/tmp/05_fault_tolerance.csv"
kubectl --context "${CONTEXT}" -n "${NAMESPACE}" exec "${POD}" -- rm -f "${REMOTE_CSV}"

EXTRA_ARGS="--repartition 16 --task-sleep-ms ${TASK_SLEEP_MS}"
if [[ "${SMOKE}" == "true" ]]; then
  EXTRA_ARGS="${EXTRA_ARGS} --synthetic-test-rows 20000"
fi

echo "=== Running Experiment 5: Fault Tolerance (executors=${EXECUTORS}, smoke=${SMOKE}) ==="
echo "--- [Step 1/3] Baseline run (no failure) ---"
kubectl --context "${CONTEXT}" -n "${NAMESPACE}" exec "${POD}" -- /bin/sh -c \
  "/opt/spark/bin/spark-submit --deploy-mode client --conf spark.executor.instances=${EXECUTORS} --conf spark.driver.host=\$(hostname -i) /opt/spark/jobs/experiments/benchmark_workloads.py --mode fault_tolerance --run-type baseline --executors ${EXECUTORS} --output-csv ${REMOTE_CSV} ${EXTRA_ARGS}"

echo "--- [Step 2/3] Fault-injected run (will kill 1 live Spark executor pod mid-job) ---"
kubectl --context "${CONTEXT}" -n "${NAMESPACE}" exec "${POD}" -- /bin/sh -c \
  "/opt/spark/bin/spark-submit --deploy-mode client --conf spark.executor.instances=${EXECUTORS} --conf spark.driver.host=\$(hostname -i) /opt/spark/jobs/experiments/benchmark_workloads.py --mode fault_tolerance --run-type fault_injected --executors ${EXECUTORS} --output-csv ${REMOTE_CSV} ${EXTRA_ARGS}" &
JOB_PID=$!

VICTIM_POD=""
for _ in $(seq 1 60); do
  if ! kill -0 "${JOB_PID}" 2>/dev/null; then
    break
  fi
  VICTIM_POD="$(kubectl --context "${CONTEXT}" -n "${NAMESPACE}" get pods -l spark-role=executor --field-selector=status.phase=Running -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)"
  if [[ -n "${VICTIM_POD}" ]]; then
    break
  fi
  sleep 1
done

if [[ -z "${VICTIM_POD}" ]]; then
  wait "${JOB_PID}" || true
  echo "ERROR: Could not catch a Running Spark executor pod to kill." >&2
  exit 1
fi

sleep 2
echo "Injecting fault at $(date -u +%Y-%m-%dT%H:%M:%SZ): deleting pod ${VICTIM_POD}..."
kubectl --context "${CONTEXT}" -n "${NAMESPACE}" delete pod "${VICTIM_POD}" --grace-period=0 --force

echo "Waiting for Spark job (PID ${JOB_PID}) to recover and complete..."
wait "${JOB_PID}"

echo "--- [Step 3/3] Verifying Data Consistency (baseline vs fault_injected) ---"
CSV_CONTENT="$(kubectl --context "${CONTEXT}" -n "${NAMESPACE}" exec "${POD}" -- cat "${REMOTE_CSV}")"
echo "${CSV_CONTENT}"

BASE_ROWS=""
BASE_SUM=""
BASE_TIME=""
FAULT_ROWS=""
FAULT_SUM=""
FAULT_TIME=""

while IFS=',' read -r run_type _exec rows checksum runtime; do
  run_type="${run_type//$'\r'/}"
  runtime="${runtime//$'\r'/}"
  if [[ "${run_type}" == "baseline" ]]; then
    BASE_ROWS="${rows}"
    BASE_SUM="${checksum}"
    BASE_TIME="${runtime}"
  elif [[ "${run_type}" == "fault_injected" ]]; then
    FAULT_ROWS="${rows}"
    FAULT_SUM="${checksum}"
    FAULT_TIME="${runtime}"
  fi
done <<< "${CSV_CONTENT}"

if [[ -z "${BASE_ROWS}" || -z "${FAULT_ROWS}" ]]; then
  echo "ERROR: Missing baseline or fault_injected row in ${REMOTE_CSV}." >&2
  exit 1
fi

if [[ "${BASE_ROWS}" != "${FAULT_ROWS}" || "${BASE_SUM}" != "${FAULT_SUM}" ]]; then
  echo "ERROR: Data consistency check FAILED! baseline=(${BASE_ROWS}, ${BASE_SUM}) vs fault_injected=(${FAULT_ROWS}, ${FAULT_SUM})" >&2
  exit 1
fi

echo "CONSISTENCY CHECK PASSED: row_count=${FAULT_ROWS}, checksum_temp_sum=${FAULT_SUM} (baseline=${BASE_TIME}s, fault_injected=${FAULT_TIME}s, victim=${VICTIM_POD})"

if [[ "${SMOKE}" == "true" ]]; then
  kubectl --context "${CONTEXT}" -n "${NAMESPACE}" exec "${POD}" -- rm -f "${REMOTE_CSV}"
else
  mkdir -p "${REPO_ROOT}/docs/experiment_results"
  (cd "${REPO_ROOT}" && kubectl --context "${CONTEXT}" -n "${NAMESPACE}" cp "${POD}:${REMOTE_CSV}" "docs/experiment_results/05_fault_tolerance.csv")
  echo "Saved result CSV -> docs/experiment_results/05_fault_tolerance.csv"
fi
