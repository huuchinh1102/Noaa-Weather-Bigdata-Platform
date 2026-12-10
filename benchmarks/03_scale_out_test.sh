#!/usr/bin/env bash
set -euo pipefail
export MSYS_NO_PATHCONV=1

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
CONTEXT="${K8S_CONTEXT:-kind-noaa-cluster}"
NAMESPACE="${K8S_NAMESPACE:-noaa-platform}"

SMOKE=false
YEARS=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --smoke)
      SMOKE=true
      shift
      ;;
    --years)
      YEARS="${2:?Missing value for --years}"
      shift 2
      ;;
    *)
      echo "Unknown option: $1" >&2
      echo "Usage: $0 [--smoke] [--years 2020,2021,2022,2023]" >&2
      exit 1
      ;;
  esac
done

POD="$(kubectl --context "${CONTEXT}" -n "${NAMESPACE}" get pods -l app=spark-client -o jsonpath='{.items[0].metadata.name}')"
if [[ -z "${POD}" ]]; then
  echo "ERROR: spark-client pod not found in namespace ${NAMESPACE}." >&2
  exit 1
fi

REMOTE_CSV="/tmp/03_scale_out.csv"
kubectl --context "${CONTEXT}" -n "${NAMESPACE}" exec "${POD}" -- rm -f "${REMOTE_CSV}"

EXTRA_ARGS=""
if [[ "${SMOKE}" == "true" ]]; then
  EXTRA_ARGS="--synthetic-test-rows 50000 --repartition 16"
elif [[ -n "${YEARS}" ]]; then
  EXTRA_ARGS="--years ${YEARS}"
fi

echo "=== Running Experiment 3: Scale-Out 1 -> 2 -> 4 Executors (smoke=${SMOKE}) ==="
for EXEC_COUNT in 1 2 4; do
  echo "--- Running with ${EXEC_COUNT} Spark executor(s) ---"
  kubectl --context "${CONTEXT}" -n "${NAMESPACE}" exec "${POD}" -- /bin/sh -c \
    "/opt/spark/bin/spark-submit --deploy-mode client --conf spark.executor.instances=${EXEC_COUNT} --conf spark.driver.host=\$(hostname -i) /opt/spark/jobs/experiments/benchmark_workloads.py --mode scale_out --executors ${EXEC_COUNT} --output-csv ${REMOTE_CSV} ${EXTRA_ARGS}"
done

echo "=== Scale-Out Summary ==="
kubectl --context "${CONTEXT}" -n "${NAMESPACE}" exec "${POD}" -- cat "${REMOTE_CSV}"

if [[ "${SMOKE}" == "true" ]]; then
  kubectl --context "${CONTEXT}" -n "${NAMESPACE}" exec "${POD}" -- rm -f "${REMOTE_CSV}"
else
  mkdir -p "${REPO_ROOT}/docs/experiment_results"
  (cd "${REPO_ROOT}" && kubectl --context "${CONTEXT}" -n "${NAMESPACE}" cp "${POD}:${REMOTE_CSV}" "docs/experiment_results/03_scale_out.csv")
  echo "Saved result CSV -> docs/experiment_results/03_scale_out.csv"
fi
