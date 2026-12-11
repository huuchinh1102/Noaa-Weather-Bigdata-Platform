#!/usr/bin/env bash
set -euo pipefail
export MSYS_NO_PATHCONV=1

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
CONTEXT="${K8S_CONTEXT:-kind-noaa-cluster}"
NAMESPACE="${K8S_NAMESPACE:-noaa-platform}"

SMOKE=false
EXECUTORS=2
while [[ $# -gt 0 ]]; do
  case "$1" in
    --smoke)
      SMOKE=true
      shift
      ;;
    --executors)
      EXECUTORS="${2:?Missing value for --executors}"
      shift 2
      ;;
    *)
      echo "Unknown option: $1" >&2
      echo "Usage: $0 [--smoke] [--executors N]" >&2
      exit 1
      ;;
  esac
done

POD="$(kubectl --context "${CONTEXT}" -n "${NAMESPACE}" get pods -l app=spark-client -o jsonpath='{.items[0].metadata.name}')"
if [[ -z "${POD}" ]]; then
  echo "ERROR: spark-client pod not found in namespace ${NAMESPACE}." >&2
  exit 1
fi

REMOTE_CSV="/tmp/01_storage_comparison.csv"
EXTRA_ARGS=""
if [[ "${SMOKE}" == "true" ]]; then
  EXTRA_ARGS="--synthetic-test-rows 10000"
fi

echo "=== Running Experiment 1: Storage Format Comparison (executors=${EXECUTORS}, smoke=${SMOKE}) ==="
kubectl --context "${CONTEXT}" -n "${NAMESPACE}" exec "${POD}" -- /bin/sh -c \
  "/opt/spark/bin/spark-submit --deploy-mode client --conf spark.executor.instances=${EXECUTORS} --conf spark.driver.host=\$(hostname -i) /opt/spark/jobs/experiments/benchmark_workloads.py --mode storage --output-csv ${REMOTE_CSV} ${EXTRA_ARGS}"

if [[ "${SMOKE}" == "true" ]]; then
  echo "=== Smoke Output CSV ==="
  kubectl --context "${CONTEXT}" -n "${NAMESPACE}" exec "${POD}" -- /bin/sh -c "cat ${REMOTE_CSV} && rm -f ${REMOTE_CSV}"
else
  mkdir -p "${REPO_ROOT}/docs/experiment_results"
  (cd "${REPO_ROOT}" && kubectl --context "${CONTEXT}" -n "${NAMESPACE}" cp "${POD}:${REMOTE_CSV}" "docs/experiment_results/01_storage_comparison.csv")
  echo "Saved result CSV -> docs/experiment_results/01_storage_comparison.csv"
fi
