#!/usr/bin/env bash
set -euo pipefail
export MSYS_NO_PATHCONV=1

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
CONTEXT="${K8S_CONTEXT:-kind-noaa-cluster}"
NAMESPACE="${K8S_NAMESPACE:-noaa-platform}"

SMOKE=false
EXECUTORS=4
while [[ $# -gt 0 ]]; do
  case "$1" in
    --smoke)
      SMOKE=true
      EXECUTORS=2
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

REMOTE_CSV="/tmp/04_data_scale.csv"
kubectl --context "${CONTEXT}" -n "${NAMESPACE}" exec "${POD}" -- rm -f "${REMOTE_CSV}"

echo "=== Running Experiment 4: Data Scale Benchmark (executors=${EXECUTORS}, smoke=${SMOKE}) ==="
if [[ "${SMOKE}" == "true" ]]; then
  TIERS=("smoke_10k:10000" "smoke_25k:25000" "smoke_50k:50000")
  for ENTRY in "${TIERS[@]}"; do
    LABEL="${ENTRY%%:*}"
    ROWS="${ENTRY##*:}"
    echo "--- Scale tier ${LABEL} (${ROWS} synthetic rows) ---"
    kubectl --context "${CONTEXT}" -n "${NAMESPACE}" exec "${POD}" -- /bin/sh -c \
      "/opt/spark/bin/spark-submit --deploy-mode client --conf spark.executor.instances=${EXECUTORS} --conf spark.driver.host=\$(hostname -i) /opt/spark/jobs/experiments/benchmark_workloads.py --mode data_scale --scale-label ${LABEL} --synthetic-test-rows ${ROWS} --repartition 16 --output-csv ${REMOTE_CSV}"
  done
else
  TIER_5GB="${TIER_5GB_YEARS:-2023,2024}"
  TIER_20GB="${TIER_20GB_YEARS:-2017,2018,2019,2020,2021,2022,2023,2024}"
  TIER_50GB="${TIER_50GB_YEARS:-2005,2006,2007,2008,2009,2010,2011,2012,2013,2014,2015,2016,2017,2018,2019,2020,2021,2022,2023,2024}"
  TIERS=("5GB:${TIER_5GB}" "20GB:${TIER_20GB}" "50GB:${TIER_50GB}")
  for ENTRY in "${TIERS[@]}"; do
    LABEL="${ENTRY%%:*}"
    YEARS="${ENTRY##*:}"
    echo "--- Scale tier ${LABEL} (years=${YEARS}) ---"
    kubectl --context "${CONTEXT}" -n "${NAMESPACE}" exec "${POD}" -- /bin/sh -c \
      "/opt/spark/bin/spark-submit --deploy-mode client --conf spark.executor.instances=${EXECUTORS} --conf spark.driver.host=\$(hostname -i) /opt/spark/jobs/experiments/benchmark_workloads.py --mode data_scale --scale-label ${LABEL} --years '${YEARS}' --output-csv ${REMOTE_CSV}"
  done
fi

echo "=== Data Scale Summary ==="
kubectl --context "${CONTEXT}" -n "${NAMESPACE}" exec "${POD}" -- cat "${REMOTE_CSV}"

if [[ "${SMOKE}" == "true" ]]; then
  kubectl --context "${CONTEXT}" -n "${NAMESPACE}" exec "${POD}" -- rm -f "${REMOTE_CSV}"
else
  mkdir -p "${REPO_ROOT}/docs/experiment_results"
  (cd "${REPO_ROOT}" && kubectl --context "${CONTEXT}" -n "${NAMESPACE}" cp "${POD}:${REMOTE_CSV}" "docs/experiment_results/04_data_scale.csv")
  echo "Saved result CSV -> docs/experiment_results/04_data_scale.csv"
fi
