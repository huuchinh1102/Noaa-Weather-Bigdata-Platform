#!/usr/bin/env bash
set -euo pipefail
export MSYS_NO_PATHCONV=1

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
CONTEXT="${K8S_CONTEXT:-kind-noaa-cluster}"
NAMESPACE="${K8S_NAMESPACE:-noaa-platform}"

SMOKE=false
EXECUTORS=2
QUERY_YEAR=2023
QUERY_MONTH=2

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
    --query-year)
      QUERY_YEAR="${2:?Missing value for --query-year}"
      shift 2
      ;;
    --query-month)
      QUERY_MONTH="${2:?Missing value for --query-month}"
      shift 2
      ;;
    *)
      echo "Unknown option: $1" >&2
      echo "Usage: $0 [--smoke] [--executors N] [--query-year YYYY] [--query-month M]" >&2
      exit 1
      ;;
  esac
done

POD="$(kubectl --context "${CONTEXT}" -n "${NAMESPACE}" get pods -l app=spark-client -o jsonpath='{.items[0].metadata.name}')"
if [[ -z "${POD}" ]]; then
  echo "ERROR: spark-client pod not found in namespace ${NAMESPACE}." >&2
  exit 1
fi

REMOTE_CSV="/tmp/02_partitioning_benchmark.csv"
REMOTE_PLAN_DIR="/tmp/02_plans"
if [[ "${SMOKE}" == "true" ]]; then
  QUERY_YEAR=2022
  QUERY_MONTH=2
  EXTRA_ARGS="--query-year ${QUERY_YEAR} --query-month ${QUERY_MONTH} --synthetic-test-rows 10000 --cleanup"
else
  EXTRA_ARGS="--query-year ${QUERY_YEAR} --query-month ${QUERY_MONTH}"
fi

echo "=== Running Experiment 2: Partitioning Layout Benchmark (executors=${EXECUTORS}, smoke=${SMOKE}) ==="
kubectl --context "${CONTEXT}" -n "${NAMESPACE}" exec "${POD}" -- /bin/sh -c \
  "rm -rf ${REMOTE_PLAN_DIR} && /opt/spark/bin/spark-submit --deploy-mode client --conf spark.executor.instances=${EXECUTORS} --conf spark.driver.host=\$(hostname -i) /opt/spark/jobs/experiments/benchmark_workloads.py --mode partitioning --output-csv ${REMOTE_CSV} --plan-dir ${REMOTE_PLAN_DIR} ${EXTRA_ARGS}"

if [[ "${SMOKE}" == "true" ]]; then
  echo "=== Smoke Output CSV & Plan Sample ==="
  kubectl --context "${CONTEXT}" -n "${NAMESPACE}" exec "${POD}" -- /bin/sh -c \
    "cat ${REMOTE_CSV} && echo '--- Plan files ---' && ls -1 ${REMOTE_PLAN_DIR} && rm -rf ${REMOTE_CSV} ${REMOTE_PLAN_DIR}"
else
  mkdir -p "${REPO_ROOT}/docs/experiment_results/plans"
  (cd "${REPO_ROOT}" && kubectl --context "${CONTEXT}" -n "${NAMESPACE}" cp "${POD}:${REMOTE_CSV}" "docs/experiment_results/02_partitioning_benchmark.csv")
  for layout in ym ym_region ym_spatial overpartitioned; do
    (cd "${REPO_ROOT}" && kubectl --context "${CONTEXT}" -n "${NAMESPACE}" cp "${POD}:${REMOTE_PLAN_DIR}/${layout}_spark_explain.txt" "docs/experiment_results/plans/${layout}_spark_explain.txt")
  done
  echo "Saved CSV and Spark execution plans -> docs/experiment_results/"

  TRINO_POD="$(kubectl --context "${CONTEXT}" -n "${NAMESPACE}" get pods -l app=trino -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)"
  if [[ -n "${TRINO_POD}" ]]; then
    echo "=== Running Trino EXPLAIN ANALYZE on 4 iceberg.exp.* tables ==="
    for tbl in obs_part_ym obs_part_ym_region obs_part_ym_spatial obs_overpartitioned; do
      SQL="EXPLAIN ANALYZE SELECT obs_year, obs_month, region, COUNT(*) AS obs_count, ROUND(AVG(temperature_c), 2) AS avg_temp_c FROM iceberg.exp.${tbl} WHERE obs_year = ${QUERY_YEAR} AND obs_month = ${QUERY_MONTH} AND region = 'AS' AND geohash_4 LIKE 'w7%' GROUP BY obs_year, obs_month, region"
      kubectl --context "${CONTEXT}" -n "${NAMESPACE}" exec "${TRINO_POD}" -- trino --execute "${SQL}" > "${REPO_ROOT}/docs/experiment_results/plans/${tbl}_trino_explain.txt"
    done
    echo "Saved Trino EXPLAIN ANALYZE plans -> docs/experiment_results/plans/"
  else
    echo "Note: Trino pod not deployed yet; skipped Trino EXPLAIN ANALYZE."
  fi
fi
