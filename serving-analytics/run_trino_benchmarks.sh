#!/usr/bin/env bash
set -euo pipefail
export MSYS_NO_PATHCONV=1

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
CONTEXT="${K8S_CONTEXT:-kind-noaa-cluster}"
NAMESPACE="${K8S_NAMESPACE:-noaa-platform}"

QUERY_YEAR="${QUERY_YEAR:-2023}"
QUERY_MONTH="${QUERY_MONTH:-7}"
REGION="${REGION:-AS}"
GEOHASH_PREFIX="${GEOHASH_PREFIX:-w7}"

RESULTS_DIR="${REPO_ROOT}/docs/experiment_results"
PLANS_DIR="${RESULTS_DIR}/plans"
mkdir -p "${RESULTS_DIR}" "${PLANS_DIR}"

TRINO_POD="$(kubectl --context "${CONTEXT}" -n "${NAMESPACE}" get pods -l app=trino -o jsonpath='{.items[0].metadata.name}')"
if [[ -z "${TRINO_POD}" ]]; then
  echo "ERROR: Trino Coordinator pod not found in namespace ${NAMESPACE}." >&2
  exit 1
fi

SUMMARY_CSV="${RESULTS_DIR}/trino_partition_explain_summary.csv"
echo "table_name,workload,wall_clock_seconds,table_total_files,table_total_bytes,scanned_splits,scanned_rows,scanned_size,plan_file" > "${SUMMARY_CSV}"

TABLES=("obs_part_ym" "obs_part_ym_region" "obs_part_ym_spatial" "obs_overpartitioned")

for tbl in "${TABLES[@]}"; do
  META_SQL="SELECT CAST(COUNT(*) AS VARCHAR) || ',' || CAST(COALESCE(SUM(file_size_in_bytes), 0) AS VARCHAR) FROM iceberg.exp.\"${tbl}\$files\""
  META_OUT="$(kubectl --context "${CONTEXT}" -n "${NAMESPACE}" exec "${TRINO_POD}" -- trino --output-format CSV_UNQUOTED --execute "${META_SQL}" | tail -n 1 | tr -d '\r')"
  TOTAL_FILES="${META_OUT%%,*}"
  TOTAL_BYTES="${META_OUT##*,}"

  for wl in "temporal_only" "temporal_region" "spatio_temporal_geohash"; do
    case "${wl}" in
      temporal_only)
        WHERE_CLAUSE="obs_year = ${QUERY_YEAR} AND obs_month = ${QUERY_MONTH}"
        ;;
      temporal_region)
        WHERE_CLAUSE="obs_year = ${QUERY_YEAR} AND obs_month = ${QUERY_MONTH} AND region = '${REGION}'"
        ;;
      spatio_temporal_geohash)
        WHERE_CLAUSE="obs_year = ${QUERY_YEAR} AND obs_month = ${QUERY_MONTH} AND region = '${REGION}' AND geohash_4 LIKE '${GEOHASH_PREFIX}%'"
        ;;
    esac

    SQL="EXPLAIN ANALYZE SELECT obs_year, obs_month, region, COUNT(*) AS obs_count, ROUND(AVG(temperature_c), 2) AS avg_temp_c FROM iceberg.exp.${tbl} WHERE ${WHERE_CLAUSE} GROUP BY obs_year, obs_month, region"
    PLAN_REL="docs/experiment_results/plans/${tbl}_${wl}_trino_explain.txt"
    PLAN_FILE="${REPO_ROOT}/${PLAN_REL}"

    echo "Running EXPLAIN ANALYZE on iceberg.exp.${tbl} [${wl}]..."
    START_MS="$(python3 -c 'import time; print(int(time.time() * 1000))' 2>/dev/null || date +%s000)"
    kubectl --context "${CONTEXT}" -n "${NAMESPACE}" exec "${TRINO_POD}" -- trino --execute "${SQL}" > "${PLAN_FILE}"
    END_MS="$(python3 -c 'import time; print(int(time.time() * 1000))' 2>/dev/null || date +%s000)"
    WALL_SEC="$(awk "BEGIN { printf \"%.3f\", (${END_MS} - ${START_MS}) / 1000.0 }")"

    SPLITS="$(grep -oE 'Splits: [0-9,]+' "${PLAN_FILE}" | tail -n 1 | awk '{print $2}' | tr -d ',' || true)"
    INPUT_LINE="$(grep -oE 'Input: [0-9,]+ rows \([^)]+\)' "${PLAN_FILE}" | tail -n 1 || true)"
    ROWS="$(echo "${INPUT_LINE}" | awk '{print $2}' | tr -d ',' || true)"
    SIZE="$(echo "${INPUT_LINE}" | sed -E 's/.*\(([^)]+)\).*/\1/' || true)"

    echo "iceberg.exp.${tbl},${wl},${WALL_SEC},${TOTAL_FILES},${TOTAL_BYTES},${SPLITS},${ROWS},\"${SIZE}\",${PLAN_REL}" >> "${SUMMARY_CSV}"
  done
done

echo "Saved Trino EXPLAIN ANALYZE summary -> ${SUMMARY_CSV}"
