param(
    [int]$QueryYear = 2023,
    [int]$QueryMonth = 7,
    [string]$Region = "AS",
    [string]$GeohashPrefix = "w7",
    [switch]$SkipMandatoryQueries,
    [switch]$SkipPartitionExplain
)

$ErrorActionPreference = "Continue"
$RepoRoot = Split-Path -Parent $PSScriptRoot
$Context = "kind-noaa-cluster"
$Namespace = "noaa-platform"
$ResultsDir = Join-Path $RepoRoot "docs\experiment_results"
$PlansDir = Join-Path $ResultsDir "plans"

foreach ($dir in @($ResultsDir, $PlansDir)) {
    if (-not (Test-Path $dir)) {
        New-Item -ItemType Directory -Path $dir -Force | Out-Null
    }
}

$trinoPod = kubectl --context $Context -n $Namespace get pods -l app=trino -o jsonpath="{.items[0].metadata.name}"
if ($LASTEXITCODE -ne 0 -or -not $trinoPod) {
    throw "Khong tim thay pod Trino Coordinator trong namespace '$Namespace'. Hay chay k8s/deploy-serving.ps1 truoc."
}

if (-not $SkipMandatoryQueries) {
    Write-Host "=== [1/2] Chay va do latency 5 truy van phan tich bat buoc tren Trino ===" -ForegroundColor Cyan
    $queryFiles = @(
        "01_station_coverage.sql",
        "02_seasonal_regional_stats.sql",
        "03_extreme_events.sql",
        "04_station_anomalies.sql",
        "05_spatio_temporal_map.sql"
    )
    $mandatoryRows = @()
    foreach ($qf in $queryFiles) {
        $localPath = "serving-analytics/trino_queries/$qf"
        $remotePath = "/tmp/$qf"
        Push-Location $RepoRoot
        kubectl --context $Context -n $Namespace cp $localPath "${trinoPod}:${remotePath}"
        Pop-Location

        Write-Host "Executing $qf on Trino..." -ForegroundColor Yellow
        $sw = [System.Diagnostics.Stopwatch]::StartNew()
        kubectl --context $Context -n $Namespace exec $trinoPod -- trino --file $remotePath *> $null
        $exitCode = $LASTEXITCODE
        $sw.Stop()
        $elapsedSec = [Math]::Round($sw.Elapsed.TotalSeconds, 3)

        $status = if ($exitCode -eq 0) { "OK" } else { "ERROR_$exitCode" }
        Write-Host "  -> $qf : ${elapsedSec}s ($status)"
        $mandatoryRows += [PSCustomObject]@{
            query_file      = $qf
            elapsed_seconds = $elapsedSec
            status          = $status
        }
    }
    $mandatoryCsv = Join-Path $ResultsDir "trino_mandatory_queries_latency.csv"
    $mandatoryRows | Export-Csv -Path $mandatoryCsv -NoTypeInformation -Encoding UTF8
    Write-Host "Da luu ket qua latency 5 truy van tai: $mandatoryCsv" -ForegroundColor Green
}

if (-not $SkipPartitionExplain) {
    Write-Host "=== [2/2] Chay Trino EXPLAIN ANALYZE tren 4 bang iceberg.exp.* ===" -ForegroundColor Cyan
    $tables = @(
        "obs_part_ym",
        "obs_part_ym_region",
        "obs_part_ym_spatial",
        "obs_overpartitioned"
    )
    $workloads = @(
        @{
            Name  = "temporal_only"
            Where = "obs_year = $QueryYear AND obs_month = $QueryMonth"
        },
        @{
            Name  = "temporal_region"
            Where = "obs_year = $QueryYear AND obs_month = $QueryMonth AND region = '$Region'"
        },
        @{
            Name  = "spatio_temporal_geohash"
            Where = "obs_year = $QueryYear AND obs_month = $QueryMonth AND region = '$Region' AND geohash_4 LIKE '${GeohashPrefix}%'"
        }
    )

    $explainSummary = @()
    foreach ($tbl in $tables) {
        $metaSql = "SELECT CAST(COUNT(*) AS VARCHAR) || ',' || CAST(COALESCE(SUM(file_size_in_bytes), 0) AS VARCHAR) FROM iceberg.exp.`"$tbl`$files`""
        $metaRaw = (kubectl --context $Context -n $Namespace exec $trinoPod -- trino --output-format CSV_UNQUOTED --execute $metaSql 2>$null | Select-Object -Last 1)
        $totalTableFiles = ""
        $totalTableBytes = ""
        if ($metaRaw -and $metaRaw.Contains(",")) {
            $parts = $metaRaw.Split(",")
            $totalTableFiles = $parts[0].Trim()
            $totalTableBytes = $parts[1].Trim()
        }

        foreach ($wl in $workloads) {
            $wlName = $wl.Name
            $whereClause = $wl.Where
            $explainSql = "EXPLAIN ANALYZE SELECT obs_year, obs_month, region, COUNT(*) AS obs_count, ROUND(AVG(temperature_c), 2) AS avg_temp_c FROM iceberg.exp.$tbl WHERE $whereClause GROUP BY obs_year, obs_month, region"

            Write-Host "EXPLAIN ANALYZE [$tbl] -> [$wlName]..." -ForegroundColor Yellow
            $sw = [System.Diagnostics.Stopwatch]::StartNew()
            $planLines = kubectl --context $Context -n $Namespace exec $trinoPod -- trino --execute $explainSql
            $exitCode = $LASTEXITCODE
            $sw.Stop()
            $wallSec = [Math]::Round($sw.Elapsed.TotalSeconds, 3)

            $planText = ($planLines -join "`n")
            $planFile = Join-Path $PlansDir "${tbl}_${wlName}_trino_explain.txt"
            Set-Content -Path $planFile -Value $planText -Encoding UTF8

            $scanInputRows = ""
            $scanInputSize = ""
            $scanSplits = ""

            if ($planText -match "Layout:.*?Input:\s*([0-9,]+)\s*rows\s*\(([^)]+)\)") {
                $scanInputRows = $Matches[1].Replace(",", "")
                $scanInputSize = $Matches[2].Trim()
            } elseif ($planText -match "Input:\s*([0-9,]+)\s*rows\s*\(([^)]+)\)") {
                $scanInputRows = $Matches[1].Replace(",", "")
                $scanInputSize = $Matches[2].Trim()
            }
            if ($planText -match "Splits:\s*([0-9,]+)") {
                $scanSplits = $Matches[1].Replace(",", "")
            }

            $explainSummary += [PSCustomObject]@{
                table_name         = "iceberg.exp.$tbl"
                workload           = $wlName
                filter_predicate   = $whereClause
                wall_clock_seconds = $wallSec
                table_total_files  = $totalTableFiles
                table_total_bytes  = $totalTableBytes
                scanned_splits     = $scanSplits
                scanned_rows       = $scanInputRows
                scanned_size       = $scanInputSize
                plan_file          = "docs/experiment_results/plans/${tbl}_${wlName}_trino_explain.txt"
                status             = if ($exitCode -eq 0) { "OK" } else { "ERROR_$exitCode" }
            }
        }
    }

    $explainCsv = Join-Path $ResultsDir "trino_partition_explain_summary.csv"
    $explainSummary | Export-Csv -Path $explainCsv -NoTypeInformation -Encoding UTF8
    Write-Host "Da luu tong hop Trino EXPLAIN ANALYZE tai: $explainCsv" -ForegroundColor Green
}
