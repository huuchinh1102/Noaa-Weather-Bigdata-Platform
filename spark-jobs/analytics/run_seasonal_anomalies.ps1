param(
    [int]$Executors = 2,
    [string]$Years = "",
    [int]$MinBaselineYears = 5,
    [switch]$SmokeTest,
    [string]$OutputCsv = "docs/experiment_results/gold_analytics_summary.csv"
)

$ErrorActionPreference = "Continue"
$RepoRoot = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$Namespace = "noaa-platform"
$Context = "kind-noaa-cluster"
$RemoteCsv = "/tmp/gold_analytics_summary.csv"

$pod = kubectl --context $Context -n $Namespace get pods -l app=spark-client -o jsonpath="{.items[0].metadata.name}"
if ($LASTEXITCODE -ne 0 -or -not $pod) {
    throw "Khong tim thay pod spark-client trong namespace '$Namespace'. Hay chay k8s/deploy-infra.ps1 truoc."
}

$jobArgs = @("--min-baseline-years", "$MinBaselineYears")
if ($SmokeTest) {
    $jobArgs += @("--target-namespace", "iceberg.gold_smoke", "--synthetic-test-rows", "15000", "--cleanup")
} else {
    $jobArgs += @("--target-namespace", "iceberg.gold", "--output-csv", $RemoteCsv)
    if ($Years.Trim()) {
        $jobArgs += @("--years", $Years.Trim())
    }
}

$argLine = ($jobArgs | ForEach-Object { "'$_'" }) -join " "
$shellCmd = "/opt/spark/bin/spark-submit --deploy-mode client --conf spark.executor.instances=$Executors --conf spark.driver.host=`$(hostname -i) /opt/spark/jobs/analytics/seasonal_anomalies.py $argLine"

Write-Host "Running seasonal_anomalies.py on pod '$pod' with $Executors executor(s)..." -ForegroundColor Cyan
kubectl --context $Context -n $Namespace exec $pod -- /bin/sh -c $shellCmd
if ($LASTEXITCODE -ne 0) {
    throw "Spark job seasonal_anomalies.py that bai (exit code $LASTEXITCODE)."
}

if (-not $SmokeTest) {
    $targetRel = $OutputCsv.Replace("\", "/")
    $targetFull = Join-Path $RepoRoot $OutputCsv
    $targetDir = Split-Path -Parent $targetFull
    if ($targetDir -and -not (Test-Path $targetDir)) {
        New-Item -ItemType Directory -Path $targetDir -Force | Out-Null
    }

    Push-Location $RepoRoot
    kubectl --context $Context -n $Namespace cp "${pod}:${RemoteCsv}" $targetRel
    $cpExit = $LASTEXITCODE
    Pop-Location
    if ($cpExit -ne 0) {
        throw "Khong copy duoc file ket qua tu '$RemoteCsv' ve '$OutputCsv'."
    }
    Write-Host "Da luu thong ke Gold Analytics tai: $OutputCsv" -ForegroundColor Green
}
