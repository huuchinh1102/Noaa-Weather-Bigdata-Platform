param(
    [int]$Executors = 2,
    [string]$Years = "",
    [string]$Layouts = "ym,ym_region,ym_spatial,overpartitioned",
    [switch]$SmokeTest,
    [string]$OutputCsv = "docs/experiment_results/partition_layout_stats.csv"
)

$ErrorActionPreference = "Continue"
$RepoRoot = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$Namespace = "noaa-platform"
$Context = "kind-noaa-cluster"
$RemoteCsv = "/tmp/partition_layout_stats.csv"

$pod = kubectl --context $Context -n $Namespace get pods -l app=spark-client -o jsonpath="{.items[0].metadata.name}"
if ($LASTEXITCODE -ne 0 -or -not $pod) {
    throw "Khong tim thay pod spark-client trong namespace '$Namespace'. Hay chay k8s/deploy-infra.ps1 truoc."
}

$jobArgs = @("--layouts", $Layouts)
if ($SmokeTest) {
    $jobArgs += @("--target-namespace", "iceberg.exp_smoke", "--synthetic-test-rows", "10000", "--cleanup")
} else {
    $jobArgs += @("--target-namespace", "iceberg.exp", "--output-csv", $RemoteCsv)
    if ($Years.Trim()) {
        $jobArgs += @("--years", $Years.Trim())
    }
}

$argLine = ($jobArgs | ForEach-Object { "'$_'" }) -join " "
$shellCmd = "/opt/spark/bin/spark-submit --deploy-mode client --conf spark.executor.instances=$Executors --conf spark.driver.host=`$(hostname -i) /opt/spark/jobs/experiments/partition_layouts.py $argLine"

Write-Host "Running partition_layouts.py on pod '$pod' with $Executors executor(s)..." -ForegroundColor Cyan
kubectl --context $Context -n $Namespace exec $pod -- /bin/sh -c $shellCmd
if ($LASTEXITCODE -ne 0) {
    throw "Spark job partition_layouts.py that bai (exit code $LASTEXITCODE)."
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
    Write-Host "Da luu ket qua thong ke partition tai: $OutputCsv" -ForegroundColor Green
}
