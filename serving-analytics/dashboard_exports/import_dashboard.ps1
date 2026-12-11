param(
    [string]$AdminUser = "admin"
)

$ErrorActionPreference = "Continue"
$RepoRoot = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$Context = "kind-noaa-cluster"
$Namespace = "noaa-platform"
$ZipRelPath = "serving-analytics/dashboard_exports/noaa_global_weather_dashboard.zip"
$ZipFullPath = Join-Path $RepoRoot $ZipRelPath

if (-not (Test-Path $ZipFullPath)) {
    Write-Host "Chua co file ZIP, dang build tu superset_bundle..." -ForegroundColor Yellow
    python "$PSScriptRoot\build_dashboard_bundle.py"
    if ($LASTEXITCODE -ne 0) { throw "Build dashboard bundle that bai." }
}

$pod = kubectl --context $Context -n $Namespace get pods -l app=superset -o jsonpath="{.items[0].metadata.name}"
if ($LASTEXITCODE -ne 0 -or -not $pod) {
    throw "Khong tim thay pod superset trong namespace '$Namespace'. Hay chay k8s/deploy-serving.ps1 truoc."
}

Push-Location $RepoRoot
kubectl --context $Context -n $Namespace cp $ZipRelPath "${pod}:/tmp/noaa_global_weather_dashboard.zip"
$cpExit = $LASTEXITCODE
Pop-Location
if ($cpExit -ne 0) {
    throw "Copy bundle ZIP vao pod '$pod' that bai."
}

kubectl --context $Context -n $Namespace exec $pod -- superset import-dashboards -p /tmp/noaa_global_weather_dashboard.zip -u $AdminUser
if ($LASTEXITCODE -ne 0) {
    throw "superset import-dashboards that bai (exit code $LASTEXITCODE)."
}

Write-Host "Da import thanh cong Dashboard NOAA Global Weather vao http://localhost:8088 !" -ForegroundColor Green
