param(
    [int]$TrinoWorkers = 1,
    [switch]$SkipDashboardImport
)

$ErrorActionPreference = "Continue"

$RepoRoot = Split-Path -Parent $PSScriptRoot
$ClusterName = "noaa-cluster"
$Context = "kind-$ClusterName"
$Namespace = "noaa-platform"
$SupersetImage = "noaa-superset:4.0.2"
$DashboardZip = Join-Path $RepoRoot "serving-analytics\dashboard_exports\noaa_global_weather_dashboard.zip"

Write-Host "=== [1/5] Kiem tra cum Kind '$ClusterName' va namespace '$Namespace' ===" -ForegroundColor Cyan
kubectl --context $Context get namespace $Namespace *> $null
if ($LASTEXITCODE -ne 0) {
    throw "Namespace '$Namespace' chua ton tai tren '$Context'. Hay chay k8s/deploy-infra.ps1 truoc."
}

Write-Host "=== [2/5] Build va nap Docker image Superset 4.0.2 + Trino SQLAlchemy vao Kind ===" -ForegroundColor Cyan
docker build -t $SupersetImage -f "$RepoRoot\k8s\superset\Dockerfile" "$RepoRoot\k8s\superset"
if ($LASTEXITCODE -ne 0) { throw "Build Docker image '$SupersetImage' that bai." }

foreach ($node in @("$ClusterName-worker", "$ClusterName-worker2", "$ClusterName-worker3", "$ClusterName-worker4")) {
    Write-Host "Loading $SupersetImage into $node..."
    kind load docker-image $SupersetImage --name $ClusterName --nodes $node
    if ($LASTEXITCODE -ne 0) { throw "Nap image '$SupersetImage' vao node '$node' that bai." }
}

Write-Host "=== [3/5] Trien khai Trino 464 (Coordinator + Worker) & Apache Superset 4.0.2 ===" -ForegroundColor Cyan
kubectl --context $Context apply -f "$RepoRoot\k8s\trino\01-trino.yaml"
if ($LASTEXITCODE -ne 0) { throw "Apply manifest Trino that bai." }

kubectl --context $Context -n $Namespace scale deployment/trino-worker --replicas=$TrinoWorkers
if ($LASTEXITCODE -ne 0) { throw "Scale trino-worker that bai." }

kubectl --context $Context apply -f "$RepoRoot\k8s\superset\01-superset.yaml"
if ($LASTEXITCODE -ne 0) { throw "Apply manifest Superset that bai." }

Write-Host "=== [4/5] Cho Trino va Superset san sang ===" -ForegroundColor Cyan
kubectl --context $Context -n $Namespace rollout status deployment/trino --timeout=240s
if ($LASTEXITCODE -ne 0) { throw "Trino Coordinator rollout timeout." }

if ($TrinoWorkers -gt 0) {
    kubectl --context $Context -n $Namespace rollout status deployment/trino-worker --timeout=240s
    if ($LASTEXITCODE -ne 0) { throw "Trino Worker rollout timeout." }
}

kubectl --context $Context -n $Namespace rollout status deployment/superset --timeout=300s
if ($LASTEXITCODE -ne 0) { throw "Superset rollout timeout." }

$trinoPod = kubectl --context $Context -n $Namespace get pods -l app=trino -o jsonpath="{.items[0].metadata.name}"
Write-Host "Smoke-checking Trino Iceberg REST Catalog connection on '$trinoPod'..." -ForegroundColor Cyan
kubectl --context $Context -n $Namespace exec $trinoPod -- trino --execute "SHOW SCHEMAS FROM iceberg"
if ($LASTEXITCODE -ne 0) {
    throw "Trino khong ket noi duoc catalog 'iceberg'. Kiem tra pod iceberg-rest va minio."
}

Write-Host "=== [5/5] Import Superset Dashboard Bundle ===" -ForegroundColor Cyan
if (-not $SkipDashboardImport -and (Test-Path $DashboardZip)) {
    $supersetPod = kubectl --context $Context -n $Namespace get pods -l app=superset -o jsonpath="{.items[0].metadata.name}"
    Push-Location $RepoRoot
    kubectl --context $Context -n $Namespace cp "serving-analytics/dashboard_exports/noaa_global_weather_dashboard.zip" "${supersetPod}:/tmp/noaa_global_weather_dashboard.zip"
    $cpExit = $LASTEXITCODE
    Pop-Location
    if ($cpExit -eq 0) {
        kubectl --context $Context -n $Namespace exec $supersetPod -- superset import-dashboards -p /tmp/noaa_global_weather_dashboard.zip -u admin
        if ($LASTEXITCODE -eq 0) {
            Write-Host "Da import Dashboard NOAA Global Weather vao Superset thanh cong!" -ForegroundColor Green
        } else {
            Write-Host "Canh bao: Import dashboard tra ve ma loi (co the import thu cong qua UI Superset)." -ForegroundColor Yellow
        }
    }
} else {
    Write-Host "Bo qua buoc import dashboard tu dong." -ForegroundColor Yellow
}

Write-Host "`n=== TANG SERVING & BI DA SAN SANG ===" -ForegroundColor Green
Write-Host "  * Trino Web UI / Coordinator : http://localhost:8080"
Write-Host "  * Apache Superset Dashboard  : http://localhost:8088  (admin / admin123)"
Write-Host "  * SQLAlchemy URI (in-cluster): trino://superset@trino.noaa-platform.svc.cluster.local:8080/iceberg"
Write-Host "`nGhi chu: Khi chay benchmark Spark nang (Scale-out 1->2->4), tam scale ve 0 replica:" -ForegroundColor Yellow
Write-Host "  kubectl --context $Context -n $Namespace scale deployment trino trino-worker superset --replicas=0"
