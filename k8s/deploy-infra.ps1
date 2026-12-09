$ErrorActionPreference = "Continue"

$RepoRoot = Split-Path -Parent $PSScriptRoot
$ClusterName = "noaa-cluster"
$Namespace = "noaa-platform"
$SparkImage = "noaa-spark:3.5.3"

Write-Host "=== [1/6] Kiem tra cong cu bat buoc (docker, kind, kubectl) ===" -ForegroundColor Cyan
foreach ($cmd in @("docker", "kind", "kubectl")) {
    if (-not (Get-Command $cmd -ErrorAction SilentlyContinue)) {
        throw "Khong tim thay '$cmd'. Vui long cai dat truoc khi chay script."
    }
}
docker info *> $null
if ($LASTEXITCODE -ne 0) {
    throw "Docker Desktop chua chay. Hay mo Docker Desktop va doi Engine Ready."
}

Write-Host "=== [2/6] Tao thu muc luu tru du lieu tren o D: ===" -ForegroundColor Cyan
foreach ($dir in @("D:\noaa-bigdata-storage\minio", "D:\noaa-bigdata-storage\postgres")) {
    if (-not (Test-Path $dir)) {
        New-Item -ItemType Directory -Path $dir -Force | Out-Null
        Write-Host "Da tao: $dir"
    }
}

Write-Host "=== [3/6] Khoi tao cum Kind (1 control-plane + 4 workers) ===" -ForegroundColor Cyan
$existingClusters = @(kind get clusters 2>$null)
if ($existingClusters -contains $ClusterName) {
    Write-Host "Cum '$ClusterName' da ton tai, bo qua buoc tao moi." -ForegroundColor Yellow
} else {
    kind create cluster --config "$RepoRoot\k8s\kind\cluster-config.yaml"
    if ($LASTEXITCODE -ne 0) { throw "Tao cum Kind that bai." }
}
kubectl cluster-info --context "kind-$ClusterName"

Write-Host "=== [4/6] Build va nap Docker image Spark 3.5.3 + Iceberg vao Kind ===" -ForegroundColor Cyan
docker build -t $SparkImage -f "$RepoRoot\k8s\spark\Dockerfile" "$RepoRoot\k8s\spark"
if ($LASTEXITCODE -ne 0) { throw "Build Docker image '$SparkImage' that bai." }
foreach ($node in @("$ClusterName-worker", "$ClusterName-worker2", "$ClusterName-worker3", "$ClusterName-worker4")) {
    Write-Host "Loading $SparkImage into $node..."
    kind load docker-image $SparkImage --name $ClusterName --nodes $node
    if ($LASTEXITCODE -ne 0) { throw "Nap image '$SparkImage' vao node '$node' that bai." }
}

Write-Host "=== [5/6] Trien khai Namespace, MinIO, Postgres, Iceberg REST & Spark Client ===" -ForegroundColor Cyan
$manifests = @(
    "$RepoRoot\k8s\namespaces\00-namespace-rbac.yaml",
    "$RepoRoot\k8s\minio\01-minio.yaml",
    "$RepoRoot\k8s\iceberg-catalog\01-postgres.yaml",
    "$RepoRoot\k8s\iceberg-catalog\02-iceberg-rest.yaml",
    "$RepoRoot\k8s\spark\01-spark-client.yaml"
)
foreach ($m in $manifests) {
    kubectl apply -f $m
    if ($LASTEXITCODE -ne 0) { throw "Apply manifest that bai: $m" }
}

Write-Host "=== [6/6] Cho cac Pod & Job san sang ===" -ForegroundColor Cyan
kubectl -n $Namespace rollout status deployment/minio --timeout=180s
if ($LASTEXITCODE -ne 0) { throw "MinIO rollout timeout." }
kubectl -n $Namespace wait --for=condition=complete job/minio-init-buckets --timeout=120s
if ($LASTEXITCODE -ne 0) { throw "minio-init-buckets job timeout." }
kubectl -n $Namespace rollout status deployment/postgres-catalog --timeout=120s
if ($LASTEXITCODE -ne 0) { throw "postgres-catalog rollout timeout." }
kubectl -n $Namespace rollout status deployment/iceberg-rest --timeout=180s
if ($LASTEXITCODE -ne 0) { throw "iceberg-rest rollout timeout." }
kubectl -n $Namespace rollout status deployment/spark-client --timeout=180s
if ($LASTEXITCODE -ne 0) { throw "spark-client rollout timeout." }

$sparkClientPod = kubectl -n $Namespace get pods -l app=spark-client -o jsonpath="{.items[0].metadata.name}"
if ($LASTEXITCODE -ne 0 -or -not $sparkClientPod) { throw "Khong tim thay spark-client pod." }
Push-Location $RepoRoot
kubectl -n $Namespace cp "k8s/spark/smoke_test_iceberg.py" "${sparkClientPod}:/tmp/smoke_test_iceberg.py"
$cpExit = $LASTEXITCODE
Pop-Location
if ($cpExit -ne 0) { throw "Copy smoke_test_iceberg.py that bai." }

Write-Host "`n=== HA TANG PHASE 1 DA SAN SANG ===" -ForegroundColor Green
Write-Host "  * MinIO Console : http://localhost:9001  (minioadmin / minioadmin123)"
Write-Host "  * MinIO S3 API  : http://localhost:9000"
Write-Host "  * Iceberg REST  : http://localhost:8181/v1/config"
Write-Host "  * Spark UI      : http://localhost:4040 (khi job Spark dang chay)"
Write-Host "`nDe chay Smoke Test Spark on K8s + Iceberg + MinIO (2 executors):" -ForegroundColor Yellow
Write-Host "  kubectl -n $Namespace exec $sparkClientPod -- /bin/sh -c `"/opt/spark/bin/spark-submit --deploy-mode client --conf spark.executor.instances=2 --conf spark.driver.host=\$(hostname -i) /tmp/smoke_test_iceberg.py`""
