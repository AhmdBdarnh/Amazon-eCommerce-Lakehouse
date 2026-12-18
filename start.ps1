# One-command startup for the Amazon Data Lakehouse pipeline.
# Usage: .\start.ps1

$Root = Split-Path -Parent $MyInvocation.MyCommand.Path

$EnvFile = Join-Path $Root ".env"
if (-not (Test-Path $EnvFile)) {
    throw "Missing $EnvFile. Copy .env.example to .env and set unique credentials."
}
Get-Content $EnvFile | ForEach-Object {
    if ($_ -match '^\s*([A-Za-z_][A-Za-z0-9_]*)=(.*)$' -and -not $matches[1].StartsWith("#")) {
        [Environment]::SetEnvironmentVariable($matches[1], $matches[2], "Process")
    }
}

function Wait-Healthy($container) {
    Write-Host "      Waiting for $container to be healthy..." -NoNewline
    while ($true) {
        $status = docker inspect $container --format='{{.State.Health.Status}}' 2>$null
        if ($status -eq "healthy") { break }
        Start-Sleep -Seconds 3
        Write-Host "." -NoNewline
    }
    Write-Host " ready"
}

function Invoke-SparkJob($Pattern, $Job) {
    $output = docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 $Job 2>&1
    $exitCode = $LASTEXITCODE
    $output | Select-String -Pattern $Pattern

    if ($exitCode -ne 0) {
        Write-Error "Spark job failed: $Job"
        exit $exitCode
    }
}

function Start-StreamingStack {
    docker compose up -d --build
    if ($LASTEXITCODE -eq 0) { return }

    Write-Host "      Streaming stack start failed; waiting 25s for Kafka/Zookeeper cleanup, then retrying..."
    Start-Sleep -Seconds 25
    docker compose up -d --build
    if ($LASTEXITCODE -ne 0) {
        Write-Error "Streaming stack failed to start"
        exit $LASTEXITCODE
    }
}

Write-Host ""
Write-Host "========================================"
Write-Host "  Amazon Data Lakehouse - Starting Up"
Write-Host "========================================"
Write-Host ""

# Step 1: Processing stack
Write-Host "[1/4] Starting processing stack (MinIO + Iceberg + Spark)..."
Set-Location "$Root\processing"
docker compose up -d --build
Wait-Healthy "minio"
Start-Sleep -Seconds 10
Write-Host "      Processing stack ready" -ForegroundColor Green

# Step 2: Streaming stack
Write-Host ""
Write-Host "[2/4] Starting streaming stack (Kafka + producer)..."
Set-Location "$Root\streaming"
Start-StreamingStack
Wait-Healthy "kafka"
Write-Host "      Streaming stack ready" -ForegroundColor Green

# Step 3: Orchestration stack
Write-Host ""
Write-Host "[3/4] Starting orchestration stack (Airflow)..."
Set-Location "$Root\orchestration"
docker compose up -d --build
Wait-Healthy "airflow-webserver"
Write-Host "      Orchestration stack ready" -ForegroundColor Green

# Step 4: Run the pipeline
Write-Host ""
Write-Host "[4/4] Running the full pipeline (Bronze -> Silver -> Gold -> Quality -> Bonus -> Dashboard)..."

Write-Host "      Bronze ingestion..."
Invoke-SparkJob "rows|ERROR|FAIL" "/jobs/bronze_ingestion.py"

Write-Host "      Silver dimensions..."
Invoke-SparkJob "rows|SCD integrity|Referential integrity|ERROR|FAIL" "/jobs/silver_dimensions.py"

Write-Host "      Gold facts..."
Invoke-SparkJob "rows|ERROR|FAIL" "/jobs/gold_facts.py"

Write-Host "      Data quality..."
Invoke-SparkJob "PASS|FAIL|Results" "/jobs/data_quality.py"

Write-Host "      Great Expectations bonus validation..."
Invoke-SparkJob "PASS|FAIL|Results|Suite|Validation" "/jobs/great_expectations_validation.py"

Write-Host "      DataHub lineage bonus..."
Invoke-SparkJob "Published|Lineage|Jobs|Tables|MCPs|WARNING" "/jobs/emit_datahub_lineage.py"

Write-Host "      Building dashboard..."
Invoke-SparkJob "Revenue|Orders|quality|Dashboard" "/jobs/build_dashboard.py"

Write-Host ""
Write-Host "========================================"
Write-Host "  Pipeline complete!" -ForegroundColor Green
Write-Host "========================================"
Write-Host ""
Write-Host "  Open these in your browser:"
Write-Host "  * Airflow UI : http://localhost:8085  (credentials from .env)"
Write-Host "  * Spark UI   : http://localhost:8080"
Write-Host "  * MinIO      : http://localhost:9001  (credentials from .env)"
Write-Host "  * Dashboard  : processing\jobs\dashboard.html"
Write-Host "  * GX Data Docs: http://localhost:8086"
Write-Host "  * DataHub UI : http://localhost:9002 (when the local DataHub stack is configured)"
Write-Host ""
