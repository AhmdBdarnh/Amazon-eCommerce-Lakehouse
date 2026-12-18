# Reproducible demo guide

This guide documents a reproducible live demonstration. The local Compose stack was executed on 2026-12-18; the verified Kafka event, GX results, DataHub lineage, and dashboard screenshots are in [screenshots](./screenshots/).

## 1. Start the infrastructure

1. Copy `.env.example` to `.env` and set unique credentials. Generate an Airflow Fernet key with `docker run --rm apache/airflow:2.9.1 python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"`.
2. From the repository root, run `.\start.ps1` (PowerShell) or `bash start.sh`.
3. Open Airflow at <http://localhost:8085>, Spark at <http://localhost:8080>, and MinIO at <http://localhost:9001>. Use credentials from `.env`.
4. Open `processing/jobs/dashboard.html` after the batch run completes. The verified dashboard displayed 10/10 quality checks.

## 2. Run batch ingestion and inspect Iceberg

The startup script runs Bronze → Silver → Gold → quality checks and dashboard generation. To rerun a stage manually:

```powershell
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /jobs/bronze_ingestion.py
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /jobs/silver_dimensions.py
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /jobs/gold_facts.py
```

Re-running a job preserves keyed row counts; the verified batch run retained 41,922 Silver pricing-history versions and passed the SCD current-row and referential-integrity checks.

## 3. Publish and trace a Kafka event

Start the `streaming_pipeline` Airflow DAG or launch `streaming_consumer.py` with `spark-submit`. Publish a unique event from the `streaming` folder (the producer supports a one-off JSON input):

```powershell
$now = [DateTime]::UtcNow
$event = @{
  event_id = "lakehouse-e2e-20261218-1752"
  event_time = $now.AddMinutes(-90).ToString("yyyy-MM-ddTHH:mm:ssZ")
  customer_id = "demo-customer"; session_id = "demo-session"
  event_type = "product_view"; product_id = "demo-product"
  device_type = "desktop"; traffic_channel = "direct"; region = "demo"
  quantity = "1"; user_agent_family = "demo"
  ingestion_time = $now.ToString("yyyy-MM-ddTHH:mm:ssZ")
} | ConvertTo-Json -Compress
$env:EVENT_JSON = $event
docker compose --env-file ..\.env run --rm -e EVENT_JSON producer
docker compose --env-file ..\.env run --rm -e EVENT_JSON producer
Remove-Item Env:\EVENT_JSON
```

Run the end-to-end assertion after the consumer commits the micro-batch:

```powershell
docker exec -e EVENT_ID=lakehouse-e2e-20261218-1752 spark-job-runner /opt/spark/bin/spark-submit --master spark://spark-master:7077 /jobs/integration_test_streaming.py
```

The verified run printed `PASS` for `demo.bronze.user_events_stream`, `demo.silver.user_events`, and `demo.gold.fact_user_events`, plus the late-arrival flag. The event appeared once in each table after two Silver/Gold refreshes.

## 4. Validate data quality

Trigger `batch_pipeline` or `streaming_pipeline` in Airflow. Each runs the custom quality gate and the Great Expectations job before completion. A failed gate returns a non-zero status and prevents later tasks in that DAG from succeeding. Both verified DAG runs completed all tasks, including Great Expectations validation.

## 5. Inspect DataHub lineage (optional external local stack)

DataHub's supported Docker quickstart is separate from the three project Compose files. Map its GMS host port to `18080:8080` because the Spark UI uses host port 8080:

```bash
pip install acryl-datahub
datahub docker quickstart
```

Set `DATAHUB_GMS_URL=http://host.docker.internal:18080` in `.env`, recreate the Spark job runner, and run the metadata publication task. Browse DataHub at <http://localhost:9002>. The verified publication contained 13 Iceberg schemas and six Airflow jobs. The CLI query below confirmed the actual streaming Silver job inputs and outputs:

```powershell
$env:DATAHUB_GMS_URL = "http://localhost:18080"
datahub get urn --urn "urn:li:dataJob:(urn:li:dataFlow:(airflow,streaming_pipeline,PROD),refresh_silver)" --aspect dataJobInputOutput
```

DataHub UI showed Bronze, Silver, and Gold lineage; see [the captured lineage view](./screenshots/datahub-stream-lineage.png).

## 6. Record demonstration evidence

The captured [dashboard](./screenshots/analytics-dashboard.png), [GX Data Docs](./screenshots/gx-data-docs.png), and [DataHub lineage](./screenshots/datahub-stream-lineage.png) screenshots are from the live services. The verified GX report passed 14 checkpoints; the dashboard passed 10 quality checks. Do not present historical artifacts from prior Git commits or design diagrams as runtime evidence.
