# Amazon eCommerce Lakehouse

![Amazon eCommerce Lakehouse data flow](documentation/lakehouse-banner.png)

This local lakehouse combines five synthetic marketplace CSVs with Kafka events in Apache Iceberg tables on MinIO. PySpark builds order and event facts, preserves pricing history, and computes session conversion. Airflow schedules the pipelines, and Great Expectations validates the data before the batch dashboard refreshes.

[Architecture](#architecture) · [Verified results](#verified-results) · [Data dictionary](README_DATA_DICTIONARY.md) · [Local setup](#local-setup) · [Streaming demo](#streaming-demo)

## Architecture

```mermaid
flowchart LR
    CSV["Synthetic batch CSVs"] --> Bronze["Bronze Iceberg tables"]
    Producer["Python event producer"] --> Kafka["Kafka: user_events"]
    Kafka --> Consumer["Spark Structured Streaming"]
    Consumer --> StreamBronze["Bronze: user_events_stream"]
    Bronze --> Silver["Silver dimensions + unified events"]
    StreamBronze --> Silver
    Bronze -->|Orders and reviews| Gold
    Silver --> Gold["Gold facts + aggregates"]
    Gold --> Quality["Quality gates"]
    Quality --> Dashboard["Generated analytics dashboard"]
    Bronze -->|Review ratings| Dashboard
    Airflow["Airflow + PostgreSQL"] -. orchestration .-> Consumer
    Airflow -. orchestration .-> Silver
    Airflow -. orchestration .-> Gold
    Iceberg["Iceberg REST + MinIO"] --- Bronze
    Iceberg --- StreamBronze
    Iceberg --- Silver
    Iceberg --- Gold
    Quality -. validation .-> GX["Great Expectations + Data Docs"]
    Airflow -. metadata publication .-> DataHub["DataHub GMS"]
```

[Architecture source](documentation/diagrams/architecture.mmd) · [Pipeline diagrams](documentation/diagrams/pipelines.mmd) · [Table relationships](documentation/diagrams/data-model.mmd)

| Layer | Processing and design decisions |
| --- | --- |
| Bronze | [Batch ingestion](processing/jobs/bronze_ingestion.py) parses orders, products, prices, reviews, and user activity. The [Kafka producer](streaming/producer/producer.py) also replays the activity CSV to `user_events`. The [streaming consumer](processing/jobs/streaming_consumer.py) appends to a separate Iceberg table and checkpoints in MinIO. |
| Silver | [Dimension and event jobs](processing/jobs/silver_dimensions.py) clean the catalog, retain the source’s Type 2 price versions by `pricing_sk`, and combine batch and streaming activity by `event_id`. |
| Gold | [Fact jobs](processing/jobs/gold_facts.py) join orders to products, build event facts, summarize orders, activity, and reviews, and derive session-level conversion features. |

**Replay and late data.** The [Iceberg merge helper](processing/jobs/incremental.py) ranks source rows per key before `MERGE INTO`, inserts new keys, and updates changed rows. The stream uses a 48-hour event-time watermark and deduplicates by `event_id`. A separate filter excludes ingestion lags above 48 hours. Retained events with more than 60 minutes of lag are flagged as late.

**Orchestration.** Airflow submits allowlisted jobs to a token-authenticated Spark runner. The [daily batch DAG](orchestration/dags/batch_pipeline.py) runs ingestion, transformations, validation, metadata publication, and dashboard generation. The [hourly streaming DAG](orchestration/dags/streaming_pipeline.py) starts the consumer if needed and refreshes Silver and Gold. The consumer runs continuously with a 30-second trigger.

## Verified results

These results cover the local Docker run on 18 December 2026 and the associated CI checks. Counts describe that run and can change as new events arrive.

| Check | Result |
|---|---|
| Unit tests | 5 passed |
| Compose files | Processing, streaming, and orchestration configurations validated |
| Project data-quality gate | 20/20 passed |
| Great Expectations | 14/14 checkpoints passed. Data Docs endpoint returned HTTP 200 |
| Pricing history | 41,922 Silver versions retained. Current-row and referential-integrity checks passed |
| Kafka → Bronze → Silver → Gold | One row per layer after two sends. Late-arrival assertion passed after repeated merges |
| DataHub | 13 Iceberg schemas and six Airflow jobs published. CLI and UI lineage verified |
| Dashboard | 30,000 orders, 74,976 sessions, and 10/10 quality checks passed |
| GitHub Actions | CI completed successfully |

See the [quality rules](documentation/data_quality.md) for the checks applied at each layer. The [CI workflow](.github/workflows/ci.yml) compiles Python sources, runs unit tests, and validates Compose configuration. The Kafka integration check and full data validations run separately.

### Analytics dashboard

The [dashboard job](processing/jobs/build_dashboard.py) reads Gold tables and Bronze reviews to report revenue, order volume, conversion by channel, funnel activity, and ratings. Open `processing/jobs/dashboard.html` after a successful batch run.

![Generated analytics dashboard with Gold-layer KPIs and charts](documentation/screenshots/analytics-dashboard.png)

### Data quality

[Business checks](processing/jobs/data_quality.py) validate keys and layer-specific rules. [Great Expectations](processing/jobs/great_expectations_validation.py) checks Spark DataFrames for schema, type, uniqueness, range, and pricing integrity violations. Both jobs exit with a nonzero status on validation failure, blocking the downstream batch dashboard task.

![Great Expectations Data Docs showing live validation results](documentation/screenshots/gx-data-docs.png)

### Catalog and lineage

The [metadata job](processing/jobs/emit_datahub_lineage.py) writes a local snapshot and optionally publishes Iceberg schemas and Airflow job inputs and outputs to DataHub. The verified deployment used CLI 1.9.0.6 and GMS 1.10.0. Schema and lineage queries succeeded despite a version warning.

![DataHub lineage for the Silver user-events dataset](documentation/screenshots/datahub-stream-lineage.png)

## Local setup

Run commands from the repository root with Docker Compose v2 or later and a Linux container engine. Allow at least 8 GB of memory for Docker. Use Python 3.11 for the tests and demo. Reserve host ports `8080–8082`, `8085`, `8086`, `8181`, `9000–9001`, and `29092`.

### 1. Configure local credentials

Create `.env` only if it does not already exist. Keep it out of Git.

**Windows PowerShell**

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
```

**Linux Bash**

```bash
test -e .env || cp .env.example .env
```

Replace every placeholder with a unique local value. Use letters and digits for the database password and shell-safe values for secrets. Generate the Airflow Fernet key in either shell and paste the output into `AIRFLOW_FERNET_KEY`.

```sh
docker run --rm apache/airflow:2.9.1 python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

**Optional DataHub integration.** Run DataHub separately. The verified setup mapped GMS to host port `18080` to avoid Spark’s port `8080`. Set `DATAHUB_GMS_URL=http://host.docker.internal:18080` in `.env` if that address resolves from Spark, or use a reachable GMS URL. Leave it blank for local snapshots only. See the [demo guide](documentation/demo-guide.md) for lineage queries.

### 2. Start the services

| Platform | Command |
| --- | --- |
| Windows PowerShell | `.\start.ps1` |
| Linux Bash | `bash start.sh` |

The stacks use fixed container names and a shared network. Check for conflicts with other deployments before starting or stopping services.

Use LF line endings for `start.sh` and `.env` on Linux. The script starts processing, streaming, and orchestration on the `lakehouse` network, then runs the batch jobs once. Start the streaming consumer separately for the [demo](#streaming-demo).

| Local service | Address |
| --- | --- |
| Airflow | `http://localhost:8085` |
| Spark master | `http://localhost:8080` |
| MinIO console | `http://localhost:9001` |
| Iceberg REST catalog | `http://localhost:8181/v1/config` |
| Kafka | `localhost:29092` |
| Great Expectations Data Docs | `http://localhost:8086` |
| DataHub UI (optional) | `http://localhost:9002` |

## Testing

The five standard-library tests cover merge SQL and the Spark job runner. They require no running services.

**Windows PowerShell**

```powershell
py -3.11 -m unittest discover -s processing/tests -v
```

**Linux Bash**

```bash
python3.11 -m unittest discover -s processing/tests -v
```

Validate all three Compose files in either shell without starting services.

```sh
docker compose --env-file .env.example -f processing/docker-compose.yml config --quiet
docker compose --env-file .env.example -f streaming/docker-compose.yml config --quiet
docker compose --env-file .env.example -f orchestration/docker-compose.yml config --quiet
```

## Streaming demo

After startup, use **one consumer** per checkpoint. If the Airflow streaming DAG already started the consumer, skip this command. Otherwise, keep the DAG paused and run the consumer in a separate terminal.

```sh
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /jobs/streaming_consumer.py
```

Wait for the query to start. In another terminal, run the block below with Python 3.11 on your path as `python` (Windows PowerShell) or replace `python` with `python3.11` (Linux Bash). Each run generates a fresh UUID and sends the **same event twice** with a 90-minute ingestion lag. This writes test data to the local lakehouse.

```sh
python -c "
import json, os, subprocess, uuid
from datetime import datetime, timedelta, timezone

now = datetime.now(timezone.utc)
event_id = 'demo-' + uuid.uuid4().hex
event = dict(
    event_id=event_id, session_id=event_id, customer_id='demo-customer',
    event_type='product_view', product_id='demo-product', quantity='1',
    device_type='desktop', traffic_channel='direct', region='demo',
    user_agent_family='demo', event_time=(now - timedelta(minutes=90)).isoformat(),
    ingestion_time=now.isoformat()
)
print('Testing', event_id, flush=True)
for _ in range(2):
    subprocess.run(
        ['docker', 'compose', '--env-file', '.env', '-f',
         'streaming/docker-compose.yml', 'run', '--rm', '-e', 'EVENT_JSON', 'producer'],
        env=dict(os.environ, EVENT_JSON=json.dumps(event)), check=True)
subprocess.run(
    ['docker', 'exec', '-e', 'EVENT_ID=' + event_id, 'spark-job-runner',
     '/opt/spark/bin/spark-submit', '--master', 'spark://spark-master:7077',
     '/jobs/integration_test_streaming.py'], check=True)
"
```

The [integration test](processing/jobs/integration_test_streaming.py) polls Bronze for up to 180 seconds, waits another 35 seconds, then runs the Silver and Gold event merges twice. Expect one row for the UUID in each layer and `is_late_arrival=true` in Bronze.

## Stop services safely

Pause scheduled DAGs, let active jobs finish, and stop any foreground consumer with Ctrl+C. From the repository root, stop orchestration first and storage last. These commands retain containers and volumes. Avoid `down -v`, which deletes Compose-managed volumes.

```sh
docker compose --env-file .env -f orchestration/docker-compose.yml stop
docker compose --env-file .env -f streaming/docker-compose.yml stop
docker compose --env-file .env -f processing/docker-compose.yml stop
```

Stop any separately managed DataHub deployment independently.

## Contributors

This repository extends the academic project developed by this team.

- Ahmad Badarne
- Mohamed Hanef
- Ibraheem Aboraya


