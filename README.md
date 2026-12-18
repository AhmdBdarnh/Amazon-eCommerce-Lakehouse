# Amazon eCommerce Data Lakehouse

An independent educational data-engineering project using synthetic marketplace data. This project is not affiliated with or endorsed by Amazon.

This is an improved and verified version of the academic team project originally published at [AhmdBdarnh/Data-Engineering--Project-Final](https://github.com/AhmdBdarnh/Data-Engineering--Project-Final). It preserves the team's synthetic data, project attribution, source code, and documentation while adding tested incremental processing, live data quality and lineage integrations, and deployment documentation. It is an educational project, not an official Amazon project.

The original academic contributors are [AhmdBdarnh](https://github.com/AhmdBdarnh), [MohamedHanifProg](https://github.com/MohamedHanifProg), and [AhmadAza](https://github.com/AhmadAza). This repository is a clean publication snapshot and does not import or rewrite the original repository's commit history.

> **Live verification (2026-12-18):** Docker Compose batch and streaming DAGs completed successfully. A Kafka event published twice appeared once in each Bronze, Silver, and Gold event table and was flagged as late. All 14 Great Expectations checks passed, Data Docs and DataHub were reachable in a browser, DataHub exposed the published schemas and job lineage, and the dashboard rendered with 10/10 quality checks. Genuine screenshots are included below.

## Business question

Which product categories and traffic channels generate revenue and conversion, and where does the shopping journey lose users?

## Architecture

```mermaid
flowchart LR
    CSV["Batch CSVs"] --> Bronze["Bronze Iceberg tables"]
    Producer["Event producer"] --> Kafka["Kafka: user_events"]
    Kafka --> Consumer["Spark Structured Streaming"]
    Consumer --> StreamBronze["Bronze: user_events_stream"]
    Bronze --> Silver["Silver dimensions + unified events"]
    StreamBronze --> Silver
    Silver --> Gold["Gold facts + aggregates"]
    Gold --> Quality["Quality gates + dashboard"]
    Airflow["Airflow + PostgreSQL"] -. orchestrates .-> Consumer
    Airflow -. orchestrates .-> Silver
    Airflow -. orchestrates .-> Gold
    Iceberg["Iceberg REST + MinIO"] --- Bronze
    Iceberg --- StreamBronze
    Iceberg --- Silver
    Iceberg --- Gold
```

Editable Mermaid sources:

- [Overall architecture](documentation/diagrams/architecture.mmd)
- [Batch and streaming pipelines](documentation/diagrams/pipelines.mmd)
- [Table relationships](documentation/diagrams/data-model.mmd)

The processing, streaming, and orchestration Compose projects share the `lakehouse` Docker network. Airflow submits allowlisted Spark jobs to an internal token-authenticated runner; the Airflow containers do not mount the host Docker socket. Spark stores Iceberg tables and streaming checkpoints in MinIO through the Iceberg REST catalog.

## Medallion layers

| Layer | Tables | Purpose |
|---|---|---|
| Bronze | `orders`, `product_catalog`, `product_pricing`, `reviews`, `user_events`, `user_events_stream` | Typed source records from CSV snapshots and Kafka |
| Silver | `dim_product`, `dim_product_pricing_scd`, `user_events` | Cleaned dimensions, preserved pricing history, and unified batch/stream events |
| Gold | `fact_orders`, `fact_user_events`, `ecommerce_summary`, `ml_session_conversion` | Analytics facts and session/day aggregates |

### Batch and streaming

- **Batch:** CSV rows are parsed into Bronze Iceberg tables, then the daily Airflow DAG runs Silver, Gold, quality checks, metadata publication, and dashboard generation.
- **Streaming:** the Python producer publishes events to Kafka `user_events`. Spark Structured Streaming writes to `demo.bronze.user_events_stream` with a checkpoint and 48-hour event-time watermark.
- **Local resource sharing:** the long-running stream job is capped at two Spark cores on the four-core local cluster so Airflow's Silver and Gold refreshes can run concurrently.
- **Downstream consumption:** `silver_dimensions.py` unions batch events with `user_events_stream` and MERGEs by `event_id`. Gold facts and session aggregates consume the Silver event table; the hourly DAG refreshes downstream layers.
- **Incremental writes:** the Bronze, Silver, and Gold jobs use Iceberg `MERGE INTO` keyed by their record grain. Identical matched rows are not rewritten; source duplicates are reduced deterministically, preferring the latest available ingestion timestamp. Pricing history remains keyed by `pricing_sk` (the supplied input already carries SCD Type 2 versions).
- **Retries:** Structured Streaming checkpoints preserve Kafka offsets/state across restarts. Batch MERGEs can be rerun without adding duplicate keyed rows. The provided integration job checks one event through Bronze, Silver, and Gold and repeats downstream processing.

## Data quality and metadata

The custom `data_quality.py` job remains an Airflow gate and exits non-zero on failed checks. `great_expectations_validation.py` runs actual Great Expectations validations against Spark DataFrames. It writes expectation suites and Data Docs under `processing/jobs/gx/`; Nginx serves the generated site at <http://localhost:8086>. A failure exits non-zero and blocks later Airflow tasks. The live run passed 14/14 validation checkpoints.

![Great Expectations Data Docs showing live validation results](documentation/screenshots/gx-data-docs.png)

`emit_datahub_lineage.py` uses the DataHub metadata APIs to publish live Iceberg schemas and Airflow DataFlow/DataJob lineage. Start DataHub's supported local Docker quickstart separately, map its GMS host port to `18080:8080` (Spark UI uses host port 8080), and set `DATAHUB_GMS_URL=http://host.docker.internal:18080` in `.env`. DataHub UI is at <http://localhost:9002>. The CLI can inspect a dataset and a job's actual inputs/outputs:

```powershell
$env:DATAHUB_GMS_URL = "http://localhost:18080"
datahub get urn --urn "urn:li:dataset:(urn:li:dataPlatform:iceberg,demo.gold.fact_user_events,PROD)"
datahub get urn --urn "urn:li:dataJob:(urn:li:dataFlow:(airflow,streaming_pipeline,PROD),refresh_silver)" --aspect dataJobInputOutput
```

The verified publication contained 13 Iceberg schemas and six Airflow jobs. The lineage view shows the Bronze batch/stream datasets feeding Silver and Gold processing jobs.

![DataHub lineage for the unified Silver user-events dataset](documentation/screenshots/datahub-stream-lineage.png)

## Dashboard

`processing/jobs/build_dashboard.py` generates a self-contained HTML dashboard from Gold tables. It reports paid revenue, order volume, conversion, category revenue, funnel drop-off, channel conversion, review ratings, and quality checks. It is a generated output, not a live web service.

The verified dashboard reported 30,000 orders, 74,976 sessions, and 10/10 dashboard quality checks.

![Generated analytics dashboard with live Gold-layer KPIs and charts](documentation/screenshots/analytics-dashboard.png)

## Quickstart

### Prerequisites

- Docker Desktop with Docker Compose v2 and the Linux container engine running.
- 8 GB or more of memory available to Docker; DataHub quickstart may need additional memory and disk.
- Ports `8080–8082`, `8085`, `8181`, `9000–9002`, `29092`, and `18080` available locally. DataHub's official quickstart also uses additional ports for its own services.

### Configure and start

Clone the published repository:

```bash
git clone https://github.com/AhmdBdarnh/Amazon-eCommerce-Lakehouse.git
cd Amazon-eCommerce-Lakehouse
```

1. Copy `.env.example` to `.env`. Replace all sample passwords and generated-key placeholders with unique values. Generate a valid Fernet key with `docker run --rm apache/airflow:2.9.1 python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"`. Keep `.env` local; it is ignored by Git.
2. Start the project:

   **PowerShell**
   ```powershell
   .\start.ps1
   ```

   **Linux/macOS/WSL**
   ```bash
   bash start.sh
   ```

The scripts start the three Compose stacks and run the batch pipeline. First-time startup downloads Docker images and Spark connector JARs.

### Local interfaces

| Service | Address |
|---|---|
| Airflow | http://localhost:8085 |
| Spark master UI | http://localhost:8080 |
| MinIO console | http://localhost:9001 |
| Iceberg REST config | http://localhost:8181/v1/config |
| Kafka host listener | `localhost:29092` |
| Great Expectations Data Docs | http://localhost:8086 |
| DataHub UI | http://localhost:9002 |
| DataHub GMS | http://localhost:18080 |
| Generated dashboard | Open `processing/jobs/dashboard.html` |

Airflow admin, MinIO, and Spark job-runner credentials come from `.env`. Published web/API ports bind to loopback. Spark's RPC port is not published to the host.

For manual Compose operations from each subdirectory, pass the root env file, for example:

```powershell
docker compose --env-file ..\.env up -d --build
```

## Run and test

### Unit tests

```powershell
& .\.venv\Scripts\python.exe -m unittest discover -s processing\tests -v
```

### Batch pipeline jobs

```powershell
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /jobs/bronze_ingestion.py
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /jobs/silver_dimensions.py
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /jobs/gold_facts.py
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /jobs/data_quality.py
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /jobs/great_expectations_validation.py
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /jobs/emit_datahub_lineage.py
```

The Great Expectations CLI is included in the Spark image (`docker exec spark-master great_expectations --version`). View generated Data Docs at <http://localhost:8086>.

### Streaming end-to-end check

Start the consumer with Airflow's `streaming_pipeline` DAG or manually:

```powershell
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /jobs/streaming_consumer.py
```

Publish a new event from the `streaming` directory in another terminal. Use a unique `event_id`, and set timestamps in UTC; an event 90 minutes old demonstrates the late-arrival flag without exceeding the 48-hour acceptance window:

```powershell
$now = [DateTime]::UtcNow
$event = @{
  event_id = "demo-e2e-001"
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

Once the stream micro-batch is committed, run:

```powershell
docker exec -e EVENT_ID=lakehouse-e2e-20261218-1752 spark-job-runner /opt/spark/bin/spark-submit --master spark://spark-master:7077 /jobs/integration_test_streaming.py
```

The identical event is published twice to exercise duplicate suppression. The integration job checks the 90-minute late flag, waits for micro-batches, refreshes Silver and Gold twice, then expects exactly one record with the requested ID in each layer. This was executed successfully against the local stack; each layer contained one matching event and the late-arrival check passed.

## Project structure

```text
processing/
  docker-compose.yml            MinIO, Iceberg REST, Spark
  jobs/                         Bronze/Silver/Gold, quality, dashboard, integration jobs
  spark/                        Spark image, Iceberg/Kafka config, Python dependencies
  tests/                        Focused unit tests
streaming/
  docker-compose.yml            Kafka, Zookeeper, CSV/event producer
orchestration/
  docker-compose.yml            Airflow and PostgreSQL
  dags/                         Batch and streaming refresh DAGs
documentation/
  diagrams/                     Editable Mermaid sources and existing rendered diagrams
  demo-guide.md                 Reproducible CLI/UI demo checklist
README_DATA_DICTIONARY.md       Synthetic dataset grains, keys, and purposes
```

## Academic project and engineering improvements

The original team project and its development history remain available in the [source repository](https://github.com/AhmdBdarnh/Data-Engineering--Project-Final). This publication starts from a clean snapshot of the verified project state rather than copying the original commit history. The team attribution above distinguishes the original academic work from the engineering improvements documented here.

## Verification status

| Requirement | Status in this environment |
|---|---|
| Unit tests | 5 focused tests passed |
| Compose configuration | Processing, streaming, and orchestration Compose files validated |
| Kafka → Iceberg Bronze → Silver → Gold | Duplicate event reached all layers exactly once; 90-minute lateness flag passed |
| Incremental processing and retries | Batch DAG rerun succeeded; streaming/Silver/Gold integration reran downstream merges twice without duplicating the test event |
| SCD Type 2 | 41,922 pricing-history rows remained after repeated Silver merges; current-row and referential-integrity checks passed |
| Great Expectations | 14/14 live validations passed; CLI Data Docs build completed; browser endpoint returned HTTP 200 |
| DataHub | 13 Iceberg schemas and six Airflow jobs published; CLI returned schema and input/output metadata; browser lineage graph verified |
| Airflow and PostgreSQL | Batch DAG completed all tasks; streaming DAG passed consumer start, Silver, Gold, stream-table, and data-quality tasks; PostgreSQL healthy |
| Kafka, Spark, Iceberg REST, and MinIO | Kafka producer and consumer ran; Spark applications completed; Iceberg REST and MinIO health endpoints returned HTTP 200 |
| Analytics dashboard | Browser-rendered generated dashboard; 10/10 dashboard quality checks passed |
| Screenshots | Dashboard, Great Expectations Data Docs, and DataHub lineage screenshots are in `documentation/screenshots/` |
| Remaining caveat | DataHub CLI 1.9.0.6 warns against the 1.10.0 server version, but the live dataset and lineage queries succeeded |

## Contributors

Original academic team: [AhmdBdarnh](https://github.com/AhmdBdarnh), [MohamedHanifProg](https://github.com/MohamedHanifProg), and [AhmadAza](https://github.com/AhmadAza). The data sources and initial academic implementation are credited to the original team; this repository presents a subsequently improved engineering version.

## License

The source repository did not contain a license file, so this publication does not add or imply a license.
