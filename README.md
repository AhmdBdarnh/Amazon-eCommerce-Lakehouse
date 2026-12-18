# Amazon eCommerce Lakehouse

An improved, locally verified data lakehouse that processes synthetic marketplace batch and event data through Bronze, Silver, and Gold using Spark, Iceberg, MinIO, Kafka, and Airflow. Great Expectations validates the data, DataHub publishes metadata and lineage, and a generated dashboard presents business metrics.

This is an independent educational project, not an official Amazon product. It improves an academic team project.

## Project Overview

The project combines five synthetic CSV sources with Kafka user events to support order, product, pricing-history, review, and session analytics. Batch and streaming data land in Iceberg tables on MinIO, move through the medallion layers, and feed a generated HTML dashboard.

The original academic team is credited in the [Contributors](#contributors) section. The pipeline, integrations, and verification documented here describe the improved version.

## Key Features

- Batch ingestion and Kafka-to-Spark Structured Streaming on a shared Iceberg lakehouse.
- Bronze, Silver, and Gold tables with keyed Iceberg `MERGE INTO` writes and deterministic source deduplication.
- A persistent streaming checkpoint, a 48-hour event-time watermark, and late-arrival flags.
- Silver pricing history keyed by `pricing_sk`; the input data already contains Type 2 versions.
- Airflow batch and hourly streaming-refresh DAGs, with Great Expectations and project-specific quality gates.
- DataHub schema and Airflow job lineage publication, plus a generated analytics dashboard.
- Local Docker Compose startup scripts and focused automated tests.

## Technology Stack

| Area | Technologies |
|---|---|
| Processing | Apache Spark 3.5.1, PySpark |
| Lakehouse | Apache Iceberg 1.5.2, Iceberg REST catalog, MinIO |
| Streaming | Apache Kafka (Confluent Platform 7.5.0), Structured Streaming |
| Orchestration | Apache Airflow 2.9.1, PostgreSQL 15 |
| Data quality | Great Expectations 0.18.21 |
| Metadata and lineage | DataHub REST emitter; `acryl-datahub` 0.14.1.12 in the Spark environment |
| Runtime and CI | Python, Docker Compose, GitHub Actions |

## System Architecture

```mermaid
flowchart LR
    CSV["Synthetic batch CSVs"] --> Bronze["Bronze Iceberg tables"]
    Producer["Python event producer"] --> Kafka["Kafka: user_events"]
    Kafka --> Consumer["Spark Structured Streaming"]
    Consumer --> StreamBronze["Bronze: user_events_stream"]
    Bronze --> Silver["Silver dimensions + unified events"]
    StreamBronze --> Silver
    Silver --> Gold["Gold facts + aggregates"]
    Gold --> Quality["Quality gates"]
    Quality --> Dashboard["Generated analytics dashboard"]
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

Editable Mermaid sources:

- [Overall architecture](documentation/diagrams/architecture.mmd)
- [Batch and streaming pipelines](documentation/diagrams/pipelines.mmd)
- [Table relationships](documentation/diagrams/data-model.mmd)

The processing, streaming, and orchestration Compose projects share the `lakehouse` Docker network. Airflow submits allowlisted Spark jobs to an internal token-authenticated runner; its containers do not mount the host Docker socket. Iceberg data and streaming checkpoints are stored in MinIO.

## Data Pipeline

### Bronze

`bronze_ingestion.py` parses the five synthetic CSV sources into Bronze Iceberg tables. The Kafka producer sends events to the `user_events` topic; Spark Structured Streaming writes them to `demo.bronze.user_events_stream` using a MinIO checkpoint.

The stream accepts events up to 48 hours after their event time, uses a 48-hour watermark to bound deduplication state, and sets `is_late_arrival` when ingestion is over 60 minutes after event time.

### Silver

`silver_dimensions.py` cleans the product dimension, preserves the supplied Type 2 pricing versions by `pricing_sk`, and unions batch and streaming events into `demo.silver.user_events`, keyed by `event_id`. The pricing input already contains its historical versions and effective-date fields; this job does not create Type 2 versions from a current-state-only source.

### Gold and orchestration

`gold_facts.py` builds order and event facts, an e-commerce summary, and session-conversion features from Silver and Bronze tables. These tables use keyed Iceberg `MERGE INTO` operations. The Airflow `batch_pipeline` runs daily; `streaming_pipeline` runs hourly to refresh downstream tables from the continuing stream.

## Analytics Dashboard

`processing/jobs/build_dashboard.py` generates `processing/jobs/dashboard.html` from the Gold tables. The dashboard includes revenue, order volume, conversion, category revenue, funnel activity, channel conversion, review ratings, and quality checks. It is a generated HTML file, not a separately hosted service.

In the verified local run, the dashboard reported 30,000 orders, 74,976 sessions, and 10/10 dashboard quality checks.

![Generated analytics dashboard with Gold-layer KPIs and charts](documentation/screenshots/analytics-dashboard.png)

## Data Quality

The project-specific `data_quality.py` gate checks layer-level business rules and primary keys. `great_expectations_validation.py` validates live Spark DataFrames, including schemas, types, key uniqueness, ranges, and pricing referential integrity. GX writes validation results and Data Docs; a failed validation exits non-zero and blocks later tasks in the DAG.

The verified full pipeline passed 20/20 project checks and 14/14 Great Expectations checkpoints. Data Docs are served locally at <http://localhost:8086>.

![Great Expectations Data Docs showing live validation results](documentation/screenshots/gx-data-docs.png)

## Data Catalog and Lineage

`emit_datahub_lineage.py` publishes Iceberg schemas and Airflow DataFlow/DataJob input-output lineage through the DataHub REST emitter. In the verified run, it published 13 schemas and six Airflow jobs; the DataHub UI showed Bronze, Silver, and Gold relationships.

DataHub uses its [official Docker quickstart](https://docs.datahub.com/docs/quickstart) as a separate stack; it is not part of the project Compose files. With the project’s Spark UI using host port 8080, set the quickstart GMS port to 18080 before starting DataHub:

```powershell
# In the project virtual environment (created in Getting Started):
python -m pip install acryl-datahub==1.9.0.6

# The quickstart Compose file maps this host port to GMS port 8080.
$env:DATAHUB_MAPPED_GMS_PORT = "18080"
datahub docker quickstart
```

Set `DATAHUB_GMS_URL=http://host.docker.internal:18080` in the project `.env` before running the pipeline so Spark can publish metadata. The DataHub UI is at <http://localhost:9002>. For host-side CLI queries, use:

```powershell
$env:DATAHUB_GMS_URL = "http://localhost:18080"
datahub get urn --urn "urn:li:dataset:(urn:li:dataPlatform:iceberg,demo.gold.fact_user_events,PROD)"
datahub get urn --urn "urn:li:dataJob:(urn:li:dataFlow:(airflow,streaming_pipeline,PROD),refresh_silver)" --aspect dataJobInputOutput
```

The verified environment used CLI 1.9.0.6 with GMS 1.10.0. The CLI warned about the version difference, but the schema and lineage queries succeeded.

![DataHub lineage for the Silver user-events dataset](documentation/screenshots/datahub-stream-lineage.png)

## Getting Started

### Prerequisites

- Docker Desktop with Docker Compose v2 and the Linux container engine running.
- Python 3.11 for local tests; DataHub CLI requires Python 3.10 or later.
- At least 8 GB of memory available to Docker; the separate DataHub quickstart may need additional memory and disk.
- These host ports available as needed: `8080–8082`, `8085`, `8086`, `8181`, `9000–9002`, `18080` (DataHub), and `29092`.

### Clone and prepare the environment

```bash
git clone https://github.com/AhmdBdarnh/Amazon-eCommerce-Lakehouse.git
cd Amazon-eCommerce-Lakehouse
```

**PowerShell**

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
Copy-Item .env.example .env
```

**Linux, macOS, or WSL**

```bash
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
cp .env.example .env
```

Edit `.env` and replace the sample passwords and key placeholders with unique local values. Generate an Airflow Fernet key with:

```powershell
docker run --rm apache/airflow:2.9.1 python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

Keep `.env` local; it is ignored by Git. If using DataHub, follow [Data Catalog and Lineage](#data-catalog-and-lineage) first and set `DATAHUB_GMS_URL` in `.env`.

### Start the lakehouse

From the repository root:

**PowerShell**

```powershell
.\start.ps1
```

**Linux, macOS, or WSL**

```bash
bash start.sh
```

The scripts build and start the three project Compose stacks, then run Bronze, Silver, Gold, quality checks, metadata publication, and dashboard generation. The optional DataHub quickstart is started separately.

| Service | Address |
|---|---|
| Airflow | <http://localhost:8085> |
| Spark master UI | <http://localhost:8080> |
| MinIO console | <http://localhost:9001> |
| Iceberg REST config | <http://localhost:8181/v1/config> |
| Kafka host listener | `localhost:29092` |
| Great Expectations Data Docs | <http://localhost:8086> |
| DataHub UI (optional) | <http://localhost:9002> |
| DataHub GMS (optional) | <http://localhost:18080> |
| Generated dashboard | `processing/jobs/dashboard.html` |

Airflow admin, MinIO, and Spark job-runner credentials are read from `.env`. Published project web ports bind to loopback.

## Testing and Validation

### Unit tests

The local tests use Python's standard-library `unittest`:

```powershell
python -m unittest discover -s processing\tests -v
```

### Compose validation

```powershell
docker compose --env-file .env.example -f processing\docker-compose.yml config --quiet
docker compose --env-file .env.example -f streaming\docker-compose.yml config --quiet
docker compose --env-file .env.example -f orchestration\docker-compose.yml config --quiet
```

### Kafka-to-Gold integration check

Start the `streaming_pipeline` DAG in Airflow, or launch the consumer in a separate terminal from the repository root:

```powershell
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /jobs/streaming_consumer.py
```

In another terminal from the repository root, publish the same unique event twice:

```powershell
$eventId = "lakehouse-demo-001"
$now = [DateTime]::UtcNow
$event = @{
  event_id = $eventId
  event_time = $now.AddMinutes(-90).ToString("yyyy-MM-ddTHH:mm:ssZ")
  customer_id = "demo-customer"; session_id = "demo-session"
  event_type = "product_view"; product_id = "demo-product"
  device_type = "desktop"; traffic_channel = "direct"; region = "demo"
  quantity = "1"; user_agent_family = "demo"
  ingestion_time = $now.ToString("yyyy-MM-ddTHH:mm:ssZ")
} | ConvertTo-Json -Compress
$env:EVENT_JSON = $event
docker compose --env-file .env -f streaming\docker-compose.yml run --rm -e EVENT_JSON producer
docker compose --env-file .env -f streaming\docker-compose.yml run --rm -e EVENT_JSON producer
Remove-Item Env:\EVENT_JSON
```

After the streaming micro-batch is committed, run the assertion:

```powershell
docker exec -e "EVENT_ID=$eventId" spark-job-runner /opt/spark/bin/spark-submit --master spark://spark-master:7077 /jobs/integration_test_streaming.py
```

The integration test checks for exactly one matching event in Bronze, Silver, and Gold and verifies the late-arrival flag. The verified event was published twice, passed all three table assertions, and remained unique after repeated Silver and Gold merges.

### Verified results

| Check | Result |
|---|---|
| Unit tests | 5 passed |
| Compose files | Processing, streaming, and orchestration configurations validated |
| Project data-quality gate | 20/20 passed |
| Great Expectations | 14/14 checkpoints passed; Data Docs endpoint returned HTTP 200 |
| Pricing history | 41,922 Silver versions retained; current-row and referential-integrity checks passed |
| Kafka → Bronze → Silver → Gold | Duplicate event present once in each table; late-arrival assertion passed |
| DataHub | 13 Iceberg schemas and six Airflow jobs published; CLI and UI lineage verified |
| Dashboard | 10/10 quality checks passed |
| GitHub Actions | CI completed successfully |

The live Docker verification was run on 2026-12-18. See the [reproducible demo guide](documentation/demo-guide.md) and [data quality notes](documentation/data_quality.md) for additional detail.

## Project Structure

```text
.
├── .github/workflows/          CI workflow
├── documentation/
│   ├── diagrams/               Mermaid sources and rendered diagrams
│   ├── screenshots/            Verified dashboard, GX, and DataHub views
│   ├── components.md           Service and job descriptions
│   ├── data_quality.md         Quality rules
│   └── demo-guide.md           CLI and UI demonstration steps
├── orchestration/
│   ├── dags/                   Batch and streaming Airflow DAGs
│   └── docker-compose.yml      Airflow and PostgreSQL
├── processing/
│   ├── jobs/                   Bronze, Silver, Gold, GX, DataHub, and dashboard jobs
│   ├── spark/                  Spark image and dependencies
│   ├── tests/                  Focused unit tests
│   └── docker-compose.yml      MinIO, Iceberg REST, Spark
├── streaming/
│   ├── producer/               Kafka event producer
│   └── docker-compose.yml      Kafka and Zookeeper
├── README_DATA_DICTIONARY.md   Synthetic dataset descriptions
├── start.ps1                   Windows startup script
└── start.sh                    Linux/macOS/WSL startup script
```

## Contributors

Original academic team: **Ahmad Badarne**, **Mohamed Hanef**, and **Ibraheem Aboraya**. The project is an improved version of their academic team work; no individual engineering contributions are attributed here.

**License:** The source repository did not include a license file. No license has been added or implied in this repository.
