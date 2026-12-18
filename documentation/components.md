# Components and jobs

## Local services

| Service | Purpose |
|---|---|
| MinIO | S3-compatible object store for Iceberg data, metadata, and Spark checkpoints |
| Iceberg REST | Catalog for the `demo` Iceberg namespace |
| Spark | Standalone master/workers for all batch and streaming Spark jobs |
| Kafka + Zookeeper | Retained `user_events` topic for user activity |
| Airflow + PostgreSQL | Daily batch and hourly stream refresh DAGs |
| Spark job runner | Internal token-authenticated, allowlisted job API; no Docker socket |
| Great Expectations Docs (Nginx) | Serves generated validation reports at port 8086 |

DataHub uses the official local Docker quickstart as a separate optional stack. Its GMS endpoint is configured through `DATAHUB_GMS_URL`; the project publishes its actual schemas and Airflow task lineage through DataHub's REST emitter and metadata change proposals.

All local web ports are loopback-bound. Spark RPC is not published on the host. Airflow runs as its unprivileged `airflow` user and invokes only allowlisted jobs over an authenticated internal API; it does not mount the host Docker socket.

## Processing jobs

### Bronze ingestion

`bronze_ingestion.py` parses the five synthetic CSV sources and MERGEs records by their natural source identifiers. It no longer replaces Bronze tables on every run.

### Streaming consumer

`streaming_consumer.py` consumes Kafka JSON events into `demo.bronze.user_events_stream`, with an event-time watermark, 48-hour acceptance policy, deduplication, and an S3-compatible checkpoint location. The one-off `EVENT_JSON` producer mode supports reproducible demo events.

### Silver dimensions and events

`silver_dimensions.py` maintains `dim_product` by `product_id`, pricing history by `pricing_sk`, and a unified `user_events` Silver table. The event table unions batch Bronze events with the Kafka Bronze table and MERGEs by `event_id`.

### Gold facts

`gold_facts.py` maintains order/event facts and aggregates through keyed Iceberg MERGE operations. Gold event facts consume Silver `user_events`, including streaming records. Summary key comparisons are null-safe.

### Quality, metadata, and dashboard

- `data_quality.py`: project-specific quality gate.
- `great_expectations_validation.py`: actual Great Expectations Spark datasource, expectation suites, checkpoints, and Data Docs.
- `emit_datahub_lineage.py`: actual Iceberg schema and Airflow DataFlow/DataJob metadata via the DataHub REST emitter; emits a local JSON snapshot for inspection.
- `build_dashboard.py`: generates an HTML dashboard from Gold tables.
- `integration_test_streaming.py`: waits for a new event in Bronze, refreshes Silver/Gold twice, and asserts exactly one keyed record at each stage.

## Orchestration

- `batch_pipeline`: Bronze → Silver → Gold → custom data quality → Great Expectations → DataHub metadata → dashboard.
- `streaming_pipeline`: start/retain consumer → wait for micro-batch → refresh Silver and Gold → verify Bronze/Silver/Gold → quality validation.

The streaming DAG is hourly, not a per-event scheduler; the consumer itself processes Kafka micro-batches continuously.
