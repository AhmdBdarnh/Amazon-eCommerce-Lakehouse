# Documentation

| Document | Description |
|---|---|
| [Root README](../README.md) | Overview, architecture, quickstart, test commands, verification status |
| [Demo guide](demo-guide.md) | Reproducible CLI and web-interface walkthrough |
| [Components](components.md) | Infrastructure and processing jobs |
| [Data quality](data_quality.md) | Custom gates and Great Expectations suites |
| [Data dictionary](../README_DATA_DICTIONARY.md) | Synthetic source data and grains |

## Editable architecture sources

- [Overall system](diagrams/architecture.mmd)
- [Batch and streaming flows](diagrams/pipelines.mmd)
- [Data model](diagrams/data-model.mmd)

Rendered images in `diagrams/` are retained from the academic project. They may describe earlier versions; the Mermaid source files above reflect the code path in this checkout.

## Current data flow

```text
CSV -> Bronze batch tables -----------┐
                                      ├-> Silver dimensions + unified events -> Gold -> quality/dashboard
Kafka -> Spark Structured Streaming -> Bronze user_events_stream -------------┘
```

The batch and streaming Airflow DAGs refresh the shared downstream Iceberg tables. Stream events enter Silver by `event_id`, and Gold event facts consume Silver rather than the batch-only Bronze table.

## Technology

| Component | Role |
|---|---|
| MinIO + Iceberg REST | Object storage and Iceberg catalog |
| Apache Iceberg | ACID table writes, snapshots, keyed MERGE operations |
| Apache Spark | Batch and Structured Streaming jobs |
| Kafka | Retained event transport |
| Airflow + PostgreSQL | Scheduled dependencies and task status |
| Great Expectations | Spark DataFrame expectations and HTML Data Docs |
| DataHub REST emitter | Dataset schemas and Airflow DataFlow/DataJob lineage |
