# Data quality and Great Expectations

The Airflow batch and streaming DAGs run `data_quality.py` followed by `great_expectations_validation.py`. Each job returns exit code 1 when a required check fails, causing Airflow to stop the downstream branch instead of publishing a successful dashboard or metadata run.

## Custom checks

`processing/jobs/data_quality.py` validates non-empty Bronze sources, non-null record keys, Silver product uniqueness, pricing current-row integrity and positive prices, plus Gold order, late-arrival, event, date, and conversion-label rules.

## Great Expectations integration

`processing/jobs/great_expectations_validation.py` uses Great Expectations 0.18.21 with its Spark datasource against live Iceberg-backed DataFrames. It stores expectation suites, checkpoint results, and Data Docs in `processing/jobs/gx/`.

The suite covers:

- Fixed ordered schemas and Spark data types for source and transformed datasets.
- Missing and duplicate business keys.
- Positive quantities/prices, review ratings, discount ranges, and binary conversion labels.
- SCD Type 2 uniqueness and exactly one current row per product, plus product/pricing referential integrity.
- Non-null event timestamps and valid aggregate/session records.

The generated site is served by the `great-expectations-docs` Nginx service at <http://localhost:8086>. Run the project validation job with:

```powershell
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /jobs/great_expectations_validation.py
```

Confirm the installed CLI version with `docker exec spark-master great_expectations --version`. Great Expectations is a genuine pipeline step. Previous handcrafted JSON artifacts were removed from the current tree so they cannot be mistaken for real Great Expectations output. The live Spark validation and browser interface have not yet been executed in this environment.

## DataHub metadata and lineage

`processing/jobs/emit_datahub_lineage.py` collects real schemas and row counts from Iceberg, publishes `DatasetProperties` and `SchemaMetadata`, and registers Airflow `DataFlow` / `DataJob` entities with the actual dataset inputs and outputs.

Run DataHub's official local quickstart, configure `DATAHUB_GMS_URL` (on Docker Desktop, `http://host.docker.internal:8080`) in `.env`, then run the pipeline metadata task. Verify datasets with the `datahub get --urn ...` CLI and inspect the graph in the DataHub UI at <http://localhost:9002>. The repository does not bundle DataHub's large backing services. No live GMS/UI verification has been performed here.
