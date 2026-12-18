# Processing and lakehouse stack

The processing Compose project starts MinIO, the Iceberg REST catalog, a Spark standalone cluster, an authenticated internal Spark job runner, and an Nginx endpoint for Great Expectations Data Docs.

## Start

From this directory, provide the repository root environment file:

```powershell
docker compose --env-file ..\.env up -d --build
```

The `lakehouse` Docker network is shared with the `streaming` and `orchestration` Compose projects. Set unique credentials in the root `.env` first; do not commit it.

## Interfaces

| Service | Address |
|---|---|
| MinIO console | http://localhost:9001 |
| Spark master UI | http://localhost:8080 |
| Spark worker UIs | http://localhost:8081 and http://localhost:8082 |
| Iceberg REST config | http://localhost:8181/v1/config |
| Great Expectations Data Docs | http://localhost:8086 |

These ports bind to loopback. Spark RPC remains internal to the Compose network.

## Submit jobs

Manual development commands run from the repository root:

```powershell
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /jobs/bronze_ingestion.py
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /jobs/silver_dimensions.py
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /jobs/gold_facts.py
```

Airflow uses the internal token-protected `spark-job-runner` API, which only accepts known job names and does not mount the Docker socket.

## Stop

```powershell
docker compose --env-file ..\.env down
```

Use `down -v` only when intentionally deleting local lakehouse and checkpoint volumes.
