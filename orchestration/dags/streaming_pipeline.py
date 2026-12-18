"""
streaming_pipeline.py
──────────────────────
Hourly DAG that ensures the Kafka → Iceberg streaming consumer is alive
and that rows are landing in demo.bronze.user_events_stream.

Tasks
─────
1. start_streaming_consumer
   Launches streaming_consumer.py as a detached background process inside
   spark-master.  Idempotent: does nothing if the process is already running.

2. check_stream_table
   Runs check_streaming.py which counts rows in both stream tables.
   Fails (non-zero exit) if the streaming table is still empty after a
   producer run, indicating that the consumer is not writing to Iceberg.

Prerequisites
─────────────
• processing/docker-compose.yml services must be up (spark-master, minio, iceberg-rest)
• streaming/docker-compose.yml services must be up (kafka, kafka-producer)
"""

import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

log = logging.getLogger(__name__)

SPARK_RUNNER = "http://spark-job-runner:8793"
SPARK_RUN = (
    'curl --fail --silent --show-error -X POST '
    '-H "Authorization: Bearer $SPARK_JOB_RUNNER_TOKEN" '
)

# Starts the consumer once in the runner container; its checkpoint supports
# recovery if the runner container itself is restarted.
START_CONSUMER_CMD = (
    f"{SPARK_RUN}{SPARK_RUNNER}/start/streaming_consumer.py"
)


def _on_failure(context):
    log.error(
        "Task %s in DAG %s failed on %s",
        context["task_instance"].task_id,
        context["dag"].dag_id,
        context["execution_date"],
    )


default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 0,
    "on_failure_callback": _on_failure,
    "email_on_failure": False,
}

with DAG(
    dag_id="streaming_pipeline",
    default_args=default_args,
    description="Ensure Kafka → Iceberg streaming consumer is running and verify data flow",
    schedule_interval="@hourly",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["streaming", "kafka", "lakehouse"],
) as dag:

    # ── 1. Start consumer if it is not already running ───────────────────────
    start_consumer = BashOperator(
        task_id="start_streaming_consumer",
        bash_command=START_CONSUMER_CMD,
        execution_timeout=timedelta(minutes=2),
    )

    wait_for_microbatch = BashOperator(
        task_id="wait_for_stream_microbatch",
        bash_command="sleep 35",
        execution_timeout=timedelta(minutes=1),
    )

    silver_dimensions = BashOperator(
        task_id="refresh_silver_from_bronze_and_stream",
        bash_command=f"{SPARK_RUN}{SPARK_RUNNER}/run/silver_dimensions.py",
        execution_timeout=timedelta(minutes=20),
    )

    gold_facts = BashOperator(
        task_id="refresh_gold_from_silver",
        bash_command=f"{SPARK_RUN}{SPARK_RUNNER}/run/gold_facts.py",
        execution_timeout=timedelta(minutes=20),
    )

    check_table = BashOperator(
        task_id="check_stream_table",
        bash_command=f"{SPARK_RUN}{SPARK_RUNNER}/run/check_streaming.py",
        execution_timeout=timedelta(minutes=15),
    )

    data_quality = BashOperator(
        task_id="data_quality",
        bash_command=f"{SPARK_RUN}{SPARK_RUNNER}/run/data_quality.py",
        execution_timeout=timedelta(minutes=15),
    )

    great_expectations = BashOperator(
        task_id="great_expectations_validation",
        bash_command=f"{SPARK_RUN}{SPARK_RUNNER}/run/great_expectations_validation.py",
        execution_timeout=timedelta(minutes=15),
    )

    start_consumer >> wait_for_microbatch >> silver_dimensions
    silver_dimensions >> gold_facts >> check_table >> data_quality >> great_expectations
