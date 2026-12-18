"""Verify that a Kafka event reaches Bronze, Silver, and Gold exactly once."""

import os
import sys
import time

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

from gold_facts import build_fact_user_events
from silver_dimensions import build_user_events


EVENT_ID = os.environ.get("EVENT_ID")
TABLES = (
    "demo.bronze.user_events_stream",
    "demo.silver.user_events",
    "demo.gold.fact_user_events",
)


def await_stream_event(spark, timeout_seconds=180):
    deadline = time.time() + timeout_seconds
    while time.time() < deadline:
        if spark.catalog.tableExists(TABLES[0]):
            count = spark.table(TABLES[0]).filter(col("event_id") == EVENT_ID).count()
            if count:
                return
        time.sleep(5)
    raise TimeoutError(f"Event {EVENT_ID!r} did not reach the Bronze stream table")


def assert_one_event(spark, table):
    count = spark.table(table).filter(col("event_id") == EVENT_ID).count()
    if count != 1:
        raise AssertionError(f"Expected one {EVENT_ID!r} in {table}; got {count}")
    print(f"PASS {table}: {EVENT_ID} appears once")


def main():
    if not EVENT_ID:
        raise ValueError("EVENT_ID must identify the event published to Kafka")

    spark = SparkSession.builder.appName("StreamingEndToEndTest").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    await_stream_event(spark)
    time.sleep(35)

    for _ in range(2):
        build_user_events(spark)
        build_fact_user_events(spark)

    for table in TABLES:
        assert_one_event(spark, table)

    late_flag = (
        spark.table(TABLES[0])
        .filter(col("event_id") == EVENT_ID)
        .select("is_late_arrival")
        .first()["is_late_arrival"]
    )
    if late_flag is not True:
        raise AssertionError(f"Expected late-arrival flag for demo event {EVENT_ID!r}")
    print(f"PASS {TABLES[0]}: {EVENT_ID} is flagged as late")

    spark.stop()
    print("PASS Kafka -> Bronze -> Silver -> Gold; repeat processing is idempotent")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"FAIL streaming integration test: {exc}", file=sys.stderr)
        raise
