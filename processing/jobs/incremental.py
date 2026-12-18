"""Shared idempotent Iceberg MERGE helpers for batch pipeline jobs."""

import re
import uuid


_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_.]*$")
_PREFERRED_ORDER_COLUMNS = (
    "stream_loaded_at",
    "batch_loaded_at",
    "arrival_time",
    "ingestion_time",
    "event_time",
    "effective_from",
)


def build_merge_statement(table, source_view, keys, columns):
    identifiers = [table, source_view] + list(keys) + list(columns)
    if not all(_IDENTIFIER.fullmatch(value) for value in identifiers):
        raise ValueError("Table, column, and key names must be simple SQL identifiers")
    if not keys:
        raise ValueError("At least one merge key is required")

    condition = " AND ".join(f"target.{key} <=> source.{key}" for key in keys)
    changed = " OR ".join(
        f"NOT (target.{field} <=> source.{field})"
        for field in columns
        if field not in keys
    )
    update_clause = (
        f"WHEN MATCHED AND ({changed}) THEN UPDATE SET * "
        if changed else ""
    )
    return (
        f"MERGE INTO {table} AS target "
        f"USING {source_view} AS source "
        f"ON {condition} "
        f"{update_clause}"
        "WHEN NOT MATCHED THEN INSERT *"
    )


def merge_into(spark, dataframe, table, keys):
    """Create an Iceberg table if needed, then upsert a deduplicated batch."""
    source_view = "merge_source_" + uuid.uuid4().hex
    from pyspark.sql import Window
    from pyspark.sql.functions import col, row_number

    fields = dataframe.columns
    order_columns = [
        name for name in _PREFERRED_ORDER_COLUMNS
        if name in fields and name not in keys
    ]
    order_columns.extend(
        name for name in sorted(fields)
        if name not in keys and name not in order_columns
    )
    if order_columns:
        window = Window.partitionBy(*keys).orderBy(
            *[col(name).desc_nulls_last() for name in order_columns]
        )
        source = (
            dataframe.withColumn("__merge_row_number", row_number().over(window))
            .filter(col("__merge_row_number") == 1)
            .drop("__merge_row_number")
        )
    else:
        source = dataframe.dropDuplicates(keys)
    source.createOrReplaceTempView(source_view)
    try:
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {table} "
            f"USING iceberg AS SELECT * FROM {source_view} WHERE 1 = 0"
        )
        spark.sql(build_merge_statement(table, source_view, keys, fields))
    finally:
        spark.catalog.dropTempView(source_view)

    return source.count()
