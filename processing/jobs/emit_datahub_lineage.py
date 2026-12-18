"""Publish live Iceberg schemas and Airflow job lineage to DataHub."""

import json
import os
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession


OUTPUT_PATH = Path("/jobs/datahub_lineage.json")
DATAHUB_GMS_URL = os.getenv("DATAHUB_GMS_URL", "").rstrip("/")
DATAHUB_GMS_TOKEN = os.getenv("DATAHUB_GMS_TOKEN") or None
ENV = "PROD"
DATASETS = (
    "demo.bronze.orders",
    "demo.bronze.product_catalog",
    "demo.bronze.product_pricing",
    "demo.bronze.reviews",
    "demo.bronze.user_events",
    "demo.bronze.user_events_stream",
    "demo.silver.dim_product",
    "demo.silver.dim_product_pricing_scd",
    "demo.silver.user_events",
    "demo.gold.fact_orders",
    "demo.gold.fact_user_events",
    "demo.gold.ecommerce_summary",
    "demo.gold.ml_session_conversion",
)

JOB_LINEAGE = {
    ("batch_pipeline", "bronze_ingestion"): (
        [("file", name) for name in (
            "amazon_orders_late_arrivals",
            "amazon_product_catalog_static_dimension",
            "amazon_product_pricing_scd_type2",
            "amazon_reviews_batch_api",
            "amazon_user_activity_streaming_events",
        )],
        [("iceberg", name) for name in (
            "demo.bronze.orders",
            "demo.bronze.product_catalog",
            "demo.bronze.product_pricing",
            "demo.bronze.reviews",
            "demo.bronze.user_events",
        )],
    ),
    ("streaming_pipeline", "streaming_consumer"): (
        [("kafka", "user_events")],
        [("iceberg", "demo.bronze.user_events_stream")],
    ),
    ("batch_pipeline", "silver_dimensions"): (
        [("iceberg", name) for name in (
            "demo.bronze.product_catalog",
            "demo.bronze.product_pricing",
            "demo.bronze.user_events",
            "demo.bronze.user_events_stream",
        )],
        [("iceberg", name) for name in (
            "demo.silver.dim_product",
            "demo.silver.dim_product_pricing_scd",
            "demo.silver.user_events",
        )],
    ),
    ("streaming_pipeline", "refresh_silver"): (
        [("iceberg", name) for name in (
            "demo.bronze.product_catalog",
            "demo.bronze.product_pricing",
            "demo.bronze.user_events",
            "demo.bronze.user_events_stream",
        )],
        [("iceberg", name) for name in (
            "demo.silver.dim_product",
            "demo.silver.dim_product_pricing_scd",
            "demo.silver.user_events",
        )],
    ),
    ("batch_pipeline", "gold_facts"): (
        [("iceberg", name) for name in (
            "demo.bronze.orders",
            "demo.bronze.reviews",
            "demo.silver.dim_product",
            "demo.silver.dim_product_pricing_scd",
            "demo.silver.user_events",
        )],
        [("iceberg", name) for name in (
            "demo.gold.fact_orders",
            "demo.gold.fact_user_events",
            "demo.gold.ecommerce_summary",
            "demo.gold.ml_session_conversion",
        )],
    ),
    ("streaming_pipeline", "refresh_gold"): (
        [("iceberg", name) for name in (
            "demo.bronze.orders",
            "demo.bronze.reviews",
            "demo.silver.dim_product",
            "demo.silver.dim_product_pricing_scd",
            "demo.silver.user_events",
        )],
        [("iceberg", name) for name in (
            "demo.gold.fact_orders",
            "demo.gold.fact_user_events",
            "demo.gold.ecommerce_summary",
            "demo.gold.ml_session_conversion",
        )],
    ),
}


def dataset_urn(platform, name):
    from datahub.emitter.mce_builder import make_dataset_urn

    return make_dataset_urn(platform=platform, name=name, env=ENV)


def table_snapshot(spark):
    snapshots = {}
    for table in DATASETS:
        dataframe = spark.table(table)
        snapshots[table] = {
            "urn": dataset_urn("iceberg", table),
            "row_count": dataframe.count(),
            "columns": [
                {"name": field.name, "type": field.dataType.simpleString()}
                for field in dataframe.schema.fields
            ],
        }
    return snapshots


def emit_schema(emitter, table, snapshot):
    from datahub.emitter.mce_builder import make_data_platform_urn
    from datahub.emitter.mcp import MetadataChangeProposalWrapper
    from datahub.metadata.schema_classes import (
        AuditStampClass,
        BooleanTypeClass,
        DateTypeClass,
        NumberTypeClass,
        SchemaFieldClass,
        SchemaFieldDataTypeClass,
        SchemaMetadataClass,
        SchemalessClass,
        StringTypeClass,
        TimeTypeClass,
    )

    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    audit = AuditStampClass(time=now_ms, actor="urn:li:corpuser:datahub")
    type_classes = {
        "string": StringTypeClass,
        "boolean": BooleanTypeClass,
        "date": DateTypeClass,
        "timestamp": TimeTypeClass,
        "int": NumberTypeClass,
        "bigint": NumberTypeClass,
        "float": NumberTypeClass,
        "double": NumberTypeClass,
    }
    fields = []
    for column in snapshot["columns"]:
        native_type = column["type"].lower()
        data_type = type_classes.get(native_type, StringTypeClass)
        fields.append(
            SchemaFieldClass(
                fieldPath=column["name"],
                type=SchemaFieldDataTypeClass(type=data_type()),
                nativeDataType=column["type"],
                description="",
                lastModified=audit,
            )
        )

    aspect = SchemaMetadataClass(
        schemaName=table,
        platform=make_data_platform_urn("iceberg"),
        version=0,
        created=audit,
        lastModified=audit,
        hash="",
        platformSchema=SchemalessClass(),
        fields=fields,
    )
    emitter.emit_mcp(
        MetadataChangeProposalWrapper(entityUrn=snapshot["urn"], aspect=aspect)
    )


def emit_datahub(snapshots):
    from datahub.emitter.mce_builder import make_data_flow_urn, make_data_job_urn
    from datahub.emitter.mcp import MetadataChangeProposalWrapper
    from datahub.emitter.rest_emitter import DatahubRestEmitter
    from datahub.metadata.schema_classes import (
        DataFlowInfoClass,
        DataFlowKeyClass,
        DataJobInfoClass,
        DataJobInputOutputClass,
        DataJobKeyClass,
        DatasetPropertiesClass,
    )

    emitter = DatahubRestEmitter(
        gms_server=DATAHUB_GMS_URL,
        token=DATAHUB_GMS_TOKEN,
    )
    for table, snapshot in snapshots.items():
        emitter.emit_mcp(
            MetadataChangeProposalWrapper(
                entityUrn=snapshot["urn"],
                aspect=DatasetPropertiesClass(
                    name=table,
                    description=f"Iceberg lakehouse table; {snapshot['row_count']} rows "
                    "in the latest metadata publication.",
                ),
            )
        )
        emit_schema(emitter, table, snapshot)

    for platform, name in (
        ("kafka", "user_events"),
        ("file", "amazon_orders_late_arrivals"),
        ("file", "amazon_product_catalog_static_dimension"),
        ("file", "amazon_product_pricing_scd_type2"),
        ("file", "amazon_reviews_batch_api"),
        ("file", "amazon_user_activity_streaming_events"),
    ):
        emitter.emit_mcp(
            MetadataChangeProposalWrapper(
                entityUrn=dataset_urn(platform, name),
                aspect=DatasetPropertiesClass(
                    name=name,
                    description=f"Input dataset for the {platform} ingestion path.",
                ),
            )
        )

    for flow_name in ("batch_pipeline", "streaming_pipeline"):
        flow_urn = make_data_flow_urn("airflow", flow_name, cluster=ENV)
        emitter.emit_mcp(
            MetadataChangeProposalWrapper(
                entityUrn=flow_urn,
                aspect=DataFlowKeyClass(
                    orchestrator="airflow",
                    flowId=flow_name,
                    cluster=ENV,
                ),
            )
        )
        emitter.emit_mcp(
            MetadataChangeProposalWrapper(
                entityUrn=flow_urn,
                aspect=DataFlowInfoClass(
                    name=flow_name,
                    description=f"Airflow orchestration for {flow_name}.",
                    env=ENV,
                ),
            )
        )
        for (job_flow, job_name), (inputs, outputs) in JOB_LINEAGE.items():
            if job_flow != flow_name:
                continue
            job_urn = make_data_job_urn(
                "airflow",
                flow_name,
                job_name,
                cluster=ENV,
            )
            emitter.emit_mcp(
                MetadataChangeProposalWrapper(
                    entityUrn=job_urn,
                    aspect=DataJobKeyClass(flow=flow_urn, jobId=job_name),
                )
            )
            emitter.emit_mcp(
                MetadataChangeProposalWrapper(
                    entityUrn=job_urn,
                    aspect=DataJobInfoClass(
                        name=job_name,
                        type="COMMAND",
                        description=f"Spark processing task: {job_name}.",
                        flowUrn=flow_urn,
                        env=ENV,
                    ),
                )
            )
            emitter.emit_mcp(
                MetadataChangeProposalWrapper(
                    entityUrn=job_urn,
                    aspect=DataJobInputOutputClass(
                        inputDatasets=[
                            dataset_urn(platform, name)
                            for platform, name in inputs
                        ],
                        outputDatasets=[
                            dataset_urn(platform, name)
                            for platform, name in outputs
                        ],
                    ),
                )
            )

    emitter.close()


def main():
    spark = SparkSession.builder.appName("DataHubMetadataIngestion").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    snapshots = table_snapshot(spark)
    artifact = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "datahub_gms_url": DATAHUB_GMS_URL or None,
        "datasets": snapshots,
        "jobs": {
            f"{flow}.{job}": {
                "inputs": inputs,
                "outputs": outputs,
            }
            for (flow, job), (inputs, outputs) in JOB_LINEAGE.items()
        },
    }
    OUTPUT_PATH.write_text(json.dumps(artifact, indent=2), encoding="utf-8")

    if DATAHUB_GMS_URL:
        emit_datahub(snapshots)
        print(f"Published {len(snapshots)} schemas and {len(JOB_LINEAGE)} Airflow jobs to DataHub")
    else:
        print("DATAHUB_GMS_URL is unset; wrote the local metadata snapshot only.")
    print(f"Metadata snapshot written to {OUTPUT_PATH}")
    spark.stop()


if __name__ == "__main__":
    main()
