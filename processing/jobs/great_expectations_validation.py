"""Run Great Expectations against the project's Spark/Iceberg tables."""

import json
import os
import sys
from pathlib import Path

import great_expectations as gx
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count


GX_ROOT = Path("/jobs/gx")
SUMMARY_PATH = GX_ROOT / "validation_summary.json"


def get_spark():
    return SparkSession.builder.appName("GreatExpectationsValidation").getOrCreate()


def validate_dataframe(context, datasource, name, dataframe, expectation_calls):
    asset = datasource.get_assets_as_dict().get(name)
    if asset is None:
        asset = datasource.add_dataframe_asset(name=name)
    batch_request = asset.build_batch_request(dataframe=dataframe)
    suite_name = f"{name}_suite"
    context.add_or_update_expectation_suite(expectation_suite_name=suite_name)
    validator = context.get_validator(
        batch_request=batch_request,
        expectation_suite_name=suite_name,
    )
    for expectation in expectation_calls:
        expectation(validator)
    validator.save_expectation_suite(discard_failed_expectations=False)

    checkpoint = context.add_or_update_checkpoint(
        name=f"{name}_checkpoint",
        validator=validator,
    )
    return checkpoint.run()


def check_schema(validator, expected_columns):
    validator.expect_table_columns_to_match_ordered_list(expected_columns)


def schema_checks(expected_columns, typed_columns):
    def apply(validator):
        check_schema(validator, expected_columns)
        for column_name, data_type in typed_columns.items():
            validator.expect_column_values_to_be_of_type(
                column=column_name,
                type_=data_type,
            )
    return apply


def not_null_and_unique(validator, column_name):
    validator.expect_column_values_to_not_be_null(column_name)
    validator.expect_column_values_to_be_unique(column_name)


def main():
    GX_ROOT.mkdir(parents=True, exist_ok=True)
    os.chdir(GX_ROOT)
    context = gx.get_context(mode="file", project_root_dir=GX_ROOT)
    datasource_names = {item["name"] for item in context.list_datasources()}
    if "lakehouse_spark" in datasource_names:
        datasource = context.get_datasource("lakehouse_spark")
    else:
        datasource = context.sources.add_spark(name="lakehouse_spark")
    spark = get_spark()
    spark.sparkContext.setLogLevel("WARN")

    orders = spark.table("demo.bronze.orders")
    pricing = spark.table("demo.silver.dim_product_pricing_scd")
    products = spark.table("demo.silver.dim_product")
    current_pricing = pricing.filter(col("is_current") == True)
    current_counts = current_pricing.groupBy("product_id").agg(
        count("*").alias("current_rows")
    )
    products_without_current = products.join(
        current_pricing.select("product_id").distinct(),
        on="product_id",
        how="left_anti",
    )
    orphaned_products = products.join(
        pricing.select("product_id").distinct(),
        on="product_id",
        how="left_anti",
    )

    validations = [
        (
            "bronze_orders",
            orders,
            [
                schema_checks(
                    [
                        "order_id", "event_time", "arrival_time", "customer_id",
                        "product_id", "quantity", "unit_price", "discount_amount",
                        "shipping_fee", "payment_status", "shipping_status",
                        "warehouse_id", "delivery_partner", "late_arrival_flag",
                        "source_system", "total_amount",
                    ],
                    {"quantity": "IntegerType", "unit_price": "DoubleType"},
                ),
                lambda v: not_null_and_unique(v, "order_id"),
                lambda v: v.expect_column_values_to_be_between(
                    "quantity", min_value=1
                ),
                lambda v: v.expect_column_values_to_be_between(
                    "unit_price", min_value=0, strict_min=True
                ),
                lambda v: v.expect_column_values_to_not_be_null("event_time"),
            ],
        ),
        (
            "bronze_reviews",
            spark.table("demo.bronze.reviews"),
            [
                schema_checks(
                    [
                        "review_id", "review_time", "customer_id", "product_id",
                        "rating", "review_title", "verified_purchase",
                        "helpful_votes", "sentiment_score", "source_file_date",
                        "batch_loaded_at",
                    ],
                    {"rating": "IntegerType", "verified_purchase": "BooleanType"},
                ),
                lambda v: not_null_and_unique(v, "review_id"),
                lambda v: v.expect_column_values_to_be_between(
                    "rating", min_value=1, max_value=5
                ),
            ],
        ),
        (
            "silver_products",
            products,
            [
                schema_checks(
                    [
                        "product_id", "product_name", "category", "subcategory",
                        "brand", "seller_id", "launch_date", "base_price",
                        "price_tier", "warehouse_id", "is_active", "weight_kg",
                        "product_rating_initial",
                    ],
                    {"base_price": "DoubleType", "is_active": "BooleanType"},
                ),
                lambda v: not_null_and_unique(v, "product_id"),
                lambda v: v.expect_column_values_to_be_between(
                    "base_price", min_value=0
                ),
            ],
        ),
        (
            "silver_pricing_scd",
            pricing,
            [
                schema_checks(
                    [
                        "pricing_sk", "product_id", "seller_id", "category",
                        "list_price", "discount_pct", "discount_amount",
                        "final_price", "currency", "effective_from",
                        "effective_to", "is_current", "change_reason",
                    ],
                    {"list_price": "DoubleType", "is_current": "BooleanType"},
                ),
                lambda v: not_null_and_unique(v, "pricing_sk"),
                lambda v: v.expect_column_values_to_be_between(
                    "list_price", min_value=0
                ),
                lambda v: v.expect_column_values_to_be_between(
                    "discount_pct", min_value=0, max_value=1
                ),
            ],
        ),
        (
            "silver_current_pricing",
            current_pricing,
            [
                lambda v: v.expect_column_values_to_not_be_null("product_id"),
                lambda v: v.expect_column_values_to_be_unique("product_id"),
            ],
        ),
        (
            "silver_current_price_counts",
            current_counts,
            [
                lambda v: v.expect_column_values_to_be_between(
                    "current_rows", min_value=1, max_value=1
                ),
            ],
        ),
        (
            "silver_product_pricing_referential_integrity",
            orphaned_products,
            [
                lambda v: v.expect_table_row_count_to_equal(0),
            ],
        ),
        (
            "silver_product_current_pricing_integrity",
            products_without_current,
            [
                lambda v: v.expect_table_row_count_to_equal(0),
            ],
        ),
        (
            "silver_user_events",
            spark.table("demo.silver.user_events"),
            [
                schema_checks(
                    [
                        "event_id", "event_time", "customer_id", "session_id",
                        "event_type", "product_id", "device_type",
                        "traffic_channel", "region", "quantity",
                        "user_agent_family", "ingestion_time",
                    ],
                    {"event_id": "StringType", "event_time": "TimestampType"},
                ),
                lambda v: not_null_and_unique(v, "event_id"),
            ],
        ),
        (
            "gold_fact_orders",
            spark.table("demo.gold.fact_orders"),
            [
                lambda v: not_null_and_unique(v, "order_id"),
                lambda v: v.expect_column_values_to_be_between(
                    "unit_price", min_value=0, strict_min=True
                ),
            ],
        ),
        (
            "gold_fact_user_events",
            spark.table("demo.gold.fact_user_events"),
            [
                lambda v: not_null_and_unique(v, "event_id"),
                lambda v: v.expect_column_values_to_not_be_null("event_time"),
            ],
        ),
        (
            "gold_ecommerce_summary",
            spark.table("demo.gold.ecommerce_summary"),
            [
                lambda v: v.expect_column_values_to_not_be_null("summary_date"),
            ],
        ),
        (
            "gold_session_conversion",
            spark.table("demo.gold.ml_session_conversion"),
            [
                lambda v: not_null_and_unique(v, "session_id"),
                lambda v: v.expect_column_values_to_be_in_set(
                    "converted", [0, 1]
                ),
                lambda v: v.expect_column_values_to_be_between(
                    "total_events", min_value=1
                ),
            ],
        ),
    ]

    stream_table = "demo.bronze.user_events_stream"
    if spark.catalog.tableExists(stream_table):
        stream_events = spark.table(stream_table)
        validations.append(
            (
                "bronze_stream_events",
                stream_events,
                [
                    schema_checks(
                        [
                            "event_id", "event_date", "event_time", "ingestion_time",
                            "ingestion_lag_minutes", "is_late_arrival",
                            "stream_loaded_at", "customer_id", "session_id",
                            "event_type", "product_id", "device_type",
                            "traffic_channel", "region", "quantity",
                            "user_agent_family",
                        ],
                        {
                            "event_id": "StringType",
                            "event_time": "TimestampType",
                            "quantity": "IntegerType",
                        },
                    ),
                    lambda v: not_null_and_unique(v, "event_id"),
                    lambda v: v.expect_column_values_to_not_be_null("session_id"),
                ],
            )
        )

    report = []
    for name, dataframe, expectations in validations:
        result = validate_dataframe(
            context, datasource, name, dataframe, expectations
        )
        report.append({"checkpoint": name, "success": result.success})
        print(
            f"{'PASS' if result.success else 'FAIL'} {name}"
        )

    docs = context.build_data_docs()
    docs_directory = Path(context.root_directory) / "uncommitted" / "data_docs"
    SUMMARY_PATH.write_text(
        json.dumps(
            {
                "success": all(item["success"] for item in report),
                "checkpoints": report,
                "data_docs": docs,
            },
            indent=2,
            default=str,
        ),
        encoding="utf-8",
    )
    print(f"Data Docs written under {docs_directory}")
    print(f"Validation summary written to {SUMMARY_PATH}")

    spark.stop()
    if not all(item["success"] for item in report):
        sys.exit(1)


if __name__ == "__main__":
    main()
