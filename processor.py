"""
PySpark Data Processor
Reads raw Parquet from S3/HDFS, applies multi-stage transformations,
runs data quality checks, and writes Delta Lake output.
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType, LongType
from pyspark.sql.window import Window
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("pyspark_processor")


def create_spark_session(app_name: str = "DataProcessor") -> SparkSession:
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "200")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .getOrCreate()
    )


RAW_SCHEMA = StructType([
    StructField("user_id",       StringType(),    True),
    StructField("transaction_id",StringType(),    False),
    StructField("amount",        DoubleType(),    True),
    StructField("event_type",    StringType(),    True),
    StructField("product_id",    StringType(),    True),
    StructField("timestamp",     TimestampType(), True),
    StructField("session_id",    StringType(),    True),
])


def read_parquet(spark: SparkSession, path: str) -> DataFrame:
    logger.info(f"Reading Parquet from: {path}")
    df = spark.read.schema(RAW_SCHEMA).parquet(path)
    logger.info(f"Row count: {df.count():,}")
    return df


def data_quality_check(df: DataFrame, table_name: str) -> DataFrame:
    """Flag records failing quality rules; log DQ summary."""
    df = df.withColumn(
        "dq_flags",
        F.array(
            F.when(F.col("user_id").isNull(), F.lit("NULL_USER_ID")),
            F.when(F.col("amount") < 0,       F.lit("NEGATIVE_AMOUNT")),
            F.when(F.col("amount") > 1_000_000, F.lit("SUSPICIOUS_AMOUNT")),
            F.when(F.col("timestamp").isNull(), F.lit("NULL_TIMESTAMP")),
        ).cast("array<string>")
    ).withColumn(
        "dq_pass",
        F.size(F.array_remove(F.col("dq_flags"), F.lit(None).cast("string"))) == 0
    )
    fail_count  = df.filter(~F.col("dq_pass")).count()
    total_count = df.count()
    logger.info(f"[DQ] {table_name}: {total_count - fail_count:,}/{total_count:,} rows passed")
    return df


def transform(df: DataFrame) -> DataFrame:
    """Apply core business transformations."""
    # 1. Deduplicate on transaction_id keeping latest record
    window_dedup = Window.partitionBy("transaction_id").orderBy(F.col("timestamp").desc())
    df = (
        df.withColumn("_row_num", F.row_number().over(window_dedup))
          .filter(F.col("_row_num") == 1)
          .drop("_row_num")
    )

    # 2. Enrich with date partitioning columns
    df = (
        df.withColumn("event_date",  F.to_date("timestamp"))
          .withColumn("event_year",  F.year("timestamp"))
          .withColumn("event_month", F.month("timestamp"))
          .withColumn("event_hour",  F.hour("timestamp"))
    )

    # 3. Compute rolling 7-day spend per user
    window_7d = (
        Window.partitionBy("user_id")
              .orderBy(F.col("timestamp").cast("long"))
              .rangeBetween(-7 * 86400, 0)
    )
    df = df.withColumn(
        "rolling_7d_spend",
        F.sum(F.when(F.col("dq_pass"), F.col("amount")).otherwise(F.lit(0.0)))
         .over(window_7d)
    )

    # 4. User-level session aggregation
    session_agg = (
        df.groupBy("user_id", "session_id")
          .agg(
              F.count("transaction_id").alias("txn_count"),
              F.sum("amount").alias("session_spend"),
              F.min("timestamp").alias("session_start"),
              F.max("timestamp").alias("session_end")
          )
          .withColumn("session_duration_mins",
              (F.unix_timestamp("session_end") - F.unix_timestamp("session_start")) / 60
          )
    )

    # 5. Add audit metadata
    df = (
        df.withColumn("processed_at", F.current_timestamp())
          .withColumn("pipeline_version", F.lit("2.1.0"))
    )

    return df, session_agg


def write_delta(df: DataFrame, path: str, partition_cols: list[str] = None, mode: str = "overwrite"):
    """Write DataFrame to Delta Lake format."""
    writer = df.write.format("delta").mode(mode)
    if partition_cols:
        writer = writer.partitionBy(*partition_cols)
    writer.save(path)
    logger.info(f"Written to Delta at: {path}")


def run(input_path: str, output_path: str, session_output_path: str):
    spark = create_spark_session("RetailDataProcessor")
    try:
        raw_df  = read_parquet(spark, input_path)
        dq_df   = data_quality_check(raw_df, "transactions")
        clean_df, session_df = transform(dq_df)

        write_delta(
            clean_df.filter(F.col("dq_pass")),
            output_path,
            partition_cols=["event_year", "event_month"]
        )
        write_delta(session_df, session_output_path)
        logger.info("Pipeline complete.")
    finally:
        spark.stop()


if __name__ == "__main__":
    import argparse
    p = argparse.ArgumentParser()
    p.add_argument("--input",   required=True)
    p.add_argument("--output",  required=True)
    p.add_argument("--sessions", required=True)
    args = p.parse_args()
    run(args.input, args.output, args.sessions)
