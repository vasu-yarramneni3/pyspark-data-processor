# pyspark-data-processor

Production-grade PySpark data processing pipeline with Delta Lake output. Handles deduplication, data quality flagging, window-function enrichment, and session aggregations.

## Features
- Schema-enforced Parquet ingestion
- Multi-rule data quality framework with per-record flagging
- Deduplication using window functions
- Rolling 7-day spend calculation per user
- Session-level aggregation
- Delta Lake output with year/month partitioning
- Spark AQE enabled for auto-optimization

## Tech Stack
PySpark 3.4 | Delta Lake | Python 3.11 | AWS EMR / Databricks compatible

## Run Locally

```bash
pip install pyspark delta-spark

spark-submit \
  --packages io.delta:delta-core_2.12:2.4.0 \
  processor.py \
  --input s3://bucket/raw/events/ \
  --output s3://bucket/processed/events/ \
  --sessions s3://bucket/processed/sessions/
```

## Architecture

```
Raw Parquet (S3 / HDFS)
    └── Schema enforcement
    └── Data quality flagging
    └── Deduplication (window)
    └── Enrichment (date parts, rolling metrics)
    └── Session aggregation
    └── Delta Lake (partitioned by year/month)
```
