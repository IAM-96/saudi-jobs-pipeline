"""
bronze_ingestion.py – Bronze Layer (Raw Data Ingestion)
========================================================
Bronze = the first landing zone for all data.
No business logic, no transformations. Store EXACTLY what arrived.

The Bronze layer's job is to:
  1. Consume raw JSON records from Kafka `saudi-jobs-raw`
  2. Write them to Parquet files, partitioned by ingestion date
  3. Track ingestion metadata (when it arrived, from which source)

Think of Bronze as a "digital filing cabinet" — everything goes in,
nothing gets thrown away. You can always re-process from here.

Usage:
    python medallion/bronze_ingestion.py
    python medallion/bronze_ingestion.py --mode batch --input data/raw/jobs.jsonl
"""

from __future__ import annotations

import json
import os
from datetime import datetime
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType, TimestampType

# ── Config ───────────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP_SERVERS: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
BRONZE_PATH: str = os.getenv("BRONZE_PATH", "data/bronze/jobs")
CHECKPOINT_PATH: str = os.getenv("CHECKPOINT_PATH", "data/checkpoints/bronze")
TOPIC_RAW: str = "saudi-jobs-raw"

# Bronze schema: keep everything as raw strings — no type coercion.
# We want to preserve the original data exactly as received.
BRONZE_SCHEMA = StructType([
    StructField("raw_value",    StringType(),    nullable=True),  # full JSON string
    StructField("kafka_topic",  StringType(),    nullable=True),
    StructField("kafka_partition", StringType(), nullable=True),
    StructField("kafka_offset", StringType(),    nullable=True),
    StructField("kafka_timestamp", StringType(), nullable=True),
    StructField("ingested_at",  StringType(),    nullable=True),
    StructField("ingestion_date", StringType(),  nullable=True),  # partition key
    StructField("source_name",  StringType(),    nullable=True),
])


def get_spark() -> SparkSession:
    """Create a Spark session for Bronze ingestion."""
    return (
        SparkSession.builder
        .appName("SaudiJobs_BronzeIngestion")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def ingest_from_kafka(spark: SparkSession) -> None:
    """
    Streaming ingestion: Kafka → Bronze Parquet.

    Each message is stored as a single row containing:
    - raw_value: the exact JSON string (never parsed, never modified)
    - kafka metadata: topic, partition, offset, timestamp
    - ingestion metadata: when it was written to Bronze
    """
    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", TOPIC_RAW)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    # Preserve all Kafka metadata alongside the raw payload
    bronze_df = raw_stream.select(
        F.col("value").cast("string").alias("raw_value"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").cast("string").alias("kafka_partition"),
        F.col("offset").cast("string").alias("kafka_offset"),
        F.col("timestamp").cast("string").alias("kafka_timestamp"),
        F.current_timestamp().cast("string").alias("ingested_at"),
        F.current_date().cast("string").alias("ingestion_date"),   # partition key
        # Extract source_name directly from JSON without full parsing
        F.get_json_object(F.col("value").cast("string"), "$.source_name").alias("source_name"),
    )

    query = (
        bronze_df.writeStream
        .format("parquet")
        .outputMode("append")
        .option("path", BRONZE_PATH)
        .option("checkpointLocation", CHECKPOINT_PATH)
        .partitionBy("ingestion_date", "source_name")
        .trigger(processingTime="60 seconds")
        .start()
    )

    print(f"✅ Bronze streaming ingestion started → {BRONZE_PATH}")
    query.awaitTermination()


def ingest_from_json_file(spark: SparkSession, input_path: str) -> int:
    """
    Batch ingestion: JSON Lines file → Bronze Parquet.
    Used for backfills or when Kafka is unavailable.

    Returns the number of records written.
    """
    Path(BRONZE_PATH).mkdir(parents=True, exist_ok=True)
    ingestion_date = datetime.utcnow().date().isoformat()

    # Read raw JSON lines as plain text strings (no parsing!)
    raw_df = spark.read.text(input_path)

    bronze_df = raw_df.select(
        F.col("value").alias("raw_value"),
        F.lit(TOPIC_RAW).alias("kafka_topic"),
        F.lit("0").alias("kafka_partition"),
        F.lit("0").alias("kafka_offset"),
        F.lit(None).cast("string").alias("kafka_timestamp"),
        F.current_timestamp().cast("string").alias("ingested_at"),
        F.lit(ingestion_date).alias("ingestion_date"),
        F.get_json_object(F.col("value"), "$.source_name").alias("source_name"),
    )

    record_count = bronze_df.count()

    (
        bronze_df.write
        .mode("append")
        .partitionBy("ingestion_date", "source_name")
        .parquet(BRONZE_PATH)
    )

    print(f"✅ Bronze batch ingestion complete")
    print(f"   Input:   {input_path}")
    print(f"   Output:  {BRONZE_PATH}")
    print(f"   Records: {record_count}")
    return record_count


def get_bronze_stats(spark: SparkSession) -> dict:
    """Return a summary of what's in the Bronze layer."""
    try:
        df = spark.read.parquet(BRONZE_PATH)
        total = df.count()
        by_date = df.groupBy("ingestion_date").count().collect()
        by_source = df.groupBy("source_name").count().collect()
        return {
            "total_records": total,
            "by_date": {row["ingestion_date"]: row["count"] for row in by_date},
            "by_source": {row["source_name"]: row["count"] for row in by_source},
        }
    except Exception as exc:
        return {"error": str(exc), "total_records": 0}


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Bronze Layer Ingestion")
    parser.add_argument("--mode", choices=["stream", "batch", "stats"],
                        default="stats", help="Run mode")
    parser.add_argument("--input", type=str, help="Input JSON file (batch mode)")
    args = parser.parse_args()

    spark = get_spark()
    spark.sparkContext.setLogLevel("WARN")

    if args.mode == "stream":
        ingest_from_kafka(spark)
    elif args.mode == "batch":
        if not args.input:
            print("❌ --input required for batch mode")
        else:
            ingest_from_json_file(spark, args.input)
    elif args.mode == "stats":
        stats = get_bronze_stats(spark)
        print(json.dumps(stats, indent=2))
