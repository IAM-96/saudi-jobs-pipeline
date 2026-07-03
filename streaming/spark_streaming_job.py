"""
spark_streaming_job.py – PySpark Structured Streaming Job
==========================================================
Consumes job postings from Kafka topic `saudi-jobs-raw`,
applies transformations, and writes to:
  1. Kafka topic `saudi-jobs-processed`
  2. Bronze Parquet layer (append-only raw records)

Transformations applied:
  - Normalize Arabic/English city names
  - Extract skills array from description
  - Classify seniority level (Junior / Mid / Senior / Lead)
  - Deduplicate by job_id within a 1-hour watermark window

Usage:
    spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
        streaming/spark_streaming_job.py

Environment variables:
    KAFKA_BOOTSTRAP_SERVERS   default: localhost:9092
    BRONZE_PATH               default: data/bronze/jobs
    CHECKPOINT_PATH           default: data/checkpoints/streaming
"""

from __future__ import annotations

import json
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    FloatType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# ── Config ───────────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP_SERVERS: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_RAW: str = "saudi-jobs-raw"
TOPIC_PROCESSED: str = "saudi-jobs-processed"
BRONZE_PATH: str = os.getenv("BRONZE_PATH", "data/bronze/jobs")
CHECKPOINT_PATH: str = os.getenv("CHECKPOINT_PATH", "data/checkpoints/streaming")
WATERMARK_DELAY: str = "1 hour"
TRIGGER_INTERVAL: str = "30 seconds"


# ── Spark Session ─────────────────────────────────────────────────────────────


def create_spark_session() -> SparkSession:
    """
    Create a SparkSession configured for Kafka + Delta Lake.

    SparkSession is the entry point to Spark – think of it as the
    "connection" to the Spark engine.
    """
    return (
        SparkSession.builder
        .appName("SaudiJobsStreamingProcessor")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.shuffle.partitions", "8")       # tuned for local dev
        .config("spark.streaming.stopGracefullyOnShutdown", "true")
        .getOrCreate()
    )


# ── JSON Schema ───────────────────────────────────────────────────────────────


# Spark needs to know the shape of the JSON coming from Kafka in advance.
# This schema matches the JobPosting dataclass in scraper.py.
JOB_SCHEMA = StructType([
    StructField("job_id",               StringType(),           nullable=False),
    StructField("title",                StringType(),           nullable=False),
    StructField("company",              StringType(),           nullable=False),
    StructField("location",             StringType(),           nullable=True),
    StructField("description",          StringType(),           nullable=True),
    StructField("required_skills",      ArrayType(StringType()), nullable=True),
    StructField("experience_years_min", IntegerType(),          nullable=True),
    StructField("experience_years_max", IntegerType(),          nullable=True),
    StructField("salary_min",           FloatType(),            nullable=True),
    StructField("salary_max",           FloatType(),            nullable=True),
    StructField("currency",             StringType(),           nullable=True),
    StructField("posted_date",          StringType(),           nullable=True),
    StructField("scraped_at",           StringType(),           nullable=True),
    StructField("source_url",           StringType(),           nullable=True),
    StructField("source_name",          StringType(),           nullable=True),
    StructField("is_synthetic",         StringType(),           nullable=True),
])


# ── City normalisation map ─────────────────────────────────────────────────────
# Arabic city names → canonical English form.
# Stored as a JSON string so we can broadcast it in Spark.

CITY_MAP: dict[str, str] = {
    # Arabic variants → English
    "الرياض":          "Riyadh",
    "رياض":            "Riyadh",
    "جدة":             "Jeddah",
    "جده":             "Jeddah",
    "الدمام":          "Dammam",
    "دمام":            "Dammam",
    "الخبر":           "Khobar",
    "خبر":             "Khobar",
    "مكة المكرمة":     "Mecca",
    "مكة":             "Mecca",
    "المدينة المنورة": "Medina",
    "المدينة":         "Medina",
    "أبها":            "Abha",
    "تبوك":            "Tabuk",
    "نجران":           "Najran",
    "حائل":            "Hail",
    "القصيم":          "Qassim",
    "بريدة":           "Buraidah",
    "الجبيل":          "Jubail",
    "ينبع":            "Yanbu",
    "الطائف":          "Taif",
    # English typo/variant → canonical
    "Riyadh City":     "Riyadh",
    "Jiddah":          "Jeddah",
    "Al Khobar":       "Khobar",
    "Makkah":          "Mecca",
    "KSA":             "Saudi Arabia",
    "Kingdom":         "Saudi Arabia",
    "Remote":          "Remote (Saudi Arabia)",
}

# Skills to detect in the description (lowercase for matching)
KNOWN_SKILLS: list[str] = [
    "python", "sql", "spark", "kafka", "airflow", "dbt", "azure", "aws",
    "gcp", "databricks", "snowflake", "power bi", "tableau", "hadoop",
    "hive", "docker", "kubernetes", "git", "scala", "java", "pyspark",
    "delta lake", "terraform", "postgresql", "mysql", "mongodb", "redis",
    "elasticsearch", "pandas", "numpy", "scikit-learn", "tensorflow",
    "mlflow", "data vault", "star schema", "etl", "elt",
]


# ── UDFs (User-Defined Functions) ─────────────────────────────────────────────
# UDFs let us run custom Python code row-by-row inside a Spark DataFrame.


def _normalise_city(city: str | None) -> str:
    """Map Arabic/variant city names to canonical English names."""
    if not city:
        return "Unknown"
    stripped = city.strip()
    # Check exact match first
    if stripped in CITY_MAP:
        return CITY_MAP[stripped]
    # Check if any known city name is a substring
    stripped_lower = stripped.lower()
    for arabic, english in CITY_MAP.items():
        if arabic.lower() in stripped_lower or stripped_lower in arabic.lower():
            return english
    return stripped   # return as-is if no match


def _extract_skills_from_text(text: str | None) -> list[str]:
    """Extract skill keywords from free-form job description text."""
    if not text:
        return []
    text_lower = text.lower()
    found = []
    for skill in KNOWN_SKILLS:
        if skill in text_lower:
            # Return in canonical casing (e.g., "Python" not "python")
            found.append(skill.title() if len(skill.split()) == 1 else skill.upper()
                         if skill in ("sql", "etl", "elt", "aws", "gcp")
                         else skill.title().replace(" ", " "))
    return found


def _classify_seniority(exp_min: int | None, exp_max: int | None,
                         title: str | None) -> str:
    """
    Classify job seniority level based on experience range and title keywords.

    Rules (in priority order):
    1. Title keywords (most reliable)
    2. Experience years range
    """
    if title:
        title_lower = title.lower()
        if any(k in title_lower for k in ["manager", "director", "head", "vp", "chief"]):
            return "Lead/Manager"
        if any(k in title_lower for k in ["lead", "staff", "principal", "architect"]):
            return "Lead/Manager"
        if any(k in title_lower for k in ["senior", "sr.", "sr "]):
            return "Senior"
        if any(k in title_lower for k in ["junior", "jr.", "jr ", "entry", "associate",
                                           "graduate", "intern"]):
            return "Junior"
        if any(k in title_lower for k in ["mid", "middle", "intermediate"]):
            return "Mid"

    # Fall back to experience years
    exp = exp_min or 0
    if exp == 0:
        return "Junior"
    elif exp < 3:
        return "Junior"
    elif exp < 6:
        return "Mid"
    elif exp < 10:
        return "Senior"
    else:
        return "Lead/Manager"


# Register UDFs with Spark
normalise_city_udf = F.udf(_normalise_city, StringType())
extract_skills_udf = F.udf(_extract_skills_from_text, ArrayType(StringType()))
classify_seniority_udf = F.udf(
    _classify_seniority,
    StringType()
)


# ── Main streaming pipeline ───────────────────────────────────────────────────


def run_streaming_job() -> None:
    """
    Entry point for the PySpark Structured Streaming job.

    Data flow:
      Kafka (saudi-jobs-raw)
        → parse JSON
        → normalize city
        → enrich skills
        → classify seniority
        → deduplicate
        → write to Bronze (Parquet) + Kafka (saudi-jobs-processed)
    """
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    # ── 1. READ from Kafka ───────────────────────────────────────────────────
    # Kafka messages arrive as (key, value, topic, partition, offset, timestamp, …)
    # The actual job data is in `value` as raw bytes.
    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", TOPIC_RAW)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", 1000)   # process max 1000 msgs per micro-batch
        .load()
    )

    # ── 2. PARSE JSON payload ────────────────────────────────────────────────
    # Cast bytes → string → parse as JSON using our schema
    parsed = (
        raw_stream
        .select(
            F.from_json(F.col("value").cast("string"), JOB_SCHEMA).alias("data"),
            F.col("timestamp").alias("kafka_timestamp"),
        )
        .select("data.*", "kafka_timestamp")
    )

    # ── 3. WATERMARK for late data handling ──────────────────────────────────
    # Watermark tells Spark: "discard data that arrives more than 1 hour late"
    # This is needed for stateful operations like deduplication.
    with_watermark = parsed.withWatermark("kafka_timestamp", WATERMARK_DELAY)

    # ── 4. DEDUPLICATE within watermark window ───────────────────────────────
    # dropDuplicates keeps the first occurrence of each job_id seen within
    # the watermark window. This handles the case where the same job is
    # scraped multiple times in the same run.
    deduplicated = with_watermark.dropDuplicates(["job_id"])

    # ── 5. TRANSFORM ─────────────────────────────────────────────────────────
    transformed = (
        deduplicated
        # Normalize city names (Arabic → English)
        .withColumn("city_normalized", normalise_city_udf(F.col("location")))

        # Extract skills from description (append to existing required_skills)
        .withColumn(
            "skills_from_description",
            extract_skills_udf(F.col("description"))
        )
        .withColumn(
            "all_skills",
            F.array_distinct(
                F.array_union(
                    F.coalesce(F.col("required_skills"), F.array()),
                    F.col("skills_from_description"),
                )
            )
        )

        # Classify seniority level
        .withColumn(
            "seniority_level",
            classify_seniority_udf(
                F.col("experience_years_min"),
                F.col("experience_years_max"),
                F.col("title"),
            )
        )

        # Parse posted_date as proper date
        .withColumn(
            "posted_date_parsed",
            F.to_date(F.col("posted_date"), "yyyy-MM-dd")
        )

        # Parse scraped_at as timestamp
        .withColumn(
            "scraped_at_ts",
            F.to_timestamp(F.col("scraped_at"))
        )

        # Add processing metadata
        .withColumn("processed_at", F.current_timestamp())
        .withColumn("pipeline_version", F.lit("1.0.0"))

        # Drop intermediate columns
        .drop("skills_from_description", "kafka_timestamp")
    )

    # ── 6. WRITE to Bronze layer (Parquet, partitioned by date) ──────────────
    # Bronze = raw + lightly processed, append-only, partitioned by posted_date.
    # Parquet is a columnar storage format – very efficient for analytics.
    bronze_query = (
        transformed.writeStream
        .format("parquet")
        .outputMode("append")
        .option("path", BRONZE_PATH)
        .option("checkpointLocation", f"{CHECKPOINT_PATH}/bronze")
        .partitionBy("posted_date")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )

    # ── 7. WRITE to Kafka (saudi-jobs-processed) ─────────────────────────────
    # Downstream consumers (Silver layer) read from this topic.
    # Kafka expects a `value` column containing bytes.
    kafka_output = (
        transformed
        .select(
            F.col("job_id").alias("key"),
            F.to_json(F.struct(
                "job_id", "title", "company", "city_normalized",
                "all_skills", "seniority_level", "salary_min", "salary_max",
                "currency", "posted_date", "scraped_at", "source_name",
                "experience_years_min", "experience_years_max",
                "seniority_level", "processed_at", "pipeline_version",
            )).alias("value")
        )
    )

    kafka_query = (
        kafka_output.writeStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("topic", TOPIC_PROCESSED)
        .option("checkpointLocation", f"{CHECKPOINT_PATH}/kafka_processed")
        .outputMode("append")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )

    print("✅ Streaming job started. Waiting for data…")
    print(f"   → Bronze:   {BRONZE_PATH}")
    print(f"   → Kafka:    {TOPIC_PROCESSED}")
    print("   Press Ctrl+C to stop gracefully.\n")

    # Await termination of both queries
    spark.streams.awaitAnyTermination()


# ── Batch mode (for testing without live Kafka) ───────────────────────────────


def run_batch_mode(input_json_path: str, output_path: str) -> None:
    """
    Process a local JSON file in batch mode (useful for testing).
    Applies the same transformations as the streaming job.

    Args:
        input_json_path: Path to a JSON Lines file with job postings
        output_path:     Path to write Parquet output
    """
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    df = spark.read.schema(JOB_SCHEMA).json(input_json_path)

    transformed = (
        df
        .withColumn("city_normalized", normalise_city_udf(F.col("location")))
        .withColumn("skills_from_description", extract_skills_udf(F.col("description")))
        .withColumn(
            "all_skills",
            F.array_distinct(
                F.array_union(
                    F.coalesce(F.col("required_skills"), F.array()),
                    F.col("skills_from_description"),
                )
            )
        )
        .withColumn(
            "seniority_level",
            classify_seniority_udf(
                F.col("experience_years_min"),
                F.col("experience_years_max"),
                F.col("title"),
            )
        )
        .withColumn("posted_date_parsed", F.to_date(F.col("posted_date")))
        .withColumn("processed_at", F.current_timestamp())
        .drop("skills_from_description")
        .dropDuplicates(["job_id"])
    )

    transformed.write.mode("overwrite").parquet(output_path)
    print(f"✅ Batch processing complete → {output_path}")
    print(f"   Records written: {transformed.count()}")
    transformed.printSchema()


# ── Entry point ───────────────────────────────────────────────────────────────


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Saudi Jobs PySpark Streaming Job")
    parser.add_argument(
        "--mode",
        choices=["stream", "batch"],
        default="stream",
        help="Run mode: 'stream' (Kafka) or 'batch' (local file)",
    )
    parser.add_argument("--input", type=str, help="Input JSON path (batch mode only)")
    parser.add_argument("--output", type=str, default="data/bronze/batch_test",
                        help="Output path (batch mode only)")
    args = parser.parse_args()

    if args.mode == "stream":
        run_streaming_job()
    else:
        if not args.input:
            print("❌ --input is required in batch mode")
        else:
            run_batch_mode(args.input, args.output)
