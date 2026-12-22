"""
silver_transform.py – Silver Layer (Clean & Standardize)
=========================================================
Silver = "trusted" data. Apply business rules here:
  - Parse types (strings → dates, floats)
  - Validate and standardize values
  - Deduplicate across all historical Bronze data
  - Enforce schema contract

Silver output schema:
  job_id, title, company, city, skills_array, seniority,
  salary_min, salary_max, currency, posted_date, scraped_at,
  experience_years_min, experience_years_max,
  source_name, is_synthetic, processed_at

Usage:
    python medallion/silver_transform.py
    python medallion/silver_transform.py --from-date 2024-01-01
"""

from __future__ import annotations

import os
from datetime import datetime
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DateType,
    FloatType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# ── Config ────────────────────────────────────────────────────────────────────
BRONZE_PATH: str = os.getenv("BRONZE_PATH", "data/bronze/jobs")
SILVER_PATH: str = os.getenv("SILVER_PATH", "data/silver/jobs")
QUARANTINE_PATH: str = os.getenv("QUARANTINE_PATH", "data/quarantine/jobs")

# Saudi Arabia's valid cities (used in quality checks)
VALID_SAUDI_CITIES = {
    "Riyadh", "Jeddah", "Dammam", "Khobar", "Mecca", "Medina",
    "Abha", "Tabuk", "Najran", "Hail", "Qassim", "Buraidah",
    "Jubail", "Yanbu", "Taif", "Saudi Arabia", "Remote (Saudi Arabia)",
}

# City normalisation map (identical to streaming job – kept in sync)
CITY_MAP: dict[str, str] = {
    "الرياض": "Riyadh", "رياض": "Riyadh",
    "جدة": "Jeddah", "جده": "Jeddah",
    "الدمام": "Dammam", "دمام": "Dammam",
    "الخبر": "Khobar", "خبر": "Khobar",
    "مكة المكرمة": "Mecca", "مكة": "Mecca",
    "المدينة المنورة": "Medina", "المدينة": "Medina",
    "أبها": "Abha", "تبوك": "Tabuk",
    "نجران": "Najran", "حائل": "Hail",
    "الجبيل": "Jubail", "ينبع": "Yanbu", "الطائف": "Taif",
    "Riyadh City": "Riyadh", "Jiddah": "Jeddah",
    "Al Khobar": "Khobar", "Makkah": "Mecca",
    "KSA": "Saudi Arabia", "Kingdom": "Saudi Arabia",
    "Remote": "Remote (Saudi Arabia)",
}


# ── Silver schema contract ────────────────────────────────────────────────────

SILVER_SCHEMA = StructType([
    StructField("job_id",               StringType(),            nullable=False),
    StructField("title",                StringType(),            nullable=False),
    StructField("company",              StringType(),            nullable=False),
    StructField("city",                 StringType(),            nullable=True),
    StructField("skills_array",         ArrayType(StringType()), nullable=True),
    StructField("seniority",            StringType(),            nullable=True),
    StructField("salary_min",           FloatType(),             nullable=True),
    StructField("salary_max",           FloatType(),             nullable=True),
    StructField("currency",             StringType(),            nullable=True),
    StructField("posted_date",          DateType(),              nullable=True),
    StructField("scraped_at",           TimestampType(),         nullable=True),
    StructField("experience_years_min", IntegerType(),           nullable=True),
    StructField("experience_years_max", IntegerType(),           nullable=True),
    StructField("source_name",          StringType(),            nullable=True),
    StructField("is_synthetic",         BooleanType(),           nullable=True),
    StructField("processed_at",         TimestampType(),         nullable=False),
])


def get_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("SaudiJobs_SilverTransform")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )


# ── UDFs ─────────────────────────────────────────────────────────────────────

def _normalize_city_fn(city: str | None) -> str:
    if not city:
        return "Unknown"
    s = city.strip()
    if s in CITY_MAP:
        return CITY_MAP[s]
    s_lower = s.lower()
    for k, v in CITY_MAP.items():
        if k.lower() in s_lower:
            return v
    return s

def _seniority_fn(exp_min: int | None, title: str | None) -> str:
    if title:
        t = title.lower()
        if any(k in t for k in ["manager", "director", "head", "vp", "chief", "lead", "staff", "principal", "architect"]):
            return "Lead/Manager"
        if any(k in t for k in ["senior", "sr."]):
            return "Senior"
        if any(k in t for k in ["junior", "jr.", "entry", "associate", "graduate"]):
            return "Junior"
    exp = exp_min or 0
    if exp < 3:
        return "Junior"
    if exp < 6:
        return "Mid"
    if exp < 10:
        return "Senior"
    return "Lead/Manager"

normalize_city_udf = F.udf(_normalize_city_fn, StringType())
seniority_udf = F.udf(_seniority_fn, StringType())


# ── Core transformation ───────────────────────────────────────────────────────

def transform_bronze_to_silver(spark: SparkSession,
                                from_date: str | None = None) -> tuple[DataFrame, DataFrame]:
    """
    Read Bronze layer, apply Silver transformations.
    Returns (silver_df, quarantine_df).

    Args:
        from_date: ISO date string. If set, only process records from this date onwards.
                   Useful for incremental daily runs.
    """
    # ── Read Bronze ──────────────────────────────────────────────────────────
    bronze_df = spark.read.parquet(BRONZE_PATH)

    if from_date:
        bronze_df = bronze_df.filter(F.col("ingestion_date") >= from_date)

    # Parse the raw JSON stored in Bronze
    from streaming.spark_streaming_job import JOB_SCHEMA  # reuse schema
    parsed = bronze_df.select(
        F.from_json(F.col("raw_value"), JOB_SCHEMA).alias("d")
    ).select("d.*")

    # ── Transform ────────────────────────────────────────────────────────────
    transformed = (
        parsed
        # Normalise city
        .withColumn("city", normalize_city_udf(F.col("location")))

        # Clean title and company (strip whitespace)
        .withColumn("title", F.trim(F.col("title")))
        .withColumn("company", F.trim(F.col("company")))

        # Standardise skills_array (use required_skills already extracted)
        .withColumn(
            "skills_array",
            F.when(
                F.col("required_skills").isNotNull() & (F.size(F.col("required_skills")) > 0),
                F.col("required_skills")
            ).otherwise(F.array())
        )

        # Classify seniority
        .withColumn("seniority", seniority_udf(
            F.col("experience_years_min"), F.col("title"))
        )

        # Parse salary as float
        .withColumn("salary_min", F.col("salary_min").cast(FloatType()))
        .withColumn("salary_max", F.col("salary_max").cast(FloatType()))

        # Parse dates
        .withColumn("posted_date", F.to_date(F.col("posted_date"), "yyyy-MM-dd"))
        .withColumn("scraped_at", F.to_timestamp(F.col("scraped_at")))

        # Parse experience years
        .withColumn("experience_years_min", F.col("experience_years_min").cast(IntegerType()))
        .withColumn("experience_years_max", F.col("experience_years_max").cast(IntegerType()))

        # Parse is_synthetic
        .withColumn(
            "is_synthetic",
            F.when(F.col("is_synthetic").cast("string").isin("true", "True", "1"), True)
             .otherwise(False)
        )

        # Add processing timestamp
        .withColumn("processed_at", F.current_timestamp())

        # Select Silver columns only
        .select(
            "job_id", "title", "company", "city", "skills_array", "seniority",
            "salary_min", "salary_max", "currency", "posted_date", "scraped_at",
            "experience_years_min", "experience_years_max",
            "source_name", "is_synthetic", "processed_at",
        )
    )

    # ── Deduplicate ──────────────────────────────────────────────────────────
    # Keep the most recently scraped version of each job_id
    window = (
        Window
        .partitionBy("job_id")
        .orderBy(F.col("scraped_at").desc())
    )
    deduped = (
        transformed
        .withColumn("_rank", F.row_number().over(window))
        .filter(F.col("_rank") == 1)
        .drop("_rank")
    )

    # ── Separate valid vs quarantine records ─────────────────────────────────
    valid_mask = (
        F.col("job_id").isNotNull()
        & F.col("title").isNotNull()
        & F.col("company").isNotNull()
        & F.col("posted_date").isNotNull()
        & (F.col("posted_date") <= F.current_date())
        & (F.size(F.col("skills_array")) > 0)
    )

    silver_df = deduped.filter(valid_mask)
    quarantine_df = (
        deduped
        .filter(~valid_mask)
        .withColumn("quarantine_reason",
            F.when(F.col("job_id").isNull(), "null_job_id")
             .when(F.col("title").isNull(), "null_title")
             .when(F.col("company").isNull(), "null_company")
             .when(F.col("posted_date").isNull(), "null_posted_date")
             .when(F.col("posted_date") > F.current_date(), "future_posted_date")
             .when(F.size(F.col("skills_array")) == 0, "empty_skills")
             .otherwise("unknown")
        )
        .withColumn("quarantined_at", F.current_timestamp())
    )

    return silver_df, quarantine_df


def write_silver(silver_df: DataFrame, quarantine_df: DataFrame) -> dict[str, int]:
    """Write Silver and quarantine DataFrames to Parquet storage."""
    Path(SILVER_PATH).mkdir(parents=True, exist_ok=True)
    Path(QUARANTINE_PATH).mkdir(parents=True, exist_ok=True)

    silver_count = silver_df.count()
    quarantine_count = quarantine_df.count()

    (
        silver_df.write
        .mode("overwrite")
        .partitionBy("posted_date")
        .parquet(SILVER_PATH)
    )

    if quarantine_count > 0:
        (
            quarantine_df.write
            .mode("append")
            .parquet(QUARANTINE_PATH)
        )

    return {"silver": silver_count, "quarantine": quarantine_count}


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Silver Layer Transformation")
    parser.add_argument("--from-date", type=str, default=None,
                        help="Only process records from this date (YYYY-MM-DD)")
    args = parser.parse_args()

    spark = get_spark()
    spark.sparkContext.setLogLevel("WARN")

    print("🔄 Running Silver transformation…")
    silver_df, quarantine_df = transform_bronze_to_silver(spark, from_date=args.from_date)
    stats = write_silver(silver_df, quarantine_df)

    print(f"✅ Silver transformation complete")
    print(f"   Silver records:     {stats['silver']}")
    print(f"   Quarantine records: {stats['quarantine']}")

    silver_df.printSchema()
    silver_df.show(5, truncate=False)
