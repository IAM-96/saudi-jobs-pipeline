"""
gold_aggregate.py – Gold Layer (Aggregated Analytics Tables)
=============================================================
Gold = business-ready, aggregated, analysis-optimized tables.
These are the tables Power BI / Tableau / SQL analysts query directly.

Gold tables built:
  1. gold_skills_demand      – skill frequency + week-over-week trend
  2. gold_city_demand        – job count + avg salary per city
  3. gold_seniority_distribution – seniority breakdown + top skills
  4. gold_company_activity   – company posting frequency + avg experience

All tables are exported as both Parquet and CSV.

Usage:
    python medallion/gold_aggregate.py
    python medallion/gold_aggregate.py --table skills_demand
"""

from __future__ import annotations

import os
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import FloatType, IntegerType, StringType

# ── Config ────────────────────────────────────────────────────────────────────
SILVER_PATH: str = os.getenv("SILVER_PATH", "data/silver/jobs")
GOLD_PATH:   str = os.getenv("GOLD_PATH",   "data/gold")

GOLD_TABLES = {
    "skills_demand":         f"{GOLD_PATH}/skills_demand",
    "city_demand":           f"{GOLD_PATH}/city_demand",
    "seniority_distribution": f"{GOLD_PATH}/seniority_distribution",
    "company_activity":      f"{GOLD_PATH}/company_activity",
}


def get_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("SaudiJobs_GoldAggregate")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )


# ── Gold Table 1: skills_demand ───────────────────────────────────────────────

def build_gold_skills_demand(silver_df: DataFrame) -> DataFrame:
    """
    gold_skills_demand schema:
      skill_name | total_count | pct_of_total | this_week_count
      | last_week_count | wow_change_pct | rank

    Logic:
      - Explode the skills_array (one row per skill per job)
      - Count total occurrences per skill
      - Compare this week vs last week for trend
    """
    # Explode: turn ["Python", "SQL", "Spark"] into 3 separate rows
    exploded = silver_df.select(
        F.explode(F.col("skills_array")).alias("skill_name"),
        "posted_date",
    ).filter(F.col("skill_name").isNotNull())

    # Total count across all time
    total_jobs = silver_df.count()
    skill_counts = (
        exploded
        .groupBy("skill_name")
        .agg(F.count("*").alias("total_count"))
        .withColumn("pct_of_total",
            F.round(F.col("total_count") / total_jobs * 100, 2)
        )
    )

    # This week vs last week
    today = F.current_date()
    this_week = exploded.filter(
        F.col("posted_date") >= F.date_sub(today, 7)
    ).groupBy("skill_name").agg(F.count("*").alias("this_week_count"))

    last_week = exploded.filter(
        (F.col("posted_date") >= F.date_sub(today, 14))
        & (F.col("posted_date") < F.date_sub(today, 7))
    ).groupBy("skill_name").agg(F.count("*").alias("last_week_count"))

    # Join everything together
    result = (
        skill_counts
        .join(this_week, on="skill_name", how="left")
        .join(last_week, on="skill_name", how="left")
        .fillna(0, subset=["this_week_count", "last_week_count"])
        .withColumn(
            "wow_change_pct",
            F.when(
                F.col("last_week_count") > 0,
                F.round(
                    (F.col("this_week_count") - F.col("last_week_count"))
                    / F.col("last_week_count") * 100, 2
                )
            ).otherwise(F.lit(None).cast(FloatType()))
        )
        .withColumn(
            "rank",
            F.row_number().over(Window.orderBy(F.col("total_count").desc()))
        )
        .orderBy("rank")
    )

    return result


# ── Gold Table 2: city_demand ─────────────────────────────────────────────────

def build_gold_city_demand(silver_df: DataFrame) -> DataFrame:
    """
    gold_city_demand schema:
      city | job_count | pct_of_total | avg_salary_min | avg_salary_max
      | median_salary | top_company

    Logic:
      - Group by city
      - Count jobs and compute salary stats
      - Find the most frequent hiring company per city
    """
    total_jobs = silver_df.count()

    # Basic city aggregation
    city_agg = (
        silver_df
        .groupBy("city")
        .agg(
            F.count("*").alias("job_count"),
            F.round(F.avg("salary_min"), 2).alias("avg_salary_min"),
            F.round(F.avg("salary_max"), 2).alias("avg_salary_max"),
            F.round(F.percentile_approx("salary_min", 0.5), 2).alias("median_salary_min"),
        )
        .withColumn("pct_of_total",
            F.round(F.col("job_count") / total_jobs * 100, 2)
        )
    )

    # Top company per city (company that posted the most jobs in each city)
    company_rank_window = (
        Window
        .partitionBy("city")
        .orderBy(F.col("company_count").desc())
    )
    top_company = (
        silver_df
        .groupBy("city", "company")
        .agg(F.count("*").alias("company_count"))
        .withColumn("_rank", F.row_number().over(company_rank_window))
        .filter(F.col("_rank") == 1)
        .select("city", F.col("company").alias("top_hiring_company"))
    )

    result = (
        city_agg
        .join(top_company, on="city", how="left")
        .orderBy(F.col("job_count").desc())
    )

    return result


# ── Gold Table 3: seniority_distribution ─────────────────────────────────────

def build_gold_seniority_distribution(silver_df: DataFrame) -> DataFrame:
    """
    gold_seniority_distribution schema:
      seniority | job_count | pct_of_total | avg_salary_min | avg_salary_max
      | avg_experience_years | top_skills

    Logic:
      - Group by seniority level
      - Compute salary and experience averages
      - Find top 5 skills per seniority level
    """
    total_jobs = silver_df.count()

    # Base aggregation
    seniority_agg = (
        silver_df
        .groupBy("seniority")
        .agg(
            F.count("*").alias("job_count"),
            F.round(F.avg("salary_min"), 2).alias("avg_salary_min"),
            F.round(F.avg("salary_max"), 2).alias("avg_salary_max"),
            F.round(F.avg("experience_years_min"), 1).alias("avg_exp_min"),
            F.round(F.avg("experience_years_max"), 1).alias("avg_exp_max"),
        )
        .withColumn("pct_of_total",
            F.round(F.col("job_count") / total_jobs * 100, 2)
        )
    )

    # Top 5 skills per seniority level
    skill_window = (
        Window
        .partitionBy("seniority")
        .orderBy(F.col("skill_count").desc())
    )
    top_skills = (
        silver_df
        .select("seniority", F.explode("skills_array").alias("skill"))
        .groupBy("seniority", "skill")
        .agg(F.count("*").alias("skill_count"))
        .withColumn("_rank", F.row_number().over(skill_window))
        .filter(F.col("_rank") <= 5)
        .groupBy("seniority")
        .agg(F.collect_list("skill").alias("top_skills"))
    )

    result = (
        seniority_agg
        .join(top_skills, on="seniority", how="left")
        .orderBy(
            F.when(F.col("seniority") == "Junior",       1)
             .when(F.col("seniority") == "Mid",           2)
             .when(F.col("seniority") == "Senior",        3)
             .when(F.col("seniority") == "Lead/Manager",  4)
             .otherwise(5)
        )
    )

    return result


# ── Gold Table 4: company_activity ───────────────────────────────────────────

def build_gold_company_activity(silver_df: DataFrame) -> DataFrame:
    """
    gold_company_activity schema:
      company | posting_count | pct_of_total | avg_exp_required
      | most_hired_seniority | top_skills | cities_hiring_in

    Logic:
      - Group by company
      - Count postings, average experience, most common seniority
      - Aggregate cities and skills
    """
    total_jobs = silver_df.count()

    # Base company aggregation
    company_agg = (
        silver_df
        .groupBy("company")
        .agg(
            F.count("*").alias("posting_count"),
            F.round(F.avg("experience_years_min"), 1).alias("avg_exp_min_required"),
            F.round(F.avg("salary_min"), 2).alias("avg_salary_min"),
            F.collect_set("city").alias("cities_hiring_in"),
        )
        .withColumn("pct_of_total",
            F.round(F.col("posting_count") / total_jobs * 100, 2)
        )
    )

    # Most common seniority per company
    seniority_window = (
        Window.partitionBy("company").orderBy(F.col("seniority_count").desc())
    )
    top_seniority = (
        silver_df
        .groupBy("company", "seniority")
        .agg(F.count("*").alias("seniority_count"))
        .withColumn("_rank", F.row_number().over(seniority_window))
        .filter(F.col("_rank") == 1)
        .select("company", F.col("seniority").alias("most_hired_seniority"))
    )

    # Top 3 skills per company
    skill_window = Window.partitionBy("company").orderBy(F.col("sk_count").desc())
    top_skills = (
        silver_df
        .select("company", F.explode("skills_array").alias("skill"))
        .groupBy("company", "skill")
        .agg(F.count("*").alias("sk_count"))
        .withColumn("_rank", F.row_number().over(skill_window))
        .filter(F.col("_rank") <= 3)
        .groupBy("company")
        .agg(F.collect_list("skill").alias("top_skills"))
    )

    result = (
        company_agg
        .join(top_seniority, on="company", how="left")
        .join(top_skills, on="company", how="left")
        .orderBy(F.col("posting_count").desc())
    )

    return result


# ── Writer ────────────────────────────────────────────────────────────────────

def write_gold_table(df: DataFrame, name: str, path: str) -> int:
    """Write a Gold table as Parquet + CSV."""
    parquet_path = f"{path}/parquet"
    csv_path = f"{path}/csv"
    Path(parquet_path).mkdir(parents=True, exist_ok=True)
    Path(csv_path).mkdir(parents=True, exist_ok=True)

    count = df.count()

    df.write.mode("overwrite").parquet(parquet_path)

    # Convert array columns to strings for CSV
    csv_df = df
    for c in df.dtypes:
        if "array" in c[1]:
            csv_df = csv_df.withColumn(c[0], F.concat_ws("|", F.col(c[0])))

    (
        csv_df.coalesce(1)      # single CSV file for easy download
        .write.mode("overwrite")
        .option("header", "true")
        .option("encoding", "UTF-8")
        .csv(csv_path)
    )

    print(f"  ✅ {name}: {count} rows → {path}")
    return count


# ── Main ──────────────────────────────────────────────────────────────────────

def build_all_gold_tables(spark: SparkSession) -> dict[str, int]:
    """Build all four Gold tables from Silver layer."""
    print("🔄 Loading Silver layer…")
    silver_df = spark.read.parquet(SILVER_PATH).cache()
    total = silver_df.count()
    print(f"   Silver records loaded: {total}\n")

    stats: dict[str, int] = {}

    print("📊 Building Gold tables:")
    stats["skills_demand"] = write_gold_table(
        build_gold_skills_demand(silver_df),
        "gold_skills_demand",
        GOLD_TABLES["skills_demand"],
    )
    stats["city_demand"] = write_gold_table(
        build_gold_city_demand(silver_df),
        "gold_city_demand",
        GOLD_TABLES["city_demand"],
    )
    stats["seniority_distribution"] = write_gold_table(
        build_gold_seniority_distribution(silver_df),
        "gold_seniority_distribution",
        GOLD_TABLES["seniority_distribution"],
    )
    stats["company_activity"] = write_gold_table(
        build_gold_company_activity(silver_df),
        "gold_company_activity",
        GOLD_TABLES["company_activity"],
    )

    silver_df.unpersist()
    return stats


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Gold Layer Aggregation")
    parser.add_argument("--table", type=str, default="all",
                        choices=["all", "skills_demand", "city_demand",
                                 "seniority_distribution", "company_activity"],
                        help="Which Gold table to build (default: all)")
    args = parser.parse_args()

    spark = get_spark()
    spark.sparkContext.setLogLevel("WARN")

    if args.table == "all":
        results = build_all_gold_tables(spark)
        print(f"\n✅ All Gold tables built: {results}")
    else:
        silver_df = spark.read.parquet(SILVER_PATH)
        builders = {
            "skills_demand":          build_gold_skills_demand,
            "city_demand":            build_gold_city_demand,
            "seniority_distribution": build_gold_seniority_distribution,
            "company_activity":       build_gold_company_activity,
        }
        df = builders[args.table](silver_df)
        write_gold_table(df, args.table, GOLD_TABLES[args.table])
        df.show(20, truncate=False)
