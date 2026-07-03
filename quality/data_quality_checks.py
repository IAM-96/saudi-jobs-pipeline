"""
data_quality_checks.py – Data Quality Framework (Silver Layer)
==============================================================
Runs validation checks on Silver layer data and routes failed
records to a quarantine table with a human-readable failure reason.

Checks implemented:
  ✅ not_null:    job_id, title, company, posted_date
  ✅ valid_city:  city must be a known Saudi Arabia location
  ✅ skills_min:  skills_array must contain at least 1 item
  ✅ date_range:  posted_date must not be in the future
  ✅ salary:      if present, salary_min <= salary_max
  ✅ experience:  experience_min <= experience_max

Design: custom check framework (no Great Expectations dependency required).
Each check is a pure function: (DataFrame) → (passed_df, failed_df, stats).

Usage:
    python quality/data_quality_checks.py
    python quality/data_quality_checks.py --strict   # fail on any error
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, TimestampType

# ── Config ────────────────────────────────────────────────────────────────────
SILVER_PATH:     str = os.getenv("SILVER_PATH",     "data/silver/jobs")
QUARANTINE_PATH: str = os.getenv("QUARANTINE_PATH", "data/quarantine/jobs")
DQ_REPORT_PATH:  str = os.getenv("DQ_REPORT_PATH",  "data/quality/reports")

VALID_SAUDI_CITIES: frozenset[str] = frozenset({
    "Riyadh", "Jeddah", "Dammam", "Khobar", "Mecca", "Medina",
    "Abha", "Tabuk", "Najran", "Hail", "Qassim", "Buraidah",
    "Jubail", "Yanbu", "Taif", "Saudi Arabia", "Remote (Saudi Arabia)",
    "Unknown",     # allowed but flagged separately in metrics
})


# ── Check result container ────────────────────────────────────────────────────

@dataclass
class CheckResult:
    """Holds the outcome of a single data quality check."""
    check_name:    str
    passed_count:  int
    failed_count:  int
    pass_rate_pct: float
    status:        str        # "PASS" | "WARN" | "FAIL"
    threshold:     float      # minimum acceptable pass rate (0–100)
    details:       dict = field(default_factory=dict)

    @property
    def is_critical(self) -> bool:
        """Returns True if pass rate dropped below threshold."""
        return self.pass_rate_pct < self.threshold


@dataclass
class QualityReport:
    """Aggregated result from all checks."""
    checks: list[CheckResult] = field(default_factory=list)

    @property
    def overall_pass_rate(self) -> float:
        if not self.checks:
            return 100.0
        return sum(c.pass_rate_pct for c in self.checks) / len(self.checks)

    @property
    def critical_failures(self) -> list[CheckResult]:
        return [c for c in self.checks if c.is_critical]

    def print_summary(self) -> None:
        print("\n" + "=" * 60)
        print("  DATA QUALITY REPORT – Saudi Jobs Silver Layer")
        print("=" * 60)
        for check in self.checks:
            icon = "✅" if not check.is_critical else "❌"
            print(
                f"  {icon}  {check.check_name:<30} "
                f"{check.pass_rate_pct:>6.1f}%  [{check.status}]  "
                f"failed={check.failed_count:,}"
            )
        print("-" * 60)
        print(f"  Overall pass rate: {self.overall_pass_rate:.1f}%")
        if self.critical_failures:
            print(f"  ⚠️  {len(self.critical_failures)} critical check(s) failed!")
        print("=" * 60 + "\n")


# ── Individual quality checks ─────────────────────────────────────────────────


def check_not_null(df: DataFrame, col_name: str,
                   threshold: float = 100.0) -> tuple[DataFrame, DataFrame, CheckResult]:
    """
    Ensure a column has no null values.
    threshold=100.0 means we expect 100% non-null (any null = FAIL).
    """
    total = df.count()
    null_mask = F.col(col_name).isNull()
    failed_df = df.filter(null_mask).withColumn(
        "dq_failure_reason", F.lit(f"null_value_in_{col_name}")
    )
    passed_df = df.filter(~null_mask)
    failed_count = failed_df.count()
    passed_count = total - failed_count
    pass_rate = (passed_count / total * 100) if total > 0 else 100.0

    result = CheckResult(
        check_name=f"not_null.{col_name}",
        passed_count=passed_count,
        failed_count=failed_count,
        pass_rate_pct=round(pass_rate, 2),
        status="PASS" if pass_rate >= threshold else "FAIL",
        threshold=threshold,
    )
    return passed_df, failed_df, result


def check_valid_city(df: DataFrame,
                     threshold: float = 95.0) -> tuple[DataFrame, DataFrame, CheckResult]:
    """
    Ensure city is a known Saudi Arabia location.
    We allow 5% unrecognised cities (e.g., new areas or typos) before alerting.
    """
    valid_cities_list = list(VALID_SAUDI_CITIES)
    total = df.count()

    invalid_mask = ~F.col("city").isin(valid_cities_list)
    failed_df = df.filter(invalid_mask).withColumn(
        "dq_failure_reason",
        F.concat(F.lit("invalid_city: "), F.col("city"))
    )
    passed_df = df.filter(~invalid_mask)

    failed_count = failed_df.count()
    passed_count = total - failed_count
    pass_rate = (passed_count / total * 100) if total > 0 else 100.0

    result = CheckResult(
        check_name="valid_city",
        passed_count=passed_count,
        failed_count=failed_count,
        pass_rate_pct=round(pass_rate, 2),
        status="PASS" if pass_rate >= threshold else "WARN",
        threshold=threshold,
        details={"valid_cities_count": len(valid_cities_list)},
    )
    return passed_df, failed_df, result


def check_skills_not_empty(df: DataFrame,
                            threshold: float = 90.0) -> tuple[DataFrame, DataFrame, CheckResult]:
    """skills_array must contain at least 1 skill."""
    total = df.count()
    empty_mask = (F.col("skills_array").isNull()) | (F.size(F.col("skills_array")) == 0)

    failed_df = df.filter(empty_mask).withColumn(
        "dq_failure_reason", F.lit("empty_skills_array")
    )
    passed_df = df.filter(~empty_mask)

    failed_count = failed_df.count()
    passed_count = total - failed_count
    pass_rate = (passed_count / total * 100) if total > 0 else 100.0

    result = CheckResult(
        check_name="skills_not_empty",
        passed_count=passed_count,
        failed_count=failed_count,
        pass_rate_pct=round(pass_rate, 2),
        status="PASS" if pass_rate >= threshold else "FAIL",
        threshold=threshold,
    )
    return passed_df, failed_df, result


def check_no_future_dates(df: DataFrame,
                           threshold: float = 100.0) -> tuple[DataFrame, DataFrame, CheckResult]:
    """posted_date must not be in the future (clock skew tolerance: 1 day)."""
    total = df.count()
    future_mask = F.col("posted_date") > F.date_add(F.current_date(), 1)

    failed_df = df.filter(future_mask).withColumn(
        "dq_failure_reason",
        F.concat(F.lit("future_posted_date: "), F.col("posted_date").cast("string"))
    )
    passed_df = df.filter(~future_mask)

    failed_count = failed_df.count()
    passed_count = total - failed_count
    pass_rate = (passed_count / total * 100) if total > 0 else 100.0

    result = CheckResult(
        check_name="no_future_dates",
        passed_count=passed_count,
        failed_count=failed_count,
        pass_rate_pct=round(pass_rate, 2),
        status="PASS" if pass_rate >= threshold else "FAIL",
        threshold=threshold,
    )
    return passed_df, failed_df, result


def check_salary_range(df: DataFrame,
                        threshold: float = 95.0) -> tuple[DataFrame, DataFrame, CheckResult]:
    """When both salary values are present, salary_min must be <= salary_max."""
    total = df.count()
    both_present = F.col("salary_min").isNotNull() & F.col("salary_max").isNotNull()
    invalid_range = both_present & (F.col("salary_min") > F.col("salary_max"))

    failed_df = df.filter(invalid_range).withColumn(
        "dq_failure_reason",
        F.concat(
            F.lit("invalid_salary_range: min="),
            F.col("salary_min").cast("string"),
            F.lit(" max="),
            F.col("salary_max").cast("string"),
        )
    )
    passed_df = df.filter(~invalid_range)

    failed_count = failed_df.count()
    passed_count = total - failed_count
    pass_rate = (passed_count / total * 100) if total > 0 else 100.0

    result = CheckResult(
        check_name="salary_range_valid",
        passed_count=passed_count,
        failed_count=failed_count,
        pass_rate_pct=round(pass_rate, 2),
        status="PASS" if pass_rate >= threshold else "WARN",
        threshold=threshold,
    )
    return passed_df, failed_df, result


def check_experience_range(df: DataFrame,
                            threshold: float = 95.0) -> tuple[DataFrame, DataFrame, CheckResult]:
    """experience_years_min must be <= experience_years_max when both present."""
    total = df.count()
    both_present = (
        F.col("experience_years_min").isNotNull()
        & F.col("experience_years_max").isNotNull()
    )
    invalid = both_present & (F.col("experience_years_min") > F.col("experience_years_max"))

    failed_df = df.filter(invalid).withColumn(
        "dq_failure_reason",
        F.concat(
            F.lit("invalid_exp_range: min="),
            F.col("experience_years_min").cast("string"),
            F.lit(" max="),
            F.col("experience_years_max").cast("string"),
        )
    )
    passed_df = df.filter(~invalid)

    failed_count = failed_df.count()
    passed_count = total - failed_count
    pass_rate = (passed_count / total * 100) if total > 0 else 100.0

    result = CheckResult(
        check_name="experience_range_valid",
        passed_count=passed_count,
        failed_count=failed_count,
        pass_rate_pct=round(pass_rate, 2),
        status="PASS" if pass_rate >= threshold else "WARN",
        threshold=threshold,
    )
    return passed_df, failed_df, result


# ── Quarantine writer ─────────────────────────────────────────────────────────


def write_quarantine(failed_dfs: list[DataFrame]) -> int:
    """Union all failed DataFrames and append to quarantine table."""
    if not failed_dfs:
        return 0

    # All failed DFs need dq_failure_reason and quarantined_at
    enriched = []
    for df in failed_dfs:
        if "dq_failure_reason" not in df.columns:
            df = df.withColumn("dq_failure_reason", F.lit("unknown"))
        enriched.append(
            df.withColumn("quarantined_at", F.current_timestamp())
        )

    # Union all
    quarantine_df = enriched[0]
    for df in enriched[1:]:
        quarantine_df = quarantine_df.unionByName(df, allowMissingColumns=True)

    count = quarantine_df.count()
    if count > 0:
        Path(QUARANTINE_PATH).mkdir(parents=True, exist_ok=True)
        (
            quarantine_df
            .write
            .mode("append")
            .partitionBy("quarantined_at")
            .parquet(QUARANTINE_PATH)
        )
    return count


# ── Report writer ─────────────────────────────────────────────────────────────


def save_dq_report(report: QualityReport, spark: SparkSession) -> None:
    """Save DQ report as a JSON-like Parquet for dashboarding."""
    import json
    from datetime import datetime

    Path(DQ_REPORT_PATH).mkdir(parents=True, exist_ok=True)
    report_data = [
        {
            "check_name":    c.check_name,
            "passed_count":  c.passed_count,
            "failed_count":  c.failed_count,
            "pass_rate_pct": c.pass_rate_pct,
            "status":        c.status,
            "threshold":     c.threshold,
            "is_critical":   c.is_critical,
            "run_at":        datetime.utcnow().isoformat(),
        }
        for c in report.checks
    ]
    df = spark.createDataFrame(report_data)
    df.write.mode("append").parquet(DQ_REPORT_PATH)


# ── Main quality runner ───────────────────────────────────────────────────────


def run_quality_checks(spark: SparkSession,
                        strict: bool = False) -> QualityReport:
    """
    Run all quality checks on the Silver layer.

    Args:
        strict: if True, raise an exception on any critical failure.
    Returns:
        QualityReport with results from all checks.
    """
    print("🔍 Loading Silver layer for quality checks…")
    df = spark.read.parquet(SILVER_PATH)
    total = df.count()
    print(f"   Total records: {total:,}\n")

    report = QualityReport()
    all_failed_dfs: list[DataFrame] = []

    # ── Run each check ───────────────────────────────────────────────────────
    checks_to_run = [
        lambda d: check_not_null(d, "job_id",      threshold=100.0),
        lambda d: check_not_null(d, "title",       threshold=100.0),
        lambda d: check_not_null(d, "company",     threshold=100.0),
        lambda d: check_not_null(d, "posted_date", threshold=100.0),
        lambda d: check_valid_city(d,              threshold=95.0),
        lambda d: check_skills_not_empty(d,        threshold=90.0),
        lambda d: check_no_future_dates(d,         threshold=100.0),
        lambda d: check_salary_range(d,            threshold=95.0),
        lambda d: check_experience_range(d,        threshold=95.0),
    ]

    for check_fn in checks_to_run:
        _passed, _failed, result = check_fn(df)
        report.checks.append(result)
        if result.failed_count > 0:
            all_failed_dfs.append(_failed)

    # ── Write quarantine ─────────────────────────────────────────────────────
    quarantine_count = write_quarantine(all_failed_dfs)

    # ── Save report ──────────────────────────────────────────────────────────
    save_dq_report(report, spark)

    # ── Print summary ────────────────────────────────────────────────────────
    report.print_summary()
    print(f"  Quarantine records written: {quarantine_count:,}")
    print(f"  Report saved to: {DQ_REPORT_PATH}\n")

    if strict and report.critical_failures:
        raise ValueError(
            f"Data quality gate failed: "
            f"{len(report.critical_failures)} critical check(s) did not meet thresholds.\n"
            f"Checks: {[c.check_name for c in report.critical_failures]}"
        )

    return report


def get_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("SaudiJobs_DataQuality")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Data Quality Framework")
    parser.add_argument("--strict", action="store_true",
                        help="Raise exception if any critical check fails")
    args = parser.parse_args()

    spark = get_spark()
    spark.sparkContext.setLogLevel("WARN")

    run_quality_checks(spark, strict=args.strict)
