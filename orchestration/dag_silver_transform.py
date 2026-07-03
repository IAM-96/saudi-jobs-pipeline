"""
dag_silver_transform.py – Airflow DAG: Bronze → Silver Transformation
======================================================================
Triggered after `dag_scrape_and_ingest` completes successfully.
Reads the Bronze layer, applies transformations, runs quality checks,
and writes clean data to the Silver layer.

Schedule: Daily at 07:00 UTC (1 hour after ingestion DAG)
SLA:      Must complete within 90 minutes
"""

from __future__ import annotations

import logging
import os
import subprocess
import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.utils.dates import days_ago

log = logging.getLogger(__name__)

DEFAULT_ARGS = {
    "owner":             "data-engineering",
    "depends_on_past":   False,
    "email":             ["ibrahimabkar1996@gmail.com"],
    "email_on_failure":  True,
    "email_on_retry":    False,
    "retries":           1,
    "retry_delay":       timedelta(minutes=10),
    "execution_timeout": timedelta(minutes=60),
    "sla":               timedelta(minutes=90),
}

with DAG(
    dag_id="dag_silver_transform",
    description="Transform Bronze → Silver with data quality checks",
    schedule_interval="0 7 * * *",      # 07:00 UTC daily
    start_date=days_ago(1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["medallion", "silver", "quality"],
    doc_md="""
    ## Silver Transform DAG

    **Depends on:** `dag_scrape_and_ingest` (waits for it to finish)

    **Steps:**
    1. Wait for ingestion DAG to complete
    2. Run Silver transformation (normalize, deduplicate, type-cast)
    3. Run data quality checks
    4. Log quarantine stats
    5. Alert on critical quality failures
    """,
) as dag:

    # ── Task 1: Wait for ingestion DAG ────────────────────────────────────────
    t_wait_for_ingestion = ExternalTaskSensor(
        task_id="wait_for_ingestion_complete",
        external_dag_id="dag_scrape_and_ingest",
        external_task_id="ingestion_complete",
        allowed_states=["success"],
        failed_states=["failed", "skipped"],
        timeout=3600,               # wait up to 1 hour
        poke_interval=60,           # check every minute
        mode="reschedule",          # release worker while waiting
    )

    # ── Task 2: Bronze → Silver transform ─────────────────────────────────────
    def run_silver_transform(**context) -> dict:
        """Execute Silver layer transformation using PySpark."""
        from pyspark.sql import SparkSession

        # Determine which date partition to process
        execution_date = context["ds"]   # Airflow's execution date (YYYY-MM-DD)
        log.info(f"Running Silver transform for date: {execution_date}")

        spark = SparkSession.builder.appName("AirflowSilverTransform").getOrCreate()

        sys.path.insert(0, "/opt/airflow/dags/../")
        from medallion.silver_transform import transform_bronze_to_silver, write_silver

        silver_df, quarantine_df = transform_bronze_to_silver(
            spark, from_date=execution_date
        )
        stats = write_silver(silver_df, quarantine_df)

        context["ti"].xcom_push(key="silver_stats", value=stats)
        log.info(f"Silver transform complete: {stats}")
        spark.stop()
        return stats

    t_silver = PythonOperator(
        task_id="run_silver_transform",
        python_callable=run_silver_transform,
    )

    # ── Task 3: Data quality checks ───────────────────────────────────────────
    def run_dq_checks(**context) -> dict:
        """Run all data quality checks on the newly written Silver layer."""
        from pyspark.sql import SparkSession

        log.info("Starting data quality checks on Silver layer…")
        spark = SparkSession.builder.appName("AirflowDQChecks").getOrCreate()

        sys.path.insert(0, "/opt/airflow/dags/../")
        from quality.data_quality_checks import run_quality_checks

        # strict=False: log failures but don't kill the DAG
        # The Gold DAG will still run – quarantined records are excluded automatically
        report = run_quality_checks(spark, strict=False)

        dq_summary = {
            "overall_pass_rate": report.overall_pass_rate,
            "critical_failures":  [c.check_name for c in report.critical_failures],
            "total_checks":       len(report.checks),
            "checks_passed":      sum(1 for c in report.checks if not c.is_critical),
        }

        context["ti"].xcom_push(key="dq_summary", value=dq_summary)
        log.info(f"DQ summary: {dq_summary}")
        spark.stop()

        # Raise warning (soft fail) if quality is below 80%
        if report.overall_pass_rate < 80.0:
            raise ValueError(
                f"Data quality below acceptable threshold! "
                f"Overall pass rate: {report.overall_pass_rate:.1f}% "
                f"(minimum: 80%). Critical checks: {dq_summary['critical_failures']}"
            )

        return dq_summary

    t_dq = PythonOperator(
        task_id="run_data_quality_checks",
        python_callable=run_dq_checks,
    )

    # ── Task 4: Log quarantine stats ──────────────────────────────────────────
    def log_quarantine_stats(**context) -> None:
        """Log quarantine stats for monitoring dashboards."""
        silver_stats = context["ti"].xcom_pull(task_ids="run_silver_transform", key="silver_stats")
        dq_summary   = context["ti"].xcom_pull(task_ids="run_data_quality_checks", key="dq_summary")

        quarantine_count = silver_stats.get("quarantine", 0) if silver_stats else 0
        silver_count     = silver_stats.get("silver", 0)     if silver_stats else 0
        pass_rate        = dq_summary.get("overall_pass_rate", 0) if dq_summary else 0

        log.info("=" * 50)
        log.info("  SILVER LAYER SUMMARY")
        log.info(f"  Silver records:     {silver_count:,}")
        log.info(f"  Quarantine records: {quarantine_count:,}")
        log.info(f"  DQ overall rate:    {pass_rate:.1f}%")
        log.info("=" * 50)

        # In production, you'd push these metrics to Prometheus / DataDog
        # For now, we just log them

    t_log_stats = PythonOperator(
        task_id="log_quarantine_stats",
        python_callable=log_quarantine_stats,
        trigger_rule="all_done",    # run even if DQ check has a warning
    )

    t_done = EmptyOperator(task_id="silver_complete", trigger_rule="all_done")

    # ── DAG dependencies ──────────────────────────────────────────────────────
    t_wait_for_ingestion >> t_silver >> t_dq >> t_log_stats >> t_done
