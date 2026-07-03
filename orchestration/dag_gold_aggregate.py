"""
dag_gold_aggregate.py – Airflow DAG: Silver → Gold Aggregation
==============================================================
Final DAG in the pipeline. Triggered after Silver is complete.
Builds all four Gold analytical tables and exports them as CSV + Parquet.

Schedule: Daily at 09:00 UTC (2 hours after Silver DAG)
SLA:      Must complete within 1 hour
"""

from __future__ import annotations

import logging
import os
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
    "execution_timeout": timedelta(minutes=45),
    "sla":               timedelta(hours=1),
}

with DAG(
    dag_id="dag_gold_aggregate",
    description="Build Gold analytical tables from Silver layer",
    schedule_interval="0 9 * * *",    # 09:00 UTC daily
    start_date=days_ago(1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["medallion", "gold", "analytics"],
    doc_md="""
    ## Gold Aggregate DAG

    **Depends on:** `dag_silver_transform` (waits for Silver to finish)

    **Output tables:**
    | Table | Description |
    |---|---|
    | `gold_skills_demand` | Skill frequency + week-over-week trend |
    | `gold_city_demand` | Job count + avg salary per city |
    | `gold_seniority_distribution` | Seniority breakdown + top skills |
    | `gold_company_activity` | Company posting frequency + avg exp |

    **Consumers:** Power BI, Tableau, SQL analysts, API layer
    """,
) as dag:

    # ── Task 1: Wait for Silver DAG ───────────────────────────────────────────
    t_wait_for_silver = ExternalTaskSensor(
        task_id="wait_for_silver_complete",
        external_dag_id="dag_silver_transform",
        external_task_id="silver_complete",
        allowed_states=["success"],
        failed_states=["failed"],
        timeout=7200,           # wait up to 2 hours
        poke_interval=60,
        mode="reschedule",
    )

    # ── Task 2: Build Gold tables ─────────────────────────────────────────────
    def build_gold_tables(**context) -> dict:
        """Build all four Gold aggregation tables from Silver layer."""
        from pyspark.sql import SparkSession

        log.info("Starting Gold table aggregation…")
        spark = SparkSession.builder.appName("AirflowGoldAggregate").getOrCreate()

        sys.path.insert(0, "/opt/airflow/dags/../")
        from medallion.gold_aggregate import build_all_gold_tables

        stats = build_all_gold_tables(spark)
        context["ti"].xcom_push(key="gold_stats", value=stats)
        log.info(f"Gold tables built: {stats}")
        spark.stop()
        return stats

    t_gold = PythonOperator(
        task_id="build_gold_tables",
        python_callable=build_gold_tables,
    )

    # ── Task 3: Validate Gold outputs ─────────────────────────────────────────
    def validate_gold_tables(**context) -> None:
        """
        Quick sanity check on Gold table outputs.
        Raises ValueError if any table is empty (likely a pipeline error).
        """
        stats = context["ti"].xcom_pull(task_ids="build_gold_tables", key="gold_stats")
        if not stats:
            raise ValueError("Gold stats XCom is empty — Gold task may have failed silently")

        empty_tables = [name for name, count in stats.items() if count == 0]
        if empty_tables:
            raise ValueError(
                f"Gold tables are empty: {empty_tables}. "
                f"This suggests Silver layer has no data. Check upstream DAGs."
            )

        total_gold_rows = sum(stats.values())
        log.info(f"✅ Gold validation passed — total rows: {total_gold_rows:,}")
        for table, count in stats.items():
            log.info(f"   {table}: {count:,} rows")

    t_validate = PythonOperator(
        task_id="validate_gold_tables",
        python_callable=validate_gold_tables,
    )

    # ── Task 4: Export CSV snapshots ──────────────────────────────────────────
    def export_csv_snapshots(**context) -> None:
        """
        Copy the latest CSV exports to a dated snapshot folder.
        This makes it easy to share weekly snapshots with business stakeholders.
        """
        import shutil
        from pathlib import Path

        gold_path = os.getenv("GOLD_PATH", "data/gold")
        execution_date = context["ds"]
        snapshot_root = f"data/snapshots/{execution_date}"

        tables = ["skills_demand", "city_demand", "seniority_distribution", "company_activity"]
        for table in tables:
            src = Path(f"{gold_path}/{table}/csv")
            dst = Path(f"{snapshot_root}/{table}")
            if src.exists():
                shutil.copytree(src, dst, dirs_exist_ok=True)
                log.info(f"Snapshot created: {dst}")

        log.info(f"✅ CSV snapshots exported to: {snapshot_root}")

    t_export_csv = PythonOperator(
        task_id="export_csv_snapshots",
        python_callable=export_csv_snapshots,
    )

    # ── Task 5: Pipeline summary ──────────────────────────────────────────────
    def log_pipeline_summary(**context) -> None:
        """Log end-to-end pipeline summary for the daily run."""
        gold_stats = context["ti"].xcom_pull(task_ids="build_gold_tables", key="gold_stats")
        execution_date = context["ds"]

        log.info("=" * 60)
        log.info("  DAILY PIPELINE SUMMARY")
        log.info(f"  Date:              {execution_date}")
        log.info(f"  Gold tables built: {len(gold_stats) if gold_stats else 0}")
        if gold_stats:
            for table, count in gold_stats.items():
                log.info(f"    {table}: {count:,} rows")
        log.info("  Status: ✅ COMPLETE")
        log.info("=" * 60)

    t_summary = PythonOperator(
        task_id="log_pipeline_summary",
        python_callable=log_pipeline_summary,
        trigger_rule="all_done",
    )

    t_done = EmptyOperator(task_id="pipeline_complete")

    # ── DAG dependencies ──────────────────────────────────────────────────────
    t_wait_for_silver >> t_gold >> t_validate >> t_export_csv >> t_summary >> t_done
