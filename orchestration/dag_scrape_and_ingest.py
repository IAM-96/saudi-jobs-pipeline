"""
dag_scrape_and_ingest.py – Airflow DAG: Scrape & Publish to Kafka
=================================================================
Triggers the scraper and publishes job postings to Kafka topic `saudi-jobs-raw`.

Schedule: Daily at 06:00 UTC (09:00 Riyadh time, AST = UTC+3)
SLA:      Must complete within 1 hour of start

DAG tasks:
  1. check_kafka_health      – verify Kafka broker is reachable
  2. scrape_jobs             – run the scraper (live or synthetic)
  3. publish_to_kafka        – push records to saudi-jobs-raw
  4. validate_publish_stats  – ensure ≥ 1 record was published
  5. notify_on_failure       – send alert on any task failure
"""

from __future__ import annotations

import json
import logging
import os
import subprocess
import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.utils.dates import days_ago
from airflow.utils.email import send_email

log = logging.getLogger(__name__)

# ── Default args (applied to every task unless overridden) ───────────────────
DEFAULT_ARGS = {
    "owner":             "data-engineering",
    "depends_on_past":   False,           # don't wait for yesterday's run
    "email":             ["ibrahimabkar1996@gmail.com"],
    "email_on_failure":  True,
    "email_on_retry":    False,
    "retries":           2,
    "retry_delay":       timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=45),
    "sla":               timedelta(hours=1),
}

# ── DAG definition ────────────────────────────────────────────────────────────
with DAG(
    dag_id="dag_scrape_and_ingest",
    description="Scrape Saudi job postings and publish to Kafka",
    schedule_interval="0 6 * * *",          # daily at 06:00 UTC
    start_date=days_ago(1),
    catchup=False,
    max_active_runs=1,                       # only one run at a time
    default_args=DEFAULT_ARGS,
    tags=["ingestion", "kafka", "scraping"],
    doc_md="""
    ## Scrape & Ingest DAG

    **Purpose:** Collect Data Engineering job postings for Saudi Arabia
    and publish them to Kafka for downstream processing.

    **Sources:**
    - LinkedIn (live scraping, may be blocked)
    - Synthetic data generator (fallback)

    **Output:** Messages in Kafka topic `saudi-jobs-raw`

    **SLA:** Must complete within 1 hour of scheduled start.
    """,
) as dag:

    # ── Task 1: Health check ──────────────────────────────────────────────────
    def check_kafka_health(**context) -> str:
        """
        Verify Kafka broker is reachable before starting.
        Returns 'kafka_healthy' or 'kafka_unhealthy' for branching.
        """
        from confluent_kafka.admin import AdminClient

        bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
        try:
            admin = AdminClient({"bootstrap.servers": bootstrap_servers})
            metadata = admin.list_topics(timeout=10)
            topic_list = list(metadata.topics.keys())
            log.info(f"Kafka healthy. Topics: {topic_list}")
            context["ti"].xcom_push(key="kafka_topics", value=topic_list)
            return "kafka_healthy"
        except Exception as exc:
            log.error(f"Kafka health check failed: {exc}")
            return "kafka_unhealthy"

    t_kafka_health = BranchPythonOperator(
        task_id="check_kafka_health",
        python_callable=check_kafka_health,
    )

    t_kafka_ok = EmptyOperator(task_id="kafka_healthy")
    t_kafka_fail = EmptyOperator(task_id="kafka_unhealthy")

    # ── Task 2: Scrape ────────────────────────────────────────────────────────
    def run_scraper(**context) -> dict:
        """
        Execute the job scraper.
        Returns scraping stats pushed to XCom for downstream tasks.
        """
        # Import here to avoid Airflow serialisation issues
        sys.path.insert(0, "/opt/airflow/dags/../")
        from scraper.scraper import scrape_jobs

        synthetic_count = int(Variable.get("synthetic_job_count", default_var=100))
        use_synthetic = Variable.get("use_synthetic_data", default_var="true").lower() == "true"

        log.info(f"Scraping jobs (synthetic={use_synthetic}, count={synthetic_count})")
        jobs = scrape_jobs(use_synthetic=use_synthetic, synthetic_count=synthetic_count)

        stats = {
            "total_scraped": len(jobs),
            "synthetic_count": sum(1 for j in jobs if j.is_synthetic),
            "live_count": sum(1 for j in jobs if not j.is_synthetic),
            "unique_companies": len({j.company for j in jobs}),
            "unique_cities": len({j.location for j in jobs}),
            "run_date": datetime.utcnow().isoformat(),
        }

        # Push jobs as JSON to XCom (Airflow's inter-task communication store)
        jobs_json = [json.loads(j.to_json()) for j in jobs]
        context["ti"].xcom_push(key="scraped_jobs", value=jobs_json)
        context["ti"].xcom_push(key="scrape_stats", value=stats)

        log.info(f"Scraping complete: {stats}")
        return stats

    t_scrape = PythonOperator(
        task_id="scrape_jobs",
        python_callable=run_scraper,
        trigger_rule="all_success",
    )

    # ── Task 3: Publish to Kafka ──────────────────────────────────────────────
    def publish_to_kafka(**context) -> dict:
        """Pull scraped jobs from XCom and publish to Kafka."""
        sys.path.insert(0, "/opt/airflow/dags/../")
        from scraper.kafka_producer import JobKafkaProducer
        from scraper.scraper import JobPosting

        jobs_json = context["ti"].xcom_pull(task_ids="scrape_jobs", key="scraped_jobs")
        if not jobs_json:
            raise ValueError("No jobs received from scrape_jobs task")

        log.info(f"Publishing {len(jobs_json)} jobs to Kafka…")
        jobs = [JobPosting(**j) for j in jobs_json]

        with JobKafkaProducer() as producer:
            stats = producer.publish_batch(jobs)

        context["ti"].xcom_push(key="publish_stats", value=stats)
        log.info(f"Kafka publish complete: {stats}")
        return stats

    t_publish = PythonOperator(
        task_id="publish_to_kafka",
        python_callable=publish_to_kafka,
    )

    # ── Task 4: Validate ──────────────────────────────────────────────────────
    def validate_publish(**context) -> None:
        """Raise an error if fewer than 1 record was successfully published."""
        stats = context["ti"].xcom_pull(task_ids="publish_to_kafka", key="publish_stats")
        published = stats.get("published", 0)
        failed = stats.get("failed", 0)

        log.info(f"Validation: published={published}, failed={failed}")

        if published == 0:
            raise ValueError(
                f"Zero records published to Kafka! "
                f"Stats: {stats}. Check Kafka connectivity and scraper logs."
            )

        failure_rate = failed / (published + failed) * 100 if (published + failed) > 0 else 0
        if failure_rate > 10:
            log.warning(f"High failure rate: {failure_rate:.1f}%. Published={published}, Failed={failed}")

        log.info(f"✅ Validation passed: {published} records published successfully")

    t_validate = PythonOperator(
        task_id="validate_publish_stats",
        python_callable=validate_publish,
    )

    # ── Task 5: Success marker ────────────────────────────────────────────────
    t_done = EmptyOperator(
        task_id="ingestion_complete",
        trigger_rule="all_success",
    )

    # ── DAG dependencies ──────────────────────────────────────────────────────
    t_kafka_health >> [t_kafka_ok, t_kafka_fail]
    t_kafka_ok >> t_scrape >> t_publish >> t_validate >> t_done
