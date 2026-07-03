"""
kafka_producer.py – Kafka Producer for Saudi Jobs Pipeline
===========================================================
Publishes JobPosting records as JSON messages to the `saudi-jobs-raw` Kafka topic.
Designed to be called by the Airflow DAG or run standalone.

Usage (standalone):
    python scraper/kafka_producer.py

Environment variables:
    KAFKA_BOOTSTRAP_SERVERS   default: localhost:9092
    KAFKA_TOPIC_RAW           default: saudi-jobs-raw
    KAFKA_BATCH_SIZE          default: 100
"""

from __future__ import annotations

import json
import os
import time
from dataclasses import asdict
from typing import Any

from confluent_kafka import KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic
from loguru import logger
from tenacity import (
    RetryError,
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

from scraper import JobPosting, scrape_jobs

# ── Config ───────────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP_SERVERS: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC_RAW: str = os.getenv("KAFKA_TOPIC_RAW", "saudi-jobs-raw")
KAFKA_BATCH_SIZE: int = int(os.getenv("KAFKA_BATCH_SIZE", "100"))

# Producer tuning
PRODUCER_CONFIG: dict[str, Any] = {
    "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
    "acks": "all",                   # wait for all replicas
    "retries": 5,
    "retry.backoff.ms": 1000,
    "compression.type": "snappy",
    "linger.ms": 10,                 # batch micro-delay for throughput
    "batch.size": 65536,             # 64 KB
    "enable.idempotence": True,      # exactly-once semantics
}


# ── Delivery callbacks ────────────────────────────────────────────────────────


def _on_delivery(err: KafkaError | None, msg) -> None:
    """Called by librdkafka when a message has been delivered (or failed)."""
    if err:
        logger.error(f"Delivery failed | topic={msg.topic()} | error={err}")
    else:
        logger.debug(
            f"Delivered | topic={msg.topic()} | "
            f"partition={msg.partition()} | offset={msg.offset()}"
        )


# ── Topic management ─────────────────────────────────────────────────────────


def ensure_topic_exists(topic: str, num_partitions: int = 3,
                         replication_factor: int = 1) -> None:
    """Create topic if it does not exist (idempotent)."""
    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})
    metadata = admin.list_topics(timeout=10)
    if topic in metadata.topics:
        logger.info(f"Topic already exists: {topic}")
        return
    new_topic = NewTopic(
        topic=topic,
        num_partitions=num_partitions,
        replication_factor=replication_factor,
        config={"retention.ms": "604800000"},    # 7 days
    )
    futures = admin.create_topics([new_topic])
    for t, future in futures.items():
        try:
            future.result()
            logger.info(f"Topic created: {t}")
        except KafkaException as exc:
            if "already exists" in str(exc).lower():
                logger.info(f"Topic {t} already exists, skipping.")
            else:
                raise


# ── Producer class ────────────────────────────────────────────────────────────


class JobKafkaProducer:
    """
    Wraps confluent_kafka.Producer with retry logic and structured logging.

    Key features:
    - Idempotent production (exactly-once per partition)
    - Partition key = company name (keeps same company's jobs together)
    - Delivery confirmation with error callbacks
    - Batch flushing with timeout
    """

    def __init__(self, config: dict[str, Any] = PRODUCER_CONFIG) -> None:
        self._producer = Producer(config)
        logger.info(f"Kafka Producer initialised | brokers={KAFKA_BOOTSTRAP_SERVERS}")

    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=1, max=5),
        retry=retry_if_exception_type(BufferError),
        reraise=True,
    )
    def publish(self, job: JobPosting, topic: str = KAFKA_TOPIC_RAW) -> None:
        """
        Publish a single JobPosting to Kafka.
        Partition key = company name (ensures ordering per company).
        """
        payload = job.to_json().encode("utf-8")
        key = job.company.encode("utf-8")

        self._producer.produce(
            topic=topic,
            key=key,
            value=payload,
            headers={
                "source": job.source_name,
                "schema_version": "1.0",
                "is_synthetic": str(job.is_synthetic),
            },
            on_delivery=_on_delivery,
        )
        # Trigger delivery callbacks for any pending messages
        self._producer.poll(0)

    def publish_batch(self, jobs: list[JobPosting], topic: str = KAFKA_TOPIC_RAW) -> dict[str, int]:
        """
        Publish a list of JobPostings with progress tracking.
        Returns a summary dict: {published, failed}.
        """
        stats = {"published": 0, "failed": 0}
        logger.info(f"Publishing {len(jobs)} jobs to topic '{topic}' …")

        for i, job in enumerate(jobs):
            try:
                self.publish(job, topic=topic)
                stats["published"] += 1
            except (KafkaException, RetryError) as exc:
                logger.error(f"Failed to publish job_id={job.job_id}: {exc}")
                stats["failed"] += 1

            # Flush every KAFKA_BATCH_SIZE messages to avoid buffer overflow
            if (i + 1) % KAFKA_BATCH_SIZE == 0:
                pending = self._producer.flush(timeout=30)
                logger.info(
                    f"Flushed batch | progress={i + 1}/{len(jobs)} | "
                    f"pending_in_queue={pending}"
                )

        # Final flush – wait up to 60 seconds for all messages to be delivered
        remaining = self._producer.flush(timeout=60)
        if remaining > 0:
            logger.warning(f"{remaining} messages were not delivered before timeout")
            stats["failed"] += remaining

        logger.info(
            f"Publish complete | published={stats['published']} | failed={stats['failed']}"
        )
        return stats

    def close(self) -> None:
        """Flush and close the producer."""
        self._producer.flush(timeout=30)
        logger.info("Kafka Producer closed")

    def __enter__(self) -> "JobKafkaProducer":
        return self

    def __exit__(self, *_) -> None:
        self.close()


# ── Consumer test helper ─────────────────────────────────────────────────────


def run_consumer_test(topic: str = KAFKA_TOPIC_RAW, timeout: float = 10.0) -> None:
    """
    Quick consumer smoke test – reads the last few messages from the topic.
    Prints first 3 messages to stdout.
    """
    from confluent_kafka import Consumer

    consumer_config = {
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "group.id": "consumer-test-group",
        "auto.offset.reset": "latest",
        "enable.auto.commit": False,
    }
    consumer = Consumer(consumer_config)
    consumer.subscribe([topic])
    logger.info(f"Consumer test: listening on '{topic}' for {timeout}s …")

    received = 0
    start = time.time()
    try:
        while time.time() - start < timeout:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                logger.error(f"Consumer error: {msg.error()}")
                continue
            data = json.loads(msg.value().decode("utf-8"))
            print(json.dumps(data, indent=2, ensure_ascii=False))
            received += 1
            if received >= 3:
                break
    finally:
        consumer.close()

    logger.info(f"Consumer test complete — received {received} messages")


# ── Entry point ───────────────────────────────────────────────────────────────


def run_ingestion(synthetic_count: int = 100) -> dict[str, int]:
    """
    Full ingestion run:
    1. Ensure topic exists
    2. Scrape / generate jobs
    3. Publish to Kafka
    Returns publish stats.
    """
    ensure_topic_exists(KAFKA_TOPIC_RAW)

    jobs = scrape_jobs(synthetic_count=synthetic_count)

    with JobKafkaProducer() as producer:
        stats = producer.publish_batch(jobs)

    return stats


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Saudi Jobs Kafka Producer")
    parser.add_argument("--synthetic-count", type=int, default=100,
                        help="Number of synthetic jobs to generate (default: 100)")
    parser.add_argument("--test-consumer", action="store_true",
                        help="Run consumer test after publishing")
    args = parser.parse_args()

    result = run_ingestion(synthetic_count=args.synthetic_count)
    print(f"\n✅ Ingestion complete: {result}")

    if args.test_consumer:
        time.sleep(2)
        run_consumer_test()
