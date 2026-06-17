"""Kafka producers and topic management."""

from __future__ import annotations

import json
import logging
from typing import Any

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from config.settings import settings
from src import user_partition

logger = logging.getLogger(__name__)


def _delivery_report(err, msg):
    if err:
        logger.error("Kafka delivery failed: %s", err)


class KafkaProducer:
    def __init__(self):
        self._producer = Producer({
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "acks": "all",
            "retries": 3,
        })

    def ensure_topics(self) -> None:
        admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap_servers})
        existing = admin.list_topics(timeout=10).topics

        topics = [
            NewTopic(settings.kafka_user_batch_topic, num_partitions=settings.kafka_partitions),
            NewTopic(settings.kafka_nudge_decisions_topic, num_partitions=settings.kafka_partitions),
            NewTopic(settings.kafka_nudge_log_topic, num_partitions=settings.kafka_partitions),
        ]
        to_create = [t for t in topics if t.topic not in existing]
        if to_create:
            admin.create_topics(to_create)
            logger.info("Created topics: %s", [t.topic for t in to_create])

    def publish(self, topic: str, key: str, value: dict[str, Any]) -> None:
        self._producer.produce(
            topic,
            key=key.encode("utf-8"),
            value=json.dumps(value, default=str).encode("utf-8"),
            callback=_delivery_report,
        )
        self._producer.poll(0)

    def flush(self) -> None:
        self._producer.flush()


def publish_user_batches(users: list[dict], batch_size: int = 500) -> int:
    """
    Partition user IDs into batches and publish to Kafka.
    Partition key = user_id % N for co-located processing.
    """
    producer = KafkaProducer()
    producer.ensure_topics()

    batches_published = 0
    for i in range(0, len(users), batch_size):
        batch = users[i : i + batch_size]
        # Use first user's partition as batch partition key
        partition_key = batch[0]["user_id"]
        producer.publish(
            settings.kafka_user_batch_topic,
            key=partition_key,
            value={"users": batch, "batch_index": i // batch_size},
        )
        batches_published += 1

    producer.flush()
    return batches_published
