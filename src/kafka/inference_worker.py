"""Kafka inference worker — stateless, horizontally scalable via HPA."""

from __future__ import annotations

import json
import logging
import signal
import sys

from confluent_kafka import Consumer, KafkaError

from config.settings import settings
from src.engine.decision_engine import DecisionEngine
from src.kafka.producer import KafkaProducer

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

_running = True


def _shutdown(signum, frame):
    global _running
    logger.info("Shutting down inference worker...")
    _running = False


class InferenceWorker:
    """
    Stateless inference worker:
      1. Pull batch of user IDs from Kafka partition
      2. HGETALL features from Redis
      3. Score via propensity + send-time + content ranker
      4. Emit nudge decisions to output topic
    """

    def __init__(self, group_id: str = "inference-workers"):
        self.engine = DecisionEngine()
        self.output = KafkaProducer()
        self.consumer = Consumer({
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": True,
        })
        self.consumer.subscribe([settings.kafka_user_batch_topic])

    def run(self) -> None:
        logger.info("Inference worker started — listening on %s", settings.kafka_user_batch_topic)

        while _running:
            msg = self.consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                logger.error("Consumer error: %s", msg.error())
                continue

            try:
                payload = json.loads(msg.value().decode("utf-8"))
                users = payload["users"]
                decisions = self.engine.process_batch(users)

                for decision in decisions:
                    self.output.publish(
                        settings.kafka_nudge_decisions_topic,
                        key=decision.user_id,
                        value=decision.model_dump(),
                    )

                self.output.flush()
                logger.info(
                    "Batch %s: %d users → %d nudges",
                    payload.get("batch_index", "?"),
                    len(users),
                    len(decisions),
                )
            except Exception:
                logger.exception("Failed to process Kafka message")

        self.consumer.close()


def main():
    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)
    worker = InferenceWorker()
    worker.run()


if __name__ == "__main__":
    main()
