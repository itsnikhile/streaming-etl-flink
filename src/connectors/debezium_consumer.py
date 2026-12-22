"""Debezium CDC consumer, reads change events from Kafka.

kafka-python is imported lazily so the demo and tests run without it.
Offsets are committed manually, only after the caller handled the
event, so a crash redelivers instead of losing changes. Malformed
JSON is skipped and counted instead of crashing the consumer.
"""
import json
import logging

logger = logging.getLogger(__name__)


class DebeziumConsumer:
    def __init__(self, topics, bootstrap="localhost:9092",
                 group_id="flink-cdc-group", consumer=None):
        self.malformed = 0
        if consumer is not None:
            self.consumer = consumer
            return
        from kafka import KafkaConsumer
        self.consumer = KafkaConsumer(
            *topics, bootstrap_servers=bootstrap, group_id=group_id,
            auto_offset_reset="earliest", enable_auto_commit=False)

    def consume(self):
        for msg in self.consumer:
            raw = msg.value
            try:
                event = json.loads(raw.decode()) if isinstance(raw, bytes) else raw
            except (ValueError, UnicodeDecodeError):
                self.malformed += 1
                logger.warning("skipping malformed Kafka message")
                self.consumer.commit()
                continue
            yield event
            self.consumer.commit()
