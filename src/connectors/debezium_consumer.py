"""Debezium CDC consumer — reads change events from Kafka."""
import json,logging
from kafka import KafkaConsumer
logger=logging.getLogger(__name__)
class DebeziumConsumer:
    def __init__(self,topics,bootstrap="localhost:9092"):
        self.consumer=KafkaConsumer(*topics,bootstrap_servers=bootstrap,
            value_deserializer=lambda v:json.loads(v.decode()),
            group_id="flink-cdc-group",auto_offset_reset="earliest")
    def consume(self):
        for msg in self.consumer:
            yield msg.value
            self.consumer.commit()
