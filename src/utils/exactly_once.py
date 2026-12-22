"""Transactional Kafka producer helper.

Honest label: this gives exactly-once delivery to Kafka topics when
the consumer reads with isolation.level=read_committed. It does not
make the whole Debezium to Snowflake path exactly-once. End to end,
this project relies on idempotent application in the pipeline core,
so redelivered events are deduplicated instead of double applied.
"""
import logging

logger = logging.getLogger(__name__)


class ExactlyOnceProducer:
    def __init__(self, bootstrap="localhost:9092",
                 transactional_id="streaming-etl-flink", producer=None):
        if producer is not None:
            self.producer = producer
        else:
            from kafka import KafkaProducer
            self.producer = KafkaProducer(
                bootstrap_servers=bootstrap,
                transactional_id=transactional_id,
                enable_idempotence=True, acks="all", retries=10)
        self.producer.init_transactions()

    def send_transactionally(self, topic: str, records: list):
        self.producer.begin_transaction()
        try:
            for key, value in records:
                self.producer.send(topic, key=key, value=value)
            self.producer.commit_transaction()
        except Exception:
            self.producer.abort_transaction()
            raise
