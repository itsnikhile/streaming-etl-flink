"""Exactly-once semantics helper using Kafka transactions."""
import logging
from kafka import KafkaProducer
logger=logging.getLogger(__name__)
class ExactlyOnceProducer:
    def __init__(self,bootstrap:str,transactional_id:str):
        self.producer=KafkaProducer(bootstrap_servers=bootstrap,
            transactional_id=transactional_id,
            enable_idempotence=True,acks="all",retries=10)
        self.producer.init_transactions()
    def send_transactionally(self,topic:str,records:list):
        try:
            self.producer.begin_transaction()
            for key,value in records:
                self.producer.send(topic,key=key,value=value)
            self.producer.commit_transaction()
        except Exception as e:
            self.producer.abort_transaction()
            raise
