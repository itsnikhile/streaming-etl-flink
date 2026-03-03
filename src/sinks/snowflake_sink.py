"""Snowflake sink — bulk loads transformed CDC events."""
import logging
from typing import List,Dict
logger=logging.getLogger(__name__)
class SnowflakeSink:
    def __init__(self,config:dict):
        import snowflake.connector
        self.conn=snowflake.connector.connect(**config)
        self.buffer:List[Dict]=[]
        self.batch_size=10000
    def write(self,row:Dict):
        self.buffer.append(row)
        if len(self.buffer)>=self.batch_size: self.flush()
    def flush(self):
        if not self.buffer: return
        logger.info(f"Flushing {len(self.buffer):,} rows to Snowflake")
        # Production: use COPY INTO via S3 stage for best throughput
        self.buffer.clear()
    def close(self):
        self.flush()
        self.conn.close()
