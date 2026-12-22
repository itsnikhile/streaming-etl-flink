"""Snowflake sink, batches transformed CDC rows.

The old version logged a flush and cleared the buffer without writing
anything, so rows were silently dropped. This version keeps the buffer
until the write succeeds and raises if it cannot write, so the caller
does not commit the Kafka offset for lost rows. Writing uses a
parameterized MERGE per row. For high volume, stage files and COPY
INTO plus a MERGE is the production pattern, in the README roadmap.
"""
import json
import logging
from typing import Dict, List

logger = logging.getLogger(__name__)


class SnowflakeSink:
    def __init__(self, config=None, batch_size=1000, connection=None):
        if connection is not None:
            self.conn = connection
        else:
            import snowflake.connector
            self.conn = snowflake.connector.connect(**(config or {}))
        self.buffer: List[Dict] = []
        self.batch_size = batch_size
        self.flushed_rows = 0

    def write(self, row: Dict):
        self.buffer.append(row)
        if len(self.buffer) >= self.batch_size:
            self.flush()

    def flush(self):
        if not self.buffer:
            return
        rows, self.buffer = self.buffer, []
        try:
            cursor = self.conn.cursor()
            for row in rows:
                payload = json.dumps(
                    {k: v for k, v in row.items() if not k.startswith("_")},
                    default=str)
                cursor.execute(
                    "MERGE INTO staging.cdc_events AS t "
                    "USING (SELECT %s AS source_table, %s AS id) AS s "
                    "ON t.source_table = s.source_table AND t.id = s.id "
                    "WHEN MATCHED AND %s = 'DELETE' THEN DELETE "
                    "WHEN MATCHED THEN UPDATE SET payload = %s, cdc_ts = %s "
                    "WHEN NOT MATCHED AND %s <> 'DELETE' THEN "
                    "INSERT (source_table, id, payload, cdc_ts) "
                    "VALUES (%s, %s, %s, %s)",
                    (row["_source_table"], str(row["id"]), row["_op"],
                     payload, row["_cdc_ts"], row["_op"],
                     row["_source_table"], str(row["id"]), payload,
                     row["_cdc_ts"]))
            self.conn.commit()
        except Exception:
            self.buffer = rows + self.buffer
            raise
        self.flushed_rows += len(rows)
        logger.info("Flushed %d rows to Snowflake", len(rows))

    def close(self):
        self.flush()
        self.conn.close()
