"""CDC event transformation and validation.

Events follow the Debezium envelope: op (c, u, d, r), before, after,
source.table, and ts_ms. The transformer validates the envelope instead
of passing anything through, so malformed events are counted and skipped
by the pipeline rather than crashing it or landing in the sink.
"""
import logging
from datetime import datetime, timezone
from typing import Dict, Optional

logger = logging.getLogger(__name__)


class CDCValidationError(ValueError):
    """Raised when a CDC event does not match the Debezium envelope."""


class CDCTransformer:
    OPS = {"c": "INSERT", "u": "UPSERT", "d": "DELETE", "r": "SNAPSHOT"}

    def transform(self, event: Dict) -> Optional[Dict]:
        if not isinstance(event, dict):
            raise CDCValidationError("event is not an object")
        if "payload" in event and isinstance(event["payload"], dict):
            event = event["payload"]
        op = event.get("op")
        if op not in self.OPS:
            raise CDCValidationError(f"unknown op: {op!r}")
        table = (event.get("source") or {}).get("table")
        if not table:
            raise CDCValidationError("missing source.table")
        row = event.get("before") if op == "d" else event.get("after")
        if not isinstance(row, dict) or not row:
            raise CDCValidationError(f"op {op} has no row image")
        if "id" not in row:
            raise CDCValidationError("row has no id")
        ts_ms = event.get("ts_ms")
        if not isinstance(ts_ms, (int, float)):
            raise CDCValidationError("missing ts_ms")
        # New columns from schema evolution are preserved as-is.
        return {**row, "_op": self.OPS[op], "_source_table": table,
                "_cdc_ts": int(ts_ms),
                "_processed_at": datetime.now(timezone.utc).isoformat()}
