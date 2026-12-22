"""Idempotent CDC pipeline core.

This is the logic a Flink job would run per key: deduplicate redelivered
events, ignore stale updates that arrive out of order, apply inserts,
upserts, snapshots, and deletes to a current-state store. It is plain
Python so the demo and tests run offline with no Kafka, Flink, or
Snowflake. The Kafka consumer and Snowflake sink are adapters around it.
"""
import logging
from collections import Counter
from typing import Dict, Iterable

from src.processors.cdc_transformer import CDCTransformer, CDCValidationError

logger = logging.getLogger(__name__)


class CDCPipeline:
    def __init__(self, transformer=None):
        self.transformer = transformer or CDCTransformer()
        self.state: Dict[tuple, Dict] = {}
        self._seen = set()
        self._last_ts: Dict[tuple, int] = {}
        self.stats = Counter()

    def process(self, event: Dict) -> str:
        """Apply one raw Debezium event. Returns the outcome name."""
        self.stats["received"] += 1
        try:
            row = self.transformer.transform(event)
        except CDCValidationError as exc:
            self.stats["malformed"] += 1
            logger.warning("skipping malformed CDC event: %s", exc)
            return "malformed"
        key = (row["_source_table"], row["id"])
        fingerprint = (key, row["_op"], row["_cdc_ts"])
        if fingerprint in self._seen:
            self.stats["duplicates"] += 1
            return "duplicate"
        self._seen.add(fingerprint)
        if row["_cdc_ts"] < self._last_ts.get(key, -1):
            self.stats["stale"] += 1
            return "stale"
        self._last_ts[key] = row["_cdc_ts"]
        if row["_op"] == "DELETE":
            self.state.pop(key, None)
            self.stats["deletes"] += 1
            return "deleted"
        self.state[key] = row
        self.stats["applied"] += 1
        self.stats[f"op_{row['_op'].lower()}"] += 1
        return "applied"

    def process_many(self, events: Iterable[Dict]) -> Counter:
        for event in events:
            self.process(event)
        return self.stats

    def rows(self, table=None):
        return [r for (t, _), r in sorted(self.state.items())
                if table is None or t == table]
