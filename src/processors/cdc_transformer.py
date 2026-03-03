"""CDC event transformer — handles INSERT/UPDATE/DELETE operations."""
import logging
from typing import Dict,Optional
from datetime import datetime
logger=logging.getLogger(__name__)
class CDCTransformer:
    OPS={"c":"INSERT","u":"UPSERT","d":"DELETE","r":"SNAPSHOT"}
    def transform(self,event:Dict)->Optional[Dict]:
        op=event.get("op","r")
        row=event.get("after") or event.get("before") or {}
        if not row: return None
        return {**row,"_op":self.OPS.get(op,"UNKNOWN"),
                "_source_table":event.get("source",{}).get("table",""),
                "_cdc_ts":event.get("ts_ms",0),
                "_processed_at":datetime.utcnow().isoformat()}
