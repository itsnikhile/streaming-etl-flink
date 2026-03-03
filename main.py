"""Streaming ETL Flink CDC Pipeline
Usage: python main.py [producer|consumer|demo]
"""
import sys,logging,json,time,random
from datetime import datetime
logging.basicConfig(level=logging.INFO,format="%(asctime)s [%(levelname)s] %(message)s")
logger=logging.getLogger(__name__)
def run_demo():
    from src.processors.cdc_transformer import CDCTransformer
    transformer=CDCTransformer()
    ops=["c","u","d"]
    tables=["orders","users","products"]
    processed=0
    for i in range(1000):
        event={"op":random.choice(ops),"source":{"table":random.choice(tables)},
               "after":{"id":f"REC_{i:06d}","amount":round(random.uniform(10,5000),2),
                        "status":"active","created_at":datetime.utcnow().isoformat()},
               "ts_ms":int(time.time()*1000)}
        result=transformer.transform(event)
        if result: processed+=1
    logger.info(f"Demo complete: {processed} CDC events transformed")
if __name__=="__main__":
    mode=sys.argv[1] if len(sys.argv)>1 else "demo"
    {"demo":run_demo}.get(mode,run_demo)()
