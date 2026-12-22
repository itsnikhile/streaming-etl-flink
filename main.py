"""Streaming CDC ETL: Debezium envelope to current state.

Usage: python main.py [demo|consumer]

demo runs offline with seeded synthetic CDC events through the same
pipeline core the consumer uses. consumer needs Kafka and Snowflake
configured through environment variables, see .env.example.
"""
import logging
import os
import random
import sys

logging.basicConfig(level=logging.WARNING,
                    format="%(asctime)s [%(levelname)s] %(message)s")


def make_demo_events(seed=42, n_keys=2000):
    """Seeded CDC stream with the messy parts of real CDC included.

    Inserts, updates, deletes, exact redeliveries (duplicates), a stale
    update arriving after a newer one, a schema change mid-stream (new
    discount_pct column), and malformed events.
    """
    rng = random.Random(seed)
    tables = ["orders", "users", "products"]
    events = []
    ts = 1_700_000_000_000
    for i in range(n_keys):
        table = tables[i % len(tables)]
        row = {"id": i, "amount": round(rng.uniform(10, 5000), 2),
               "status": "active"}
        ts += 10
        events.append({"op": "c", "before": None, "after": dict(row),
                       "source": {"table": table}, "ts_ms": ts})
        if i % 2 == 0:
            ts += 10
            updated = {**row, "status": "shipped"}
            if i >= n_keys // 2:
                updated["discount_pct"] = 5
            events.append({"op": "u", "before": dict(row),
                           "after": updated,
                           "source": {"table": table}, "ts_ms": ts})
        if i % 10 == 0:
            ts += 10
            events.append({"op": "d", "before": dict(row), "after": None,
                           "source": {"table": table}, "ts_ms": ts})
    # Exact redeliveries, as Kafka at-least-once delivery produces.
    events.extend(events[::20])
    # Stale updates: older ts_ms than the last applied event for the key.
    for i in range(0, 100, 2):
        events.append({"op": "u", "before": None,
                       "after": {"id": i, "amount": 1.0, "status": "stale"},
                       "source": {"table": tables[i % len(tables)]},
                       "ts_ms": 1_600_000_000_000})
    # Malformed events.
    events.append({"op": "x", "after": {"id": 1},
                   "source": {"table": "orders"}, "ts_ms": ts})
    events.append({"op": "c", "after": None,
                   "source": {"table": "orders"}, "ts_ms": ts})
    events.append({"op": "c", "after": {"amount": 5},
                   "source": {"table": "orders"}, "ts_ms": ts})
    return events


def run_demo():
    from src.processors.pipeline import CDCPipeline
    events = make_demo_events()
    pipeline = CDCPipeline()
    stats = pipeline.process_many(events)
    by_table = {t: len(pipeline.rows(t)) for t in ("orders", "users", "products")}
    print("Demo: seeded synthetic CDC stream, seed 42, no Kafka, Flink, "
          "or Snowflake needed")
    print(f"Events received: {stats['received']:,}")
    print(f"Applied: {stats['applied']:,} "
          f"(inserts {stats['op_insert']:,}, upserts {stats['op_upsert']:,})")
    print(f"Deletes applied: {stats['deletes']:,}")
    print(f"Duplicates deduplicated: {stats['duplicates']:,}")
    print(f"Stale updates ignored: {stats['stale']:,}")
    print(f"Malformed skipped: {stats['malformed']:,}")
    print(f"Current state rows: {len(pipeline.state):,} "
          f"(orders {by_table['orders']:,}, users {by_table['users']:,}, "
          f"products {by_table['products']:,})")
    return stats


def run_consumer():
    from src.connectors.debezium_consumer import DebeziumConsumer
    from src.processors.pipeline import CDCPipeline
    from src.sinks.snowflake_sink import SnowflakeSink
    topics = os.environ.get("KAFKA_TOPICS", "cdc.orders").split(",")
    consumer = DebeziumConsumer(
        topics, bootstrap=os.environ.get("KAFKA_BOOTSTRAP_SERVERS",
                                         "localhost:9092"))
    sink = SnowflakeSink(config={
        "account": os.environ["SNOWFLAKE_ACCOUNT"],
        "user": os.environ["SNOWFLAKE_USER"],
        "password": os.environ["SNOWFLAKE_PASSWORD"],
        "warehouse": os.environ.get("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH"),
        "database": os.environ.get("SNOWFLAKE_DATABASE", "ANALYTICS"),
        "schema": os.environ.get("SNOWFLAKE_SCHEMA", "STAGING"),
    })
    pipeline = CDCPipeline()
    try:
        for event in consumer.consume():
            outcome = pipeline.process(event)
            if outcome in ("applied", "deleted"):
                key = (event.get("source", {}).get("table"),
                       (event.get("after") or event.get("before") or {}).get("id"))
                row = pipeline.state.get(key)
                if row is not None:
                    sink.write(row)
    finally:
        sink.close()


if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else "demo"
    if mode == "demo":
        run_demo()
    elif mode == "consumer":
        run_consumer()
    else:
        print("Usage: python main.py [demo|consumer]")
        sys.exit(2)
