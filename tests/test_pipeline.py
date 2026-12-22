import pytest

from main import make_demo_events, run_demo
from src.connectors.debezium_consumer import DebeziumConsumer
from src.processors.cdc_transformer import CDCTransformer, CDCValidationError
from src.processors.pipeline import CDCPipeline
from src.sinks.snowflake_sink import SnowflakeSink
from src.utils.exactly_once import ExactlyOnceProducer


def event(op="c", row=None, table="orders", ts=1000, before=None):
    return {"op": op, "before": before, "after": row,
            "source": {"table": table}, "ts_ms": ts}


def test_insert_then_upsert_then_delete():
    p = CDCPipeline()
    assert p.process(event(row={"id": 1, "amount": 10})) == "applied"
    assert p.process(event(op="u", row={"id": 1, "amount": 12}, ts=2000)) == "applied"
    assert p.state[("orders", 1)]["amount"] == 12
    assert p.process(event(op="d", before={"id": 1}, ts=3000)) == "deleted"
    assert ("orders", 1) not in p.state


def test_duplicate_redelivery_deduplicated():
    p = CDCPipeline()
    e = event(row={"id": 1, "amount": 10})
    assert p.process(e) == "applied"
    assert p.process(dict(e)) == "duplicate"
    assert p.stats["applied"] == 1


def test_stale_update_ignored():
    p = CDCPipeline()
    p.process(event(row={"id": 1, "amount": 10}, ts=2000))
    assert p.process(event(op="u", row={"id": 1, "amount": 1}, ts=1000)) == "stale"
    assert p.state[("orders", 1)]["amount"] == 10


def test_malformed_events_counted_not_crashing():
    p = CDCPipeline()
    assert p.process({"op": "x", "after": {"id": 1},
                      "source": {"table": "orders"}, "ts_ms": 1}) == "malformed"
    assert p.process(event(row=None)) == "malformed"
    assert p.process(event(row={"amount": 5})) == "malformed"
    assert p.stats["malformed"] == 3


def test_schema_evolution_new_column_preserved():
    p = CDCPipeline()
    p.process(event(row={"id": 1, "amount": 10}))
    p.process(event(op="u", row={"id": 1, "amount": 10, "discount_pct": 5}, ts=2000))
    assert p.state[("orders", 1)]["discount_pct"] == 5


def test_snapshot_and_payload_wrapper():
    t = CDCTransformer()
    row = t.transform({"payload": event(op="r", row={"id": 7})})
    assert row["_op"] == "SNAPSHOT" and row["id"] == 7


def test_transformer_rejects_unknown_op():
    with pytest.raises(CDCValidationError):
        CDCTransformer().transform(event(op="z", row={"id": 1}))


def test_demo_numbers_reproduce():
    stats = run_demo()
    assert stats["received"] == 3413
    assert stats["applied"] == 3000
    assert stats["deletes"] == 200
    assert stats["duplicates"] == 160
    assert stats["stale"] == 50
    assert stats["malformed"] == 3


def test_demo_event_stream_is_seeded():
    assert make_demo_events() == make_demo_events()


class FakeCursor:
    def __init__(self, fail=False):
        self.calls = []
        self.fail = fail

    def execute(self, sql, params):
        if self.fail:
            raise RuntimeError("snowflake down")
        self.calls.append((sql, params))


class FakeConnection:
    def __init__(self, fail=False):
        self._cursor = FakeCursor(fail)
        self.commits = 0

    def cursor(self):
        return self._cursor

    def commit(self):
        self.commits += 1

    def close(self):
        pass


def sink_row(i=1):
    return {"id": i, "amount": 10, "_op": "INSERT",
            "_source_table": "orders", "_cdc_ts": 1000}


def test_sink_flush_writes_and_clears():
    conn = FakeConnection()
    sink = SnowflakeSink(connection=conn, batch_size=2)
    sink.write(sink_row(1))
    sink.write(sink_row(2))
    assert sink.flushed_rows == 2 and sink.buffer == []
    assert len(conn._cursor.calls) == 2 and conn.commits == 1


def test_sink_failure_keeps_buffer():
    sink = SnowflakeSink(connection=FakeConnection(fail=True), batch_size=10)
    sink.write(sink_row(1))
    with pytest.raises(RuntimeError):
        sink.flush()
    assert len(sink.buffer) == 1 and sink.flushed_rows == 0


class FakeMessage:
    def __init__(self, value):
        self.value = value


class FakeKafkaConsumer:
    def __init__(self, messages):
        self.messages = messages
        self.commits = 0

    def __iter__(self):
        return iter(self.messages)

    def commit(self):
        self.commits += 1


def test_consumer_skips_malformed_json_and_commits_after_yield():
    fake = FakeKafkaConsumer([
        FakeMessage(b'{"op": "c"}'), FakeMessage(b"not json"),
        FakeMessage(b'{"op": "u"}')])
    consumer = DebeziumConsumer(["t"], consumer=fake)
    assert [e["op"] for e in consumer.consume()] == ["c", "u"]
    assert consumer.malformed == 1
    assert fake.commits == 3


class FakeProducer:
    def __init__(self, fail=False):
        self.calls = []
        self.fail = fail

    def init_transactions(self):
        self.calls.append("init")

    def begin_transaction(self):
        self.calls.append("begin")

    def send(self, topic, key=None, value=None):
        if self.fail:
            raise RuntimeError("send failed")
        self.calls.append(("send", topic, key, value))

    def commit_transaction(self):
        self.calls.append("commit")

    def abort_transaction(self):
        self.calls.append("abort")


def test_transactional_producer_commits():
    fake = FakeProducer()
    producer = ExactlyOnceProducer(producer=fake)
    producer.send_transactionally("cdc.orders", [(b"1", b"{}")])
    assert fake.calls == ["init", "begin", ("send", "cdc.orders", b"1", b"{}"), "commit"]


def test_transactional_producer_aborts_on_failure():
    fake = FakeProducer(fail=True)
    producer = ExactlyOnceProducer(producer=fake)
    with pytest.raises(RuntimeError):
        producer.send_transactionally("cdc.orders", [(b"1", b"{}")])
    assert fake.calls[-1] == "abort"
