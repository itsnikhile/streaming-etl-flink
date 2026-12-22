# Streaming ETL, Debezium CDC to Snowflake

[![CI](https://github.com/itsnikhile/streaming-etl-flink/actions/workflows/ci.yml/badge.svg)](https://github.com/itsnikhile/streaming-etl-flink/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/Python-3.11%20%7C%203.12-3776AB?style=flat-square&logo=python&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-blue?style=flat-square)
![Kafka](https://img.shields.io/badge/Kafka-CDC%20topics-231F20?style=flat-square&logo=apachekafka&logoColor=white)
![Snowflake](https://img.shields.io/badge/Snowflake-MERGE%20sink-29B5E8?style=flat-square&logo=snowflake&logoColor=white)

Change data capture from Postgres to Snowflake: Debezium publishes row changes to Kafka, a Python pipeline core validates and deduplicates them, and a Snowflake sink MERGEs the current state.

Built by [Nikhil E](https://github.com/itsnikhile), AI and Data Engineer.

![How it works](docs/assets/how-it-works.gif)

## What This Project Does

Postgres writes every row change to its write-ahead log. Debezium reads that log and publishes each insert, update, and delete to Kafka as a CDC envelope. The pipeline core in this repo consumes those envelopes, validates them, deduplicates redeliveries, ignores stale updates that arrive out of order, and applies the rest to a current-state store. The Snowflake sink batches rows and MERGEs them into a target table, so the warehouse holds the latest version of each row, not an append-only pile of changes.

Honest label on the name: there is no Apache Flink job in this repo yet. The processing core is plain Python, written so the same logic can move into a Flink keyed process function later. That port is in the roadmap, not claimed as done. An earlier version of this README claimed 500K events per second and sub-second latency with no benchmark behind it. Those claims are gone. The numbers below come from a seeded demo you can run yourself.

## Highlights

- Idempotent application: exact redeliveries from Kafka at-least-once delivery are deduplicated by table, id, operation, and timestamp, so replaying a topic does not double apply changes.
- Out-of-order protection: an update with an older `ts_ms` than the last applied event for that key is counted and ignored instead of overwriting newer data.
- Malformed events are skipped and counted, with the reason logged, instead of crashing the consumer.
- Schema evolution: new columns in the row image are preserved through the pipeline and stored in the Snowflake payload, so an added column needs no code change. The demo adds a `discount_pct` column mid-stream.
- No silent data loss in the sink: the batch buffer is kept until the Snowflake write commits, and a failed write raises so the Kafka offset is not committed for lost rows. The old sink logged a flush and discarded the rows. That bug is fixed and covered by a test.
- Manual offset commits, only after the event is handled, so a crash redelivers instead of losing changes.
- Transactional producer helper for exactly-once delivery to Kafka topics, with the limit stated plainly: end to end, correctness here comes from idempotent application, not from a claim that the whole path is exactly-once.

![Messy CDC handling](docs/assets/messy-cdc.gif)

## Demo, Real Findings

No services needed. The demo builds a seeded synthetic CDC stream with the messy parts of real CDC included: inserts, updates, deletes, exact redeliveries, stale updates, a schema change mid-stream, and malformed events. It runs them through the same pipeline core the consumer uses.

```bash
python main.py demo
```

Output from an actual run, seed 42, so your numbers will match:

```text
Demo: seeded synthetic CDC stream, seed 42, no Kafka, Flink, or Snowflake needed
Events received: 3,413
Applied: 3,000 (inserts 2,000, upserts 1,000)
Deletes applied: 200
Duplicates deduplicated: 160
Stale updates ignored: 50
Malformed skipped: 3
Current state rows: 1,800 (orders 600, users 600, products 600)
```

What that proves, and what it does not: the core logic handles duplicates, stale updates, deletes, malformed envelopes, and a new column correctly on a known input, and the result is reproducible. It does not prove throughput or latency against a live Kafka, Debezium, or Snowflake, because the demo runs in memory. No such claim is made anywhere in this repo.

## Architecture

![Architecture Diagram](architecture.svg)

1. Postgres runs with `wal_level=logical`. Debezium, through Kafka Connect, reads the WAL and publishes change envelopes to Kafka topics, one per table.
2. `DebeziumConsumer` reads the topics with manual offset commits and skips malformed JSON with a count.
3. `CDCTransformer` validates the Debezium envelope: operation, source table, row image, id, and timestamp. Deletes read the old row from `before`, everything else from `after`.
4. `CDCPipeline` deduplicates, drops stale updates, and applies inserts, upserts, snapshots, and deletes to the current-state store.
5. `SnowflakeSink` batches applied rows and MERGEs them into `staging.cdc_events`, keyed by source table and id, with the full row stored as a JSON payload. See `sql/create_tables.sql`.

## Quick Start

Demo only, nothing to install beyond Python 3.11 or newer:

```bash
git clone https://github.com/itsnikhile/streaming-etl-flink
cd streaming-etl-flink
python main.py demo
```

Source stack with Docker, Postgres, Kafka, and Debezium Connect:

```bash
docker compose up -d
```

That starts the source side only. Registering a Debezium Postgres connector against it, and pointing the consumer at a real Snowflake account, are the steps below. Compose does not include a Flink cluster or Snowflake.

Consumer mode, with Kafka topics carrying Debezium envelopes and a Snowflake account:

```bash
pip install -r requirements.txt
cp .env.example .env   # fill in Kafka and Snowflake settings
python main.py consumer
```

Configuration is read from environment variables: `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPICS`, and the `SNOWFLAKE_*` settings in `.env.example`. Apply `sql/create_tables.sql` once so the target table exists.

## Project Structure

```text
streaming-etl-flink/
    main.py                            CLI: demo, consumer
    architecture.svg                   pipeline diagram
    docker-compose.yml                 Postgres, Kafka, Debezium Connect
    sql/
        create_tables.sql              Snowflake CDC target table
    src/
        connectors/
            debezium_consumer.py       Kafka consumer, manual commits
        processors/
            cdc_transformer.py         envelope validation
            pipeline.py                dedupe, stale check, apply
        sinks/
            snowflake_sink.py          batched MERGE sink
        utils/
            exactly_once.py            transactional Kafka producer
    scripts/
        make_readme_gifs.py            regenerates the README GIFs
    tests/
        test_pipeline.py               core, sink, consumer, producer tests
```

## Tech Stack

Python, Debezium, Apache Kafka, Postgres logical replication, Snowflake. Kafka and Snowflake clients are imported lazily, so the demo and tests need neither installed.

## Testing and CI

```bash
pip install -r requirements-dev.txt
python -m pytest tests/ -q
```

14 tests cover insert, upsert, and delete application, duplicate deduplication, stale update handling, malformed event counting, schema evolution, the seeded demo numbers, sink flush and sink failure keeping its buffer, consumer malformed JSON handling with commit order, and the transactional producer commit and abort paths. Kafka and Snowflake are faked in tests, which is stated here rather than hidden. CI runs the tests and the demo on Python 3.11 and 3.12.

## Roadmap

- Port the pipeline core to an Apache Flink keyed process function, which is what the repo name promises and what is not built yet.
- Stage files and COPY INTO plus MERGE in the Snowflake sink for high volume, instead of a MERGE per row.
- Debezium connector registration script for the compose stack, so the source side runs end to end with one command.
- A measured throughput run against a live Kafka and Snowflake, reported with the setup it ran on, before any events-per-second number appears here.

## License

MIT. See [LICENSE](LICENSE).
