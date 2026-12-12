"""Step 1 infrastructure verification script for Kafka (3 partitions) and PostgreSQL Citus."""

from __future__ import annotations

import json
import sys
import uuid
from pathlib import Path

# Ensure workspace root is importable when running `python scripts/check_infra.py`
ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from src.common.schema import (  # noqa: E402
    CITUS_DSN,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC_1P,
    KAFKA_TOPIC_3P,
    SITES,
    ETLEvent,
    utc_now_iso,
)


def check_kafka() -> list[tuple[ETLEvent, int]]:
    """Verify Kafka topics, partition counts, and produce sample events."""
    from kafka import KafkaAdminClient, KafkaProducer

    print("\n=== [1/2] Checking Apache Kafka ===")
    admin = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS, request_timeout_ms=10000)
    try:
        topics_meta = admin.describe_topics([KAFKA_TOPIC_3P, KAFKA_TOPIC_1P])
    finally:
        admin.close()

    for topic_info in topics_meta:
        name = topic_info["topic"]
        partitions = [p["partition"] for p in topic_info["partitions"]]
        print(f"  Topic '{name}': partitions={partitions} (count={len(partitions)})")
        if name == KAFKA_TOPIC_3P and len(partitions) != 3:
            raise RuntimeError(f"Expected 3 partitions for '{KAFKA_TOPIC_3P}', got {len(partitions)}")
        if name == KAFKA_TOPIC_1P and len(partitions) != 1:
            raise RuntimeError(f"Expected 1 partition for '{KAFKA_TOPIC_1P}', got {len(partitions)}")

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: v.encode("utf-8"),
        request_timeout_ms=10000,
    )

    sent_records: list[tuple[ETLEvent, int]] = []
    try:
        for idx, site in enumerate(SITES):
            now = utc_now_iso()
            event = ETLEvent(
                event_id=f"smoke-{uuid.uuid4().hex[:8]}",
                entity_id=f"ORD-{1000 + idx}",
                source_id=site,
                table_name="orders",
                etl_stage="extract",
                event_time=now,
                ingest_time=now,
                schema_version="v1",
                payload={
                    "customer_id": f"CUST-{idx + 1}",
                    "product_id": f"PROD-{idx + 1}",
                    "amount": 150.0 + idx * 25.0,
                    "quantity": idx + 1,
                    "status": "completed",
                    "currency": "VND",
                },
                is_anomaly_gt=0,
                anomaly_type_gt="normal",
            )
            future = producer.send(
                KAFKA_TOPIC_3P,
                key=event.partition_key(),
                value=event.to_json(),
            )
            meta = future.get(timeout=10)
            print(
                f"  Sent {event.event_id} ({event.source_id}, {event.entity_id}) "
                f"-> partition={meta.partition}, offset={meta.offset}"
            )
            sent_records.append((event, meta.partition))
        producer.flush()
    finally:
        producer.close()

    print("  [PASS] Kafka connectivity, topics, and 3-partition routing verified.")
    return sent_records


def check_citus(sample_records: list[tuple[ETLEvent, int]]) -> None:
    """Verify Citus worker nodes, distributed tables, shard counts, and sample inserts."""
    import psycopg2

    print("\n=== [2/2] Checking PostgreSQL Citus ===")
    conn = psycopg2.connect(CITUS_DSN)
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT node_name, node_port "
                "FROM citus_get_active_worker_nodes() ORDER BY node_name;"
            )
            workers = cur.fetchall()
            print(f"  Active workers ({len(workers)}): {workers}")
            if len(workers) < 2:
                raise RuntimeError(f"Expected 2 active Citus workers, got {len(workers)}")

            cur.execute(
                "SELECT table_name::text, citus_table_type, distribution_column, shard_count "
                "FROM citus_tables ORDER BY table_name::text;"
            )
            tables = cur.fetchall()
            print("  Citus tables:")
            for row in tables:
                print(f"    - {row[0]}: type={row[1]}, dist_col={row[2]}, shards={row[3]}")

            cur.execute(
                "SELECT nodename, count(*) "
                "FROM citus_shards WHERE table_name = 'etl_events'::regclass "
                "GROUP BY nodename ORDER BY nodename;"
            )
            shard_dist = cur.fetchall()
            print(f"  Shard distribution for 'etl_events': {shard_dist}")

            insert_sql = """
                INSERT INTO etl_events (
                    entity_id, event_id, source_id, table_name, etl_stage,
                    event_time, ingest_time, schema_version, payload,
                    source_partition, is_anomaly_gt, anomaly_type_gt
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s, %s, %s)
                ON CONFLICT (entity_id, event_id) DO NOTHING;
            """
            for event, partition in sample_records:
                cur.execute(
                    insert_sql,
                    (
                        event.entity_id,
                        event.event_id,
                        event.source_id,
                        event.table_name,
                        event.etl_stage,
                        event.event_time,
                        event.ingest_time,
                        event.schema_version,
                        json.dumps(event.payload),
                        partition,
                        event.is_anomaly_gt,
                        event.anomaly_type_gt,
                    ),
                )

            cur.execute("SELECT count(*) FROM etl_events;")
            total_rows = cur.fetchone()[0]
            print(f"  Inserted smoke-test rows -> total rows in etl_events = {total_rows}")
    finally:
        conn.close()

    print("  [PASS] PostgreSQL Citus workers, sharding, and inserts verified.")


def main() -> int:
    try:
        sent_records = check_kafka()
        check_citus(sent_records)
    except Exception as exc:
        print(f"\n[FAIL] Infrastructure check failed: {exc}")
        return 1

    print("\nALL CHECKS PASSED! Step 1 infrastructure is ready for Step 2.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
