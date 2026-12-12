"""Multi-source Kafka producer simulating 3 distributed ETL sites in parallel."""

from __future__ import annotations

import argparse
import sys
import threading
import time
from collections import Counter
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from kafka import KafkaAdminClient, KafkaProducer  # noqa: E402

from src.common.schema import (  # noqa: E402
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC_3P,
    SITES,
    partition_for_entity,
)
from src.producers.fault_injector import ETLEventGenerator  # noqa: E402


def _get_topic_partition_count(topic: str) -> int:
    admin = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS, request_timeout_ms=10000)
    try:
        meta = admin.describe_topics([topic])
        return len(meta[0]["partitions"])
    finally:
        admin.close()


def _site_worker(
    site: str,
    num_partitions: int,
    topic: str,
    count: int,
    rate_per_site: float,
    gen: ETLEventGenerator,
    gen_lock: threading.Lock,
    stats_lock: threading.Lock,
    fault_counts: Counter[str],
    partition_counts: Counter[int],
    site_counts: Counter[str],
) -> None:
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: v.encode("utf-8"),
        linger_ms=5,
        request_timeout_ms=10000,
    )
    interval = 1.0 / rate_per_site if rate_per_site > 0 else 0.0

    local_faults: Counter[str] = Counter()
    local_parts: Counter[int] = Counter()
    local_sites: Counter[str] = Counter()

    try:
        for _ in range(count):
            t0 = time.perf_counter()
            with gen_lock:
                event = gen.generate_event(source_id=site)
            target_part = partition_for_entity(event.entity_id, num_partitions)
            producer.send(
                topic,
                key=event.partition_key(),
                value=event.to_json(),
                partition=target_part,
            )
            local_faults[event.anomaly_type_gt] += 1
            local_parts[target_part] += 1
            local_sites[event.source_id] += 1

            if interval > 0:
                elapsed = time.perf_counter() - t0
                if elapsed < interval:
                    time.sleep(interval - elapsed)
        producer.flush()
    finally:
        producer.close()

    with stats_lock:
        fault_counts.update(local_faults)
        partition_counts.update(local_parts)
        site_counts.update(local_sites)


def run_producers(
    topic: str = KAFKA_TOPIC_3P,
    total_count: int = 300,
    total_rate: float = 150.0,
    anomaly_rate: float = 0.18,
    seed: int = 42,
) -> dict[str, object]:
    """Launch 3 parallel site threads co-partitioned by entity_id into Kafka."""
    num_partitions = _get_topic_partition_count(topic)
    per_site_count = total_count // len(SITES)
    remainder = total_count % len(SITES)
    rate_per_site = total_rate / len(SITES) if total_rate > 0 else 0.0

    gen = ETLEventGenerator(seed=seed, anomaly_rate=anomaly_rate)
    gen_lock = threading.Lock()
    stats_lock = threading.Lock()
    fault_counts: Counter[str] = Counter()
    partition_counts: Counter[int] = Counter()
    site_counts: Counter[str] = Counter()

    threads: list[threading.Thread] = []
    t_start = time.perf_counter()

    for idx, site in enumerate(SITES):
        count_i = per_site_count + (1 if idx < remainder else 0)
        th = threading.Thread(
            target=_site_worker,
            args=(
                site,
                num_partitions,
                topic,
                count_i,
                rate_per_site,
                gen,
                gen_lock,
                stats_lock,
                fault_counts,
                partition_counts,
                site_counts,
            ),
            name=f"producer-{site}",
        )
        threads.append(th)
        th.start()

    for th in threads:
        th.join()

    elapsed = time.perf_counter() - t_start
    total_sent = sum(partition_counts.values())
    actual_eps = total_sent / elapsed if elapsed > 0 else 0.0

    print(f"\n[Producer Summary] topic={topic} (partitions={num_partitions}, key=entity_id)")
    print(f"  Sent: {total_sent} events in {elapsed:.2f}s ({actual_eps:.1f} events/sec)")
    print(f"  Partition distribution: {dict(sorted(partition_counts.items()))}")
    print(f"  Site distribution:      {dict(sorted(site_counts.items()))}")
    print(f"  Fault distribution:     {dict(fault_counts)}")
    return {
        "topic": topic,
        "num_partitions": num_partitions,
        "total_sent": total_sent,
        "elapsed_sec": round(elapsed, 3),
        "throughput_eps": round(actual_eps, 2),
        "partition_counts": dict(sorted(partition_counts.items())),
        "site_counts": dict(sorted(site_counts.items())),
        "fault_counts": dict(fault_counts),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Multi-source ETL Kafka Producer")
    parser.add_argument("--topic", default=KAFKA_TOPIC_3P, help="Kafka topic name")
    parser.add_argument("--count", type=int, default=300, help="Total events to send")
    parser.add_argument("--rate", type=float, default=150.0, help="Target events/sec (0 = max speed)")
    parser.add_argument("--anomaly-rate", type=float, default=0.18, help="Fault injection ratio")
    parser.add_argument("--seed", type=int, default=42, help="Random seed")
    args = parser.parse_args()

    run_producers(
        topic=args.topic,
        total_count=args.count,
        total_rate=args.rate,
        anomaly_rate=args.anomaly_rate,
        seed=args.seed,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
