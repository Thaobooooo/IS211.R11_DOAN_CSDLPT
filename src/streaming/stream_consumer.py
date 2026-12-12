"""Kafka sliding-window consumer running Online TGBEM and persisting to PostgreSQL Citus."""

from __future__ import annotations

import argparse
import json
import sys
import time
import uuid
from collections import Counter, deque
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import psycopg2
from kafka import KafkaConsumer, TopicPartition
from psycopg2.extras import execute_values

ROOT_DIR = Path(__file__).resolve().parent.parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from src.common.schema import (  # noqa: E402
    CITUS_DSN,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC_3P,
    ETLEvent,
)
from src.model.tgbem import TGBEMOnlineDetector  # noqa: E402

DEFAULT_WEIGHTS = ROOT_DIR / "src" / "model" / "weights" / "tgbem_online.pt"


def _parse_iso(ts: str) -> datetime:
    dt = datetime.fromisoformat(ts)
    return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)


def _persist_window(
    conn: psycopg2.extensions.connection,
    window_id: str,
    window_start: datetime,
    window_end: datetime,
    window_size_sec: int,
    new_items: list[tuple[ETLEvent, int, float, int, float]],
    throughput_eps: float,
) -> None:
    """Persist newly scored events, anomaly alerts, and window metrics into Citus."""
    if not new_items:
        return

    event_rows = []
    alert_rows = []
    scores = []
    latencies = []
    anomaly_count = 0

    for ev, partition, score, pred, latency_ms in new_items:
        scores.append(score)
        latencies.append(latency_ms)
        if pred == 1:
            anomaly_count += 1
        event_rows.append(
            (
                ev.entity_id,
                ev.event_id,
                ev.source_id,
                ev.table_name,
                ev.etl_stage,
                ev.event_time,
                ev.ingest_time,
                ev.schema_version,
                json.dumps(ev.payload, ensure_ascii=False),
                partition,
                ev.is_anomaly_gt,
                ev.anomaly_type_gt,
            )
        )
        if pred == 1:
            alert_rows.append(
                (
                    ev.entity_id,
                    f"alt-{uuid.uuid4().hex[:12]}",
                    ev.event_id,
                    window_id,
                    ev.source_id,
                    partition,
                    float(score),
                    int(pred),
                    ev.is_anomaly_gt,
                    ev.anomaly_type_gt,
                    float(latency_ms),
                )
            )

    with conn.cursor() as cur:
        execute_values(
            cur,
            """
            INSERT INTO etl_events (
                entity_id, event_id, source_id, table_name, etl_stage,
                event_time, ingest_time, schema_version, payload,
                source_partition, is_anomaly_gt, anomaly_type_gt
            ) VALUES %s
            ON CONFLICT (entity_id, event_id) DO NOTHING
            """,
            event_rows,
        )
        if alert_rows:
            execute_values(
                cur,
                """
                INSERT INTO anomaly_alerts (
                    entity_id, alert_id, event_id, window_id, source_id,
                    source_partition, anomaly_score, predicted_anomaly,
                    is_anomaly_gt, anomaly_type_gt, latency_ms
                ) VALUES %s
                ON CONFLICT (entity_id, alert_id) DO NOTHING
                """,
                alert_rows,
            )
        cur.execute(
            """
            INSERT INTO window_metrics (
                window_id, window_start, window_end, window_size_sec,
                num_events, num_anomalies, avg_score, avg_latency_ms, throughput_eps
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (window_id) DO NOTHING
            """,
            (
                window_id,
                window_start,
                window_end,
                window_size_sec,
                len(new_items),
                anomaly_count,
                float(np.mean(scores)),
                float(np.mean(latencies)),
                float(throughput_eps),
            ),
        )
    conn.commit()


def run_consumer(
    topic: str = KAFKA_TOPIC_3P,
    window_size_sec: int = 10,
    slide_sec: int = 2,
    max_events: int = 0,
    idle_timeout_sec: float = 8.0,
    group_id: str | None = None,
    weights_path: str | Path = DEFAULT_WEIGHTS,
    threshold_override: float | None = None,
    auto_offset_reset: str = "earliest",
    partitions: list[int] | None = None,
    ready_event: object | None = None,
    producer_done: object | None = None,
    max_window_nodes: int = 250,
) -> dict[str, object]:
    """Consume Kafka ETL stream, score sliding windows with TGBEM, and write to Citus."""
    detector = TGBEMOnlineDetector(weights_path, threshold_override=threshold_override)

    consumer = KafkaConsumer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=None,
        enable_auto_commit=False,
        consumer_timeout_ms=500,
    )
    target_parts = partitions if partitions is not None else sorted(consumer.partitions_for_topic(topic) or {0})
    tps = [TopicPartition(topic, p) for p in target_parts]
    consumer.assign(tps)
    if auto_offset_reset == "latest":
        consumer.seek_to_end(*tps)
    else:
        consumer.seek_to_beginning(*tps)

    conn = psycopg2.connect(CITUS_DSN)
    if ready_event is not None and hasattr(ready_event, "set"):
        ready_event.set()

    # Buffer stores (mono_ts, partition, ETLEvent)
    window_buf: deque[tuple[float, int, ETLEvent]] = deque(maxlen=max_window_nodes)
    scored_ids: set[str] = set()
    all_latencies: list[float] = []
    total_processed = 0
    total_anomalies = 0
    tp = 0
    fp = 0
    fn = 0
    fault_totals: Counter[str] = Counter()
    fault_detected: Counter[str] = Counter()

    t_start = time.perf_counter()
    last_msg_mono = time.monotonic()
    last_slide_mono = time.monotonic()
    unscored_since_flush = 0
    empty_polls_after_done = 0

    def flush_window() -> None:
        nonlocal total_processed, total_anomalies, tp, fp, fn, unscored_since_flush
        now_mono = time.monotonic()
        cutoff = now_mono - window_size_sec
        while window_buf and window_buf[0][0] < cutoff:
            window_buf.popleft()

        if not window_buf:
            unscored_since_flush = 0
            return

        events = [item[2] for item in window_buf]
        partitions_list = [item[1] for item in window_buf]
        scores, _ = detector.score_window(events)
        done_utc = datetime.now(timezone.utc)

        new_items: list[tuple[ETLEvent, int, float, int, float]] = []
        for idx, ev in enumerate(events):
            if ev.event_id in scored_ids:
                continue
            scored_ids.add(ev.event_id)
            score = float(scores[idx])
            pred = 1 if score >= detector.threshold else 0
            latency_ms = max(0.5, (done_utc - _parse_iso(ev.ingest_time)).total_seconds() * 1000.0)
            all_latencies.append(latency_ms)
            new_items.append((ev, partitions_list[idx], score, pred, latency_ms))
            total_processed += 1
            total_anomalies += pred
            if pred == 1 and ev.is_anomaly_gt == 1:
                tp += 1
            elif pred == 1 and ev.is_anomaly_gt == 0:
                fp += 1
            elif pred == 0 and ev.is_anomaly_gt == 1:
                fn += 1
            if ev.is_anomaly_gt == 1:
                fault_totals[ev.anomaly_type_gt] += 1
                if pred == 1:
                    fault_detected[ev.anomaly_type_gt] += 1

        unscored_since_flush = 0

        if new_items:
            elapsed = max(1e-3, time.perf_counter() - t_start)
            win_id = f"win-{uuid.uuid4().hex[:10]}"
            win_start = datetime.fromtimestamp(done_utc.timestamp() - window_size_sec, tz=timezone.utc)
            _persist_window(
                conn=conn,
                window_id=win_id,
                window_start=win_start,
                window_end=done_utc,
                window_size_sec=window_size_sec,
                new_items=new_items,
                throughput_eps=total_processed / elapsed,
            )

    try:
        print(
            f"[Consumer] Listening topic='{topic}', partitions={target_parts}, "
            f"window={window_size_sec}s, slide={slide_sec}s, max_nodes={max_window_nodes}, "
            f"threshold={detector.threshold}"
        )
        while True:
            records_map = consumer.poll(timeout_ms=500, max_records=250)
            now_mono = time.monotonic()

            if records_map:
                last_msg_mono = now_mono
                empty_polls_after_done = 0
                for tp_key, records in records_map.items():
                    for msg in records:
                        ev = ETLEvent.from_json(msg.value)
                        window_buf.append((now_mono, tp_key.partition, ev))
                        unscored_since_flush += 1
            elif producer_done is not None and hasattr(producer_done, "is_set") and producer_done.is_set():
                empty_polls_after_done += 1

            if (unscored_since_flush >= 100) or (
                unscored_since_flush > 0 and now_mono - last_slide_mono >= slide_sec
            ):
                flush_window()
                last_slide_mono = now_mono

            if max_events > 0 and total_processed >= max_events:
                break
            if empty_polls_after_done >= 2:
                flush_window()
                break
            if idle_timeout_sec > 0 and (now_mono - last_msg_mono >= idle_timeout_sec):
                flush_window()
                if max_events == 0 or total_processed > 0:
                    break
    finally:
        if unscored_since_flush > 0:
            flush_window()
        consumer.close()
        conn.close()

    total_elapsed = max(1e-3, time.perf_counter() - t_start)
    p50 = float(np.percentile(all_latencies, 50)) if all_latencies else 0.0
    p95 = float(np.percentile(all_latencies, 95)) if all_latencies else 0.0
    p99 = float(np.percentile(all_latencies, 99)) if all_latencies else 0.0
    eps = total_processed / total_elapsed
    precision = tp / (tp + fp) if (tp + fp) > 0 else 0.0
    recall = tp / (tp + fn) if (tp + fn) > 0 else 0.0
    online_f1 = (2 * precision * recall / (precision + recall)) if (precision + recall) > 0 else 0.0
    conflict_total = fault_totals.get("multi_source_conflict", 0)
    conflict_det = fault_detected.get("multi_source_conflict", 0)
    conflict_recall = (conflict_det / conflict_total) if conflict_total > 0 else 0.0

    summary = {
        "topic": topic,
        "total_processed": total_processed,
        "total_anomalies": total_anomalies,
        "elapsed_sec": round(total_elapsed, 3),
        "throughput_eps": round(eps, 2),
        "latency_p50_ms": round(p50, 2),
        "latency_p95_ms": round(p95, 2),
        "latency_p99_ms": round(p99, 2),
        "tp": tp,
        "fp": fp,
        "fn": fn,
        "online_f1": round(online_f1, 4),
        "conflict_recall": round(conflict_recall, 4),
        "fault_totals": dict(fault_totals),
        "fault_detected": dict(fault_detected),
    }
    print(f"[Consumer Summary] {summary}")
    return summary


def main() -> int:
    parser = argparse.ArgumentParser(description="Online TGBEM Kafka Stream Consumer")
    parser.add_argument("--topic", default=KAFKA_TOPIC_3P)
    parser.add_argument("--window-size", type=int, default=10)
    parser.add_argument("--slide", type=int, default=2)
    parser.add_argument("--max-events", type=int, default=0, help="0 = run until idle timeout")
    parser.add_argument("--idle-timeout", type=float, default=10.0, help="Seconds of inactivity before exit (0 = never)")
    parser.add_argument("--group-id", default=None)
    parser.add_argument("--weights", default=str(DEFAULT_WEIGHTS))
    parser.add_argument("--threshold", type=float, default=None)
    args = parser.parse_args()

    run_consumer(
        topic=args.topic,
        window_size_sec=args.window_size,
        slide_sec=args.slide,
        max_events=args.max_events,
        idle_timeout_sec=args.idle_timeout,
        group_id=args.group_id,
        weights_path=args.weights,
        threshold_override=args.threshold,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
