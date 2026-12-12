"""End-to-end distributed system benchmark: 1 vs 3 partitions, latency, throughput & Citus shards."""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import threading
import time
from collections import Counter
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import psycopg2

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from src.common.schema import (  # noqa: E402
    CITUS_DSN,
    KAFKA_TOPIC_1P,
    KAFKA_TOPIC_3P,
)
from src.producers.multi_source_producer import run_producers  # noqa: E402
from src.streaming.stream_consumer import run_consumer  # noqa: E402


def run_pipeline_benchmark(
    name: str,
    topic: str,
    total_count: int,
    anomaly_rate: float,
    seed: int,
    parallel_consumers: int = 1,
) -> dict[str, object]:
    """Run producer and consumer(s) concurrently on a topic and collect end-to-end metrics."""
    print(f"\n=== Running Benchmark: {name} (topic={topic}, consumers={parallel_consumers}, count={total_count}) ===")
    worker_results: list[dict[str, object]] = [{} for _ in range(parallel_consumers)]
    ready_events = [threading.Event() for _ in range(parallel_consumers)]
    prod_done = threading.Event()

    def _consume(idx: int) -> None:
        assigned = [idx] if parallel_consumers > 1 else None
        worker_results[idx] = run_consumer(
            topic=topic,
            window_size_sec=10,
            slide_sec=2,
            max_events=0,
            idle_timeout_sec=15.0,
            auto_offset_reset="latest",
            partitions=assigned,
            ready_event=ready_events[idx],
            producer_done=prod_done,
        )

    c_threads = [
        threading.Thread(target=_consume, args=(i,), name=f"bench-consumer-{name}-{i}")
        for i in range(parallel_consumers)
    ]
    for th in c_threads:
        th.start()
    for ev in ready_events:
        ev.wait(timeout=15.0)
    time.sleep(0.5)

    t_wall_start = time.perf_counter()
    prod_result = run_producers(
        topic=topic,
        total_count=total_count,
        total_rate=0.0,  # Max speed to measure peak throughput
        anomaly_rate=anomaly_rate,
        seed=seed,
    )
    prod_done.set()
    for th in c_threads:
        th.join(timeout=60)
    wall_elapsed = max(1e-3, time.perf_counter() - t_wall_start)

    total_proc = sum(int(r.get("total_processed", 0)) for r in worker_results)
    total_anom = sum(int(r.get("total_anomalies", 0)) for r in worker_results)
    tp = sum(int(r.get("tp", 0)) for r in worker_results)
    fp = sum(int(r.get("fp", 0)) for r in worker_results)
    fn = sum(int(r.get("fn", 0)) for r in worker_results)
    agg_fault_totals: Counter[str] = Counter()
    agg_fault_detected: Counter[str] = Counter()
    for r in worker_results:
        agg_fault_totals.update(r.get("fault_totals", {}))
        agg_fault_detected.update(r.get("fault_detected", {}))

    prec = tp / (tp + fp) if (tp + fp) > 0 else 0.0
    rec = tp / (tp + fn) if (tp + fn) > 0 else 0.0
    online_f1 = (2 * prec * rec / (prec + rec)) if (prec + rec) > 0 else 0.0
    conf_tot = agg_fault_totals.get("multi_source_conflict", 0)
    conf_det = agg_fault_detected.get("multi_source_conflict", 0)
    conflict_recall = (conf_det / conf_tot) if conf_tot > 0 else 0.0

    max_c_elapsed = max((float(r.get("elapsed_sec", 0.0)) for r in worker_results), default=wall_elapsed)
    p50 = float(np.mean([float(r.get("latency_p50_ms", 0.0)) for r in worker_results]))
    p95 = float(np.mean([float(r.get("latency_p95_ms", 0.0)) for r in worker_results]))
    p99 = float(np.mean([float(r.get("latency_p99_ms", 0.0)) for r in worker_results]))

    consumer_result = {
        "topic": topic,
        "parallel_consumers": parallel_consumers,
        "total_processed": total_proc,
        "total_anomalies": total_anom,
        "online_f1": round(online_f1, 4),
        "conflict_recall": round(conflict_recall, 4),
        "elapsed_sec": round(max_c_elapsed, 3),
        "throughput_eps": round(total_proc / max(1e-3, wall_elapsed), 2),
        "latency_p50_ms": round(p50, 2),
        "latency_p95_ms": round(p95, 2),
        "latency_p99_ms": round(p99, 2),
    }

    return {
        "scenario": name,
        "topic": topic,
        "producer": prod_result,
        "consumer": consumer_result,
    }


def query_citus_cluster_stats() -> dict[str, object]:
    conn = psycopg2.connect(CITUS_DSN)
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT node_name, node_port FROM citus_get_active_worker_nodes() ORDER BY node_name;")
            workers = [{"node_name": r[0], "node_port": r[1]} for r in cur.fetchall()]

            cur.execute(
                """
                SELECT nodename, count(*)
                FROM citus_shards
                WHERE table_name = 'etl_events'::regclass
                GROUP BY nodename ORDER BY nodename;
                """
            )
            shards = {r[0]: int(r[1]) for r in cur.fetchall()}

            cur.execute("SELECT count(*) FROM etl_events;")
            total_events = int(cur.fetchone()[0])

            cur.execute("SELECT count(*) FROM anomaly_alerts;")
            total_alerts = int(cur.fetchone()[0])

            return {
                "active_workers": workers,
                "etl_events_shards_per_worker": shards,
                "total_events_stored": total_events,
                "total_alerts_stored": total_alerts,
            }
    finally:
        conn.close()


def generate_system_figure(bench_results: list[dict[str, object]], out_path: Path) -> None:
    out_path.parent.mkdir(parents=True, exist_ok=True)
    plt.rcParams.update({"font.size": 10, "axes.grid": True, "grid.alpha": 0.3})

    b1 = next(r for r in bench_results if r["scenario"] == "1_Partition_Baseline")
    b3 = next(r for r in bench_results if r["scenario"] == "3_Partitions_Distributed")

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(10.0, 4.2), dpi=300)

    # Left: Throughput (events/sec)
    labels = ["Single Partition\n(1p, 1 consumer)", "Entity-Co-Partitioned\n(3p, 3 consumers)"]
    eps_vals = [
        b1["consumer"].get("throughput_eps", 0.0),
        b3["consumer"].get("throughput_eps", 0.0),
    ]
    bars = ax1.bar(labels, eps_vals, width=0.45, color=["#8DA0CB", "#66C2A5"])
    ax1.set_ylabel("End-to-End Throughput (events/sec)")
    ax1.set_title("Pipeline Throughput: 1p vs. 3p Co-Partitioned")
    for bar in bars:
        h = bar.get_height()
        ax1.annotate(f"{h:.1f}", (bar.get_x() + bar.get_width() / 2, h), ha="center", va="bottom", fontsize=9)

    # Right: Latency percentiles (p50, p95, p99)
    pct_labels = ["p50", "p95", "p99"]
    lat_1p = [
        b1["consumer"].get("latency_p50_ms", 0.0),
        b1["consumer"].get("latency_p95_ms", 0.0),
        b1["consumer"].get("latency_p99_ms", 0.0),
    ]
    lat_3p = [
        b3["consumer"].get("latency_p50_ms", 0.0),
        b3["consumer"].get("latency_p95_ms", 0.0),
        b3["consumer"].get("latency_p99_ms", 0.0),
    ]
    x = np.arange(len(pct_labels))
    w = 0.35
    b_l1 = ax2.bar(x - w / 2, lat_1p, w, label="Single Partition (1p)", color="#FC8D62")
    b_l3 = ax2.bar(x + w / 2, lat_3p, w, label="Entity-Co-Partitioned (3p)", color="#4C72B0")
    ax2.set_xticks(x)
    ax2.set_xticklabels(pct_labels)
    ax2.set_ylabel("End-to-End Latency (ms)")
    ax2.set_title("Latency Percentiles (Producer -> Citus)")
    ax2.legend(loc="upper left")
    for grp in (b_l1, b_l3):
        for bar in grp:
            h = bar.get_height()
            ax2.annotate(f"{h:.0f}", (bar.get_x() + bar.get_width() / 2, h), ha="center", va="bottom", fontsize=8)

    fig.tight_layout()
    fig.savefig(out_path)
    plt.close(fig)


def benchmark_citus_queries(iterations: int = 10) -> list[dict[str, object]]:
    """Benchmark Citus co-located JOIN, distributed aggregation, and reference table queries."""
    queries = [
        (
            "Colocated_Join_Events_Alerts",
            """
            SELECT e.entity_id, e.source_id, e.table_name, e.etl_stage,
                   a.anomaly_score, a.anomaly_type_gt
            FROM etl_events e
            JOIN anomaly_alerts a
              ON e.entity_id = a.entity_id AND e.event_id = a.event_id
            ORDER BY a.detected_at DESC
            LIMIT 100;
            """,
        ),
        (
            "Distributed_Aggregation_By_Site_Fault",
            """
            SELECT source_id, anomaly_type_gt, count(*) AS cnt
            FROM etl_events
            GROUP BY source_id, anomaly_type_gt;
            """,
        ),
        (
            "Reference_Table_Window_Metrics",
            """
            SELECT window_id, num_events, num_anomalies, avg_latency_ms, throughput_eps
            FROM window_metrics
            ORDER BY window_end DESC
            LIMIT 20;
            """,
        ),
    ]
    results: list[dict[str, object]] = []
    conn = psycopg2.connect(CITUS_DSN)
    try:
        with conn.cursor() as cur:
            for q_name, sql in queries:
                cur.execute("EXPLAIN " + sql)
                plan_lines = [r[0] for r in cur.fetchall()]
                task_count = next(
                    (line.strip() for line in plan_lines if "Task Count:" in line),
                    plan_lines[0].strip() if plan_lines else "N/A",
                )

                latencies_ms: list[float] = []
                row_count = 0
                for _ in range(iterations):
                    t0 = time.perf_counter()
                    cur.execute(sql)
                    rows = cur.fetchall()
                    latencies_ms.append((time.perf_counter() - t0) * 1000.0)
                    row_count = len(rows)

                results.append(
                    {
                        "query_name": q_name,
                        "iterations": iterations,
                        "rows_returned": row_count,
                        "avg_ms": round(float(np.mean(latencies_ms)), 3),
                        "p95_ms": round(float(np.percentile(latencies_ms, 95)), 3),
                        "citus_plan_info": task_count,
                    }
                )
    finally:
        conn.close()
    return results


def benchmark_fault_tolerance() -> dict[str, object]:
    """Simulate a Citus worker outage (citus_worker_2) and measure recovery."""
    print("\n=== Running Citus Worker Fault Tolerance Test (stop citus_worker_2) ===")
    conn = psycopg2.connect(CITUS_DSN)
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM citus_get_active_worker_nodes();")
            workers_before = int(cur.fetchone()[0])
    finally:
        conn.close()

    workers_during = workers_before
    ref_query_ok = False
    dist_query_status = "unknown"
    recovery_sec = -1.0

    try:
        subprocess.run(["docker", "stop", "citus_worker_2"], check=True, capture_output=True, text=True)
        time.sleep(2.0)

        conn_degraded = psycopg2.connect(CITUS_DSN)
        try:
            with conn_degraded.cursor() as cur:
                try:
                    cur.execute(
                        """
                        SELECT count(*)
                        FROM citus_check_cluster_node_health() h
                        JOIN citus_get_active_worker_nodes() w
                          ON h.to_nodename = w.node_name AND h.to_nodeport = w.node_port
                        WHERE h.result = true;
                        """
                    )
                    workers_during = int(cur.fetchone()[0])
                except Exception:
                    conn_degraded.rollback()
                    cur.execute("SELECT count(*) FROM citus_get_active_worker_nodes();")
                    workers_during = int(cur.fetchone()[0])

                try:
                    cur.execute("SELECT count(*) FROM window_metrics;")
                    cur.fetchone()
                    ref_query_ok = True
                except Exception:
                    conn_degraded.rollback()
                    ref_query_ok = False
                try:
                    cur.execute("SELECT count(*) FROM etl_events;")
                    cur.fetchone()
                    dist_query_status = "succeeded"
                except Exception as exc:
                    conn_degraded.rollback()
                    dist_query_status = f"failed_without_replication ({type(exc).__name__})"
        finally:
            conn_degraded.close()
    finally:
        t_rec_start = time.perf_counter()
        subprocess.run(["docker", "start", "citus_worker_2"], check=False, capture_output=True, text=True)
        for _ in range(30):
            try:
                conn_rec = psycopg2.connect(CITUS_DSN)
                try:
                    with conn_rec.cursor() as cur:
                        cur.execute("SELECT count(*) FROM citus_get_active_worker_nodes();")
                        cnt = int(cur.fetchone()[0])
                        cur.execute("SELECT count(*) FROM etl_events;")
                        cur.fetchone()
                    if cnt >= workers_before:
                        recovery_sec = round(time.perf_counter() - t_rec_start, 2)
                        break
                finally:
                    conn_rec.close()
            except Exception:
                pass
            time.sleep(1.0)

    return {
        "stopped_node": "citus_worker_2",
        "workers_before": workers_before,
        "workers_during_outage": workers_during,
        "reference_table_query_ok": ref_query_ok,
        "distributed_table_query_status": dist_query_status,
        "recovery_sec": recovery_sec,
    }


def write_experiment_summary(
    ai_path: Path,
    sys_data: dict[str, object],
    out_md: Path,
) -> None:
    ai_results = json.loads(ai_path.read_text(encoding="utf-8")) if ai_path.exists() else []
    lines = [
        "# Experiment Summary (AI + Distributed System) — DDBR1103",
        "",
        "## 1. AI Detection, Baseline & Ablation Performance",
        "",
        "| Configuration | Window / Slide | GNN | TCN | Precision | Recall | F1-Score | ROC-AUC | Avg Inf (ms) |",
        "| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |",
    ]
    for r in ai_results:
        use_gnn = "Yes" if r.get("use_gnn", True) else "No"
        use_tcn = "Yes" if r.get("use_tcn", True) else "No"
        lines.append(
            f"| {r['config_name']} | {r['window_size_sec']}s / {r['slide_sec']}s | {use_gnn} | {use_tcn} | "
            f"{r['precision']:.4f} | {r['recall']:.4f} | {r['f1_score']:.4f} | "
            f"{r['roc_auc']:.4f} | {r['avg_inference_ms']:.2f} |"
        )

    fault_keys = ("missing", "duplicate", "schema_mismatch", "multi_source_conflict", "delayed_update")
    compare_names = ("IsolationForest_Baseline", "Static_TGBEM", "Online_TGBEM_10s")
    compare_rows = [r for r in ai_results if r["config_name"] in compare_names]
    if compare_rows:
        lines.extend(
            [
                "",
                "## 2. Per-Fault Detection Recall (5 ETL Inconsistency Types)",
                "",
                "| Model | Missing | Duplicate | Schema Mismatch | Multi-Source Conflict | Delayed Update |",
                "| :--- | :---: | :---: | :---: | :---: | :---: |",
            ]
        )
        for r in compare_rows:
            pfr = r.get("per_fault_recall", {})
            vals = " | ".join(f"{float(pfr.get(k, 0.0)):.4f}" for k in fault_keys)
            lines.append(f"| {r['config_name']} | {vals} |")

    lines.extend(
        [
            "",
            "## 3. Distributed System Performance (Kafka + Citus)",
            "",
            "| Scenario | Topic | Processed | Throughput (ev/s) | p50 (ms) | p95 (ms) | p99 (ms) | Online F1 | Conflict Recall |",
            "| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |",
        ]
    )
    for b in sys_data.get("benchmarks", []):
        c = b["consumer"]
        f1_str = f"{c['online_f1']:.4f}" if "online_f1" in c else "N/A"
        cr_str = f"{c['conflict_recall']:.4f}" if "conflict_recall" in c else "N/A"
        lines.append(
            f"| {b['scenario']} | {b['topic']} | {c.get('total_processed', 0)} | "
            f"{c.get('throughput_eps', 0.0):.2f} | {c.get('latency_p50_ms', 0.0):.2f} | "
            f"{c.get('latency_p95_ms', 0.0):.2f} | {c.get('latency_p99_ms', 0.0):.2f} | "
            f"{f1_str} | {cr_str} |"
        )

    citus = sys_data.get("citus_cluster", {})
    lines.extend(
        [
            "",
            "## 4. PostgreSQL Citus Cluster State",
            f"- Active workers: `{citus.get('active_workers', [])}`",
            f"- Shards per worker (`etl_events`): `{citus.get('etl_events_shards_per_worker', {})}`",
            f"- Total events stored in Citus: `{citus.get('total_events_stored', 0)}`",
            f"- Total anomaly alerts stored: `{citus.get('total_alerts_stored', 0)}`",
        ]
    )

    citus_queries = sys_data.get("citus_queries", [])
    if citus_queries:
        lines.extend(
            [
                "",
                "## 5. Citus Distributed Query & Co-located JOIN Latency",
                "",
                "| Query Benchmark | Avg (ms) | p95 (ms) | Rows | Citus Plan Info |",
                "| :--- | :---: | :---: | :---: | :--- |",
            ]
        )
        for q in citus_queries:
            lines.append(
                f"| {q['query_name']} | {q['avg_ms']:.3f} | {q['p95_ms']:.3f} | "
                f"{q['rows_returned']} | `{q['citus_plan_info']}` |"
            )

    ft = sys_data.get("fault_tolerance")
    if ft:
        lines.extend(
            [
                "",
                "## 6. Citus Worker Fault Tolerance Test",
                f"- Stopped worker node: `{ft['stopped_node']}`",
                f"- Active workers (before -> during outage): `{ft['workers_before']} -> {ft['workers_during_outage']}`",
                f"- Reference table (`window_metrics`) queryable during outage: `{ft['reference_table_query_ok']}`",
                f"- Distributed table (`etl_events`) query during outage: `{ft['distributed_table_query_status']}`",
                f"- Cluster recovery time after restart: `{ft['recovery_sec']}s`",
            ]
        )

    out_md.write_text("\n".join(lines) + "\n", encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser(description="Run DDBR1103 Kafka + Citus Benchmarks")
    parser.add_argument("--count", type=int, default=3000, help="Events per benchmark scenario")
    parser.add_argument(
        "--include-fault-tolerance",
        action="store_true",
        help="Stop/start citus_worker_2 to measure Citus worker fault tolerance & recovery",
    )
    args = parser.parse_args()

    b1 = run_pipeline_benchmark("1_Partition_Baseline", KAFKA_TOPIC_1P, args.count, 0.18, seed=101, parallel_consumers=1)
    b3 = run_pipeline_benchmark("3_Partitions_Distributed", KAFKA_TOPIC_3P, args.count, 0.18, seed=202, parallel_consumers=3)
    b_spike = run_pipeline_benchmark("Spike_Anomaly_40pct", KAFKA_TOPIC_3P, args.count, 0.40, seed=303, parallel_consumers=3)

    citus_stats = query_citus_cluster_stats()
    citus_queries = benchmark_citus_queries(iterations=10)
    sys_data: dict[str, object] = {
        "benchmarks": [b1, b3, b_spike],
        "citus_cluster": citus_stats,
        "citus_queries": citus_queries,
    }
    if args.include_fault_tolerance:
        sys_data["fault_tolerance"] = benchmark_fault_tolerance()

    report_dir = ROOT_DIR / "report"
    report_dir.mkdir(parents=True, exist_ok=True)
    sys_json = report_dir / "system_metrics.json"
    sys_json.write_text(json.dumps(sys_data, indent=2), encoding="utf-8")

    generate_system_figure([b1, b3, b_spike], report_dir / "figures" / "fig4_system_scalability.png")
    write_experiment_summary(
        report_dir / "ai_metrics.json",
        sys_data,
        report_dir / "EXPERIMENT_SUMMARY.md",
    )
    print(f"\nSaved system metrics -> {sys_json}")
    print(f"Saved summary        -> {report_dir / 'EXPERIMENT_SUMMARY.md'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
