"""Train and evaluate Static vs Online Streaming TGBEM on synthetic ETL dataset."""

from __future__ import annotations

import csv
import json
import sys
import time
from collections import defaultdict, deque
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import torch
import torch.nn as nn
from sklearn.ensemble import IsolationForest
from sklearn.metrics import f1_score, precision_score, recall_score, roc_auc_score

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from src.common.schema import ETLEvent  # noqa: E402
from src.model.graph_builder import (  # noqa: E402
    FEATURE_DIM,
    extract_window_graph,
    slice_events_into_windows,
)
from src.model.tgbem import TGBEMModel  # noqa: E402
from src.producers.fault_injector import ANOMALY_FAULT_TYPES  # noqa: E402


def load_events(jsonl_path: Path) -> list[ETLEvent]:
    events: list[ETLEvent] = []
    with jsonl_path.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                events.append(ETLEvent.from_json(line))
    return events


def prepare_window_tensors(
    windows: list[list[ETLEvent]],
) -> list[tuple[torch.Tensor, torch.Tensor, torch.Tensor, list[str], list[str]]]:
    prepared = []
    for win in windows:
        x_np, adj_np, y_np, types = extract_window_graph(win)
        if len(win) == 0:
            continue
        event_ids = [ev.event_id for ev in win]
        prepared.append(
            (
                torch.from_numpy(x_np),
                torch.from_numpy(adj_np),
                torch.from_numpy(y_np),
                event_ids,
                types,
            )
        )
    return prepared


def predict_on_windows(
    model: TGBEMModel,
    window_tensors: list[tuple[torch.Tensor, torch.Tensor, torch.Tensor, list[str], list[str]]],
) -> tuple[np.ndarray, np.ndarray, list[str], float]:
    """Run sequential evaluation and aggregate predictions once per unique event_id."""
    model.eval()
    history: deque[torch.Tensor] = deque(maxlen=max(1, model.tcn_window - 1))

    event_scores: dict[str, float] = {}
    event_labels: dict[str, int] = {}
    event_types: dict[str, str] = {}
    inf_times_ms: list[float] = []

    with torch.no_grad():
        for x, adj, y, event_ids, types in window_tensors:
            t0 = time.perf_counter()
            logits, g_t = model.forward_window(x, adj, list(history))
            probs = torch.sigmoid(logits).cpu().numpy()
            inf_times_ms.append((time.perf_counter() - t0) * 1000.0)
            history.append(g_t.detach())

            y_np = y.cpu().numpy()
            for idx, eid in enumerate(event_ids):
                score = float(probs[idx])
                # Keep max anomaly score across overlapping sliding windows
                if eid not in event_scores or score > event_scores[eid]:
                    event_scores[eid] = score
                event_labels[eid] = int(y_np[idx])
                event_types[eid] = types[idx]

    ordered_ids = list(event_scores.keys())
    scores_arr = np.array([event_scores[eid] for eid in ordered_ids], dtype=np.float32)
    labels_arr = np.array([event_labels[eid] for eid in ordered_ids], dtype=np.int32)
    types_list = [event_types[eid] for eid in ordered_ids]
    avg_inf_ms = float(np.mean(inf_times_ms)) if inf_times_ms else 0.0
    return scores_arr, labels_arr, types_list, avg_inf_ms


def find_best_threshold(
    labels: np.ndarray,
    scores: np.ndarray,
    low: float = 0.25,
    high: float = 0.85,
    steps: int = 25,
) -> float:
    best_thr = float((low + high) / 2.0)
    best_f1 = -1.0
    for thr in np.linspace(low, high, steps):
        preds = (scores >= thr).astype(np.int32)
        f1 = f1_score(labels, preds, zero_division=0)
        if f1 > best_f1:
            best_f1 = f1
            best_thr = float(thr)
    return round(best_thr, 4)


def compute_metrics(
    labels: np.ndarray,
    scores: np.ndarray,
    types: list[str],
    threshold: float,
    avg_inf_ms: float,
) -> dict[str, object]:
    preds = (scores >= threshold).astype(np.int32)
    per_fault_recall: dict[str, float] = {}
    for fault in ANOMALY_FAULT_TYPES:
        mask = np.array([t == fault for t in types], dtype=bool)
        if mask.any():
            per_fault_recall[fault] = round(float(preds[mask].mean()), 4)
        else:
            per_fault_recall[fault] = 0.0

    return {
        "threshold": threshold,
        "precision": round(float(precision_score(labels, preds, zero_division=0)), 4),
        "recall": round(float(recall_score(labels, preds, zero_division=0)), 4),
        "f1_score": round(float(f1_score(labels, preds, zero_division=0)), 4),
        "roc_auc": round(float(roc_auc_score(labels, scores)), 4),
        "avg_inference_ms": round(avg_inf_ms, 3),
        "num_test_events": int(len(labels)),
        "per_fault_recall": per_fault_recall,
    }


def evaluate_isolation_forest(
    train_events: list[ETLEvent],
    val_events: list[ETLEvent],
    test_events: list[ETLEvent],
    window_size_sec: int = 10,
    slide_sec: int = 2,
) -> dict[str, object]:
    """Evaluate unsupervised Isolation Forest baseline on causal window node features."""
    train_wins = prepare_window_tensors(slice_events_into_windows(train_events, window_size_sec, slide_sec))
    val_wins = prepare_window_tensors(slice_events_into_windows(val_events, window_size_sec, slide_sec))
    test_wins = prepare_window_tensors(slice_events_into_windows(test_events, window_size_sec, slide_sec))

    x_train = np.concatenate([w[0].numpy() for w in train_wins], axis=0)
    iso = IsolationForest(n_estimators=150, contamination=0.18, random_state=42, n_jobs=-1)
    iso.fit(x_train)

    def _predict_windows(wins: list[tuple[torch.Tensor, torch.Tensor, torch.Tensor, list[str], list[str]]]):
        event_scores: dict[str, float] = {}
        event_labels: dict[str, int] = {}
        event_types: dict[str, str] = {}
        inf_times_ms: list[float] = []
        for x, _, y, event_ids, types in wins:
            t0 = time.perf_counter()
            raw_scores = -iso.decision_function(x.numpy())
            inf_times_ms.append((time.perf_counter() - t0) * 1000.0)
            y_np = y.numpy()
            for idx, eid in enumerate(event_ids):
                sc = float(raw_scores[idx])
                if eid not in event_scores or sc > event_scores[eid]:
                    event_scores[eid] = sc
                event_labels[eid] = int(y_np[idx])
                event_types[eid] = types[idx]
        ordered = list(event_scores.keys())
        return (
            np.array([event_scores[eid] for eid in ordered], dtype=np.float32),
            np.array([event_labels[eid] for eid in ordered], dtype=np.int32),
            [event_types[eid] for eid in ordered],
            float(np.mean(inf_times_ms)) if inf_times_ms else 0.0,
        )

    val_scores, val_labels, _, _ = _predict_windows(val_wins)
    lo, hi = float(np.percentile(val_scores, 5)), float(np.percentile(val_scores, 98))
    best_thr = find_best_threshold(val_labels, val_scores, low=lo, high=hi, steps=40)

    test_scores, test_labels, test_types, avg_inf_ms = _predict_windows(test_wins)
    metrics = compute_metrics(test_labels, test_scores, test_types, best_thr, avg_inf_ms)
    metrics.update(
        {
            "config_name": "IsolationForest_Baseline",
            "window_size_sec": window_size_sec,
            "slide_sec": slide_sec,
            "num_train_windows": len(train_wins),
            "num_test_windows": len(test_wins),
            "use_gnn": False,
            "use_tcn": False,
        }
    )
    return metrics


def train_and_evaluate_config(
    name: str,
    train_events: list[ETLEvent],
    val_events: list[ETLEvent],
    test_events: list[ETLEvent],
    window_size_sec: int,
    slide_sec: int,
    epochs: int = 16,
    lr: float = 2e-3,
    use_gnn: bool = True,
    use_tcn: bool = True,
    save_weights_path: Path | None = None,
) -> dict[str, object]:
    torch.manual_seed(42)
    np.random.seed(42)

    train_wins = prepare_window_tensors(slice_events_into_windows(train_events, window_size_sec, slide_sec))
    val_wins = prepare_window_tensors(slice_events_into_windows(val_events, window_size_sec, slide_sec))
    test_wins = prepare_window_tensors(slice_events_into_windows(test_events, window_size_sec, slide_sec))

    # Scale epochs upward for coarse/static windows so Static_TGBEM converges fully
    effective_epochs = max(epochs, min(50, int(1200 / max(1, len(train_wins)))))

    # Compute positive class weight from training set
    all_y = torch.cat([w[2] for w in train_wins])
    pos_count = float(all_y.sum().item())
    neg_count = float(all_y.numel() - pos_count)
    pos_weight = torch.tensor([min(6.0, neg_count / max(1.0, pos_count))], dtype=torch.float32)

    model = TGBEMModel(
        in_dim=FEATURE_DIM,
        hidden_dim=64,
        tcn_window=8,
        dropout=0.2,
        use_gnn=use_gnn,
        use_tcn=use_tcn,
    )
    optimizer = torch.optim.Adam(model.parameters(), lr=lr, weight_decay=1e-4)
    criterion = nn.BCEWithLogitsLoss(pos_weight=pos_weight)

    best_val_f1 = -1.0
    best_state = None
    best_thr = 0.5

    for epoch in range(1, effective_epochs + 1):
        model.train()
        history: deque[torch.Tensor] = deque(maxlen=max(1, model.tcn_window - 1))
        total_loss = 0.0

        for x, adj, y, _, _ in train_wins:
            optimizer.zero_grad()
            logits, g_t = model.forward_window(x, adj, list(history))
            loss = criterion(logits, y)
            loss.backward()
            torch.nn.utils.clip_grad_norm_(model.parameters(), max_norm=2.0)
            optimizer.step()
            history.append(g_t.detach())
            total_loss += float(loss.item())

        val_scores, val_labels, _, _ = predict_on_windows(model, val_wins)
        thr = find_best_threshold(val_labels, val_scores)
        val_f1 = float(f1_score(val_labels, (val_scores >= thr).astype(np.int32), zero_division=0))

        if val_f1 > best_val_f1:
            best_val_f1 = val_f1
            best_thr = thr
            best_state = {k: v.cpu().clone() for k, v in model.state_dict().items()}

        if epoch in (1, effective_epochs // 2, effective_epochs):
            avg_loss = total_loss / max(1, len(train_wins))
            print(f"  [{name}] Epoch {epoch:02d}/{effective_epochs} | loss={avg_loss:.4f} | val_f1={val_f1:.4f} (thr={thr})")

    assert best_state is not None
    model.load_state_dict(best_state)

    if save_weights_path is not None:
        save_weights_path.parent.mkdir(parents=True, exist_ok=True)
        torch.save(
            {
                "config": {
                    "in_dim": FEATURE_DIM,
                    "hidden_dim": 64,
                    "tcn_window": 8,
                    "dropout": 0.2,
                    "use_gnn": use_gnn,
                    "use_tcn": use_tcn,
                    "window_size_sec": window_size_sec,
                    "slide_sec": slide_sec,
                },
                "threshold": best_thr,
                "state_dict": best_state,
            },
            save_weights_path,
        )
        print(f"  Saved online TGBEM weights -> {save_weights_path}")

    test_scores, test_labels, test_types, avg_inf_ms = predict_on_windows(model, test_wins)
    metrics = compute_metrics(test_labels, test_scores, test_types, best_thr, avg_inf_ms)
    metrics.update(
        {
            "config_name": name,
            "window_size_sec": window_size_sec,
            "slide_sec": slide_sec,
            "num_train_windows": len(train_wins),
            "num_test_windows": len(test_wins),
            "use_gnn": use_gnn,
            "use_tcn": use_tcn,
        }
    )
    return metrics


def generate_ai_figures(results: list[dict[str, object]], figures_dir: Path) -> None:
    figures_dir.mkdir(parents=True, exist_ok=True)
    plt.rcParams.update({"font.size": 10, "axes.grid": True, "grid.alpha": 0.3})

    # Fig 1: Static Baseline vs Online Streaming (10s)
    static_m = next(r for r in results if r["config_name"] == "Static_TGBEM")
    online_m = next(r for r in results if r["config_name"] == "Online_TGBEM_10s")
    metric_keys = ["precision", "recall", "f1_score", "roc_auc"]
    metric_labels = ["Precision", "Recall", "F1-Score", "ROC-AUC"]

    x = np.arange(len(metric_keys))
    width = 0.35
    fig, ax = plt.subplots(figsize=(7.5, 4.5), dpi=300)
    b1 = ax.bar(x - width / 2, [static_m[k] for k in metric_keys], width, label="Static TGBEM (Batch)", color="#4C72B0")
    b2 = ax.bar(x + width / 2, [online_m[k] for k in metric_keys], width, label="Online TGBEM (10s Window)", color="#DD8452")
    ax.set_xticks(x)
    ax.set_xticklabels(metric_labels)
    ax.set_ylim(0.0, 1.12)
    ax.set_ylabel("Score")
    ax.set_title("Static vs. Online Streaming TGBEM Detection Performance")
    ax.legend(loc="lower right")
    for bars in (b1, b2):
        for bar in bars:
            h = bar.get_height()
            ax.annotate(f"{h:.3f}", (bar.get_x() + bar.get_width() / 2, h), ha="center", va="bottom", fontsize=8.5)
    fig.tight_layout()
    fig.savefig(figures_dir / "fig1_static_vs_online_metrics.png")
    plt.close(fig)

    # Fig 2: Window Size Impact (5s, 10s, 30s)
    online_cfgs = [r for r in results if str(r["config_name"]).startswith("Online_TGBEM_")]
    win_labels = [f"{r['window_size_sec']}s" for r in online_cfgs]
    f1_vals = [r["f1_score"] for r in online_cfgs]
    auc_vals = [r["roc_auc"] for r in online_cfgs]
    inf_vals = [r["avg_inference_ms"] for r in online_cfgs]

    fig, ax1 = plt.subplots(figsize=(7.5, 4.5), dpi=300)
    ax1.plot(win_labels, f1_vals, marker="o", linewidth=2, label="F1-Score", color="#2B8CBE")
    ax1.plot(win_labels, auc_vals, marker="s", linewidth=2, label="ROC-AUC", color="#1B9E77")
    ax1.set_ylim(0.5, 1.05)
    ax1.set_xlabel("Sliding Window Size")
    ax1.set_ylabel("Detection Score")

    ax2 = ax1.twinx()
    ax2.bar(win_labels, inf_vals, alpha=0.25, width=0.35, color="#D95F02", label="Inference Time (ms)")
    ax2.set_ylabel("Avg Window Inference Time (ms)")

    lines1, labels1 = ax1.get_legend_handles_labels()
    lines2, labels2 = ax2.get_legend_handles_labels()
    ax1.legend(lines1 + lines2, labels1 + labels2, loc="lower left")
    ax1.set_title("Impact of Sliding Window Size on Accuracy & Inference Latency")
    fig.tight_layout()
    fig.savefig(figures_dir / "fig2_window_size_impact.png")
    plt.close(fig)

    # Fig 3: Per-Anomaly Type Recall (Static vs Online 10s)
    fault_names = list(ANOMALY_FAULT_TYPES)
    short_names = ["Missing", "Duplicate", "Schema\nMismatch", "Multi-Source\nConflict", "Delayed\nUpdate"]
    x_f = np.arange(len(fault_names))
    fig, ax = plt.subplots(figsize=(8.2, 4.5), dpi=300)
    s_rec = [static_m["per_fault_recall"][f] for f in fault_names]
    o_rec = [online_m["per_fault_recall"][f] for f in fault_names]
    b1 = ax.bar(x_f - width / 2, s_rec, width, label="Static TGBEM", color="#4C72B0")
    b2 = ax.bar(x_f + width / 2, o_rec, width, label="Online TGBEM (10s)", color="#55A868")
    ax.set_xticks(x_f)
    ax.set_xticklabels(short_names)
    ax.set_ylim(0.0, 1.12)
    ax.set_ylabel("Detection Recall")
    ax.set_title("Per-Fault Detection Recall Across 5 ETL Inconsistency Types")
    ax.legend(loc="lower right")
    for bars in (b1, b2):
        for bar in bars:
            h = bar.get_height()
            ax.annotate(f"{h:.2f}", (bar.get_x() + bar.get_width() / 2, h), ha="center", va="bottom", fontsize=8)
    fig.tight_layout()
    old_fig3 = figures_dir / "fig3_per_anomaly_type_f1.png"
    if old_fig3.exists():
        old_fig3.unlink()
    fig.savefig(figures_dir / "fig3_per_anomaly_type_recall.png")
    plt.close(fig)

    # Fig 5: Ablation & Baseline Comparison
    ablation_order = [
        ("IsolationForest_Baseline", "Isolation\nForest"),
        ("MLP_TCN_NoGNN", "MLP+TCN\n(No GNN)"),
        ("GNN_Only_NoTCN", "GNN Only\n(No TCN)"),
        ("Static_TGBEM", "Static\nTGBEM"),
        ("Online_TGBEM_10s", "Online\nTGBEM (10s)"),
    ]
    ab_models = [next(r for r in results if r["config_name"] == key) for key, _ in ablation_order]
    ab_labels = [lbl for _, lbl in ablation_order]
    x_a = np.arange(len(ab_models))
    w_a = 0.20
    fig, ax = plt.subplots(figsize=(9.2, 4.6), dpi=300)
    b_p = ax.bar(x_a - 1.5 * w_a, [m["precision"] for m in ab_models], w_a, label="Precision", color="#4C72B0")
    b_r = ax.bar(x_a - 0.5 * w_a, [m["recall"] for m in ab_models], w_a, label="Recall", color="#55A868")
    b_f = ax.bar(x_a + 0.5 * w_a, [m["f1_score"] for m in ab_models], w_a, label="F1-Score", color="#DD8452")
    b_u = ax.bar(x_a + 1.5 * w_a, [m["roc_auc"] for m in ab_models], w_a, label="ROC-AUC", color="#8172B3")
    ax.set_xticks(x_a)
    ax.set_xticklabels(ab_labels)
    ax.set_ylim(0.0, 1.15)
    ax.set_ylabel("Score")
    ax.set_title("Ablation Study & Baseline Comparison (10s/2s Streaming Evaluation)")
    ax.legend(loc="lower right", ncol=2)
    for grp in (b_p, b_r, b_f, b_u):
        for bar in grp:
            h = bar.get_height()
            ax.annotate(f"{h:.2f}", (bar.get_x() + bar.get_width() / 2, h), ha="center", va="bottom", fontsize=7)
    fig.tight_layout()
    fig.savefig(figures_dir / "fig5_ablation_and_baselines.png")
    plt.close(fig)


def main() -> int:
    dataset_path = ROOT_DIR / "data" / "synthetic" / "etl_dataset.jsonl"
    if not dataset_path.exists():
        raise FileNotFoundError(f"Dataset not found: {dataset_path}. Run generate_dataset.py first.")

    events = load_events(dataset_path)
    n = len(events)
    n_train = int(n * 0.60)
    n_val = int(n * 0.20)
    train_events = events[:n_train]
    val_events = events[n_train : n_train + n_val]
    test_events = events[n_train + n_val :]
    print(f"Loaded {n} events -> train={len(train_events)}, val={len(val_events)}, test={len(test_events)}")

    results: list[dict[str, object]] = []

    print("\n--- Evaluating IsolationForest_Baseline (window=10s, slide=2s) ---")
    iso_res = evaluate_isolation_forest(train_events, val_events, test_events, window_size_sec=10, slide_sec=2)
    results.append(iso_res)
    print(
        f"  [Test] P={iso_res['precision']} | R={iso_res['recall']} | "
        f"F1={iso_res['f1_score']} | AUC={iso_res['roc_auc']} | inf={iso_res['avg_inference_ms']}ms"
    )

    configs = [
        ("MLP_TCN_NoGNN", 10, 2, False, True, None),
        ("GNN_Only_NoTCN", 10, 2, True, False, None),
        ("Static_TGBEM", 60, 60, True, True, None),
        ("Online_TGBEM_5s", 5, 2, True, True, None),
        ("Online_TGBEM_10s", 10, 2, True, True, ROOT_DIR / "src" / "model" / "weights" / "tgbem_online.pt"),
        ("Online_TGBEM_30s", 30, 5, True, True, None),
    ]

    for cfg_name, win_sec, slide_sec, use_gnn, use_tcn, w_path in configs:
        print(f"\n--- Training & Evaluating {cfg_name} (window={win_sec}s, slide={slide_sec}s, gnn={use_gnn}, tcn={use_tcn}) ---")
        res = train_and_evaluate_config(
            name=cfg_name,
            train_events=train_events,
            val_events=val_events,
            test_events=test_events,
            window_size_sec=win_sec,
            slide_sec=slide_sec,
            epochs=8,
            use_gnn=use_gnn,
            use_tcn=use_tcn,
            save_weights_path=w_path,
        )
        results.append(res)
        print(
            f"  [Test] P={res['precision']} | R={res['recall']} | "
            f"F1={res['f1_score']} | AUC={res['roc_auc']} | inf={res['avg_inference_ms']}ms"
        )

    report_dir = ROOT_DIR / "report"
    report_dir.mkdir(parents=True, exist_ok=True)
    json_path = report_dir / "ai_metrics.json"
    json_path.write_text(json.dumps(results, indent=2), encoding="utf-8")

    csv_path = report_dir / "ai_metrics.csv"
    fieldnames = [
        "config_name",
        "window_size_sec",
        "slide_sec",
        "use_gnn",
        "use_tcn",
        "threshold",
        "precision",
        "recall",
        "f1_score",
        "roc_auc",
        "avg_inference_ms",
        "num_test_events",
    ]
    with csv_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        for r in results:
            writer.writerow({k: r[k] for k in fieldnames})

    generate_ai_figures(results, report_dir / "figures")
    sys_json_path = report_dir / "system_metrics.json"
    if sys_json_path.exists():
        from scripts.run_benchmarks import write_experiment_summary  # noqa: E402

        sys_data = json.loads(sys_json_path.read_text(encoding="utf-8"))
        write_experiment_summary(json_path, sys_data, report_dir / "EXPERIMENT_SUMMARY.md")

    print(f"\nSaved AI metrics -> {json_path}, {csv_path}")
    print(f"Saved 4 figures  -> {report_dir / 'figures'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
