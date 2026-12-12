"""Dynamic dependency graph builder over sliding windows of ETL events."""

from __future__ import annotations

import math
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from typing import Any, Sequence

import numpy as np

from src.common.schema import ETL_STAGES, SITES, TABLES, ETLEvent

FEATURE_DIM = 21
EXPECTED_PAYLOAD_KEYS = ("customer_id", "product_id", "amount", "quantity", "status", "currency")
SITE_INDEX = {name: i for i, name in enumerate(SITES)}
TABLE_INDEX = {name: i for i, name in enumerate(TABLES)}
STAGE_INDEX = {name: i for i, name in enumerate(ETL_STAGES)}


def _parse_iso(ts: str) -> datetime:
    dt = datetime.fromisoformat(ts)
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt


def _safe_float(val: object) -> float | None:
    if isinstance(val, bool) or val is None:
        return None
    if isinstance(val, (int, float)):
        fval = float(val)
        return fval if math.isfinite(fval) else None
    return None


def extract_window_graph(
    events: Sequence[ETLEvent],
) -> tuple[np.ndarray, np.ndarray, np.ndarray, list[str]]:
    """Build node features, normalized adjacency matrix, and ground-truth arrays for a window."""
    n = len(events)
    if n == 0:
        return (
            np.zeros((0, FEATURE_DIM), dtype=np.float32),
            np.zeros((0, 0), dtype=np.float32),
            np.zeros((0,), dtype=np.float32),
            [],
        )

    # Precompute entity/site neighborhoods within the window (without reading ground-truth fields)
    entity_events: dict[str, list[int]] = defaultdict(list)
    site_events: dict[str, list[int]] = defaultdict(list)
    parsed_ingest: list[datetime] = []

    for idx, ev in enumerate(events):
        entity_events[ev.entity_id].append(idx)
        site_events[ev.source_id].append(idx)
        parsed_ingest.append(_parse_iso(ev.ingest_time))

    # Build undirected adjacency matrix A with entity-level and temporal/site edges
    adj = np.zeros((n, n), dtype=np.float32)
    for idxs in entity_events.values():
        for i in range(len(idxs)):
            for j in range(i + 1, len(idxs)):
                u, v = idxs[i], idxs[j]
                adj[u, v] = 1.0
                adj[v, u] = 1.0

    for idxs in site_events.values():
        for i in range(len(idxs) - 1):
            u, v = idxs[i], idxs[i + 1]
            adj[u, v] = 1.0
            adj[v, u] = 1.0

    degrees = adj.sum(axis=1)
    adj_hat = adj + np.eye(n, dtype=np.float32)
    deg_inv_sqrt = np.power(adj_hat.sum(axis=1), -0.5)
    deg_inv_sqrt[np.isinf(deg_inv_sqrt)] = 0.0
    d_mat = np.diag(deg_inv_sqrt)
    adj_norm = (d_mat @ adj_hat @ d_mat).astype(np.float32)

    features = np.zeros((n, FEATURE_DIM), dtype=np.float32)
    labels = np.zeros((n,), dtype=np.float32)
    anomaly_types: list[str] = [""] * n

    # Strictly causal per-window history trackers ordered by ingest_time
    seen_exact_key: dict[tuple[str, str, str], int] = defaultdict(int)
    seen_payload_sig: set[tuple[Any, ...]] = set()
    entity_history: dict[str, list[tuple[str, float | None, Any, datetime]]] = defaultdict(list)

    denom_deg = float(max(1, n - 1))
    causal_order = sorted(range(n), key=lambda i: (parsed_ingest[i], i))

    for idx in causal_order:
        ev = events[idx]
        cur_dt = parsed_ingest[idx]

        if ev.source_id in SITE_INDEX:
            features[idx, SITE_INDEX[ev.source_id]] = 1.0
        if ev.table_name in TABLE_INDEX:
            features[idx, 3 + TABLE_INDEX[ev.table_name]] = 1.0
        if ev.etl_stage in STAGE_INDEX:
            features[idx, 6 + STAGE_INDEX[ev.etl_stage]] = 1.0

        payload = ev.payload if isinstance(ev.payload, dict) else {}
        missing_count = sum(1 for k in EXPECTED_PAYLOAD_KEYS if payload.get(k) is None)
        features[idx, 9] = missing_count / float(len(EXPECTED_PAYLOAD_KEYS))

        amt_val = _safe_float(payload.get("amount"))
        qty_val = _safe_float(payload.get("quantity"))
        status_val = payload.get("status")
        unexpected_keys = any(k not in EXPECTED_PAYLOAD_KEYS for k in payload.keys())
        invalid_amt = ("amount" in payload) and (amt_val is None or amt_val <= 0)
        invalid_qty = ("quantity" in payload) and (qty_val is None or qty_val <= 0)
        schema_drift = (
            ev.schema_version != "v1" or unexpected_keys or invalid_amt or invalid_qty
        )
        features[idx, 10] = 1.0 if schema_drift else 0.0

        delay_sec = max(0.0, (cur_dt - _parse_iso(ev.event_time)).total_seconds())
        features[idx, 11] = math.log1p(delay_sec)
        features[idx, 12] = math.log1p(amt_val) if (amt_val is not None and amt_val > 0) else -1.0
        features[idx, 13] = min(qty_val, 50.0) / 25.0 if (qty_val is not None and qty_val > 0) else -1.0

        exact_key = (ev.entity_id, ev.table_name, ev.etl_stage)
        prior_dup_count = seen_exact_key[exact_key]
        features[idx, 14] = math.log1p(prior_dup_count)

        payload_sig = (
            ev.entity_id,
            ev.source_id,
            ev.table_name,
            ev.etl_stage,
            round(amt_val, 4) if amt_val is not None else None,
            round(qty_val, 4) if qty_val is not None else None,
            status_val if isinstance(status_val, (str, int, float)) else None,
        )
        features[idx, 15] = 1.0 if payload_sig in seen_payload_sig else 0.0

        hist = entity_history[ev.entity_id]
        has_prev = 1.0 if hist else 0.0
        time_since_prev = 0.0
        is_cross_site_conflict = 0.0
        amount_rel_dev = 0.0

        if hist:
            time_since_prev = math.log1p(max(0.0, (cur_dt - hist[-1][3]).total_seconds()))
            for prev_site, prev_amt, prev_status, _ in hist:
                if prev_site != ev.source_id:
                    status_diff = (
                        status_val is not None and prev_status is not None and status_val != prev_status
                    )
                    amt_diff = (
                        amt_val is not None
                        and amt_val > 0
                        and prev_amt is not None
                        and prev_amt > 0
                        and (max(amt_val, prev_amt) / max(1e-6, min(amt_val, prev_amt)) > 1.5)
                    )
                    if status_diff or amt_diff:
                        is_cross_site_conflict = 1.0
                        break
            prev_amts = [h[1] for h in hist if h[1] is not None and h[1] > 0]
            if prev_amts and amt_val is not None and amt_val > 0:
                prev_amt = prev_amts[-1]
                amount_rel_dev = math.log1p(abs(amt_val - prev_amt) / max(1.0, prev_amt))

        features[idx, 16] = is_cross_site_conflict
        features[idx, 17] = amount_rel_dev
        features[idx, 18] = has_prev
        features[idx, 19] = time_since_prev
        features[idx, 20] = degrees[idx] / denom_deg

        # Update causal trackers after extracting features for the current event
        seen_exact_key[exact_key] += 1
        seen_payload_sig.add(payload_sig)
        entity_history[ev.entity_id].append((ev.source_id, amt_val, status_val, cur_dt))

        labels[idx] = float(ev.is_anomaly_gt)
        anomaly_types[idx] = ev.anomaly_type_gt

    return features, adj_norm, labels, anomaly_types


def slice_events_into_windows(
    events: Sequence[ETLEvent],
    window_size_sec: int,
    slide_sec: int,
) -> list[list[ETLEvent]]:
    """Slice time-ordered ETL events into sliding windows based on `ingest_time`."""
    if not events:
        return []

    parsed = sorted(
        ((_parse_iso(ev.ingest_time), ev) for ev in events),
        key=lambda item: item[0],
    )
    t_min = parsed[0][0]
    t_max = parsed[-1][0]

    windows: list[list[ETLEvent]] = []
    win_delta = timedelta(seconds=window_size_sec)
    slide_delta = timedelta(seconds=slide_sec)

    cursor = t_min
    left = 0
    total = len(parsed)

    while cursor <= t_max:
        win_end = cursor + win_delta
        while left < total and parsed[left][0] < cursor:
            left += 1
        right = left
        bucket: list[ETLEvent] = []
        while right < total and parsed[right][0] < win_end:
            bucket.append(parsed[right][1])
            right += 1
        if bucket:
            windows.append(bucket)
        if win_end > t_max:
            break
        cursor += slide_delta

    return windows
