"""Distributed ETL event generator and 5-type fault injector for TGBEM."""

from __future__ import annotations

import copy
import random
import uuid
from collections import deque
from datetime import datetime, timedelta, timezone
from typing import Any

from src.common.schema import ETL_STAGES, SITES, TABLES, ETLEvent

ANOMALY_FAULT_TYPES: tuple[str, ...] = (
    "missing",
    "duplicate",
    "schema_mismatch",
    "multi_source_conflict",
    "delayed_update",
)

STATUS_VALUES: tuple[str, ...] = ("pending", "processing", "completed", "paid")


class ETLEventGenerator:
    """Generates normal multi-source ETL events and injects 5 realistic anomaly types."""

    def __init__(self, seed: int = 42, anomaly_rate: float = 0.18) -> None:
        if not 0.0 <= anomaly_rate <= 1.0:
            raise ValueError("anomaly_rate must be between 0.0 and 1.0")
        self.rng = random.Random(seed)
        self.anomaly_rate = anomaly_rate
        self._seq = 0
        self._recent_normal: deque[ETLEvent] = deque(maxlen=250)

    def _next_entity_id(self, table_name: str) -> str:
        prefix = {"orders": "ORD", "inventory": "INV", "payments": "PAY"}[table_name]
        # Reuse existing entities ~45% of the time to build realistic multi-stage / multi-site graphs
        if self._seq > 20 and self.rng.random() < 0.45:
            idx = self.rng.randint(max(1, self._seq - 60), self._seq)
        else:
            self._seq += 1
            idx = self._seq
        return f"{prefix}-{10000 + idx}"

    def _make_normal_payload(self) -> dict[str, Any]:
        return {
            "customer_id": f"CUST-{self.rng.randint(1, 200):04d}",
            "product_id": f"PROD-{self.rng.randint(1, 80):03d}",
            "amount": round(self.rng.uniform(20.0, 2500.0), 2),
            "quantity": self.rng.randint(1, 25),
            "status": self.rng.choice(STATUS_VALUES),
            "currency": "VND",
        }

    def generate_event(
        self,
        source_id: str | None = None,
        now: datetime | None = None,
        force_fault: str | None = None,
    ) -> ETLEvent:
        """Generate a single ETLEvent, optionally forcing a specific fault or normal."""
        if now is None:
            now = datetime.now(timezone.utc)
        if source_id is None:
            source_id = self.rng.choice(SITES)

        fault_type = force_fault
        if fault_type is None:
            if self._recent_normal and self.rng.random() < self.anomaly_rate:
                fault_type = self.rng.choice(ANOMALY_FAULT_TYPES)
            else:
                fault_type = "normal"

        if fault_type == "normal" or not self._recent_normal:
            table_name = self.rng.choice(TABLES)
            etl_stage = self.rng.choice(ETL_STAGES)
            entity_id = self._next_entity_id(table_name)
            ts = now.isoformat()
            event = ETLEvent(
                event_id=f"evt-{uuid.uuid4().hex[:12]}",
                entity_id=entity_id,
                source_id=source_id,
                table_name=table_name,
                etl_stage=etl_stage,
                event_time=ts,
                ingest_time=ts,
                schema_version="v1",
                payload=self._make_normal_payload(),
                is_anomaly_gt=0,
                anomaly_type_gt="normal",
            )
            self._recent_normal.append(event)
            return event

        return self._inject_fault(fault_type, source_id, now)

    def _inject_fault(self, fault_type: str, source_id: str, now: datetime) -> ETLEvent:
        recent_window = list(self._recent_normal)[-20:]
        base = self.rng.choice(recent_window)
        ts = now.isoformat()

        if fault_type == "missing":
            payload = copy.deepcopy(base.payload)
            drop_keys = self.rng.sample(["amount", "customer_id", "product_id", "quantity"], k=2)
            for key in drop_keys:
                payload.pop(key, None)
            return ETLEvent(
                event_id=f"evt-{uuid.uuid4().hex[:12]}",
                entity_id=self._next_entity_id(base.table_name),
                source_id=source_id,
                table_name=base.table_name,
                etl_stage=self.rng.choice(ETL_STAGES),
                event_time=ts,
                ingest_time=ts,
                schema_version="v1",
                payload=payload,
                is_anomaly_gt=1,
                anomaly_type_gt="missing",
            )

        if fault_type == "duplicate":
            return ETLEvent(
                event_id=f"evt-{uuid.uuid4().hex[:12]}",
                entity_id=base.entity_id,
                source_id=base.source_id,
                table_name=base.table_name,
                etl_stage=base.etl_stage,
                event_time=ts,
                ingest_time=ts,
                schema_version=base.schema_version,
                payload=copy.deepcopy(base.payload),
                is_anomaly_gt=1,
                anomaly_type_gt="duplicate",
            )

        if fault_type == "schema_mismatch":
            payload = copy.deepcopy(base.payload)
            val_amount = payload.pop("amount", 100.0)
            payload["total_amt"] = "ERR_NAN" if self.rng.random() < 0.5 else -abs(float(val_amount))
            val_qty = payload.pop("quantity", 1)
            payload["qty"] = str(val_qty)
            return ETLEvent(
                event_id=f"evt-{uuid.uuid4().hex[:12]}",
                entity_id=self._next_entity_id(base.table_name),
                source_id=source_id,
                table_name=base.table_name,
                etl_stage=self.rng.choice(ETL_STAGES),
                event_time=ts,
                ingest_time=ts,
                schema_version="v2_drift",
                payload=payload,
                is_anomaly_gt=1,
                anomaly_type_gt="schema_mismatch",
            )

        if fault_type == "multi_source_conflict":
            other_sites = [s for s in SITES if s != base.source_id]
            conflict_site = self.rng.choice(other_sites)
            payload = copy.deepcopy(base.payload)
            orig_amount = float(payload.get("amount", 100.0))
            payload["amount"] = round(orig_amount * self.rng.uniform(3.5, 9.0), 2)
            payload["status"] = "cancelled" if base.payload.get("status") != "cancelled" else "completed"
            return ETLEvent(
                event_id=f"evt-{uuid.uuid4().hex[:12]}",
                entity_id=base.entity_id,
                source_id=conflict_site,
                table_name=base.table_name,
                etl_stage=base.etl_stage,
                event_time=ts,
                ingest_time=ts,
                schema_version="v1",
                payload=payload,
                is_anomaly_gt=1,
                anomaly_type_gt="multi_source_conflict",
            )

        # delayed_update: event_time lags 15-45s behind ingest_time
        delay_sec = self.rng.uniform(15.0, 45.0)
        delayed_event_time = (now - timedelta(seconds=delay_sec)).isoformat()
        return ETLEvent(
            event_id=f"evt-{uuid.uuid4().hex[:12]}",
            entity_id=base.entity_id,
            source_id=source_id,
            table_name=base.table_name,
            etl_stage=self.rng.choice(ETL_STAGES),
            event_time=delayed_event_time,
            ingest_time=ts,
            schema_version="v1",
            payload=self._make_normal_payload(),
            is_anomaly_gt=1,
            anomaly_type_gt="delayed_update",
        )


def generate_batch_events(
    num_events: int = 12000,
    anomaly_rate: float = 0.18,
    seed: int = 42,
    start_time: datetime | None = None,
    step_ms: int = 200,
) -> list[ETLEvent]:
    """Generate a time-ordered batch of ETL events for offline training & evaluation."""
    if start_time is None:
        start_time = datetime(2026, 12, 1, 8, 0, 0, tzinfo=timezone.utc)
    gen = ETLEventGenerator(seed=seed, anomaly_rate=anomaly_rate)
    events: list[ETLEvent] = []
    for i in range(num_events):
        current_ts = start_time + timedelta(milliseconds=i * step_ms)
        site = SITES[i % len(SITES)]
        events.append(gen.generate_event(source_id=site, now=current_ts))
    return events
