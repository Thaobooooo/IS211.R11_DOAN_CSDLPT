"""Common ETL event schema and shared configuration for DDBR1103."""

from __future__ import annotations

import json
import os
import zlib
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from typing import Any

SITES: tuple[str, ...] = ("Site_HN", "Site_HCM", "Site_DN")
TABLES: tuple[str, ...] = ("orders", "inventory", "payments")
ETL_STAGES: tuple[str, ...] = ("extract", "transform", "load")
ANOMALY_TYPES: tuple[str, ...] = (
    "normal",
    "missing",
    "duplicate",
    "schema_mismatch",
    "multi_source_conflict",
    "delayed_update",
)

KAFKA_BOOTSTRAP_SERVERS: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC_3P: str = os.getenv("KAFKA_TOPIC_3P", "etl-events")
KAFKA_TOPIC_1P: str = os.getenv("KAFKA_TOPIC_1P", "etl-events-1p")
CITUS_DSN: str = os.getenv(
    "CITUS_DSN",
    "postgresql://postgres:postgres@localhost:5432/etl_monitoring",
)


def partition_for_entity(entity_id: str, num_partitions: int) -> int:
    """Deterministically map entity_id to a Kafka partition (aligned with Citus sharding)."""
    if num_partitions <= 1:
        return 0
    return zlib.crc32(entity_id.encode("utf-8")) % num_partitions


def utc_now_iso() -> str:
    """Return current UTC timestamp in ISO-8601 format."""
    return datetime.now(timezone.utc).isoformat()


@dataclass
class ETLEvent:
    """Represents a single distributed ETL event flowing through Kafka and Citus."""

    event_id: str
    entity_id: str
    source_id: str
    table_name: str
    etl_stage: str
    event_time: str
    ingest_time: str
    schema_version: str = "v1"
    payload: dict[str, Any] = field(default_factory=dict)
    is_anomaly_gt: int = 0
    anomaly_type_gt: str = "normal"

    def partition_key(self) -> str:
        """Return Kafka partition key (`entity_id`) for co-partitioning with Citus shards."""
        return self.entity_id

    def to_json(self) -> str:
        """Serialize event to JSON string."""
        return json.dumps(asdict(self), ensure_ascii=False)

    def to_dict(self) -> dict[str, Any]:
        """Convert event to plain dictionary."""
        return asdict(self)

    @classmethod
    def from_json(cls, raw: str | bytes) -> "ETLEvent":
        """Deserialize an ETLEvent from a JSON string or UTF-8 bytes."""
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8")
        data = json.loads(raw)
        return cls(**data)
