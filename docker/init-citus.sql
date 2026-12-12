-- Initialize PostgreSQL Citus distributed schema for DDBR1103
-- Idempotent: safe to run multiple times via citus_init container.

CREATE EXTENSION IF NOT EXISTS citus;

-- Register coordinator and 2 worker nodes if not already registered
SELECT citus_set_coordinator_host('citus_coordinator', 5432);

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_dist_node WHERE nodename = 'citus_worker_1' AND nodeport = 5432
    ) THEN
        PERFORM citus_add_node('citus_worker_1', 5432);
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM pg_dist_node WHERE nodename = 'citus_worker_2' AND nodeport = 5432
    ) THEN
        PERFORM citus_add_node('citus_worker_2', 5432);
    END IF;
END $$;

-- Use 16 shards (8 shards per worker) for lightweight local benchmarking
SET citus.shard_count = 16;

-- 1. Distributed Table: raw & processed ETL events sharded by entity_id
CREATE TABLE IF NOT EXISTS etl_events (
    entity_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    source_id TEXT NOT NULL,
    table_name TEXT NOT NULL,
    etl_stage TEXT NOT NULL,
    event_time TIMESTAMPTZ NOT NULL,
    ingest_time TIMESTAMPTZ NOT NULL,
    schema_version TEXT DEFAULT 'v1',
    payload JSONB NOT NULL,
    source_partition INT,
    is_anomaly_gt SMALLINT DEFAULT 0,
    anomaly_type_gt TEXT DEFAULT 'normal',
    PRIMARY KEY (entity_id, event_id)
);

-- 2. Co-located Distributed Table: online TGBEM alerts sharded by entity_id
CREATE TABLE IF NOT EXISTS anomaly_alerts (
    entity_id TEXT NOT NULL,
    alert_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    window_id TEXT NOT NULL,
    source_id TEXT NOT NULL,
    source_partition INT,
    anomaly_score DOUBLE PRECISION NOT NULL,
    predicted_anomaly SMALLINT NOT NULL,
    is_anomaly_gt SMALLINT DEFAULT 0,
    anomaly_type_gt TEXT DEFAULT 'normal',
    latency_ms DOUBLE PRECISION,
    detected_at TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (entity_id, alert_id)
);

-- 3. Reference Table: per-window aggregate metrics for fast dashboard queries
CREATE TABLE IF NOT EXISTS window_metrics (
    window_id TEXT PRIMARY KEY,
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    window_size_sec INT NOT NULL,
    num_events INT NOT NULL,
    num_anomalies INT NOT NULL,
    avg_score DOUBLE PRECISION,
    avg_latency_ms DOUBLE PRECISION,
    throughput_eps DOUBLE PRECISION,
    created_at TIMESTAMPTZ DEFAULT NOW()
);

-- Distribute / reference tables idempotently
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_dist_partition WHERE logicalrelid = 'etl_events'::regclass
    ) THEN
        PERFORM create_distributed_table('etl_events', 'entity_id');
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM pg_dist_partition WHERE logicalrelid = 'anomaly_alerts'::regclass
    ) THEN
        PERFORM create_distributed_table(
            'anomaly_alerts',
            'entity_id',
            colocate_with => 'etl_events'
        );
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM pg_dist_partition WHERE logicalrelid = 'window_metrics'::regclass
    ) THEN
        PERFORM create_reference_table('window_metrics');
    END IF;
END $$;

-- Helpful time-series indexes for dashboard & evaluation queries
CREATE INDEX IF NOT EXISTS idx_etl_events_time ON etl_events (event_time DESC);
CREATE INDEX IF NOT EXISTS idx_anomaly_alerts_time ON anomaly_alerts (detected_at DESC);
