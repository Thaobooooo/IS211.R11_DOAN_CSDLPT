# Experiment Summary (AI + Distributed System) — DDBR1103

## 1. AI Detection, Baseline & Ablation Performance

| Configuration | Window / Slide | GNN | TCN | Precision | Recall | F1-Score | ROC-AUC | Avg Inf (ms) |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| IsolationForest_Baseline | 10s / 2s | No | No | 0.7419 | 1.0000 | 0.8518 | 0.9785 | 28.44 |
| MLP_TCN_NoGNN | 10s / 2s | No | Yes | 0.9848 | 0.9956 | 0.9902 | 0.9994 | 1.92 |
| GNN_Only_NoTCN | 10s / 2s | Yes | No | 0.9825 | 0.9803 | 0.9814 | 0.9998 | 0.77 |
| Static_TGBEM | 60s / 60s | Yes | Yes | 0.9803 | 0.9781 | 0.9792 | 0.9955 | 2.82 |
| Online_TGBEM_5s | 5s / 2s | Yes | Yes | 0.9907 | 0.9365 | 0.9629 | 0.9709 | 2.71 |
| Online_TGBEM_10s | 10s / 2s | Yes | Yes | 0.9848 | 0.9912 | 0.9880 | 0.9996 | 2.95 |
| Online_TGBEM_30s | 30s / 5s | Yes | Yes | 0.9805 | 0.9912 | 0.9859 | 0.9989 | 2.83 |

## 2. Per-Fault Detection Recall (5 ETL Inconsistency Types)

| Model | Missing | Duplicate | Schema Mismatch | Multi-Source Conflict | Delayed Update |
| :--- | :---: | :---: | :---: | :---: | :---: |
| IsolationForest_Baseline | 1.0000 | 1.0000 | 1.0000 | 1.0000 | 1.0000 |
| Static_TGBEM | 1.0000 | 0.9596 | 1.0000 | 0.9302 | 1.0000 |
| Online_TGBEM_10s | 1.0000 | 1.0000 | 1.0000 | 0.9535 | 1.0000 |

## 3. Distributed System Performance (Kafka + Citus)

| Scenario | Topic | Processed | Throughput (ev/s) | p50 (ms) | p95 (ms) | p99 (ms) | Online F1 | Conflict Recall |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1_Partition_Baseline | etl-events-1p | 3000 | 603.20 | 1691.31 | 2410.40 | 2464.02 | 0.9550 | 0.9231 |
| 3_Partitions_Distributed | etl-events | 3000 | 808.64 | 830.34 | 941.69 | 1361.72 | 0.9532 | 0.9444 |
| Spike_Anomaly_40pct | etl-events | 2918 | 807.52 | 805.85 | 1609.20 | 1956.55 | 0.9782 | 0.8866 |

## 4. PostgreSQL Citus Cluster State
- Active workers: `[{'node_name': 'citus_worker_1', 'node_port': 5432}, {'node_name': 'citus_worker_2', 'node_port': 5432}]`
- Shards per worker (`etl_events`): `{'citus_worker_1': 8, 'citus_worker_2': 8}`
- Total events stored in Citus: `13424`
- Total anomaly alerts stored: `3229`

## 5. Citus Distributed Query & Co-located JOIN Latency

| Query Benchmark | Avg (ms) | p95 (ms) | Rows | Citus Plan Info |
| :--- | :---: | :---: | :---: | :--- |
| Colocated_Join_Events_Alerts | 17.155 | 38.294 | 100 | `Task Count: 16` |
| Distributed_Aggregation_By_Site_Fault | 7.537 | 8.072 | 18 | `Task Count: 16` |
| Reference_Table_Window_Metrics | 1.659 | 1.931 | 20 | `Task Count: 1` |

## 6. Citus Worker Fault Tolerance Test
- Stopped worker node: `citus_worker_2`
- Active workers (before -> during outage): `2 -> 2`
- Reference table (`window_metrics`) queryable during outage: `True`
- Distributed table (`etl_events`) query during outage: `failed_without_replication (ConnectionFailure)`
- Cluster recovery time after restart: `1.63s`
