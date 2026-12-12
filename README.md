# Đồ án Môn Cơ sở Dữ liệu Phân tán (CSDLPT) — Mã đề tài: DDBR1103

## Real-Time Data Inconsistency Detection in Distributed ETL Pipelines Using Temporal Graph Embeddings

Dự án triển khai và mở rộng mô hình **TGBEM (Temporal Graph-Based Embedding Model)** theo hướng **Xử lý luồng dữ liệu thời gian thực (Real-time Streaming)** trên hạ tầng **Apache Kafka (3 Partitions)** và **PostgreSQL + Citus (1 Coordinator + 2 Workers)** nhằm phát hiện trực tuyến 5 loại mất nhất quán dữ liệu trong các luồng ETL đa nguồn.

- **Nhóm thực hiện (2 thành viên):** Dương Đình Thảo & Lê Nguyễn Thanh Vân
- **Tài liệu hướng dẫn & phân công:** [docs/HUONG_LAM_DO_AN.md](docs/HUONG_LAM_DO_AN.md)
- **Hướng dẫn cài đặt & chạy phần mềm:** [docs/INSTALL_AND_RUN.md](docs/INSTALL_AND_RUN.md)
- **Tổng hợp kết quả thực nghiệm:** [report/EXPERIMENT_SUMMARY.md](report/EXPERIMENT_SUMMARY.md)

---

## 1. Thông tin Bài báo Nền tảng (Base Paper)

- **Tên bài báo:** *Temporal dependency modeling of data inconsistencies in AI-driven ETL systems using graph-based embeddings*
- **Tác giả:** M. Monica Bhavani, G. Sumathy, R. Deeptha, G. Indumathi, P. Selvarani
- **Nơi xuất bản:** *Scientific Reports* (Nature Portfolio — Q1), tháng 7/2026
- **DOI:** [https://doi.org/10.1038/s41598-026-58928-7](https://doi.org/10.1038/s41598-026-58928-7)
- **Link Open-Access chính thức:** [https://www.nature.com/articles/s41598-026-58928-7](https://www.nature.com/articles/s41598-026-58928-7)

> Xem thêm tài nguyên tham khảo trong [docs/REFERENCES.md](docs/REFERENCES.md).

---

## 2. Kiến trúc Tổng quan Hệ thống

```text
+------------------------------------------+
|  1. Multi-Source Python Producers        |
|  (Site_HN, Site_HCM, Site_DN + 5 Faults) |
+--------------------+---------------------+
                     | Events (JSON)
                     v
+------------------------------------------+
|  2. Apache Kafka (KRaft, 3 Partitions)   |
|  Co-partitioned by entity_id (0, 1, 2)   |
+--------------------+---------------------+
                     | Sliding Window (10s, slide 2s)
                     v
+------------------------------------------+
|  3. Python Stream Consumer &             |
|     Dynamic Graph Builder                |
+--------------------+---------------------+
                     | Dynamic Graph Snapshot + History
                     v
+------------------------------------------+
|  4. Online TGBEM Inference (PyTorch)     |
|  GNN (Spatial) + TCN (Temporal)          |
|  -> Anomaly Score & Real-Time Alerts     |
+---------+--------------------+-----------+
          |                    |
          v                    v
+-------------------+  +-------------------+
| 5a. PostgreSQL    |  | 5b. Streamlit     |
| Citus (2 Workers, |  | Real-Time         |
| 16 Shards)        |  | Dashboard         |
+-------------------+  +-------------------+
```

---

## 3. Cấu trúc Thư mục Dự án

```text
DOAN_CSDLPT/
├── README.md
├── requirements.txt
├── docker/
│   ├── docker-compose.yml     # Kafka (KRaft) + Kafka UI + Citus (1 coord + 2 workers)
│   └── init-citus.sql         # Distributed, Co-located & Reference tables (16 shards)
├── docs/
│   ├── HUONG_LAM_DO_AN.md     # Lộ trình & phân công nhóm 2 thành viên
│   ├── INSTALL_AND_RUN.md     # Hướng dẫn cài đặt môi trường & chạy phần mềm
│   └── REFERENCES.md          # Bài báo nền tảng, dataset & thư viện
├── data/
│   └── synthetic/             # etl_dataset.jsonl (12,000 events) & summary
├── src/
│   ├── common/                # Schema ETLEvent & cấu hình dùng chung
│   ├── producers/             # 3 site producers & bộ tiêm 5 loại lỗi
│   ├── model/                 # Dynamic Graph Builder, TGBEM (GNN+TCN) & weights (.pt)
│   ├── streaming/             # Kafka Sliding-Window Consumer ghi Citus
│   └── dashboard/             # Giao diện giám sát Streamlit 1 màn hình
├── scripts/
│   ├── check_infra.py         # Kiểm tra kết nối Kafka (3p) & Citus (2 workers)
│   ├── generate_dataset.py    # Sinh tập dữ liệu thực nghiệm 12,000 events
│   ├── train_tgbem.py         # Huấn luyện & đánh giá Static, Online, Ablation & Baselines
│   └── run_benchmarks.py      # Benchmark CSDLPT (1 vs 3p, co-located JOIN, fault tolerance)
└── report/
    ├── EXPERIMENT_SUMMARY.md  # Tổng hợp bảng số liệu AI + Ablation + CSDLPT
    ├── ai_metrics.json / .csv # Kết quả đánh giá mô hình & ablation
    ├── system_metrics.json    # Kết quả đo hiệu năng hệ thống phân tán
    └── figures/               # Các biểu đồ 300 DPI phục vụ bài báo
```
