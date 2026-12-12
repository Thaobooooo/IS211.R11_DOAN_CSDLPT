# Hướng dẫn Cài đặt Môi trường & Chạy Phần mềm (DDBR1103)

Tài liệu này hướng dẫn cài đặt, khởi chạy hạ tầng phân tán (Apache Kafka + PostgreSQL Citus), huấn luyện mô hình TGBEM và chạy demo/benchmark hệ thống phát hiện bất thường dữ liệu ETL thời gian thực.

---

## 1. Yêu cầu Hệ thống

- **Hệ điều hành:** Windows 10/11 (khuyến nghị WSL2 cho Docker) hoặc Linux/macOS.
- **Docker Desktop:** Đã cài đặt và bật sẵn (*Engine running*).
- **Python:** Phiên bản **3.10+** (đã kiểm chứng trên Python 3.13 / 3.14).
- **RAM khuyến nghị:** Tối thiểu 8 GB (khuyến nghị 16 GB để chạy mượt cụm Docker gồm Kafka + 3 node Citus).

---

## 2. Khởi chạy Hạ tầng Phân tán (Docker)

Mở terminal tại thư mục gốc dự án (`d:\DOAN_CSDLPT`) và chạy:

```powershell
docker compose -f docker/docker-compose.yml up -d
```

*(Nếu dùng bản cũ, thay `docker compose` bằng `docker-compose`.)*

Đợi khoảng 20–30 giây để cụm khởi động và tự động chạy init:
- `ddbr1103_kafka`: Apache Kafka 3.8.0 (chế độ KRaft, cổng `localhost:9092`).
- `ddbr1103_kafka_init`: Tự động tạo topic `etl-events` (**3 partitions**) và `etl-events-1p` (**1 partition**).
- `ddbr1103_kafka_ui`: Giao diện web giám sát Kafka tại `http://localhost:8080`.
- `citus_coordinator`, `citus_worker_1`, `citus_worker_2`: Cụm PostgreSQL 16 + Citus 12.1 (cổng `localhost:5432`, DB `etl_monitoring`, user/pass: `postgres`/`postgres`).
- `citus_init`: Tự động đăng ký 2 workers và phân mảnh 16 shards (8 shards/worker) cho `etl_events` và `anomaly_alerts` (co-located), cùng reference table `window_metrics`.

Kiểm tra trạng thái container:
```powershell
docker ps -a
```

---

## 3. Cài đặt Môi trường Python

Tạo virtual environment và cài đặt toàn bộ thư viện:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

*(Nếu PowerShell báo lỗi chặn script kích hoạt, chạy trước: `Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass`.)*

Kiểm tra kết nối Kafka + PostgreSQL Citus:
```powershell
python scripts/check_infra.py
```
Kết quả đạt yêu cầu khi xuất hiện `ALL CHECKS PASSED!`.

---

## 4. Sinh Dữ liệu & Huấn luyện Mô hình TGBEM

1. **Sinh tập dữ liệu ETL đa nguồn (12,000 events, tiêm 5 loại lỗi):**
   ```powershell
   python scripts/generate_dataset.py
   ```
   Tạo file `data/synthetic/etl_dataset.jsonl` và `data/synthetic/etl_dataset_summary.json`.

2. **Huấn luyện & so sánh Baselines, Ablations, Static vs Online TGBEM (`5s`, `10s`, `30s`):**
   ```powershell
   python scripts/train_tgbem.py
   ```
   - Lưu trọng số online tốt nhất tại `src/model/weights/tgbem_online.pt`.
   - Lưu bảng chỉ số tại `report/ai_metrics.json`, `report/ai_metrics.csv`.
   - Lưu 4 biểu đồ 300 DPI tại `report/figures/` (`fig1_static_vs_online_metrics.png`, `fig2_window_size_impact.png`, `fig3_per_anomaly_type_recall.png`, `fig5_ablation_and_baselines.png`).

---

## 5. Chạy Hệ thống Real-Time Streaming & Dashboard

1. **Mở Terminal 1 — Khởi chạy Stream Consumer (Online TGBEM -> Citus):**
   ```powershell
   .\.venv\Scripts\Activate.ps1
   python src/streaming/stream_consumer.py --topic etl-events --window-size 10 --slide 2 --idle-timeout 0
   ```

2. **Mở Terminal 2 — Khởi chạy Multi-Source Producers (3 chi nhánh song song):**
   ```powershell
   .\.venv\Scripts\Activate.ps1
   python src/producers/multi_source_producer.py --topic etl-events --count 600 --rate 60 --anomaly-rate 0.18
   ```

3. **Mở Terminal 3 — Khởi chạy Dashboard Giám sát (Streamlit):**
   ```powershell
   .\.venv\Scripts\Activate.ps1
   streamlit run src/dashboard/app.py
   ```
   Truy cập trình duyệt tại `http://localhost:8501` để xem biểu đồ anomaly score, cảnh báo real-time và phân bố shards trên 2 worker Citus.

---

## 6. Chạy Benchmark Hệ thống Phân tán (1 vs 3 Partitions)

Để tái lập toàn bộ số liệu hiệu năng CSDLPT (`Throughput`, `Latency p50/p95/p99`, `Spike 40% anomalies`, đo tốc độ `Co-located JOIN` và kiểm tra `citus_shards`):

```powershell
python scripts/run_benchmarks.py --count 3000
```

Nếu muốn chạy kèm kịch bản thử nghiệm chịu lỗi tắt 1 node worker Citus (`citus_worker_2`):
```powershell
python scripts/run_benchmarks.py --count 3000 --include-fault-tolerance
```

Kết quả được lưu tại:
- `report/system_metrics.json`
- `report/figures/fig4_system_scalability.png`
- `report/EXPERIMENT_SUMMARY.md`

---

## 7. Dọn dẹp sau khi Demo

```powershell
docker compose -f docker/docker-compose.yml down
```
*(Thêm cờ `-v` nếu muốn xóa sạch dữ liệu volume để khởi tạo lại từ đầu.)*
