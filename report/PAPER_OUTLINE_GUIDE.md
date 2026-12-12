# Dàn ý Hướng dẫn Viết Bài báo Khoa học (IEEE Transactions, 6–8 trang) — DDBR1103

> **Lưu ý quy định môn học (Mục V & VI — PDF Yêu cầu):**
> Báo cáo cuối kỳ phải do **nhóm sinh viên tự viết bằng tiếng Anh** (độ dài 6–8 trang theo template Word/LaTeX `Transactions-template-and-instructions-on-how-to-create-your-article-formatted (4).docx`), **không dùng AI viết thay**. Tài liệu này chỉ đóng vai trò **dàn ý cấu trúc, ánh xạ bảng số liệu & biểu đồ** để 2 thành viên (Dương Đình Thảo & Lê Nguyễn Thanh Vân) tự triển khai bài viết nhanh và chặt chẽ.

- **Tên đề tài:** *Real-Time Data Inconsistency Detection in Distributed ETL Pipelines Using Temporal Graph Embeddings*
- **Base paper:** M. M. Bhavani et al., *"Temporal dependency modeling of data inconsistencies in AI-driven ETL systems using graph-based embeddings," Scientific Reports* (Nature Portfolio, Q1), July 2026. DOI: `https://doi.org/10.1038/s41598-026-58928-7`
- **Nguồn số liệu đối chiếu:** `report/EXPERIMENT_SUMMARY.md`, `report/ai_metrics.json`, `report/system_metrics.json`

---

## Cấu trúc Đề xuất (6–8 trang IEEE 2 cột)

### Title, Authors & Abstract (~0.4 trang)
- **Authors:** Dương Đình Thảo, Lê Nguyễn Thanh Vân (University of Information Technology — VNU-HCM).
- **Abstract (1 đoạn ngắn ~150–200 từ):**
  - Nêu bài toán: mất nhất quán dữ liệu trong đường ống ETL phân tán thời gian thực.
  - Nêu khoảng trống (research gap): TGBEM gốc chỉ chạy theo lô tĩnh (*batch/static*).
  - Tóm tắt giải pháp: Kiến trúc **Apache Kafka (3 partitions, co-partitioned by `entity_id`) → Sliding-Window Causal Dynamic Graph → Online TGBEM (GraphSAGE-style GNN + Dilated Causal TCN) → PostgreSQL Citus (1 coordinator + 2 workers, 16 shards)**.
  - Chèn 2–3 con số nổi bật nhất từ `report/EXPERIMENT_SUMMARY.md` (ví dụ: `Online_TGBEM_10s` đạt `F1 = 0.9880`, `ROC-AUC = 0.9996`, inference `< 3 ms/window`; mở rộng `1p → 3p` tăng Throughput và giảm Latency).
- **Keywords:** Distributed ETL, Data Inconsistency Detection, Temporal Graph Embeddings, Apache Kafka, PostgreSQL Citus, Real-Time Streaming.

### I. Introduction (~0.8 trang)
- Bối cảnh hệ thống ETL đa nguồn phân tán và 5 dạng lỗi mất nhất quán thường gặp: *missing, duplicate, schema mismatch, multi-source conflict, delayed update*.
- Hạn chế của phương pháp kiểm thử truyền thống (rule-based) và mô hình batch/static (phát hiện lỗi muộn sau khi dữ liệu đã nạp).
- **3 đóng góp chính (bullet points):**
  1. Thiết kế kiến trúc streaming phân tán đồng bộ khóa phân mảnh (*co-partitioning* theo `entity_id`) giữa Kafka và PostgreSQL Citus.
  2. Xây dựng bộ trích xuất **21 đặc trưng nhân quả (strictly causal)** sắp xếp theo `ingest_time` kết hợp mô hình **Online TGBEM (GNN + TCN)** chạy suy luận theo cửa sổ trượt.
  3. Thực nghiệm đánh giá toàn diện cả **2 góc độ**: AI (*baselines, ablation, 5-fault recall, window size*) và CSDLPT (*1p vs 3p scalability, co-located JOIN, Citus worker fault tolerance*).

### II. Related Work (~0.7 trang)
- Nhóm 1: Kiểm thử chất lượng dữ liệu trong ETL phân tán (rule-based vs ML/Isolation Forest).
- Nhóm 2: Biểu diễn đồ thị động theo thời gian (TGN, TGAT, TGBEM 2026) — nêu rõ nghiên cứu của Bhavani et al. (2026) là nền tảng trực tiếp và giải thích khoảng trống khi chuyển từ *static batch* sang *online streaming*.
- Nhóm 3: Hạ tầng xử lý luồng & CSDL phân tán (Apache Kafka partitioning, Citus sharding/co-location).

### III. System Architecture & Distributed Design (~1.3 trang)
- **Kiến trúc 5 tầng:** (1) Multi-source Python Producers + 5-type Fault Injector → (2) Apache Kafka KRaft (3 partitions) → (3) Sliding-Window Consumer & Dynamic Graph Builder → (4) Online TGBEM Inference → (5) PostgreSQL Citus + Streamlit Dashboard.
- **Sơ đồ kiến trúc:** Dùng sơ đồ ASCII trong `README.md` vẽ lại gọn trên Draw.io/Figma hoặc chèn ảnh chất lượng cao.
- **Trọng tâm CSDLPT (nên nhấn mạnh):**
  - *Co-partitioning:* Cả Kafka (`entity_id` via CRC32) và Citus (`entity_id`) dùng chung khóa phân mảnh → đảm bảo sự kiện của cùng một thực thể luôn đi vào cùng partition để phát hiện `duplicate` và `multi_source_conflict` chính xác, đồng thời giảm overhead cross-shard.
  - *Schema Citus (`docker/init-citus.sql`):* Trình bày 3 loại bảng (**Distributed Table** `etl_events`, **Co-located Table** `anomaly_alerts`, **Reference Table** `window_metrics`) với 16 shards chia đều 8/8 cho 2 workers.
  - Ghi chú ngắn việc tinh gọn kiến trúc từ Debezium/Flink (trong giai đoạn khảo sát) sang Kafka + Python Consumer để tránh bottleneck connector và tối ưu tài nguyên nhóm 2 thành viên.

### IV. Methodology: Causal Dynamic Graph & Online TGBEM (~1.3 trang)
- **Cấu trúc đồ thị động theo cửa sổ trượt (`src/model/graph_builder.py`):**
  - Node = ETL event trong cửa sổ; Edge = *entity-level edges* (cùng `entity_id`) + *temporal/site edges* (sự kiện liên tiếp cùng `source_id`).
  - Trình bày ngắn gọn bảng 21 đặc trưng nhân quả (categorical one-hot, `missing_ratio`, `schema_drift_flag`, `delay_log`, `amount_log`, `qty_norm`, `prior_dup_count`, `exact_payload_dup`, `has_prev`, `time_since_prev`, `is_cross_site_conflict`, `amount_rel_dev`, `degree_norm`...) — nhấn mạnh **tất cả chỉ dùng quá khứ theo `ingest_time` và không dùng nhãn ground truth**.
- **Kiến trúc Online TGBEM (`src/model/tgbem.py`):**
  - 2 tầng GraphSAGE-style residual `GraphConvLayer`: $H' = \sigma(X W_{\text{self}} + \hat{A} X W_{\text{neigh}})$.
  - 2 tầng Dilated Causal TCN (`dilation = 1, 2`, `kernel_size = 3`) đọc chuỗi embedding đồ thị $g_{t-W+1}\dots g_t$.
  - Fusion MLP trên $[h_{t,i} \parallel c_t]$ xuất logit bất thường; suy luận stateful bằng `deque` lưu lịch sử $g_t$.
- **Huấn luyện & chọn ngưỡng:** Chia train/val/test `60%/20%/20%` theo thứ tự thời gian (không shuffle), `BCEWithLogitsLoss(pos_weight=...)`, tối ưu threshold trên tập Validation.

### V. Experimental Results & Analysis (~2.0 trang)
- **A. Experimental Setup:** Mô tả máy chạy, Docker Compose (`Kafka 3.8.0` + `PostgreSQL 16 / Citus 12.1`), tập dữ liệu `12,000` events (`etl_dataset.jsonl`, tỷ lệ lỗi ~18.2%).
- **B. Static vs. Online TGBEM & Window Size Impact:**
  - Chèn **Table I** (từ `EXPERIMENT_SUMMARY.md` Mục 1).
  - Chèn **`report/figures/fig1_static_vs_online_metrics.png`** và **`report/figures/fig2_window_size_impact.png`**.
  - Phân tích đánh đổi giữa kích thước cửa sổ (`5s`, `10s`, `30s`) và độ chính xác / độ trễ suy luận.
- **C. Per-Fault Detection Recall (5 Types):**
  - Chèn **Table II** (Mục 2 `EXPERIMENT_SUMMARY.md`).
  - Chèn **`report/figures/fig3_per_anomaly_type_recall.png`**.
- **D. Baseline & Ablation Study:**
  - Chèn **`report/figures/fig5_ablation_and_baselines.png`**.
  - **Cách diễn giải trung thực (rất quan trọng khi phản biện):** So sánh `IsolationForest_Baseline` (`F1 = 0.8518`, `28.44 ms`) với nhóm neural (`F1 > 0.98`, `< 3 ms`). Giải thích rõ lý do `MLP_TCN_NoGNN` (`F1 = 0.9902`) xấp xỉ/nhỉnh nhẹ `Online_TGBEM_10s` (`F1 = 0.9880`, nhưng `TGBEM` có `ROC-AUC = 0.9996` cao hơn `0.9994`): vì bộ 21 đặc trưng nhân quả đã mã hóa sẵn một phần thông tin lân cận đồ thị (`prior_dup_count`, `is_cross_site_conflict`, `degree_norm`), nên lớp GNN chủ yếu giúp mượt hóa quyết định và cải thiện xếp hạng tổng thể (`ROC-AUC`) cũng như `multi_source_conflict` khi đặc trưng thưa.
- **E. Distributed System Scalability, Citus Queries & Fault Tolerance:**
  - Chèn **Table III** (Mục 3 `EXPERIMENT_SUMMARY.md`: `1_Partition_Baseline`, `3_Partitions_Distributed`, `Spike_Anomaly_40pct` — gồm cả `Throughput`, `p50/p95/p99`, `Online F1`, `Conflict Recall`).
  - Chèn **`report/figures/fig4_system_scalability.png`**.
  - Chèn **Table IV** (Mục 5: Citus Co-located JOIN, Distributed Aggregation, Reference Table latency + plan `Task Count`).
  - Chèn kết quả **Fault Tolerance** (Mục 6): số worker khỏe mạnh trước/trong khi tắt `citus_worker_2`, trạng thái query Reference Table vs Distributed Table (`replication_factor=1` nên shard trên node tắt tạm gián đoạn cho đến khi node bật lại), và thời gian khôi phục (`recovery_sec`).

### VI. Discussion & Limitations (~0.4 trang)
- Hạn chế 1: Thực nghiệm chạy trên dữ liệu tổng hợp có kiểm soát; hướng mở rộng sẽ đánh giá thêm trên dữ liệu công khai (ví dụ NAB hoặc dữ liệu thực từ đối tác).
- Hạn chế 2: Chạy đơn máy cục bộ qua Docker Compose và chưa bật shard replication (`citus.shard_replication_factor = 1`) → khi 1 worker node ngừng hoạt động, `window_metrics` (reference table) vẫn đọc được nhưng bảng phân mảnh mất tính sẵn sàng tạm thời cho đến khi node hồi phục.
- Hạn chế 3: Các đặc trưng nhân quả đã tiền tính toán thông tin đồ thị khiến khoảng cách F1 giữa `MLP+TCN` và `GNN+TCN` thu hẹp.

### VII. Conclusion & Future Work (~0.3 trang)
- Tóm tắt lại đóng góp & số liệu cốt lõi.
- Hướng phát triển: triển khai đa máy thực tế, bật replication trên Citus, thử nghiệm trên benchmark real-world streaming và tự động cập nhật mô hình khi gặp *concept drift*.

### References (~0.3 trang)
- Ghi nguồn đầy đủ theo định dạng IEEE (ưu tiên: Base paper Bhavani et al. *Scientific Reports* 2026, TGN, TGAT, Apache Kafka, PostgreSQL Citus, PyTorch, Isolation Forest, Numenta NAB nếu có nhắc tới).
