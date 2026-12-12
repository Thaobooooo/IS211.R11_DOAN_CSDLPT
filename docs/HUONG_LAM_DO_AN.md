# Hướng dẫn Thực hiện Đồ án CSDLPT — Hướng 2: Real-time Streaming TGBEM (Nhóm 2 thành viên)

Tài liệu này cụ thể hóa lộ trình thực hiện đồ án môn **Cơ sở dữ liệu phân tán (CSDLPT)** — Mã đề tài **DDBR1103**: *Real-Time Data Inconsistency Detection in Distributed ETL Pipelines Using Temporal Graph Embeddings*, được tối ưu hóa cho **nhóm 2 thành viên** (Dương Đình Thảo & Lê Nguyễn Thanh Vân) theo đúng các cột mốc trên Google Sheet theo dõi và quy định của môn học.

---

## 1. Vì sao Hướng 2 phù hợp với môn CSDL Phân tán & Nhóm 2 thành viên?

Bài báo gốc chạy TGBEM theo lô tĩnh (*batch/static*): gom hết dữ liệu xong mới dựng đồ thị và suy luận. Khi đưa vào bối cảnh **hệ thống ETL phân tán thời gian thực**, đề tài chạm đúng 3 bài toán cốt lõi của CSDLPT:

1. **Phân mảnh & Định tuyến dữ liệu (Partitioning & Sharding):**
   - Dữ liệu đến từ nhiều site/nguồn độc lập (Site A, Site B, Site C).
   - Apache Kafka chia partition theo `source_id` hoặc `entity_id`; CSDL phân tán (**PostgreSQL + Citus**) phân mảnh dữ liệu sự kiện và kết quả cảnh báo theo shard key tương ứng qua các worker node.
2. **Xử lý Bất đồng bộ & Độ trễ mạng (Asynchronous & Out-of-Order Events):**
   - Trong môi trường phân tán, gói tin từ các site không đến cùng lúc → phát sinh *delayed updates* và *multi-source conflicts*.
   - Cơ chế **Sliding Window + Watermark** gom sự kiện theo thời gian thực thành đồ thị động (*Dynamic Graph Snapshots*) trước khi đưa vào TGBEM.
3. **Tính nhất quán dữ liệu (Data Consistency) & Chịu lỗi:**
   - Mô hình AI đóng vai trò lớp giám sát chất lượng (*Data Quality Guard*) phát hiện ngay lúc luồng ETL đang chạy xem bản ghi giữa các site có mâu thuẫn khóa, sai schema hay trễ đồng bộ không, thay vì đợi cuối ngày mới kiểm tra.

> **Ghi chú tinh gọn kiến trúc (so với đề xuất ban đầu trên Sheet):**
> Trước đây nhóm dự kiến dùng **Debezium CDC + Apache Flink**, nhưng thực tế triển khai phát sinh lỗi trễ đồng bộ connector Debezium và cụm Flink + Kafka + Java connector quá nặng cho nhóm 2 thành viên. Do đó, nhóm tinh gọn thành **3 Python Producers (đa nguồn + tiêm lỗi) → Apache Kafka (3 partitions) → Python Sliding-Window Stream Consumer → Online TGBEM → PostgreSQL Citus**. Cách này nhẹ tài nguyên, giữ nguyên 100% tính chất phân tán, loại bỏ bottleneck connector và tích hợp trực tiếp với PyTorch TGBEM.

---

## 2. Kiến trúc 5 Tầng Tinh gọn (Cho nhóm 2 thành viên)

| Tầng | Thành phần | Nhiệm vụ chính | Thư mục code |
| :--- | :--- | :--- | :--- |
| **1. Nguồn phân tán** | Multi-Source Python Producers | Giả lập 3 nguồn dữ liệu độc lập đẩy event liên tục vào Kafka, kèm bộ tiêm lỗi (*Fault Injector*) tạo các ca *missing / duplicate / schema mismatch / multi-source conflict / delayed update*. | `src/producers/` |
| **2. Message Broker** | Apache Kafka (Docker) | Nhận luồng sự kiện qua topic `etl-events` chia **3 partitions**; đảm bảo thứ tự trong từng partition và khả năng xử lý song song. | `docker/` |
| **3. Stream & Graph Builder** | Python Stream Consumer | Đọc luồng từ Kafka theo **Sliding Window** (cửa sổ 10–30 giây, bước trượt 2–5 giây), chuyển các bản ghi trong cửa sổ thành đồ thị phụ thuộc thực thể (*Dynamic Graph Snapshot*). | `src/streaming/` |
| **4. Mô hình Online TGBEM** | GNN + TCN Inference | **GNN** trích xuất biểu diễn cấu trúc của snapshot hiện tại; **TCN** đọc chuỗi embedding qua $W$ cửa sổ gần nhất để xuất điểm bất thường (*anomaly score*) ngay lập tức. | `src/model/` & `notebooks/` |
| **5. Lưu trữ Phân tán & UI** | PostgreSQL Citus + Streamlit tối giản | Lưu dữ liệu hợp lệ và log bất thường vào **PostgreSQL + Citus** (1 coordinator + 2 worker nodes; *dự phòng: MongoDB Sharded/Replica nếu máy RAM yếu*). Dashboard **Streamlit 1 màn hình** hiển thị cảnh báo real-time và chụp hình đưa vào bài báo. | `src/dashboard/` & `docker/` |

---

## 3. Lộ trình Thực hiện Khớp 5 Nội dung trên Sheet (Nước rút 07/12 – 16/12/2026)

Lộ trình ánh xạ trực tiếp với **Phần 1 (`DDBR1103_CONTENT`)** trên Google Sheet của thầy:

### Nội dung 1 & Nội dung 2 (Hạn 03/11 & 10/11/2026 — Đã hoàn thành 100%)
- **Nội dung 1:** Khảo sát hiện trạng, tổng quan bài toán mất nhất quán dữ liệu trong ETL phân tán, phân tích bài báo nền tảng TGBEM (*Scientific Reports*, 07/2026) và xác định research gap (chuyển từ batch/static sang real-time streaming).
- **Nội dung 2:** Nghiên cứu kiến trúc ETL phân tán (Kafka partitioning, cơ chế sliding window, cách biểu diễn luồng ETL thành đồ thị phụ thuộc theo thời gian).

### Nội dung 3 (Hạn gốc 24/11 — Cần chốt dứt điểm trong ngày 07/12 – 09/12/2026)
*Mục tiêu: Dựng hạ tầng phân tán và thông luồng thu thập/streaming dữ liệu.*
- Viết `docker/docker-compose.yml` chạy cụm **Apache Kafka (3 partitions)** và **PostgreSQL + Citus (1 coordinator + 2 worker nodes)**; thiết kế bảng phân mảnh (`distributed tables`) theo shard key (`source_id` / `entity_id`).
- Hoàn thiện `src/producers/`: 3 producer chạy song song (replay dữ liệu hoặc sinh luồng tổng hợp tốc độ cao) + tiêm 5 loại lỗi kèm nhãn *ground truth*.
- Hoàn thiện `src/streaming/`: Python Kafka Consumer đọc đa partition, gom **Sliding Window** và đẩy bản ghi/snapshot sẵn sàng cho bước dựng đồ thị.

### Nội dung 4 (Hạn 08/12 — Cần hoàn thiện trong 08/12 – 11/12/2026)
*Mục tiêu: Xây dựng Dynamic Graph Builder, huấn luyện & tích hợp Online TGBEM + Dashboard tối giản.*
- Tái lập bản **Static TGBEM** (baseline) trên Google Colab (`notebooks/`), kiểm tra `Data availability` / `Code availability` của bài báo gốc để dùng đúng cấu trúc dữ liệu/đặc trưng.
- Huấn luyện mô hình TGBEM (GNN + TCN), xuất trọng số `.pt` / `.pth` đưa vào `src/model/` để chạy **Online Inference** trên từng snapshot cửa sổ trượt mà không cần train lại.
- Ghi kết quả phân loại (`normal` / `anomaly`, `anomaly_score`, `source_partition`, `latency_ms`) xuống PostgreSQL Citus.
- Dựng Dashboard Streamlit tối giản (`src/dashboard/`): 1 màn hình duy nhất hiển thị lưu lượng theo nguồn/partition, biểu đồ anomaly score real-time, danh sách cảnh báo mới nhất và phân bố dữ liệu trên các worker/shard của Citus.

### Nội dung 5 (Hạn 16/12/2026 — Chạy thực nghiệm & Viết báo cáo 11/12 – 16/12/2026)
*Mục tiêu: Đo đạc đầy đủ 2 góc độ (AI + CSDLPT), tự viết bài báo tiếng Anh 6–8 trang và làm slide.*
1. **Đánh giá chất lượng phát hiện bất thường (AI):**
   - So sánh **Static TGBEM (baseline) vs Online Streaming TGBEM** qua các chỉ số: **Precision, Recall, F1-score, ROC-AUC** trên các loại lỗi (*missing, duplicate, schema mismatch, multi-source conflict, delayed update*).
   - Khảo sát ảnh hưởng của kích thước cửa sổ trượt (*Window Size*: `5s`, `10s`, `30s`).
2. **Đánh giá hiệu năng hệ thống phân tán (CSDLPT):**
   - **Latency (độ trễ xử lý end-to-end):** `p50`, `p95`, `p99` (ms) từ lúc Producer gửi tới lúc mô hình ghi cảnh báo vào Citus xong.
   - **Throughput:** số bản ghi/giây (*events/sec*) khi tăng từ `1 partition/consumer` lên `3 partitions/consumers`.
   - **Fault tolerance:** tắt thử 1 worker node của Citus hoặc tăng đột biến tốc độ tiêm lỗi để kiểm chứng tính sẵn sàng và độ ổn định của pipeline.
3. **Hoàn thiện báo cáo & slide:** Xuất biểu đồ vào `report/`, tự viết bài báo khoa học tiếng Anh (6–8 trang) và chuẩn bị slide demo.

---

## 4. Phân công Công việc (Nhóm 2 thành viên: Dương Đình Thảo & Lê Nguyễn Thanh Vân)

Vì nhóm chỉ có **2 thành viên**, công việc được chia rõ làm 2 mảng song song (1 người nắm Hạ tầng CSDLPT + Streaming, 1 người nắm Mô hình TGBEM + Thực nghiệm AI + Dashboard tối giản) và cùng hợp tác ở chặng tích hợp & viết báo cáo:

### Thành viên 1 — Hạ tầng CSDLPT & Streaming Pipeline
- **Hạ tầng Docker & CSDLPT (`docker/`):** Dựng `docker-compose.yml` cho Apache Kafka (3 partitions) + PostgreSQL Citus (1 coordinator + 2 workers); thiết kế schema và chiến lược phân mảnh (`create_distributed_table`).
- **Producers & Fault Injection (`src/producers/`):** Viết 3 producer chạy song song + bộ tiêm 5 loại lỗi chuẩn có gắn ground truth.
- **Stream Consumer & Sliding Window (`src/streaming/`):** Code Python Consumer đọc từ Kafka, quản lý cửa sổ trượt + watermark, chuyển dữ liệu cho module TGBEM và ghi log kết quả vào Citus.
- **Đo đạc hiệu năng CSDLPT:** Chạy kịch bản đo Latency (`p50/p95/p99`), Throughput (`1 vs 3 partitions`), và Fault Tolerance (tắt 1 node worker).
- **Báo cáo & Tài liệu:** Viết mục *System Architecture, Distributed Infrastructure & System Performance Evaluation* trong paper và soạn *Hướng dẫn cài đặt môi trường & chạy phần mềm*.

### Thành viên 2 — Mô hình TGBEM, Thực nghiệm AI & Dashboard tối giản
- **Baseline & Huấn luyện (`notebooks/`):** Nghiên cứu bài báo gốc, dựng & huấn luyện mô hình TGBEM (GNN + TCN) trên Google Colab (lấy chỉ số Static Baseline), xuất file trọng số `.pt`.
- **Dynamic Graph & Online Inference (`src/model/`):** Chuẩn hóa hàm chuyển đổi dữ liệu cửa sổ thành *Dynamic Graph Snapshot* và hàm suy luận online trả về `anomaly_score` với độ trễ thấp.
- **Đo đạc chất lượng AI:** Chạy kịch bản so sánh **Static vs Online TGBEM** (Precision, Recall, F1, ROC-AUC) và khảo sát ảnh hưởng **Window Size** (`5s / 10s / 30s`).
- **Dashboard tối giản (`src/dashboard/`):** Xây dựng 1 trang Streamlit hiển thị real-time anomaly score, bảng cảnh báo và thống kê theo partition/shard để demo và xuất ảnh.
- **Báo cáo:** Viết mục *Introduction, Related Work, Methodology (TGBEM) & Detection Accuracy Evaluation* trong paper.

### Công việc chung (Cả 2 thành viên)
- Tích hợp luồng end-to-end (`Producers -> Kafka -> Consumer/Graph -> TGBEM -> Citus -> Streamlit`).
- Tổng hợp bảng số liệu, biểu đồ vào thư mục `report/`.
- **Tự viết và rà soát bài báo khoa học tiếng Anh (6–8 trang)**, chuẩn bị slide bảo vệ và cập nhật nhật ký trên Google Sheet đúng hạn.

---

## 5. Checklist Yêu cầu Bắt buộc & Nộp bài Cuối kỳ

Đối chiếu theo tài liệu `[2026] Yêu cầu Đồ án Thực hành.pdf`:

- [x] **Base paper đạt chuẩn:** Công bố từ 2026 trở lại đây, Q1 (*Scientific Reports*, 07/2026), không thuộc Hindawi/MDPI/Frontiers.
- [ ] **Cập nhật Sheet theo dõi hàng tuần:** Giữ nguyên các log cũ, thêm log mới lên trên cùng (`DDBR1103_LOG`), cập nhật tiến độ thực tế và mô tả đúng công nghệ đang dùng ở `DDBR1103_CONTENT`.
- [ ] **Báo cáo cuối kỳ đúng quy cách:**
  - Viết dưới dạng **bài báo khoa học bằng tiếng Anh**, độ dài **6 đến 8 trang** theo đúng template Word hoặc LaTeX do GVHD cung cấp.
  - **Không sử dụng AI viết thay nội dung báo cáo** (AI chỉ dùng hỗ trợ code, tìm research gap, kiểm tra chính tả/văn phong). Ghi nguồn trích dẫn đầy đủ, trung thực.
- [ ] **Gói nộp Google Classroom (Nhóm trưởng đại diện nộp sau khi chỉnh sửa theo góp ý GVHD):**
  - `01` file báo cáo định dạng **PDF**.
  - `01` file báo cáo bản gốc **Word** hoặc **source LaTeX nén `.zip`**.
  - File **slide trình chiếu**.
  - **Dữ liệu và mã nguồn phần mềm** (`src/`, `docker/`, `notebooks/`, `data/`).
  - **Hướng dẫn cài đặt môi trường và chạy phần mềm** (cách dựng Docker, cài thư viện Python, chạy demo).
