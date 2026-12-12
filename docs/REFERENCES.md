# Tài liệu Tham khảo, Dataset và Mã nguồn (References)

## 1. Bài báo Nền tảng (Base Paper)

- **Tiêu đề:** *Temporal dependency modeling of data inconsistencies in AI-driven ETL systems using graph-based embeddings*
- **Nhóm tác giả:** M. Monica Bhavani, G. Sumathy, R. Deeptha, G. Indumathi, P. Selvarani (SRM Institute of Science and Technology và cộng sự)
- **Tạp chí:** *Scientific Reports* (Nature Portfolio, xếp hạng Q1), Vol. 16, Article number: 58928, xuất bản ngày 17/07/2026
- **Link DOI:** [https://doi.org/10.1038/s41598-026-58928-7](https://doi.org/10.1038/s41598-026-58928-7)
- **Link bài báo trực tiếp (Open Access):** [https://www.nature.com/articles/s41598-026-58928-7](https://www.nature.com/articles/s41598-026-58928-7)

---

## 2. Cách lấy Link GitHub & Dataset chính thức của Bài báo

> **Lưu ý trung thực:** Kết quả tìm kiếm chỉ mục công khai hiện chưa hiển thị trực tiếp URL GitHub cụ thể của tác giả cho mã nguồn **TGBEM**. Tuy nhiên, vì bài báo đăng trên *Scientific Reports* (mở truy cập hoàn toàn), nhóm làm theo 2 bước sau để lấy đúng link gốc:

1. Mở link bài báo chính thức: [https://www.nature.com/articles/s41598-026-58928-7](https://www.nature.com/articles/s41598-026-58928-7)
2. Kéo xuống cuối bài đến hai mục bắt buộc của tạp chí Nature:
   - **Data availability:** chứa link tải hoặc mô tả nguồn dữ liệu thực nghiệm.
   - **Code availability:** chứa link repository (GitHub / Figshare / Zenodo) nếu nhóm tác giả công khai mã nguồn.
3. Trong trường hợp mục *Code availability* ghi "available upon reasonable request" (cấp theo yêu cầu), nhóm có thể gửi email học thuật tới tác giả liên hệ (Corresponding Author):
   - **Dr. M. Monica Bhavani:** `monicabm@srmist.edu.in`

---

## 3. Tóm tắt Dataset được sử dụng trong Bài báo

Theo nội dung bài báo, mô hình **TGBEM** (kết hợp Graph Neural Networks + Temporal Convolutional Networks) được đánh giá trên 2 nhóm dữ liệu:

1. **Real-world benchmark datasets:** Tập dữ liệu chuẩn thực tế để kiểm chứng khả năng phát hiện bất thường chuỗi thời gian và cấu trúc.
2. **Synthetically created ETL dataset:** Tập dữ liệu ETL tổng hợp do nhóm tác giả thiết kế nhằm mô phỏng các sự cố thực tế trong pipeline phân tán:
   - **Missing entries:** Thiếu bản ghi hoặc thiếu trường dữ liệu giữa các chặng Extract → Transform → Load.
   - **Structural duplication:** Trùng lặp cấu trúc bản ghi từ nhiều nguồn đồng bộ về kho.
   - **Schema mismatches:** Lệch lược đồ / sai kiểu dữ liệu hoặc đổi tên cột giữa các site nguồn.
   - **Multi-source conflicts:** Xung đột giá trị cùng một thực thể khi cập nhật đồng thời từ nhiều nút.
   - **Delayed updates & Temporal drift:** Bản ghi đến trễ ngoài thứ tự thời gian (*out-of-order*) và trôi phân phối dữ liệu theo thời gian.

---

## 4. Bộ dữ liệu & Công cụ Bổ trợ (Fallback cho Hướng 2 — Real-time Streaming)

Nếu dữ liệu gốc từ bài báo ở dạng tĩnh (*static CSV/batch*) hoặc cần mở rộng để demo **luồng thời gian thực** cho đồ án CSDLPT, nhóm kết hợp thêm:

1. **Synthetic Distributed ETL Stream Generator (Tự xây dựng trong `src/producers/`):**
   - Phát luồng sự kiện JSON từ 3+ nguồn phân tán (ví dụ `Site_HN`, `Site_HCM`, `Site_DN`) vào Apache Kafka.
   - Tự động tiêm các nhãn lỗi chuẩn theo bài báo (`missing`, `duplicate`, `schema_mismatch`, `multi_source_conflict`, `delayed_update`) để có Ground Truth đo Precision / Recall / F1 chính xác theo thời gian thực.
2. **Numenta Anomaly Benchmark (NAB) — Benchmark chuẩn cho Streaming Anomaly Detection:**
   - GitHub chính thức: [https://github.com/numenta/NAB](https://github.com/numenta/NAB)
   - Dùng để kiểm chứng thêm khả năng phát hiện bất thường chuỗi thời gian trực tuyến (*online anomaly detection*).
3. **Thư viện & Hạ tầng Mã nguồn Mở gợi ý:**
   - **PyTorch Geometric (PyG):** [https://github.com/pyg-team/pytorch_geometric](https://github.com/pyg-team/pytorch_geometric) — xây dựng tầng GNN + TCN cho TGBEM.
   - **Apache Kafka:** [https://kafka.apache.org/](https://kafka.apache.org/) — hàng đợi thông điệp phân mảnh (*partitioned streaming broker*).
   - **CSDL Phân tán lưu kết quả & trạng thái:** MongoDB (Sharded Cluster / Replica Set), Apache Cassandra, hoặc PostgreSQL + Citus / TimescaleDB.
