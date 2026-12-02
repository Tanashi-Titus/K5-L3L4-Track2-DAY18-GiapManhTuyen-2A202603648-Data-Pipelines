# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: Giap Manh Tuyen (theo tên thư mục workspace; xác nhận lại dấu tiếng Việt trước khi nộp)
- MSSV: 2A202603648
- Lớp: K5 · L3/L4 · Track2
- Repo bài nộp: `K5-L3L4-Track2-DAY18-GiapManhTuyen-2A202603648-Data-Pipelines`
- Commit mã đã kiểm thử: `a230f69` (đã push lên `main`); log core và edge đã chạy lại trong đợt audit.
- Môi trường: Python 3.13.2, Windows 10; pytest 9.1.1.

## 2. Tóm tắt cách làm

Hoàn thiện các hàm trong `lab/src/template.py` để mô phỏng CDC từ nguồn, atomic transactional outbox, routing theo aggregate, tiêu thụ at-least-once và so sánh merge với append sink. Consumer ghi sink trước khi commit offset; khi crash, lần replay đọc lại từ offset chưa commit. Merge sink dùng upsert cùng LSN guard nên replay không đổi kết quả; append sink giữ cả bản ghi lặp. Engine SQLite, WAL, slot, broker và registry là mô phỏng cục bộ, không phải một cụm PostgreSQL/Kafka/Debezium production.

## 3. Kết quả và bằng chứng

Mã triển khai: `../../lab/src/template.py`. Log chạy thật: `../../lab/results/pytest-core.txt` và `../../lab/results/pytest-edge.txt`.

### M1 — Delete Visibility

Batch trả về 9 shipment hiện còn trong bảng; không có `LX-DEL-001` và không thấy trạng thái trung gian `DELIVERY_FAILED`. CDC có một sự kiện `op='d'`, một tombstone (`value=None`) cho `LX-DEL-001`, và lịch sử trạng thái `LX-HOP-001`: `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED`. Đã kiểm tra cùng bộ core autograder.

### M2 — Transactional Outbox

Ghi thành công tạo cả shipment và outbox trong một transaction. Lượt tiêm lỗi sau khi ghi shipment rollback cả hai bảng. Router đưa message vào topic `logix.outbox.event.Shipment`, dùng `aggregateid` làm key, giải mã payload JSON và chuyển event id/type qua headers. Ba kiểm tra M2 nằm trong log core.

### M3 — Crash-and-Replay Proof

Đã chạy bốn đối chứng:

| Lượt chạy | Số dòng | Tổng COD (VND) | SHA-256 |
|---|---:|---:|---|
| Golden: merge, không crash | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Merge, crash/replay sau 4 message | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Append, không crash | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| Append, crash/replay sau 4 message | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

Merge khớp golden cả count, tổng tiền và SHA-256. Append baseline đã giữ các phiên bản cập nhật; riêng replay làm tăng thêm 4 dòng so với append baseline, vì offset chưa commit khiến bốn message đầu được áp dụng lần nữa. Hai kiểm tra M3 nằm trong log core.

### M4 — Replication Slot Hygiene

Khi connector tạm dừng và tạo 12 noise writes, WAL lag đo được là 50.918 byte, vượt ngưỡng 32.768 byte. Sau resume và heartbeat, lag còn 0 byte. Sau drop slot và reclaim WAL, retained WAL còn 0 byte.

### M5 — Schema Evolution BACKWARD

Schema v1 đăng ký ở version 1 và v2 (thêm trường có default) đăng ký ở version 2. v3 bị từ chối vì trường bắt buộc mới `customs_clearance_code` không có default. v4 bị từ chối vì `cod_amount_vnd` đổi type từ `int` sang `string`; hai schema bị từ chối không tăng version registry.

### Stretch S1 — Docker/dbt tham khảo (không cộng điểm)

Stack tham khảo cấu hình PostgreSQL logical WAL và Kafka chạy KRaft, cùng Debezium PostgreSQL connector và Outbox Event Router. Trong dbt model, `on_schema_change='append_new_columns'` cho phép model incremental tiếp nhận cột mới; lọc `op is not null` loại tombstone không có payload trước bước xếp hạng; `row_number()` chọn sự kiện có LSN mới nhất cho mỗi shipment trước khi merge. Đây là giải thích cấu hình tham khảo, không phải bằng chứng đã khởi chạy stack production.

## 4. Quyết định kỹ thuật

Consumer chỉ commit offset sau khi xử lý hết các message đang poll. Nếu phát sinh crash giữa batch, không commit offset trong nhánh lỗi; lần chạy sau nhận lại batch từ offset cũ. Cách này tạo at-least-once delivery: merge cần idempotent và giữ LSN đơn điệu, còn append sẽ ghi trùng khi replay.

## 5. Khó khăn và cách xử lý

Lượt chạy đầu của edge/FROZEN tests bị lỗi quyền ghi ở thư mục temporary mặc định Windows. Chuyển TEMP/TMP tới `.pytest_cache/lab18-tmp` trong workspace (thư mục `.pytest_cache` được loại khỏi bản sao fixture) giúp test chạy đầy đủ mà không sửa test, engine hoặc file khóa.

## 6. Tự đánh giá và sử dụng AI

- CP0: FROZEN báo `17/17`; smoke chạy không crash.
- CP1–CP5: 10/10 core autograder qua.
- Edge/FROZEN: 18/18 tests qua.
- Stretch S1: Đã đọc và đối chiếu các cấu hình tham khảo; không chạy Docker/dbt.
- AI: ChatGPT/Codex hỗ trợ triển khai TODO, giải thích cấu hình và xử lý môi trường test. Kết quả được kiểm bằng lệnh checker, smoke và pytest; log được lưu trực tiếp từ các lần chạy.

## 7. Tài liệu tham khảo

- `docs/student_guide.md`, `docs/exercises.md`, `docs/RUBRIC.md`, `docs/RULES.md`, `docs/SUBMISSION.md`.
- `docs/references/docker/docker-compose.yml`, `docs/references/docker/debezium-postgres-connector.json`, `docs/references/docker/dbt_fct_cod_settlement.sql`.
- [PostgreSQL logical decoding](https://www.postgresql.org/docs/current/logicaldecoding-explanation.html).
- [Debezium Outbox Event Router](https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html).
