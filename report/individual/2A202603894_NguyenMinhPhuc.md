# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: Nguyễn Minh Phúc
- MSSV: 2A202603894
- Lớp: K5-L3L4-Track2
- Repo bài nộp: https://github.com/NgMinPhuc/K5-L3L4-Track2-Day18-NguyenMinhPhuc-2A202603894-Data-Pipelines.git
- Commit được nộp: `a48b062` (sẽ cập nhật sau khi commit bản hoàn thiện báo cáo)
- Python, hệ điều hành và phiên bản dependency thực tế:
  - Hệ điều hành: `macOS-15.7.9-x86_64`
  - Python: `3.11.9`
  - Dependency: `pytest 9.2.0` (core chỉ dùng thư viện chuẩn Python và pytest)

## 2. Tóm tắt cách làm

Trong Lab 18, mình hoàn thiện 7 hàm TODO tương ứng 5 milestone cốt lõi (M1–M5) trong [`lab/src/template.py`](../../lab/src/template.py) trên dữ liệu tổng hợp LogiX-VN:

1. **Luồng CDC → Outbox → Sink:**
   - **M1 (Delete Visibility):** So sánh đọc snapshot kiểu nightly batch với đọc log CDC từ replication slot (`read_cdc_events(..., include_tombstones=True)`).
   - **M2 (Transactional Outbox):** Ghi đồng thời bảng nghiệp vụ `cod_shipments` và bảng `outbox_events` trong cùng một transaction (`with db.transaction():`) để tránh dual-write; sau đó định tuyến sự kiện outbox sang Kafka topic theo `aggregatetype` với key là `aggregateid` để bảo toàn thứ tự theo từng vận đơn.
   - **M3 (Crash-and-Replay Proof):** Xây dựng consumer theo ngữ nghĩa at-least-once (ghi sink trước khi commit offset), chạy 4 lượt đối chứng (`golden` merge không crash, `merge` có crash/replay, `append` không crash, `append` có crash/replay) để chứng minh `merge` (upsert theo LSN + delete) bất biến sau replay còn `append` bị sai lệch.
   - **M4 (Replication Slot Hygiene):** Mô phỏng connector tạm dừng khi DB vẫn ghi tải nền làm WAL lag vượt ngưỡng 32.768 byte, sau đó kiểm chứng 2 hướng phục hồi: resume + `emit_heartbeat` đưa lag về 0, và `drop_replication_slot` + `reclaim_wal` giải phóng toàn bộ WAL giữ lại.
   - **M5 (Schema Evolution BACKWARD):** Kiểm tra tính tương thích BACKWARD trên `LocalSchemaRegistry`, chấp nhận thêm trường có `default` (v2) và từ chối trường bắt buộc không có `default` (v3) hoặc đổi kiểu dữ liệu (v4).
2. **Giới hạn mô phỏng:** Engine trong `pipeline_engine.py` dùng SQLite mô phỏng WAL, replication slot, Kafka broker và Schema Registry cục bộ trong tiến trình Python; không có mạng phân tán, rebalance consumer group thật hay đầy đủ quy tắc Avro/Protobuf của Schema Registry production.

## 3. Kết quả và bằng chứng

- Code triển khai: [`../../lab/src/template.py`](../../lab/src/template.py)
- Kiểm tra file khóa: `python3 lab/tools/check_frozen.py` → `FROZEN OK: 17/17 protected files match.`
- Log chạy thật:
  - Core autograder: [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt) (`10 passed in 0.04s`)
  - Edge cases & FROZEN: [`../../lab/results/pytest-edge.txt`](../../lab/results/pytest-edge.txt) (`18 passed in 0.72s`)

### M1 — Delete Visibility

- **Lệnh kiểm tra:** `python3 lab/tools/test_lab.py lab/tests/autograder -k m1 -q`
- **Log bằng chứng:** [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt)
- **Kết quả quan sát:**
  - `batch_saw_delete = False`, `batch_shipment_ids` chỉ còn 9 vận đơn (`LX-1001`..`LX-1008`, `LX-HOP-001`), không còn `LX-DEL-001` sau khi hard delete.
  - `batch_saw_intermediate_failed = False` vì batch chỉ đọc trạng thái cuối (`COD_COLLECTED`) của `LX-HOP-001`.
  - Luồng CDC ghi nhận đủ `cdc_delete_events = 1` (`op == 'd'`), `tombstone_events = 1` (`value is None`, được kiểm tra trước khi truy cập payload) và đủ 4 trạng thái trung gian của `LX-HOP-001`: `['CREATED', 'IN_TRANSIT', 'DELIVERY_FAILED', 'COD_COLLECTED']`.

### M2 — Transactional Outbox

- **Lệnh kiểm tra:** `python3 lab/tools/test_lab.py lab/tests/autograder -k m2 -q`
- **Log bằng chứng:** [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt)
- **Kết quả quan sát:**
  - Khi `fail_after_order=False`: transaction commit thành công (`True`), cả bảng `cod_shipments` và `outbox_events` đều có bản ghi.
  - Khi `fail_after_order=True`: `RuntimeError` được ném ra sau khi insert đơn hàng và trước khi insert outbox → SQLite rollback toàn bộ transaction, cả hai bảng đều có 0 bản ghi (không xảy ra dual-write).
  - `route_outbox_event` định tuyến đúng topic `logix.outbox.event.Shipment`, key `LX-M2-001` (`aggregateid`), payload đã parse JSON và headers `{"event_id": "evt-m2-1", "event_type": "ShipmentCreated"}`.

### M3 — Crash-and-Replay Proof

- **Lệnh kiểm tra:** `python3 lab/tools/test_lab.py lab/tests/autograder -k m3 -q`
- **Log bằng chứng:** [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt) và [`../../lab/results/pytest-edge.txt`](../../lab/results/pytest-edge.txt)
- **Kết quả 4 lượt đối chứng (crash sau `crash_after_n = 4` thông điệp trước khi commit offset):**

| Lượt đối chứng | Số dòng (`count`) | Tổng COD (VND) | SHA-256 checksum |
|---|---:|---:|---|
| 1. Golden (Merge, không crash) | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| 2. Merge + Crash & Replay | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| 3. Append baseline (không crash) | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| 4. Append + Crash & Replay | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

- **Phân tích:**
  - `merge_matches_golden = True`: Sau khi crash trước commit offset và replay lại từ đầu, sink `merge` vẫn khớp tuyệt đối với `golden` (5 dòng, 2.650.000 VND, cùng SHA-256) vì upsert/delete theo LSN có tính idempotent.
  - **Phân biệt sai số do append với sai số tăng thêm do replay:**
    - Ngay cả khi **không crash**, `append` baseline đã sai lệch so với golden (12 dòng / 7.850.000 VND so với 5 dòng / 2.650.000 VND) vì mỗi sự kiện `c`/`u`/`r` đều chèn thêm dòng mới và sự kiện `d` bị bỏ qua.
    - Khi có **crash và replay** 4 thông điệp chưa commit, `append` tăng thêm đúng `replay_extra_rows = 4` dòng (từ 12 lên 16 dòng) và tổng COD tăng thêm 3.050.000 VND (từ 7.850.000 lên 10.900.000 VND), chứng minh `append` không chịu được at-least-once delivery.

### M4 — Replication Slot Hygiene

- **Lệnh kiểm tra:** `python3 lab/tools/test_lab.py lab/tests/autograder -k m4 -q`
- **Log bằng chứng:** [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt)
- **Kết quả quan sát:**
  - Khi tạm dừng connector và ghi 12 lượt tải nền (`write_noise_events(12)`): `lag_while_paused_bytes = 50918` byte (> ngưỡng 32.768 byte) → `alert_triggered = True`.
  - Phục hồi bằng `resume_connector` + `emit_heartbeat`: `lag_after_heartbeat_bytes = 0`.
  - Phục hồi khi dừng dài hạn bằng `drop_replication_slot` + `reclaim_wal`: `retained_wal_after_drop_bytes = 0`.

### M5 — Schema Evolution BACKWARD

- **Lệnh kiểm tra:** `python3 lab/tools/test_lab.py lab/tests/autograder -k m5 -q`
- **Log bằng chứng:** [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt)
- **Kết quả quan sát:**
  - `v1` (baseline): `compatible = True`, `registered_version = 1`.
  - `v2` (thêm trường mới có `default`): `compatible = True`, `registered_version = 2`.
  - `v3` (thêm trường bắt buộc không có `default`): `compatible = False`, `registered_version = None`, `breaking_fields = ['customs_clearance_code']`, lý do: `"New required field 'customs_clearance_code' has no default value"`.
  - `v4` (đổi kiểu trường cũ): `compatible = False`, `registered_version = None`, `breaking_fields = ['cod_amount_vnd']`, lý do: `"Field 'cod_amount_vnd' changed type from 'int' to 'string'"`.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

- Bỏ qua phần stretch Docker/dbt do tập trung hoàn thiện và kiểm chứng đầy đủ M1–M5 trong phạm vi core.

## 4. Quyết định kỹ thuật

- **Quyết định:** Trong `consume_batch_with_sink` (M3), xử lý tombstone (`msg.value is None`) ngay đầu vòng lặp nhưng vẫn cập nhật `touched_partitions` và tăng `processed` (cũng như kiểm tra `crash_after_n`), đồng thời chỉ gọi `commit_offset` sau khi toàn bộ batch hoàn tất không lỗi.
- **Đánh đổi:** Ghi sink trước khi commit offset đảm bảo không mất dữ liệu (at-least-once) nhưng có thể gây xử lý lặp khi crash; do đó sink bắt buộc phải idempotent (`merge` theo khóa chính và LSN).
- **So với production:** Trong thực tế (Kafka + Debezium + Postgres/ClickHouse/Iceberg), offset thường được quản lý theo từng partition cùng cơ chế rebalance/epoch và bảng đích cần `MERGE INTO` / `ReplacingMergeTree` hoặc deduplication theo `(shipment_id, lsn)`. Engine cục bộ của Lab 18 đơn giản hóa việc poll theo thứ tự LSN toàn cục để tập trung chứng minh tính đúng đắn của ngữ nghĩa at-least-once và idempotency.

## 5. Khó khăn và cách xử lý

- **Xử lý tombstone (`value is None`):** Nếu truy cập `msg.value["op"]` trước khi kiểm tra `None` sẽ gây `TypeError`. Đã tách nhánh `if msg.value is None:` rõ ràng ở cả M1 và M3.
- **Xử lý `payload` trong Outbox Router (M2):** `outbox_record["payload"]` có thể là chuỗi JSON hoặc dict tùy test; đã xử lý linh hoạt bằng `json.loads(raw_payload) if isinstance(raw_payload, str) else raw_payload` và kiểm tra lại bằng bộ `test_edge_cases.py`.

## 6. Tự đánh giá và sử dụng AI

- **Tự đánh giá theo [`docs/RUBRIC.md`](../../docs/RUBRIC.md):**
  - CP1 / M1: Đạt (15/15) — pass autograder & edge cases, đủ bằng chứng.
  - CP2 / M2: Đạt (20/20) — pass autograder & edge cases, kiểm chứng rollback và routing.
  - CP3 / M3: Đạt (35/35) — đạt cả hai tiêu chí bắt buộc (`merge_matches_golden=True`, `append` tăng từ 12 lên 16 dòng khi replay 4 thông điệp).
  - CP4 / M4: Đạt (15/15) — pass autograder & edge cases.
  - CP5 / M5: Đạt (15/15) — pass autograder & edge cases.
  - FROZEN check: `FROZEN OK: 17/17`.
  - **Tổng tự đánh giá:** 100/100.
- **Sử dụng AI:** Có sử dụng trợ lý AI để đối chiếu checklist từng checkpoint, chạy lệnh kiểm tra `check_frozen.py` / `pytest` và tổng hợp số liệu chạy thực tế vào báo cáo. Toàn bộ kết quả test, số liệu M1–M5 và trạng thái FROZEN đã được chạy trực tiếp trên máy và tự kiểm chứng lại.

## 7. Tài liệu tham khảo

- Tài liệu đề bài và hướng dẫn trong repo: [`README.md`](../../README.md), [`docs/CHECKPOINTS.md`](../../docs/CHECKPOINTS.md), [`docs/RUBRIC.md`](../../docs/RUBRIC.md), [`docs/SUBMISSION.md`](../../docs/SUBMISSION.md), [`docs/exercises.md`](../../docs/exercises.md).
