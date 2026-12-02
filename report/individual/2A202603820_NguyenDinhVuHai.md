# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: Nguyễn Đình Vũ Hải
- MSSV: 2A202603820
- Lớp: L3L4 - Track 2
- Repo bài nộp: https://github.com/HaiVuuu/K5-L3L4-Track2-DAY18-NguyenDinhVuHai-2A202603820-Data-Pipelines.git
- Commit được nộp: *(cập nhật sau khi commit & push bản cuối; commit gốc trước khi làm bài: `a48b062`)*
- Python, hệ điều hành và phiên bản dependency thực tế: Python `3.11.9`, Windows (`Windows-10-10.0.26300-SP0`), `pytest==8.4.2`

## 2. Tóm tắt cách làm

Hoàn thiện 7 `TODO` trong `../../lab/src/template.py` qua 5 checkpoint (CP1–CP5) trên bộ dữ liệu tổng hợp LogiX-VN:
- **Luồng CDC → Outbox → Sink:** Dữ liệu vận đơn được ghi vào `SourceDatabase` (SQLite mô phỏng OLTP + WAL), đồng thời ghi sự kiện vào `outbox_events` trong cùng transaction, định tuyến qua `LocalKafkaBroker` theo key `aggregateid` để giữ thứ tự theo từng vận đơn trên cùng một partition, và tiêu thụ ở `CodSinkTable` theo ngữ nghĩa at-least-once.
- **Bốn lượt đối chứng Crash/Replay (M3):** So sánh (1) Merge không crash (Golden Run), (2) Merge có crash sau 4 thông điệp và replay, (3) Append không crash (Baseline), và (4) Append có crash sau 4 thông điệp và replay — nhằm tách biệt sai số do bản chất append-only khỏi sai số phát sinh thêm do replay.
- **Giới hạn mô phỏng:** Engine trong `pipeline_engine.py` dùng SQLite in-memory và cấu trúc Python để mô phỏng WAL, replication slot, Kafka partition/offset và Schema Registry. Mô phỏng giúp kiểm chứng tính đúng đắn về mặt logic và idempotency nhưng không thay thế các cơ chế phân tán thực tế trên Postgres/Debezium/Kafka/dbt (như network latency, rebalance giữa nhiều consumer, hay log compaction vật lý).

## 3. Kết quả và bằng chứng

- Code bài làm: `../../lab/src/template.py`
- Log kiểm thử thực tế: `../../lab/results/pytest-core.txt` (10/10 PASSED) và `../../lab/results/pytest-edge.txt` (18/18 PASSED)
- Kiểm tra file khóa (`python lab/tools/check_frozen.py`): `FROZEN OK: 17/17 protected files match.`

### M1 — Delete Visibility

- **Lệnh kiểm tra:** `.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m1" -v` (2/2 PASSED, log trong `../../lab/results/pytest-core.txt`).
- **Kết quả quan sát được:**
  - `extract_nightly_batch(since_ts_ms=0)` trả về 9 dòng; `batch_saw_delete = False` (không thấy `LX-DEL-001` đã bị xóa cứng) và `batch_saw_intermediate_failed = False` (chỉ thấy trạng thái cuối `COD_COLLECTED` của `LX-HOP-001`).
  - `read_cdc_events("logix_m1_slot", include_tombstones=True)` ghi nhận đủ: `cdc_delete_events` có 1 sự kiện (`op='d'`, `before` chứa `LX-DEL-001`, `after=None`), `tombstone_events` có 1 bản ghi (`key='LX-DEL-001'`, `value=None`), và `cdc_hop_statuses = ['CREATED', 'IN_TRANSIT', 'DELIVERY_FAILED', 'COD_COLLECTED']`.

### M2 — Transactional Outbox

- **Lệnh kiểm tra:** `.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m2" -v` (3/3 PASSED, log trong `../../lab/results/pytest-core.txt`).
- **Kết quả quan sát được:**
  - Khi commit thành công (`fail_after_order=False`), hàm `write_order_and_outbox_atomic` trả về `True`, cả hai bảng `cod_shipments` và `outbox_events` đều có 1 bản ghi khớp `shipment_id` / `aggregateid`.
  - Khi tiêm lỗi giữa transaction (`fail_after_order=True`), `RuntimeError` được ném ra và SQLite rollback toàn bộ: cả `cod_shipments` và `outbox_events` đều rỗng (0 bản ghi), triệt tiêu lỗi dual-write.
  - `route_outbox_event` gửi message tới đúng topic `logix.outbox.event.Shipment`, key `LX-KEY-99`, toàn bộ 3 sự kiện cùng `aggregateid` rơi vào cùng 1 partition theo đúng thứ tự `CREATED` → `IN_TRANSIT` → `COD_COLLECTED`, kèm đủ headers `event_id` và `event_type`.

### M3 — Crash-and-Replay Proof

- **Lệnh kiểm tra:** `.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m3" -v` (2/2 PASSED) và `../../lab/results/pytest-edge.txt` (các test edge case cho M3 đều PASSED).
- **Kết quả bốn lượt đối chứng (`crash_after_n=4`):**
  - **Lượt 1 — Merge không crash (Golden Run):** `5` dòng, tổng COD `2,650,000` VND, SHA-256 = `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56`.
  - **Lượt 2 — Merge có crash & replay:** `5` dòng, tổng COD `2,650,000` VND, SHA-256 = `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` (`merge_matches_golden = True`). Do `upsert_shipment` có monotonic LSN guard và `delete_shipment` lưu delete watermark, đồng thời offset chỉ được commit sau khi xử lý xong batch, dữ liệu sau replay khớp tuyệt đối Golden Run.
  - **Lượt 3 — Append không crash (Baseline):** `12` dòng, tổng COD `7,850,000` VND, SHA-256 = `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` (do bảng append giữ lại mọi lần cập nhật trạng thái và không xóa được bản ghi `op='d'`).
  - **Lượt 4 — Append có crash & replay:** `16` dòng, tổng COD `10,900,000` VND, SHA-256 = `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` (`append_corrupted = True`). So với lượt baseline không crash, replay sau crash ở thông điệp thứ 4 làm phát sinh thêm đúng `replay_extra_rows = 4` dòng trùng lặp.

### M4 — Replication Slot Hygiene

- **Lệnh kiểm tra:** `.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m4" -v` (1/1 PASSED, log trong `../../lab/results/pytest-core.txt`).
- **Kết quả quan sát được:**
  - Sau khi tạm dừng connector (`pause_connector`) và ghi 12 sự kiện nhiễu (`4096` bytes/sự kiện), `lag_while_paused_bytes = 50918` (> ngưỡng `32768`), nên `alert_triggered = True`.
  - Phục hồi A (Heartbeat): gọi `resume_connector` rồi `emit_heartbeat`, `lag_after_heartbeat_bytes = 0`.
  - Phục hồi B (Drop slot): gọi `drop_replication_slot` rồi `reclaim_wal`, `retained_wal_after_drop_bytes = 0`.

### M5 — Schema Evolution BACKWARD

- **Lệnh kiểm tra:** `.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m5" -v` (2/2 PASSED, log trong `../../lab/results/pytest-core.txt`).
- **Kết quả quan sát được:**
  - `v1_baseline`: `compatible = True`, `registered_version = 1`.
  - `v2_additive_with_default` (thêm `cod_fee_vnd` với `default=0`): `compatible = True`, `registered_version = 2`, `breaking_fields = []`.
  - `v3_breaking_required_no_default`: `compatible = False`, `registered_version = None`, `breaking_fields = ['customs_clearance_code']`, lý do: `"New required field 'customs_clearance_code' is missing a default value"`.
  - `v4_breaking_type_change`: `compatible = False`, `registered_version = None`, `breaking_fields = ['cod_amount_vnd']`, lý do: `"Field 'cod_amount_vnd' changed type from 'int' to 'string'"`.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Bỏ qua phần thực hành Docker/dbt để tập trung hoàn thành đầy đủ phần core M1–M5.

## 4. Quyết định kỹ thuật

- **Quyết định:** Trong `consume_batch_with_sink` (M3), chỉ gọi `broker.commit_offset(...)` **sau khi** vòng lặp xử lý toàn bộ batch kết thúc mà không xảy ra `SimulatedCrashError` (tuyệt đối không đặt `commit_offset` trong khối `finally`), đồng thời bỏ qua an toàn các bản ghi tombstone (`msg.value is None`) trước khi chạm vào payload.
- **Đầu vào / Đầu ra & Đánh đổi:** Đầu vào là danh sách `KafkaMessage` chưa commit theo thứ tự LSN; đầu ra là trạng thái bảng sink và offset mới được commit. Đánh đổi của ngữ nghĩa *at-least-once* là khi crash giữa chừng, các thông điệp trước điểm crash sẽ bị đọc lại (replay), đòi hỏi sink phải hỗ trợ idempotent upsert (`CodSinkTable(mode="merge")` với monotonic LSN guard) thay vì append thuần túy.
- **So sánh Production vs. Engine mô phỏng:** Trong production (Kafka + Debezium + Postgres/ClickHouse), consumer thường commit offset định kỳ hoặc theo micro-batch và phải xử lý thêm rebalance partition hoặc duplicate ở tầng network; còn trong engine mô phỏng, `LocalKafkaBroker` chạy đồng bộ trên một tiến trình và `CodSinkTable` dùng SQLite `ON CONFLICT ... WHERE excluded.last_lsn >= cod_settlement.last_lsn` để minh họa cơ chế chống ghi đè cũ.

## 5. Khó khăn và cách xử lý

- **Khó khăn 1 (Môi trường sandbox & mạng khi cài `pytest`):** Khi chạy `pip install` trong sandbox bị chặn kết nối mạng (`NewConnectionError`). Đã xử lý bằng cách cài đặt `pytest==8.4.2` trong `.venv` với quyền mạng hợp lệ, sau đó toàn bộ lệnh chạy test đều hoạt động cục bộ bình thường.
- **Khó khăn 2 (Xử lý bản ghi Tombstone `value=None`):** Nếu đọc trực tiếp `e["value"]["op"]` hoặc `msg.value["op"]` mà không kiểm tra `None` sẽ gây `TypeError`. Đã xử lý bằng cách kiểm tra `isinstance(e["value"], dict)` ở M1 và `if msg.value is not None:` ở M3 trước khi truy cập payload.

## 6. Tự đánh giá và sử dụng AI

- **Tự đánh giá theo `docs/RUBRIC.md`:**
  - CP1 / M1 (15/15): Đạt — `run_delete_visibility_drill` chạy đúng, pass 2/2 test.
  - CP2 / M2 (20/20): Đạt — `write_order_and_outbox_atomic` và `route_outbox_event` chạy đúng, pass 3/3 test.
  - CP3 / M3 (35/35): Đạt — `consume_batch_with_sink` và `run_crash_and_replay_proof` chạy đúng đủ 4 lượt đối chứng, pass 2/2 autograder và 5/5 edge case.
  - CP4 / M4 (15/15): Đạt — `run_slot_hygiene_drill` chạy đúng, pass 1/1 test.
  - CP5 / M5 (15/15): Đạt — `check_schema_evolution_backward` chạy đúng, pass 2/2 test.
  - Tổng tự đánh giá phần core: **100/100** (FROZEN OK 17/17).
- **Sử dụng AI & Tự kiểm chứng:** Sử dụng trợ lý AI trong IDE để giải thích các khái niệm (CDC, tombstone, Transactional Outbox, at-least-once replay, replication slot lag, BACKWARD schema compatibility), hướng dẫn triển khai code theo từng checkpoint trong `lab/src/template.py`, và tổng hợp số liệu từ kết quả chạy thật. Mọi kết quả đều đã được tự kiểm chứng trực tiếp bằng `check_frozen.py`, `template.py` và `pytest` (`lab/results/pytest-core.txt`, `lab/results/pytest-edge.txt`).

## 7. Tài liệu tham khảo

- Tài liệu hướng dẫn nội bộ của Lab 18: `docs/student_guide.md`, `docs/CHECKPOINTS.md`, `docs/exercises.md`, `docs/RUBRIC.md`, `docs/RULES.md`.
