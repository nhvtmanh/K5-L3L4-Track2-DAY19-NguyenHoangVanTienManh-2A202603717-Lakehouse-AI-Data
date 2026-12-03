# Báo cáo cá nhân — Lab 19

## 1. Thông tin

- Họ và tên: Nguyễn Hoàng Văn Tiến Mạnh
- MSSV: 2A202603717
- Lớp: L3
- Repo bài nộp: https://github.com/nhvtmanh/K5-L3L4-Track2-DAY19-NguyenHoangVanTienManh-2A202603717-Lakehouse-AI-Data.git
- Commit được nộp: 04b6d747e3c8381369ed5b085ca9f5e607d1b74a
- Python, hệ điều hành và phiên bản dependency thực tế: Python 3.14.8, Windows 11 (build 22631), NumPy 2.5.5, pytest 9.2.0

## 2. Tóm tắt cách làm

Hoàn thành TODO 1–7, tương ứng CP1–CP5 và S1 trong [code](../../lab/src/template.py). Run manifest ghim snapshot cùng model, dimension, prompt và index; đọc lại manifest để truy vấn snapshot cũ mà không rollback. Xóa logic được kiểm tra riêng với hết hạn snapshot và dọn file vật lý. Embedding chỉ được bổ sung khi thiếu khóa `(chunk_hash, model_id, dimension)`; partition pruning dựa vào metadata để bỏ qua file không phù hợp.

Engine chỉ mô phỏng bằng JSON/JSONL trên filesystem cục bộ; bucket dùng MD5, deletion vector là sidecar JSON. Embedder tạo vector từ token hash, không tải Qwen và không chứng minh chất lượng truy hồi hay khả năng vận hành production.

## 3. Kết quả và bằng chứng

Các số liệu dưới đây lấy từ [kết quả chạy drill](../../lab/results/drill-results.json). [Log core](../../lab/results/pytest-core.txt) ghi nhận 8 passed, 2 deselected; [log edge/FROZEN](../../lab/results/pytest-edge.txt) ghi nhận 20 passed. Các lệnh chạy từ root repo bằng Python trong `.venv`.

### M1 — Time Travel và Run Manifest

`build_run_manifest` và `run_time_travel_proof` trong [code](../../lab/src/template.py) ghi manifest ghim snapshot 1001. Sau cập nhật, snapshot 1001 đọc được phí COD 1.5%, latest đọc được 2.0%; current snapshot vẫn là 1002, `read_did_not_rollback=True`. Có 8 hash lịch sử. Dẫn chứng: [manifest đã lưu](../../lab/results/run_manifest.json), [kết quả M1](../../lab/results/drill-results.json) và [log core](../../lab/results/pytest-core.txt).

Lệnh kiểm tra:

```
.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -q -k test_m1
```

### M2 — Direct Path và Catalog

`run_direct_vs_catalog_drill` trong [code](../../lab/src/template.py) đọc 8 dòng qua metadata path; thao tác ghi trực tiếp phát sinh `PermissionError`. Ghi qua catalog thành công, bảng có 9 dòng và snapshot tiến lên. Dẫn chứng: [kết quả M2](../../lab/results/drill-results.json), [log core](../../lab/results/pytest-core.txt). Lệnh kiểm tra:

```
.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -q -k test_m2
```

### M3 — Delete-But-Still-There

`run_delete_but_still_there_drill` trong [code](../../lab/src/template.py) append riêng chunk thu hồi. Sau xóa logic, chunk không còn trong snapshot mới nhưng vẫn đọc được ở snapshot cũ và file vẫn tồn tại. Sau `expire_snapshots(keep_last=1)`, đọc snapshot cũ qua catalog phát sinh `KeyError`, file vẫn còn. Sau `remove_orphan_files()`, file thu hồi không còn và được liệt kê trong `removed_orphan_files`. Dẫn chứng: [kết quả M3](../../lab/results/drill-results.json), [log core](../../lab/results/pytest-core.txt).

Lệnh kiểm tra:

```
.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -q -k test_m3
```

### M4 — Hash-Keyed Incremental Re-Embed

`reembed_incremental` trong [code](../../lab/src/template.py) giữ các hàng cũ và dùng set khóa ghép để tránh embed lại. Kết quả: v1 gọi 8 lần; cập nhật v2 chỉ gọi thêm 2 lần; chuyển sang 128d gọi thêm 8 lần. Tổng 18 hàng, đồng thời có vector 64d và 128d. Dẫn chứng: [kết quả M4](../../lab/results/drill-results.json), [log core](../../lab/results/pytest-core.txt).

Lệnh kiểm tra:

```
.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -q -k test_m4
```

### M5 — Partition Pruning

`run_partition_pruning_drill` trong [code](../../lab/src/template.py) cấu hình bucket 4 cho depot và truncate 2 cho region, ghi riêng theo nhóm tài liệu/depot/region. Lọc `region_prefix='HN', depot_id='HN-CG'` cho plan 4 file, quét 1, bỏ qua 3; trả đúng `CHUNK-COD-01A`, `CHUNK-COD-01B`. Dẫn chứng: [kết quả M5](../../lab/results/drill-results.json), [log core](../../lab/results/pytest-core.txt).

Lệnh kiểm tra:

```
.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -q -k test_m5
```

### Stretch S1: v2→v3 (tùy chọn, +5)

Đã làm `run_v2_to_v3_upgrade_drill` trong [code](../../lab/src/template.py): tạo snapshot ở format v2, nâng lên v3 rồi xóa `CHUNK-COD-01A`. Time Travel sau nâng cấp đọc được 8 dòng ở snapshot v2 và 7 dòng ở snapshot v3; các hàng có `_row_id`, file sidecar `puffin/dv-*.json` có danh sách ID bị xóa. Đây là JSON mô phỏng, không phải Puffin binary. Dẫn chứng: [kết quả S1](../../lab/results/drill-results.json), [log hai test stretch](../../lab/results/pytest-stretch.txt) ghi nhận 2 passed, 8 deselected.

Lệnh kiểm tra:

```
.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -q -m stretch -p no:cacheprovider
```

## 4. Quyết định kỹ thuật

Chọn khóa embedding `(chunk_hash, model_id, dimension)` thay vì chỉ `chunk_id`. Đầu vào là corpus và các hàng embedding hiện có; đầu ra giữ nguyên các hàng cũ và bổ sung vector còn thiếu. Với v2 chỉ 2 chunk đổi nội dung, số lần embed giảm từ 8 xuống 2; khi đổi dimension phải tạo thêm 8 vector. Đánh đổi là tăng dung lượng lưu để giữ các phiên bản cùng tồn tại. Trong production cần quản lý model và index thực; lab chỉ kiểm tra cơ chế bằng vector hash xác định.

## 5. Khó khăn và cách xử lý

Khi chạy S1, pytest báo `PermissionError: [WinError 5]` tại thư mục tạm `pytest-of-nhvtm`, đồng thời cảnh báo không ghi được cache. Lỗi xuất hiện ở bước setup, chưa chạy logic S1. Chạy lại cùng nhóm test ngoài sandbox với quyền được cấp và thêm `-p no:cacheprovider`; không sửa code engine/test. [Log chạy lại](../../lab/results/pytest-stretch.txt) xác nhận 2 test pass.

## 6. Tự đánh giá và sử dụng AI

Đối chiếu [rubric](../../docs/RUBRIC.md): CP1 (25 điểm) có manifest và đọc lịch sử không rollback; CP2 (10 điểm) phân biệt quyền đọc/ghi; CP3 (25 điểm) kiểm tra đủ delete, expire và cleanup; CP4 (25 điểm) đạt số lần embed và giữ vector cũ; CP5 (15 điểm) bỏ qua 3/4 file và trả đúng chunk. Các hành vi đều có kết quả và test tương ứng ở mục 3.

Sử dụng Codex để hỗ trợ hoàn thiện TODO, giải thích code, thuật ngữ và kỹ thuật mới. Việc kiểm chứng trong phiên làm việc gồm chạy autograder, smoke runner và các drill để đối chiếu số liệu; log core, edge và stretch được dẫn ở mục 3.

## 7. Tài liệu tham khảo

- [Hướng dẫn Lab 19](../../docs/student_guide.md): quy trình thực hiện milestone và lưu bằng chứng.
- [Rubric](../../docs/RUBRIC.md): đối chiếu CP1–CP5 và bonus S1.
- [Hướng dẫn nộp bài](../../docs/SUBMISSION.md): cấu trúc sản phẩm nộp.
- [Giới hạn engine](../../docs/references/README.md) và [mã engine được cấp](../../lab/src/lakehouse_engine.py): API, JSON/JSONL, bucket và embedder mô phỏng.
