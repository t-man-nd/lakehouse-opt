# Cập nhật logger cho pipeline

Ngày cập nhật: 04/12/2026.

Pipeline đã được bổ sung cơ chế ghi log đồng thời ra **terminal và file**, giúp theo dõi bước đang chạy, công việc đang thực hiện, kết quả xử lý và nguyên nhân lỗi. Mỗi lần chạy có một `run_id` và thư mục lưu riêng để giữ lịch sử.

## 1. Những file đã thay đổi

| File | Thay đổi |
|---|---|
| [lakehouse_pipeline.py](../lakehouse_pipeline.py) | Thêm logger, thu thập thông báo từ các bước, ghi tiến trình, lưu kết quả và xử lý lỗi. |
| [scripts/demo_pipeline_logging.py](../scripts/demo_pipeline_logging.py) | Thêm demo phát lại kết quả có sẵn để xem luồng log khi thành công hoặc khi gặp lỗi. |
| [tests/test_pipeline_logging.py](../tests/test_pipeline_logging.py) | Thêm 8 kiểm thử cho cơ chế ghi log và điều phối pipeline. |
| [docs/PIPELINE_RUNBOOK.md](PIPELINE_RUNBOOK.md) | Bổ sung hướng dẫn đọc log, theo dõi terminal và chạy demo. |
| [.gitignore](../.gitignore) | Bỏ qua `logs/` và `.tools/` khi theo dõi bằng Git. |

## 2. So với cách ghi log trước đây

Trước đây, hàm `log()` chủ yếu in giờ và thông báo ngắn ra terminal. Pipeline thu thập kết quả từng bước và ghi báo cáo vào `docs/pipeline_run*.json` khi kết thúc; các file báo cáo cùng tên bị ghi đè ở lần chạy tiếp theo. Lỗi khởi tạo Spark nằm ngoài khối xử lý lỗi của lần chạy nên chưa được lưu vào báo cáo đó.

Sau cập nhật:

- Mỗi sự kiện có thời gian UTC kèm múi giờ, mức log, `run_id`, tên bước, loại sự kiện và nội dung.
- Thông báo xuất hiện ngay trên terminal, đồng thời được ghi và `flush()` vào file.
- Có bản lưu riêng cho từng lần chạy, cùng bản báo cáo mới nhất tại đường dẫn cũ trong `docs/`.
- Lưu trạng thái trước và sau mỗi bước để theo dõi cả khi pipeline đang chạy.
- Ghi nhận cả lỗi khởi tạo Spark, lỗi trong bước xử lý, lỗi dừng Spark và lỗi lưu báo cáo.

## 3. Các thành phần mới trong `lakehouse_pipeline.py`

| Thành phần | Vai trò |
|---|---|
| `PipelineLogger` | Ghi sự kiện ra terminal, `pipeline.log` và `events.jsonl`; dùng khóa để tránh các lần ghi từ luồng heartbeat xen lẫn nhau. |
| `StageOutput` và `capture()` | Thu thập các dòng Python `stdout`/`stderr` trong giai đoạn được bao lại, gắn tên bước rồi ghi thành `STAGE_OUTPUT`. `stdout` dùng mức `INFO`, `stderr` dùng mức `WARNING`. |
| `heartbeat()` | Phát thông báo định kỳ trong lúc khởi tạo Spark, xử lý bước hoặc dừng Spark. |
| `save_snapshot()` | Ghi trạng thái vào file tạm rồi thay thế file JSON đích, hạn chế việc người đọc gặp JSON đang ghi dở. |
| `log_result()` | Chọn các chỉ số cần hiển thị trên terminal và ghi kết quả từng batch, cảnh báo, kết quả kiểm tra. |
| `STEP_DESCRIPTIONS` | Mô tả công việc của từng bước khi phát `STEP_START`. |
| `build_fixture_steps()` | Tách luồng fixture thành `fixture_bronze` và `fixture_silver` để mỗi bước có log riêng. |

Việc import và khởi tạo Spark được chuyển vào khối xử lý lỗi sau khi logger đã sẵn sàng. Vì vậy, lỗi thiếu thư viện hoặc lỗi khởi tạo phiên Spark cũng được lưu lại.

## 4. Terminal hiển thị những gì?

Định dạng dòng log:

```text
timestamp | level | run_id | step | event | message | details
```

Trong đó, `details` chứa các trường bổ sung dưới dạng JSON khi có thông tin cần ghi. Traceback được hiển thị thành nhiều dòng trong terminal và `pipeline.log`; trong JSONL, traceback nằm trong một trường của sự kiện.

| Sự kiện | Ý nghĩa |
|---|---|
| `RUN_START` | Bắt đầu lần chạy; ghi nguồn, tháng dữ liệu, thư mục lakehouse, danh sách bước và tham số chạy. |
| `SPARK_START`, `SPARK_READY` | Khởi tạo Spark và thông báo phiên bản khi sẵn sàng. |
| `STEP_START` | Mô tả bước sắp thực hiện, vị trí bước và tổng số bước được chọn. |
| `STEP_RUNNING` | Thông báo giai đoạn hiện tại vẫn đang chạy, kèm thời gian đã trôi qua. |
| `STAGE_OUTPUT` | Thông báo Python do mã của bước xử lý phát ra. |
| `STEP_RESULT`, `BATCH_RESULT` | Các chỉ số tổng hợp và thông tin từng batch mà bước trả về. |
| `WORK_SKIPPED` | Feed đã được áp dụng trước đó, không có thay đổi mới. |
| `DQ_WARNING`, `VALIDATION_RESULT` | Cảnh báo dữ liệu tham chiếu hoặc kết quả kiểm tra dữ liệu. |
| `STEP_END` | Kết thúc bước, kèm trạng thái và thời gian xử lý. |
| `STEP_FAILED`, `RUN_FAILED` | Ghi lỗi, giai đoạn lỗi và traceback. |
| `STEP_SKIPPED` | Bước chưa chạy bị bỏ qua vì pipeline đã dừng trước đó. |
| `SPARK_STOP`, `SPARK_STOPPED`, `SPARK_STOP_FAILED` | Theo dõi quá trình dừng Spark. |
| `REPORT_SAVED`, `REPORT_FAILED` | Kết quả lưu báo cáo. |
| `RUN_END` | Trạng thái cuối, tổng thời gian, mã thoát và thư mục log. |

Heartbeat mặc định là **30 giây**. Đây là thông báo cho biết runner còn hoạt động; không biểu thị phần trăm hoàn thành hoặc bảo đảm Spark job đang tiến triển.

## 5. Các chỉ số xử lý được ghi

Logger sử dụng kết quả mà từng bước trả về, không chạy thêm truy vấn Spark chỉ để tạo log.

| Bước | Ví dụ thông tin xuất hiện trong log |
|---|---|
| `reference` | Số zone, số CBD zone, khả năng sử dụng dữ liệu tham chiếu và phiên bản dimension. |
| `bronze` | Tổng số dòng, phiên bản Bronze, file nguồn, batch đã nạp/bỏ qua, số dòng thiếu metadata và thay đổi kiểu dữ liệu. |
| `profile` | Phiên bản Bronze được khảo sát, đường dẫn báo cáo và số khóa xuất hiện ở nhiều file. |
| `silver` | Số dòng đầu vào, số dòng Silver/rejected, insert/update/no-op, lý do loại và kết quả đối soát. |
| `cdc` | Batch correction, số dòng trước/sau, phiên bản trước/sau, kế hoạch MERGE và metrics thực tế. |
| `evolution` | Tên cột, trạng thái schema evolution và kiểm tra NULL ở dữ liệu cũ. |
| `time_travel` | Số phiên bản, số MERGE commit, số phiên bản cũ đã truy vấn và số dòng thay đổi/thêm mới. |
| `gold` | Số trip, số dòng tổng hợp, phiên bản các bảng và kết quả đối chiếu với SQL hoặc nguồn bên ngoài. |
| `benchmark` | Số dòng, số vòng benchmark; kết quả chi tiết của các phương án nằm trong `run.json`. |

Các mảng kết quả phân tích và mẫu dữ liệu lớn được giữ trong `run.json`. Danh sách batch do Silver trả về có thể bao gồm **cả batch lịch sử**; dùng `processed_this_run` để xác định batch được xử lý trong lần chạy hiện tại.

## 6. File kết quả của mỗi lần chạy

Mặc định, log được lưu dưới thư mục gốc dự án đã phân giải bởi `get_paths()`:

```text
logs/<run_id>/
├── pipeline.log
├── events.jsonl
├── run.json
└── RESULTS.md
```

- `pipeline.log`: log dễ đọc, tương ứng với các sự kiện xuất ra terminal.
- `events.jsonl`: mỗi dòng là một sự kiện JSON, thuận tiện cho việc lọc và phân tích.
- `run.json`: thông tin lần chạy, tham số, trạng thái từng bước và kết quả đầy đủ. Được cập nhật trước/sau mỗi bước và khi hoàn tất.
- `RESULTS.md`: báo cáo tổng hợp sau khi kết thúc.

Các đường dẫn `docs/pipeline_run*.json` và `docs/RESULTS*.md` vẫn được cập nhật để giữ cách sử dụng cũ. Những bản này thể hiện lần chạy mới nhất theo hậu tố tương ứng và sẽ bị ghi đè; các thư mục theo `run_id` giữ lịch sử độc lập.

## 7. Cách chạy và xem log trên terminal

Chạy từ thư mục gốc repo trong môi trường đã cấu hình Python, Java, Spark/Delta và các phụ thuộc Windows cần thiết:

```powershell
.venv/Scripts/python.exe lakehouse_pipeline.py --heartbeat-seconds 10
```

Chỉ chạy một số bước và chọn thư mục log:

```powershell
.venv/Scripts/python.exe lakehouse_pipeline.py --steps reference bronze profile --log-dir logs --heartbeat-seconds 10
```

Log tự động xuất trên terminal đang chạy lệnh. Để theo dõi file của lần chạy mới nhất từ một terminal PowerShell khác:

```powershell
$run = Get-ChildItem logs -Directory | Sort-Object Name | Select-Object -Last 1
Get-Content -LiteralPath (Join-Path $run.FullName 'pipeline.log') -Wait
```

Nếu dùng `--log-dir` tùy chỉnh hoặc `LAKEHOUSE_ROOT`, thay `logs` trong lệnh theo dõi bằng đường dẫn tương ứng. Giá trị `--heartbeat-seconds` phải lớn hơn 0.

## 8. Xử lý khi có lỗi hoặc bị ngắt

- Khi một bước phát sinh exception, pipeline lưu thông báo lỗi và traceback, đánh dấu bước đó `FAILED`, dừng các bước tiếp theo và ghi chúng là `SKIPPED`.
- Lỗi khởi tạo Spark được ghi với `failed_phase = spark_init`; các bước chưa bắt đầu đều được đánh dấu `SKIPPED`.
- Ctrl+C trong quá trình khởi tạo/thực thi được ghi nhận là `INTERRUPTED`, với mã thoát 130 nếu không có lỗi lưu báo cáo làm thay đổi trạng thái cuối.
- Lỗi khi dừng Spark được ghi thêm vào `shutdown_error`, giữ lại thông tin lỗi xử lý ban đầu nếu có.
- Lỗi lưu báo cáo tạo `REPORT_FAILED`; runner cố giữ bản JSON trong thư mục riêng và trả mã thoát khác 0.

Mã thoát thông thường là 0 khi thành công và 1 khi thất bại. Nếu tiến trình bị tắt cưỡng bức, lần chạy có thể chưa có `RUN_END`, còn snapshot cuối vẫn là `RUNNING`. Các sự kiện đã được ghi và flush trước đó vẫn có thể được dùng để điều tra.

## 9. Demo và kiểm thử đã thực hiện

### Demo phát lại kết quả

```powershell
.venv/Scripts/python.exe scripts/demo_pipeline_logging.py
.venv/Scripts/python.exe scripts/demo_pipeline_logging.py --fail-step silver
```

Script đọc kết quả có sẵn từ `docs/pipeline_run_tlc_dev.json` và đưa chúng qua runner ghi log bằng các hàm bước được thay thế. Mọi sự kiện và snapshot được đánh dấu `REPLAY_DEMO`; không khởi tạo Spark thật hoặc xử lý dữ liệu nguồn mới. Thời gian trong log đo thời gian phát lại, còn số dòng và phiên bản bảng lấy từ báo cáo đã lưu.

Kết quả đã quan sát:

| Kịch bản | Kết quả |
|---|---|
| Phát lại đầy đủ | 8 bước có trạng thái `OK`, lần chạy `SUCCESS`, mã thoát 0; log xuất cả trên terminal và file. |
| Gây lỗi mô phỏng ở Silver | 3 bước đầu `OK`, Silver `FAILED`, 4 bước sau `SKIPPED`; có traceback, mã thoát 1. |

Output demo được lưu trong `artifacts/logging-replay-demo/logs/<run_id>/`. Lệnh demo thứ hai cố ý trả mã lỗi 1 để minh họa cách xử lý thất bại.

### Kiểm thử tự động

```powershell
.venv/Scripts/python.exe -m pytest tests/test_pipeline_logging.py -q
```

Kết quả đã chạy: **8 passed**. Các trường hợp gồm thu thập thông báo/Unicode/heartbeat và snapshot đang chạy; lỗi trong bước; lỗi khởi tạo; tách hai bước fixture; giữ lịch sử qua nhiều lần chạy; Ctrl+C; lỗi dừng Spark; lỗi lưu báo cáo. Các kiểm thử thay thế phiên Spark và hàm xử lý bước, đồng thời thực thi runner và cơ chế ghi log thật.

### Lần chạy Spark thật

Đã tạo môi trường `.venv`, cài thư viện của repo và tải JDK 17 vào `.tools/` để thử chạy. Lần thử Spark thật trên Windows dừng ở `spark_init` vì thiếu `HADOOP_HOME`/`winutils.exe`. Logger đã lưu lỗi và đánh dấu các bước tiếp theo `SKIPPED`; chưa xác nhận được một lần ETL thật hoàn chỉnh trên máy này.

Log của lần thử đó nằm tại:

```text
artifacts/logging-demo/logs/20261204T083235_207197Z_d389e11d/pipeline.log
```

## 10. Phạm vi thu thập log

`capture()` thu thập thông báo qua Python `stdout`/`stderr` trong các giai đoạn được bao lại. Thông báo trực tiếp từ JVM/native Spark vẫn dùng cơ chế log riêng của Spark và có thể xuất trên terminal mà không được sao chép vào `pipeline.log`. Thông tin exception và traceback mà Python nhận được vẫn được logger lưu theo cơ chế trên.

Tham khảo thêm hướng dẫn vận hành tại [PIPELINE_RUNBOOK.md](PIPELINE_RUNBOOK.md#live-pipeline-logs).
