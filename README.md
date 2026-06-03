# Topic 120 — Pipeline Luồng Đa Tầng: Hệ Thống Cảnh Báo Thời Tiết

**Danh mục 12 — Xử Lý Luồng & Cơ Sở Dữ Liệu Phân Tán Thời Gian Thực**  
**Môn học:** Hệ Thống Cơ Sở Dữ Liệu Phân Tán  
**Tập dữ liệu:** `Weather_Sensors` (Nhiệt độ, Độ ẩm, Áp suất) — 50.000 sự kiện mô phỏng trên 10 tỉnh thành Việt Nam

---

## Tổng Quan

Dự án này xây dựng một **pipeline xử lý luồng phân tán 3 tầng** mô phỏng cách dữ liệu cảm biến thời tiết chạy qua các node xử lý độc lập trong hệ thống thời gian thực.

```
[CSV / Luồng]
     │
     ▼
┌─────────────┐     mp.Queue     ┌──────────────────┐     mp.Queue     ┌─────────────────────┐
│  Node A     │ ──────────────▶  │  Node B           │ ──────────────▶  │  Node C              │
│  Làm sạch  │                  │  Biến đổi          │                  │  Tổng hợp            │
│  loại null  │                  │  Celsius → Fahr.   │                  │  Nhiệt độ/Độ ẩm/    │
│             │                  │  chuẩn hóa độ ẩm  │                  │  Áp suất TB/Tỉnh    │
└─────────────┘                  └──────────────────┘                  └─────────────────────┘
  Tiến trình 1                     Tiến trình 2                           Tiến trình 3
  (node_clean.py)                  (node_transform.py)                    (node_aggregate.py)
```

Mỗi node chạy như một **tiến trình Python riêng biệt** thông qua `multiprocessing`, mô phỏng các node phân tán độc lập giao tiếp qua hàng đợi.

**Các chỉ số được đo:**
- Độ trễ từng tầng: trung bình, trung vị, P95, tối đa (độ chính xác nano giây)
- Độ trễ đầu-cuối: T_exit − T_entry
- Xác định nút thắt cổ chai
- Xử lý sự kiện đến muộn dựa trên watermark (cửa sổ cho phép đến muộn)
- Tổng hợp cửa sổ tumbling (biến thể 30 giây và 60 giây)
- Checkpoint trạng thái để phục hồi sau sự cố

---

## Cấu Trúc Dự Án

```
Topic120/
├── README.md                    ← File này
├── requirements.txt             ← Các thư viện Python cần thiết
├── dashboard.py                 ← Dashboard tương tác bằng Streamlit
│
├── src/
│   ├── generator.py             ← Tạo tập dữ liệu weather_sensors.csv
│   ├── main_30s.py              ← Chạy pipeline với cửa sổ tumbling 30 giây
│   ├── main_60s.py              ← Chạy pipeline với cửa sổ tumbling 60 giây
│   ├── node_clean.py            ← Tầng 1: Loại bỏ null, khử trùng lặp
│   ├── node_transform.py        ← Tầng 2: Celsius→Fahrenheit, chuẩn hóa độ ẩm
│   ├── node_aggregate.py        ← Tầng 3: Tổng hợp cửa sổ tumbling theo tỉnh
│   ├── watermark.py             ← Bộ xử lý watermark cho sự kiện đến muộn
│   ├── windowing.py             ← TumblingWindow với tuần tự hóa trạng thái
│   ├── metrics.py               ← LatencyTracker với phát hiện P95/nút thắt
│   ├── state_manager.py         ← Lưu/tải checkpoint JSON cho từng node
│   └── failure_sim.py           ← Mô phỏng lỗi node (kill Node B giữa chừng)
│
├── data/
│   ├── weather_sensors.csv      ← Tập dữ liệu được tạo (50.000 dòng)
│   └── checkpoints/             ← File checkpoint trạng thái JSON của từng node
│       ├── clean_30s.json
│       ├── transform_30s.json
│       ├── aggregate_30s.json
│       ├── clean_60s.json
│       ├── transform_60s.json
│       └── aggregate_60s.json
│
└── results/
    ├── report_30s.txt           ← Báo cáo độ trễ + tổng hợp (cửa sổ 30 giây)
    ├── report_60s.txt           ← Báo cáo độ trễ + tổng hợp (cửa sổ 60 giây)
    └── failure_log.txt          ← Kết quả mô phỏng lỗi
```

---

## Yêu Cầu Hệ Thống

- Python 3.9 trở lên
- Đã kiểm thử trên Python 3.10 / 3.11 / 3.12

Cài đặt thư viện:

```bash
pip install -r requirements.txt
```

**requirements.txt:**
```
pandas
matplotlib
numpy
streamlit
plotly
psutil
```

---

## Hướng Dẫn Chạy

### Bước 1 — Tạo tập dữ liệu

```bash
python src/generator.py
```

Tạo ra file `data/weather_sensors.csv` với 50.000 sự kiện cảm biến thời tiết:
- **Các cột:** `event_id`, `event_time`, `arrival_time`, `temperature_C`, `humidity`, `pressure`, `county`, `sensor_id`
- **Tỉnh thành:** 10 tỉnh thành Việt Nam (Hà Nội, TP Hồ Chí Minh, Đà Nẵng, Hải Phòng, Cần Thơ, Huế, Đà Lạt, Nha Trang, Vũng Tàu, Quảng Ninh)
- **Sự kiện lộn xộn thứ tự:** `event_time` bị lệch ngẫu nhiên ±30 giây so với `arrival_time` để mô phỏng độ trễ mạng thực tế
- **Tỉ lệ null:** ~3% số dòng có giá trị null ở nhiệt độ, độ ẩm hoặc áp suất (để kiểm thử Tầng 1)

---

### Bước 2 — Chạy pipeline theo lô

**Lựa chọn A — Cửa sổ tumbling 60 giây (khuyến nghị):**

```bash
python src/main_60s.py
```

**Lựa chọn B — Cửa sổ tumbling 30 giây:**

```bash
python src/main_30s.py
```

Cả hai script đều:
1. Tạo 3 tiến trình OS riêng biệt (Node A, B, C)
2. Đẩy toàn bộ 50.000 dòng CSV qua pipeline
3. In báo cáo phân tích độ trễ xác định tầng nút thắt cổ chai
4. Lưu báo cáo vào `results/report_60s.txt` hoặc `results/report_30s.txt`
5. Lưu trạng thái từng node vào `data/checkpoints/`

**Ví dụ kết quả (cửa sổ 60 giây):**
```
============================================================
WEATHER ALERT PIPELINE - LATENCY ANALYSIS REPORT
============================================================
Total events: 50000  |  Wall-clock time: 214s  |  Throughput: 233 events/sec

  [1. Clean (remove nulls)]   Avg: 0.002 ms  P95: 0.004 ms
  [2. Transform (C->F)]       Avg: 0.004 ms  P95: 0.008 ms
  [3. Aggregate (avg/county)] Avg: 0.010 ms  P95: 0.021 ms

  >>> BOTTLENECK: [3. Aggregate (avg/county)] with avg 0.010 ms
```

---

### Bước 3 — Chạy dashboard Streamlit (tương tác)

```bash
python -m streamlit run dashboard.py
```

Sau đó mở `http://localhost:8501` trên trình duyệt.

Dashboard cho phép bạn:
- Điều chỉnh kích thước cửa sổ (30 giây hoặc 60 giây)
- Điều chỉnh thời gian cho phép đến muộn (0–60 giây)
- Chọn số lượng sự kiện cần xử lý (500–50.000)
- Xem thống kê từng tầng pipeline, kết quả tổng hợp cửa sổ, và biểu đồ xu hướng nhiệt độ/độ ẩm theo tỉnh

---

### Bước 4 — Chạy mô phỏng lỗi (demo crash Node B)

```bash
python src/failure_sim.py
```

Script này minh họa điều xảy ra khi **Node B (Transform) bị kill** sau khi xử lý 500 sự kiện:

- Node B thoát với `sys.exit(1)` (mô phỏng crash / SIGKILL)
- Node C phát hiện sự im lặng của upstream qua `queue.get(timeout=5s)`
- Node C lưu trạng thái tổng hợp còn dở vào checkpoint
- Toàn bộ nhật ký lỗi được lưu vào `results/failure_log.txt`
- Nhật ký cho thấy cách hệ thống có thể phục hồi bằng cách khởi động lại Node B từ checkpoint cuối cùng

Đây là kịch bản "lỗi" cần thiết cho video quay màn hình minh chứng.

---

## Chi Tiết Thiết Kế Pipeline

### Tầng 1 — Làm sạch (Node A)

- **Đầu vào:** dict sự kiện thô từ CSV
- **Thao tác:** loại bỏ trường null (`temperature_C`, `humidity`, `pressure`), khử trùng lặp theo `event_id`
- **Đầu ra:** dict sự kiện sạch chuyển tiếp đến Node B
- **Trạng thái:** `processed_count`, `dropped_count`, `seen_ids` → lưu vào `clean_*.json`

### Tầng 2 — Biến đổi (Node B)

- **Đầu vào:** dict sự kiện sạch
- **Thao tác:**
  - `temperature_F = temperature_C × 9/5 + 32` (Celsius → Fahrenheit)
  - `humidity_normalized = humidity / 100` (0–100% → 0.0–1.0)
- **Đầu ra:** dict sự kiện đã làm giàu chuyển tiếp đến Node C
- **Trạng thái:** `processed_count` → lưu vào `transform_*.json`

### Tầng 3 — Tổng hợp (Node C)

- **Đầu vào:** dict sự kiện đã biến đổi
- **Kiểm tra watermark:** loại bỏ sự kiện cũ hơn `max_event_time − allowed_lateness`
- **Cửa sổ:** TumblingWindow nhóm sự kiện theo `county` và `window_key` (căn chỉnh theo epoch)
- **Tổng hợp theo tỉnh theo cửa sổ:** `avg_temperature_F`, `avg_humidity`, `avg_pressure`
- **Đầu ra:** danh sách kết quả cửa sổ vào `result_queue`
- **Trạng thái:** dữ liệu cửa sổ đầy đủ + thời gian sự kiện → lưu vào `aggregate_*.json`

### Giao Tiếp Giữa Các Node

Các node giao tiếp qua `multiprocessing.Queue` (có giới hạn, `maxsize=500`). Một sentinel `None` báo hiệu kết thúc luồng. Một `ready_queue` riêng đảm bảo tất cả node đều hoạt động trước khi producer bắt đầu gửi sự kiện.

### Watermark & Xử Lý Sự Kiện Đến Muộn

```
watermark = max_event_time_seen − allowed_lateness
if event_time < watermark:
    DROP event  (đến quá muộn để đưa vào bất kỳ cửa sổ nào)
```

Cách tiếp cận này tuân theo **watermark event-time** được mô tả trong Özsu & Valduriez Chương 22 (nền tảng xử lý luồng).

### Checkpoint Trạng Thái

Cứ mỗi 500 sự kiện, mỗi node tuần tự hóa trạng thái hiện tại vào file checkpoint JSON. Khi khởi động lại, các node gọi `state_mgr.load()` và tiếp tục từ trạng thái đã lưu. Điều này cho phép phục hồi một phần sau sự cố mà không cần xử lý lại toàn bộ tập dữ liệu.

---

## Cơ Sở Lý Thuyết (Özsu & Valduriez)

| Khái niệm | Cài đặt |
|---|---|
| Event-time vs processing-time | Cột `event_time` vs `arrival_time`; watermark dùng event-time |
| Watermark / xử lý dữ liệu muộn | Lớp `WatermarkProcessor` với `allowed_lateness` có thể cấu hình |
| Cửa sổ tumbling | `TumblingWindow` với `window_key` căn chỉnh theo epoch |
| Quản lý trạng thái phân tán | `StateManager` riêng cho từng node với file checkpoint JSON |
| Song song hóa pipeline | 3 tiến trình OS riêng biệt qua `multiprocessing`; hàng đợi có giới hạn |
| Phân tích nút thắt cổ chai | `LatencyTracker` với P95 và nhận dạng nút thắt |

---

## Bảng Tiêu Chí Chấm Điểm

| Tiêu chí | Trạng thái | Cài đặt |
|---|---|---|
| Dùng đúng cửa sổ Event-Time | ✅ | `TumblingWindow` với loại bỏ sự kiện muộn dựa trên watermark |
| Quản lý trạng thái & checkpoint | ✅ | Checkpoint JSON mỗi 500 sự kiện cho từng node |
| Phân tích độ trễ độ phân giải cao | ✅ | `perf_counter_ns()`, trung bình/trung vị/P95/tối đa theo từng tầng |
| Xác định nút thắt cổ chai | ✅ | `identify_bottleneck()` trong LatencyTracker |
| Độ bền / xử lý lỗi | ✅ | `failure_sim.py` với phát hiện crash upstream dựa trên timeout |
| Dashboard / trực quan hóa trực tiếp | ✅ | Dashboard Streamlit + Plotly |
| Tập dữ liệu đúng (Nhiệt độ/Độ ẩm/Áp suất) | ✅ | `weather_sensors.csv` với 10 tỉnh thành Việt Nam |
| 3 tầng pipeline rõ ràng | ✅ | node_clean, node_transform, node_aggregate |
| Mô phỏng sự kiện lộn xộn thứ tự | ✅ | event_time lệch ±30 giây so với arrival_time |
| Hai biến thể kích thước cửa sổ | ✅ | main_30s.py và main_60s.py |

---

## Lưu Ý

- Trên Windows, `multiprocessing` yêu cầu guard `if __name__ == '__main__':` — tất cả script điểm vào đều bao gồm điều này.
- Trên macOS (Python 3.8+), phương thức khởi động mặc định đã thay đổi từ `fork` sang `spawn`. Nếu gặp sự cố, hãy thêm `mp.set_start_method('fork')` ở đầu file `main_*.py`.
- Thư mục `data/checkpoints/` được tạo tự động. Bạn có thể xóa các file checkpoint để buộc chạy lại từ đầu.
- Dashboard chạy pipeline trong một tiến trình duy nhất (không dùng multiprocessing) để tương thích với Streamlit, nhưng các script chạy theo lô (`main_30s.py`, `main_60s.py`) sử dụng phân tán đa tiến trình thực sự.