# Quy trình Đo Baseline 24–72 Giờ & Hiệu chỉnh Ngưỡng Cảnh báo (`N4.7`)

> **Trạng thái hiện tại:** `PENDING_BASELINE_RUN` — Tuyệt đối không điền số liệu giả định trước khi hoàn tất cửa sổ thu thập 24–72 giờ trên lab 3 máy (`VM1`, `VM2`, `AWS EC2`).

Theo yêu cầu đề cương **`N4.7`** (*"Chỉ tiêu định lượng cụ thể cần được UTH và mentor VNPT thống nhất sau khi chốt dữ liệu, không đặt ngưỡng tùy ý trước khi đo baseline"*), tài liệu này quy định quy trình đo nền, nguyên tắc hiệu chỉnh từng nhóm ngưỡng và lệnh trích xuất tự động từ Prometheus TSDB.

---

## 1. Điều kiện chạy Baseline (24–72 Giờ)

1. **Kiểm tra sạch trước khi bấm giờ (`t_start`):**
   ```bash
   ./demo.sh reset
   ./demo.sh preflight
   date -u +"Baseline started at: %Y-%m-%dT%H:%M:%SZ"
   ```
2. **Lưu lượng nền giống thực tế (`TRAFFIC_PATTERN=diurnal`):**
   - `traffic-gen` trên `VM1` tự động tạo sóng ngày/đêm (thấp điểm ban đêm `~0.65x`, cao điểm sáng/chiều `~1.38x`), nhiễu thời gian đến theo phân phối Poisson và 1 đợt đột biến ngắn (`~75 giây`, `1.85x`) mỗi giờ.
   - Giữ cả 3 máy (`VM1`, `VM2`, `AWS EC2` ở chế độ `CpuCredits=standard`) chạy liên tục, **không tạo bất kỳ lỗi cố tình nào** trong suốt 24–72 giờ.

---

## 2. Lệnh Trích xuất Số liệu Sau Khi Đủ 24–72 Giờ

Chạy trực tiếp trên `VM1` để ghi bảng phân vị (`Min`, `p50`, `p95`, `p99`, `Max`, `Mean ± Std`) và kiểm chứng **`0` cảnh báo giả**:

```bash
python3 src/tools/extract_baseline.py \
  --prom-url http://127.0.0.1:9090 \
  --hours 48 \
  --csv-out evidence/baseline_48h.csv \
  --md-out docs/baseline.md
```

---

## 3. Nguyên tắc Chốt Ngưỡng để Thống nhất với Mentor

| Nhóm cảnh báo | Rule trong Prometheus | Quy tắc chốt từ số liệu Baseline |
| :--- | :--- | :--- |
| **Bão hòa tài nguyên (Ngưỡng tĩnh)** | `HostHighCpu`, `HostHighMemory`, `FilesystemAlmostFull`, `ContainerHighMemory` | Đặt cao hơn `max(p99_baseline + 15%, mean + 4·stddev)` kết hợp cửa sổ duy trì `for: 2m–5m` để mọi đỉnh tải tự nhiên và đột biến ngắn 75s không bao giờ gây báo giả, nhưng kịch bản gây lỗi thật (`cpu-load.sh`, `disktest.sh fill 95`) luôn vượt ngưỡng chắc chắn. |
| **Bất thường thống kê (`z-score` 6h)** | `CpuUsageAnomaly`, `HttpTrafficAnomaly`, `HttpLatencyAnomaly` | Tự thích nghi theo `mean6h` và `stddev6h` (`offset 10m`, khởi động lạnh $\ge 3\text{ giờ}$). Sàn `stddev` (`0.02` cho CPU, `0.05 req/s` cho lưu lượng, `5 ms` cho độ trễ) và ngưỡng biên độ tuyệt đối/tương đối (`+15%` CPU, `±50%` lưu lượng, `+50 ms` & `1.5x` độ trễ, `for: 10m`) được đối chiếu với `stddev` thực tế của baseline và kiểm chứng độc lập trên bộ dữ liệu công khai **NAB** (`src/tools/nab_eval.py`). |
| **Chất lượng dịch vụ (SLO Multi-Burn)** | `ServiceSloFastBurn`, `ServiceSloSlowBurn` | Theo mục tiêu SLO `99.9%` (ngân sách lỗi `0.1%`): Fast Burn `14.4x` (`1.44%` ở cửa sổ `5m` & `1h`, `for: 2m`) và Slow Burn `6x` (`0.6%` ở cửa sổ `30m` & `6h`, `for: 15m`), kèm rào lưu lượng tối thiểu `> 0.2 req/s` thấp hơn đáy ban đêm của `traffic-gen` (`~0.8 req/s`). |
| **Tính sẵn sàng & Mất thu thập** | `ServiceHttpDown`, `WorkloadDatabaseDown`, `HostDown`, `ExporterDown`, `VpnTunnelDown` | Phân tách nhị phân theo `probe_success == 0` (với `up == 1`) hoặc `up == 0` duy trì `for: 1m` kèm `keep_firing_for: 1m`; mất exporter luôn gắn `moni_state: unknown` để không báo sập giả. |
