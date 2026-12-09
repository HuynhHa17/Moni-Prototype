# Khung Đo lường Định lượng, Baseline, NAB & Diễn tập Khôi phục RTO

> [!IMPORTANT]
> **Ranh giới bắt buộc về tính trung thực của số liệu:**
> Chế độ `--mode replay` trong `src/tools/eval_benchmark.py` **chỉ là bộ kiểm thử hồi quy tất định (deterministic regression test)** dùng trong quá trình phát triển và CI để xác minh logic gom sự cố của Engine — **tuyệt đối không dùng đầu ra của `replay` làm số liệu đo thực nghiệm trong báo cáo**.
> Toàn bộ số liệu báo cáo nghiệm thu đề tài `N4.7` phải lấy từ 4 nguồn thực nghiệm độc lập dưới đây.

---

## 1. Bốn trụ cột bằng chứng thực nghiệm

1. **Đo Baseline 24–72 giờ trên lab thật (`docs/baseline.md`, `src/tools/extract_baseline.py`):**
   - `traffic-gen` chạy ở chế độ `TRAFFIC_PATTERN=diurnal` (mô phỏng nhịp ngày/đêm có giờ cao điểm, giờ thấp điểm, nhiễu Poisson và đột biến ngắn ~75 giây mỗi giờ), tuyệt đối không bơm lỗi trong suốt cửa sổ đo.
   - Trích xuất phân phối thực tế (`p50`, `p95`, `p99`, `mean`, `stddev`) để hiệu chỉnh ngưỡng cảnh báo và chứng minh **0 cảnh báo giả nổ trong suốt cửa sổ baseline**, trước khi thống nhất với mentor.
2. **Đo Live `N = 20` lần cho mỗi kịch bản lỗi (`--mode live`, lưu CSV vào `evidence/`):**
   - Điều phối trực tiếp qua `demo.sh` trên 3 máy thật (`VM1`, `VM2`, `EC2`), báo cáo: **thời gian phát hiện (trung vị, p95)** so với giới hạn lý thuyết, **tỷ lệ phát hiện (%)**, **số tin nhắn Telegram trên mỗi sự cố** (so với số cảnh báo thô nếu chỉ dùng Alertmanager), và **độ chính xác quy thuộc nguyên nhân gốc**.
3. **Đối chứng `z-score` với ngưỡng tĩnh trên bộ dữ liệu công khai NAB (`src/tools/nab_eval.py`):**
   - Chạy công thức `z-score` cửa sổ trượt 6 giờ (điều kiện khởi động lạnh tính theo thời gian `>= 3 giờ`, không commit dữ liệu NAB vào repo) trên các chuỗi `realAWSCloudwatch` của **Numenta Anomaly Benchmark (NAB)**, đối chiếu **Precision, Recall, F1 và độ trễ phát hiện** với ngưỡng tĩnh.
4. **Diễn tập khôi phục CSDL từ bản sao lưu `pg_dump` và đo RTO thật (`src/tools/backup_restore_bench.py`):**
   - Thực hiện `TRUNCATE` mô phỏng mất dữ liệu và đo thời gian `pg_restore` thực tế trên `VM2`, xác nhận khớp 100% số bản ghi (`row_parity_ok == 1`) và `/readyz` trả `HTTP 200`.

---

## 2. Khung đo lặp lại `N = 20` lần (`src/tools/eval_benchmark.py`)

Mọi kịch bản lỗi — dù tạo bằng `/admin/fault`, `docker compose stop`, `disktest.sh`, `cpu-load.sh`, `tailscale down` hay `simctl` — đều đi qua cùng một vòng đời đo:

```text
[Ghi t0] ──► [Chờ Prometheus firing] ──► [Chờ thẻ Engine] ──► [Gỡ lỗi / reset] ──► [Chờ RESOLVED]
   │
   └─ Với lỗi HTTP (/admin/fault), mốc t0 được chốt chính xác theo cờ app_fault_active{type=...} == 1
```

### Danh mục kịch bản đo

| Kịch bản | Cơ chế tạo lỗi (`demo.sh`) | Gốc kỳ vọng (DAG) | Giới hạn lý thuyết |
| :--- | :--- | :--- | ---: |
| `db_outage` | `docker compose stop postgres` (`/livez=200`, `/readyz=503`) | `workload-db` | `75s` |
| `items_api_outage` | `docker compose stop items-api` | `items-api` | `75s` |
| `nginx_outage` | `docker compose stop nginx` | `moni-nginx` | `75s` |
| `vm2_host_outage` | Tắt/cô lập toàn bộ `VM2` | `workload-vm2` | `75s` |
| `slo_5xx_burn` | `POST /admin/fault` (`error_rate=0.25`, `t0 = app_fault_active`) | `anomaly:items-api` | `135s` |
| `disk_almost_full` | `deploy/vm2-workload/chaos/disktest.sh fill 95` | `anomaly:workload-vm2` | `135s` |
| `host_high_cpu` | `deploy/vm2-workload/chaos/cpu-load.sh` | `anomaly:workload-vm2` | `195s` |
| `vpn_tunnel_cut` | `tailscale down` (probe `public` HTTPS vẫn `200`) | `vpn-tunnel` | `75s` |
| `vpn_cut_with_cloud_down` | `tailscale down` + sập `EC2` (`CloudWatch` + `path=public` lỗi) | `cloud-workload,vpn-tunnel` | `75s` |
| `dc_2n_blackout` | `src/dcsim/simctl blackout` *(profile `sim`)* | `mains` | `150s` |

### Lệnh chạy

```bash
# 1. Đo thực nghiệm trên lab thật (N=20 lần/kịch bản, xuất CSV vào evidence/)
python3 src/tools/eval_benchmark.py --mode live --n 20 \
  --prom-url http://127.0.0.1:9090 \
  --admin-url http://127.0.0.1:9999 \
  --fault-token "$WORKLOAD_FAULT_TOKEN" \
  --csv-out evidence/eval_live.csv \
  --md-out evidence/eval_live_summary.md

# 2. Kiểm thử hồi quy logic Engine (CHỈ dùng cho CI / dev regression, KHÔNG dùng làm số liệu báo cáo)
python3 src/tools/eval_benchmark.py --mode replay --n 5 \
  --csv-out .runtime/eval_replay_regression.csv
```

---

## 3. Diễn tập `pg_dump` / `pg_restore` và đo RTO (`src/tools/backup_restore_bench.py`)

Chạy trên `VM2` sau khi `pg-backup` đã sinh bản sao lưu `.dump` trong volume `workload-pg-backups`:

```bash
cd ~/Moni-Prototype && source .env

python3 src/tools/backup_restore_bench.py \
  --mode live \
  --compose-file deploy/vm2-workload/compose.yaml \
  --env-file .env \
  --readyz-url "http://${WORKLOAD_APP_BIND_IP}:9898/readyz" \
  --csv-out evidence/restore_rto.csv
```

Công cụ tự động tạm dừng nhận request ghi trong phần tư giây chụp đối chiếu + `TRUNCATE` + `pg_restore`, mở lại dịch vụ ngay trong khối `finally`, kiểm tra `/readyz == 200` và ghi nhận `rows_before_loss`, `rows_after_restore`, `row_parity_ok` (`1`) cùng `rto_seconds`.

---

## 4. Đánh giá `z-score` 6h trên NAB & Trích xuất Baseline (`PR C`)

```bash
# 1. Đối chứng z-score (khởi động lạnh >= 3h tính theo thời gian) với ngưỡng tĩnh trên NAB
#    Tự tải bộ chuỗi realAWSCloudwatch vào .runtime/nab-cache (gitignored, không commit dữ liệu NAB)
python3 src/tools/nab_eval.py \
  --fetch-cache .runtime/nab-cache \
  --csv-out evidence/nab_eval.csv \
  --md-out evidence/nab_eval_summary.md

# 2. Trích xuất bảng phân vị p50/p95/p99/mean/stddev và xác nhận 0 cảnh báo giả sau 48h đo baseline
python3 src/tools/extract_baseline.py \
  --prom-url http://127.0.0.1:9090 \
  --hours 48 \
  --csv-out evidence/baseline_48h.csv \
  --md-out docs/baseline.md
```

