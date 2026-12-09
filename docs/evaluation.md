# Khung Đo lường Định lượng, Đối chứng & Diễn tập Khôi phục RTO (`PR 4`)

Tài liệu này mô tả bộ đo tự động (`src/tools/eval_benchmark.py`) và bộ diễn tập đo thời gian khôi phục PostgreSQL (`src/tools/backup_restore_bench.py`) nhằm cung cấp bằng chứng thực nghiệm lặp lại được cho toàn bộ 10 kịch bản lỗi và các chỉ số `OPS-01` / `OPS-02`.

---

## 1. Khung đo lặp lại `N = 20` lần (`src/tools/eval_benchmark.py`)

Mọi kịch bản lỗi — dù tạo bằng `/admin/fault`, `docker stop`, `disktest.sh`, `cpu-load.sh`, `tailscale down` hay `simctl` — đều được bọc chung trong một vòng đời thống nhất:

```text
[Ghi t0] ──► [Chờ Prometheus firing] ──► [Chờ thẻ Engine] ──► [Gỡ lỗi] ──► [Chờ RESOLVED]
   │
   └─ Với lỗi HTTP (/admin/fault), mốc t0 được chốt chính xác theo cờ app_fault_active{type=...} == 1
```

### Danh mục 10 kịch bản đo

| Kịch bản | Cơ chế tạo lỗi | Gốc kỳ vọng (DAG) | Giới hạn lý thuyết |
| :--- | :--- | :--- | ---: |
| `db_outage` | `docker compose stop postgres` (`/livez=200`, `/readyz=503`) | `workload-db` | `75s` |
| `items_api_outage` | `docker compose stop items-api` | `items-api` | `75s` |
| `nginx_outage` | `docker compose stop nginx` | `moni-nginx` | `75s` |
| `vm2_host_outage` | Tắt/cô lập toàn bộ `VM2` | `workload-vm2` | `75s` |
| `slo_5xx_burn` | `POST /admin/fault` (`error_rate=0.25`, `t0 = app_fault_active`) | `anomaly:items-api` | `135s` |
| `disk_almost_full` | `deploy/vm2-workload/chaos/disktest.sh fill` | `anomaly:workload-vm2` | `135s` |
| `host_high_cpu` | `deploy/vm2-workload/chaos/cpu-load.sh` | `anomaly:workload-vm2` | `195s` |
| `vpn_tunnel_cut` | `tailscale down` (probe `public` HTTPS vẫn `200`) | `vpn-tunnel` | `75s` |
| `vpn_cut_with_cloud_down` | `tailscale down` + sập `EC2` (`CloudWatch` + `path=public` lỗi) | `cloud-workload,vpn-tunnel` | `75s` |
| `dc_2n_blackout` | `src/dcsim/simctl blackout` | `mains` | `150s` |

### Cách chạy

```bash
# 1. Chạy bộ phát lại tất định (dùng trực tiếp DAG, Engine & Notifier của Moni, N=20 lần/kịch bản)
python3 src/tools/eval_benchmark.py --mode replay --n 20 \
  --csv-out .runtime/eval_replay.csv \
  --md-out .runtime/eval_summary.md

# 2. Chạy thực nghiệm trên lab thật (VM1 điều phối SSH tới VM2/EC2 và gọi /admin/fault)
python3 src/tools/eval_benchmark.py --mode live --n 20 \
  --prom-url http://127.0.0.1:9090 \
  --admin-url http://<VM2_BIND_IP>:9999 \
  --fault-token "$WORKLOAD_FAULT_TOKEN" \
  --csv-out .runtime/eval_live.csv \
  --md-out .runtime/eval_live_summary.md
```

---

## 2. Diễn tập `pg_dump` / `pg_restore` và đo RTO (`OPS-01` / `OPS-02`)

Chạy trên `VM2` sau khi `pg-backup` đã sinh ít nhất 1 bản archive trong volume `workload-pg-backups`:

```bash
cd ~/Moni-Prototype

# Bước 1: Kích hoạt 1 lượt sao lưu tức thì (hoặc chờ lịch hằng ngày)
sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml logs --tail=10 pg-backup

# Bước 2: Chạy diễn tập TRUNCATE -> pg_restore -> đo RTO & kiểm tra 100% số dòng + /readyz 200
python3 src/tools/backup_restore_bench.py --mode live \
  --readyz-url http://<VM2_BIND_IP>:9898/readyz \
  --csv-out .runtime/restore_rto.csv
```

Kết quả JSON và CSV ghi nhận trực tiếp `rows_before_loss`, `rows_after_restore`, `row_parity_ok` (`1`), `rto_seconds` và `readyz_status` (`200`).
