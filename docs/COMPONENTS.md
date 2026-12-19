# Thành phần đang chạy (nguồn sự thật — luật L5)

Thứ không có trong bảng thì xoá. Thêm hay bớt service, job Prometheus, nút DAG hay nhãn `service` trong rule thì sửa bảng này trong cùng PR. `tests/test_no_dead_things.py` đọc cột đầu (tên trong dấu `` ` ``) và đối chiếu với 3 file compose, `prometheus.yml`, topology của `inventory.example.yml` và `rules/*.yml`.

## VM1 — monitoring (`monitoring-vm1`)

| Thành phần | Loại | Vì sao tồn tại | Ai giám sát nó |
|---|---|---|---|
| `prometheus` | compose, job | Thu thập số liệu, đánh giá rule | Watchdog → deadman (EC2) + hb-a |
| `alertmanager` | compose, job | Chuyển alert tới Engine; Watchdog tới deadman; đường thẳng Telegram khi Engine hỏng | `AlertmanagerNotificationFailed`, Watchdog |
| `webhook` (Engine) | compose, job | Gom sự cố theo DAG, gửi thẻ Telegram | `EngineDown`, `EngineLagging`, `EngineFailOpenRelay` |
| `postgres` (`moni_history`) | compose | Lịch sử sự cố của Engine: bằng chứng cho EVAL | Engine `moni_engine_ready` → `EngineFailOpenRelay` |
| `grafana` | compose | Dashboard, xem log | Probe `http://grafana:3000/api/health` (job `http`, ngoài DAG) |
| `blackbox`, `blackbox-exporter` | compose, job | Probe HTTP/ICMP/TCP tới EC2 và đường VPN | `ProbeScrapeFailed`, `ExporterDown` |
| `http` | job | Probe HTTP: `/healthz` công khai của EC2, Grafana | `ServiceHttpDown` |
| `icmp` | job | Ping các máy qua Tailscale | `HostDown` |
| `node-exporter` | compose (cả 3 máy), nút DAG | Số liệu máy | `ExporterDown`, `HostDown` |
| `node` | job | Scrape `node-exporter` của 3 máy | `ExporterDown` |
| `loki` | compose, job, nhãn rule | Lưu log 14 ngày | `LogIngestionStopped` |
| `alloy` | compose (cả 3 máy), job | Đẩy log container và journald (`deadman`, `caddy` gồm access log, `ssh`, `moni-chaos`; nhãn `service` theo tên unit) vào Loki | `LogIngestionStopped` (tổng), `LogShipperDown` (từng máy) |
| `cloudwatch-exporter` | compose | Số liệu EC2 từ AWS: status check, credit CPU (IAM user chỉ đọc, key trong file secret) | `ExporterDown` |
| `cloud-api` | job | Scrape `cloudwatch-exporter` | `ExporterDown` |
| `moni-ml` | compose | Bộ dự báo cạn kiệt (OLS 15 phút cho RAM, đĩa, container; Theil-Sen 3 giờ cho TSDB và CPU Credit), nền chu kỳ Fourier 24h, phần dư bậc 1 và Isolation Forest đa chiều ghép Prometheus + Loki LogQL trên cả 3 máy (lưu vòng 48h, lọc `test_window_ranges` và `dag_snapshots` qua `grafana_ro`) | `ExporterDown` |
| `ml` | job | Scrape `moni-ml` (`:8082/metrics`, giới hạn `moni_ml_.*` qua `metric_relabel_configs`) | `ExporterDown` |
| `moni-hb-a` | systemd timer | Báo healthchecks.io VM1 còn sống | healthchecks.io |

## VM2 — DB được giám sát + GPU giả lập (`workload-vm2`)

| Thành phần | Loại | Vì sao tồn tại | Ai giám sát nó |
|---|---|---|---|
| `workload-vm2` | nút DAG | Máy VM2 | `HostDown` |
| `postgres` (DB `workload`) | compose | DB mục tiêu giám sát, chỉ có role `exporter` đọc số liệu | `WorkloadDatabaseDown` |
| `postgres-exporter` | compose, job `postgres` | Số liệu DB | `ExporterDown` |
| `workload-db` | nút DAG | PostgreSQL trên VM2 (alias `postgres`, `postgres-exporter`) | `WorkloadDatabaseDown` |
| `cadvisor` | compose, job, nút DAG | Số liệu container. Chỉ đặt ở VM2: EC2 quá yếu (1 GB, credit CPU), VM1 canh container bằng job scrape/probe riêng | `ExporterDown`, `ContainerDown` |
| `gpu-sim` | compose | 1 GPU giả lập chuẩn dcgm-exporter | `ExporterDown`, rule GPU |
| `gpu` | job | Scrape `gpu-sim` | `ExporterDown` |
| `gpu-0` | nút DAG | GPU 0 của `gpu-sim` | `GpuLost`, `GpuOverheat`, `GpuEccDoubleBit` |

## EC2 — cloud (`cloud-workload`, t4g.micro arm64)

| Thành phần | Loại | Vì sao tồn tại | Ai giám sát nó |
|---|---|---|---|
| `cloud-workload` | nút DAG | Máy EC2, quan sát qua `vpn-tunnel` | `HostDown`, `CloudVmStatusCheckFailed` |
| `caddy` | systemd | HTTPS công khai: `/healthz`, `POST /ping` cho deadman | `ServiceHttpDown` |
| `cloud-ingress` | nút DAG, nhãn rule | Caddy nhìn từ Internet (probe `/healthz`) | `ServiceHttpDown` |
| `moni-deadman` | systemd | Báo Telegram khi VM1 im lặng | healthchecks.io qua hb-b |
| `tailscale` | systemd (cả 3 máy) | Đường hầm VPN | `VpnTunnelDown` |
| `vpn-tunnel` | job, nút DAG | Đường Tailscale VM1 ↔ EC2 | `VpnTunnelDown` |
| `uplink`, `vm1-uplink` | job, nút DAG | Đường ra Internet của VM1: Blackbox ping hai resolver công khai; đường hầm và HTTPS công khai quan sát qua nó (L62) | `MonitoringUplinkDown` |

## Bên ngoài

| Thành phần | Vì sao | Ghi chú |
|---|---|---|
| `healthchecks.io` (`hb-a`, `hb-b`) | Bên canh duy nhất nằm ngoài cả 3 máy | Rotate URL trước demo |
| `Telegram bot` | Kênh báo duy nhất (Engine, telegram-direct, deadman dùng chung) | Không ai giám sát — chấp nhận |
