# Thành phần đang chạy (nguồn sự thật — luật L5)

Trạng thái **đích sau các PR A, B, C**. Thứ không có trong bảng thì xoá. Thêm hay bớt service thì sửa bảng này trong cùng PR.

## VM1 — monitoring (`monitoring-vm1`)

| Thành phần | Loại | Vì sao tồn tại | Ai giám sát nó |
|---|---|---|---|
| prometheus | compose | Thu thập số liệu, đánh giá rule | Watchdog → deadman (EC2) + hb-a |
| alertmanager | compose | Chuyển alert tới Engine; Watchdog tới deadman; đường thẳng Telegram khi Engine hỏng | `AlertmanagerNotificationFailed`, Watchdog |
| webhook (Engine) | compose | Gom sự cố theo DAG, gửi thẻ Telegram | `EngineDown`, `EngineLagging`, `EngineFailOpenRelay` |
| postgres (`moni_history`) | compose | Lịch sử sự cố: bằng chứng cho EVAL | Engine `moni_engine_ready` → `EngineFailOpenRelay` |
| grafana | compose | Dashboard, xem log | **Cần quyết ở PR A**: probe `/api/health` hoặc ghi "chấp nhận" |
| blackbox | compose | Probe HTTP/ICMP/TCP tới EC2, VPN | `ProbeScrapeFailed` |
| node-exporter | compose | Số liệu máy VM1 | `ExporterDown` |
| loki | compose | Lưu log 14 ngày | `LogIngestionStopped` |
| alloy | compose | Đẩy log container VM1 vào Loki | `LogIngestionStopped` (tổng) |
| traffic-gen | compose | Tạo traffic nền cho shop để SLO/anomaly có dữ liệu | `HttpTrafficAnomaly` (gián tiếp) |
| moni-hb-a | systemd timer | Báo healthchecks.io VM1 còn sống | healthchecks.io |

## VM2 — workload DB + GPU giả lập (`workload-vm2`)

| Thành phần | Loại | Vì sao tồn tại | Ai giám sát nó |
|---|---|---|---|
| postgres (`shop_db`) | compose | DB của shop (mục tiêu giám sát) | `WorkloadDatabaseDown` |
| postgres-exporter | compose | Số liệu DB | `ExporterDown` |
| node-exporter | compose | Số liệu máy VM2 | `ExporterDown`, `HostDown` |
| cadvisor | compose | Số liệu container | `ExporterDown`, `ContainerDown` |
| gpu-sim | compose | 1 GPU giả lập chuẩn dcgm-exporter | `ExporterDown`, rule GPU |
| alloy | compose | Đẩy log VM2 vào Loki | `LogIngestionStopped` |

## EC2 — cloud workload (`cloud-workload`, t4g.micro arm64)

| Thành phần | Loại | Vì sao tồn tại | Ai giám sát nó |
|---|---|---|---|
| catalog-api, order-api, payment-mock | compose | Shop (mục tiêu giám sát). **Mã nguồn ở repo riêng `HuynhHa17/shop-api`**, image `ghcr.io/huynhha17/shop-api:v2.0.0` (pin digest trong compose). Đổi phiên bản thì cập nhật dòng này | `ServiceHttpDown`, SLO, anomaly |
| node-exporter | compose | Số liệu máy EC2 | `ExporterDown`, `HostDown` |
| alloy | compose | Đẩy log EC2 + journal deadman/caddy | `LogIngestionStopped` |
| caddy | systemd | HTTPS công khai cho shop và `/ping` | `ServiceHttpDown` (path public) |
| moni-deadman | systemd | Báo Telegram khi VM1 im lặng | healthchecks.io qua hb-b |
| tailscale | systemd (cả 3 máy) | Đường hầm VPN | `VpnTunnelDown` |

## Bên ngoài
| Thành phần | Vì sao | Ghi chú |
|---|---|---|
| healthchecks.io (`hb-a`, `hb-b`) | Bên canh duy nhất nằm ngoài cả 3 máy | Rotate URL trước demo |
| Telegram bot | Kênh báo duy nhất (Engine, telegram-direct, deadman dùng chung) | **Không ai giám sát** — chấp nhận, kênh dự phòng nằm trong BACKLOG |

## Phải quyết trong PR A (theo L5)
- **cloudwatch-exporter** (profile `cloudwatch`, job `cloud-api`, rule `CloudVmStatusCheckFailed`, `CloudCpuCreditsLow`).
  - Kiểm trên VM1: `sudo docker compose --env-file .env -f deploy/vm1-monitoring/compose.yaml ps cloudwatch-exporter`.
  - **Không chạy → xoá cả exporter, job, 2 rule, test, docs**, vì đó là rule chết như `ExternalDeadmanDown`. Credit CPU được giữ bằng `credit_specification=standard` cùng AWS Budget alert (mục Go/No-Go).
  - Đang chạy → giữ và ghi vào bảng.
- **grafana** chưa có ai giám sát: thêm 1 probe blackbox `http://grafana:3000/api/health` (job `http`, `service: grafana`, ngoài DAG như `loki`) hoặc ghi rõ "không giám sát, chấp nhận".
