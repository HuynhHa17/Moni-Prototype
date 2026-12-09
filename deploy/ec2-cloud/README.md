# Miền Cloud — Dịch vụ HTTPS Công cộng & Deadman (`AWS EC2`)

Miền Cloud trên `EC2` vận hành dịch vụ web `items-api` độc lập ở chế độ `STORAGE_BACKEND=memory` (`read_only: true`) đứng sau `Caddy` HTTPS công cộng, đồng thời chạy `deadman` canh ngược máy giám sát `VM1`:
- `Caddy` chỉ reverse-proxy cổng ứng dụng `127.0.0.1:9898` (`/livez`, `/readyz`, `/api/items`) và `/ping` (`127.0.0.1:9097` của `deadman`).
- Cổng thu thập metric (`:9797`) và cổng tiêm lỗi thử nghiệm (`:9999`, mặc định tắt) chỉ bind nội bộ `127.0.0.1` hoặc địa chỉ Tailscale của EC2, không bao giờ mở ra Internet.

## Dự toán RAM trên `t3.micro` (1 GiB = ~960 MiB)

| Thành phần | RAM dự kiến |
|---|---:|
| Ubuntu 24.04 + `systemd` + `tailscaled` | ~180 MiB |
| `Caddy` (HTTPS tự động) | ~35 MiB |
| `deadman/deadman.py` (`systemd`) | ~15 MiB |
| `prometheus-node-exporter` | ~20 MiB |
| `items-api` (`STORAGE_BACKEND=memory`, `mem_limit: 64m`) | ~28 MiB |
| **Tổng cộng** | **~278 MiB / 960 MiB** |

## Triển khai trên EC2

1. Đặt `CLOUD_TAILSCALE_IP=<EC2_TAILSCALE_IP>` trong `.env` và chạy `docker compose --env-file .env -f deploy/ec2-cloud/compose.yaml up -d`.
2. Cấu hình `/etc/caddy/Caddyfile` theo mẫu `deploy/ec2-cloud/Caddyfile` với tên miền thật, rồi `sudo systemctl reload caddy`.
3. Cài đặt dịch vụ `deadman` (`src/agents/deadman.py`, `deploy/ec2-cloud/deadman.service`, `deploy/ec2-cloud/deadman.env.example`) theo chi tiết trong [deadman.md](deadman.md).
