# Miền Cloud — Cổng vào Caddy, PostgreSQL Replica & App Read-Only (`EC2`)

Kiến trúc Hybrid On-Prem + Cloud Failover đặt **cổng vào công cộng (`Caddy`)** trên `EC2` (`lb_policy first` + health check `/healthz`):
- Bình thường toàn bộ traffic đi từ `EC2 Caddy → Tailscale → VM2:9898` (Primary đọc/ghi).
- Khi tắt hẳn `VM2` (hoặc app trên `VM2` lỗi), Caddy tự chuyển traffic sang `127.0.0.1:9898` (`app-ro` chế độ chỉ đọc + `postgres-replica` streaming replication trên `EC2`): các lệnh `GET /api/info`, `GET /api/items` vẫn trả `200 OK`, còn `POST /api/items` trả `503` (*read-only replica mode*).

## Dự toán RAM trên `t3.micro` (1 GiB = ~960 MiB)

| Thành phần | RAM dự kiến |
|---|---:|
| Ubuntu 24.04 + `systemd` + `tailscaled` | ~180 MiB |
| `Caddy` (`lb_policy first` + TLS) | ~40 MiB |
| `deadman/deadman.py` (`systemd`) | ~15 MiB |
| `prometheus-node-exporter` | ~25 MiB |
| `postgres-replica` (`shared_buffers=64MB`, `mem_limit: 192m`) | ~100 MiB |
| `app-ro` (stdlib Python + `psycopg`, `mem_limit: 64m`) | ~28 MiB |
| **Tổng cộng** | **~388 MiB / 960 MiB** |

## Triển khai trên EC2

1. **Trên `VM2`:** đặt `WORKLOAD_PG_BIND_IP=<VM2_TAILSCALE_IP>` và `WORKLOAD_PG_REPL_PASSWORD=<secret>` trong `.env`, chạy `docker compose -f workload/compose.yaml up -d --build`.
2. **Trên `EC2`:** chạy `docker compose --env-file .env -f cloud/compose.yaml up -d --build` (lần đầu `pg_basebackup` tự kéo snapshot từ `VM2` qua Tailscale).
3. **Caddy trên `EC2`:** copy `cloud/Caddyfile` vào `/etc/caddy/Caddyfile`, thay tên miền thật và `<VM2_TAILSCALE_IP>`, rồi `sudo systemctl reload caddy`.
4. **Demo sập On-Prem thật:** tắt hẳn `VM2` (`sudo poweroff`), kiểm tra `curl https://<domain>/api/items` vẫn trả `200 OK` từ EC2 trong khi `POST /api/items` trả `503`.
