# Miền Cloud — Điểm giám sát & Deadman (`AWS EC2 t4g.micro arm64`)

Miền Cloud trên `AWS EC2 t4g.micro` (chip Graviton2 `arm64`, 1 GiB RAM) là một node được giám sát qua hầm Tailscale và là trạm canh ngược máy giám sát `VM1`:

- `Caddy` (systemd) phục vụ HTTPS công cộng: `/healthz` trả `ok` cho probe Blackbox `cloud-ingress`, `POST /ping` (`max_size 16KB`) chuyển tới `deadman` ở `127.0.0.1:9097`, mọi đường dẫn khác trả `Moni cloud endpoint`.
- `node-exporter` chỉ nghe trên `${CLOUD_TAILSCALE_IP}:9100`, không qua Caddy. Khi VPN đứt, việc EC2 vẫn sống được chứng minh bằng probe công khai `/healthz`.
- `alloy` đẩy log journald và Docker về Loki trên `VM1` qua Tailscale.
- `deadman` (`src/agents/deadman.py`, systemd) báo khi `VM1` im lặng.

## Dự toán RAM trên `t4g.micro` (`arm64` Graviton2, 1 GiB = ~920–960 MiB)

| Thành phần | RAM dự kiến | Giới hạn (`mem_limit`) |
|---|---:|---:|
| Ubuntu 24.04 `arm64` + `systemd` + `tailscaled` | ~180 MiB | — |
| `Caddy` (HTTPS tự động, `arm64`) | ~35 MiB | — |
| `src/agents/deadman.py` (`systemd` native `arm64`, `MemoryMax=64M`) | ~15 MiB | 64 MiB |
| `node-exporter` (`arm64`, bind `${CLOUD_TAILSCALE_IP}`) | ~20 MiB | 64 MiB |
| `alloy` (log về Loki) | ~100 MiB | 192 MiB |
| **Tổng cộng** | **~350 MiB / 920 MiB (0 swap)** | — |

## 4 Rào chắn chi phí & bảo mật bắt buộc trên AWS EC2

1. **Khóa chế độ CPU Credit về `standard` (tắt `unlimited`) & bắt buộc `IMDSv2`:**
   ```bash
   aws ec2 modify-instance-credit-specification \
     --region ap-southeast-2 \
     --instance-credit-specification "InstanceId=<INSTANCE_ID>,CpuCredits=standard"

   aws ec2 modify-instance-metadata-options \
     --region ap-southeast-2 \
     --instance-id <INSTANCE_ID> \
     --http-tokens required \
     --http-endpoint enabled
   ```
2. **Tự động cập nhật DuckDNS khi khởi động lại (`@reboot`):**
   ```cron
   @reboot sleep 30 && $HOME/duckdns/update.sh
   */5 * * * * $HOME/duckdns/update.sh
   ```
3. **Đặt cảnh báo ngân sách AWS Budgets:**
   Tạo **Zero-Spend Budget** (hoặc Monthly Cost Budget ngưỡng `$1.00`, cảnh báo email ở mức `$0.50` thực tế / dự phóng).
4. **Tắt EC2 (`Stop instance`) khi không sử dụng & đóng cổng `22` công cộng:**
   Security Group chỉ mở `80/tcp` và `443/tcp` (cộng `41641/udp` cho Tailscale Direct); **đóng hẳn cổng `22` công cộng** (chỉ SSH qua `tailscale0`).

## Triển khai trên EC2

1. Điền `CLOUD_TAILSCALE_IP` và `MONITORING_TS_IP` trong `.env` và chạy `./bootstrap.sh --role ec2` (script dừng `prometheus-node-exporter.service` của host nếu có để tránh trùng cổng `:9100`). Nếu nâng cấp từ bản cũ còn container của workload thì chạy thêm `docker compose --env-file .env -f deploy/ec2-cloud/compose.yaml up -d --remove-orphans`.
2. Cấu hình `/etc/caddy/Caddyfile` theo mẫu [Caddyfile](Caddyfile) (đổi `cloud.example.com` thành domain thật), rồi `sudo caddy validate --config /etc/caddy/Caddyfile && sudo systemctl reload caddy`.
3. Cài đặt dịch vụ `deadman` (`src/agents/deadman.py`, [deadman.service](deadman.service), [deadman.env.example](deadman.env.example)) theo hướng dẫn tại [deadman.md](deadman.md).
