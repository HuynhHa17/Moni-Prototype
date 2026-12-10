# Miền Cloud — Hybrid Shoe Shop Compute & Deadman (`AWS EC2 t4g.micro arm64`)

Miền Cloud trên `AWS EC2 t4g.micro` (chip Graviton2 `arm64`, 1 GiB RAM) vận hành **3 microservice của Shop giày** (`catalog-api`, `order-api`, `payment-mock`) từ cùng một image multi-arch `ghcr.io/huynhha17/shop-api:v2.0.0` đứng sau `Caddy` HTTPS công cộng, kết nối qua đường hầm Tailscale về PostgreSQL 16 trên `VM2` On-Prem, đồng thời chạy `deadman` canh ngược máy giám sát `VM1`:

- `catalog-api` (`:9891`) & `order-api` (`:9892`): đọc mật khẩu DB từ secret file mount `:ro`, kết nối về `${WORKLOAD_TS_IP}:5432` bằng role riêng `catalog_app` / `order_app` (`CONNECTION LIMIT 4`, `statement_timeout = '5s'`). `order-api` gọi chuỗi `catalog-api` (`POST /api/stock/reserve`) và `payment-mock` (`POST /api/pay`).
- `payment-mock` (`:9893`): giả lập cổng thanh toán bên thứ ba hoàn toàn không cần DB và không phụ thuộc VPN.
- `Caddy` chỉ reverse-proxy các tuyến API công khai (`/api/products*`, `/api/stock*`, `/api/orders*`, `/api/pay*`), các probe `/{role}/readyz` & `/{role}/livez` cho Blackbox, đường đo dự phòng `/metrics/node` có bảo vệ `basic_auth` bcrypt (`MON-01`), và `POST /ping` (`max_size 16KB`, `127.0.0.1:9097` của `deadman`).
- Cổng metric ứng dụng (`:9791–9793`, chỉ bind `${CLOUD_TAILSCALE_IP}`) và cổng tiêm lỗi thử nghiệm (`:9991–9993`, chỉ bind `127.0.0.1`, mặc định tắt) không bao giờ mở ra Internet.

## Dự toán RAM trên `t4g.micro` (`arm64` Graviton2, 1 GiB = ~920–960 MiB)

| Thành phần | RAM dự kiến | Giới hạn (`mem_limit`) |
|---|---:|---:|
| Ubuntu 24.04 `arm64` + `systemd` + `tailscaled` | ~180 MiB | — |
| `Caddy` (HTTPS tự động, `arm64`) | ~35 MiB | — |
| `src/agents/deadman.py` (`systemd` native `arm64`, `MemoryMax=64M`) | ~15 MiB | 64 MiB |
| `node-exporter` (`arm64`, bind `127.0.0.1` + `${CLOUD_TAILSCALE_IP}`) | ~20 MiB | 64 MiB |
| `catalog-api` (`SERVICE_ROLE=catalog`, pool max 4) | ~42 MiB | 96 MiB |
| `order-api` (`SERVICE_ROLE=order`, pool max 4) | ~42 MiB | 96 MiB |
| `payment-mock` (`SERVICE_ROLE=payment`, stateless) | ~32 MiB | 96 MiB |
| **Tổng cộng** | **~366 MiB / 920 MiB (< 600 MiB, 0 swap)** | — |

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

1. Điền `CLOUD_TAILSCALE_IP`, `WORKLOAD_TS_IP`, `WORKLOAD_PG_CATALOG_PASSWORD`, `WORKLOAD_PG_ORDER_PASSWORD` trong `.env` và chạy `./bootstrap.sh --role ec2` (script tự tạo file secret `0600` trong `deploy/ec2-cloud/secrets/` và dừng `prometheus-node-exporter.service` của host nếu có để tránh trùng cổng `:9100`).
2. Tạo bcrypt hash cho `/metrics/node` (`caddy hash-password --plaintext '<EC2_NODE_PUBLIC_PASSWORD>'`), đặt biến `CADDY_METRICS_BCRYPT_HASH` cho `caddy.service`, cấu hình `/etc/caddy/Caddyfile` theo mẫu [Caddyfile](Caddyfile), rồi `sudo systemctl reload caddy`.
3. Cài đặt dịch vụ `deadman` (`src/agents/deadman.py`, [deadman.service](deadman.service), [deadman.env.example](deadman.env.example)) theo hướng dẫn tại [deadman.md](deadman.md).
