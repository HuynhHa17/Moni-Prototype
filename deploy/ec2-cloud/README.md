# Miền Cloud — Dịch vụ HTTPS Công cộng & Deadman (`AWS EC2`)

Miền Cloud trên `AWS EC2` vận hành dịch vụ web `items-api` độc lập ở chế độ `STORAGE_BACKEND=memory` (`read_only: true`) đứng sau `Caddy` HTTPS công cộng, đồng thời chạy `deadman` canh ngược máy giám sát `VM1`:
- `Caddy` chỉ reverse-proxy cổng ứng dụng `127.0.0.1:9898` (`/livez`, `/readyz`, `/api/items`) và `/ping` (`127.0.0.1:9097` của `deadman`).
- Cổng thu thập metric (`:9797`) và cổng tiêm lỗi thử nghiệm (`:9999`, mặc định tắt) chỉ bind nội bộ `127.0.0.1` hoặc địa chỉ Tailscale của EC2, không bao giờ mở ra Internet.

## Dự toán RAM trên `t3.micro` / `t4g.micro` (1 GiB = ~960 MiB)

| Thành phần | RAM dự kiến |
|---|---:|
| Ubuntu 24.04 + `systemd` + `tailscaled` | ~180 MiB |
| `Caddy` (HTTPS tự động) | ~35 MiB |
| `src/agents/deadman.py` (`systemd`) | ~15 MiB |
| `prometheus-node-exporter` | ~20 MiB |
| `items-api` (`STORAGE_BACKEND=memory`, `mem_limit: 64m`) | ~28 MiB |
| **Tổng cộng** | **~278 MiB / 960 MiB** |

## 4 Rào chắn chi phí bắt buộc trên AWS EC2

1. **Khóa chế độ CPU Credit về `standard` (tắt `unlimited`):**
   AWS mặc định bật `unlimited` cho dòng `t3`/`t4g`; nếu tải CPU tăng hoặc chạy thử lỗi đốt CPU mà quên gỡ sẽ bị trừ phí vượt hạn mức Free Tier. Chuyển ngay về `standard`:
   ```bash
   aws ec2 modify-instance-credit-specification \
     --region ap-southeast-2 \
     --instance-credit-specification "InstanceId=<INSTANCE_ID>,CpuCredits=standard"
   ```
2. **Tự động cập nhật DuckDNS khi khởi động lại (`@reboot`):**
   Mỗi lần tắt/bật máy EC2 (không dùng Elastic IP trả phí), IPv4 công cộng thay đổi; đặt cron tự cập nhật ngay sau khi boot:
   ```cron
   @reboot sleep 30 && $HOME/duckdns/update.sh
   */5 * * * * $HOME/duckdns/update.sh
   ```
3. **Đặt cảnh báo ngân sách AWS Budgets:**
   Tạo **Zero-Spend Budget** (hoặc Monthly Cost Budget ngưỡng `$1.00`, cảnh báo email ở mức `$0.50` thực tế / dự phóng) trong AWS Billing Console.
4. **Tắt EC2 (`Stop instance`) khi không sử dụng:**
   Chỉ giữ EC2 bật xuyên suốt trong **cửa sổ 24–72 giờ đo baseline** và **buổi chạy bộ đo live / demo**; ngoài các khung thời gian đó, dừng instance (và tạm dừng stack `VM1` hoặc đặt Silence cho `cloud-workload` / `vpn-tunnel`) để tiết kiệm giờ chạy.

## Triển khai trên EC2

1. Đặt `CLOUD_TAILSCALE_IP=<EC2_TAILSCALE_IP>` trong `.env` và chạy `docker compose --env-file .env -f deploy/ec2-cloud/compose.yaml up -d`.
2. Cấu hình `/etc/caddy/Caddyfile` theo mẫu `deploy/ec2-cloud/Caddyfile` với tên miền công cộng, rồi `sudo systemctl reload caddy`.
3. Cài đặt dịch vụ `deadman` (`src/agents/deadman.py`, `deploy/ec2-cloud/deadman.service`, `deploy/ec2-cloud/deadman.env.example`) theo chi tiết trong [deadman.md](deadman.md).
