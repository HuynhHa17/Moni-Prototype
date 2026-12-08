# Cloud Sentinel (CLD-02)

Trạm canh độc lập nằm **ngoài vùng lỗi vật lý** của phòng lab On-Prem (chạy trên máy ảo Cloud Free Tier: AWS EC2 hoặc Azure B1s). Dịch vụ nhận nhịp tim `Watchdog` của Alertmanager (`stage=am`) và Correlation Engine (`stage=engine`) trên **2 đường mạng độc lập** (`Tailscale VPN` + `Public HTTPS`), chủ động dò `workload-vm2` (và tùy chọn `/metrics` của `AM`/`Engine`) qua VPN, chạy bảng quyết định tuần tự 9 dòng của đặc tả v12 (Mục 2) và bắn cảnh báo đồng thời tới `Telegram` + `Discord Webhook`.

Chỉ dùng thư viện chuẩn Python (`3.10+`), hỗ trợ chạy trực tiếp qua `systemd` (~3–20 MiB RAM, không tốn overhead Docker trên máy Cloud 1 GiB RAM) hoặc chạy qua `sentinel/compose.yaml`.

## Hành vi chính

| Điểm | Cách làm |
|---|---|
| Đường của nhịp tim | Xác định bằng **listener nhận request**, không tin tham số `?path=`; lệch nhau → `400` |
| Xác thực Token | Listener `public` **bắt buộc** `Authorization: Bearer`; listener `tailscale` không bắt buộc, nhưng gửi token sai vẫn trả `401` |
| Ngưỡng mất nhịp | Một đường coi là mất sau **180 s** không có nhịp |
| Dò `VM2` qua VPN | `GET` `node-exporter` mỗi `30 s`; `VM2` coi là mất kết nối sau **90 s** không dò được |
| Bảng quyết định 9 dòng | Dò tuần tự từ dòng 1 xuống (`first-match wins`); dòng 3 xét **theo từng đường** |
| Dòng 4 (`Engine` chết, `AM` sống) | Phải giữ đủ **5 phút** (`300 s`) mới báo để làm chốt chặn dự phòng, tránh trùng `EngineDown` của `telegram-direct` |
| Ân hạn khởi động | Coi mọi đường vừa có nhịp lúc khởi động → không báo giả "sập cả lab" khi dịch vụ vừa bật |
| Chống spam thông báo | Chỉ gửi khi **đổi dòng hiệu lực**; vào dòng `3–9` gửi 1 tin, về dòng `1/2` gửi 1 tin `[RESOLVED]`; chuyển `1 ↔ 2` giữ im lặng |
| `GET /status` | JSON phẳng `{"cloud-workload": "up"|"down"}`, đúng hợp đồng `monitoring/webhook/delivery/sentinel_client.py` |
| `GET /state` | Trả 5 bit, dòng hiệu lực, dòng thô, cờ chờ dòng 4 và `vpn_metrics` (nếu cấu hình) — dùng làm minh chứng `TST-21` |
| `GET /healthz` | Kiểm tra sống cơ bản, không yêu cầu token |

Mã 5 bit theo thứ tự `am-tailscale, am-public, engine-tailscale, engine-public, vm2` (`1` = sống), ví dụ `11110` = dòng 2.

## Chạy bộ kiểm thử tự động

```bash
python3 -m unittest discover -s sentinel/tests -v
```

Phủ đủ 32 tổ hợp 5 bit (đối chiếu bảng kỳ vọng độc lập + đếm số tổ hợp mỗi dòng), mốc `180/181 s`, giữ `5 phút` dòng 4, ân hạn khởi động, 1 tin mỗi lần đổi dòng, xác thực token, từ chối lệch listener, scrape chẩn đoán `/metrics` qua VPN và hợp đồng `/status`.

## Triển khai trên Cloud VM (`systemd` + `Caddy` HTTPS)

```bash
# 1. Mã nguồn + tài khoản hệ thống riêng
sudo useradd --system --no-create-home --shell /usr/sbin/nologin sentinel
sudo mkdir -p /opt/moni-sentinel /etc/moni-sentinel
sudo cp sentinel/app.py /opt/moni-sentinel/app.py

# 2. Tạo secret (mỗi secret một file riêng, chỉ root + nhóm sentinel đọc được)
openssl rand -hex 32 | sudo tee /etc/moni-sentinel/token > /dev/null
sudo nano /etc/moni-sentinel/telegram_bot_token
sudo nano /etc/moni-sentinel/discord_webhook_url
sudo cp sentinel/deploy/sentinel.env.example /etc/moni-sentinel/sentinel.env
sudo nano /etc/moni-sentinel/sentinel.env   # điền TELEGRAM_CHAT_ID và IP Tailscale (tailscale ip -4)
sudo chown -R root:sentinel /etc/moni-sentinel
sudo sh -c 'chmod 750 /etc/moni-sentinel && chmod 640 /etc/moni-sentinel/*'

# 3. Kích hoạt systemd service
sudo cp sentinel/deploy/moni-sentinel.service /etc/systemd/system/
sudo systemctl daemon-reload && sudo systemctl enable --now moni-sentinel
journalctl -u moni-sentinel -n 20 --no-pager

# 4. Cấu hình Caddy reverse_proxy HTTPS công cộng vào 127.0.0.1:9096
sudo cp sentinel/deploy/Caddyfile /etc/caddy/Caddyfile
sudo nano /etc/caddy/Caddyfile   # thay sentinel.example.com bằng tên miền DuckDNS/DNS thật
sudo systemctl reload caddy

# 5. Kiểm tra nhanh
TOKEN=$(sudo cat /etc/moni-sentinel/token)
curl -fsS https://<sentinel-public-dns>/healthz
curl -fsS -H "Authorization: Bearer $TOKEN" https://<sentinel-public-dns>/status
curl -fsS -H "Authorization: Bearer $TOKEN" https://<sentinel-public-dns>/state
```

## Nối cấu hình từ `VM1` (Không cần sửa tay `alertmanager.yml`)

1. **Ghi Bearer token chung** vào 2 vị trí gitignored trên `VM1`:
   ```bash
   cd ~/Moni-Prototype
   install -m 600 /dev/null monitoring/alertmanager/sentinel_token
   printf '%s\n' '<TOKEN>' > monitoring/alertmanager/sentinel_token
   sudo chown 65534 monitoring/alertmanager/sentinel_token

   install -m 600 /dev/null .runtime/sentinel_token
   printf '%s\n' '<TOKEN>' > .runtime/sentinel_token
   sudo chown 10001 .runtime/sentinel_token
   ```
2. **Khai báo URL trong `.env` trên `VM1`** (`monitoring/compose.yaml` sẽ tự điền cả 2 đích `webhook_configs` cho receiver `sentinel` vào `/tmp/alertmanager.yml` lúc container `alertmanager` khởi động):
   ```dotenv
   SENTINEL_URL=https://<sentinel-public-dns>
   SENTINEL_TAILSCALE_URL=http://<sentinel-tailscale-ip>:9095
   SENTINEL_TOKEN_FILE=/etc/moni/sentinel_token
   ENGINE_SOURCES=prometheus,azure
   ```
3. **Khởi động lại `alertmanager` và `webhook`:**
   ```bash
   sudo docker compose --env-file .env -f monitoring/compose.yaml up -d --force-recreate alertmanager webhook
   ```
   Sau ~1–2 phút, gọi `GET /state` trên Sentinel để xác nhận `row: 1`, `code: "11111"`.
