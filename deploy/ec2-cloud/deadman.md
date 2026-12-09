# Công tắc người chết (dead man's switch, CLN-03)

`VM1` không thể tự báo "chính tôi đã chết". Vì vậy `Alertmanager` trên `VM1` gửi cảnh báo `Watchdog` (luôn firing) mỗi phút tới `deadman.py`, chạy trên EC2, ngoài vùng lỗi của phòng lab:

- Quá **3 phút** không nhận được nhịp: gửi Telegram một lần, nội dung *"Lõi giám sát im lặng"*.
- Khi có nhịp trở lại: gửi thêm một tin *"Lõi giám sát đã có nhịp trở lại"*.

Thay cho Cloud Sentinel cũ (bảng quyết định 9 dòng, 2 đường nhịp tim). Phân biệt "đứt VPN" với "sập Cloud" giờ do `Prometheus` (`VpnTunnelDown`) và Engine (node `observed_via: vpn-tunnel` ra `UNKNOWN`) đảm nhận. Script chỉ dùng thư viện chuẩn Python 3.10+.

## Kiểm thử

```bash
python3 -m unittest discover -s deploy/ec2-cloud/tests -v
```

## Triển khai trên EC2 (`systemd` và `Caddy` HTTPS)

```bash
sudo useradd --system --no-create-home --shell /usr/sbin/nologin deadman
sudo mkdir -p /opt/moni-deadman /etc/moni-deadman
sudo cp src/agents/deadman.py /opt/moni-deadman/
openssl rand -hex 32 | sudo tee /etc/moni-deadman/token > /dev/null
sudo nano /etc/moni-deadman/telegram_bot_token
sudo cp deploy/ec2-cloud/deadman.env.example /etc/moni-deadman/deadman.env
sudo nano /etc/moni-deadman/deadman.env        # điền TELEGRAM_CHAT_ID
sudo chown -R root:deadman /etc/moni-deadman
sudo sh -c 'chmod 750 /etc/moni-deadman && chmod 640 /etc/moni-deadman/*'
sudo cp deploy/ec2-cloud/moni-deadman.service /etc/systemd/system/
sudo systemctl daemon-reload && sudo systemctl enable --now moni-deadman
```

Cho `Caddy` chuyển HTTPS công cộng vào `127.0.0.1:9097`, ví dụ:

```
deadman.example.com {
    reverse_proxy 127.0.0.1:9097
}
```

Kiểm tra nhanh: `curl -s https://deadman.example.com/healthz` trả về `{"silent": false, ...}`.

## Nối với VM1

1. Chép cùng token sang `deploy/vm1-monitoring/alertmanager/deadman_token` trên `VM1` (file này được gitignore).
2. Trong `.env` đặt `DEADMAN_URL=https://deadman.example.com`.
3. Chạy `docker compose up -d alertmanager`. Khi khởi động, `compose.yaml` chèn `webhook_configs` (`<DEADMAN_URL>/ping`, Bearer token) vào receiver `deadman`.

Để trống `DEADMAN_URL` thì receiver `deadman` không có đích, `Watchdog` bị bỏ qua lặng lẽ và `alertmanager_notifications_failed_total` vẫn bằng 0.

## Thử nghiệm

Trên `VM1` chạy `docker compose stop alertmanager`. Khoảng 3 phút sau, Telegram nhận *"Lõi giám sát im lặng"*. Chạy `docker compose start alertmanager`: trong vòng 1 phút có tin *"đã có nhịp trở lại"*.
