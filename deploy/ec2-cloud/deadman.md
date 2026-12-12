# Công tắc người chết (dead man's switch, CLN-03)

`VM1` không thể tự báo "chính tôi đã chết". Vì vậy `Alertmanager` trên `VM1` gửi cảnh báo `Watchdog` (luôn firing) mỗi phút tới `deadman.py`, chạy trên EC2, ngoài vùng lỗi của phòng lab:

- Quá **3 phút** không nhận được nhịp: gửi Telegram một lần, nội dung *"Lõi giám sát im lặng"*.
- Khi có nhịp trở lại: gửi thêm một tin *"Lõi giám sát đã có nhịp trở lại"*.

Thay cho Cloud Sentinel cũ (bảng quyết định 9 dòng, 2 đường nhịp tim). Phân biệt "đứt VPN" với "sập Cloud" giờ do `Prometheus` (`VpnTunnelDown`) và Engine (node `observed_via: vpn-tunnel` ra `UNKNOWN`) đảm nhận. Script chỉ dùng thư viện chuẩn Python 3.10+.

## Kiểm thử

```bash
python3 -m unittest discover -s src/agents/tests -v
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
sudo cp deploy/ec2-cloud/deadman.service /etc/systemd/system/
sudo systemctl daemon-reload && sudo systemctl enable --now deadman
```

### Nhịp tim ngoài `hb-b` (MON-03, tuỳ chọn)

Chỉ cài drop-in **sau khi** đã có file URL. Thiếu file thì `systemd` không cho `deadman` khởi động.

```bash
printf 'url = "https://hc-ping.com/<uuid-hb-b>"\n' | sudo tee /etc/moni-deadman/hb-b.curl > /dev/null
sudo chown root:root /etc/moni-deadman/hb-b.curl && sudo chmod 600 /etc/moni-deadman/hb-b.curl
sudo install -D -m 644 deploy/ec2-cloud/deadman-hb-b.conf /etc/systemd/system/deadman.service.d/hb-b.conf
sudo systemctl daemon-reload && sudo systemctl restart deadman
journalctl -u deadman -n 20    # không có "external heartbeat: no hb-b URL" hay "external heartbeat failed"
```

`deadman.py` tự đọc `$CREDENTIALS_DIRECTORY/hb-b`, nên không phụ thuộc tên unit.

Cho `Caddy` chuyển HTTPS công cộng vào `127.0.0.1:9097`, ví dụ:

```
deadman.example.com {
    reverse_proxy 127.0.0.1:9097
}
```

Kiểm tra nhanh: `curl -s https://deadman.example.com/healthz` trả về `{"silent": false, ...}`.

## Nối với VM1

1. Chép cùng token sang `deploy/vm1-monitoring/alertmanager/deadman_token` trên `VM1` (file này được gitignore).
2. Trong `.env` đặt `DEADMAN_URL=https://deadman.example.com` (đường public, qua Caddy) và `DEADMAN_TS_URL=http://<IP Tailscale của EC2>:9097` (đường Tailscale, L11).
3. Chạy `docker compose up -d alertmanager`. Khi khởi động, `compose.yaml` chèn vào receiver `deadman` một `webhook_configs` cho mỗi URL đã đặt (`<URL>/ping`, cùng Bearer token).

Để trống cả hai thì receiver `deadman` không có đích, `Watchdog` bị bỏ qua lặng lẽ và `alertmanager_notifications_failed_total` vẫn bằng 0.

### Hai đường nhận nhịp (L11)

Trên `EC2`, `deadman.env` đặt `DEADMAN_LISTEN_TS=<IP Tailscale của EC2>`: deadman nghe thêm trên IP đó (cùng cổng, cùng token, cùng giới hạn 16 KiB) và ghi riêng `last_ping_public` và `last_ping_tailscale`.

| Đường public | Đường Tailscale | Tin gửi |
|---|---|---|
| có nhịp | có nhịp | không |
| cũ > `DEADMAN_SILENCE` | có nhịp | một tin `⚠️ Deadman: không nhận nhịp qua đường public (Caddy/Internet) …, đường Tailscale vẫn có` |
| có nhịp | cũ | một tin tương tự cho Tailscale |
| cũ | cũ | `🔴` lõi giám sát / VM1 / cả lab im lặng (phân biệt bằng `DEADMAN_PROBE_TCP`: thử kết nối TCP tới cổng SSH của VM2 qua Tailscale, L18) |

Mỗi lần đổi trạng thái chỉ một tin, khi đường đó có nhịp lại thì thêm một tin `🟢`. **Cơ sở S:** Caddy hay Internet hỏng không có nghĩa là VM1 im lặng, chỉ khi cả hai đường cùng im mới đúng là lõi giám sát mất nhịp. Thiếu `DEADMAN_LISTEN_TS` thì deadman chỉ canh đường public như trước.

Mở cổng `9097` trên IP Tailscale của `EC2` cho `VM1` (ACL Tailscale hoặc `ufw allow in on tailscale0 to any port 9097`). Kiểm từ `VM1`: `curl -s http://<IP Tailscale của EC2>:9097/healthz`.

## Ai canh deadman?

- deadman gửi `HEAD` tới check `hb-b` trên healthchecks.io mỗi phút. deadman chết hoặc EC2 tắt thì healthchecks.io báo vào nhóm heartbeat (đã kiểm khi tắt EC2).
- VM1 **không** scrape deadman: job `deadman` và rule `ExternalDeadmanDown` đã bỏ vì Prometheus không có target nào cho chúng nên rule không bao giờ bắn.
- **Hạn chế:** nếu bỏ healthchecks.io thì không còn gì canh deadman; khi đó cần khôi phục scrape `/healthz` qua Tailscale.

## Thử nghiệm

Trên `VM1` chạy `docker compose stop alertmanager`. Khoảng 3 phút sau, Telegram nhận *"Lõi giám sát im lặng"*. Chạy `docker compose start alertmanager`: trong vòng 1 phút có tin *"đã có nhịp trở lại"*.
