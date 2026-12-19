# Dựng lại hệ thống Moni từ đầu

Tài liệu này dựng toàn bộ hệ thống trên ba máy trắng: VM1 (lõi giám sát), VM2 (máy chủ on-prem) và EC2 (cloud). Làm theo đúng thứ tự: **VM2 → EC2 → VM1**, vì VM1 cần IP và token của hai máy kia.

Mọi lệnh chạy trong thư mục repo trên từng máy, trừ khi ghi khác. Không giá trị bí mật nào nằm trong repo: các file chứa chúng đều có trong `.gitignore`.

## 1. Chuẩn bị

| Máy | Cấu hình tối thiểu | Hệ điều hành | Ghi chú |
|---|---|---|---|
| VM1 `monitoring-vm1` | 2 vCPU, 5 GB RAM, 30 GB đĩa | Ubuntu 22.04/24.04 | Chạy Prometheus, Alertmanager, Engine, Grafana, Loki, `moni-ml` |
| VM2 `workload-vm2` | 2 vCPU, 2 GB RAM, 20 GB đĩa | Ubuntu 22.04/24.04 | Cần sẵn khoảng 300 MiB trống cho ổ loopback thử đầy đĩa |
| EC2 `cloud-workload` | t4g.micro (arm64, 1 GB) | Ubuntu 24.04 arm64 | Có tên miền trỏ về IP công khai (Caddy cấp HTTPS tự động) |

Trên cả ba máy:

```bash
# Docker Engine + compose v2 (https://docs.docker.com/engine/install/ubuntu/)
docker compose version

# Tailscale, đăng nhập cùng một tailnet
curl -fsSL https://tailscale.com/install.sh | sh
sudo tailscale up
tailscale ip -4          # ghi lại IP 100.x của từng máy

# Docker chỉ khởi động sau khi tailscale0 có IP (các container bind vào IP Tailscale)
sudo install -D -m 644 deploy/systemd/docker.service.d/10-wait-tailscale.conf \
  /etc/systemd/system/docker.service.d/10-wait-tailscale.conf
sudo systemctl daemon-reload

git clone https://github.com/HuynhHa17/Moni-Prototype.git
cd Moni-Prototype
cp .env.example .env && chmod 600 .env
```

Tài khoản bên ngoài cần có trước:

- **Bot Telegram** (BotFather) và một nhóm chat có bot. Ghi lại token và `chat_id`.
- **IAM user AWS chỉ đọc CloudWatch** (`cloudwatch:GetMetricData`, `GetMetricStatistics`, `ListMetrics`) và access key của nó.
- **healthchecks.io** (tuỳ chọn): hai check `hb-a` (VM1) và `hb-b` (EC2).

## 2. VM2: máy chủ được giám sát

Điền trong `.env` của VM2:

| Biến | Giá trị |
|---|---|
| `WORKLOAD_APP_BIND_IP` | IP Tailscale của VM2 (không bao giờ `0.0.0.0`) |
| `MONITORING_TS_IP` | IP Tailscale của VM1 (Alloy đẩy log về Loki) |
| `WORKLOAD_PG_PASSWORD`, `WORKLOAD_PG_EXPORTER_PASSWORD` | hai mật khẩu khác nhau, tự sinh (`openssl rand -hex 24`) |
| `GPU_FAULT_TOKEN` | chuỗi ngẫu nhiên; VM1 dùng đúng giá trị này để gây lỗi GPU |

```bash
./bootstrap.sh --role vm2 --check-only   # chỉ kiểm tra, không chạy gì
./bootstrap.sh --role vm2                # dựng PostgreSQL, exporter, cAdvisor, gpu-sim, Alloy
```

`bootstrap.sh` dừng lại nếu còn `CHANGE_ME`, thiếu mật khẩu, hay IP bind không có trên máy. Script chạy lại bao nhiêu lần cũng được và không bao giờ xoá volume.

## 3. EC2: máy cloud và công tắc người chết

Điền trong `.env` của EC2: `CLOUD_TAILSCALE_IP` (IP Tailscale của EC2) và `MONITORING_TS_IP` (IP Tailscale của VM1).

```bash
./bootstrap.sh --role ec2                # node-exporter bind IP Tailscale, Alloy
```

Sau đó, trên chính EC2:

1. **Caddy:** cài Caddy, chép [deploy/ec2-cloud/Caddyfile](../deploy/ec2-cloud/Caddyfile) vào `/etc/caddy/Caddyfile`, đổi `cloud.example.com` thành tên miền thật, rồi `sudo caddy validate --config /etc/caddy/Caddyfile && sudo systemctl reload caddy`.
2. **Deadman:** cài theo [deploy/ec2-cloud/deadman.md](../deploy/ec2-cloud/deadman.md). Ghi lại token trong `/etc/moni-deadman/token`, VM1 cần token này.
3. **Rào chắn chi phí và bảo mật AWS:** làm theo [deploy/ec2-cloud/README.md](../deploy/ec2-cloud/README.md): CPU credit `standard`, bắt buộc IMDSv2, AWS Budgets, đóng cổng 22 công khai (chỉ SSH qua Tailscale).

Kiểm tra: `curl -s https://<tên miền>/healthz` trả `ok`.

## 4. VM1: lõi giám sát

### 4.1. Cấu hình

Điền trong `.env` của VM1:

| Biến | Giá trị |
|---|---|
| `MONITORING_BIND_IP` | IP Tailscale của VM1 (Prometheus, Grafana nghe trên IP này) |
| `WORKLOAD_IP` | IP Tailscale của VM2 |
| `GF_SECURITY_ADMIN_PASSWORD` | mật khẩu admin Grafana |
| `POSTGRES_PASSWORD`, `GRAFANA_PG_PASSWORD` | mật khẩu DB của Engine và vai trò chỉ đọc của Grafana |
| `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID` | bot và nhóm chat nhận thẻ sự cố |
| `GPU_FAULT_TOKEN` | đúng giá trị đã đặt trên VM2 |
| `DEADMAN_URL`, `DEADMAN_TS_URL` | `https://<tên miền EC2>` và `http://<IP Tailscale EC2>:9097` |

Khai báo máy và topology:

```bash
cp deploy/inventories/inventory.example.yml inventory.yml
nano inventory.yml        # address của workload-vm2, cloud-workload; URL /healthz thật
python3 src/tools/render_targets.py --inventory-file inventory.yml
```

`render_targets.py` sinh target cho Prometheus và DAG cho Engine (`.runtime/dag.json`) từ cùng một file. Thêm máy hay dịch vụ mới thì sửa `inventory.yml` rồi chạy lại lệnh này.

### 4.2. Bí mật

```bash
# Khoá AWS chỉ đọc cho cloudwatch-exporter
install -d -m 700 deploy/vm1-monitoring/prometheus/secrets
read -rp 'AWS access key id: ' K; read -rsp 'AWS secret access key: ' S; echo
printf '[default]\naws_access_key_id = %s\naws_secret_access_key = %s\n' "$K" "$S" \
  > deploy/vm1-monitoring/prometheus/secrets/aws_credentials; unset K S
chmod 644 deploy/vm1-monitoring/prometheus/secrets/aws_credentials

# Token deadman: dán đúng nội dung /etc/moni-deadman/token của EC2 (bootstrap.sh tự chỉnh chủ và quyền)
nano deploy/vm1-monitoring/alertmanager/deadman_token
chmod 600 deploy/vm1-monitoring/alertmanager/deadman_token
```

`bootstrap.sh --role vm1` dừng lại nếu thiếu `inventory.yml`, file khoá AWS, hoặc thiếu token deadman khi đã đặt `DEADMAN_URL`.

Token Telegram không cần tạo tay: `bootstrap.sh` ghi `TELEGRAM_BOT_TOKEN` vào `deploy/vm1-monitoring/alertmanager/telegram_bot_token` với chủ `65534:10001` và quyền `640`, để cả Alertmanager và Engine đọc được.

> **Không chạy `chown -R` lên cả repo.** Lệnh đó đổi chủ file token, Engine và Alertmanager sẽ không đọc được token và ngừng gửi Telegram. Nếu lỡ chạy, chạy lại `./bootstrap.sh --role vm1` để trả quyền.

### 4.3. Khởi động

```bash
./bootstrap.sh --role vm1 --check-only
./bootstrap.sh --role vm1     # tạo vai trò PostgreSQL tối thiểu, build Engine, up -d --remove-orphans
```

### 4.4. Nhịp tim ra ngoài `hb-a` (tuỳ chọn)

```bash
sudo install -d -m 755 /etc/moni-hb /opt/moni-hb
printf 'url = "https://hc-ping.com/<uuid-hb-a>"\n' | sudo tee /etc/moni-hb/hb-a.curl > /dev/null
sudo chmod 600 /etc/moni-hb/hb-a.curl
sudo install -m 755 deploy/vm1-monitoring/heartbeat/moni-hb-a.sh /opt/moni-hb/
sudo install -m 644 deploy/vm1-monitoring/heartbeat/moni-hb-a.{service,timer} /etc/systemd/system/
sudo systemctl daemon-reload && sudo systemctl enable --now moni-hb-a.timer
```

`hb-a` chỉ ping khi Watchdog còn đi qua Alertmanager và đường Telegram không lỗi. Khi kênh Telegram hỏng, healthchecks.io báo qua kênh riêng của nó.

## 5. Quyền chạy kịch bản lỗi từ VM1

`demo.sh` gây lỗi trên VM2 và EC2 qua SSH bằng khoá riêng của lab.

1. Trên VM1 tạo khoá `moni_lab` và thêm alias vào `~/.ssh/config`:

   ```text
   Host vm2
     HostName <IP Tailscale VM2>
     User <user trên VM2>
     IdentityFile ~/.ssh/moni_lab
   Host ec2
     HostName <IP Tailscale EC2>
     User ubuntu
     IdentityFile ~/.ssh/moni_lab
   ```

2. Trên VM2 và EC2, thêm public key vào `~/.ssh/authorized_keys` với ràng buộc `from="<IP Tailscale VM1>"`.
3. Trên VM2, cho phép sudo không mật khẩu **chỉ** cho các lệnh lỗi cần, ghi đường dẫn tuyệt đối (`sudo visudo -f /etc/sudoers.d/moni-chaos`):

   ```text
   <user> ALL=(root) NOPASSWD: /usr/bin/docker, /usr/sbin/tc, \
     /home/<user>/Moni-Prototype/deploy/vm2-workload/chaos/disktest.sh, \
     /home/<user>/Moni-Prototype/deploy/vm2-workload/chaos/netcut.sh
   ```

## 6. Kiểm tra sau khi dựng

```bash
# Trên VM1
bash demo.sh --vm2-ssh vm2 --ec2-ssh ec2 --prom-url http://<MONITORING_BIND_IP>:9090 preflight
docker compose --env-file .env -f deploy/vm1-monitoring/compose.yaml ps
```

`preflight` phải báo mọi target lên và không có cảnh báo nào đang bắn. Sau đó thử một lỗi thật:

```bash
bash demo.sh --vm2-ssh vm2 --ec2-ssh ec2 --prom-url http://<MONITORING_BIND_IP>:9090 db-down start
# khoảng 70 s sau: một thẻ Telegram, gốc workload-db
bash demo.sh --vm2-ssh vm2 --ec2-ssh ec2 --prom-url http://<MONITORING_BIND_IP>:9090 db-down stop
```

Grafana ở `http://<MONITORING_BIND_IP>:3000`, dashboard `02 · Sự cố` hiện sự cố vừa gây, gắn nhãn thử nghiệm.

## 7. Cập nhật và bảo trì

`git pull` chỉ thay file trên đĩa. Container đang chạy vẫn giữ cấu hình cũ cho tới khi được tạo lại hoặc khởi động lại:

| Thay đổi | Lệnh trên máy tương ứng |
|---|---|
| Code Engine (`src/engine/`) | `docker compose --env-file .env -f deploy/vm1-monitoring/compose.yaml up -d --build webhook` |
| Luật cảnh báo, `prometheus.yml`, dashboard | `... restart prometheus grafana` |
| `alertmanager.yml` | `... restart alertmanager` |
| `inventory.yml` | chạy lại `render_targets.py`, rồi `... restart prometheus webhook` |
| `compose.yaml` | `./bootstrap.sh --role <vm1|vm2|ec2>` |
| `config.alloy` trên VM2/EC2 | `... restart alloy` |

Trên VM1, nếu repo thuộc người dùng `moni` mà bạn đang là root, kéo code bằng `sudo -u moni git -C /home/moni/Moni-Prototype pull` để không đổi chủ file.

Khi một credential bị lộ: thu hồi tại nơi cấp (BotFather, IAM, healthchecks.io), tạo cái mới, ghi vào đúng file rồi restart dịch vụ đọc nó. Danh sách credential và quyền của từng cái nằm ở [scope-and-security.md](scope-and-security.md).
