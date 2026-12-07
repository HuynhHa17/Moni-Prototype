# Hướng dẫn dựng và nâng cấp Lab (M2a — Nền Production)

Các lệnh dưới đây chạy bên trong Linux guest (`VM1` và `VM2`), tại thư mục gốc của repository. Yêu cầu mỗi VM đã cài sẵn **Docker Engine**, **Docker Compose plugin** và **Python 3**.

## 1. Cấu hình `.env` và `inventory.yml`

Tạo file cấu hình cục bộ từ file mẫu (không ghi đè nếu đã có `.env` đang dùng):

```bash
test -f .env || cp .env.example .env
test -f inventory.yml || cp inventory.example.yml inventory.yml
```

Cả `.env` và `inventory.yml` đều đã nằm trong `.gitignore` — **tuyệt đối không commit IP thật hoặc mật khẩu lên Git**, không sửa `inventory.example.yml` để điền địa chỉ cá nhân.

1. **Trong `.env` (trên cả `VM1` và `VM2`):**
   - Điền `WORKLOAD_IP` (IP thực của `VM2`), `WORKLOAD_HOST=workload-vm2`, `WORKLOAD_HTTP_PORT=8080`, `WORKLOAD_CADVISOR_PORT=8081`.
   - Trên `VM1`, đặt mật khẩu thật cho Grafana và PostgreSQL 16:
     ```dotenv
     GF_SECURITY_ADMIN_USER=admin
     GF_SECURITY_ADMIN_PASSWORD=<mật_khẩu_mạnh_grafana>
     POSTGRES_DB=moni_history
     POSTGRES_USER=moni
     POSTGRES_PASSWORD=<mật_khẩu_mạnh_postgres>
     ```
2. **Trong `inventory.yml` (trên `VM1`):**
   - Thay `address: CHANGE_ME` của `workload-vm2` bằng IP thực của `VM2` (giữ `host: workload-vm2` nhất quán).
   - Trong `expected_containers`, khai báo đúng cặp `project`/`service` của Compose trên `VM2` (không dùng container ID). Có thể xác minh trên `VM2` bằng:
     ```bash
     CID=$(sudo docker compose --env-file .env -f workload/compose.yaml ps -q nginx)
     sudo docker inspect "$CID" --format '{{ index .Config.Labels "com.docker.compose.project" }} {{ index .Config.Labels "com.docker.compose.service" }}'
     ```

---

## 2. Sinh danh sách target cho Prometheus trên `VM1`

Chạy script sinh `file_sd` và recording rules `expected.rules.yml` trước khi bật Prometheus:

```bash
# Khuyến nghị (dùng inventory.yml theo ADR-04.1):
python3 scripts/render_targets.py --inventory-file inventory.yml

# Hoặc chế độ tương thích ngược đọc trực tiếp từ .env:
python3 scripts/render_targets.py --env-file .env
```

Đầu ra tạo nguyên tử tại `.runtime/prometheus/targets/` gồm `node.json`, `http.json`, `cadvisor.json` (kèm bộ nhãn chuẩn `environment`, `site`, `rack`, `team`, `host`, `target_id`) và `expected.rules.yml`.
CTN-01 cần danh sách `expected_containers` trong `inventory.yml`; chế độ
`.env` tương thích ngược không có khai báo container kỳ vọng.

### 2.1. Khai báo service thành đỉnh trong `topology:` (Correlation Engine)

Nếu `inventory.yml` có khối `topology:`, script còn ghi `.runtime/dag.json` (kèm `dag_version`) cho Engine. Engine gán mỗi cảnh báo vào **một** đỉnh DAG. Nó đọc lần lượt các nhãn `node` → `service` → `container_label_com_docker_compose_service` → `host` và dừng ở nhãn đầu tiên có giá trị là `id` hoặc `aliases` của một đỉnh.

Vì thế **mỗi service phải là một đỉnh riêng**, phụ thuộc vào máy chạy nó:

```yaml
topology:
  nodes:
    - id: workload-vm2          # máy: HostDown (chỉ có nhãn host) quy về đây
      kind: vm
    - id: moni-nginx            # trùng nhãn service của http_probes
      kind: service
      depends_on: [workload-vm2]
      aliases: [nginx]          # tên service Compose mà ContainerDown mang
    - id: podinfo
      kind: service
      depends_on: [moni-nginx]  # /app/api/info đi qua moni-nginx
```

- `id` của đỉnh service phải trùng nhãn `service` của cảnh báo (`http_probes[].service`, `service: podinfo`...). Nếu tên service Compose (`expected_containers[].service`) khác `id` thì khai báo tên đó trong `aliases`. Một alias không được trùng `id` hoặc alias của đỉnh khác.
- `depends_on` theo đường đi thật của request. Ví dụ `podinfo` được probe qua nginx nên phụ thuộc `moni-nginx`. Nhờ đó tắt nginx sẽ cho **gốc `moni-nginx`**, còn `podinfo` nằm trong `IMPACTED`. Còn khi máy chết (`HostDown`), gốc là `workload-vm2` và mọi service trên máy đều nằm trong `IMPACTED`.
- Không khai báo đỉnh service thì cảnh báo service rơi xuống nhãn `host`, và Engine báo nhầm gốc là cả máy.

Sau khi sửa `topology:`, chạy lại `render_targets.py` rồi recreate webhook để Engine đọc `dag.json` mới (`dag_version` mới được lưu vào `dag_snapshots`).

---

## 3. Khởi chạy `VM2` — Workload

```bash
sudo docker compose --env-file .env -f workload/compose.yaml config -q
sudo docker compose --env-file .env -f workload/compose.yaml up -d
sudo docker compose --env-file .env -f workload/compose.yaml ps
```

> **Lưu ý tường lửa (`ufw`) trên `VM2`:** nếu `VM2` bật `ufw`, cần cho phép IP của `VM1` truy cập cổng `8080` (Nginx), `9100` (Node Exporter), `8081` (cAdvisor) và `9797` (metrics `podinfo`, `#90`). Cổng ứng dụng `9898` của `podinfo` không cần mở vì chỉ Nginx gọi tới qua mạng nội bộ Compose.
>
> **Container thử giới hạn RAM (`CTN-02`):** mặc định không khởi chạy; khi cần kiểm thử `ContainerHighMemory`, bật riêng bằng `sudo docker compose --env-file .env --profile ctn-test -f workload/compose.yaml up -d memory-test` (chi tiết tại [e2e/container-memory-e2e-check.md](e2e/container-memory-e2e-check.md), không thêm `memory-test` vào `expected_containers`).

---

## 4. Khởi chạy `VM1` — Monitoring Stack

```bash
python3 scripts/render_targets.py --inventory-file inventory.yml
sudo docker compose --env-file .env -f monitoring/compose.yaml config -q

# Kiểm tra cú pháp cấu hình Prometheus trước khi chạy
sudo docker compose --env-file .env -f monitoring/compose.yaml run --rm --no-deps \
  --entrypoint /bin/promtool prometheus check config /etc/prometheus/prometheus.yml

# Build image webhook (có psycopg cho PostgreSQL 16) và khởi chạy toàn bộ stack
sudo docker compose --env-file .env -f monitoring/compose.yaml up -d --build
sudo docker compose --env-file .env -f monitoring/compose.yaml ps
```

### 4.1. Secret của Alertmanager (đường đi vòng và Sentinel)

Alertmanager đọc token từ file trong thư mục `monitoring/alertmanager/`, được
mount vào `/etc/alertmanager`. Hai file này đã nằm trong `.gitignore`, **không
commit**:

```bash
# Token bot Telegram (cùng bot với TELEGRAM_BOT_TOKEN trong .env)
install -m 600 /dev/null monitoring/alertmanager/telegram_bot_token
nano monitoring/alertmanager/telegram_bot_token      # dán token, một dòng
# Bearer token của Azure Sentinel (PR 4); tạm để chuỗi bất kỳ nếu chưa có Sentinel
install -m 600 /dev/null monitoring/alertmanager/sentinel_token
nano monitoring/alertmanager/sentinel_token
# Container alertmanager chạy user nobody: cho phép nó đọc
sudo chown 65534 monitoring/alertmanager/telegram_bot_token monitoring/alertmanager/sentinel_token
```

**Không sửa tay `alertmanager.yml` trên VM1** (OPS-03):

- `telegram-direct` → `chat_id`: Git giữ giá trị giữ chỗ `-1000000000000`.
  Lúc khởi động, `compose.yaml` thay nó bằng `TELEGRAM_CHAT_ID` của `.env` và
  ghi ra `/tmp/alertmanager.yml` trong container, nên `EngineDown`,
  `EngineLagging` và `EngineFailOpen` vào cùng nhóm với thẻ sự cố của Engine.
  Thiếu `TELEGRAM_CHAT_ID` thì giá trị giữ chỗ được giữ nguyên.
- `sentinel`: chưa có integration nào cho tới CLD-03 (ALT-12), Watchdog tới
  receiver này bị bỏ qua lặng lẽ. Khuôn hai URL + Bearer nằm sẵn trong comment
  để CLD-03 điền IP Tailscale và tên DNS public của máy Sentinel.

Alertmanager đọc bản trong `/tmp`, nên sau mỗi lần `git pull` đổi
`alertmanager.yml` hoặc đổi `TELEGRAM_CHAT_ID` phải **restart** (không dùng
`/-/reload`). Kiểm tra rồi nạp lại:

```bash
sudo docker compose --env-file .env -f monitoring/compose.yaml exec alertmanager \
  amtool check-config /etc/alertmanager/alertmanager.yml
sudo docker compose --env-file .env -f monitoring/compose.yaml restart alertmanager
sudo docker compose --env-file .env -f monitoring/compose.yaml exec alertmanager \
  grep chat_id /tmp/alertmanager.yml          # phải ra chat thật
```

`ENGINE_SOURCES` trong `.env` (ENG-05) liệt kê các nguồn số liệu đã triển khai
mà watermark của Engine chờ. Mặc định là `prometheus`; thêm `oob` khi có DC-01
và `azure` khi có CLD-03, ví dụ `ENGINE_SOURCES=prometheus,oob`, rồi restart
webhook.

---

## 5. Quy trình nâng cấp `VM1` từ bản cũ (M0/M1) lên M2a

> [!IMPORTANT]
> **Hai bẫy bắt buộc tránh khi `git pull` nhánh `main` mới lên `VM1` đang chạy bản cũ:**
> 1. **Phải chạy lại `render_targets.py` trước khi reload Prometheus:** Luật `TargetMissing` mới đối chiếu theo `(job, host, target_id)`. Nếu giữ file `expected.rules.yml` cũ chưa có nhãn `target_id`, Prometheus sẽ báo `TargetMissing` hàng loạt.
> 2. **Phải có cờ `--build` và `--force-recreate prometheus`:**
>    - `--build` để Docker build lại image `moni-webhook:local` cài thư viện `psycopg` kết nối `postgres:16-alpine` (nếu thiếu `--build`, container `webhook` cũ sẽ lỗi thiếu module).
>    - `--force-recreate prometheus` vì `prometheus.yml` được bind mount theo file đơn lẻ (`git pull` tạo inode mới nên chỉ gửi `SIGHUP` sẽ vẫn đọc nội dung cũ). Tuyệt đối **không** dùng `down -v` để tránh xóa dữ liệu volume.

Chạy đúng chuỗi lệnh nâng cấp sau trên `VM1`:

```bash
git pull origin main

# 1. Bổ sung các biến mới (GF_SECURITY_*, POSTGRES_*) từ .env.example vào .env nếu chưa có
nano .env

# 2. Sinh lại targets và expected.rules.yml có target_id mới
python3 scripts/render_targets.py --inventory-file inventory.yml

# 3. Build lại webhook, nạp postgres:16-alpine, node-exporter VM1 và recreate prometheus
sudo docker compose --env-file .env -f monitoring/compose.yaml up -d --build --force-recreate prometheus
```

---

## 6. Kiểm tra nhanh sau khi lên Stack

```bash
# 1. Prometheus sẵn sàng
curl --fail --show-error http://127.0.0.1:9090/-/ready

# 2. Webhook khỏe và kết nối thành công tới PostgreSQL 16
sudo docker compose --env-file .env -f monitoring/compose.yaml exec webhook \
  python -c "import urllib.request; print(urllib.request.urlopen('http://127.0.0.1:8080/health').read().decode())"

# 3. Xem bảng lịch sử sự cố từ PostgreSQL 16 (giờ UTC+7)
sudo docker compose --env-file .env -f monitoring/compose.yaml exec webhook \
  python history.py episodes --limit 10
```

Trên giao diện Prometheus (`http://<VM1_IP>:9090/targets`), xác nhận các job `prometheus`, `alertmanager`, `webhook`, `blackbox-exporter`, `node` (gồm cả `monitoring-vm1` và `workload-vm2`), `cadvisor` và `http` đều ở trạng thái **`UP`**.

Khi chuyển sang thực hành CTN-01 trên hai VM, chạy các bước nghiệm thu riêng
trong [e2e/container-e2e-check.md](e2e/container-e2e-check.md). Dừng/restart container
chỉ trên VM2; kiểm tra rule, alert và lịch sử trên VM1.

## 7. Chạy bộ kiểm thử tự động trong mã nguồn

```bash
python3 -m unittest discover -s tests -v
python3 -m unittest discover -s monitoring/webhook/tests -v
```
