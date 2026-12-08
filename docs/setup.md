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
# Bearer token chung của Cloud Sentinel (CLD-02/CLD-03)
install -m 600 /dev/null monitoring/alertmanager/sentinel_token
nano monitoring/alertmanager/sentinel_token
# Container alertmanager chạy user nobody (65534); container webhook chạy uid 10001
sudo chown 65534 monitoring/alertmanager/telegram_bot_token monitoring/alertmanager/sentinel_token
install -m 600 /dev/null .runtime/sentinel_token
cp monitoring/alertmanager/sentinel_token .runtime/sentinel_token
sudo chown 10001 .runtime/sentinel_token
```

**Không sửa tay `alertmanager.yml` trên VM1** (OPS-03 & CLD-03):

- `telegram-direct` → `chat_id`: Git giữ giá trị giữ chỗ `-1000000000000`.
  Lúc khởi động, `compose.yaml` thay nó bằng `TELEGRAM_CHAT_ID` của `.env` và
  ghi ra `/tmp/alertmanager.yml` trong container, nên `EngineDown`,
  `EngineLagging` và `EngineFailOpen` vào cùng nhóm với thẻ sự cố của Engine.
  Thiếu `TELEGRAM_CHAT_ID` thì giá trị giữ chỗ được giữ nguyên.
- `sentinel`: Git giữ `- name: sentinel` trống để các phòng lab chưa dựng máy
  Cloud tự bỏ qua `Watchdog` lặng lẽ (không sinh lỗi gửi thất bại). Khi `.env`
  khai báo `SENTINEL_TAILSCALE_URL` và/hoặc `SENTINEL_URL`, `compose.yaml` tự
  sinh khối `webhook_configs:` kèm `credentials_file: /etc/alertmanager/sentinel_token`
  vào `/tmp/alertmanager.yml` lúc khởi động.

Alertmanager đọc bản trong `/tmp`, nên sau mỗi lần `git pull` đổi
`alertmanager.yml` hoặc đổi `TELEGRAM_CHAT_ID` / `SENTINEL_*` phải **restart** /
`--force-recreate` (không dùng `/-/reload`). Kiểm tra rồi nạp lại:

```bash
sudo docker compose --env-file .env -f monitoring/compose.yaml exec alertmanager \
  amtool check-config /tmp/alertmanager.yml
sudo docker compose --env-file .env -f monitoring/compose.yaml up -d --force-recreate alertmanager
sudo docker compose --env-file .env -f monitoring/compose.yaml exec alertmanager \
  grep -E 'chat_id|heartbeat' /tmp/alertmanager.yml
```

`ENGINE_SOURCES` trong `.env` (ENG-05) liệt kê các nguồn số liệu đã triển khai
mà watermark của Engine chờ. Mặc định là `prometheus`; thêm `azure` khi có
CLD-03, ví dụ `ENGINE_SOURCES=prometheus,azure`, rồi recreate `webhook`. DC-01
**không** cần `oob`: số liệu SNMP/Redfish đi qua Prometheus (job `snmp`,
`redfish`) nên watermark `prometheus` đã bao phủ; Engine chưa có tín hiệu sống
riêng cho nguồn `oob`, bật `oob` sẽ khiến sự cố nhánh DC chờ tới timeout.

### 4.2. Triển khai Miền Cloud (`Cloud Sentinel` + `cloud-workload` qua Tailscale)

Miền thứ 3 chạy trên 1 máy ảo Cloud Free Tier (AWS EC2 Free Tier `750 giờ/tháng`
trong 12 tháng đầu hoặc Azure `B1s` `750 giờ/tháng` trong 12 tháng đầu — luôn
giữ **tối đa 1 VM chạy liên tục** để không phát sinh phí vượt hạn mức):

1. **Mạng & Tường lửa Cloud (Security Group / NSG):** chỉ mở cổng `22/tcp` (giới
   hạn IP quản trị), `80/tcp` + `443/tcp` (cho Caddy cấp chứng chỉ Let's Encrypt
   và phục vụ HTTPS công cộng của Sentinel) và `41641/udp` (Tailscale direct).
   **Tuyệt đối không mở cổng `9095`, `9096` hay `9100` ra Internet công cộng.**
2. **Cài đặt `Tailscale`, `Caddy`, `moni-sentinel` và `prometheus-node-exporter`:**
   làm theo hướng dẫn chi tiết tại [../sentinel/README.md](../sentinel/README.md).
   Cấu hình `prometheus-node-exporter` chỉ lắng nghe trên giao diện nội bộ /
   Tailscale hoặc khóa cổng `9100` ngoài Security Group, và trỏ
   `SENTINEL_STATUS_CHECKS=cloud-workload=http://127.0.0.1:9100/metrics` trong
   `/etc/moni-sentinel/sentinel.env`.
3. **Khai báo `cloud-workload` trên `VM1`:** bỏ comment mục `cloud-workload`
   (`path: tailscale`, `profiles: [node, icmp]`) trong `inventory.yml` với IP
   Tailscale của máy Cloud, chạy lại `python3 scripts/render_targets.py --inventory-file inventory.yml`
   và cập nhật `SENTINEL_URL`, `SENTINEL_TAILSCALE_URL`, `SENTINEL_TOKEN_FILE=/etc/moni/sentinel_token`
   trong `.env`. Nếu dùng Azure `B1s` kèm Service Principal để lấy thêm chỉ số
   Control Plane (`VmAvailabilityMetric`, `CPU Credits Remaining`), bật thêm
   profile `--profile azure` và tạo `.runtime/prometheus/targets/cloud_api.json`
   trỏ tới `azure-exporter:9276` với nhãn `host="cloud-workload"`, `path="public_api"`.


### 4.3. Chạy kèm mô phỏng DC (tùy chọn, profile `sim`)

> **Dữ liệu mô phỏng.** Lab không có UPS, PDU, switch hay máy chủ GPU thật.
> `dc-sim` giả các thiết bị đó để thử Engine trên chuỗi nguồn và mạng. Mặc
> định **không** chạy: `docker compose up -d` không có `--profile sim` thì
> không có `dc-sim` (VM2) lẫn `redfish-exporter` (VM1), và
> `inventory.example.yml` không có target `snmp`/`redfish` nào. Mọi node mô
> phỏng có `simulated: true` trong topology, thẻ Telegram ghi thêm `(mô phỏng)`
> sau tên node.

`dc-sim` giả lập chuỗi `mains → ups-a/ups-b → pdu-a/pdu-b → dc01-srv01` (PSU
A/B). UPS trả lời SNMP thật (UPS-MIB, UDP `1161`/`1162`), cảm biến tủ
`rack-01-env` (ENTITY-SENSOR-MIB, UDP `1163`) và switch `sw-01` (IF-MIB, UDP
`1164`); PDU và BMC máy chủ (kèm NIC và GPU0) trả lời Redfish thật (TCP
`8001`/`8002`/`8003`). Lỗi được gạt bằng `dc-sim/simctl` trên host `VM2`.
`snmp-exporter` luôn chạy trên VM1 vì cũng dùng cho `snmpd` thật.

1. **VM2:** bật container (profile `sim`) và mở tường lửa cho `VM1`:
   ```bash
   sudo docker compose -f workload/compose.yaml --profile sim up -d --build dc-sim
   python3 dc-sim/simctl status
   # nếu bật ufw (thay <IP_VM1>):
   sudo ufw allow from <IP_VM1> to any port 1161:1164 proto udp
   sudo ufw allow from <IP_VM1> to any port 8001:8003 proto tcp
   ```
2. **VM1:** dùng inventory mô phỏng thay cho inventory thường (đây là inventory
   đầy đủ: VM2, dịch vụ, nhánh Cloud **và** 7 thiết bị DC), điền IP (`address`
   của thiết bị DC = IP của `VM2`), rồi:
   ```bash
   cp inventory.sim.example.yml inventory.yml   # rồi điền IP
   python3 scripts/render_targets.py --inventory-file inventory.yml
   sudo docker compose --env-file .env -f monitoring/compose.yaml --profile sim up -d --build snmp-exporter redfish-exporter
   sudo docker compose --env-file .env -f monitoring/compose.yaml up -d --force-recreate prometheus webhook
   ```
3. **Kiểm tra:** Prometheus → Status → Targets có job `snmp` (4 target) và
   `redfish` (3 target) đều `UP`; truy vấn `ups_output_source` trả 2 dòng giá trị 3.

Tắt mô phỏng: chép lại `inventory.example.yml` thành `inventory.yml`, chạy lại
`render_targets.py`, recreate `prometheus webhook`, rồi `docker compose
--profile sim stop dc-sim` (VM2) và `... --profile sim stop redfish-exporter` (VM1).

Kịch bản lỗi (chạy trên `VM2`, từ thư mục repo):

| Lệnh | Mong đợi trên Telegram (sau ~1 phút) |
|---|---|
| `dc-sim/simctl ups-down ups-b` | 1 thẻ gốc `ups-b` (UpsOutputLost); `pdu-b` IMPACTED, `dc01-srv01-power` và `sw-01` DEGRADED |
| `dc-sim/simctl on-battery ups-a --runtime 900` | 1 thẻ gốc `ups-a` (UpsOnBattery, `buffering`), nhóm AT_RISK kèm TTL ~15 phút; không có thẻ `mains` vì `ups-b` vẫn có điện lưới |
| `dc-sim/simctl blackout --runtime 120` | 1 thẻ gốc `mains` (MainsPowerLost, DC-04): UPS/PDU/máy chủ AT_RISK kèm TTL, rồi IMPACTED khi pin cạn, sửa tại chỗ trên cùng thẻ, không có `[FLAPPING]` (ENG-09) |
| `dc-sim/simctl delay 60` rồi `dc-sim/simctl ups-down ups-b --couple-stop podinfo` | ContainerDown `podinfo` tới trước, lỗi nguồn tới sau 60 giây; hai sự cố riêng vì `podinfo` không nằm trong nhánh nguồn DC (kiểm tra không bị gộp nhầm) |
| `dc-sim/simctl switch-down` | 1 thẻ gốc `sw-01` (SwitchUnreachable, chưa xác định), `dc01-srv01` IMPACTED sau ~2 phút (ServerNetworkLinkDown) |
| `dc-sim/simctl port-down 1` | thẻ "Bất thường" SwitchPortDown tại `sw-01` (máy chủ còn NIC2) |
| `dc-sim/simctl temp 38` / `humidity 85` | thẻ "Bất thường" RackTempHigh / RackHumidityOutOfRange tại `rack-01-env` |
| `dc-sim/simctl gpu-hot` / `gpu-ecc 3` | thẻ "Bất thường" GpuOverheat / GpuEccErrors tại `dc01-srv01` |
| `dc-sim/simctl normal --couple-start podinfo` | mọi thẻ chuyển ✅ RESOLVED |

`--couple-stop`/`--couple-start` gọi `docker compose stop/start` (tự thêm
`sudo` nếu user không có quyền Docker). Trạng thái lưu ở
`dc-sim/state/state.json` (gitignored); xóa file này = về bình thường.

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

### 6.1. Dashboard Sự cố gốc (DSH-12)

Grafana → thư mục **Moni Prototype** → **Sự cố gốc và vùng ảnh hưởng**
(`/d/moni-incidents/`, có link từ trang Tổng quan). Dashboard đọc thẳng các
bảng `incidents`, `incident_episodes`, `episodes` qua datasource
`postgres-history`:

- **Ô thống kê:** số sự cố đang mở, số cảnh báo thô và số sự cố trong khoảng
  thời gian, tỷ lệ gom (cảnh báo thô / sự cố), % chốt do hết giờ chờ.
- **Bảng sự cố:** gốc, mức độ, trạng thái chốt, flapping, và 4 cột IMPACTED,
  DEGRADED, AT_RISK (kèm TTL), UNKNOWN bóc từ `blast_radius_json`. TTL là giá trị
  Engine tính ở lần cập nhật cuối (khóa `at_risk_ttl`, đơn vị giây).
- **Sự cố đang chọn:** bấm số sự cố (hoặc chọn biến `Sự cố` ở đầu trang) để xem
  4 lớp và các cảnh báo thành phần (`root`/`symptom`).

**Dữ liệu mẫu chỉ dành cho DB demo hoặc DB kiểm thử.** File
`seed_incidents.sql` nạp sự cố mẫu (id từ 900001, `dag_version = 'seed-dsh12'`,
episode có fingerprint bắt đầu bằng `seed-`); nạp lại nhiều lần không sao:

```bash
sudo docker compose --env-file .env -f monitoring/compose.yaml exec -T postgres \
  sh -c 'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"' \
  < monitoring/webhook/tests/fixtures/seed_incidents.sql
```

- **Chốt chặn:** nếu DB đã có sự cố thật (id < 900001), file seed dừng lại
  và không ghi gì. Muốn nạp vào DB đó (ví dụ để chụp màn hình), phải bật cờ
  một cách tường minh:

  ```bash
  (echo "SET moni.allow_seed = 'on';"; cat monitoring/webhook/tests/fixtures/seed_incidents.sql) | \
    sudo docker compose --env-file .env -f monitoring/compose.yaml exec -T postgres \
    sh -c 'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
  ```

- **Engine bỏ qua dữ liệu mẫu:** các truy vấn mà Engine dùng để dựng lại trạng
  thái đều loại episode `seed-*` và sự cố `seed-dsh12`. Vì vậy dữ liệu mẫu
  không sinh thẻ Telegram, và một cảnh báo thật trùng gốc với sự cố mẫu vẫn
  được mở thành sự cố riêng.
- **Dọn dữ liệu mẫu:** chạy `unseed_incidents.sql`. File này xóa theo thứ tự
  khóa ngoại (notifications → incident_episodes → incidents → episodes →
  dag_snapshots) và chỉ đụng tới hàng mẫu:

  ```bash
  sudo docker compose --env-file .env -f monitoring/compose.yaml exec -T postgres \
    sh -c 'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"' \
    < monitoring/webhook/tests/fixtures/unseed_incidents.sql
  ```

  Nhớ dọn trước khi đo KPI thật, vì các ô thống kê đếm cả dữ liệu mẫu. Nếu đã
  nạp seed khi webhook còn chạy bản cũ (trước DSH-12b), Engine cũ có thể đã
  coi episode mẫu là đang firing và gửi thẻ. Sau khi dọn, các sự cố do nó tạo
  sẽ tự đóng.

## 7. Chạy bộ kiểm thử tự động trong mã nguồn

```bash
python3 -m unittest discover -s tests -v
python3 -m unittest discover -s monitoring/webhook/tests -v
python3 -m unittest discover -s sentinel/tests -v
```

Các truy vấn SQL của dashboard Sự cố chạy thật trên PostgreSQL khi có
`MONI_TEST_PG_DSN` (CI luôn bật, dùng `postgres:16-alpine`); không có biến này
thì nhóm test đó được bỏ qua. Chạy ở máy có PostgreSQL và `psql`:

```bash
MONI_TEST_PG_DSN=postgresql://<user>:<pass>@localhost:5432/<db> python3 -m unittest tests.test_dashboard -v
```

Test tạo một schema tạm, nạp `schema_pg.sql` và dữ liệu mẫu, rồi xóa schema khi xong.
