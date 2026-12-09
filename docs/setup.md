# Hướng dẫn dựng và nâng cấp Lab (M2a — Nền Production)

Các lệnh dưới đây chạy bên trong Linux guest (`VM1` và `VM2`), tại thư mục gốc của repository. Yêu cầu mỗi VM đã cài sẵn **Docker Engine**, **Docker Compose plugin** và **Python 3**.

## 1. Cấu hình `.env` và `inventory.yml`

Tạo file cấu hình cục bộ từ file mẫu (không ghi đè nếu đã có `.env` đang dùng):

```bash
test -f .env || cp .env.example .env
test -f inventory.yml || cp deploy/inventories/inventory.example.yml inventory.yml
```

Cả `.env` và `inventory.yml` đều đã nằm trong `.gitignore` — **tuyệt đối không commit IP thật hoặc mật khẩu lên Git**, không sửa `deploy/inventories/inventory.example.yml` để điền địa chỉ cá nhân.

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
     CID=$(sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml ps -q nginx)
     sudo docker inspect "$CID" --format '{{ index .Config.Labels "com.docker.compose.project" }} {{ index .Config.Labels "com.docker.compose.service" }}'
     ```

---

## 2. Sinh danh sách target cho Prometheus trên `VM1`

Chạy script sinh `file_sd` và recording rules `expected.rules.yml` trước khi bật Prometheus:

```bash
# Khuyến nghị (dùng inventory.yml theo ADR-04.1):
python3 src/tools/render_targets.py --inventory-file inventory.yml

# Hoặc chế độ tương thích ngược đọc trực tiếp từ .env:
python3 src/tools/render_targets.py --env-file .env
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
    - id: workload-db
      kind: service
      depends_on: [workload-vm2]
      aliases: [postgres, postgres-exporter]
    - id: items-api
      kind: service
      depends_on: [workload-vm2, workload-db]
    - id: moni-nginx            # trùng nhãn service của http_probes
      kind: service
      depends_on: [workload-vm2, items-api]
      aliases: [nginx]          # tên service Compose mà ContainerDown mang
```

- `id` của đỉnh service phải trùng nhãn `service` của cảnh báo (`http_probes[].service`, `service: items-api`...). Nếu tên service Compose (`expected_containers[].service`) khác `id` thì khai báo tên đó trong `aliases`. Một alias không được trùng `id` hoặc alias của đỉnh khác.
- `depends_on` phản ánh phụ thuộc vận hành thật (`parent` là bên cung cấp, `child` là bên phụ thuộc): `moni-nginx` đứng trước chuyển tiếp request vào `items-api`, còn `items-api` đọc/ghi `workload-db`. Kết hợp probe gọi thẳng `:9898/livez`, `:9898/readyz` và probe đi qua `:8080`, Engine phân biệt rạch ròi 3 sự cố gốc: **DB chết (`workload-db`)**, **App chết (`items-api`)** và **chỉ Nginx chết (`moni-nginx`)**.
- Không khai báo đỉnh service thì cảnh báo service rơi xuống nhãn `host`, và Engine báo nhầm gốc là cả máy.

Sau khi sửa `topology:`, chạy lại `render_targets.py` rồi recreate webhook để Engine đọc `dag.json` mới (`dag_version` mới được lưu vào `dag_snapshots`). Thứ tự triển khai chuẩn trên 3 máy và cách quay lui xem tại [rollout-cutover.md](rollout-cutover.md).

---

## 3. Khởi chạy `VM2` — Workload

```bash
sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml config -q
sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml up -d
sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml ps
```

> **Lưu ý tường lửa (`ufw`) và bind IP trên `VM2`:** đặt `WORKLOAD_APP_BIND_IP=<IP_LAN_HOẶC_TAILSCALE_CỦA_VM2>` trong `.env` (không mở `0.0.0.0` ra mọi interface). Nếu bật `ufw`, cho phép IP của `VM1` truy cập cổng `8080` (Nginx), `9100` (Node Exporter), `8081` (cAdvisor), `9898` (`/livez` & `/readyz` của `items-api`), `9797` (`/metrics` của `items-api`) và `9187` (`postgres-exporter`).
>
> **Container thử giới hạn RAM (`CTN-02`):** mặc định không khởi chạy; khi cần kiểm thử `ContainerHighMemory`, bật riêng bằng `sudo docker compose --env-file .env --profile ctn-test -f deploy/vm2-workload/compose.yaml up -d memory-test` (chi tiết tại [e2e/container-memory-e2e-check.md](e2e/container-memory-e2e-check.md), không thêm `memory-test` vào `expected_containers`).

---

## 4. Khởi chạy `VM1` — Monitoring Stack

```bash
python3 src/tools/render_targets.py --inventory-file inventory.yml
sudo docker compose --env-file .env -f deploy/vm1-monitoring/compose.yaml config -q

# Kiểm tra cú pháp cấu hình Prometheus trước khi chạy
sudo docker compose --env-file .env -f deploy/vm1-monitoring/compose.yaml run --rm --no-deps \
  --entrypoint /bin/promtool prometheus check config /etc/prometheus/prometheus.yml

# Build image webhook (có psycopg cho PostgreSQL 16) và khởi chạy toàn bộ stack
sudo docker compose --env-file .env -f deploy/vm1-monitoring/compose.yaml up -d --build
sudo docker compose --env-file .env -f deploy/vm1-monitoring/compose.yaml ps
```

### 4.1. Secret của Alertmanager (đường đi vòng và deadman)

Alertmanager đọc token từ file trong thư mục `deploy/vm1-monitoring/alertmanager/`, được
mount vào `/etc/alertmanager`. Hai file này đã nằm trong `.gitignore`, **không
commit**:

```bash
# Token bot Telegram (cùng bot với TELEGRAM_BOT_TOKEN trong .env)
install -m 600 /dev/null deploy/vm1-monitoring/alertmanager/telegram_bot_token
nano deploy/vm1-monitoring/alertmanager/telegram_bot_token      # dán token, một dòng
# Bearer token của deadman trên EC2 (CLN-03), chỉ cần khi đặt DEADMAN_URL
install -m 600 /dev/null deploy/vm1-monitoring/alertmanager/deadman_token
nano deploy/vm1-monitoring/alertmanager/deadman_token
# Container alertmanager chạy user nobody (65534)
sudo chown 65534 deploy/vm1-monitoring/alertmanager/telegram_bot_token deploy/vm1-monitoring/alertmanager/deadman_token
```

**Không sửa tay `alertmanager.yml` trên VM1** (OPS-03):

- `telegram-direct` → `chat_id`: Git giữ giá trị giữ chỗ `-1000000000000`.
  Lúc khởi động, `compose.yaml` thay nó bằng `TELEGRAM_CHAT_ID` của `.env` và
  ghi ra `/tmp/alertmanager.yml` trong container, nên `EngineDown`,
  `EngineLagging` và `EngineFailOpenRelay` vào cùng nhóm với thẻ sự cố của Engine.
  Thiếu `TELEGRAM_CHAT_ID` thì giá trị giữ chỗ được giữ nguyên.
- `deadman`: Git giữ `- name: deadman` trống để phòng lab chưa dựng deadman
  bỏ qua `Watchdog` lặng lẽ (`alertmanager_notifications_failed_total` vẫn
  bằng 0). Khi `.env` có `DEADMAN_URL`, `compose.yaml` tự sinh khối
  `webhook_configs:` trỏ tới `<DEADMAN_URL>/ping` kèm
  `credentials_file: /etc/alertmanager/deadman_token` vào `/tmp/alertmanager.yml`
  lúc khởi động. Cách dựng deadman: [../deploy/ec2-cloud/deadman.md](../deploy/ec2-cloud/deadman.md).

Alertmanager đọc bản trong `/tmp`, nên sau mỗi lần `git pull` đổi
`alertmanager.yml` hoặc đổi `TELEGRAM_CHAT_ID` / `DEADMAN_URL` phải **restart** /
`--force-recreate` (không dùng `/-/reload`). Kiểm tra rồi nạp lại:

```bash
sudo docker compose --env-file .env -f deploy/vm1-monitoring/compose.yaml exec alertmanager \
  amtool check-config /tmp/alertmanager.yml
sudo docker compose --env-file .env -f deploy/vm1-monitoring/compose.yaml up -d --force-recreate alertmanager
sudo docker compose --env-file .env -f deploy/vm1-monitoring/compose.yaml exec alertmanager \
  grep -E 'chat_id|/ping' /tmp/alertmanager.yml
```

`ENGINE_SOURCES` trong `.env` (ENG-05) liệt kê các nguồn số liệu đã triển khai
mà watermark của Engine chờ. Mặc định là `prometheus`, đủ cho cả máy Cloud
(số liệu Cloud đi qua Prometheus theo đường hầm Tailscale). DC-01
**không** cần `oob`: số liệu SNMP/Redfish đi qua Prometheus (job `snmp`,
`redfish`) nên watermark `prometheus` đã bao phủ; Engine chưa có tín hiệu sống
riêng cho nguồn `oob`, bật `oob` sẽ khiến sự cố nhánh DC chờ tới timeout.

### 4.2. Triển khai Miền Cloud (`cloud-workload` qua Tailscale và deadman)

Miền thứ 3 chạy trên 1 máy EC2 Free Tier (`750 giờ/tháng` trong 12 tháng đầu,
luôn giữ **tối đa 1 VM chạy liên tục** để không phát sinh phí vượt hạn mức):

1. **Security Group:** chỉ mở `22/tcp` (giới hạn IP quản trị), `80/tcp` và
   `443/tcp` (Caddy cấp chứng chỉ Let's Encrypt cho deadman) và `41641/udp`
   (Tailscale direct). **Không mở `9097` hay `9100` ra Internet công cộng.**
2. **Cài `Tailscale`, `prometheus-node-exporter` và deadman:** node-exporter chỉ
   lắng nghe trên giao diện Tailscale; deadman làm theo
   [../deploy/ec2-cloud/deadman.md](../deploy/ec2-cloud/deadman.md).
3. **Khai báo `cloud-workload` trên `VM1`:** bỏ comment mục `cloud-workload`
   (`path: tailscale`, `profiles: [node, icmp]`) trong `inventory.yml` với IP
   Tailscale của máy Cloud (topology đã có `observed_via: [vpn-tunnel]`), chạy lại
   `python3 src/tools/render_targets.py --inventory-file inventory.yml` và đặt
   `DEADMAN_URL` trong `.env`.

Khi đường hầm đứt, Prometheus bắn `VpnTunnelDown`; Engine mở **một** sự cố gốc
`vpn-tunnel` và xếp `cloud-workload` vào UNKNOWN (không phải DOWN), vì từ VM1
không còn cách nào biết máy Cloud sống hay chết.

### 4.3. Chạy kèm mô phỏng DC (tùy chọn, profile `sim`)

> **Dữ liệu mô phỏng.** Lab không có UPS, PDU, switch hay máy chủ GPU thật.
> `dc-sim` giả các thiết bị đó để thử Engine trên chuỗi nguồn và mạng. Mặc
> định **không** chạy: `docker compose up -d` không có `--profile sim` thì
> không có `dc-sim` (VM2) lẫn `redfish-exporter` (VM1), và
> `deploy/inventories/inventory.example.yml` không có target `snmp`/`redfish` nào. Mọi node mô
> phỏng có `simulated: true` trong topology, thẻ Telegram ghi thêm `(mô phỏng)`
> sau tên node.

`dc-sim` giả lập chuỗi `mains → ups-a/ups-b → pdu-a/pdu-b → dc01-srv01` (PSU
A/B). UPS trả lời SNMP thật (UPS-MIB, UDP `1161`/`1162`), cảm biến tủ
`rack-01-env` (ENTITY-SENSOR-MIB, UDP `1163`) và switch `sw-01` (IF-MIB, UDP
`1164`); PDU và BMC máy chủ (kèm NIC và GPU0) trả lời Redfish thật (TCP
`8001`/`8002`/`8003`). Lỗi được gạt bằng `src/dcsim/simctl` trên host `VM2`.
`snmp-exporter` luôn chạy trên VM1 vì cũng dùng cho `snmpd` thật.

1. **VM2:** bật container (profile `sim`) và mở tường lửa cho `VM1`:
   ```bash
   sudo docker compose -f deploy/vm2-workload/compose.yaml --profile sim up -d --build dc-sim
   python3 src/dcsim/simctl status
   # nếu bật ufw (thay <IP_VM1>):
   sudo ufw allow from <IP_VM1> to any port 1161:1164 proto udp
   sudo ufw allow from <IP_VM1> to any port 8001:8003 proto tcp
   ```
2. **VM1:** dùng inventory mô phỏng thay cho inventory thường (đây là inventory
   đầy đủ: VM2, dịch vụ, nhánh Cloud **và** 7 thiết bị DC), điền IP (`address`
   của thiết bị DC = IP của `VM2`), rồi:
   ```bash
   cp deploy/inventories/inventory.sim.example.yml inventory.yml   # rồi điền IP
   python3 src/tools/render_targets.py --inventory-file inventory.yml
   sudo docker compose --env-file .env -f deploy/vm1-monitoring/compose.yaml --profile sim up -d --build snmp-exporter redfish-exporter
   sudo docker compose --env-file .env -f deploy/vm1-monitoring/compose.yaml up -d --force-recreate prometheus webhook
   ```
3. **Kiểm tra:** Prometheus → Status → Targets có job `snmp` (4 target) và
   `redfish` (3 target) đều `UP`; truy vấn `ups_output_source` trả 2 dòng giá trị 3.

Tắt mô phỏng: chép lại `deploy/inventories/inventory.example.yml` thành `inventory.yml`, chạy lại
`render_targets.py`, recreate `prometheus webhook`, rồi `docker compose
--profile sim stop dc-sim` (VM2) và `... --profile sim stop redfish-exporter` (VM1).

Kịch bản lỗi (chạy trên `VM2`, từ thư mục repo):

| Lệnh | Mong đợi trên Telegram (sau ~1 phút) |
|---|---|
| `src/dcsim/simctl ups-down ups-b` | 1 thẻ gốc `ups-b` (UpsOutputLost); `pdu-b` IMPACTED, `dc01-srv01-power` và `sw-01` DEGRADED |
| `src/dcsim/simctl on-battery ups-a --runtime 900` | 1 thẻ gốc `ups-a` (UpsOnBattery, `buffering`), nhóm AT_RISK kèm TTL ~15 phút; không có thẻ `mains` vì `ups-b` vẫn có điện lưới |
| `src/dcsim/simctl blackout --runtime 120` | 1 thẻ gốc `mains` (MainsPowerLost, DC-04): UPS/PDU/máy chủ AT_RISK kèm TTL, rồi IMPACTED khi pin cạn, sửa tại chỗ trên cùng thẻ, không mở sự cố mới (ENG-09) |
| `src/dcsim/simctl delay 60` rồi `src/dcsim/simctl ups-down ups-b --couple-stop podinfo` | ContainerDown `podinfo` tới trước, lỗi nguồn tới sau 60 giây; hai sự cố riêng vì `podinfo` không nằm trong nhánh nguồn DC (kiểm tra không bị gộp nhầm) |
| `src/dcsim/simctl switch-down` | 1 thẻ gốc `sw-01` (SwitchUnreachable, chưa xác định), `dc01-srv01` IMPACTED sau ~2 phút (ServerNetworkLinkDown) |
| `src/dcsim/simctl port-down 1` | thẻ "Bất thường" SwitchPortDown tại `sw-01` (máy chủ còn NIC2) |
| `src/dcsim/simctl temp 38` / `humidity 85` | thẻ "Bất thường" RackTempHigh / RackHumidityOutOfRange tại `rack-01-env` |
| `src/dcsim/simctl gpu-hot` / `gpu-ecc 3` | thẻ "Bất thường" GpuOverheat / GpuEccErrors tại `dc01-srv01` |
| `src/dcsim/simctl normal --couple-start podinfo` | mọi thẻ chuyển ✅ RESOLVED |

`--couple-stop`/`--couple-start` gọi `docker compose stop/start` (tự thêm
`sudo` nếu user không có quyền Docker). Trạng thái lưu ở
`deploy/dc-sim/state/state.json` (gitignored); xóa file này = về bình thường.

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
python3 src/tools/render_targets.py --inventory-file inventory.yml

# 3. Build lại webhook, nạp postgres:16-alpine, node-exporter VM1 và recreate prometheus
sudo docker compose --env-file .env -f deploy/vm1-monitoring/compose.yaml up -d --build --force-recreate prometheus
```

---

## 6. Kiểm tra nhanh sau khi lên Stack

```bash
# 1. Prometheus sẵn sàng
curl --fail --show-error http://127.0.0.1:9090/-/ready

# 2. Webhook khỏe và kết nối thành công tới PostgreSQL 16
sudo docker compose --env-file .env -f deploy/vm1-monitoring/compose.yaml exec webhook \
  python -c "import urllib.request; print(urllib.request.urlopen('http://127.0.0.1:8080/health').read().decode())"
```

Để xem lịch sử sự cố và cảnh báo thành phần từ PostgreSQL 16, mở dashboard **Sự cố gốc và vùng ảnh hưởng** trên Grafana (`http://<VM1_IP>:3000/d/moni-incidents/`), xuất CSV bằng **Inspect → Data**.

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
- **Bảng sự cố:** gốc, mức độ, trạng thái chốt và 4 cột IMPACTED,
  DEGRADED, AT_RISK (kèm TTL), UNKNOWN bóc từ `blast_radius_json`. TTL là giá trị
  Engine tính ở lần cập nhật cuối (khóa `at_risk_ttl`, đơn vị giây).
- **Sự cố đang chọn:** bấm số sự cố (hoặc chọn biến `Sự cố` ở đầu trang) để xem
  4 lớp và các cảnh báo thành phần (`root`/`symptom`).

**Dữ liệu mẫu chỉ dành cho DB demo hoặc DB kiểm thử.** File
`seed_incidents.sql` nạp sự cố mẫu (id từ 900001, `dag_version = 'seed-dsh12'`,
episode có fingerprint bắt đầu bằng `seed-`); nạp lại nhiều lần không sao:

```bash
sudo docker compose --env-file .env -f deploy/vm1-monitoring/compose.yaml exec -T postgres \
  sh -c 'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"' \
  < src/engine/tests/fixtures/seed_incidents.sql
```

- **Chốt chặn:** nếu DB đã có sự cố thật (id < 900001), file seed dừng lại
  và không ghi gì. Muốn nạp vào DB đó (ví dụ để chụp màn hình), phải bật cờ
  một cách tường minh:

  ```bash
  (echo "SET moni.allow_seed = 'on';"; cat src/engine/tests/fixtures/seed_incidents.sql) | \
    sudo docker compose --env-file .env -f deploy/vm1-monitoring/compose.yaml exec -T postgres \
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
  sudo docker compose --env-file .env -f deploy/vm1-monitoring/compose.yaml exec -T postgres \
    sh -c 'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"' \
    < src/engine/tests/fixtures/unseed_incidents.sql
  ```

  Nhớ dọn trước khi đo KPI thật, vì các ô thống kê đếm cả dữ liệu mẫu. Nếu đã
  nạp seed khi webhook còn chạy bản cũ (trước DSH-12b), Engine cũ có thể đã
  coi episode mẫu là đang firing và gửi thẻ. Sau khi dọn, các sự cố do nó tạo
  sẽ tự đóng.

## 7. Chạy bộ kiểm thử tự động trong mã nguồn

```bash
python3 -m unittest discover -s tests -v
python3 -m unittest discover -s src/engine/tests -v
python3 -m unittest discover -s deploy/ec2-cloud/tests -v
python3 -m unittest discover -s deploy/dc-sim/tests -v
```

Các truy vấn SQL của dashboard Sự cố chạy thật trên PostgreSQL khi có
`MONI_TEST_PG_DSN` (CI luôn bật, dùng `postgres:16-alpine`); không có biến này
thì nhóm test đó được bỏ qua. Chạy ở máy có PostgreSQL và `psql`:

```bash
MONI_TEST_PG_DSN=postgresql://<user>:<pass>@localhost:5432/<db> python3 -m unittest tests.test_dashboard -v
```

Test tạo một schema tạm, nạp `schema_pg.sql` và dữ liệu mẫu, rồi xóa schema khi xong.
