# Kiến trúc và luồng dữ liệu

> Tài liệu phản ánh kiến trúc hiện hành trên 3 máy (`VM1` Lõi giám sát, `VM2` On-Prem Workload, `AWS EC2` Cloud + Deadman) cùng nhánh mô phỏng Data Center (`--profile sim`): việc gì **Prometheus**, **Alertmanager** hoặc **Grafana** đã làm tốt thì giao cho công cụ chuẩn; **Correlation & Blast Radius Engine** (`src/engine`) đảm nhận suy luận đồ thị nhân quả DAG, watermark theo nhánh sự cố, bảng lịch sử `incidents` trong PostgreSQL 16 và thẻ Telegram tự cập nhật tại chỗ (`editMessageText`). Đặc tả toán học chi tiết nằm ở [designs/correlation-design-v12.md](designs/correlation-design-v12.md) và các quyết định thiết kế nằm ở [architecture-decision.md](architecture-decision.md).

## Ba câu hỏi cốt lõi

1. **Metric đi đâu?**
   - Trên **`VM2` (On-Prem):** `node-exporter`, `cadvisor`, `postgres-exporter`, `items-api` (`/metrics` cổng `9797`), chỉ số sao lưu `pg-backup` (qua textfile collector) cùng 4 probe HTTP/ICMP qua `blackbox` (`:8080/health`, `:8080/app/api/items`, `:9898/livez`, `:9898/readyz`).
   - Trên **`AWS EC2` (Cloud):** `node-exporter` và `items-api` (`memory` mode) kéo qua hầm Tailscale (`path="tailscale"`), đối chứng độc lập với probe HTTPS công cộng qua `Caddy` (`path="public"`) và chỉ số `AWS CloudWatch` (`path="public_api"`, `--profile cloudwatch`).
   - Toàn bộ chuỗi số liệu (kèm tự giám sát `VM1` và nhánh `dc-sim` khi bật `--profile sim`) được **Prometheus** trên `VM1` chủ động kéo về (`pull`) mỗi `15s` và lưu vào **TSDB cục bộ (`60d / 5GB`)**.
2. **Cảnh báo đi qua những chặng nào?**
   - **Luồng chính:** `Prometheus (rules)` → `Alertmanager` (vận chuyển thuần, `group_by: ['...']`, `group_wait: 0s`, không `inhibit_rules`) → `POST /alerts` vào **Engine (`src/engine`)** → suy luận gốc + vùng ảnh hưởng 4 mức trên DAG, lưu vào **PostgreSQL 16** và gửi/sửa thẻ sự cố trên **Telegram** (`sendMessage` / `editMessageText`).
   - **Nhánh dự phòng 1 — Tự giám sát & Fail-Open (`CLN-02`):** Khi Engine ngừng được thu thập (`up{job="webhook"} != 1`) hoặc mất kết nối PostgreSQL (`moni_engine_ready != 1`), các rule `EngineDown`, `EngineLagging` và `EngineFailOpenRelay` đi vòng qua route `telegram-direct` của Alertmanager thẳng ra Telegram (gom 1 tin/phút).
   - **Nhánh dự phòng 2 — Công tắc người chết ngoài miền lỗi (`CLN-03`):** Rule `Watchdog` luôn firing được Alertmanager gửi song song (`continue: true`) tới `src/agents/deadman.py` trên **AWS EC2** (`POST /ping` qua Caddy HTTPS kèm Bearer token) rồi mới vào Engine; quá 3 phút mất nhịp thì EC2 thăm dò ngược `VM2` qua Tailscale để phân biệt *"Chỉ riêng VM1 im lặng"* hay *"Cả phòng lab On-Prem im lặng"* và bắn Telegram.
3. **Lịch sử nằm ở đâu?**
   - **Lịch sử sự cố đã tương quan** (`incidents`, `incident_episodes`, `dag_snapshots`, `notifications`) và lịch sử các đợt cảnh báo (`episodes`, `events`) nằm trong **PostgreSQL 16** trên `VM1`, hiển thị và xuất CSV (`Inspect → Data`) trực tiếp trên dashboard **`02 · Sự cố gốc & Vùng ảnh hưởng`** (`/d/moni-incidents/`).
   - **Lịch sử chuỗi số liệu và cảnh báo thô** (`ALERTS`, `ALERTS_FOR_STATE`) nằm trong **TSDB của Prometheus**, tra cứu trên bộ 7 dashboard Grafana (`01` → `07`).

---

## Sơ đồ luồng tổng thể (Metric → Cảnh báo → Lịch sử sự kiện)

```mermaid
flowchart LR
  operator["Người trực vận hành"]
  telegram["Telegram Group Chat"]

  subgraph vm2["Miền 2 — VM2 On-Prem Workload"]
    onprem["Nginx -> items-api -> PostgreSQL + pg-backup"]
    vm2exp["Node Exporter + cAdvisor + PG Exporter"]
    dcsim["Mô phỏng DC (--profile sim): dc-sim SNMP/Redfish"]
  end

  subgraph ec2["Miền 3 — AWS EC2 Cloud & Mắt ngoài"]
    caddy["Caddy HTTPS -> items-api (memory) + Node Exporter"]
    cw["AWS CloudWatch API (--profile cloudwatch)"]
    deadman["src/agents/deadman.py (systemd :9097)"]
  end

  subgraph vm1["Miền 1 — VM1 Monitoring (Docker Compose)"]
    inv["inventory.yml -> src/tools/render_targets.py"]
    tgen["src/agents/traffic_gen.py (Nhịp ngày/đêm)"]
    collectors["Blackbox + SNMP/Redfish (--profile sim)"]
    prometheus["Prometheus v3.5.0 (TSDB 60d/5GB & Rules)"]
    alertmanager["Alertmanager v0.28.1 (Pure Transport)"]
    engine["Correlation & Blast Radius Engine (src/engine)"]
    postgres[("PostgreSQL 16 (incidents, episodes, events)")]
    grafana["Grafana 12.3 (7 Dashboards 01..07 & CSV)"]
  end

  inv -->|"file_sd JSON, expected.rules.yml"| prometheus
  inv -->|".runtime/dag.json"| engine
  tgen -->|"HTTP/HTTPS GET+POST"| onprem
  tgen -->|"HTTPS GET+POST"| caddy

  prometheus -->|"Pull metrics LAN 15s"| vm2exp
  prometheus -->|"Pull qua Tailscale VPN"| caddy
  prometheus -.->|"Pull CloudWatch"| cw
  prometheus -->|"Probe HTTP/ICMP & SNMP"| collectors
  collectors -->|"LAN :8080 & :9898"| onprem
  collectors -->|"VPN ICMP & Public HTTPS"| caddy
  collectors -.->|"SNMP / Redfish (--profile sim)"| dcsim

  prometheus -->|"Alerts + Watchdog"| alertmanager
  alertmanager -->|"POST /alerts (luồng chính)"| engine
  engine -->|"Ghi nguyên tử sự cố & thẻ"| postgres
  engine -->|"sendMessage & editMessageText"| telegram

  alertmanager -.->|"EngineDown / EngineLagging / EngineFailOpenRelay"| telegram
  alertmanager -.->|"Watchdog POST /ping (continue: true)"| deadman
  deadman -.->|"Thăm dò ngược VM2 qua VPN"| onprem
  deadman -.->|"Mất nhịp > 3m -> Báo động"| telegram

  grafana -->|"PromQL"| prometheus
  grafana -->|"SQL"| postgres
  operator -->|"Xem 7 Dashboards & xuất CSV"| grafana
  telegram -->|"1 thẻ / sự cố tự cập nhật"| operator
```

---

## Phân định trách nhiệm: Công cụ có sẵn vs. Phần tự phát triển

| Việc | Công cụ |
|---|---|
| Thu thập, đánh giá ngưỡng tĩnh / SLO / z-score, `keep_firing_for`, `EngineFailOpenRelay` | Prometheus (`v3.5.0`) |
| Vận chuyển tức thời (`group_wait: 0s`), silence bảo trì, tách nhánh `Watchdog` & Fail-Open | Alertmanager (`v0.28.1`) |
| Hiển thị 7 bảng (`01` Tổng quan, `02` Sự cố, `03` Cloud & Hybrid, `04` Dịch vụ, `05` Máy chủ, `06` Container, `07` DC) & xuất CSV | Grafana (`12.3.0`) |
| Biên dịch DAG (`dag_version`), suy luận gốc `but-for`, vùng ảnh hưởng 4 mức (`IMPACTED` / `DEGRADED` / `AT_RISK` / `UNKNOWN`), Watermark theo nhánh & thẻ Telegram sửa tại chỗ | Engine (`src/engine`) |

### Vì sao không dùng tính năng có sẵn cho 4 phần giữ lại trong Engine

| Thành phần giữ trong Engine | Tính năng sẵn có gần nhất | Vì sao tính năng sẵn có không đáp ứng được |
|---|---|---|
| **1. Đồ thị phụ thuộc DAG & suy luận nhân quả (`core/dag.py`, `core/correlator.py`)** | `inhibit_rules` của Alertmanager | `inhibit_rules` chỉ khớp cặp nhãn phẳng một–một: không mô hình hóa được cổng dự phòng nguồn kép `K_OF_N(k)` (`1-of-2` UPS/PDU để phân biệt `DEGRADED` với `IMPACTED`), không tách được **cạnh vận hành** khỏi **cạnh quan sát** (`observed_via: vpn-tunnel` chỉ mù đường `tailscale` thành `UNKNOWN`, giữ nguyên đường `public`/`public_api` là `DOWN` nếu EC2 sập thật), và không thu hồi/gộp lại được tin triệu chứng đã bắn đi trước tin gốc. |
| **2. Watermark theo nhánh sự cố (`core/watermark.py`)** | `group_wait` / `group_interval` của Alertmanager | `group_wait` cố định bắt mọi cảnh báo chờ như nhau; Watermark của Engine gửi thẻ đầu tiên ngay (`0s`), chỉ chờ độ trễ của các nguồn nằm trên nhánh tổ tiên liên quan $\mathcal{S}(I)$ để cho phép dời gốc khi tin tầng dưới đến trễ, rồi tự chốt sổ (có trần an toàn `10m` `stabilized_by_timeout`). |
| **3. Bảng `incidents` & `incident_episodes` (`sql/schema_pg.sql`, `storage/store.py`)** | API trạng thái của Alertmanager & chuỗi `ALERTS` của Prometheus | Alertmanager không lưu lịch sử sau khi cảnh báo resolve; chuỗi `ALERTS` của Prometheus chỉ lưu series thô rời rạc, không có thực thể "sự cố gốc", quan hệ `root`/`symptom`, `dag_version` hay `blast_radius_json` để truy vấn SQL và đo tỷ lệ gom cảnh báo trên Grafana. |
| **4. Thẻ Telegram tự sửa tại chỗ (`delivery/notifier.py`)** | Receiver `telegram_configs` của Alertmanager | Alertmanager luôn tạo tin nhắn mới gây trôi tin. Engine lưu `message_id` + `last_sent_hash` vào bảng `notifications`, gửi ngoài `Engine._lock` có khóa chống gửi trùng `_inflight_new`, và gọi `editMessageText` cập nhật trên cùng một thẻ duy nhất tới khi `✅ RESOLVED` (kèm Token Bucket chống `HTTP 429`). |

---

## Ranh giới lab, cổng mạng và mô phỏng DC

- **Ứng dụng đối tượng tách biệt (`HuynhHa17/items-api`):** Nằm ở repository độc lập, không chứa mã hay thuật ngữ của Moni; giao tiếp qua hợp đồng chuẩn `:9898` (`/livez`, `/readyz`, `/api/items`), `:9797` (`/metrics`) và `:9999` (`/admin/fault` có Bearer token, không bao giờ proxy ra Internet). Không có failover tự động hay sao chép dữ liệu giữa `VM2` và `EC2`.
- **Luồng mặc định (không mô phỏng):** `deploy/inventories/inventory.example.yml` chỉ giám sát dịch vụ và máy chủ thật (`VM2` + `EC2`). `dc-sim`, `snmp-exporter` và `redfish-exporter` nằm trong `profiles: ["sim"]`; khi bật cùng `deploy/inventories/inventory.sim.example.yml`, mọi node DC mang cờ `simulated: true` và hiện hậu tố `(mô phỏng)`.
- **Cổng mạng:**
  - Trên `VM1`: Grafana `3000`, Prometheus `9090`, Alertmanager `127.0.0.1:9093`. `postgres`, `webhook`, `node-exporter`, `traffic-gen` không mở cổng ra ngoài host.
  - Trên `VM2`: Nginx `8080` (proxy `/app/` vào `items-api`), Node Exporter `9100`, cAdvisor `8081`; các cổng `9898`, `9797`, `9187` chỉ bind vào `WORKLOAD_APP_BIND_IP` (mạng LAN lab), cổng `9999` chỉ bind `127.0.0.1`.
  - Trên `EC2`: Caddy mở `80/443` (chỉ proxy `/ping` vào `deadman` `127.0.0.1:9097` và `/livez`, `/readyz`, `/api/*` vào `items-api` `127.0.0.1:9898`); metric `9797` và `9100` chỉ đi qua giao diện Tailscale.
- **Filesystem thử nghiệm an toàn:** `deploy/vm2-workload/chaos/disktest.sh` tạo phân vùng loopback `256 MiB` riêng tại `/mnt/moni-disktest`, tuyệt đối không làm đầy phân vùng gốc `/`.
