# Kiến trúc và luồng dữ liệu

> Tài liệu phản ánh kiến trúc hiện hành sau đợt tinh gọn **CLN-01 → CLN-07 (ADR-06, 09/12/2026)**: việc gì **Prometheus**, **Alertmanager** hoặc **Grafana** đã làm tốt thì trả về cho chúng; **Correlation & Blast Radius Engine** chỉ giữ phần suy luận đồ thị nhân quả, watermark theo nhánh sự cố, bảng `incidents` và thẻ Telegram tự cập nhật tại chỗ. Đặc tả toán học chi tiết của thuật toán tương quan nằm ở [designs/correlation-design-v12.md](designs/correlation-design-v12.md) và các quyết định thiết kế nằm ở [architecture-decision.md](architecture-decision.md).

## Ba câu hỏi cốt lõi

1. **Metric đi đâu?** Các exporter trên `VM2` (`node-exporter`, `cadvisor`, `podinfo`, cùng probe HTTP/ICMP qua `blackbox`), nhánh Cloud (qua đường hầm `vpn-tunnel`), tự giám sát `VM1` và nhánh mô phỏng DC (`dc-sim`, chỉ bật khi chạy `--profile sim`) đều được **Prometheus** trên `VM1` chủ động kéo về (`pull`) và lưu vào **TSDB cục bộ (`60d / 5GB`)**, nơi các recording rule và alerting rule đánh giá mỗi `15s`.
2. **Cảnh báo đi qua những chặng nào?**
   - **Luồng chính:** `Prometheus (rules)` → `Alertmanager` (vận chuyển thuần, `group_by: ['...']`, `group_wait: 0s`, không `inhibit_rules`) → `POST /alerts` vào **Engine (`monitoring/webhook`)** → suy luận gốc + vùng ảnh hưởng 4 mức trên DAG, lưu vào **PostgreSQL 16** và gửi/sửa thẻ sự cố trên **Telegram** (`sendMessage` / `editMessageText`).
   - **Nhánh dự phòng 1 — Tự giám sát & Fail-Open (`CLN-02`):** Khi Engine ngừng được thu thập (`up{job="webhook"} != 1`), các rule `EngineDown`, `EngineLagging` và `EngineFailOpenRelay` (chuyển tiếp mọi cảnh báo đang firing trên chuỗi `ALERTS`) đi vòng qua route `telegram-direct` của Alertmanager thẳng ra Telegram (gom 1 tin/phút).
   - **Nhánh dự phòng 2 — Công tắc người chết ngoài miền lỗi (`CLN-03`):** Rule `Watchdog` luôn firing được Alertmanager gửi song song (`continue: true`) tới tiến trình `deadman/deadman.py` trên **EC2** (`POST /ping` có Bearer token) rồi mới vào Engine; quá 3 phút mất nhịp thì EC2 bắn cảnh báo Telegram *"Lõi giám sát im lặng"*.
3. **Lịch sử nằm ở đâu?**
   - **Lịch sử sự cố đã tương quan** (`incidents`, `incident_episodes`, `dag_snapshots`, `notifications`) và lịch sử các đợt cảnh báo (`episodes`, `events`) nằm trong **PostgreSQL 16** trên `VM1`, hiển thị và xuất CSV (`Inspect → Data`) trực tiếp trên dashboard Grafana **Sự cố gốc và vùng ảnh hưởng** (`/d/moni-incidents/`, `CLN-05`).
   - **Lịch sử chuỗi số liệu và cảnh báo thô** (`ALERTS`, `ALERTS_FOR_STATE`) nằm trong **TSDB của Prometheus**, tra cứu trên các dashboard Grafana Tổng quan, Host, Container và Service.

---

## Sơ đồ luồng tổng thể (Metric → Cảnh báo → Lịch sử sự kiện)

```mermaid
flowchart LR
  operator["Người trực vận hành"]
  telegram["Telegram Group Chat"]

  subgraph vm2["Miền 2 — VM2 Workload & Cloud"]
    exporters["Exporters thật: Node, cAdvisor, Podinfo, Nginx"]
    cloud["Node Cloud qua vpn-tunnel"]
    dcsim["Mô phỏng DC (--profile sim): dc-sim SNMP/Redfish"]
  end

  subgraph vm1["Miền 1 — VM1 Monitoring (Docker Compose)"]
    inv["inventory.yml -> scripts/render_targets.py"]
    collectors["Blackbox + SNMP Exporter + Redfish (--profile sim)"]
    prometheus["Prometheus v3.5.0 (TSDB 60d/5GB & Rules)"]
    alertmanager["Alertmanager v0.28.1 (Pure Transport)"]
    engine["Correlation & Blast Radius Engine (webhook)"]
    postgres[("PostgreSQL 16 (incidents, episodes, events)")]
    grafana["Grafana 12.3 (Dashboards & CSV Inspect -> Data)"]
  end

  subgraph ec2["Miền 3 — EC2 Ngoài miền lỗi"]
    deadman["deadman/deadman.py (systemd)"]
  end

  inv -->|"file_sd JSON, expected.rules.yml, dag.json"| prometheus
  inv -->|".runtime/dag.json"| engine

  prometheus -->|"Pull metrics 15s"| exporters
  prometheus -->|"Pull qua VPN"| cloud
  prometheus -->|"Probe HTTP/ICMP & SNMP"| collectors
  collectors -->|"HTTP / ICMP"| exporters
  collectors -.->|"SNMP / Redfish (--profile sim)"| dcsim

  prometheus -->|"Alerts + Watchdog"| alertmanager
  alertmanager -->|"POST /alerts (luồng chính)"| engine
  engine -->|"Ghi nguyên tử sự cố & thẻ"| postgres
  engine -->|"sendMessage & editMessageText"| telegram

  alertmanager -.->|"EngineDown / EngineLagging / EngineFailOpenRelay (telegram-direct)"| telegram
  alertmanager -.->|"Watchdog POST /ping (continue: true)"| deadman
  deadman -.->|"Mất nhịp > 3m -> Báo động"| telegram

  grafana -->|"PromQL (metrics & ALERTS)"| prometheus
  grafana -->|"SQL (incidents & blast_radius_json)"| postgres
  operator -->|"Xem dashboard & xuất CSV"| grafana
  telegram -->|"Thẻ sự cố tự cập nhật"| operator
```

Mũi tên nét liền là luồng thu thập – tương quan – lưu trữ chính; mũi tên nét đứt (`-.->`) là hai nhánh dự phòng tự giám sát (`telegram-direct`, `deadman` trên EC2) và nhánh mô phỏng DC tùy chọn (`--profile sim`). Với metric và probe, chiều mũi tên từ Prometheus ra exporter biểu diễn chiều gửi HTTP/SNMP request (`pull`).

---

## Phân định trách nhiệm: Công cụ có sẵn vs. Phần tự phát triển

### Bảng "Ai làm gì"

| Việc | Công cụ |
|---|---|
| Phát hiện | Prometheus |
| Vận chuyển, silence, Fail-Open | Alertmanager |
| Hiển thị, lịch sử | Grafana |
| Suy luận gốc / phạm vi ảnh hưởng / UNKNOWN / AT_RISK | Engine |

Chi tiết ranh giới sau khi dọn trùng lặp (`CLN-01 → CLN-06`):

- **Prometheus (`v3.5.0`):** Thu thập metric, kiểm tra ngưỡng tĩnh / SLO burn rate / bất thường z-score, chống nhấp nháy ngay tại nguồn bằng `keep_firing_for` (`CLN-01`), gắn số giây dự phòng vào annotation `ttl_seconds` của các rule `moni_state: buffering` (`CLN-04`), và phát `EngineFailOpenRelay` từ chuỗi `ALERTS` khi `up{job="webhook"} != 1` (`CLN-02`).
- **Alertmanager (`v0.28.1`):** Vận chuyển cảnh báo tức thời (`group_wait: 0s`), quản lý `silences` bảo trì, gửi lặp định kỳ (`repeat_interval: 5m`), tách đôi nhịp `Watchdog` sang `deadman` trên EC2 (`CLN-03`), và định tuyến nhánh dự phòng `EngineDown` / `EngineLagging` / `EngineFailOpenRelay` qua `telegram-direct` gom theo phút (`CLN-02`).
- **Grafana (`12.3.0`):** Hiển thị toàn bộ metric theo tầng (Tổng quan, Host, Container, Service) từ Prometheus và bảng lịch sử sự cố / vùng ảnh hưởng / cảnh báo thành phần từ PostgreSQL trên dashboard **Sự cố gốc và vùng ảnh hưởng** (`/d/moni-incidents/`), hỗ trợ xuất CSV qua *Inspect → Data* thay cho CLI riêng (`CLN-05`).
- **Engine (`monitoring/webhook`, ~3.540 dòng Python):** Biên dịch và nạp DAG (`dag_version`), suy luận nhân quả 3 giá trị và vùng ảnh hưởng 4 mức (`IMPACTED`, `DEGRADED`, `AT_RISK` kèm TTL đếm lùi, `UNKNOWN`), giữ watermark theo nhánh sự cố, ghi bảng `incidents` trong PostgreSQL và duy trì một thẻ Telegram tự sửa tại chỗ cho mỗi sự cố gốc.

### Bảng "Vì sao không dùng tính năng có sẵn" cho từng phần Engine còn giữ

| Thành phần giữ trong Engine | Tính năng sẵn có gần nhất | Vì sao tính năng sẵn có không đáp ứng được |
|---|---|---|
| **1. Đồ thị phụ thuộc DAG & suy luận nhân quả (`core/dag.py`, `core/correlator.py`)** | `inhibit_rules` của Alertmanager | `inhibit_rules` chỉ khớp cặp nhãn phẳng một–một: không mô hình hóa được cổng dự phòng nguồn kép `K_OF_N(k)` (`1-of-2` UPS/PDU để phân biệt `DEGRADED` với `IMPACTED`), không tách được **cạnh vận hành** khỏi **cạnh quan sát** (`observed_via: vpn-tunnel` phải ra `UNKNOWN` thay vì báo giả `DOWN`), không quy thuộc đa gốc đồng thời bằng phép thử phản thực tế `but-for`, và nếu triệu chứng nổ trước cảnh báo gốc thì `inhibit_rules` không thu hồi hay gộp lại được tin đã gửi. |
| **2. Watermark theo nhánh sự cố (`core/watermark.py`)** | `group_wait` / `group_interval` của Alertmanager | Không công cụ nào có watermark thời gian sự kiện theo tô-pô. `group_wait` cố định bắt mọi cảnh báo chờ như nhau; còn Watermark của Engine gửi thẻ đầu tiên ngay (`0s`), chỉ chờ độ trễ của các nguồn thực sự nằm trên nhánh tổ tiên liên quan $\mathcal{S}(I)$ (Prometheus `30s`, SNMP/Redfish `90s`) để cho phép dời gốc khi tin tầng dưới đến trễ, rồi tự chốt sổ (có trần an toàn `10m` `stabilized_by_timeout`). |
| **3. Bảng `incidents` & `incident_episodes` (`sql/schema_pg.sql`, `storage/store.py`)** | API trạng thái của Alertmanager & chuỗi `ALERTS` của Prometheus | Alertmanager **không lưu lịch sử** sau khi cảnh báo resolve; chuỗi `ALERTS` của Prometheus chỉ lưu từng series cảnh báo thô rời rạc, không có thực thể "sự cố gốc", quan hệ nhiều–nhiều `root`/`symptom`, mã phiên bản đồ thị `dag_version` hay cấu trúc `blast_radius_json` để truy vấn SQL và đo tỷ lệ gom cảnh báo trên Grafana. |
| **4. Thẻ Telegram tự sửa tại chỗ (`delivery/notifier.py`)** | Receiver `telegram_configs` của Alertmanager | Alertmanager chỉ gọi `sendMessage` tạo tin nhắn mới mỗi lần nhóm cảnh báo thay đổi hoặc khôi phục, gây trôi tin trong nhóm trực. Engine lưu `message_id` + `last_sent_hash` vào bảng `notifications` và gọi `editMessageText` cập nhật trên cùng một thẻ duy nhất từ lúc mở, dời gốc, cập nhật TTL, chốt watermark cho tới khi `✅ RESOLVED` (kèm Token Bucket và gộp sửa `3–5s` chống `HTTP 429`). |

---

## Lý do phân tách miền lỗi (VM1, VM2 và EC2)

- **Lõi giám sát (`VM1`) không chung miền lỗi với workload (`VM2`, nhánh Cloud):** Nếu đặt Prometheus, Alertmanager và Engine chung máy với ứng dụng, một sự cố làm cạn CPU, đầy đĩa, OOM hoặc đứt mạng trên máy workload sẽ kéo sập luôn hệ thống phát cảnh báo đúng lúc cần nó nhất.
- **Grafana đặt chung trên `VM1`:** Grafana **không nằm trên đường phát cảnh báo** (chỉ thực hiện truy vấn đọc vào Prometheus và PostgreSQL khi người vận hành mở trình duyệt xem đồ thị hoặc xuất CSV). Tách Grafana sang một VM riêng chỉ tiêu tốn thêm RAM/CPU của phòng lab mà không làm tăng độ tin cậy của luồng báo động.
- **`EC2` (`deadman/deadman.py`) là mắt ngoài độc lập:** `VM1` không thể tự gửi thông báo khi chính `VM1`, máy vật lý chứa lab, nguồn điện hoặc đường mạng phòng lab bị sập hoàn toàn. Tiến trình `deadman` nhỏ gọn trên EC2 nằm ở miền lỗi vật lý và mạng độc lập: chỉ nhận `POST /ping` từ `Watchdog` của Alertmanager và bắn Telegram ngay khi `VM1` im lặng quá 3 phút (`CLN-03`).

---

## Ranh giới lab, cổng mạng và mô phỏng DC

- **Luồng mặc định (không mô phỏng):** `docker compose up -d` trên `VM1` và `VM2` cùng `inventory.example.yml` chỉ khởi chạy các dịch vụ và exporter thật (`VM2`, các container dịch vụ và nhánh Cloud). `dc-sim` và `redfish-exporter` nằm trong `profiles: ["sim"]` nên không chạy mặc định và không sinh mục tiêu giả (`CLN-06`). Khi cần diễn tập chuỗi nguồn DC (`mains → ups → pdu → dc01-srv01`), bật `--profile sim` cùng `inventory.sim.example.yml`; mọi node mô phỏng mang cờ `simulated: true` và hiện hậu tố `(mô phỏng)` trên thẻ Telegram.
- **Inventory & Secret tách biệt:** `inventory.yml`, `.env` và các file token của Alertmanager đều nằm trong `.gitignore`. `scripts/render_targets.py` biên dịch nguyên tử `file_sd` JSON, `expected.rules.yml` và `.runtime/dag.json` (kiểm tra chu trình bằng thuật toán Kahn và đóng dấu `dag_version`).
- **Cổng mạng:**
  - Trên `VM1`: Grafana `3000`, Prometheus `9090`, Alertmanager `127.0.0.1:9093` (chỉ nội bộ `VM1`). `postgres`, `webhook` và `node-exporter` của `VM1` **không publish cổng** ra ngoài host.
  - Trên `VM2`: Nginx HTTP `8080` (proxy vào `podinfo` tại `/app/`), Node Exporter `9100`, cAdvisor `8081`, metrics `podinfo` `9797`.
- **Filesystem thử nghiệm an toàn:** `workload/scripts/disktest.sh` tạo phân vùng loopback 256 MiB riêng tại `/mnt/moni-disktest`, kiểm tra mount hợp lệ trước khi ghi để không bao giờ làm đầy phân vùng gốc `/`.

## Nguyên tắc diễn giải tín hiệu (`no-data ≠ healthy`)

| Quan sát | Kết luận có căn cứ |
|---|---|
| HTTP `probe_success = 0`, `up{job="http"} = 1`, `up{job="node"} = 1` | Endpoint HTTP lỗi từ góc nhìn `VM1`; tài nguyên host vẫn thu thập được |
| HTTP `probe_success = 1`, `up{job="node"} = 0` | Dịch vụ HTTP vẫn trả lời, nhưng mất quan sát tài nguyên host (`ExporterDown`) |
| `up{job="http"} = 0` hoặc target biến mất khỏi `file_sd` | Trạng thái endpoint là **`UNKNOWN`**, tuyệt đối không suy là khỏe |
| `VpnTunnelDown` firing trên đường hầm quan sát node Cloud | Node có `observed_via: vpn-tunnel` chuyển sang **`UNKNOWN`**, không bao giờ suy ra `DOWN` (`CLN-03`) |
| UPS chuyển sang chạy pin (`moni_state: buffering`) | Các node phụ thuộc còn đủ nguồn chuyển sang **`AT_RISK`** kèm `TTL` đếm lùi từ annotation `ttl_seconds` (`CLN-04`) |
| Alert hết firing do mất series metric khi Engine khởi động lại | `Reconciler` kiểm tra chéo `up == 1` trên Prometheus; không có dữ liệu sống thì chuyển sang `UNKNOWN`, không đóng sự cố |
