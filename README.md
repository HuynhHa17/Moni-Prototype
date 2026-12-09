<div align="center">
  <img src="docs/assets/hero.svg" alt="Moni-Prototype — Multi-Layer Infrastructure Observability" width="100%" />

  <br/><br/>

  <a href="https://github.com/HuynhHa17/Moni-Prototype/actions/workflows/ci.yml">
    <img src="https://github.com/HuynhHa17/Moni-Prototype/actions/workflows/ci.yml/badge.svg" alt="CI Verification" />
  </a>
  <img src="https://img.shields.io/badge/Prometheus-v3.5.0-0f172a?style=flat&labelColor=1e293b&color=e6522c" alt="Prometheus" />
  <img src="https://img.shields.io/badge/Grafana-12.3.0-0f172a?style=flat&labelColor=1e293b&color=f46800" alt="Grafana" />
  <img src="https://img.shields.io/badge/Alertmanager-v0.28.1-0f172a?style=flat&labelColor=1e293b&color=9333ea" alt="Alertmanager" />
  <img src="https://img.shields.io/badge/PostgreSQL-16--alpine-0f172a?style=flat&labelColor=1e293b&color=0284c7" alt="PostgreSQL" />
  <img src="https://img.shields.io/badge/Python-3.12-0f172a?style=flat&labelColor=1e293b&color=10b981" alt="Python" />

  <p>
    <a href="#live-demo">Live Demo</a> &nbsp;·&nbsp;
    <a href="#chiến-lược-cảnh-báo-nhiều-tầng">Cảnh báo nhiều tầng</a> &nbsp;·&nbsp;
    <a href="#triển-khai-nhanh">Triển khai nhanh</a> &nbsp;·&nbsp;
    <a href="#kịch-bản-kiểm-thử-sự-cố">Kịch bản lỗi</a>
  </p>
</div>

---

**Moni-Prototype** là nền tảng giám sát hạ tầng đa lớp (máy chủ Linux, container, Cloud AWS EC2 và trung tâm dữ liệu mô phỏng) kết hợp tương quan sự cố chuẩn SRE, xây dựng theo đề tài **`N4.7 – Xây dựng hệ thống giám sát máy chủ, Cloud và trung tâm dữ liệu`**.  
Hệ thống tách bạch hoàn toàn mặt phẳng giám sát (`VM1`) khỏi đối tượng được theo dõi (`VM2` On-Prem, `AWS EC2` Cloud, `DC mô phỏng`), áp dụng nghiêm nguyên tắc **`no-data ≠ healthy`** trên mọi biểu thức PromQL và bộ **7 Dashboard Grafana (`01` → `07`)**, lưu vòng đời sự cố nguyên tử vào **PostgreSQL 16**, và tự động kiểm chứng qua GitHub Actions CI (`unittest`, `promtool`, `amtool`, `docker compose config`, kiểm tra đường dẫn & rò rỉ dữ liệu).

> **Đối chiếu đề bài `N4.7`:** Xem bảng ánh xạ đầy đủ mục tiêu, công nghệ gợi ý vs. thành phần nhóm tự phát triển (kèm lý do kỹ thuật) và nguồn dữ liệu thực nghiệm + **NAB** tại **[docs/n47-alignment.md](docs/n47-alignment.md)**.

---

## Live Demo

<div align="center">
  <img src="docs/assets/live-preview.svg" alt="Grafana Host Overview v6 và luồng lịch sử sự cố PostgreSQL 16" width="100%" />
</div>

### Điểm truy cập dịch vụ (Lab Runtime)

| Thành phần | Địa chỉ mặc định | Phạm vi truy cập | Vai trò |
| :--- | :--- | :--- | :--- |
| **Grafana** | `http://<VM1_IP>:3000` | Mạng lab *(HTTPS tại SEC-01)* | Dashboards Tổng quan/Host/Container/Service & **Sự cố gốc và vùng ảnh hưởng** (xuất CSV `Inspect → Data`) |
| **Prometheus** | `http://<VM1_IP>:9090` | Mạng lab / `127.0.0.1` | Scrape 15s, `file_sd` targets, recording/alert rules (`keep_firing_for`, `ttl_seconds`, `EngineFailOpenRelay`), TSDB `60d / 5GB` |
| **Alertmanager** | `http://127.0.0.1:9093` | Chỉ nội bộ `VM1` | Pure-Transport (`group_wait: 0s`), silence, định tuyến `Watchdog → deadman` và bypass `telegram-direct` |
| **Correlation Engine** | `http://webhook:8080` | Nội bộ Docker `VM1` | `POST /alerts`, `GET /health`, `GET /metrics`; suy luận DAG, watermark & thẻ Telegram `editMessageText` |
| **PostgreSQL 16** | `postgres:5432` | Nội bộ Docker `VM1` | Lưu nguyên tử `incidents`, `incident_episodes`, `dag_snapshots`, `notifications`, `episodes`, `events` |
| **Workload Probe** | `http://<VM2_IP>:8080/health` | Mạng lab | Endpoint kiểm tra tính sẵn sàng từ Blackbox Exporter |

---

## Chiến lược cảnh báo nhiều tầng

Kiến trúc chi tiết, phân vai công cụ và lý do phân tách miền lỗi nằm ở [docs/architecture.md](docs/architecture.md), quyết định kiến trúc tại [docs/architecture-decision.md](docs/architecture-decision.md) và đặc tả thuật toán tương quan tại [docs/designs/correlation-design-v12.md](docs/designs/correlation-design-v12.md).

Toàn bộ rule đều đi kèm kiểm thử `promtool test rules` và hướng dẫn xử lý tương ứng tại [docs/alerts.md](docs/alerts.md):

| Tầng | Phạm vi | Danh sách Rule (Đã chạy & Kế hoạch) |
| :--- | :--- | :--- |
| **1. Lỗi cứng & Ngưỡng tĩnh** | Sự cố tức thời / bão hòa tài nguyên | `ServiceHttpDown` (`critical`), `HostDown`, `HostHighCpu`, `HostHighMemory`, `FilesystemAlmostFull`, `FilesystemInodesAlmostFull` |
| **2. Mất dữ liệu & Self-Health** | Ngăn lỗi chết trong im lặng | `ExporterDown`, `ProbeScrapeFailed`, `TargetMissing` *(khớp theo `job, host, target_id`)*, `PrometheusConfigReloadFailed`, `PrometheusRuleEvaluationFailures`, `AlertmanagerNotificationFailed`, `PrometheusTSDBNearCap` |
| **3. Triệu chứng dịch vụ (M2b)** | Chất lượng trải nghiệm người dùng | `ServiceSloFastBurn` & `ServiceSloSlowBurn` (đa cửa sổ + low-traffic guard), `ContainerDown`, `ContainerHighMemory` |
| **4. Bất thường thống kê (ANM-01)** | Lệch khỏi mức nền của chính tín hiệu, trước khi chạm ngưỡng | `CpuUsageAnomaly`, `HttpTrafficAnomaly`, `HttpLatencyAnomaly` (z-score 5m so với nền 6h) |
| **5. Cloud & công tắc người chết (CLN-03)** | Đứt hầm VPN làm node Cloud thành `UNKNOWN`; báo khi chính `VM1` im lặng | `VpnTunnelDown` + `Watchdog` → `src/agents/deadman.py` trên EC2 |

---

## Cấu trúc thư mục

```text
Moni-Prototype/
├── deploy/                      # Cấu hình hạ tầng & script vận hành, chia theo từng máy
│   ├── vm1-monitoring/          # [Miền 1 — VM1] compose.yaml, prometheus/, alertmanager/, grafana/, blackbox/
│   ├── vm2-workload/            # [Miền 2 — VM2] compose.yaml, nginx/, backup/, chaos/ (cpu-load, disktest, mem-load)
│   ├── ec2-cloud/               # [Miền 3 — EC2] compose.yaml, Caddyfile, cloudwatch-exporter.yml, deadman.service
│   ├── dc-sim/                  # [Mô phỏng] compose.yaml (--profile sim), snmp/snmp.yml, state/
│   └── inventories/             # deploy/inventories/inventory.example.yml, deploy/inventories/inventory.sim.example.yml
├── src/                         # Toàn bộ mã nguồn Python, tách biệt theo từng thành phần
│   ├── engine/                  # Correlation & Blast Radius Engine (app.py, engine.py, core/, storage/, delivery/, sql/, tests/)
│   ├── agents/                  # Các agent độc lập (stdlib): deadman.py, traffic_gen.py & tests/
│   ├── dcsim/                   # Bộ mô phỏng DC (SNMP/Redfish, simctl) + redfish_exporter.py & tests/ (MÔ PHỎNG)
│   └── tools/                   # Công cụ CLI: render_targets.py, eval_benchmark.py, backup_restore_bench.py, http_load.py
├── tests/                       # Kiểm thử cấp repo (alert rules, dashboards, render_targets, eval_benchmark, hygiene)
├── docs/                        # Tài liệu kiến trúc, ADR, alerts, setup, rollout-cutover, evaluation, n47-alignment
├── evidence/                    # Thư mục lưu CSV thực nghiệm & ảnh thẻ Telegram đã che thông tin nhạy cảm
├── bootstrap.sh                 # Công cụ kiểm tra preflight (CHANGE_ME, bind IP, secret) & dựng idempotent theo máy
├── demo.sh                      # Mặt phẳng điều khiển thống nhất: preflight, status, reset, --dry-run & 15 kịch bản lỗi
└── README.md
```

---

## Triển khai nhanh

### 1. Cấu hình trên `VM1` (Monitoring)

```bash
git clone https://github.com/HuynhHa17/Moni-Prototype.git
cd Moni-Prototype

cp .env.example .env
cp deploy/inventories/inventory.example.yml inventory.yml
```

Điền IP máy `VM2` và mật khẩu Grafana/PostgreSQL vào `.env` và `inventory.yml`, sau đó sinh danh sách target:

```bash
python3 src/tools/render_targets.py --inventory-file inventory.yml
```

*(Vẫn tương thích ngược với chế độ `.env`: `python3 src/tools/render_targets.py --env-file .env`.)*

### 2. Khởi chạy stack `VM2` (Workload) và `VM1` (Monitoring)

```bash
# Trên VM2 (Workload)
docker compose --env-file .env -f deploy/vm2-workload/compose.yaml up -d

# Trên VM1 (Monitoring)
docker compose --env-file .env -f deploy/vm1-monitoring/compose.yaml up -d
```

### 3. Kiểm tra sức khỏe & truy vấn lịch sử sự cố

```bash
# Kiểm tra sẵn sàng Webhook & kết nối PostgreSQL 16
docker compose --env-file .env -f deploy/vm1-monitoring/compose.yaml exec webhook \
  python -c "import urllib.request; print(urllib.request.urlopen('http://127.0.0.1:8080/health').read().decode())"
```

Tra cứu danh sách sự cố, vùng ảnh hưởng và cảnh báo thành phần bằng cách mở dashboard **Sự cố gốc và vùng ảnh hưởng** trên Grafana (`http://<VM1_IP>:3000/d/moni-incidents/`), xuất CSV bằng **Inspect → Data** (lịch sử từng alert lẻ cũng có trong chuỗi `ALERTS` của Prometheus).

---

## Kịch bản kiểm thử sự cố

<details>
<summary><strong>Sự cố dịch vụ HTTP — <code>ServiceHttpDown</code> (Critical · for: 1m)</strong></summary>

```bash
# Gây lỗi trên VM2
docker compose --env-file .env -f deploy/vm2-workload/compose.yaml stop nginx

# Khôi phục trên VM2
docker compose --env-file .env -f deploy/vm2-workload/compose.yaml start nginx
```
Xác minh `probe_success == 0` với `up{job="http"} == 1` → mở `episode` mới trong PostgreSQL và tự chuyển `resolved` kèm thời lượng khi bật lại.

</details>

<details>
<summary><strong>Tải CPU cao kéo dài — <code>HostHighCpu</code> (Warning · for: 3m)</strong></summary>

```bash
# Gây tải trên VM2 (worker = nproc, tự dừng sau 240 giây, ghi log ~/cpu-load.log)
bash deploy/vm2-workload/chaos/cpu-load.sh -d 240
```
Xác minh trung bình 2 phút vượt 85% liên tục 3 phút bắn `HostHighCpu`, đồng thời các gai tải ngắn 30 giây không gây báo giả.

</details>

<details>
<summary><strong>Đầy phân vùng cô lập — <code>FilesystemAlmostFull</code> (Warning · for: 2m)</strong></summary>

```bash
# Chạy trên phân vùng loopback 256 MiB riêng biệt tại VM2 (không chạm đĩa gốc /)
sudo bash deploy/vm2-workload/chaos/disktest.sh setup
sudo bash deploy/vm2-workload/chaos/disktest.sh fill 95

# Dọn sạch và xác minh tự động resolved
sudo bash deploy/vm2-workload/chaos/disktest.sh clean
```

</details>

<details>
<summary><strong>Bộ kiểm chứng tự động (Unit Tests · promtool · amtool)</strong></summary>

```bash
# Python unit tests (cấp repo + từng thành phần trong src/)
python3 -m unittest discover -s tests -v
python3 -m unittest discover -s src/engine/tests -v
python3 -m unittest discover -s src/agents/tests -v
python3 -m unittest discover -s src/dcsim/tests -v

# Kiểm thử cú pháp và kịch bản PromQL bằng promtool
docker run --rm --entrypoint sh \
  -v "$PWD/deploy/vm1-monitoring/prometheus:/etc/prometheus:ro" \
  prom/prometheus:v3.5.0 -c 'promtool test rules /etc/prometheus/tests/*.test.yml'

# Kiểm tra cú pháp cấu hình Alertmanager
docker run --rm --entrypoint amtool \
  -v "$PWD/deploy/vm1-monitoring/alertmanager:/etc/alertmanager:ro" \
  prom/alertmanager:v0.28.1 check-config /etc/alertmanager/alertmanager.yml
```

</details>
