<div align="center">
  <img src="docs/assets/hero.svg" alt="Moni-Prototype — Multi-Layer Hybrid Infrastructure Observability" width="100%" />

  <br/><br/>

  <a href="https://github.com/HuynhHa17/Moni-Prototype/actions/workflows/ci.yml">
    <img src="https://github.com/HuynhHa17/Moni-Prototype/actions/workflows/ci.yml/badge.svg" alt="CI Verification" />
  </a>
  <img src="https://img.shields.io/badge/Prometheus-v3.5.0-0f172a?style=flat&labelColor=1e293b&color=e6522c" alt="Prometheus" />
  <img src="https://img.shields.io/badge/Grafana-12.3.0-0f172a?style=flat&labelColor=1e293b&color=f46800" alt="Grafana" />
  <img src="https://img.shields.io/badge/Alertmanager-v0.28.1-0f172a?style=flat&labelColor=1e293b&color=9333ea" alt="Alertmanager" />
  <img src="https://img.shields.io/badge/PostgreSQL-16--alpine-0f172a?style=flat&labelColor=1e293b&color=0284c7" alt="PostgreSQL" />
  <img src="https://img.shields.io/badge/AWS_EC2-t4g.micro_arm64-0f172a?style=flat&labelColor=1e293b&color=f59e0b" alt="EC2 t4g.micro" />
  <img src="https://img.shields.io/badge/Python-3.12-0f172a?style=flat&labelColor=1e293b&color=10b981" alt="Python" />

  <p>
    <a href="#kiến-trúc-hybrid-shoe-shop">Kiến trúc Hybrid</a> &nbsp;·&nbsp;
    <a href="#chiến-lược-cảnh-báo-nhiều-tầng">Cảnh báo nhiều tầng</a> &nbsp;·&nbsp;
    <a href="#triển-khai-nhanh">Triển khai nhanh</a> &nbsp;·&nbsp;
    <a href="#bảng-kịch-bản-kiểm-thử--kết-quả-kỳ-vọng">Bảng kịch bản lỗi</a>
  </p>
</div>

---

**Moni-Prototype** là hệ thống giám sát hạ tầng đa lớp và tương quan sự cố trên đồ thị phụ thuộc có hướng (DAG), phát triển theo đề tài **`N4.7 – Xây dựng hệ thống giám sát máy chủ, Cloud và trung tâm dữ liệu`**.  
Hệ thống vận hành trên một kiến trúc **Hybrid Cloud–On-Prem có phụ thuộc dữ liệu thật**: **3 microservice của Shop giày** (`catalog-api`, `order-api`, `payment-mock`) chạy trên **AWS EC2 `t4g.micro` (`arm64`)** sau `Caddy` HTTPS công cộng, kết nối qua đường hầm **Tailscale WireGuard** về **PostgreSQL 16 trên `VM2` On-Prem**, và được giám sát độc lập từ **`VM1` Monitoring Core** cùng hai kênh heartbeat ngoài miền lỗi (`deadman` + `Healthchecks.io`).

> **Runbook xử lý cảnh báo:** Danh mục đầy đủ 46 cảnh báo (phân loại `type = service | collection | noise`) và quy trình xử lý từng loại nằm tại **[docs/alerts.md](docs/alerts.md)**.

---

## Kiến trúc Hybrid Shoe Shop

<div align="center">
  <img src="docs/assets/hybrid-topology.svg" alt="Sơ đồ kiến trúc Hybrid Shoe Shop và 5 kịch bản tương quan trên DAG" width="100%" />
</div>

### Phân vai 3 miền hạ tầng

| Miền / Máy | Thành phần vận hành | Bảo mật & Cô lập miền lỗi |
| :--- | :--- | :--- |
| **`VM1` — Lõi Giám sát (On-Prem)** | Prometheus `v3.5`, Blackbox, Alertmanager `v0.28`, **Correlation Engine** + PostgreSQL 16 (`grafana_ro`), Grafana `12.3` (7 dashboards), `traffic-gen`, `moni-hb-a.timer` | Cổng `:3000`, `:9090` chỉ bind IP Tailscale/nội bộ (`SEC-01`); Telegram token đọc từ secret file `:ro` (`SEC-05`); tự bảo vệ bằng `EngineFailOpenRelay`. |
| **`EC2` — Cloud Compute (`t4g.micro arm64`)** | `Caddy` HTTPS, **`catalog-api`** (`:9891`), **`order-api`** (`:9892`), **`payment-mock`** (`:9893`, không cần DB/VPN), `node-exporter` (`/metrics/node` bcrypt), `deadman` + `hb-b` | Tổng RAM ~370 MiB / 1 GiB (`mem_limit: 96m` mỗi service, `read_only: true`); SG chỉ mở `80/443` (+`41641/udp`), đóng `22` public, ép `IMDSv2`; mật khẩu DB đọc từ file `0600`. |
| **`VM2` — Tầng Dữ liệu On-Prem + DC Sim** | PostgreSQL 16 (`shop_db` mở **chỉ** trên `${WORKLOAD_TS_IP}:5432`), `pg-backup` (7 bản), `node-exporter`, `cAdvisor`, `postgres-exporter`, `dc-sim` (`--profile sim`) | Tách 4 role tối thiểu (`catalog_app`, `order_app` với `CONNECTION LIMIT 4`, `statement_timeout = '5s'`; `exporter`; `backup` chỉ `SELECT`); `pg_hba.conf` chỉ nhận `<EC2_TS_IP>/32` `scram-sha-256`. |

---

## Chiến lược cảnh báo nhiều tầng

Mọi luật cảnh báo đều khai báo đồng thời **`moni_state`** (`down` | `unknown` | `buffering` | `anomaly`) cho Engine và **`type`** (`service` | `collection` | `noise`) để tách bạch lỗi dịch vụ với lỗi thu thập dữ liệu:

| Phân loại (`type`) | Ý nghĩa vận hành | Cảnh báo tiêu biểu |
| :--- | :--- | :--- |
| **`service`** | Sự cố sập dịch vụ, CSDL, đường hầm VPN, nguồn điện hoặc đốt nhanh ngân sách lỗi SLO | `ServiceHttpDown`, `WorkloadDatabaseDown`, `VpnTunnelDown`, `ServiceSloFastBurn`, `ServiceSloSlowBurn`, `HostDown`, `ContainerDown`, `CloudVmStatusCheckFailed`, `BackupStale`, `MainsPowerLost`, `UpsOnBattery` |
| **`collection`** | Mất kênh scrape/probe hoặc lỗi thành phần giám sát (`no-data ≠ down`, tự khoá SLO/anomaly tránh báo giả) | **`ScrapePathLost`** *(mất scrape qua VPN nhưng probe HTTPS public vẫn `200`)*, `ExporterDown`, `ProbeScrapeFailed`, `TargetMissing`, `DcTelemetryMissing`, `EngineDown`, `EngineLagging`, `ExternalDeadmanDown` |
| **`noise`** | Bão hòa tài nguyên sớm hoặc lệch thống kê z-score 6h cần theo dõi trước khi gây sập | `HostHighCpu` *(hysteresis 85%/75%)*, `HostHighMemory`, `FilesystemAlmostFull`, `ContainerHighMemory`, `CpuUsageAnomaly`, `HttpLatencyAnomaly`, `HttpTrafficAnomaly`, `CloudCpuStealHigh`, `CloudCpuCreditsLow` |

**Tương quan chuỗi bất thường cha–con (`ENG-01`):** Khi một node tổ tiên trên DAG phát sinh bất thường trước node con trong cửa sổ `ANOMALY_CHAIN_WINDOW` (`180s`) — ví dụ `catalog-api` chậm kéo `order-api` chậm theo, hoặc `payment-mock` trả `5xx` làm `order-api` cháy SLO — Engine tự động gom triệu chứng của node con vào **1 thẻ duy nhất** của node gốc.

---

## Cấu trúc thư mục

```text
Moni-Prototype/
├── deploy/                      # Cấu hình hạ tầng & systemd, chia theo từng máy
│   ├── vm1-monitoring/          # [VM1] compose.yaml, prometheus/, alertmanager/, grafana/, blackbox/, heartbeat/
│   ├── vm2-workload/            # [VM2] compose.yaml, postgres/ (01-roles.sql, entrypoint-wrap.sh), backup/, chaos/
│   ├── ec2-cloud/               # [EC2] compose.yaml (3 role v2.0.0), Caddyfile, cloudwatch-exporter.yml, deadman.service
│   ├── dc-sim/                  # [Mô phỏng] compose.yaml (--profile sim), snmp/snmp.yml, state/
│   └── inventories/             # inventory.example.yml (Hybrid chuẩn), inventory.sim.example.yml (+ DC 2N mô phỏng)
├── src/                         # Mã nguồn Python 3.12
│   ├── engine/                  # Correlation & Blast Radius Engine (app.py, engine.py, core/, storage/, delivery/, sql/, tests/)
│   ├── agents/                  # Agent độc lập (stdlib): deadman.py (+ hb-b HEAD), traffic_gen.py (Shop giày) & tests/
│   ├── dcsim/                   # Bộ mô phỏng DC (SNMP/Redfish, simctl) + redfish_exporter.py & tests/
│   └── tools/                   # render_targets.py, extract_baseline.py, eval_benchmark.py, backup_restore_bench.py
├── tests/                       # Kiểm thử cấp repo (alert rules, dashboards, render_targets, security hardening, hygiene)
├── docs/                        # Runbook xử lý cảnh báo (alerts.md) & sơ đồ SVG (assets/hybrid-topology.svg)
├── evidence/                    # Kết quả đo baseline, CSV benchmark N=20, diễn tập RTO & minh chứng bảo mật
├── bootstrap.sh                 # Kiểm tra preflight (CHANGE_ME, 0.0.0.0, secret 0600, role DB) & dựng idempotent
├── demo.sh                      # CLI điều khiển kịch bản lỗi Hybrid/On-Prem/DC (start/stop, trap dọn dẹp, [ETA])
└── README.md
```

---

## Triển khai nhanh

```bash
git clone https://github.com/HuynhHa17/Moni-Prototype.git
cd Moni-Prototype
cp .env.example .env
```

1. **Trên `VM2` (Tầng Dữ liệu On-Prem):** điền `WORKLOAD_TS_IP`, `CLOUD_TAILSCALE_IP`, `WORKLOAD_APP_BIND_IP` và bộ mật khẩu 5 role PostgreSQL vào `.env`, sau đó chạy:
   ```bash
   ./bootstrap.sh --role vm2
   ```
2. **Trên `EC2` (`t4g.micro arm64` — 3 dịch vụ Shop giày + Caddy + Deadman):** điền `CLOUD_TAILSCALE_IP`, `WORKLOAD_TS_IP`, mật khẩu `catalog_app`/`order_app` vào `.env`, rồi chạy:
   ```bash
   ./bootstrap.sh --role ec2
   ```
3. **Trên `VM1` (Lõi Giám sát):** sao chép `deploy/inventories/inventory.example.yml` thành `inventory.yml`, điền IP Tailscale của `VM2`/`EC2` và tên miền `Caddy`, sau đó chạy:
   ```bash
   ./bootstrap.sh --role vm1
   ./demo.sh preflight
   ```

---

## Bảng kịch bản kiểm thử & kết quả kỳ vọng

Mọi kịch bản đều thực thi thống nhất qua `./demo.sh <kịch-bản> start|stop` (hỗ trợ `--dry-run`, `--vm2-ssh`, `--ec2-ssh`, tự in `[ETA]` và có `trap` hoàn trả trạng thái mạng) và được chấm tự động trong `src/tools/eval_benchmark.py`:

| Kịch bản (`demo.sh`) | Cách gây lỗi thực tế | Gốc kỳ vọng (`root_cause`) | Vùng ảnh hưởng (`IMPACTED`) | Số thẻ Telegram |
| :--- | :--- | :--- | :--- | :---: |
| **`vpn-cut`** | `tailscale down` trên EC2 *(kèm hẹn giờ tự nối lại tránh khoá SSH)* | `vpn-tunnel` | `catalog-api`, `order-api` *(`payment-mock` & `/metrics/node` vẫn UP)* | **1** |
| **`wan-slow`** | `tc qdisc add dev tailscale0 root netem delay 300ms` chỉ trên `tailscale0` của VM2 | `anomaly:catalog-api` *(gom `order-api` qua `ENG-01`)* | — *(bất thường độ trễ, CPU vẫn bình thường)* | **1** |
| **`db-down`** | `docker compose stop postgres` trên VM2 | `workload-db` | `catalog-api`, `order-api`, `pg-backup` | **1** |
| **`payment-fault`** | `POST /admin/fault` (`error_rate=0.40`) lên `payment-mock` (`:9993`) | `anomaly:payment-mock` *(gom SLO burn `order-api` qua `ENG-01`)* | — *(`catalog-api` vẫn khoẻ 100%)* | **1** |
| **`catalog-slow`** | `POST /admin/fault` (`latency_ms=650`, `ttl_s=900` lặp 10m) lên `catalog-api` (`:9991`) | `anomaly:catalog-api` *(gom `order-api` qua `ENG-01`)* | — | **1** |
| **`payment-down`** | `docker compose stop payment-mock` trên EC2 | `payment-mock` | `order-api` *(blast radius một phần: `catalog-api` vẫn UP)* | **1** |
| **`cpu-high`** | `cpu-load.sh -d 360` trên VM2 (> 85% trong 6 phút) | `anomaly:workload-vm2` | — | **1** |
| **`cpu-anomaly`** | `cpu-load.sh -p 50 -d 1200` (~55% dưới ngưỡng tĩnh 85%, z-score bật) | `anomaly:workload-vm2` | — | **1** |
| **`disk-full`** | Ghi 95% phân vùng cô lập `/mnt/moni-disktest` (256 MiB loopback) | `anomaly:workload-vm2` | — | **1** |
| **`traffic-drop`** | Dừng `traffic-gen` trên VM1 khoảng 20 phút | `anomaly:catalog-api` *(gom `order-api`)* | — | **1** |
| **`exporter-down`** | Dừng `cadvisor` trên VM2 *(kiểm chứng `UNKNOWN` ≠ `DOWN`)* | `cadvisor` (`UNKNOWN`) | — | **1** |
| **`dc-ups-single`** | `simctl on-battery ups-a --runtime 900` *(profile `sim`)* | `ups-a` *(mô phỏng)* | `AT_RISK`: `pdu-a`, `dc01-srv01`, `sw-01` *(kèm TTL pin)* | **1** |
| **`dc-blackout`** | `simctl blackout` mất điện lưới cả 2 nhánh 2N *(profile `sim`)* | `mains` *(mô phỏng)* | `ups-a`, `ups-b`, `pdu-a`, `pdu-b`, `sw-01`, `dc01-srv01` | **1** |

### Kiểm chứng tự động toàn bộ hệ thống

```bash
# 4 bộ Python unit tests (root contracts + correlation engine + agents + dc-sim)
python3 -m unittest discover -s tests -v
python3 -m unittest discover -s src/engine/tests -v
python3 -m unittest discover -s src/agents/tests -v
python3 -m unittest discover -s src/dcsim/tests -v

# Kiểm thử tập luật PromQL bằng promtool (bao gồm ScrapePathLost & VpnTunnelDown)
docker run --rm --entrypoint sh \
  -v "$PWD/deploy/vm1-monitoring/prometheus:/etc/prometheus:ro" \
  prom/prometheus:v3.5.0 -c 'promtool test rules /etc/prometheus/tests/*.test.yml'
```
