# Moni

[![CI](https://github.com/HuynhHa17/Moni-Prototype/actions/workflows/ci.yml/badge.svg)](https://github.com/HuynhHa17/Moni-Prototype/actions/workflows/ci.yml)
![Prometheus](https://img.shields.io/badge/Prometheus-3.5.0-e6522c)
![Alertmanager](https://img.shields.io/badge/Alertmanager-0.28.1-e6522c)
![Grafana](https://img.shields.io/badge/Grafana-12.3.0-f46800)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-336791)
![Python](https://img.shields.io/badge/Python-3.12-3776ab)

Hệ thống giám sát hạ tầng lai (On-Premise & Cloud) tích hợp **Correlation Engine trên đồ thị phụ thuộc (DAG)**, **vòng đời trực ca NOC (`ACK / CLOSE`)** và **phát hiện bất thường sớm đa chiều bằng `IsolationForest` (Metric + Log Loki)**. Mỗi sự cố gốc được gom thành **một thẻ Telegram duy nhất** nêu rõ nguyên nhân gốc, 3 lớp vùng ảnh hưởng và nút bấm nhận/đóng ca trực tiếp.

## Điểm chính

- **Giám sát ba miền lỗi thật:** máy chủ on-prem (`VM2`: PostgreSQL 16, container, `gpu-sim`), cloud (`AWS EC2` nối qua Tailscale + đường HTTPS công khai độc lập) và chính lõi giám sát (`VM1`).
- **Một thẻ cho mỗi gốc sự cố trên DAG:** Engine suy diễn 3 lớp vùng ảnh hưởng (`IMPACTED`, `DEGRADED`, `UNKNOWN`) và sửa thẻ tại chỗ khi sự cố diễn tiến hoặc hồi phục, không spam chuông điện thoại.
- **Phân biệt "mất quan sát" với "máy chết thật" (E1):** Khi một kênh đo bị mù (chặn ping, tắt exporter, đứt VPN), Engine chụp số liệu thô của các đường còn lại để phân biệt *mất đường đo* với *sập hạ tầng*.
- **Phát hiện sớm đa chiều bằng `IsolationForest` (`moni-ml` → E3):** Kết hợp đồng bộ số liệu Prometheus và tốc độ/tỉ lệ dòng lỗi LogQL từ Loki trên cả 3 máy để phát hiện suy giảm âm ỉ (`ServiceMultimodalAnomaly`) trước khi dịch vụ sập, tự động gắn làm *Dấu hiệu từ trước* trên thẻ sự cố gốc.
- **Quy trình trực ca NOC 5 trạng thái (`ACK / CLOSE`):** Tách rời *hồi phục tín hiệu kỹ thuật* khỏi *đóng ca vận hành* (`DETECTED → UNACKED_RECOVERED / ACKNOWLEDGED → INVESTIGATING → CLOSED`) ngay trên nút Inline Keyboard của thẻ Telegram và Dashboard `02 · Sự cố`, bịt lỗ hổng sự cố tự sống lại lúc nửa đêm mà không ai điều tra RCA.
- **Mở rộng ngang 500+ máy chủ không cần restart:** `discover_inventory.py` đồng bộ danh mục từ NetBox/CMDB và Docker labels ra `file_sd` + `dag.json`; cả Prometheus và Correlation Engine đều tự nạp nóng (`reload_dag_if_changed`) với 0 giây downtime.
- **Không im lặng khi chính hệ thống giám sát hỏng:** Watchdog sang công tắc người chết (`deadman`) trên EC2, nhịp tim đôi ra `healthchecks.io`, và đường Fail-Open bắn thẳng Telegram khi Engine hoặc PostgreSQL gặp sự cố.

## Kiến trúc

```mermaid
flowchart LR
  subgraph VM2["VM2 · máy chủ on-prem"]
    PG[("PostgreSQL")]
    EXP["node-exporter · cAdvisor<br/>postgres-exporter · gpu-sim"]
    ALLOY2["Alloy"]
  end
  subgraph EC2["EC2 · cloud"]
    CADDY["Caddy /healthz"]
    NE["node-exporter"]
    ALLOY3["Alloy"]
    DM["deadman"]
  end
  subgraph VM1["VM1 · lõi giám sát"]
    COL["blackbox · cloudwatch<br/>node-exporter · Alloy"]
    PROM["Prometheus<br/>luật tĩnh + z-score + ML"]
    ML["moni-ml<br/>IsolationForest 5D"]
    AM["Alertmanager<br/>chỉ chuyển tiếp"]
    ENG["Correlation Engine<br/>DAG · E0–E4 · NOC"]
    DB[("PostgreSQL<br/>lịch sử & trực ca")]
    LOKI["Loki"]
    GRAF["Grafana<br/>8 dashboard"]
    HBA["moni-hb-a"]
  end
  AWS["AWS CloudWatch"] -.-> COL
  EXP -- Tailscale --> PROM
  NE -- Tailscale --> PROM
  CADDY -- HTTPS công khai --> COL --> PROM
  ALLOY2 -- log --> LOKI
  ALLOY3 -- log --> LOKI
  COL -- log --> LOKI
  PROM <--> ML
  LOKI --> ML
  DB -. lọc test_windows .-> ML
  PROM --> AM --> ENG <--> TG["Telegram<br/>Thẻ + Nút ACK/CLOSE"]
  AM -. fail-open .-> TG
  DM -. VM1 im lặng .-> TG
  ENG --> DB --> GRAF
  LOKI --> GRAF
  AM -- Watchdog --> DM
  HBA -- hb-a --> HC["healthchecks.io"]
  DM -- hb-b --> HC
```

| Máy | Vai trò | Thành phần |
|---|---|---|
| VM1 `monitoring-vm1` | Lõi giám sát | Prometheus, Alertmanager, Correlation Engine (`webhook`), `moni-ml` (`IsolationForest`), PostgreSQL (`moni_history`), Grafana (8 dashboard), Loki, Alloy, blackbox-exporter, cloudwatch-exporter, node-exporter, `moni-hb-a` |
| VM2 `workload-vm2` | Máy chủ được giám sát | PostgreSQL 16, postgres-exporter, node-exporter, cAdvisor, `gpu-sim`, Alloy |
| EC2 `cloud-workload` | Máy cloud, trạm canh ngược | Caddy (HTTPS), node-exporter, Alloy, `deadman` |

## Correlation Engine, Trực ca NOC & Học máy `moni-ml`

Alertmanager chỉ đóng vai trò ống chuyển tiếp (`group_wait: 0s`, không gộp, không `inhibit_rules`). Toàn bộ suy diễn tương quan và quản lý vòng đời sự cố do `src/engine/` đảm nhiệm:

| Khối | Việc làm |
|---|---|
| **E0** | Sổ cái `notification_log`: ghi lại mọi lần gửi/sửa thẻ, gốc suy diễn, mức độ và việc có làm rung chuông hay không |
| **E1** | Khi gặp tín hiệu "mù" (mất ping, exporter tắt), chụp số liệu thô 30 giây từ mọi đường đo để phân biệt *mất quan sát* với *node chết thật* |
| **E2** | Mỗi gốc sự cố 1 thẻ gửi ngay (0s), gom gộp các bản cập nhật sau đó bằng `editMessageText` (3–5s) |
| **E3** | Gắn **Dấu hiệu từ trước** (bao gồm cảnh báo `ServiceMultimodalAnomaly` từ `moni-ml`) xuất hiện trên cùng nhánh trước khi sập |
| **E4** | Thu gọn tập gốc nhỏ nhất; tự nâng cấp thẻ *mất quan sát* thành thẻ sự cố khi node chết thật |
| **NOC-01** | Máy trạng thái trực ca 5 bước (`DETECTED`, `UNACKED_RECOVERED`, `ACKNOWLEDGED`, `INVESTIGATING`, `CLOSED`) bấm trực tiếp từ nút Inline Telegram hoặc `/ack`, `/close #<id> <ghi chú RCA>`; chặn đóng ca (HTTP 409) khi tín hiệu chưa hồi phục |
| **ML-01** | `moni-ml` chạy 1 mô hình chuẩn `sklearn.ensemble.IsolationForest` trên vector 5 chiều (3 chiều Log Loki + 2 chiều Metric Prometheus), chuẩn hóa bền vững 1 phía, tự lọc bỏ `test_window_ranges` khỏi tập huấn luyện và tự khóa học lại khi thêm dịch vụ mới |
| **SCALE-01** | `discover_inventory.py` biên dịch danh mục từ NetBox/CMDB JSON & Docker labels; Engine tự hot-reload `.runtime/dag.json` (kiểm chứng 500 máy chủ / 1.523 nút DAG gom 162 cảnh báo dây chuyền về 2 thẻ gốc trong `< 0.5s`) |

**Kết quả thực nghiệm nền tảng** (72 lần thử trên lab thật, so với hai cấu hình Alertmanager đối chứng): Engine báo đủ 100% lỗi gốc với số tin nhắn thấp nhất (dữ liệu đối chứng lưu ở tag [`rq2-v2-ketqua`](https://github.com/HuynhHa17/Moni-Prototype/tree/rq2-v2-ketqua)).

## Bắt đầu

Hướng dẫn dựng đầy đủ trên ba máy trắng: **[docs/INSTALL.md](docs/INSTALL.md)**. Tóm tắt:

```bash
git clone https://github.com/HuynhHa17/Moni-Prototype.git && cd Moni-Prototype
cp .env.example .env && chmod 600 .env          # điền IP Tailscale và mật khẩu cho máy này

./bootstrap.sh --role vm2                       # trên VM2
./bootstrap.sh --role ec2                       # trên EC2

cp deploy/inventories/inventory.example.yml inventory.yml   # trên VM1
python3 src/tools/render_targets.py --inventory-file inventory.yml
./bootstrap.sh --role vm1
```

Khi mở rộng tự động từ CMDB/NetBox hoặc Docker Engine (không cần khởi động lại Prometheus hay Engine):

```bash
python3 src/tools/discover_inventory.py \
  --merge-base inventory.yml \
  --cmdb-json cmdb_export.json \
  --output-dir .runtime/prometheus/targets \
  --dag-output .runtime/dag.json
```

## Kịch bản lỗi & Vận hành (`demo.sh`)

`demo.sh` tiêm lỗi thật trên cụm lab, tự ghi `test_windows` để phân tách sự cố thử nghiệm (`is_test`) khỏi sự cố thật, hỗ trợ thao tác trực ca NOC và kiểm chứng tải quy mô lớn:

```bash
# Kiểm tra toàn bộ 23 target & sức khỏe Engine
bash demo.sh --vm2-ssh vm2 --ec2-ssh ec2 --prom-url http://<VM1>:9090 preflight
bash demo.sh --prom-url http://<VM1>:9090 status

# Tiêm lỗi suy giảm đa chiều (Log lỗi SQL + RAM) trước khi DB sập để kiểm chứng IsolationForest + E3
bash demo.sh --vm2-ssh vm2 --prom-url http://<VM1>:9090 db-degrade start
bash demo.sh --vm2-ssh vm2 --prom-url http://<VM1>:9090 db-degrade stop

# Nhận xử lý (ACK) và Đóng ca (CLOSE) kèm ghi chú RCA (ngoài nút bấm trực tiếp trên Telegram)
bash demo.sh ack 12 ca_truc_a
bash demo.sh close 12 "Đã kiểm tra log Loki và xử lý deadlock"

# Kiểm chứng biên dịch & gom tương quan DAG ở quy mô 500 máy chủ (~1.523 nút)
bash demo.sh scale-check 500
```

| Nhóm | Kịch bản |
|---|---|
| Dịch vụ & máy chủ | `db-down`, `db-degrade`, `caddy-down`, `exporter-down`, `vm2-net-cut` |
| Mạng & đường quan sát | `vpn-cut`, `icmp-drop`, `net-loss` |
| Tài nguyên | `cpu-high`, `cpu-anomaly`, `mem-high`, `mem-leak`, `disk-full`, `disk-full-slow`, `container-oom` |
| GPU giả lập | `gpu-overheat`, `gpu-ecc`, `gpu-lost` |
| Tự giám sát & Fail-Open | `engine-down`, `engine-db-down` |

## Kiểm thử & Đánh giá mô hình

```bash
# Unit test toàn hệ thống (Engine, Moni-ML, Agents, Luật cảnh báo, Dashboard, Bảo mật)
python3 -m unittest discover -s tests -v
python3 -m unittest discover -s src/engine/tests -v
python3 -m unittest discover -s src/ml/tests -v
python3 -m unittest discover -s src/agents/tests -v

# Kiểm chứng đối chứng mô hình IsolationForest (Moni-NAB, Lead-time, Báo giả 48h)
python3 src/ml/eval/cli.py --self-check

# Kiểm thử luật Prometheus bằng promtool
docker run --rm --entrypoint sh -v "$PWD/deploy/vm1-monitoring/prometheus:/etc/prometheus:ro" \
  prom/prometheus:v3.5.0 -c 'promtool test rules /etc/prometheus/tests/*.test.yml'
```

## Cấu trúc repo

```text
deploy/
  common/           cấu hình Alloy đẩy log container & journald dùng chung cho 3 máy
  vm1-monitoring/   compose, Prometheus (luật + test), Alertmanager, Grafana (8 dashboard), Loki, nhịp tim hb-a
  vm2-workload/     compose, PostgreSQL 16, kịch bản tiêm lỗi thực tế (chaos/)
  ec2-cloud/        compose, Caddyfile, deadman, cấu hình cloudwatch-exporter
  inventories/      inventory.example.yml: khai báo máy chủ và đồ thị phụ thuộc
  systemd/          cấu hình Docker chờ Tailscale
src/
  engine/           Correlation Engine phân tầng 4 lớp:
    app.py, engine.py   cổng HTTP mỏng & bộ điều phối pipeline 4 chặng + hot-reload DAG
    core/               models, dag, correlator, correlation, evidence, watermark, clock
    storage/            store, noc_store, reconciler, prom_evidence
    delivery/           telegram, cards, notifier, noc (ACK/CLOSE poller), payload, metrics
    sql/, tests/        lược đồ PostgreSQL 16 & 260+ bài kiểm thử pipeline
  ml/               Dịch vụ học máy moni-ml (IsolationForest đa chiều Metric + Log Loki):
    collectors/         prom_client, loki_client, pg_mask (đọc chỉ-đọc test_windows từ PostgreSQL)
    models/             multimodal_iforest (IsolationForest chuẩn), baseline (zscore_6h)
    storage/            ring_store (bộ đệm vòng cục bộ /data lưu trượt 48h)
    eval/, tests/       bộ chấm NAB, Moni-NAB, Lead-time, FP/24h & kịch bản chạy tự động
  agents/           deadman.py (công tắc người chết EC2), gpu_sim.py
  tools/            render_targets.py, discover_inventory.py (khám phá CMDB/Docker & benchmark 500 máy)
tests/              test hợp đồng cấp repo: luật cảnh báo, 8 dashboard, demo.sh, không mã chết, vệ sinh bảo mật
docs/               tài liệu cài đặt, runbook cảnh báo, danh mục thành phần & rào chắn bảo mật
bootstrap.sh        kiểm tra an toàn và dựng tự động theo vai trò từng máy
demo.sh             preflight, status, reset, ack/close, scale-check và 20 kịch bản lỗi
```

## Tài liệu

| Tài liệu | Nội dung |
|---|---|
| [docs/INSTALL.md](docs/INSTALL.md) | Dựng lại toàn bộ hệ thống trên 3 máy, kiểm tra sau cài đặt, cập nhật và bảo trì |
| [docs/alerts.md](docs/alerts.md) | Runbook xử lý cho từng cảnh báo và cơ chế phân biệt cảnh báo giả |
| [docs/COMPONENTS.md](docs/COMPONENTS.md) | Nguồn sự thật liệt kê mọi thành phần đang chạy, lý do tồn tại và ai giám sát nó |
| [docs/scope-and-security.md](docs/scope-and-security.md) | Phạm vi lab, phân quyền tối thiểu từng credential và giới hạn rủi ro |
| [deploy/ec2-cloud/README.md](deploy/ec2-cloud/README.md) | Máy EC2: dự toán RAM, rào chắn chi phí và bảo mật AWS |
| [deploy/ec2-cloud/deadman.md](deploy/ec2-cloud/deadman.md) | Thiết kế công tắc người chết đặt ngoài miền lỗi trên EC2 |

## Bảo mật

Hệ thống chỉ vận hành trong môi trường lab cô lập, áp dụng phân quyền CSDL tối thiểu (`grafana_ro` chỉ đọc, `exporter` không có quyền DDL/COPY), không dùng credential sản xuất và không kết nối hạ tầng DCIM/IPMI thật. Toàn bộ bí mật nằm trong các file `.gitignore` với quyền `0600`; CI tự động quét chặn mọi IP nội bộ, tên miền thật, khóa AWS và token Telegram trước khi gộp mã. Chi tiết tại [docs/scope-and-security.md](docs/scope-and-security.md).
