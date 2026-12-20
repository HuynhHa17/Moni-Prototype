# Moni

[![CI](https://github.com/HuynhHa17/Moni-Prototype/actions/workflows/ci.yml/badge.svg)](https://github.com/HuynhHa17/Moni-Prototype/actions/workflows/ci.yml)
![Prometheus](https://img.shields.io/badge/Prometheus-3.5.0-e6522c)
![Alertmanager](https://img.shields.io/badge/Alertmanager-0.28.1-e6522c)
![Grafana](https://img.shields.io/badge/Grafana-12.3.0-f46800)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-336791)
![Python](https://img.shields.io/badge/Python-3.12-3776ab)

Hệ thống giám sát hạ tầng lai (On-Premise & Cloud) tích hợp **Correlation Engine trên đồ thị phụ thuộc (DAG)** và **vòng đời trực ca NOC (`ACK / CLOSE`)**. Mỗi sự cố gốc được gom thành **một thẻ Telegram duy nhất** nêu rõ nguyên nhân gốc, 3 lớp vùng ảnh hưởng và nút bấm nhận/đóng ca trực tiếp.

## Điểm chính

- **Giám sát ba miền lỗi thật:** máy chủ on-prem (`VM2`: PostgreSQL 16, container, GPU giả lập), cloud (`AWS EC2` nối qua Tailscale + đường HTTPS công khai độc lập) và chính lõi giám sát (`VM1`).
- **Một thẻ cho mỗi gốc sự cố trên DAG:** Engine suy ra gốc trên đồ thị phụ thuộc của hạ tầng, sửa thẻ tại chỗ khi sự cố diễn tiến hoặc hồi phục nên không spam chuông điện thoại.
- **Phân biệt "mất quan sát" với "máy chết thật" (E1):** Khi chỉ mất một đường đo (ví dụ bị chặn ping, tắt exporter, đứt VPN), Engine đọc số liệu thô của các đường còn lại và báo *mất quan sát* thay vì *máy chết*.
- **Dấu hiệu từ trước (E3):** Bất thường xảy ra trước sự cố trên cùng nhánh (GPU nóng, RAM cao, CPU lệch nền z-score) được ghi kèm vào thẻ sự cố gốc.
- **Quy trình trực ca NOC 5 trạng thái (`ACK / CLOSE`):** Tách rời *hồi phục tín hiệu kỹ thuật* khỏi *đóng ca vận hành* (`DETECTED → UNACKED_RECOVERED / ACKNOWLEDGED → INVESTIGATING → CLOSED`) ngay trên nút Inline Keyboard của thẻ Telegram và Dashboard `02 · Sự cố`, ngăn bỏ sót các sự cố tự sống lại lúc nửa đêm mà chưa điều tra RCA.
- **Mở rộng ngang 500+ máy chủ không cần restart:** `discover_inventory.py` đồng bộ danh mục từ NetBox/CMDB và Docker labels ra `file_sd` + `dag.json`; cả Prometheus và Correlation Engine đều tự nạp nóng (`reload_dag_if_changed`) với 0 giây downtime.
- **Không im lặng khi chính hệ thống giám sát hỏng:** Watchdog tới công tắc người chết trên EC2, nhịp tim đôi ra `healthchecks.io`, và đường Fail-Open bắn thẳng Telegram khi Engine hoặc PostgreSQL ngừng.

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
    PROM["Prometheus<br/>35 luật cảnh báo"]
    AM["Alertmanager<br/>chỉ chuyển tiếp"]
    ENG["Correlation Engine<br/>DAG · E0–E4 · NOC"]
    DB[("PostgreSQL<br/>lịch sử & trực ca")]
    LOKI["Loki"]
    GRAF["Grafana<br/>7 dashboard"]
    HBA["moni-hb-a"]
  end
  AWS["AWS CloudWatch"] -.-> COL
  EXP -- Tailscale --> PROM
  NE -- Tailscale --> PROM
  CADDY -- HTTPS công khai --> COL --> PROM
  ALLOY2 -- log --> LOKI
  ALLOY3 -- log --> LOKI
  COL -- log --> LOKI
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
| VM1 `monitoring-vm1` | Lõi giám sát | Prometheus, Alertmanager, Correlation Engine (`webhook`), PostgreSQL (`moni_history`), Grafana (7 dashboard), Loki, Alloy, blackbox-exporter, cloudwatch-exporter, node-exporter, `moni-hb-a` |
| VM2 `workload-vm2` | Máy chủ được giám sát | PostgreSQL 16, postgres-exporter, node-exporter, cAdvisor, `gpu-sim`, Alloy |
| EC2 `cloud-workload` | Máy cloud, trạm canh ngược | Caddy (HTTPS), node-exporter, Alloy, `deadman` |

## Correlation Engine & Vận hành NOC

Alertmanager chính chỉ chuyển tiếp mọi cảnh báo (`group_wait: 0s`, không gộp, không chặn). Engine (`src/engine/`) được phân tách thành 4 tầng độc lập (`core/`, `storage/`, `delivery/` và bộ điều phối `engine.py`) đảm nhiệm toàn bộ suy diễn tương quan và vòng đời trực ca:

| Khối | Việc làm |
|---|---|
| **E0** | Sổ `notification_log`: mỗi tin gửi/sửa ghi gốc suy diễn, mức độ, nội dung và việc có làm rung chuông hay không |
| **E1** | Với tín hiệu "mất dấu" (ping, exporter không trả lời), chụp ảnh số liệu thô của mọi đường quan sát. Còn đường thấy sống thì node chỉ *mất quan sát*; mọi đường đều chết thì node chết |
| **E2** | Mỗi gốc một thẻ gửi ngay (0s), gom gộp các cập nhật kế tiếp và hồi phục bằng cách sửa thẻ tại chỗ |
| **E3** | Gắn "Dấu hiệu từ trước" khi bất thường trên gốc hoặc tổ tiên bắt đầu trước sự cố |
| **E4** | Giữ tập gốc nhỏ nhất; nâng thẻ *mất quan sát* thành sự cố khi node chết thật |
| **NOC-01** | Máy trạng thái trực ca 5 bước (`DETECTED`, `UNACKED_RECOVERED`, `ACKNOWLEDGED`, `INVESTIGATING`, `CLOSED`) qua nút Inline Telegram hoặc lệnh `/ack`, `/close #<id> <ghi chú RCA>`; chặn đóng ca (HTTP 409) khi tín hiệu chưa hồi phục |
| **SCALE-01** | `discover_inventory.py` biên dịch danh mục từ NetBox/CMDB JSON & Docker labels; Engine tự hot-reload `.runtime/dag.json` (kiểm chứng 500 máy chủ / 1.523 nút DAG gom 162 cảnh báo dây chuyền về 2 thẻ gốc trong `< 0.5s`) |

Topology được khai báo trong `inventory.yml` (`depends_on`, `observed_via`) hoặc đồng bộ tự động qua `src/tools/discover_inventory.py`. `src/tools/render_targets.py` sinh từ đó cả target `file_sd` của Prometheus lẫn DAG `.runtime/dag.json` của Engine.

**Kết quả đo** (72 lần thử trên lab, 14–16/12/2026, so với hai cấu hình Alertmanager đối chứng): Engine báo đủ mọi lỗi với ít tin nhất. Alertmanager gộp theo máy kèm 9 luật chặn thì bỏ 28 lần; Alertmanager không che thì báo đủ nhưng gần gấp đôi số tin. Công cụ đo, cấu hình đối chứng và dữ liệu được giữ ở tag [`rq2-v2-ketqua`](https://github.com/HuynhHa17/Moni-Prototype/tree/rq2-v2-ketqua).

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

`bootstrap.sh` kiểm tra trước khi chạy (không còn `CHANGE_ME`, không bind `0.0.0.0`, đủ mật khẩu và file bí mật), chạy lại bao nhiêu lần cũng được và không bao giờ xoá volume.

## Kịch bản lỗi & Thao tác NOC

`demo.sh` gây lỗi thật trên lab, ghi cửa sổ thử nghiệm để sự cố được gắn nhãn `is_test`, hỗ trợ thao tác trực ca NOC và kiểm chứng quy mô lớn:

```bash
bash demo.sh --vm2-ssh vm2 --ec2-ssh ec2 --prom-url http://<VM1>:9090 preflight
bash demo.sh --vm2-ssh vm2 --ec2-ssh ec2 --prom-url http://<VM1>:9090 db-down start
bash demo.sh --vm2-ssh vm2 --ec2-ssh ec2 --prom-url http://<VM1>:9090 db-down stop

# Nhận xử lý (ACK) và Đóng ca (CLOSE) kèm ghi chú RCA (ngoài nút bấm trực tiếp trên Telegram)
bash demo.sh ack 12 ca_truc_a
bash demo.sh close 12 "Đã kiểm tra log Loki và khắc phục xong"

# Kiểm chứng biên dịch & gom tương quan DAG ở quy mô 500 máy chủ (~1.523 nút)
bash demo.sh scale-check 500
```

| Nhóm | Kịch bản |
|---|---|
| Dịch vụ, máy | `db-down`, `caddy-down`, `exporter-down`, `vm2-net-cut` |
| Mạng, quan sát | `vpn-cut`, `icmp-drop`, `net-loss` |
| Tài nguyên | `cpu-high`, `cpu-anomaly`, `mem-high`, `disk-full`, `container-oom` |
| GPU | `gpu-overheat`, `gpu-ecc`, `gpu-lost` |
| Tự giám sát | `engine-down`, `engine-db-down` |

`bash demo.sh --help` liệt kê đủ kịch bản và kết quả mong đợi của từng cái.

## Kiểm thử

```bash
python3 -m unittest discover -s tests -v
python3 -m unittest discover -s src/engine/tests -v
python3 -m unittest discover -s src/agents/tests -v

docker run --rm --entrypoint sh -v "$PWD/deploy/vm1-monitoring/prometheus:/etc/prometheus:ro" \
  prom/prometheus:v3.5.0 -c 'promtool test rules /etc/prometheus/tests/*.test.yml'
```

Bộ test pipeline và vòng đời NOC của Engine mặc định chạy trên SQLite cục bộ. CI chạy lại đúng bộ đó trên PostgreSQL 16 (CSDL thật Engine dùng trên VM1): đặt `MONI_TEST_ENGINE_PG_DSN` trỏ tới một database tên kết thúc bằng `_test`.

## Cấu trúc repo

```text
deploy/
  common/           cấu hình Alloy dùng chung cho 3 máy
  vm1-monitoring/   compose, Prometheus (luật + test), Alertmanager, Grafana (7 dashboard), Loki, nhịp tim hb-a
  vm2-workload/     compose, PostgreSQL 16, kịch bản lỗi (chaos/)
  ec2-cloud/        compose, Caddyfile, deadman, cấu hình cloudwatch-exporter
  inventories/      inventory.example.yml: máy và topology
  systemd/          Docker chờ Tailscale
src/
  engine/           Correlation Engine phân tách 4 tầng:
    app.py, engine.py   cổng HTTP mỏng & bộ điều phối pipeline 4 chặng + hot-reload DAG
    core/               models, dag, correlator, correlation, evidence, watermark, clock
    storage/            store, noc_store, reconciler, prom_evidence
    delivery/           telegram, cards, notifier, noc (ACK/CLOSE poller), payload, metrics
    sql/, tests/        lược đồ PostgreSQL 16 & bộ kiểm thử pipeline + NOC
  agents/           deadman.py, gpu_sim.py
  tools/            render_targets.py, discover_inventory.py (đồng bộ CMDB/Docker & benchmark 500 máy)
tests/              test cấp repo: luật cảnh báo, dashboard, demo.sh, không mã chết, vệ sinh repo
docs/               tài liệu vận hành
bootstrap.sh        kiểm tra và dựng theo vai trò máy
demo.sh             preflight, status, reset, ack/close, scale-check và các kịch bản lỗi
```

## Tài liệu

| Tài liệu | Nội dung |
|---|---|
| [docs/INSTALL.md](docs/INSTALL.md) | Dựng lại toàn bộ hệ thống, kiểm tra sau khi dựng, cập nhật và bảo trì |
| [docs/alerts.md](docs/alerts.md) | Runbook cho từng cảnh báo, và cách phân biệt cảnh báo giả |
| [docs/COMPONENTS.md](docs/COMPONENTS.md) | Danh sách mọi thành phần đang chạy, vì sao tồn tại và ai giám sát nó |
| [docs/scope-and-security.md](docs/scope-and-security.md) | Phạm vi lab, từng credential nằm ở đâu với quyền gì, rủi ro và cách giới hạn |
| [deploy/ec2-cloud/README.md](deploy/ec2-cloud/README.md) | Máy EC2: dự toán RAM, rào chắn chi phí và bảo mật AWS |
| [deploy/ec2-cloud/deadman.md](deploy/ec2-cloud/deadman.md) | Công tắc người chết trên EC2 |

## Bảo mật

Hệ thống chỉ chạy trong lab của nhóm, không dùng credential sản xuất và không kết nối hạ tầng quản trị trung tâm dữ liệu thật. Mọi bí mật nằm trong file bị `.gitignore` trên từng máy; CI quét repo tìm token, khoá AWS, IP và tên miền thật. Chi tiết ở [docs/scope-and-security.md](docs/scope-and-security.md).
