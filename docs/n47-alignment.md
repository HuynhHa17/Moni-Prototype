# Đối chiếu Đề cương `N4.7` — Công nghệ, Thành phần Bổ sung & Nguồn Dữ liệu

Tài liệu này ánh xạ trực tiếp từng yêu cầu của đề tài **`N4.7 – Xây dựng hệ thống giám sát máy chủ, Cloud và trung tâm dữ liệu`** (UTH × VNPT) sang kiến trúc, mã nguồn và quy trình thực nghiệm của **Moni-Prototype**.

---

## 1. Đối chiếu Mục tiêu, Phạm vi & Sản phẩm bàn giao

| Hạng mục trong đề cương `N4.7` | Đáp ứng trong `Moni-Prototype` | Vị trí trong Repo |
| :--- | :--- | :--- |
| **Môi trường triển khai** *(Linux VM, Docker Compose; 2–3 VM; Cloud/GPU không bắt buộc; không kết nối DCIM thật)* | **3 máy tách miền lỗi thật** (`VM1` Lõi giám sát, `VM2` On-Prem Workload, `AWS EC2` Cloud + Deadman) + **bộ mô phỏng DC `dc-sim`** đóng gói riêng trong `--profile sim` (mọi node gắn `simulated: true`, không chạm hạ tầng DC thật). | `deploy/vm1-monitoring/`, `deploy/vm2-workload/`, `deploy/ec2-cloud/`, `deploy/dc-sim/` |
| **Thu thập metric sức khỏe** *(CPU, RAM, disk, network, uptime, container, endpoint)* | Thu thập đầy đủ 7 tầng: Máy chủ (`node-exporter`), Container (`cadvisor`), Endpoint (`/livez`, `/readyz`, RED/SLO, HTTPS công khai), PostgreSQL & độ tươi bản sao lưu `pg_dump`, Cloud (`CPU Steal`, `CloudWatch`), DC mô phỏng (`SNMP`, `Redfish`) và tự giám sát chính Moni. | `deploy/vm1-monitoring/prometheus/prometheus.yml`, `src/tools/render_targets.py` |
| **Dashboard thống nhất & có version control** | **7 Dashboard đánh số `01` → `07`** (`Tổng quan`, `Sự cố`, `Cloud & Hybrid`, `Dịch vụ & SLO`, `Máy chủ`, `Container`, `DC Mô phỏng`), nạp tự động qua provisioning, kiểm thử lưới & SQL/PromQL trên CI. | `deploy/vm1-monitoring/grafana/dashboards/`, `tests/test_dashboard.py` |
| **Luật cảnh báo ngưỡng & bất thường có thể kiểm thử + phân biệt cảnh báo giả** | 8 nhóm rule áp dụng nguyên tắc `no-data ≠ healthy` (mất exporter ra `UNKNOWN`, không báo `DOWN` oan; low-traffic guard cho SLO; `z-score` 6h cho bất thường thống kê), `10/10` file `promtool test rules` chạy tự động trên GitHub Actions. | `deploy/vm1-monitoring/prometheus/rules/`, `deploy/vm1-monitoring/prometheus/tests/` |
| **Kịch bản lỗi & đánh giá thời gian phát hiện** *(CPU cao, disk đầy giả lập, service down...)* | Bộ công cụ `demo.sh` và `eval_benchmark.py` bao phủ CPU cao, đĩa đầy trên loopback `256 MiB` an toàn, sập DB / App / Nginx, lỗi 5xx & độ trễ qua `/admin/fault`, đứt VPN vs sập EC2, sập Engine/VM1 và mất nguồn 2N DC. | `deploy/vm2-workload/chaos/`, `src/tools/eval_benchmark.py`, `src/tools/backup_restore_bench.py` |
| **Sơ đồ kiến trúc, Runbook & Hướng dẫn dựng lại lab** | Đầy đủ sơ đồ luồng, phân vai công cụ, runbook xử lý từng cảnh báo, quy trình cắt chuyển/quay lui và kiểm tra tự động đường dẫn trên CI. | `docs/architecture.md`, `docs/alerts.md`, `docs/setup.md`, `docs/rollout-cutover.md` |

---

## 2. Công nghệ Gợi ý vs. Các Thành phần Bổ sung & Lý do Kỹ thuật

Theo định hướng của mentor VNPT (*"không làm lại những chức năng Prometheus, Grafana, Alertmanager đã có sẵn; làm rõ phần nhóm tự nghiên cứu phát triển"*), hệ thống phân định rạch ròi như sau:

| Thành phần | Phân loại | Vai trò & Lý do bổ sung (vì sao công cụ gợi ý chưa đủ) |
| :--- | :--- | :--- |
| **Prometheus `v3.5`, Grafana `12.3`, Node Exporter, cAdvisor, Blackbox Exporter, Docker Compose, Alertmanager `v0.28`** | Công nghệ gợi ý của đề `N4.7` | Giữ nguyên toàn bộ thế mạnh sẵn có: thu thập pull `15s`, lưu TSDB `60d/5GB`, đánh giá ngưỡng tĩnh / SLO / z-score, chống nhấp nháy bằng `keep_firing_for`, chuyển tiếp khẩn cấp `EngineFailOpenRelay`, trực quan hóa 7 dashboard và quản lý silence. |
| **Correlation & Blast Radius Engine (`src/engine`) + PostgreSQL 16** | **Nhóm tự phát triển** *(phần lõi nghiên cứu)* | `inhibit_rules` tĩnh của Alertmanager không mô hình hóa được cổng dự phòng nguồn kép `K_OF_N` (`DEGRADED` vs `IMPACTED`), không tách được cạnh quan sát `observed_via: vpn-tunnel` theo đường đo (`tailscale` → `UNKNOWN`, `public` → giữ `DOWN`), không lưu lịch sử sự cố sau khi resolve và không thu hồi/sửa lại được tin triệu chứng đã bắn đi trước tin gốc. Engine giải quyết bằng đồ thị nhân quả DAG, Watermark theo nhánh, bảng `incidents` trên PostgreSQL 16 và thẻ Telegram sửa tại chỗ (`editMessageText`). |
| **Trình biên dịch Inventory & DAG (`src/tools/render_targets.py`)** | **Nhóm tự phát triển** | Sinh nguyên tử cấu hình `file_sd`, luật kiểm tra mất target `moni:target_expected` và đồ thị `.runtime/dag.json` (kiểm tra chu trình bằng thuật toán Kahn, đóng dấu `dag_version`) từ một nguồn sự thật duy nhất `inventory.yml`. |
| **Ứng dụng đối tượng `items-api` (tách repo độc lập `HuynhHa17/items-api`)** | Đối tượng được giám sát | Tách khỏi repo Moni để chứng minh hệ thống giám sát độc lập với mã ứng dụng: cung cấp `/livez`, `/readyz` (tách lỗi App với lỗi PostgreSQL), `/metrics` chuẩn RED và `/admin/fault` (chỉ mở nội bộ có token) để tạo lỗi lặp lại chính xác cho bộ đo. |
| **Trạm canh `deadman.py` & `Caddy` HTTPS trên AWS EC2** | Mở rộng miền Cloud thật | Một hệ thống giám sát chỉ nằm trên `VM1` sẽ câm lặng khi chính `VM1` hoặc điện/mạng phòng lab sập. `deadman.py` (~110 dòng stdlib Python trên EC2) nhận nhịp `Watchdog` mỗi phút và thăm dò ngược `VM2` qua Tailscale để báo động độc lập khi `VM1` chết, đồng thời EC2 đóng vai trò site Cloud thật trong mô hình Hybrid. |
| **Bộ tạo tải theo nhịp thực tế (`src/agents/traffic_gen.py`)** | Công cụ tạo nền đo | Mô phỏng lưu lượng người dùng có chu kỳ ngày/đêm (cao điểm, thấp điểm), nhiễu Poisson và đột biến ngắn hằng giờ để cửa sổ baseline 24–72 giờ có phương sai thực tế cho SLO và `z-score`. |
| **Bộ mô phỏng tầng vật lý DC (`src/dcsim`, `--profile sim`)** | Mô phỏng có kiểm soát | Đề bài cấm kết nối DCIM/thiết bị phòng máy thật khi chưa cấp phép. `dc-sim` phát giao thức `SNMP` (UPS-MIB, ENTITY-SENSOR-MIB, IF-MIB) và `Redfish` (PDU, BMC, PSU 2N, GPU) thật trên mạng để kiểm chứng chuỗi suy luận nguồn 2N và TTL pin. |

---

## 3. Nguồn Dữ liệu Thực nghiệm & Công khai

Hệ thống kết hợp **3 nguồn dữ liệu sạch, không chứa thông tin nhạy cảm hay credential sản xuất**:

1. **Chuỗi số liệu thực từ Lab Hybrid 3 máy (`Baseline 24–72 giờ` & `Live Fault Injection N = 20`):**
   - Thu thập liên tục từ `VM1`, `VM2` và `AWS EC2` dưới lưu lượng `traffic-gen` theo nhịp ngày/đêm.
   - Dùng để xác lập phân phối nền trong `docs/baseline.md` (tuân thủ nguyên tắc của đề bài: *không đặt ngưỡng tùy ý trước khi đo baseline*) và đo thời gian phát hiện thực tế (`eval_live.csv`), thời gian khôi phục CSDL (`restore_rto.csv`).
2. **Bộ dữ liệu công khai Numenta Anomaly Benchmark — NAB (`https://github.com/numenta/NAB`):**
   - Sử dụng nhóm chuỗi thời gian máy chủ/Cloud thực tế `realAWSCloudwatch` (`ec2_cpu_utilization_*`, `rds_cpu_utilization_*`, `elb_request_count_*`) kèm cửa sổ nhãn chuẩn `combined_windows.json` theo đúng gợi ý trong đề cương `N4.7`.
   - Công cụ `src/tools/nab_eval.py` tải/đọc dữ liệu từ thư mục đệm cục bộ (không commit dữ liệu NAB vào repo) để đối chứng khách quan Precision, Recall, F1 và độ trễ phát hiện giữa thuật toán `z-score` trượt 6 giờ của Moni với ngưỡng tĩnh.
3. **Dữ liệu mô phỏng phần cứng phòng máy (`dc-sim` SNMP & Redfish):**
   - Chỉ bật khi chạy `--profile sim`, gắn nhãn `simulated: true` và ghi rõ hậu tố `(mô phỏng)` trên thẻ Telegram cũng như dashboard `07 · Data Center Vật lý (Mô phỏng)`.
