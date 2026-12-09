# Kế Hoạch Triển Khai Nâng Cấp Hệ Thống `Moni-Prototype` (Đã Cập Nhật Sau `CLN-01 → CLN-07`)

> **Trạng thái hiện tại (09/12/2026):** Các chặng **Giai đoạn 0, PR 1, PR 2a, PR 2b, PR 3, PR 4** và toàn bộ đợt tinh gọn **`CLN-01 → CLN-07` ([ADR-06](../architecture-decision.md))** đã hoàn thành. Các thành phần trùng lặp với Prometheus, Alertmanager và Grafana đã được trả về cho công cụ gốc; danh sách file dưới đây phản ánh đúng các module đang tồn tại trong kho mã. Chặng tiếp theo sau `CLN-07` là bộ đo tự động, `HOST-01` (số liệu lớp vật lý thật từ laptop) và `CLD-AWS` (CloudWatch).

---

## Tổng Quan Các Chặng Triển Khai

| Chặng | Nội dung chính (sau tinh gọn ADR-06) | Trạng thái |
| :--- | :--- | :---: |
| **Giai đoạn 0** | Merge `HST-01`, đưa đặc tả `v12` vào `docs/designs/correlation-design-v12.md` & `ADR-05` | Đã xong |
| **PR 1** | Lõi đồ thị `src/engine/core/dag.py` + `src/engine/core/correlator.py` (`evaluate`, `attribute`, `format_ttl`) + 3 property tests | Đã xong |
| **PR 2a** | Nền tảng Engine: `src/engine/core/clock.py`, schema DB (`incidents`, `incident_episodes`, `dag_snapshots`, `notifications`), `src/engine/core/watermark.py` | Đã xong |
| **PR 2b** | Đầu ra & Chịu lỗi: `src/engine/delivery/notifier.py` (`editMessageText` + `429`), `src/engine/storage/reconciler.py`, `deploy/vm1-monitoring/alertmanager/alertmanager.yml` & PromQL rules (`keep_firing_for`, `ttl_seconds`, `EngineFailOpenRelay`) | Đã xong |
| **PR 3** | Mô phỏng Data Center (`deploy/dc-sim/` dưới `--profile sim`, `deploy/inventories/inventory.sim.example.yml`) & dashboard Grafana `deploy/vm1-monitoring/grafana/dashboards/incidents.json` | Đã xong |
| **PR 4** | Công tắc người chết ngoài miền lỗi `src/agents/deadman.py` trên EC2 (`CLN-03`) & suy luận `observed_via: vpn-tunnel` → `UNKNOWN` | Đã xong |
| **CLN-01 → 07** | Trả chống nhấp nháy, Fail-Open, tính TTL, công tắc người chết và tra cứu lịch sử về Prometheus / Alertmanager / Grafana; tách `sim` profile; cập nhật kiến trúc | Đã xong |
| **Bước kế tiếp** | Bộ đo tự động đối chứng với Alertmanager thuần, `HOST-01` (laptop điện / pin / GPU / VM) và `CLD-AWS` (CloudWatch) | Kế tiếp |

```mermaid
flowchart LR
    P0["Giai đoạn 0"] --> P1["PR 1: DAG & Correlator"]
    P1 --> P2A["PR 2a: Schema & Watermark"]
    P2A --> P2B["PR 2b: Notifier, Reconciler & Rules"]
    P1 --> P3["PR 3: DC Sim (--profile sim) & Grafana"]
    P2A --> P3
    P2B --> P4["PR 4: Deadman EC2 & VPN Cloud"]
    P3 --> CLN["CLN-01 -> CLN-07 (ADR-06)"]
    P4 --> CLN
    CLN --> NEXT["Bộ đo KPI, HOST-01 & CLD-AWS"]
```

---

## Chi Tiết Các Module Đang Vận Hành Theo Từng Chặng

### PR 1 — Lõi Đồ Thị Phụ Thuộc & Thuật Toán Nhân Quả

- `src/engine/core/dag.py`: Đỉnh, cổng vận hành (`ALL`, `ANY`, `K_OF_N(k)`), cờ `simulated` (`CLN-06`), cạnh vận hành tách khỏi cạnh quan sát (`observed_via: vpn-tunnel`), thuật toán **Kahn** bắt chu trình và sinh mã `dag_version = sha256(canonical_dag)[:12]`.
- `src/engine/core/correlator.py`: Hàm `evaluate(dag, obs)` (Bước A–B–C, $\text{TTL}(v) = t_{(j)}$, $d(v) \ge 1$ cho `DEGRADED`, bảng hợp nhất 9 dòng, `topology_mismatch`), `attribute(dag, obs)` (`but-for` đa gốc kèm quy tắc thừa nguyên nhân) và `format_ttl`.
- `deploy/inventories/inventory.example.yml`, `deploy/inventories/inventory.sim.example.yml` & `src/tools/render_targets.py`: Biên dịch khối `topology:` thành `.runtime/dag.json` cùng các file target `file_sd` và `expected.rules.yml`.
- `src/engine/tests/test_correlator.py` & `tests/test_render_targets.py`: Unit tests đa gốc và 3 property tests trên đồ thị ngẫu nhiên cố định seed.

### PR 2a — Nền Tảng Trạng Thái Engine: Clock, Schema & Watermark

- `src/engine/core/clock.py`: `RealClock` và `SimulatedClock`.
- `src/engine/sql/schema.sql`, `src/engine/sql/schema_pg.sql` & `src/engine/storage/store.py`: Bảng `episodes`, `events`, `dag_snapshots`, `incidents`, `incident_episodes(incident_id, episode_id, role)` và `notifications`.
- `src/engine/core/watermark.py` & `src/engine/tests/test_watermark.py`: Watermark cục bộ $W(I, t)$ chỉ chờ các nguồn trên nhánh sự cố $\mathcal{S}(I)$ (`prometheus` 30s, `oob` 90s), hai mốc chốt (`root_locked_at`, `impact_locked_at`) và trần `10m` (`stabilized_by_timeout`).

### PR 2b — Notifier, Reconciler, Alertmanager & Rules Prometheus

- `src/engine/delivery/notifier.py`, `src/engine/delivery/payload.py` & `src/engine/delivery/metrics.py`: Gửi ngay (`0s`) + sửa tại chỗ qua `editMessageText` (`last_sent_hash`), `Token Bucket` theo `chat_id`, gộp sửa `3–5s` và tôn trọng `429 retry_after`.
- `src/engine/storage/reconciler.py`, `src/engine/engine.py` & `src/engine/app.py`: Đồng bộ `GET /api/v2/alerts` lúc khởi động, kiểm tra chéo `up == 1` trên Prometheus trước khi đóng sự cố cũ, trả HTTP 500 khi lỗi CSDL để Alertmanager tự gửi lại (`CLN-02`), và đọc `ttl_seconds` từ annotation của cảnh báo `buffering` (`CLN-04`).
- `deploy/vm1-monitoring/alertmanager/alertmanager.yml` & `.github/workflows/ci.yml`: Pure-Transport (`group_by: ['...']`, `group_wait: 0s`, `repeat_interval: 5m`), hai route `Watchdog` (`deadman` với `continue: true`, rồi `engine`), và các route đi vòng `telegram-direct` cho `EngineDown`, `EngineLagging` và `EngineFailOpenRelay`.
- `deploy/vm1-monitoring/prometheus/rules/observability.yml`, `deploy/vm1-monitoring/prometheus/rules/availability.yml`, `deploy/vm1-monitoring/prometheus/rules/resources.yml`, `deploy/vm1-monitoring/prometheus/rules/anomaly.yml` & `deploy/vm1-monitoring/prometheus/tests/failopen.test.yml`, `deploy/vm1-monitoring/prometheus/tests/keep_firing.test.yml`: Tự giám sát Engine, chuyển tiếp Fail-Open trên chuỗi `ALERTS` (`CLN-02`), hysteresis 2 ngưỡng và `keep_firing_for` chống nhấp nháy tại nguồn (`CLN-01`).
- `src/engine/tests/test_engine_pipeline.py`: Bộ kiểm thử tích hợp toàn luồng của Engine.

### PR 3 — Mô Phỏng Data Center (`--profile sim`) & Dashboard Sự Cố Grafana

- `deploy/dc-sim/` (`deploy/vm2-workload/compose.yaml`, `deploy/vm1-monitoring/compose.yaml` với `profiles: ["sim"]`, `CLN-06`): Mô phỏng chuỗi nguồn `mains → ups → pdu → dc01-srv01`, switch và cảm biến tủ rack qua giao thức **SNMP UDP** và **DMTF Redfish HTTP**, đi kèm rule `deploy/vm1-monitoring/prometheus/rules/dc.yml` và test `deploy/vm1-monitoring/prometheus/tests/dc.test.yml`.
- `deploy/vm1-monitoring/grafana/dashboards/incidents.json` & `tests/test_dashboard.py`: Dashboard **Sự cố gốc và vùng ảnh hưởng** đọc trực tiếp PostgreSQL 16 và hỗ trợ xuất CSV qua *Inspect → Data* (`CLN-05`).

### PR 4 — Công Tắc Người Chết `deadman` Trên EC2 & Nhánh Cloud

- `src/agents/deadman.py`, `deploy/ec2-cloud/moni-deadman.service`, `deploy/ec2-cloud/deadman.env.example`, `deploy/ec2-cloud/tests/test_deadman.py` & `deploy/ec2-cloud/deadman.md`: Dịch vụ nhận `POST /ping` có Bearer token trên EC2 ngoài miền lỗi phòng lab; quá 3 phút mất nhịp `Watchdog` thì gửi cảnh báo Telegram và báo phục hồi khi có nhịp trở lại (`CLN-03`).
- `deploy/vm1-monitoring/prometheus/rules/cloud.yml` & `deploy/vm1-monitoring/prometheus/tests/cloud.test.yml`: Rule `VpnTunnelDown` kết hợp cạnh `observed_via: vpn-tunnel` trong DAG để mọi mục tiêu phía sau đường hầm đang đứt được suy luận thành `UNKNOWN`, không báo giả `DOWN`.
