# Kế Hoạch Triển Khai Nâng Cấp Hệ Thống `Moni-Prototype` (Bản Chốt Thực Thi)

Kế hoạch này hiện thực hóa **Bản đặc tả đóng băng v12** (`docs/correlation-design-v12.md`), tối ưu hóa đường găng để **2 thành viên có thể làm song song tối đa**:
- **Đường găng (`Critical Path`):** `Giai đoạn 0` $\to$ `PR 1` $\to$ `PR 2a` $\to$ `PR 2b` $\to$ `PR 5` (**~9 – 10 ngày**). `PR 5` chấm điểm bằng Mock Sentinel nên chỉ cần định dạng `GET /status` từ `PR 4 (phần 1)`, không chờ phần nối Cloud E2E.
- **Tổng khối lượng ước tính:** **~13 – 15 ngày công** (trong đó `PR 3` chạy song song được với `PR 2b`, và phần dịch vụ độc lập `sentinel/app.py` của `PR 4` làm được ngay sau `Giai đoạn 0`).

---

## Tổng Quan Khối Lượng & Đồ Thị Phụ Thuộc Giữa Các PR

| Chặng | Nội dung chính | Ước lượng | Phụ thuộc thật sự |
| :--- | :--- | :---: | :--- |
| **Giai đoạn 0** | Merge `HST-01` (`PR #168`), đưa đặc tả `v12` vào `docs/correlation-design-v12.md` & `ADR-05` | `0.5 buổi` | — |
| **PR 1** | Lõi đồ thị `dag.py` + `correlator.py` (`evaluate`, `attribute`) + 3 property tests *(song song: đồng đội viết `verify_ground_truth.py`)* | `1.5 – 2 ngày` | Giai đoạn 0 |
| **PR 2a** | Nền tảng Engine: `clock.py`, schema DB (`incidents`, `incident_episodes`, ...), `Watermark`, `Flap`, `TTL Forecaster`, `Sentinel Client` (fallback `UNKNOWN`) | `1.5 – 2 ngày` | PR 1 |
| **PR 2b** | Đầu ra & Chịu lỗi: `Notifier` (`editMessageText` + `429`), `Fail-Open WAL`, `Reconciler`, relay `Watchdog stage=engine`, `alertmanager.yml` & PromQL rules | `2 ngày` | PR 2a |
| **PR 3** | Giả lập Data Center (`dc-sim` nói `SNMP` + `Redfish HTTP` thật) & bảng sự cố trên Grafana *(chạy song song với PR 2b)* | `2 ngày` | `dc-sim`: PR 1<br>Grafana: PR 2a |
| **PR 4** | Dịch vụ `sentinel/app.py` trên VM `Azure B1s` + nối URL thật & `Azure Monitor Exporter` | `1.5 – 2 ngày` | `sentinel/app.py`: Giai đoạn 0<br>Nối E2E: PR 2b |
| **PR 5** | Khung phát lại tất định (`replay_eval.py`, `Mock Sink 429`, `Mock Deps`) & đo 6 KPI + 4 nhánh Ablation | `2 – 3 ngày` | PR 2b, PR 3, PR 4 (phần 1) |

```mermaid
flowchart LR
    P0["Giai đoạn 0"] --> P1["PR 1: DAG & Correlator"]
    P1 --> P2A["PR 2a: Schema & State"]
    P2A --> P2B["PR 2b: Notifier, WAL & Rules"]
    P1 --> P3["PR 3: DC Sim & Grafana"]
    P2A --> P3
    P0 --> P4A["PR 4 (phần 1): sentinel/app.py"]
    P4A --> P4B["PR 4 (phần 2): Nối Cloud E2E"]
    P2B --> P4B
    P2B --> P5["PR 5: Replay & 6 KPI"]
    P3 --> P5
    P4A --> P5
```

---

## Giai Đoạn 0 — Dọn Sạch Nhánh Nền & Đóng Băng Tài Liệu (`0.5 buổi`)

1. Kiểm tra nhanh trên `VM1` và **merge PR #168 (`feat/hst-01-host-down`)** vào `main`.
2. Đưa bản đặc tả thiết kế đóng băng `v12` vào `docs/correlation-design-v12.md` và thêm mục tóm tắt `ADR-05` vào `docs/architecture-decision.md` (ghi rõ luôn bảng nối nhiều–nhiều `incident_episodes` để hai tài liệu khớp khít).

---

## PR 1 — Lõi Đồ Thị Phụ Thuộc & Thuật Toán Nhân Quả (`1.5 – 2 ngày`)

- **Files tạo mới / cập nhật:**
  - `monitoring/webhook/core/dag.py` *(mới)*: Đỉnh, cổng vận hành (`ALL`, `ANY`, `K_OF_N(k)`), cạnh vận hành (`propagation_delay`, `ttl_query`) tách khỏi cạnh quan sát (`vpn-tunnel -> target`), thuật toán **Kahn** bắt chu trình và sinh mã `dag_version = sha256(canonical_dag)[:12]`.
  - `monitoring/webhook/core/correlator.py` *(mới)*: Hàm `evaluate(dag, obs)` (Bước A–B–C, $\text{TTL}(v) = t_{(j)}$, $d(v) \ge 1$ cho `DEGRADED`, bảng hợp nhất 9 dòng, `topology_mismatch`) và `attribute(dag, obs)` (`but-for` đặt $\text{obs}_{-r}(r) := \text{UP}$, $\text{obs}_{-r}(v) := \text{NONE}$ với $v \notin R$, loại $v = r$, kèm quy tắc thừa nguyên nhân).
  - `inventory.example.yml` & `scripts/render_targets.py`: Đọc khối `topology:` (tương thích ngược nếu chưa có), kiểm tra chu trình và xuất `.runtime/dag.json`.
  - `monitoring/webhook/tests/test_correlator.py` *(mới)* & `tests/test_render_targets.py`:
    - Unit test kịch bản `ups-b-down+ups-a-battery+vpn-split` và test từ chối chu trình.
    - **3 Property Tests** trên đồ thị ngẫu nhiên cố định seed: *(1) tính đơn điệu khi đặt $\text{obs}(v) = \text{NONE}$ cho mọi $v \notin R$* (tránh trường hợp $\text{obs}(v) = \text{UP}$ kích hoạt `topology_mismatch` trả `HEALTHY`), *(2) $v \ne r$*, *(3) phủ kín mọi cặp lỗi không phải gốc*.
- **Song song cho đồng đội:** Viết độc lập `scripts/verify_ground_truth.py` từ Mục 5 của `docs/correlation-design-v12.md` và chạy đối chiếu chéo với `test_correlator.py`.

---

## PR 2a — Nền Tảng Trạng Thái Engine: Clock, Schema, Watermark & Flap (`1.5 – 2 ngày`)

- **Files tạo mới / cập nhật:**
  - `monitoring/webhook/core/clock.py` *(mới)*: `RealClock` và `SimulatedClock`.
  - `monitoring/webhook/sql/schema.sql`, `monitoring/webhook/sql/schema_pg.sql` & `monitoring/webhook/storage/store.py`:
    - Giữ nguyên `episodes` và `events`; thêm 4 bảng: `dag_snapshots`, `incidents`, **`incident_episodes(incident_id, episode_id, role)`** (bảng nối nhiều–nhiều phục vụ đa sự cố) và `notifications` (`updated_at TIMESTAMPTZ`).
  - `monitoring/webhook/delivery/sentinel_client.py` *(mới)*: Gọi `GET /status` của `Sentinel`; khi chưa cấu hình hoặc không gọi được thì trả về **`UNKNOWN`** để không bị chặn bởi PR 4.
  - `monitoring/webhook/core/ttl_forecaster.py` *(mới)*: Hỏi `Prometheus HTTP API`; khi lỗi kết nối/API thì hạ cấp êm sang `TTL = ?` (không Fail-Open).
  - `monitoring/webhook/core/watermark.py` & `monitoring/webhook/core/flap.py` *(mới)*: Watermark cục bộ $W(I, t)$ trên $\mathcal{S}(I)$ (2 mốc chốt, trần `stabilized_by_timeout = true` tối đa `10m`) và `Flap Dampener` ($\ge 3$ lần đảo trong `10m`).
  - `monitoring/webhook/tests/test_watermark_flap.py` *(mới)*.

---

## PR 2b — Notifier, Fail-Open WAL, Reconciler, Relay Watchdog & Cấu Hình Cảnh Báo (`2 ngày`)

- **Files tạo mới / cập nhật:**
  - `monitoring/webhook/delivery/notifier.py` & `monitoring/webhook/storage/failopen.py` *(mới)*:
    - Gửi ngay (`0s`) + sửa tại chỗ qua `editMessageText` (`last_sent_hash`), `Token Bucket` theo `chat_id` (`1 tin/s`, `20 tin/phút`), gộp sửa `3–5s` và tôn trọng `429 retry_after`.
    - Đường thoát khẩn **`Fail-Open`** không chạm PostgreSQL: lọc trùng trong RAM + ghi `failopen.wal` kèm `message_id`.
    - **Quy tắc sống còn khi sập PostgreSQL:** Hai thao tác **(a) chuyển tiếp `Watchdog stage=engine` lên `Sentinel`** và **(b) cập nhật biến `engine_last_processed_timestamp_seconds`** hoàn toàn không chạm DB và **bắt buộc tiếp tục chạy bình thường ngay cả trong chế độ `Fail-Open`**. Heartbeat trên đường `public` gửi kèm `Authorization: Bearer` đọc từ file token (cùng token với `sentinel_token` của Alertmanager) (để `Sentinel` không khớp nhầm dòng 4 báo giả "Engine chết", lúc đó chỉ riêng `EngineFailOpen` báo lỗi DB là chính xác).
  - `monitoring/webhook/storage/reconciler.py`, `monitoring/webhook/engine.py` & `monitoring/webhook/app.py`:
    - Khởi động: đọc `failopen.wal` nâng cấp tin `[FAIL-OPEN]` bằng `editMessageText`, gọi `GET /api/v2/alerts` bù cảnh báo lỡ và kiểm tra chéo `up` trên Prometheus trước khi đóng cảnh báo cũ.
    - Mở rộng `/metrics` xuất `engine_last_processed_timestamp_seconds` và `moni_engine_failopen_total`.
  - `monitoring/alertmanager/alertmanager.yml` & `.github/workflows/ci.yml`:
    - Cấu hình Pure-Transport (`group_by: ['...']`, `group_wait: 0s`, `repeat_interval: 5m`), 2 route `Watchdog` tường minh và route đi vòng `EngineDown|EngineLagging|EngineFailOpen -> telegram-direct`.
    - Khai báo đủ 3 receivers: `engine` (`send_resolved: true`), `sentinel` (`credentials_file`), và **`telegram-direct` dùng `bot_token_file: /etc/alertmanager/telegram_bot_token`** (không lộ token trong Git). Trong `.github/workflows/ci.yml`, thêm bước tạo sẵn file token giả (`telegram_bot_token` và `sentinel_token`) vào thư mục tạm mount vào container trước khi chạy `amtool check-config`.
  - `monitoring/prometheus/rules/observability.yml` & `resources.yml`:
    - Đối chiếu thực tế `monitoring/prometheus/prometheus.yml` hiện đang đặt **`job_name: webhook`**: giữ nguyên nhãn `job="webhook"` (đồng thời tách `webhook` khỏi `ExporterDown` cũ vốn gửi ngược vào chính `webhook` đang chết!) để viết 3 rule đi thẳng đường vòng `telegram-direct`:
      1. **`EngineDown`:** `up{job="webhook"} == 0 or absent(up{job="webhook"})` *(bắt được cả trường hợp mất hẳn target khỏi scrape config)*.
      2. **`EngineLagging`:** `(time() - engine_last_processed_timestamp_seconds) > 300 and up{job="webhook"} == 1`.
      3. **`EngineFailOpen`:** `increase(moni_engine_failopen_total[5m]) > 0`.
    - Triển khai **Hysteresis 2 ngưỡng** bằng mẫu tự tham chiếu `ALERTS{alertname="...", alertstate="firing"}` kèm test `promtool`.
  - `monitoring/webhook/tests/test_engine_pipeline.py` *(mới)*.

---

## PR 3 — Giả Lập Data Center Giao Thức Thật (`SNMP` + `Redfish`) & Grafana (`2 ngày`)

*(Làm song song được với PR 2b ngay khi xong PR 1 & PR 2a)*
- **Files tạo mới / cập nhật:**
  - `dc-sim/` *(mới)*: Trả lời **SNMP UDP thật** (`UPS-MIB` qua `prom/snmp-exporter`) và **DMTF Redfish HTTP thật** (qua Redfish Exporter, `scrape_interval: 30s–60s`) kèm CLI gạt lỗi mất 1 nguồn `2N`, xả pin đếm ngược, sập nguồn và chèn độ trễ phản hồi.
  - `monitoring/compose.yaml`, `monitoring/prometheus/prometheus.yml` & `monitoring/prometheus/rules/dc.yml`.
  - Cập nhật Grafana dashboard đọc trực tiếp bảng `incidents` và `incident_episodes` từ PostgreSQL 16.

---

## PR 4 — Trạm Canh Độc Lập `Azure Sentinel` & Miền Cloud (`1.5 – 2 ngày`)

*(Phần dịch vụ `sentinel/app.py` khởi công được ngay sau Giai đoạn 0)*
- **Files tạo mới / cập nhật:**
  - `sentinel/app.py`, `sentinel/compose.yaml` & `sentinel/tests/test_sentinel.py` *(mới)*: Nhận heartbeat `2 chặng × 2 đường` (ngưỡng `180s`), probe `VM2` qua Tailscale, mở `GET /status` có Bearer token trên đường `public`, chạy bảng quyết định tuần tự 9 dòng và bắn đồng thời `Telegram` + `Discord Webhook`.
  - Sau khi xong PR 2b: nối URL thật vào `sentinel_client.py` và cấu hình `Azure Monitor Exporter` trên `VM1` lấy `CPU Credits` & `VmAvailabilityMetric`.

---

## PR 5 — Khung Phát Lại Tất Định & Chấm Điểm 6 KPI (`2 – 3 ngày`)

- **Files tạo mới / cập nhật:**
  - `evaluation/mock_sink.py`, `evaluation/mock_deps.py` & `evaluation/compile_baseline.py` *(mới)*.
  - `scripts/replay_eval.py` & `evaluation/scenarios/*.jsonl` *(mới)*: Kiểm chứng đáp án bằng `verify_ground_truth.py`, dời mốc giờ `now_t0 + offset`, gửi lặp `endsAt = now + 2m` mỗi `15–30s`, chèn nhiễu chung `seed`, `kill/restart` ở mốc `crash_engine_at`, ghi lại **CPU và RAM** máy chạy test và xuất bảng **6 KPI** qua `Baseline`, `Proposed` và **4 nhánh Ablation** ($\ge 3$ seeds).
