# Quyết định kiến trúc

Cập nhật ngày 09/12/2026 (thêm ADR-06). Quyết định thiết kế không đồng nghĩa
đã triển khai trên VM; bằng chứng chạy thật nằm ở `docs/e2e/acceptance-tests.md` và
các file `docs/e2e/` (`container-e2e-check.md`, `container-memory-e2e-check.md`,
`cpu-e2e-check.md`, `disk-e2e-check.md`, `history-e2e-check.md`).

## ADR-01 — Hai VM cá nhân, ba VM tích hợp ở M3

Mỗi thành viên dùng VM1 Monitoring và VM2 Workload để làm việc độc lập.
VM1 tập trung các thành phần giám sát/lịch sử, tách khỏi nơi gây lỗi.
VM3 chỉ thêm tại lab tích hợp để kiểm thử nhiều host, cô lập nhãn/cảnh báo
và khả năng tiếp tục quan sát workload còn lại khi tắt một VM.

VM3 dùng cùng `deploy/vm2-workload/compose.yaml`, inventory/IP/host riêng. Không tách
Grafana sang VM riêng hoặc sao chép stack thành cấu hình khác. Cả ba VM
có thể vẫn chia sẻ laptop nên không tạo HA; thêm VM tăng tài nguyên cần cấp.

## ADR-02 — Lịch sử CLI/CSV, Webhook nội bộ

Alertmanager POST các alert vào Webhook trong Docker network VM1; receiver
ghi SQLite trên volume. HIS-07 cung cấp CLI xem/xuất CSV cho người quản trị.
Ô lịch sử trên sơ đồ là chức năng CLI/CSV, không phải trang HTML cho Viewer.
Không publish cổng Webhook/SQLite; quyền và đường mạng thật phải kiểm chứng
tại ALT-09/SEC-01 khi thêm thành phần.

Một lần phát sinh nhận dạng bằng fingerprint/bộ nhãn và startsAt. Tách
thời điểm nguồn/nhận, xử lý firing/resolved từng alert, notification lặp
không tạo episode mới và sự kiện đến muộn không làm lùi trạng thái đã biết.
Không tự tạo thời điểm khôi phục hoặc suy healthy vì mất dữ liệu.

## ADR-03 — Job chung, kiểm tra theo tầng và ức chế có bằng chứng

Job `node`/`http` dùng nhãn host/environment, HTTP thêm service. `.env` riêng
được render thành file_sd JSON; Compose không nội suy file Prometheus khác.
M0 cập nhật đồng thời config, rule và dashboard; label cũ không được viết
lại trong lịch sử. cAdvisor/podinfo/host probe sẽ dùng cùng quy tắc nhãn.

HTTP probe phải thể hiện hợp đồng endpoint thật: health tĩnh Nginx chỉ
chứng minh Nginx trả nội dung đó. M2 thêm endpoint ứng dụng qua Nginx và
metric podinfo, dùng module Blackbox riêng khi body/điều kiện khác nhau.
Dashboard mục tiêu gồm Tổng quan, Host, Container và Service (traffic,
errors, latency, saturation); no-data là unknown.

HostDown cần reachability độc lập đã kiểm tra, không đồng nhất node up=0
với VM tắt. INH-01 chỉ thêm quan hệ ức chế sau test, giới hạn đúng host/
environment/service/container; lỗi riêng ở host khác không bị che.
Alert bị ức chế vẫn có thể firing, không phải bằng chứng đã phục hồi.

CPU/disk/for khởi đầu là provisional, bắt đầu baseline từ M0/M1 và chốt
ở BSL-01 với mentor/UTH. `predict_linear` minh họa ngoại suy disk với guard
dữ liệu/xu hướng; NAB ngoại tuyến tùy chọn, không thay metric lab thật.

## ADR-04 — Nâng cấp nền tảng chuẩn Production và lộ trình Pha A → Pha B (28/11/2026)

Nhằm đáp ứng nghiệm thu UTH–VNPT (giữa tháng 01/2027) mà không tạo ngõ cụt khi
mở rộng lên hạ tầng doanh nghiệp, nhóm chốt 6 quyết định bổ sung:

1. **ADR-04.1 — Inventory & bộ nhãn chuẩn:** Tách `inventory.yml` (gitignored,
   mẫu ở `deploy/inventories/inventory.example.yml`) khai báo target theo profile (`node`, `http`,
   `cadvisor`, `snmp`, `redfish`); giữ tương thích ngược `.env` qua
   `src/tools/render_targets.py`. Mọi target đều có bộ nhãn `environment`, `site`,
   `rack`, `team`, `host`, `target_id`. Luật `TargetMissing` so khớp theo
   `(job, host, target_id)` để không bị che khi một host có nhiều target cùng job.
2. **ADR-04.2 — Kho lịch sử PostgreSQL 16 (chốt):** Triển khai `postgres:16-alpine`
   nội bộ trong Docker network VM1 cho `webhook` (`WEBHOOK_DSN`) và Grafana
   native PostgreSQL datasource (`postgres-history`), bỏ giới hạn khóa file của
   SQLite. Giữ nguyên schema `episodes`/`events` (khóa `fingerprint + starts_at`),
   tra cứu sự cố và xuất CSV qua dashboard **Sự cố gốc và vùng ảnh hưởng**
   (`Inspect → Data`, thay CLI xuất CSV cũ ở CLN-05), và giữ backend SQLite nhẹ
   cho unit test cục bộ không cần dịch vụ ngoài.
3. **ADR-04.3 — Tách Pha A (2 VM lõi) → Pha B (VM Cloud & DC giả lập):** Hoàn
   thiện trọn vẹn toàn bộ lớp lõi trên 2 VM cục bộ (nền, `podinfo` + SLO burn
   rate, Container, Dự báo Disk 4-guard, Alertmanager Telegram + Inhibition +
   Watchdog, Dashboard Lịch sử, Fault Harness, SEC-01, Backup/Restore) trước khi
   mở rộng sang `VM Cloud` (qua WireGuard/Tailscale, cấm mở public `9100`, đặt
   dịch vụ nhận Heartbeat khác miền lỗi vật lý) và `DC giả lập` (SNMP UPS/PDU +
   Redfish BMC).
4. **ADR-04.4 — Tự giám sát VM1 & TSDB có trần:** Bổ sung `node-exporter` nội
   bộ trên VM1 (`host="monitoring-vm1"`), scrape `/metrics` của `webhook` và
   `alertmanager`, đặt giới hạn tài nguyên container (`mem_limit`/`cpus`) và giữ
   TSDB `60d` kèm trần `5GB`.
5. **ADR-04.5 — Cảnh báo 4 tầng:** Ngưỡng tĩnh/lỗi cứng → Mất dữ liệu &
   Self-Health → Triệu chứng dịch vụ (SLO Burn Rate có low-traffic guard) → Dự
   báo cạn kiệt (`predict_linear` 4-guard).
6. **ADR-04.6 — Kiểm chứng CI tự động:** Mọi commit/PR chạy tự động `unittest`,
   `docker compose config -q`, `promtool check/test rules` và `amtool check-config`.

## ADR-05 — DAG Compiler, Correlation Engine và Trạm canh Cloud ngoài miền lỗi (06/12/2026, chuẩn hóa sang AWS EC2 tại ADR-06)

Đặc tả đầy đủ, đóng băng ở bản v12: `docs/designs/correlation-design-v12.md`. Kế hoạch
triển khai gồm Giai đoạn 0 và các PR 1, 2a, 2b, 3, 4, 5. ADR này ghi các quyết
định chính để đối chiếu nhanh.

1. **ADR-05.1 — Ba thành phần do nhóm tự phát triển:** `render_targets.py` biên
   dịch khối `topology:` trong `inventory.yml` thành DAG (kiểm tra chu trình bằng
   Kahn, `dag_version = sha256(canonical_dag)[:12]`); `webhook` nâng cấp thành
   Correlation & Blast Radius Engine; trạm canh ngoài miền lỗi trên 1 VM Cloud (`AWS EC2 t3.micro/t4g.micro`, thay cho bản phác thảo Azure `B1s` ban đầu), nằm ngoài miền lỗi của phòng lab.
2. **ADR-05.2 — Alertmanager chỉ vận chuyển:** `group_by: ['...']`,
   `group_wait: 0s`, không dùng `inhibit_rules`. Engine gom sự cố, tính vùng ảnh
   hưởng và gửi Telegram (gửi ngay, sau đó sửa tin bằng `editMessageText`).
   Thay phần ức chế tĩnh của ADR-03 (INH-01) và ADR-04.3. `inhibit_rules` chỉ còn
   trong nhánh Baseline khi đánh giá, sinh tự động từ cùng `dag_version`.
3. **ADR-05.3 — Vùng ảnh hưởng 4 mức trên logic 3 giá trị:** `IMPACTED`,
   `DEGRADED`, `AT_RISK(TTL)`, `UNKNOWN`. Tách cạnh vận hành (cổng `ALL`, `ANY`,
   `K_OF_N`) khỏi cạnh quan sát (`vpn-tunnel`). Quy thuộc nhiều gốc bằng phép thử
   `but-for`. Giữ nguyên tắc ADR-02: mất dữ liệu không suy ra đã khỏe.
4. **ADR-05.4 — Watermark theo nhánh sự cố:** chỉ chờ độ trễ của các nguồn trên
   nhánh liên quan (Prometheus 30s, SNMP/Redfish 90s, AWS CloudWatch API 300s), trần
   chờ 10 phút kèm cờ `stabilized_by_timeout`.
5. **ADR-05.5 — Tự giám sát ngoài miền lỗi:** Watchdog gửi 2 chặng (`am`,
   `engine`) × 2 đường (`tailscale`, `public`) lên Sentinel, cộng probe VM2 qua
   VPN; bảng suy luận 9 dòng. Thay dịch vụ nhận heartbeat đơn kênh của ADR-04.3.
   Rule `EngineDown`, `EngineLagging`, `EngineFailOpen` đi thẳng
   `telegram-direct`. Khi PostgreSQL lỗi, Engine chuyển sang chế độ dự phòng
   ghi WAL cục bộ kèm `message_id` nhưng vẫn relay Watchdog và cập nhật
   `engine_last_processed_timestamp_seconds` *(cơ chế Sentinel và Fail-Open WAL
   này sau đó được tinh gọn ở ADR-06)*.
6. **ADR-05.6 — Lược đồ lịch sử mở rộng:** giữ nguyên `episodes`/`events`
   (ADR-04.2); thêm `dag_snapshots`, `incidents`, `notifications` và bảng nối
   nhiều–nhiều `incident_episodes(incident_id, episode_id, role)` để một
   episode thuộc được nhiều sự cố đồng thời. Bảng `incident_episodes` chưa có
   trong đặc tả v12; ADR này là nguồn chốt.

Các điểm bổ sung khi triển khai, chưa có trong đặc tả v12:

- `alertmanager.yml` mẫu trong đặc tả route tới `telegram-direct` nhưng chưa
  khai báo receiver này; khi triển khai phải khai báo với `bot_token_file`
  (CI dùng file token giả) để `amtool check-config` hợp lệ.
- Rule `EngineFailOpen` dựa trên `moni_engine_failopen_total`; `EngineDown` thêm
  `absent(...)` và dùng đúng tên job đang có trong `prometheus.yml`.
- Nhịp tim `stage=engine` trên đường `public` phải gửi kèm Bearer token như
  Alertmanager, nếu không Sentinel sẽ luôn thấy `engine-public` mất nhịp.

## ADR-06 — Trả grouping / Fail-Open / chống nhấp nháy về Prometheus + Alertmanager (09/12/2026, CLN-01 → CLN-07)

Căn cứ góp ý mentor VNPT (11/11 và 24/11: *"tránh trùng lặp với các chức năng sẵn có của Prometheus, Grafana và Alertmanager"*, *"làm rõ những nội dung nhóm sẽ nghiên cứu và phát triển"*) và góp ý đàn anh (webhook/CSDL làm ở mức vừa đủ, tách bạch dữ liệu mô phỏng), nhóm thực hiện đợt tinh gọn `CLN-01 → CLN-07`:

1. **Nguyên tắc phân vai:** Việc gì Prometheus, Alertmanager hoặc Grafana làm được bằng cấu hình chuẩn thì trả về cho chúng; Engine (`src/engine`, giảm còn ~3.540 dòng Python / 14 module, riêng `engine.py` 952 dòng) chỉ giữ 4 phần không công cụ sẵn có nào làm được: **DAG + suy luận nhân quả (`IMPACTED` / `DEGRADED` / `AT_RISK` / `UNKNOWN`) + Watermark theo nhánh sự cố + bảng `incidents` + thẻ Telegram tự sửa tại chỗ (`editMessageText`)**.
2. **Các thành phần đã chuyển giao hoặc tách khỏi luồng chính:**
   - **CLN-06 (Mô phỏng DC ra profile `sim`):** `dc-sim` và `redfish-exporter` chỉ chạy khi bật `--profile sim` cùng `deploy/inventories/inventory.sim.example.yml`; mọi node giả gắn `simulated: true` và hiện hậu tố `(mô phỏng)` trên thẻ Telegram. Luồng mặc định (`deploy/inventories/inventory.example.yml`) chỉ giám sát hạ tầng thật.
   - **CLN-03 (Chốt hạ tầng Cloud trên AWS EC2 + Caddy HTTPS + `deadman` chuẩn):** Gỡ toàn bộ dịch vụ Sentinel đa chặng và cấu hình phác thảo cũ; triển khai thực tế trên **AWS EC2** gồm `items-api` (`memory` mode) sau `Caddy` HTTPS công cộng (`path=public`), `cloudwatch-exporter` (`StatusCheckFailed`, `CPUCreditBalance`, `path=public_api`) và `src/agents/deadman.py` nhận `Watchdog` (`POST /ping`, quá 3 phút mất nhịp thì thăm dò ngược `VM2` qua Tailscale và báo Telegram). Khi `VpnTunnelDown` firing, chỉ các tín hiệu đi qua `path=tailscale` bị ép về `UNKNOWN`, còn tín hiệu độc lập qua `public`/`public_api` giữ nguyên trạng thái để vẫn phát hiện được khi EC2 sập thật.
   - **CLN-02 (Fail-Open bằng rule Prometheus thay cho code Python + WAL):** Xoá toàn bộ nhánh Fail-Open ghi/phát lại WAL trong Engine; thay bằng rule `EngineFailOpenRelay` trên chuỗi `ALERTS` của Prometheus kết hợp route `telegram-direct` của Alertmanager. Lỗi CSDL trong một batch khi Engine còn sống trả HTTP 500 để Alertmanager tự gửi lại.
   - **CLN-01 (Chống nhấp nháy bằng `keep_firing_for`):** Xoá bộ đếm nhấp nháy và cờ `[FLAPPING]` trong Engine; đặt `keep_firing_for: 1m` cho các rule lỗi cứng/mất thu thập và `5m` cho `HostHighCpu` cùng các rule `*Anomaly` trên Prometheus.
   - **CLN-04 (Tính TTL ngay trong rule Prometheus):** Xoá module gọi HTTP API Prometheus từ Engine để hỏi TTL; các rule `moni_state: buffering` (`UpsOnBattery`, `UpsBatteryLow`) gắn sẵn annotation `ttl_seconds`, Engine đọc từ payload và trừ lùi thời gian đã trôi.
   - **CLN-05 (Bỏ CLI tra cứu lịch sử riêng):** Xoá CLI đọc/xuất CSV trong container webhook; người trực xem lịch sử sự cố, vùng ảnh hưởng, cảnh báo thành phần và xuất CSV qua *Inspect → Data* ngay trên dashboard Grafana **Sự cố gốc và vùng ảnh hưởng** (`/d/moni-incidents/`).
3. **Các đánh đổi kỹ thuật được ghi nhận rõ:**
   - **Đánh đổi của CLN-01 (`keep_firing_for`):** Thời điểm cảnh báo resolve và báo phục hồi trên thẻ Telegram trễ thêm đúng bằng `keep_firing_for` (`1m` hoặc `5m`). Khi đo KPI *"thời gian ghi nhận phục hồi"*, bộ đo phải trừ khoảng giữ `keep_firing_for` này.
   - **Đánh đổi của CLN-02 (`EngineFailOpenRelay`):** Khi Engine chết, người trực nhận tin thô `[FAIL-OPEN]` gom mỗi phút một tin qua `telegram-direct` (chưa tương quan gốc). Khi Engine sống lại, Alertmanager gửi lại cảnh báo theo `repeat_interval` (`5m`) và Engine tạo thẻ sự cố mới; tin thô `[FAIL-OPEN]` đã gửi trước đó **không** được sửa tại chỗ thành thẻ sự cố nữa. Đánh đổi này chấp nhận được vì đây là đường dự phòng hiếm khi chạy, đổi lại loại bỏ hoàn toàn rủi ro ghi đĩa `fsync`, phát lại WAL và bộ chống trùng trong RAM.
   - **Đánh đổi của CLN-04 (`ttl_seconds` trong annotation):** Con số dự phòng từ Prometheus chỉ được cập nhật lại mỗi khi Alertmanager gửi mới hoặc gửi lặp (`repeat_interval: 5m`); khoảng giữa hai lần gửi, Engine đếm lùi tuyến tính `TTL = ttl_seconds − (now − last_received_at)`. Nếu tốc độ xả pin thay đổi giữa chu kỳ, giá trị mới sẽ cập nhật ở lần gửi lặp kế tiếp (hoặc ngay khi `UpsBatteryLow` kích hoạt). Khi annotation thiếu hoặc không phải số, Engine hiển thị `TTL = ?` nhưng node phụ thuộc vẫn giữ nguyên mức `AT_RISK`.
