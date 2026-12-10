# Danh mục cảnh báo (ALT-08)

Mỗi cảnh báo có `summary`, `description`, `action`, `dashboard` và `runbook`.
Ngưỡng và `for` là giá trị khởi đầu cho lab, chốt lại ở BSL-01.

Mỗi mục bên dưới có dòng **Cơ sở tham số** cho biết ngưỡng và `for` lấy từ đâu:

- **C** (chuẩn): theo tài liệu công khai, có ghi nguồn.
- **S** (suy ra): tính từ cấu hình của chính hệ thống, có ghi phép tính.
- **Đ** (đặt tạm): chưa có số liệu, chờ baseline/EVAL. Không đổi các giá trị này trước khi đo.

Nhãn `moni_state` (COR-04) cho Correlation Engine biết tín hiệu thuộc loại nào:

| `moni_state` | Ý nghĩa | Engine xử lý | Cảnh báo |
|---|---|---|---|
| `down` | Thiết bị/dịch vụ sập | `obs = DOWN`, lan truyền theo sơ đồ, có vùng ảnh hưởng | HostDown, ContainerDown, ServiceHttpDown |
| `unknown` | Mất số liệu đo | `obs = UNKNOWN` tại đúng node mất đo (ExporterDown gắn `node` theo exporter) | ExporterDown, ProbeScrapeFailed, TargetMissing |
| `buffering` | Đang chạy dự phòng (pin UPS) | `obs = BUFFERING`, tính `TTL` | UpsOnBattery, UpsBatteryLow |
| `anomaly` | Bất thường nhưng chưa sập | Không vào `obs`, không lan truyền; gộp vào sự cố đang mở nếu node nằm trong nhánh của gốc, nếu không thì mở thẻ "Bất thường" riêng | ServerPsuRedundancyLost, RackTempHigh, RackHumidityOutOfRange, Gpu*, SwitchPortDown, HostHighCpu, HostHighMemory, Filesystem*, ContainerHighMemory, ServiceSlo*, \*Anomaly (z-score), rule tự giám sát Prometheus/Alertmanager |

Rule nào không có nhãn `moni_state` sẽ bị Engine coi là `down`; đồng thời nhãn `type` (`service` | `collection` | `noise`, MON-02) phân loại rõ lỗi dịch vụ, lỗi kênh thu thập và cảnh báo nhiễu/tài nguyên sớm. `tests/test_alert_rules.py` kiểm tra bắt buộc cả hai nhãn trên toàn bộ tập luật.

| Cảnh báo | Loại (`type`) | Mức độ | Điều kiện | for | Đối tượng (nhãn) |
|---|---|---|---|---|---|
| ServiceHttpDown | `service` | critical | `probe_success == 0` và `up{job="http"} == 1` | 1m | host, service, instance |
| HostDown | `service` | critical | `probe_success{job="icmp"} == 0` và `up{job="icmp"} == 1` | 1m | host, instance |
| ServiceSloFastBurn | `service` | critical | `slo:http_error_ratio` (5m & 1h) > 1.44% (`14.4x`), lưu lượng > 0.2 req/s, `up{job=~"shop-api\|items-api"} == 1` | 2m | host, service, role, instance |
| ServiceSloSlowBurn | `service` | warning | `slo:http_error_ratio` (30m & 6h) > 0.6% (`6x`), lưu lượng > 0.2 req/s, `up{job=~"shop-api\|items-api"} == 1` | 15m | host, service, role, instance |
| ContainerDown | `service` | warning | Container trong inventory không có `container_last_seen` mới trong 60 giây, trong khi cAdvisor trên host `up = 1` | 1m | host, project, service |
| ContainerHighMemory | `noise` | warning | working set > 70% finite memory limit, cAdvisor trên host `up = 1` | 2m | host, project, service, name |
| HostHighCpu | `noise` | warning | Hysteresis: bật khi CPU host > 85% (trung bình 2 phút), giữ firing tới khi < 75% (tự tham chiếu `ALERTS{alertstate="firing"}`) | 3m | host, instance |
| HostHighMemory | `noise` | warning | RAM đã dùng (`1 − MemAvailable/MemTotal`) > 90% | 3m | host, instance |
| HostRebooted | `noise` | info | `max_over_time − min_over_time` của `node_boot_time_seconds` trong 15m > 60s | 0 | host, instance |
| FilesystemAlmostFull | `noise` | warning | `1 − avail/size` > 90% | 2m | host, mountpoint, device |
| FilesystemInodesAlmostFull | `noise` | warning | `1 − files_free/files` > 90% | 2m | host, mountpoint, device |
| MainsPowerLost | `service` | critical | mọi UPS cùng `site` có `ups_output_source` 5 (battery) hoặc 2 (none), và ít nhất 1 UPS đang chạy pin hoặc pin cạn | 0s | site (nếu có), node=`mains` |
| UpsOutputLost | `service` | critical | `ups_output_source{job="snmp"} == 2` (none) | 30s | host (= node UPS), instance |
| UpsOnBattery | `service` | warning | `ups_output_source{job="snmp"} == 5` (battery) | 30s | host, instance |
| UpsBatteryLow | `service` | critical | `ups_battery_status{job="snmp"} == 3` (low) | 30s | host, instance |
| PduNoOutput | `service` | critical | `redfish_pdu_power_on == 0` hoặc điện áp đầu vào PDU = 0 V | 30s | host (= node PDU), instance, pdu |
| ServerPowerOff | `service` | critical | `redfish_system_power_on == 0` | 30s | host (= node máy chủ), instance, system |
| ServerPsuRedundancyLost | `service` | warning | `redfish_psu_input_ok == 0` khi máy chủ vẫn bật | 30s | host, instance, chassis, psu |
| DcTelemetryMissing | `collection` | warning | thiết bị `snmp` (UPS, cảm biến) / `redfish` trong inventory không có số liệu | 2m | job, host, target_id |
| RackTempHigh | `noise` | warning | `rack_temperature_celsius > 32` (ENTITY-SENSOR-MIB) | 1m | host, sensor |
| RackHumidityOutOfRange | `noise` | warning | `rack_humidity_percent` < 20 hoặc > 80 | 1m | host, sensor |
| GpuOverheat | `noise` | warning | `redfish_gpu_temperature_celsius > 85` | 1m | host, gpu |
| GpuEccErrors | `service` | critical | `redfish_gpu_ecc_uncorrectable_total > 0` | 30s | host, gpu |
| SwitchPortDown | `noise` | warning | `if_oper_status != 1` khi `if_admin_status == 1` (IF-MIB) | 30s | host, ifIndex, ifDescr |
| SwitchUnreachable | `collection` | warning | switch trong inventory không trả bảng cổng IF-MIB | 30s | job, host, target_id |
| ServerNetworkLinkDown | `service` | critical | mọi NIC của máy chủ `LinkDown` khi máy chủ vẫn bật | 90s | host |
| ExporterDown | `collection` | warning | `up{job=~"node\|ec2-node-public\|cadvisor\|shop-api\|items-api\|blackbox-exporter"} == 0` (trừ khi probe public `== 1`) | 1m | job, instance, host |
| ScrapePathLost | `collection` | warning | mất scrape `shop-api` (`up == 0` hoặc series vắng) nhưng probe `path="public"` tới `/readyz` vẫn `== 1` | 1m | host, service, node |
| ProbeScrapeFailed | `collection` | warning | `up{job=~"http\|icmp\|vpn-tunnel"} == 0` | 1m | job, host, instance |
| TargetMissing | `collection` | warning | target trong inventory không còn series `up` theo `(job, host, target_id)` | 2m | job, host, target_id |
| PrometheusConfigReloadFailed | `collection` | warning | `prometheus_config_last_reload_successful == 0` | 1m | instance |
| PrometheusRuleEvaluationFailures | `collection` | warning | `increase(prometheus_rule_evaluation_failures_total[5m]) > 0` | 2m | instance |
| AlertmanagerNotificationFailed | `collection` | critical | `increase(alertmanager_notifications_failed_total[5m]) > 0` | 2m | integration |
| PrometheusTSDBNearCap | `collection` | warning | TSDB blocks + WAL > 85% trần 5GB | 5m | instance |
| CpuUsageAnomaly | `noise` | warning | z-score CPU (5m so với nền 6h, lệch 10m) > 3 và cao hơn nền ≥ 15 điểm %, nền ≥ 3h dữ liệu, `up{job="node"} == 1` | 10m | host, instance |
| HttpTrafficAnomaly | `noise` | warning | \|z-score request/s\| > 3, chênh > 50% nền, nền > 0.2 req/s, `up{job=~"shop-api\|items-api"} == 1` | 10m | host, service, role, instance |
| HttpLatencyAnomaly | `noise` | warning | z-score p95 > 3, p95 ≥ 1.5 lần nền và chậm hơn ≥ 50 ms, `up{job=~"shop-api\|items-api"} == 1` | 10m | host, service, role, instance |
| WorkloadDatabaseDown | `service` | critical | `pg_up{job="postgres"} == 0` | 1m | job, host, instance |
| BackupStale | `service` | warning | `(time() - moni_pg_backup_last_success_timestamp_seconds > 26h) or (moni_pg_backup_last_status == 0)`, `up{job="node"} == 1` | 5m | host, instance, service=pg-backup |
| VpnTunnelDown | `service` | warning | `probe_success{job="vpn-tunnel"} == 0` (TCP qua Tailscale) hoặc 100% target `path="tailscale"` mất phản hồi | 1m | node=`vpn-tunnel` |
| CloudCpuStealHigh | `noise` | warning | `CPU steal` trên Cloud (`path="tailscale"`) > 10% | 3m | host, environment |
| CloudVmStatusCheckFailed | `service` | critical | `aws_ec2_status_check_failed_maximum > 0` (`path="public_api"`) | 1m | dimension_InstanceId, node=`cloud-workload` |
| CloudCpuCreditsLow | `noise` | warning | `aws_ec2_cpucredit_balance_minimum < 20` (`path="public_api"`) | 5m | dimension_InstanceId, node=`cloud-workload` |
| ExternalDeadmanDown | `collection` | critical | `up{job="deadman"} == 0` | 2m | job, instance |
| LogIngestionStopped | `collection` | warning | `(sum(rate(loki_distributor_lines_received_total[10m])) or vector(0)) == 0` | 10m | host, service |
| Watchdog | `noise` | none | `vector(1)`, luôn firing (nhịp tim) | – | – |
| EngineDown | `collection` | critical | `up{job="webhook"} == 0 or absent(up{job="webhook"})` | 1m | job, instance |
| EngineLagging | `collection` | critical | `(time() - engine_last_processed_timestamp_seconds) > 300` và `up{job="webhook"} == 1` | 2m | job, instance |
| EngineFailOpenRelay | (của alert gốc) | (của alert gốc) | `ALERTS{alertstate="firing"}` (trừ `Watchdog`, `Engine*`, `ExternalDeadmanDown`) khi Engine không sẵn sàng | 1m | relayed_alert + nhãn của alert gốc |

Alertmanager chỉ vận chuyển (`group_by: ['...']`, `group_wait: 0s`, không
`inhibit_rules`): mọi cảnh báo vào Engine, riêng `Watchdog` còn đi deadman
(`continue: true`), còn `EngineDown`, `EngineLagging`, `EngineFailOpenRelay` đi
vòng thẳng Telegram (`telegram-direct`) để không phụ thuộc chính Engine.

Khi gốc của một sự cố vừa khôi phục, các triệu chứng của nó (kể cả cảnh báo
`anomaly` đã gộp vào) chờ 30 giây (`RECOVERY_GRACE`) trước khi được mở thẻ
riêng: Prometheus cần một vòng scrape để xóa chúng, tránh thẻ "ma" vài giây.

**Giai đoạn hồi phục (ENG-07).** Một sự cố DOWN (gốc là nút DAG) đã khoá gốc
không đóng ngay khi gốc hết lỗi. Engine ghi `incidents.recovering_since`, giữ
sự cố mở và sửa **cùng một thẻ** qua 3 trạng thái:

| Thẻ | Khi nào | Nội dung thêm |
|---|---|---|
| 🔴 / 🟠 `[CRITICAL]` / `[WARNING]` | Gốc đang lỗi | Như cũ |
| 🟢 `[RECOVERING]` | Gốc đã ổn, còn cảnh báo hệ quả firing | "Đang hồi phục từ `HH:MM:SS` · gốc đã ổn sau `X` phút · còn `N` cảnh báo hệ quả: …" |
| ✅ `[RESOLVED]` | Hết hệ quả, hoặc hết thời gian giữ | "Đã đóng `HH:MM:SS`"; nếu hết giờ giữ mà còn hệ quả: "Hệ quả còn đang tự hết (không mở thẻ mới): …" |

- Trong lúc hồi phục, cảnh báo `anomaly` đã nằm trong sự cố thì ở lại. Cảnh báo `anomaly` **mới** (từ `recovering_since − 30 s`) ở nút thuộc gốc hoặc vùng ảnh hưởng cũng vào sự cố này (ví dụ `ServiceSloSlowBurn` bắt đầu sau khi ngân sách lỗi bị đốt). Nút ngoài vùng ảnh hưởng vẫn ra thẻ riêng.
- Sự cố đóng khi mọi cảnh báo trong nó đã hết, hoặc sau `RECOVERY_HOLD` kể từ `recovering_since`. Nếu đã đóng vì hết cảnh báo mà trong thời gian giữ có hệ quả mới, sự cố được mở lại, vẫn cùng số và cùng thẻ.
- Hết thời gian giữ mà còn cảnh báo `anomaly` firing thì các cảnh báo đó là **residual**: không mở hay tham gia thẻ mới cho tới khi tự resolved. Lần firing mới (`starts_at` mới) xử lý bình thường.
- Gốc lỗi lại trong lúc hồi phục: thẻ quay về 🔴, không mở sự cố mới.
- "↪ được thay thế" chỉ còn dùng khi đổi phiên bản DAG (ENG-04).
- Chỉ số: `moni_engine_incidents_recovering` (gauge), `moni_engine_residual_suppressed_total` (counter).
- MTTR đo theo `recovering_since − t0` (lúc gốc hết lỗi), không theo `resolved_at`.
- **Cơ sở tham số:** `RECOVERY_HOLD` = 900 s (biến `MONI_RECOVERY_HOLD`) — **Đ** — đặt tạm, chờ benchmark đo độ dài phần "đuôi" sau khi gốc hồi phục.

**Chống nhấp nháy tại nguồn (CLN-01).** `HostDown`, `ContainerDown`,
`ServiceHttpDown`, `ExporterDown`, `ProbeScrapeFailed` và `VpnTunnelDown` có
`keep_firing_for: 1m`; `HostHighCpu`, `CpuUsageAnomaly`, `HttpTrafficAnomaly`
và `HttpLatencyAnomaly` có `keep_firing_for: 5m`. Điều kiện tắt rồi bật lại
trong khoảng đó vẫn là **một** cảnh báo, nên Engine không mở/đóng sự cố liên
tục và không còn nhãn `[FLAPPING]`. Đánh đổi: báo phục hồi trễ thêm đúng bằng
`keep_firing_for`; khi đo KPI "thời gian ghi nhận phục hồi" phải trừ khoảng này.

## Cách đọc một cảnh báo

- **Thời gian nguồn** là `startsAt`/`endsAt` do Prometheus gửi; Engine lưu
  riêng **thời gian nhận** trong PostgreSQL. Tra cứu bằng cách mở dashboard
  **Sự cố gốc và vùng ảnh hưởng** (`/d/moni-incidents/`), xuất CSV bằng
  **Inspect → Data** (lịch sử từng alert lẻ cũng có sẵn trong chuỗi `ALERTS`
  của Prometheus).
- `dashboard` là đường dẫn tương đối của Grafana: ghép sau địa chỉ Grafana của
  lab, ví dụ `http://<VM1>:3000` + `/d/moni-vm2/?var-host=workload-vm2`. Không
  ghi cố định IP vào cảnh báo.
- Nội dung cảnh báo chỉ mô tả điều quan sát được. Nguyên nhân gốc được xác định
  sau khi kiểm tra, không suy ra từ cảnh báo.

## HostDown

- **Quan sát:** kiểm tra ICMP reachability (`job="icmp"`, module `icmp_host`)
  thất bại liên tục 1 phút trong khi Prometheus vẫn thu được kết quả từ
  Blackbox (`up{job="icmp"} = 1`).
- **Kiểm tra đầu tiên:** kiểm tra trạng thái nguồn VM/máy chủ đích, đường mạng
  hoặc tunnel VPN từ VM1 tới `instance`, và quy tắc tường lửa/security group
  cho ICMP Echo.
- **Không kết luận:** không đồng nhất `node_exporter` `up = 0` với `HostDown`
  khi ICMP vẫn thông (đó là `ExporterDown`), và không suy `HostDown` nếu
  `up{job="icmp"} = 0` (`ProbeScrapeFailed`) hoặc target mất khỏi discovery
  (`TargetMissing`).
- **Hết cảnh báo:** khi `probe_success{job="icmp"} = 1` với `up{job="icmp"} = 1`.
- **Cơ sở tham số:** `for: 1m` — **Đ** — đặt tạm, chờ baseline/EVAL (baseline: đếm các đợt thất bại ngắn tự hết để chọn số lần liên tiếp).

## ServiceHttpDown

- **Quan sát:** một trong các probe HTTP (`job="http"`) thất bại liên tục 1 phút trong khi Prometheus vẫn nhận kết quả từ Blackbox (`up{job="http"} = 1`):
  - Qua Internet công cộng (`path="public"`) tới `Caddy` HTTPS trên `EC2`, mỗi vai trò hai probe: `/catalog/livez`, `/catalog/readyz`, `/order/livez`, `/order/readyz`, `/payment/livez`, `/payment/readyz`.
  - `/livez` (module `http_live`): tiến trình còn sống không. `/readyz` (module `http_app`): service sẵn sàng không; với `catalog-api` và `order-api` gồm cả kết nối PostgreSQL trên `VM2` qua Tailscale.
- **Tương quan trên DAG (`workload-db → catalog-api → order-api`, `payment-mock → order-api`):**
  - `/livez` đạt (`200`) nhưng `/readyz` của `catalog-api` và `order-api` trả `503` kèm `WorkloadDatabaseDown` (`pg_up = 0`) → gốc là **`workload-db`**, `catalog-api` và `order-api` thuộc `IMPACTED`; `payment-mock` không bị ảnh hưởng.
  - Probe của `payment-mock` lỗi khi `pg_up = 1` → gốc là **`payment-mock`**, `order-api` thuộc `IMPACTED`.
  - Mọi probe của `EC2` cùng lỗi → xem `HostDown` của `cloud-workload` hoặc Caddy trên `EC2`.
- **Kiểm tra đầu tiên:** trên host đích chạy `docker compose ps`, xem log container tương ứng và `curl` tới URL trong nhãn `instance` từ `VM1`.
- **Hết cảnh báo:** khi probe mới thành công với `up = 1`.
- **Cơ sở tham số:** `for: 1m` — **Đ** — đặt tạm, chờ baseline/EVAL (baseline: đếm các đợt thất bại ngắn tự hết để chọn số lần liên tiếp).

## ContainerDown

- **Quan sát:** một project/service được liệt kê trong `expected_containers`
  của inventory không có `container_last_seen` mới trong 60 giây, trong khi
  scrape cAdvisor của chính host đó vẫn thành công. Alert dùng nhãn Compose
  project/service và host, không dùng container ID hoặc tên sinh ra khi
  container được tạo.
- **Kiểm tra đầu tiên:** trên VM workload, chạy
  `sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml ps` và lệnh
  tương ứng với `logs <service>` từ thư mục repo; đối chiếu nhãn
  `com.docker.compose.project` và
  `com.docker.compose.service` với inventory. Kiểm tra thêm
  `up{job="cadvisor",host="<host>"}` trên Prometheus.
- **Không kết luận:** metric chỉ cho biết container kỳ vọng không còn được
  quan sát; không phân biệt được container bị stop, bị xóa hay lỗi bên trong.
  Khi cAdvisor scrape lỗi, `ContainerDown` bị chặn và trạng thái container là
  chưa xác định; xử lý `ExporterDown`/`TargetMissing` trước.
- **Hết cảnh báo:** khi cAdvisor quan sát lại container với nhãn Compose phù
  hợp. Recreate có thể đổi tên/ID nhưng không làm đổi đối tượng alert nếu
  project/service/host giữ nguyên.
- **Ngưỡng:** freshness 60 giây phù hợp với cửa sổ đang dùng cho bảng
  container; phải đối chiếu giá trị `container_last_seen` và thời gian cache
  thực tế trên từng phiên bản cAdvisor trước khi chốt vận hành. Với `for: 1m`,
  thời gian firing tối thiểu xấp xỉ freshness + 1 phút, chưa kể chu kỳ scrape,
  evaluation và Alertmanager.
- **Cơ sở tham số:** `for: 1m` — **Đ** — đặt tạm, chờ baseline/EVAL (baseline: đếm các đợt thất bại ngắn tự hết để chọn số lần liên tiếp).

## ContainerHighMemory

- **Quan sát:** cAdvisor working set của một container có Compose labels vượt
  70% memory limit hữu hạn liên tục 2 phút. Đây là ngưỡng provisional cho lab,
  không phải giới hạn hiệu năng đã được thống nhất.
- **Kiểm tra đầu tiên:** trên VM1 đối chiếu
  `container_memory_working_set_bytes` và
  `container_spec_memory_limit_bytes` theo cùng host/project/service/container.
  Trên VM workload chạy `docker stats --no-stream` và `docker inspect` để xác
  nhận working set và hard limit.
- **Không kết luận:** vượt ngưỡng cảnh báo không đồng nghĩa OOM hoặc container
  đã vượt hard limit. Giá trị limit bằng 0, không có metric limit, hoặc giá
  trị sentinel từ cAdvisor biểu thị unlimited bị loại khỏi phép tính; lúc đó
  không có đủ dữ liệu để phát cảnh báo này. Khi cAdvisor scrape lỗi, xử lý
  `ExporterDown` thay vì kết luận RAM container bình thường.
- **Hết cảnh báo:** khi working set quan sát được xuống dưới 70% finite limit.
  Nếu container bị OOMKilled hoặc restart, đó là kết quả khác với mục tiêu
  kiểm tra cảnh báo dưới hard limit.
- **Ngưỡng:** 70% trong 2 phút là provisional M2; so với baseline lab và hiệu
  chỉnh qua BSL-01. Không làm cạn RAM host hoặc tăng tải tới hard limit trong
  bài thử.
- **Cơ sở tham số:** > 70 % `mem_limit`, `for: 2m` — **Đ** — đặt tạm, chờ baseline/EVAL (baseline: RSS từng container so với limit).

## HostHighCpu

- **Quan sát:** CPU toàn host trên 85% liên tục 3 phút; giá trị nằm trong
  `description`. Rule dùng Hysteresis 2 ngưỡng: đã firing thì vẫn giữ khi CPU
  dao động 75–85%, nên tải lơ lửng quanh 85% không bật/tắt liên tục.
- **Kiểm tra đầu tiên:** `top` hoặc `ps -eo pid,comm,%cpu --sort=-%cpu | head`
  trên host; đối chiếu panel HTTP cùng khoảng thời gian.
- **Không kết luận:** dịch vụ lỗi hoặc chậm nếu probe HTTP vẫn đạt.
- **Hết cảnh báo:** khi trung bình 2 phút xuống dưới **75%** (không phải 85%),
  hoặc khi mất `up = 1`.
- **Cơ sở tham số:** > 85 % (hạ còn 75 % mới hết), `for: 3m` — **Đ** — đặt tạm, chờ baseline/EVAL (baseline: p99/max CPU từng máy).

## FilesystemAlmostFull

- **Quan sát:** filesystem trong nhãn `mountpoint` đã dùng trên 90% dung lượng
  ứng dụng còn ghi được, liên tục 2 phút.
- **Kiểm tra đầu tiên:** `df -h <mountpoint>` và
  `du -xh --max-depth=1 <mountpoint> | sort -h | tail`; xác nhận đúng mount
  trước khi xóa dữ liệu.
- **Không kết luận:** ứng dụng đã lỗi ghi nếu ứng dụng không dùng mount đó.
- **Hết cảnh báo:** khi mức dùng xuống dưới 90% với `up = 1`.
- **Cơ sở tham số:** > 90 %, `for: 2m` — **Đ** — đặt tạm, chờ baseline/EVAL (90 % là quy ước phổ biến, chưa có số liệu; baseline: tốc độ tăng đĩa → thời gian từ 90 % tới đầy).

## ExporterDown

- **Quan sát:** Prometheus không scrape được exporter (`up = 0`) liên tục
  1 phút. Số liệu của target ngừng cập nhật; trạng thái là chưa xác định.
  Job `webhook` không nằm ở đây: cảnh báo về nó gửi qua chính webhook sẽ không
  tới nơi, nên Engine có `EngineDown` đi vòng riêng.
- **Kiểm tra đầu tiên:** container exporter còn chạy không, cổng trong nhãn
  `instance`, đường mạng từ VM1; panel "Thu thập" trên dashboard Host.
- **Không kết luận:** host đã tắt (cần HostDown, HST-01) hoặc dịch vụ vẫn ổn.
- **Hết cảnh báo:** khi scrape thành công trở lại. Các cảnh báo CPU/disk của
  target đó không đánh giá trong lúc mất scrape.
- **Cơ sở tham số:** `for: 1m` — **Đ** — đặt tạm, chờ baseline/EVAL (baseline: đếm các đợt thất bại ngắn tự hết để chọn số lần liên tiếp).

## ProbeScrapeFailed

- **Quan sát:** không lấy được kết quả probe HTTP từ Blackbox (`up{job="http"} = 0`)
  liên tục 1 phút. Trạng thái HTTP là chưa xác định; ServiceHttpDown cố ý
  không đánh giá lúc này.
- **Kiểm tra đầu tiên:** container `blackbox` trên VM1 và log của nó; nếu
  ExporterDown của `blackbox-exporter` cũng firing thì xử lý Blackbox trước.
- **Không kết luận:** dịch vụ HTTP lỗi hoặc vẫn đạt.
- **Hết cảnh báo:** khi Prometheus nhận lại kết quả probe; xem probe mới để
  biết HTTP đạt hay lỗi.
- **Cơ sở tham số:** `for: 1m` — **Đ** — đặt tạm, chờ baseline/EVAL (baseline: đếm các đợt thất bại ngắn tự hết để chọn số lần liên tiếp).

## TargetMissing

- **Quan sát:** target có trong inventory kỳ vọng (`expected.rules.yml`, sinh
  bởi `src/tools/render_targets.py`) nhưng Prometheus không còn series `up`
  liên tục 2 phút: target mất khỏi service discovery hoặc bị relabel loại.
- **Kiểm tra đầu tiên:** chạy lại `src/tools/render_targets.py`, xem
  `.runtime/prometheus/targets` và trang Targets của Prometheus.
- **Không kết luận:** host hay dịch vụ ổn vì các cảnh báo khác đã hết firing;
  chúng hết vì không còn dữ liệu.
- **Hết cảnh báo:** khi series `up` của target xuất hiện lại.
- **Cơ sở tham số:** `for: 2m` — **Đ** — đặt tạm, chờ baseline/EVAL (baseline: đếm các đợt thất bại ngắn tự hết để chọn số lần liên tiếp).

## HostHighMemory

- **Quan sát:** RAM khả dụng trên host giảm dưới 10% (đã dùng trên 90%) liên tục 3 phút.
- **Kiểm tra đầu tiên:** chạy `free -h`, `ps -eo pid,comm,%mem --sort=-%mem | head` hoặc `docker stats --no-stream` trên host đích.
- **Không kết luận:** dịch vụ đã chết OOM nếu container và probe HTTP vẫn bình thường.
- **Hết cảnh báo:** khi mức sử dụng RAM xuống dưới 90% với `up = 1`.
- **Cơ sở tham số:** > 90 %, `for: 3m` — **Đ** — đặt tạm, chờ baseline/EVAL (baseline: phân bố RAM từng máy, nhất là EC2 1 GiB).

## HostRebooted

- **Quan sát:** `node_boot_time_seconds` của host đổi trong 15 phút gần nhất, tức máy vừa khởi động lại. Mức `info`: chỉ ghi nhận, ra thẻ 🟡, không báo động.
- **Kiểm tra đầu tiên:** nếu không có lịch bảo trì, chạy `journalctl -b -1 -p err` và `last -x reboot | head` trên host để tìm nguyên nhân (kernel panic, mất điện, OOM).
- **Không kết luận:** dịch vụ đang lỗi; sau reboot hãy xem `docker ps` và các probe để chắc mọi container đã `Up`.
- **Hết cảnh báo:** tự hết sau 15 phút, khi cửa sổ không còn chứa thời điểm khởi động cũ.
- **Không bắt được:** máy tắt lâu hơn 15 phút (không còn mẫu cũ trong cửa sổ); trường hợp đó đã có `HostDown`.
- **Cơ sở tham số:** ngưỡng chênh > 60 s — **S**: lớn hơn nhiều độ nhích của `node_boot_time_seconds` khi NTP chỉnh giờ (cỡ 1 s), còn reboot thật làm giá trị nhảy bằng cả thời gian chạy trước đó. Cửa sổ `15m` — **Đ** — đặt tạm, chờ baseline/EVAL.

## FilesystemInodesAlmostFull

- **Quan sát:** tỷ lệ inode đã cấp phát trên `mountpoint` vượt 90% liên tục 2 phút.
- **Kiểm tra đầu tiên:** chạy `df -i <mountpoint>` và tìm thư mục chứa nhiều file nhỏ (log/cache/tmp) để xử lý an toàn.
- **Không kết luận:** dung lượng byte cũng đã đầy; hai chỉ số độc lập nhau.
- **Hết cảnh báo:** khi tỷ lệ sử dụng inode xuống dưới 90% với `up = 1`.
- **Cơ sở tham số:** > 90 %, `for: 2m` — **Đ** — đặt tạm, chờ baseline/EVAL (như FilesystemAlmostFull).

## PrometheusConfigReloadFailed

- **Quan sát:** lần tải lại cấu hình gần nhất của Prometheus thất bại (`prometheus_config_last_reload_successful == 0`).
- **Kiểm tra đầu tiên:** chạy `promtool check config` và `promtool check rules`, kiểm tra log container `prometheus` trên VM1.
- **Không kết luận:** Prometheus đã dừng; Prometheus vẫn chạy với bản cấu hình hợp lệ trước đó.
- **Hết cảnh báo:** sau khi sửa lỗi cú pháp và reload cấu hình thành công.
- **Cơ sở tham số:** `== 0` — **S**: metric nhị phân, 0 = lần nạp cấu hình gần nhất thất bại. `for: 1m` là **Đ** — đặt tạm, chờ baseline/EVAL.

## PrometheusRuleEvaluationFailures

- **Quan sát:** Prometheus gặp lỗi khi đánh giá rule trong 5 phút gần nhất.
- **Kiểm tra đầu tiên:** mở trang Rules của Prometheus và xem log container `prometheus` để tìm biểu thức PromQL lỗi (thường do xung đột nhãn `many-to-many`).
- **Không kết luận:** toàn bộ cảnh báo bị mất; chỉ rule lỗi không đánh giá được.
- **Hết cảnh báo:** khi không còn lượt đánh giá lỗi trong cửa sổ 5 phút.
- **Cơ sở tham số:** `increase[5m] > 0` — **S**: bất kỳ lỗi tính rule nào cũng là lỗi (ngưỡng 0). `for: 2m` là **Đ** — đặt tạm, chờ baseline/EVAL.

## AlertmanagerNotificationFailed

- **Quan sát:** Alertmanager không gửi được thông báo tới kênh tích hợp (`webhook`, `telegram`, ...) trong 5 phút gần nhất.
- **Kiểm tra đầu tiên:** kiểm tra log `alertmanager`, trạng thái `webhook` (`/health`), sức khỏe PostgreSQL hoặc kết nối mạng/token Telegram.
- **Không kết luận:** sự cố đã được xử lý; người trực hoặc kho lịch sử có thể đang bị thiếu bản ghi.
- **Hết cảnh báo:** khi không còn lượt gửi thất bại trong cửa sổ 5 phút.
- **Cơ sở tham số:** `increase[5m] > 0` — **S**: bất kỳ lần gửi lỗi nào cũng là lỗi (ngưỡng 0). `for: 2m` là **Đ** — đặt tạm, chờ baseline/EVAL.

## PrometheusTSDBNearCap

- **Quan sát:** tổng dung lượng blocks + WAL của Prometheus TSDB vượt 85% mức trần `5GB`.
- **Kiểm tra đầu tiên:** mở trang TSDB Status của Prometheus kiểm tra số series và cardinality của các nhãn; kiểm tra dung lượng đĩa còn lại trên VM1.
- **Không kết luận:** Prometheus đã ngừng ghi; TSDB sẽ tự cắt dữ liệu cũ sớm hơn 60 ngày khi chạm trần.
- **Hết cảnh báo:** khi dung lượng TSDB giảm xuống dưới 85% mức trần.
- **Cơ sở tham số:** `> 0.85` của 5 GiB — **S**: mẫu số lấy từ `--storage.tsdb.retention.size=5GB` trong compose VM1; 85 % chừa 0,75 GiB trước khi Prometheus tự xoá dữ liệu cũ. Tỉ lệ 85 % và `for: 5m` là **Đ** — đặt tạm, chờ baseline/EVAL.

## ServiceSloFastBurn

- **Quan sát:** tỷ lệ phản hồi HTTP 5xx từ một vai trò `shop-api` (`catalog-api`, `order-api`, `payment-mock`) vượt 1.44% (`14.4x` tốc độ đốt Error Budget của SLO `99.9%`) đồng thời trên cả cửa sổ ngắn `5m` và cửa sổ dài `1h`, với lưu lượng thực tế > `0.2 req/s` và `up{job="shop-api"} == 1`. Phát hiện lỗi một phần của dịch vụ ngay cả khi một số probe Blackbox đơn lẻ vẫn trả về `200 OK`.
- **Kiểm tra đầu tiên:** bấm link **Log** trên thẻ (hoặc dashboard `08 · Log`), hay trên `EC2` chạy `sudo docker compose --env-file .env -f deploy/ec2-cloud/compose.yaml logs --tail=100 <service>`, đối chiếu tốc độ lỗi theo mã trạng thái và tài nguyên CPU/RAM của container.
- **Không kết luận:** toàn bộ dịch vụ đã sập hoàn toàn (xem thêm `ServiceHttpDown`) hoặc host đã tắt; nếu `up{job="shop-api"} == 0` thì rule này không đánh giá (xử lý `ExporterDown` trước). Các đợt lưu lượng rất thấp (`<= 0.2 req/s`, bao gồm chỉ có probe Blackbox định kỳ 15 giây) cố ý bị lọc bởi low-traffic guard để tránh báo giả.
- **Hết cảnh báo:** ngay khi tỷ lệ lỗi 5xx trong cửa sổ ngắn `5m` giảm xuống `<= 1.44%` với `up = 1` (không phải chờ hết cửa sổ `1h`).
- **Cơ sở tham số:** lỗi > 1,44 %, `for: 2m` — **C một phần**: 1,44 % = 14,4 × ngân sách lỗi 0,1 % (SLO 99,9 %), hệ số 14,4 theo *Google SRE Workbook*, chương "Alerting on SLOs" (multiwindow, multi-burn-rate). Cặp cửa sổ 1h + 5m cũng theo đúng bảng trong sách. Mục tiêu SLO 99,9 % (giả định cho shop lab) và `for: 2m` là **Đ** — đặt tạm, chờ baseline/EVAL.

## ServiceSloSlowBurn

- **Quan sát:** tỷ lệ phản hồi HTTP 5xx từ một vai trò `shop-api` duy trì trên 0.6% (`6x` tốc độ đốt Error Budget của SLO `99.9%`) đồng thời trên cả cửa sổ `30m` và `6h`, với lưu lượng > `0.2 req/s` liên tục ít nhất 15 phút.
- **Kiểm tra đầu tiên:** kiểm tra xu hướng lỗi rải rác trong log của vai trò bị cảnh báo (link **Log** trên thẻ), kiểm tra độ trễ upstream (`order-api` gọi `catalog-api`, `payment-mock`) và mức bão hòa tài nguyên.
- **Không kết luận:** sự cố khẩn cấp làm gián đoạn ngay lập tức toàn bộ người dùng (mức `warning` cảnh báo sớm nguy cơ cạn Error Budget nếu để kéo dài).
- **Hết cảnh báo:** khi tỷ lệ lỗi trong cửa sổ `30m` giảm xuống `<= 0.6%` với `up = 1`.
- **Cơ sở tham số:** lỗi > 0,6 %, `for: 15m` — **C một phần**: 0,6 % = 6 × ngân sách lỗi 0,1 %, hệ số 6 theo *Google SRE Workbook*, chương "Alerting on SLOs", cùng cặp cửa sổ 6h + 30m như sách. Mục tiêu SLO 99,9 % (giả định cho shop lab) và `for: 15m` là **Đ** — đặt tạm, chờ baseline/EVAL.

## CpuUsageAnomaly

- **Quan sát:** CPU trung bình 5 phút lệch hơn 3 độ lệch chuẩn so với mức nền
  của chính host trong 6 giờ (kết thúc 10 phút trước), và cao hơn nền ít nhất
  15 điểm %, liên tục 10 phút. Bắt được thay đổi từ 20% lên 60% dù chưa chạm
  ngưỡng `HostHighCpu` 85%.
- **Kiểm tra đầu tiên:** `top` hoặc `ps -eo pid,comm,%cpu --sort=-%cpu | head`;
  đối chiếu với lần triển khai hoặc tác vụ định kỳ gần nhất.
- **Không kết luận:** dịch vụ lỗi; Engine xếp vào thẻ "Bất thường"
  (`moni_state: anomaly`), không lan truyền theo sơ đồ.
- **Giới hạn:** cần ít nhất 3 giờ dữ liệu nền; tải đổi lâu dài sẽ trở thành
  nền mới sau vài giờ (khi đó để `HostHighCpu` lo phần ngưỡng tuyệt đối).
- **Cơ sở tham số:** z > 3, chênh > 0,15, TB 5m so với 6h, `for: 10m` — **Đ** — đặt tạm, chờ baseline/EVAL (z > 3 là quy ước 3-sigma; kiểm bằng EVAL-A/EVAL-B).

## HttpTrafficAnomaly

- **Quan sát:** số request/giây của dịch vụ lệch hơn 3 độ lệch chuẩn so với
  nền 6 giờ và chênh hơn 50%, liên tục 10 phút. Giá trị âm là sụt lưu lượng,
  dương là tăng vọt.
- **Kiểm tra đầu tiên:** nếu sụt, kiểm tra `traffic-gen` trên `VM1` và Caddy trên `EC2`;
  nếu tăng, xem log Caddy (journald trên `EC2`) tìm client hoặc đường dẫn mới.
- **Không kết luận:** dịch vụ sập; khi sập thật đã có `ServiceHttpDown`.
- **Giới hạn:** bỏ qua dịch vụ có nền dưới 0.2 req/s.
- **Cơ sở tham số:** |z| > 3, chênh > 50 % trung bình 6h, `for: 10m` — **Đ** — đặt tạm, chờ baseline/EVAL (z > 3 là quy ước 3-sigma; kiểm bằng EVAL-A/EVAL-B).

## HttpLatencyAnomaly

- **Quan sát:** độ trễ p95 lệch hơn 3 độ lệch chuẩn so với nền 6 giờ, gấp ít
  nhất 1,5 lần và chậm hơn ít nhất 50 ms, liên tục 10 phút.
- **Kiểm tra đầu tiên:** CPU/RAM container của vai trò bị cảnh báo và host `EC2` cùng thời
  điểm, log của vai trò đó tìm request chậm; với `catalog-api`/`order-api` xem thêm độ trễ PostgreSQL trên `VM2`.
- **Không kết luận:** dịch vụ lỗi; probe HTTP và tỷ lệ 5xx mới cho biết điều đó.
- **Cơ sở tham số:** z > 3, > 1,5 × trung bình 6h và +0,05 s, `for: 10m` — **Đ** — đặt tạm, chờ baseline/EVAL (z > 3 là quy ước 3-sigma; kiểm bằng EVAL-A/EVAL-B).

## Watchdog

- **Quan sát:** luôn firing có chủ đích (`vector(1)`). Alertmanager gửi mỗi
  phút tới deadman trên EC2 (khi `.env` có `DEADMAN_URL`) và tới Engine; Engine
  đẩy `engine_last_processed_timestamp_seconds`.
- **Kiểm tra đầu tiên:** không cần xử lý khi thấy nó. Sự cố là khi **mất** nhịp:
  quá 3 phút deadman gửi Telegram "Lõi giám sát im lặng", còn phía VM1 có
  `EngineLagging`.
- **Không kết luận:** hệ thống khỏe chỉ vì Watchdog đang firing.
- **Hết cảnh báo:** không bao giờ; nếu nó tắt thì Prometheus hoặc rule đã hỏng.
- **Cơ sở tham số:** `vector(1)`, không có `for` — **S**: dead man's switch phải luôn bắn; deadman trên EC2 báo khi tín hiệu này ngừng.

## EngineDown

- **Quan sát:** Prometheus không scrape được webhook (`up{job="webhook"} == 0`)
  hoặc target biến mất (`absent`), liên tục 1 phút. Đi thẳng Telegram qua
  `telegram-direct`.
- **Kiểm tra đầu tiên:** `docker compose -f deploy/vm1-monitoring/compose.yaml ps webhook`
  và `logs --tail=100 webhook` trên VM1; `/health` của webhook; scrape job
  `webhook` trong `prometheus.yml`.
- **Không kết luận:** không có sự cố hạ tầng nào khác; trong lúc Engine chết
  thì cảnh báo không được tương quan và không có thẻ mới. Khi Engine khởi động
  lại, Reconciler tự gọi `GET /api/v2/alerts` để bù cảnh báo bỏ lỡ.
- **Hết cảnh báo:** khi scrape webhook thành công trở lại.
- **Cơ sở tham số:** `for: 1m` — **Đ** — đặt tạm, chờ baseline/EVAL (baseline: đếm các đợt thất bại ngắn tự hết để chọn số lần liên tiếp).

## EngineLagging

- **Quan sát:** webhook vẫn trả `/metrics` (`up == 1`) nhưng hơn 5 phút không
  có Watchdog nào đi qua Engine; `description` ghi số giây.
- **Kiểm tra đầu tiên:** log webhook (Engine treo?); route Watchdog thứ hai
  (receiver `engine`) trong `alertmanager.yml`; `AlertmanagerNotificationFailed`.
- **Không kết luận:** Engine đã chết (đó là EngineDown) hay Alertmanager hỏng
  hẳn; cần xem cả hai phía.
- **Hết cảnh báo:** khi một Watchdog đi qua Engine trở lại.
- **Cơ sở tham số:** `> 300 s`, `for: 2m` — **Đ** — đặt tạm, chờ baseline/EVAL (baseline: độ trễ xử lý tối đa thực tế của Engine).

## EngineFailOpenRelay

- **Quan sát:** Engine ngừng được Prometheus thu thập (`up{job="webhook"} != 1`)
  **hoặc** tiến trình vẫn sống nhưng mất kết nối PostgreSQL
  (`moni_engine_ready{job="webhook"} == 0`) liên tục 1 phút. Mọi alert đang
  **firing** (không tính alert còn pending, `Watchdog`, `Engine*` và
  `ExternalDeadmanDown`) được Prometheus chuyển thẳng qua `telegram-direct`,
  gom một tin mỗi phút (`group_by: ['alertname']`, `group_interval: 1m`,
  `repeat_interval: 30m`). Nhãn `relayed_alert` giữ tên alert gốc; tin Telegram
  ghi `[FIRING] <tên gốc> (<severity>)` và tóm tắt `[FAIL-OPEN] <tên gốc> (<host>)`.
- **Kiểm tra đầu tiên:** `docker compose -f deploy/vm1-monitoring/compose.yaml ps webhook postgres`
  và logs `webhook`/`postgres`; song song xử lý alert gốc theo runbook của nó.
- **Không kết luận:** các alert này độc lập với nhau (chưa được tương quan nên
  không có gốc chung và không có vùng ảnh hưởng).
- **Hết cảnh báo:** khi `up{job="webhook"} == 1` và `moni_engine_ready == 1`
  trở lại, hoặc khi alert gốc hết firing.
- **Cơ sở tham số:** `for: 1m` — **S**: bằng `for` của `EngineDown`, để chuyển tiếp chỉ bắt đầu khi Engine đã được xác nhận không sẵn sàng.

## ExternalDeadmanDown

- **Quan sát:** Prometheus trên `VM1` không scrape được `/healthz` của tiến trình
  `deadman` ngoài miền lỗi trên EC2 (`up{job="deadman"} == 0`) liên tục 2 phút.
- **Kiểm tra đầu tiên:** trạng thái `systemctl status moni-deadman` trên EC2 và
  kết nối Tailscale/HTTPS từ `VM1` sang EC2.
- **Không kết luận:** `VM1` đã sập — `VM1` vẫn đang chạy nhưng kênh báo động
  ngoài miền lỗi hiện mất khả năng canh chừng nếu `VM1` sập sau đó.
- **Hết cảnh báo:** khi `VM1` scrape được `/healthz` của `deadman` trở lại.
- **Cơ sở tham số:** `for: 2m` — **Đ** — đặt tạm, chờ baseline/EVAL (baseline: đếm các đợt thất bại ngắn tự hết để chọn số lần liên tiếp).

## LogIngestionStopped

- **Quan sát:** Loki trên `VM1` không nhận được dòng log nào từ cả 3 máy trong
  10 phút (`loki_distributor_lines_received_total` không tăng), hoặc Prometheus
  không còn thấy số liệu này (Loki đã dừng).
- **Kiểm tra đầu tiên:** trên `VM1` chạy `docker compose ps loki alloy` và
  `docker compose logs --tail 50 loki`; trên VM2/EC2 xem
  `docker compose logs --tail 50 alloy` và thử `curl -s http://<MONITORING_TS_IP>:3100/ready`
  qua Tailscale.
- **Không kết luận:** dịch vụ đang lỗi. Cảnh báo này chỉ nói log tập trung đang
  mất, nên link **Log** trên thẻ sự cố sẽ không có dữ liệu mới; metric và cảnh
  báo khác vẫn chạy bình thường.
- **Hết cảnh báo:** khi Loki nhận lại dòng log (Alloy đẩy tiếp sau khi Loki lên).
- **Cơ sở tham số:** cửa sổ `[10m]`, `for: 10m` — **Đ** — đặt tạm, chờ baseline/EVAL (baseline: khoảng im lặng log tự nhiên dài nhất).

## VpnTunnelDown

- **Quan sát:** toàn bộ target mang nhãn `path="tailscale"` (`moni:path_target_up`)
  đều mất phản hồi liên tục ít nhất 1 phút.
- **Engine:** mở **một** sự cố gốc `vpn-tunnel`. Node quan sát qua đường hầm
  (`observed_via: [vpn-tunnel]`, ví dụ `cloud-workload`) được xếp vào `UNKNOWN`,
  không bao giờ `DOWN`, cho tới khi đường hầm thông lại. Nếu sự cố
  `cloud-workload` đã mở trước, nó được gộp vào sự cố `vpn-tunnel`.
- **Kiểm tra đầu tiên:** `tailscale status`, dịch vụ `tailscaled` trên `VM1` và
  máy Cloud; trạng thái instance trên bảng điều khiển của nhà cung cấp Cloud.
- **Không kết luận:** máy ảo Cloud đã sập; từ VM1 không còn đường nào để biết.
- **Hết cảnh báo:** khi ít nhất một target qua Tailscale phản hồi trở lại.
- **Cơ sở tham số:** `for: 1m` — **Đ** — đặt tạm, chờ baseline/EVAL (baseline: đếm các đợt thất bại ngắn tự hết để chọn số lần liên tiếp).

## MainsPowerLost

- **Quan sát:** mọi UPS của cùng một site (nhóm theo nhãn `site`; không có
  nhãn thì cả lab là một site) đều đang chạy pin (`upsOutputSource = battery`)
  hoặc đã ngắt nguồn ra (`none`), và ít nhất một UPS thật sự đang chạy pin hoặc
  báo pin cạn (`upsBatteryStatus = depleted`). Hai UPS cùng hỏng phần cứng
  (không có nguồn ra, pin không ở trạng thái cạn) **không** tính là mất điện lưới.
- **Engine:** `moni_state=down` tại node `mains` (nhãn `node`), cha chung của
  `ups-a` và `ups-b`. Một lần mất điện toàn site ra **1** sự cố gốc `mains`; các
  UPS, PDU và `dc01-srv01` là `AT_RISK` kèm TTL pin, rồi chuyển `IMPACTED` khi
  pin cạn, trên cùng thẻ (ENG-09). Chỉ một UPS chạy pin (`simctl on-battery
  ups-a`) thì rule không bật, sự cố vẫn có gốc `ups-a`.
- **Vì sao `for: 0s`:** UPS được scrape lệch nhau tối đa 30 giây. Rule phải tới
  Engine không muộn hơn `UpsOnBattery` (`for: 30s`) của UPS thấy trước, để sự
  cố mở ở `mains` ngay từ đầu. Nếu UpsOnBattery vẫn tới trước vài mili giây, sự
  cố của nó được dời gốc sang `mains` và giữ nguyên thẻ.
- **Kiểm tra đầu tiên:** điện lưới, aptomat tổng, máy phát; theo dõi thời gian
  pin trên thẻ để tắt có kiểm soát.
- **Hết cảnh báo:** khi ít nhất một UPS của site về lại điện lưới.
- **Cơ sở tham số:** tất cả UPS cùng site chạy pin/không có đầu ra, `for: 0s` — **S**: trạng thái nhị phân/mã trạng thái của thiết bị (DC mô phỏng: chỉ kiểm logic, không kiểm ngưỡng).

## UpsOutputLost

- **Quan sát:** UPS báo `upsOutputSource = none` (UPS-MIB) liên tục 30 giây,
  tức UPS hỏng hoặc pin đã cạn sau một lần chạy pin.
- **Engine:** `moni_state=down` tại node UPS; PDU cùng nhánh thành `IMPACTED`,
  `dc01-srv01-power` và `sw-01` (cổng `K_OF_N k=1`) chỉ `DEGRADED` khi nhánh kia
  còn điện, nên `dc01-srv01` vẫn chạy.
- **Kiểm tra đầu tiên:** trên lab, `src/dcsim/simctl status` ở VM2; với UPS
  thật, màn hình/nhật ký UPS và aptomat đầu vào.
- **Hết cảnh báo:** khi UPS cấp điện ra trở lại (`normal` hoặc `battery`).
- **Cơ sở tham số:** `ups_output_source == 2` (UPS-MIB: none), `for: 30s` — **S**: trạng thái nhị phân/mã trạng thái của thiết bị (DC mô phỏng: chỉ kiểm logic, không kiểm ngưỡng). `for: 30s` là **Đ** — đặt tạm, chờ baseline/EVAL.

## UpsOnBattery

- **Quan sát:** `upsOutputSource = battery` liên tục 30 giây: mất điện lưới
  nhưng thiết bị phía sau vẫn có điện.
- **Engine:** `moni_state=buffering`; Prometheus tính số giây pin còn lại từ
  `ups_battery_runtime_seconds{ups="<node>"}` (bản ghi trong `rules/dc.yml`,
  `upsEstimatedMinutesRemaining × 60`) và gắn vào annotation `ttl_seconds`.
  Engine đọc `TTL = ttl_seconds − (now − last_received_at)` để báo nhóm
  `AT_RISK` kèm thời gian còn lại (thiếu hoặc không phải số thì `TTL = ?`, node
  vẫn `AT_RISK` — CLN-04).
- **Kiểm tra đầu tiên:** nguồn lưới của nhánh này; ước lượng thời gian pin.
- **Hết cảnh báo:** khi UPS về điện lưới, hoặc chuyển thành UpsOutputLost khi
  pin cạn.
- **Pin cạn (ENG-09):** UpsOnBattery hết ngay khi pin cạn, còn UpsOutputLost
  phải đủ 30 giây mới bật. Engine giữ sự cố của gốc đang chạy pin thêm 90 giây
  (`BUFFERING_HOLD`) chờ tín hiệu sập: cùng sự cố, cùng thẻ được nâng mức,
  `AT_RISK` thành `IMPACTED`, không mở sự cố mới. Đổi lại, khi UPS về điện
  lưới thật thì thẻ chuyển ✅ RESOLVED chậm tối đa 90 giây. Dấu vết trong CSDL:

  ```sql
  SELECT ev.received_at, ep.alertname, ev.status, ev.outcome, ie.incident_id
  FROM events ev JOIN episodes ep ON ep.id = ev.episode_id
  JOIN incident_episodes ie ON ie.episode_id = ep.id
  WHERE ep.alertname IN ('UpsOnBattery', 'UpsBatteryLow', 'UpsOutputLost')
  ORDER BY ev.id;
  ```
- **Cơ sở tham số:** `ups_output_source == 5` (UPS-MIB: battery), `for: 30s` — **S**: trạng thái nhị phân/mã trạng thái của thiết bị (DC mô phỏng: chỉ kiểm logic, không kiểm ngưỡng). `for: 30s` là **Đ** — đặt tạm, chờ baseline/EVAL.

## UpsBatteryLow

- **Quan sát:** `upsBatteryStatus = low` liên tục 30 giây (dc-sim báo low khi
  còn dưới 300 giây pin).
- **Engine:** vẫn là `buffering` trên cùng node UPS, mức `critical`.
- **Kiểm tra đầu tiên:** tắt có kiểm soát tải phía sau hoặc chuyển tải sang
  nhánh nguồn còn lại.
- **Hết cảnh báo:** khi pin hồi phục/điện lưới trở lại, hoặc UPS ngắt nguồn ra
  (UpsOutputLost thay thế).
- **Cơ sở tham số:** `ups_battery_status == 3` (UPS-MIB: batteryLow), `for: 30s` — **S**: trạng thái nhị phân/mã trạng thái của thiết bị (DC mô phỏng: chỉ kiểm logic, không kiểm ngưỡng). `for: 30s` là **Đ** — đặt tạm, chờ baseline/EVAL.

## PduNoOutput

- **Quan sát:** Redfish của PDU báo `PowerState Off` hoặc đầu vào `0 V`
  liên tục 30 giây.
- **Không kết luận:** PDU hỏng. Nếu UPS cùng nhánh cũng có UpsOutputLost thì
  Engine gom về một sự cố gốc ở UPS; PDU chỉ là nạn nhân (`IMPACTED`).
- **Kiểm tra đầu tiên:** `PowerState` và `Mains/AC1` của PDU, rồi UPS cấp cho nó.
- **Hết cảnh báo:** khi PDU bật và đầu vào có điện.
- **Cơ sở tham số:** PDU tắt hoặc điện áp vào bằng 0, `for: 30s` — **S**: trạng thái nhị phân/mã trạng thái của thiết bị (DC mô phỏng: chỉ kiểm logic, không kiểm ngưỡng). `for: 30s` là **Đ** — đặt tạm, chờ baseline/EVAL.

## ServerPowerOff

- **Quan sát:** BMC báo `PowerState Off` liên tục 30 giây (lab: cả hai PSU
  mất điện).
- **Engine:** `moni_state=down` tại `dc01-srv01`; nếu cả `pdu-a` và `pdu-b`
  đều đang sập, sự cố gốc nằm ở phía nguồn và máy chủ là `IMPACTED`.
- **Kiểm tra đầu tiên:** PDU A/B và UPS phía trên trước khi bật lại máy chủ.
- **Hết cảnh báo:** khi BMC báo `PowerState On`.
- **Cơ sở tham số:** `power_on == 0`, `for: 30s` — **S**: trạng thái nhị phân/mã trạng thái của thiết bị (DC mô phỏng: chỉ kiểm logic, không kiểm ngưỡng). `for: 30s` là **Đ** — đặt tạm, chờ baseline/EVAL.

## ServerPsuRedundancyLost

- **Quan sát:** một PSU của máy chủ mất điện đầu vào trong khi máy chủ vẫn
  chạy, liên tục 30 giây.
- **Engine:** `moni_state=anomaly`: không lan truyền; được gộp vào sự cố nguồn
  đang mở (ví dụ UPS B hỏng) vì máy chủ nằm trong nhánh của gốc.
- **Kiểm tra đầu tiên:** nhánh PDU/UPS cấp cho PSU ghi trong nhãn `psu`.
- **Hết cảnh báo:** khi PSU có điện trở lại hoặc máy chủ tắt hẳn (ServerPowerOff).
- **Cơ sở tham số:** một PSU mất điện vào khi máy vẫn chạy, `for: 30s` — **S**: trạng thái nhị phân/mã trạng thái của thiết bị (DC mô phỏng: chỉ kiểm logic, không kiểm ngưỡng). `for: 30s` là **Đ** — đặt tạm, chờ baseline/EVAL.

## DcTelemetryMissing

- **Quan sát:** thiết bị có `profiles: [snmp]` hoặc `[redfish]` trong inventory
  nhưng không có `ups_output_source` / `redfish_up == 1` ít nhất 2 phút.
- **Engine:** `moni_state=unknown`: điện của thiết bị **chưa xác định**, không
  phải đã mất điện.
- **Kiểm tra đầu tiên:** container `dc-sim` trên VM2
  (`docker compose -f deploy/vm2-workload/compose.yaml --profile sim ps`), `snmp-exporter`
  và `redfish-exporter` trên VM1, tường lửa VM2 cho UDP 1161-1164 và TCP
  8001-8003 từ VM1.
- **Hết cảnh báo:** khi số liệu nguồn của thiết bị quay lại.
- **Cơ sở tham số:** thiết bị mong đợi không có số liệu, `for: 2m` — **S**: trạng thái nhị phân/mã trạng thái của thiết bị (DC mô phỏng: chỉ kiểm logic, không kiểm ngưỡng). `for: 2m` là **Đ** — đặt tạm, chờ baseline/EVAL.

## RackTempHigh

- **Quan sát:** cảm biến tủ `rack-01-env` (ENTITY-SENSOR-MIB, sensor 1,
  `entPhySensorType = celsius`) báo trên 32 °C liên tục 1 phút.
- **Engine:** `anomaly` trên node `rack-01-env`: thẻ "Bất thường" riêng, không
  lan truyền.
- **Kiểm tra đầu tiên:** điều hòa, quạt, cửa tủ; nhiệt độ GPU của `dc01-srv01`.
- **Hết cảnh báo:** khi nhiệt độ về dưới 32 °C (lab: `simctl temp 24`).
- **Cơ sở tham số:** > 32 °C, `for: 1m` — **C**: giới hạn trên mức *cho phép* lớp A1 của ASHRAE TC 9.9 (khuyến nghị 18–27 °C). DC mô phỏng: chỉ kiểm logic, không kiểm ngưỡng. `for: 1m` là **Đ** — đặt tạm, chờ baseline/EVAL.

## RackHumidityOutOfRange

- **Quan sát:** độ ẩm tương đối (sensor 2, `percentRH`) dưới 20% hoặc trên 80%
  liên tục 1 phút.
- **Kiểm tra đầu tiên:** máy tạo/hút ẩm, điều hòa phòng máy.
- **Hết cảnh báo:** khi độ ẩm về trong khoảng 20–80% (lab: `simctl humidity 45`).
- **Cơ sở tham số:** < 20 % hoặc > 80 %, `for: 1m` — **C**: khoảng độ ẩm *cho phép* lớp A1 của ASHRAE TC 9.9. DC mô phỏng: chỉ kiểm logic, không kiểm ngưỡng. `for: 1m` là **Đ** — đặt tạm, chờ baseline/EVAL.

## GpuOverheat

- **Quan sát:** Redfish `Processors/GPU0/ProcessorMetrics.TemperatureCelsius`
  của `dc01-srv01` trên 85 °C liên tục 1 phút.
- **Engine:** `anomaly` trên `dc01-srv01`; gộp vào sự cố đang mở nếu máy chủ
  nằm trong nhánh của gốc (ví dụ đang mất điện một nhánh).
- **Kiểm tra đầu tiên:** quạt máy chủ, RackTempHigh, tải GPU.
- **Hết cảnh báo:** khi nhiệt độ GPU về dưới 85 °C (lab: `simctl gpu-cool`).
- **Cơ sở tham số:** > 85 °C, `for: 1m` — **Đ** — đặt tạm, chờ baseline/EVAL (dựa trên khoảng nhiệt nhà sản xuất GPU thường công bố, chưa ghi nguồn cụ thể; DC mô phỏng: chỉ kiểm logic, không kiểm ngưỡng).

## GpuEccErrors

- **Quan sát:** `CacheMetricsTotal.LifeTime.UncorrectableECCErrorCount` của
  GPU lớn hơn 0.
- **Kiểm tra đầu tiên:** nhật ký driver GPU; rút GPU khỏi lịch chạy job.
- **Không kết luận:** máy chủ sập — máy chủ vẫn chạy, chỉ GPU không còn tin cậy.
- **Hết cảnh báo:** khi bộ đếm về 0 (GPU được thay; lab: `simctl gpu-cool`).
- **Cơ sở tham số:** `> 0` lỗi ECC không sửa được, `for: 30s` — **S**: trạng thái nhị phân/mã trạng thái của thiết bị (DC mô phỏng: chỉ kiểm logic, không kiểm ngưỡng). `for: 30s` là **Đ** — đặt tạm, chờ baseline/EVAL.

## SwitchPortDown

- **Quan sát:** cổng của `sw-01` đang bật (`ifAdminStatus = up`) nhưng
  `ifOperStatus` không phải up, liên tục 30 giây. Nhãn `ifDescr` cho biết thiết
  bị cắm vào cổng (ví dụ `Gi1/0/1 dc01-srv01 NIC1`).
- **Engine:** `anomaly` trên node `sw-01`. Máy chủ còn NIC thứ hai nên chưa mất mạng.
- **Kiểm tra đầu tiên:** cáp, module quang, card mạng phía máy chủ.
- **Hết cảnh báo:** khi cổng có link trở lại (lab: `simctl port-up <cổng>`).
- **Cơ sở tham số:** IF-MIB: oper ≠ up khi admin = up, `for: 30s` — **S**: trạng thái nhị phân/mã trạng thái của thiết bị (DC mô phỏng: chỉ kiểm logic, không kiểm ngưỡng). `for: 30s` là **Đ** — đặt tạm, chờ baseline/EVAL.

## SwitchUnreachable

- **Quan sát:** `sw-01` có trong inventory (module `if_mib`) nhưng không trả
  bảng cổng IF-MIB ít nhất 30 giây.
- **Engine:** `moni_state=unknown` tại `sw-01`. Nếu đồng thời
  `dc01-srv01` mất hết mạng (ServerNetworkLinkDown), Engine mở **một** sự cố gốc
  `sw-01` với máy chủ IMPACTED. Rule này chờ 30 giây, ServerNetworkLinkDown chờ
  90 giây, để switch luôn tới Engine trước.
- **Kiểm tra đầu tiên:** nguồn, đèn và cổng console của switch.
- **Hết cảnh báo:** khi switch trả lời SNMP trở lại (lab: `simctl switch-up`).
- **Cơ sở tham số:** switch mong đợi không có số liệu IF-MIB, `for: 30s` — **S**: trạng thái nhị phân/mã trạng thái của thiết bị (DC mô phỏng: chỉ kiểm logic, không kiểm ngưỡng). `for: 30s` là **Đ** — đặt tạm, chờ baseline/EVAL.

## ServerNetworkLinkDown

- **Quan sát:** máy chủ vẫn bật (Redfish `PowerState On`) nhưng mọi
  `EthernetInterfaces` báo `LinkDown`, liên tục 90 giây.
- **Engine:** `moni_state=down` tại `dc01-srv01`. Node này cần cả
  `dc01-srv01-power` và `sw-01` (cổng `ALL`, DC-05); nếu `sw-01` đang chưa xác
  định thì sự cố gốc là `sw-01`.
- **Kiểm tra đầu tiên:** SwitchUnreachable / SwitchPortDown, cáp của cả hai NIC.
- **Hết cảnh báo:** khi ít nhất một NIC có link trở lại.
- **Cơ sở tham số:** mọi NIC mất link khi máy vẫn chạy, `for: 90s` — **S**: trạng thái nhị phân/mã trạng thái của thiết bị (DC mô phỏng: chỉ kiểm logic, không kiểm ngưỡng). `for: 90s` là **Đ** — đặt tạm, chờ baseline/EVAL.

## WorkloadDatabaseDown

- **Quan sát:** `pg_up{job="postgres"} == 0` liên tục 1 phút trên `VM2`. Cùng lúc đó `/catalog/readyz` và `/order/readyz` trả `503` trong khi `/livez` vẫn trả `200`; `payment-mock` không dùng DB nên vẫn bình thường.
- **Engine:** theo DAG (`catalog-api` và `order-api` phụ thuộc `workload-db`), Engine quy sự cố gốc về **`workload-db`**, đánh dấu `catalog-api`, `order-api` (và `pg-backup`) là `IMPACTED`.
- **Kiểm tra đầu tiên:** `docker compose -f deploy/vm2-workload/compose.yaml ps postgres postgres-exporter` và `docker compose -f deploy/vm2-workload/compose.yaml logs postgres`.
- **Hết cảnh báo:** khi PostgreSQL khởi động lại (`pg_up == 1`); `catalog-api` và `order-api` tự động kết nối lại ở request kế tiếp mà không cần restart container (`/readyz` về `200` trong ≤ 15 giây).
- **Cơ sở tham số:** `for: 1m` — **Đ** — đặt tạm, chờ baseline/EVAL (baseline: đếm các đợt thất bại ngắn tự hết để chọn số lần liên tiếp).

## BackupStale

- **Quan sát:** bản sao lưu `pg_dump` gần nhất trên `VM2` đã cũ hơn **26 giờ** (`time() - moni_pg_backup_last_success_timestamp_seconds > 93600`) hoặc lần chạy gần nhất thất bại (`moni_pg_backup_last_status == 0`), liên tục 5 phút trong khi `up{job="node"} == 1` (`moni_state: anomaly`).
- **Kiểm tra đầu tiên:** xem nhật ký `docker compose -f deploy/vm2-workload/compose.yaml logs pg-backup`, kiểm tra dung lượng đĩa và danh sách 7 file `.dump` trong volume `workload-pg-backups` cùng file metric `/textfile/pg_backup.prom`.
- **Không kết luận:** cơ sở dữ liệu chính đang sập — dịch vụ vẫn chạy, nhưng giới hạn mất dữ liệu tối đa (RPO 24h) không còn được đảm bảo nếu xảy ra sự cố đĩa.
- **Engine:** nhãn `service: pg-backup` đưa cảnh báo vào nút `pg-backup` của DAG (phụ thuộc `workload-db`). DB đang sập thì `BackupStale` là triệu chứng trong sự cố `workload-db`; DB vẫn sống thì ra thẻ riêng "Bất thường tại: pg-backup".
- **Hết cảnh báo:** khi `pg-backup` hoàn tất một bản `pg_dump -Fc` mới và vượt qua bước kiểm tra `pg_restore --list` (`moni_pg_backup_last_status = 1`).
- **Cơ sở tham số:** > 26 h hoặc lần cuối lỗi — **S**: 26 h = chu kỳ `BACKUP_INTERVAL_SECONDS` 24 h + 2 h ân hạn. `for: 5m` là **Đ** — đặt tạm, chờ baseline/EVAL.

## CloudCpuStealHigh

- **Quan sát:** tỷ lệ `CPU steal` của máy Cloud (`mode="steal"`, `path="tailscale"`) vượt `10%` liên tục 3 phút (`moni_state: anomaly`).
- **Kiểm tra đầu tiên:** `CPUCreditBalance` trên AWS CloudWatch và mức tải nền trên EC2.
- **Hết cảnh báo:** khi `CPU steal` giảm xuống dưới `10%`.
- **Cơ sở tham số:** steal > 10 %, `for: 3m` — **Đ** — đặt tạm, chờ baseline/EVAL (baseline: steal của EC2 t4g).

## CloudVmStatusCheckFailed

- **Quan sát:** `aws_ec2_status_check_failed_maximum > 0` từ CloudWatch Exporter (`path="public_api"`) liên tục 1 phút.
- **Kiểm tra đầu tiên:** trạng thái Instance/System Status Checks trong AWS EC2 Console (`ap-southeast-2`).
- **Hết cảnh báo:** khi AWS báo status check đạt (`0`).
- **Cơ sở tham số:** `> 0`, `for: 1m` — **C**: định nghĩa metric `StatusCheckFailed` của AWS EC2 (1 = kiểm tra trạng thái thất bại). `for: 1m` là **Đ** — đặt tạm, chờ baseline/EVAL.

## CloudCpuCreditsLow

- **Quan sát:** `aws_ec2_cpucredit_balance_minimum < 20` liên tục 5 phút (`moni_state: anomaly`, `type: noise`).
- **Kiểm tra đầu tiên:** giảm tải CPU nền trên EC2 `t4g.micro` (`arm64`) hoặc cân nhắc nâng loại instance.
- **Hết cảnh báo:** khi quỹ CPU Credits tích lũy vượt lại ngưỡng `20`.
- **Cơ sở tham số:** < 20 credit, `for: 5m` — **Đ** — đặt tạm, chờ baseline/EVAL (baseline: tốc độ tiêu credit → số giờ còn lại).

## ScrapePathLost

- **Quan sát:** Prometheus trên `VM1` không thu thập được `/metrics` của dịch vụ ứng dụng (`up{job=~"shop-api|items-api"} == 0` hoặc series mất khỏi discovery so với `moni:target_expected`) liên tục ít nhất 1 phút, **trong khi** probe HTTPS công khai (`job="http"`, `path="public"`) tới `/{role}/readyz` vẫn trả `HTTP 200` (`probe_success == 1`).
- **Phân loại & Engine (`type: collection`, `moni_state: unknown`):** xác nhận dịch vụ trên Cloud vẫn sống và phục vụ người dùng bình thường — chỉ kênh thu thập metric qua VPN Tailscale (cổng `:9791–9793`) bị đứt hoặc chặn. Các luật SLO (`ServiceSloFastBurn`, `ServiceSloSlowBurn`) và bất thường (`HttpLatencyAnomaly`, `HttpTrafficAnomaly`) tự động giữ im lặng, tuyệt đối không báo lỗi giả. Nếu `VpnTunnelDown` bật đồng thời, Engine gộp `ScrapePathLost` của `payment-mock` vào sự cố gốc `vpn-tunnel`.
- **Kiểm tra đầu tiên:** kiểm tra đường hầm Tailscale giữa `VM1` và `EC2` (`tailscale status`), tường lửa/bind cổng `:9791–9793` trên `EC2` và file `.runtime/prometheus/targets/shop-api.json` trên `VM1`.
- **Hết cảnh báo:** khi Prometheus thu thập lại được `/metrics` (`up == 1`).
- **Cơ sở tham số:** `for: 1m` — **Đ** — đặt tạm, chờ baseline/EVAL (baseline: đếm các đợt thất bại ngắn tự hết để chọn số lần liên tiếp).
