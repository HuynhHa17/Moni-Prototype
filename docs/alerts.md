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
| `down` | Thiết bị/dịch vụ sập | `obs = DOWN`, lan truyền theo sơ đồ, có vùng ảnh hưởng | HostDown, ContainerDown, ServiceHttpDown, GpuLost |
| `unknown` | Mất số liệu đo | `obs = UNKNOWN` tại đúng node mất đo (ExporterDown gắn `node` theo exporter) | ExporterDown, ProbeScrapeFailed, TargetMissing |
| `anomaly` | Bất thường nhưng chưa sập | Không vào `obs`, không lan truyền; gộp vào sự cố đang mở nếu node nằm trong nhánh của gốc, nếu không thì mở thẻ "Bất thường" riêng | GpuEccDoubleBit, GpuOverheat, HostHighCpu, HostHighMemory, HostOomKill, HostNetworkDegraded, Filesystem*, ContainerHighMemory, ContainerRestarting, TlsCertExpiringSoon, CpuUsageAnomaly (z-score), rule tự giám sát Prometheus/Alertmanager |

Rule nào không có nhãn `moni_state` sẽ bị Engine coi là `down`; đồng thời nhãn `type` (`service` | `collection` | `noise`, MON-02) phân loại rõ lỗi dịch vụ, lỗi kênh thu thập và cảnh báo nhiễu/tài nguyên sớm. `tests/test_alert_rules.py` kiểm tra bắt buộc cả hai nhãn trên toàn bộ tập luật.

| Cảnh báo | Loại (`type`) | Mức độ | Điều kiện | for | Đối tượng (nhãn) |
|---|---|---|---|---|---|
| ServiceHttpDown | `service` | critical | `probe_success == 0` và `up{job="http"} == 1` | 1m | host, service, instance |
| HostDown | `service` | critical | `probe_success{job="icmp"} == 0` và `up{job="icmp"} == 1` | 1m | host, instance |
| ContainerDown | `service` | warning | Container trong inventory không có `container_last_seen` mới trong 60 giây, trong khi cAdvisor trên host `up = 1` | 1m | host, project, service |
| ContainerHighMemory | `noise` | warning | working set > 70% finite memory limit, cAdvisor trên host `up = 1` | 2m | host, project, service, name |
| HostHighCpu | `noise` | warning | Hysteresis: bật khi CPU host > 85% (trung bình 2 phút), giữ firing tới khi < 75% (tự tham chiếu `ALERTS{alertstate="firing"}`) | 3m | host, instance |
| HostHighMemory | `noise` | warning | RAM đã dùng (`1 − MemAvailable/MemTotal`) > 90% | 3m | host, instance |
| HostOomKill | `noise` | warning | `increase(node_vmstat_oom_kill[10m]) > 0` và `up{job="node"} == 1` | 0 | host, instance |
| ContainerRestarting | `service` | warning | `changes(container_start_time_seconds[15m]) >= 3` theo container Compose, cAdvisor trên host `up = 1` | 0 | host, project, service, name |
| HostNetworkDegraded | `service` | warning | `100 × avg_over_time(probe_success{job="icmp"}[5m]) < 90`, có ít nhất 1 lần thành công trong 1 phút gần nhất, trạng thái ping lật ít nhất 3 lần trong 5 phút, không có quãng 90 s mất hẳn trong 5 phút (L30), `up{job="icmp"} == 1` | 2m | host, instance |
| TlsCertExpiringSoon | `service` | warning | `(probe_ssl_earliest_cert_expiry{job="http"} − time()) / 86400 < 14` và `up{job="http"} == 1` | 10m | host, service, instance |
| HostRebooted | `noise` | info | `max_over_time − min_over_time` của `node_boot_time_seconds` trong 15m > 60s | 0 | host, instance |
| FilesystemAlmostFull | `noise` | warning | `1 − avail/size` > 90% | 2m | host, mountpoint, device |
| FilesystemInodesAlmostFull | `noise` | warning | `1 − files_free/files` > 90% | 2m | host, mountpoint, device |
| ExporterDown | `collection` | warning | `up{job=~"node\|cadvisor\|blackbox-exporter\|cloud-api"} == 0` | 1m | job, instance, host |
| ProbeScrapeFailed | `collection` | warning | `up{job=~"http\|icmp\|vpn-tunnel"} == 0` | 1m | job, host, instance |
| TargetMissing | `collection` | warning | target trong inventory không còn series `up` theo `(job, host, target_id)` | 2m | job, host, target_id |
| PrometheusConfigReloadFailed | `collection` | warning | `prometheus_config_last_reload_successful == 0` | 1m | instance |
| PrometheusRuleEvaluationFailures | `collection` | warning | `increase(prometheus_rule_evaluation_failures_total[5m]) > 0` | 2m | instance |
| AlertmanagerNotificationFailed | `collection` | critical | `increase(alertmanager_notifications_failed_total[5m]) > 0`; `integration="webhook"` im khi `EngineDown`/Engine chưa sẵn sàng/`cloud-ingress` down/`VpnTunnelDown` trong 10m | 2m | integration, reason |
| PrometheusTSDBNearCap | `collection` | warning | TSDB blocks + WAL > 85% trần 5GB | 5m | instance |
| CpuUsageAnomaly | `noise` | warning | z-score CPU (5m so với nền 6h, lệch 10m) > 3 và cao hơn nền ≥ 15 điểm %, nền ≥ 3h dữ liệu, `up{job="node"} == 1` | 10m | host, instance |
| WorkloadDatabaseDown | `service` | critical | `pg_up{job="postgres"} == 0` | 1m | job, host, instance |
| GpuLost | `service` | critical | `moni:gpu_expected` (inventory, `gpu_count`) không có `DCGM_FI_DEV_GPU_TEMP{job="gpu"}` tương ứng, và `up{job="gpu"} == 1` | 1m | host, gpu, service=`gpu-<n>` |
| GpuEccDoubleBit | `service` | critical | `increase(DCGM_FI_DEV_ECC_DBE_VOL_TOTAL{job="gpu"}[10m]) > 0` | 0m | host, gpu, service=`gpu-<n>` |
| GpuOverheat | `service` | warning | `DCGM_FI_DEV_GPU_TEMP{job="gpu"} > 85` | 2m | host, gpu, service=`gpu-<n>` |
| MonitoringUplinkDown | `service` | critical | `max(probe_success{job="uplink"}) == 0` và cả hai probe được scrape | 30s | node=`vm1-uplink`, host |
| VpnTunnelDown | `service` | warning | `probe_success{job="vpn-tunnel"} == 0` (TCP qua Tailscale) hoặc 100% target `path="tailscale"` mất phản hồi | 1m | node=`vpn-tunnel` |
| CloudCpuStealHigh | `noise` | warning | `CPU steal` trên Cloud (`path="tailscale"`) > 10% | 3m | host, environment |
| CloudVmStatusCheckFailed | `service` | critical | `aws_ec2_status_check_failed_maximum{job="cloud-api"} > 0` (`path="public_api"`) | 1m | dimension_InstanceId, node=`cloud-workload` |
| CloudCpuCreditsLow | `noise` | warning | `aws_ec2_cpucredit_balance_minimum{job="cloud-api"} < 20` (`path="public_api"`) | 5m | dimension_InstanceId, node=`cloud-workload` |
| LogIngestionStopped | `collection` | warning | `(sum(rate(loki_distributor_lines_received_total[10m])) or vector(0)) == 0` | 10m | host, service |
| LogShipperDown | `collection` | warning | `(up{job="alloy"} == 0) and on(host) (up{job="node"} == 1)` | 2m | host, service |
| Watchdog | `noise` | none | `vector(1)`, luôn firing (nhịp tim) | – | – |
| EngineDown | `collection` | critical | `up{job="webhook"} == 0 or absent(up{job="webhook"})` | 1m | job, instance |
| EngineLagging | `collection` | critical | `(time() - engine_last_processed_timestamp_seconds) > 300` và `up{job="webhook"} == 1` | 2m | job, instance |
| EngineTelegramSendFailing | `collection` | critical | từ chối: `increase(moni_engine_telegram_errors_total{job="webhook",reason!~"network\|rate_limited"}[10m]) > 0`; mạng/429: `increase(...{reason=~"network\|rate_limited"}[2m]) > 0` | 5m | job, instance, reason |
| EngineFailOpenRelay | (của alert gốc) | (của alert gốc) | `ALERTS{alertstate="firing"}` (trừ `Watchdog`, `Engine*`) khi Engine không sẵn sàng | 1m | relayed_alert + nhãn của alert gốc |
| GpuThermalAnomaly | `service` | warning | `moni_ml_gpu_temp_residual_zscore > 4`, `moni_ml_gpu_temp_residual_celsius > 6`, `moni_ml_model_ready == 1` và `up{job="gpu"} == 1` | 30s | host, gpu, service=`gpu-sim` |
| HostCpuSeasonalAnomaly | `noise` | warning | `moni_ml_cpu_seasonal_zscore > 3.5`, vượt nền Fourier 24h > 15 điểm %, `moni_ml_model_ready == 1`, `up{job="node"} == 1` | 5m | host |
| DiskExhaustionForecast | `noise` | warning | `moni_ml_disk_exhaustion_eta_seconds < 14400` (< 4 giờ, OLS 15 phút), `moni_ml_model_ready == 1`, `up{job="node"} == 1` | 2m | host, mountpoint, device, fstype |
| MemoryExhaustionForecast | `noise` | warning | `moni_ml_memory_exhaustion_eta_seconds < 7200` (< 2 giờ chạm 95% RAM, OLS 15 phút), `moni_ml_model_ready == 1` | 2m | host |
| ContainerMemoryExhaustionForecast | `noise` | warning | `moni_ml_container_memory_exhaustion_eta_seconds < 3600` (< 1 giờ chạm `mem_limit`, OLS 15 phút), `moni_ml_model_ready == 1` | 1m | host, project, service Compose |
| CloudCreditExhaustionForecast | `noise` | warning | `moni_ml_cloud_credit_exhaustion_eta_seconds < 7200` (< 2 giờ cạn về 0, Theil-Sen), `moni_ml_model_ready == 1` | 3m | host, node=`cloud-workload`, path=`public_api` |
| HttpLatencyAnomaly | `service` | warning | `moni_ml_http_latency_zscore > 4`, vượt nền > 80 ms, `moni_ml_model_ready == 1`, `probe_success == 1` | 2m | host, service, path |
| ServiceMultimodalAnomaly | `service` | warning | `moni_ml_multimodal_zscore > 4.5` (Isolation Forest kết hợp Prometheus + Loki LogQL), `moni_ml_model_ready == 1`, `up{job="node"} == 1` | 1m | host, log_service, service (nếu thuộc nút DAG) |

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

- Trong lúc hồi phục, cảnh báo `anomaly` đã nằm trong sự cố thì ở lại. Cảnh báo `anomaly` **mới** (từ `recovering_since − 30 s`) ở nút thuộc vùng ảnh hưởng cũng vào sự cố này (ví dụ `ContainerHighMemory` của `postgres-exporter` bật sau khi gốc `workload-vm2` hồi phục). Nút ngoài vùng ảnh hưởng vẫn ra thẻ riêng.
- ENG-10: trên **chính nút gốc**, chỉ cảnh báo có `alertname` đã nằm trong sự cố (cùng tín hiệu bật lại) mới vào sự cố này. Tín hiệu mới trên nút gốc (ví dụ `GpuEccDoubleBit` sau `GpuLost` ở `gpu-0`) là sự cố mới, thẻ mới.
- Sự cố đóng khi mọi cảnh báo trong nó đã hết, hoặc sau `RECOVERY_HOLD` kể từ `recovering_since`. Nếu đã đóng vì hết cảnh báo mà trong thời gian giữ có hệ quả mới, sự cố được mở lại, vẫn cùng số và cùng thẻ. Chỉ khi tín hiệu mở lại nằm **trên chính nút gốc** (lỗi gốc quay lại) mới có thêm tin trả lời vào thẻ `🔁 Sự cố #N mở lại: <alertname>@<nút>` (có chuông); mở lại vì hệ quả ở nút khác (ví dụ đuôi cảnh báo bất thường của một nút thuộc vùng ảnh hưởng) chỉ sửa thẻ, không reo (L4). **Cơ sở S:** lỗi gốc quay lại là cảnh báo mới với người trực, mà Telegram không reo khi sửa tin; đuôi hệ quả của một sự cố đã báo thì không cần gọi người dậy lần nữa (lab 11/12, #51 và #56 reo 2 lần vì đuôi hệ quả).
- L60: **thẻ bất thường** (`anomaly:<nút>`) đã đóng mà cùng tín hiệu (`alertname` đã có trong thẻ) quay lại trên cùng nút trong `ANOMALY_REOPEN_WINDOW` = 30 phút thì mở lại thẻ cũ: sửa thẻ, ghi `Chập chờn: mở lại N lần`, đầu thẻ thêm `[FLAPPING]`, **không reo**. Tín hiệu khác hoặc quay lại sau 30 phút là thẻ mới; lên CRITICAL vẫn reo. **Cơ sở S:** baseline 48 giờ (17/12 14:31–15:23) một đường mạng chập chờn sinh 4 thẻ `HostNetworkDegraded` (#359–362), 4 lần reo cho cùng một hiện tượng.
- L61: cảnh báo mất dấu (`HostDown`, `ExporterDown`…) của một nút vừa thuộc một sự cố đã đóng chưa quá `RECOVERY_HOLD` mà số liệu thô thấy nút vẫn sống là **đuôi** của sự cố đó (VPN chập ngắn đóng sự cố trước khi `keep_firing_for` thả cảnh báo của EC2): không mở thẻ "mất quan sát"; còn mất dấu sau thời gian giữ thì mới có thẻ. Thẻ "mất quan sát" của nút thấy còn sống luôn ở mức WARNING; khi nó thành sự cố thật thì chỉ reo một lần (`thành sự cố`). **Cơ sở S:** baseline 17/12 02:22, VPN đứt khoảng 25 s sinh thêm thẻ #358 CRITICAL và một lần reo cho một máy đang sống.
- Hết thời gian giữ mà còn cảnh báo `anomaly` firing thì các cảnh báo đó là **residual**: không mở hay tham gia thẻ mới cho tới khi tự resolved. Lần firing mới (`starts_at` mới) xử lý bình thường.
- Gốc lỗi lại trong lúc hồi phục: thẻ quay về 🔴, không mở sự cố mới.
- "↪ được thay thế" chỉ còn dùng khi đổi phiên bản DAG (ENG-04).
- Chỉ số: `moni_engine_incidents_recovering` (gauge), `moni_engine_residual_suppressed_total` (counter).
- MTTR đo theo `recovering_since − t0` (lúc gốc hết lỗi), không theo `resolved_at`.
- **Cơ sở tham số:** `RECOVERY_HOLD` = 900 s (biến `MONI_RECOVERY_HOLD`) — **Đ** — đặt tạm, chờ benchmark đo độ dài phần "đuôi" sau khi gốc hồi phục.

**Chống nhấp nháy tại nguồn (CLN-01).** `HostDown`, `ContainerDown`,
`ServiceHttpDown`, `ExporterDown`, `ProbeScrapeFailed` và `VpnTunnelDown` có
`keep_firing_for: 1m`; `HostHighCpu` và `CpuUsageAnomaly` có
`keep_firing_for: 5m`. Điều kiện tắt rồi bật lại
trong khoảng đó vẫn là **một** cảnh báo, nên Engine không mở/đóng sự cố liên
tục và không còn nhãn `[FLAPPING]`. Đánh đổi: báo phục hồi trễ thêm đúng bằng
`keep_firing_for`; khi đo KPI "thời gian ghi nhận phục hồi" phải trừ khoảng này.

**Đối chiếu sau khởi động lại (L16).** Khi Prometheus khởi động lại, cùng một cảnh
báo có thể mang `startsAt` mới hoặc biến mất hẳn mà không có tin `resolved`.
- Engine ghép tin `firing`/`resolved` tới theo `fingerprint` vào episode đang mở
  (không phân biệt `startsAt`), chỉ tạo episode mới khi chưa có episode nào đang
  mở cùng `fingerprint`.
- Sau khi khởi động và định kỳ mỗi `RECONCILE_INTERVAL` (khi còn episode đang
  `firing`), `Reconciler` đối chiếu với Alertmanager (`/api/v2/alerts`):
  episode còn trong Alertmanager được giữ nguyên; episode không còn trong
  Alertmanager chờ `STALE_CLOSE_WAIT` rồi mới đóng (`status = resolved`,
  `ends_at` = lúc đóng, ghi chú `"đóng do mất trạng thái sau khởi động lại"` lưu
  tại `episodes.annotations_json["close_note"]` và sửa thẻ Telegram thành
  `RESOLVED` kèm ghi chú đó). Nếu cảnh báo còn `pending` rồi firing lại trong
  khoảng chờ thì giữ nguyên một episode, không đóng nhầm.
- **Cơ sở tham số:** `STALE_CLOSE_WAIT` = `660 s` (11 phút) — **S**: suy từ cấu
  hình `for:` lớn nhất trong `rules/*.yml` (`10m` = `600 s` của `CpuUsageAnomaly`,
  `LogIngestionStopped`) + `evaluation_interval` (`15 s`) + `scrape_interval`
  (`15 s`) + `30 s` lề gửi Alertmanager = `660 s`, đảm bảo dài hơn `for:` lớn
  nhất cộng chu kỳ đánh giá rule. `RECONCILE_INTERVAL` = `60 s` — **S**: bằng
  `4 × evaluation_interval` (`15 s`), đủ ngắn để phát hiện episode mất trạng
  thái khi chỉ Prometheus khởi động lại mà không gọi Alertmanager mỗi nhịp 5 s.

## Phân biệt cảnh báo giả

Cảnh báo giả là tin báo một sự cố không có thật, hoặc báo sai chỗ. Moni chặn nó ở sáu lớp. Khi nhận một tin, người trực đi lần lượt các câu hỏi dưới đây trước khi xử lý.

| Lớp | Câu hỏi của người trực | Cơ chế | Ví dụ thật trên lab (12/12/2026) |
|---|---|---|---|
| 1. Thời gian giữ `for:` | Lỗi có kéo dài không, hay chỉ chớp một cái? | Rule chỉ bắn khi điều kiện đúng liên tục suốt `for:` (1–10 phút); lỗi tự hết trước đó không thành tin | L15: 5 lỗi mạng trong 20 giây sau khi dựng lại VM1 không còn bật `EngineTelegramSendFailing` |
| 2. DOWN hay UNKNOWN | Thứ đó hỏng thật, hay chỉ là mình không nhìn thấy nó? | Mất số liệu (exporter chết, đường đo bị cắt) báo **UNKNOWN**, không báo DOWN; tín hiệu của node UNKNOWN không nâng mức thẻ (L17) | #84 exporter-down: cAdvisor chết, thẻ 🟠 ghi `UNKNOWN: cadvisor`, không có `ContainerDown` nào. #89 vpn-cut: EC2 là UNKNOWN, thẻ giữ mức warning |
| 3. Tương quan theo DAG | Tin này là nguyên nhân hay chỉ là hệ quả? | Engine gom các cảnh báo cùng nguồn vào một thẻ, chỉ ra gốc và vùng ảnh hưởng; hệ quả không thành tin riêng | #83 db-down: `ContainerDown` và `WorkloadDatabaseDown` gộp thành 1 thẻ, gốc `workload-db` |
| 4. Nhãn thử nghiệm | Có ai đang tiêm lỗi không? | `demo.sh` ghi `test_windows`; view `incidents_labeled` gắn `is_test`, dashboard "Sự cố" lọc theo "Loại sự cố" | #82–#89 đều có `is_test = t`; #81 (tắt DB bằng tay, không qua `demo.sh`) mang `is_test = f` và phải gắn nhãn lại |
| 5. Chính hệ thống giám sát | Hệ thống im lặng là vì ổn, hay vì nó đã chết? | Watchdog → deadman trên EC2 qua 2 đường; deadman dò thêm VM2 (L18); `hb-a`/`hb-b` → healthchecks.io qua kênh riêng | prometheus-off: deadman báo "chỉ VM1 im lặng", healthchecks.io báo `VM1` DOWN |
| 6. Mục "Không kết luận" | Từ tin này được phép suy ra điều gì? | Mỗi mục bên dưới ghi rõ điều **không được** kết luận | `HostDown`: `up = 0` mà ICMP vẫn thông là `ExporterDown`, không phải host sập |

Sau đợt baseline (máy rảnh, không tiêm lỗi), số tin bắn ra chính là **số cảnh báo giả mỗi ngày** của bộ rule hiện tại. Con số này dùng để chỉnh ngưỡng và `for:` theo RQ1.

## Cách đọc một cảnh báo

- **Thời gian nguồn** là `startsAt`/`endsAt` do Prometheus gửi; Engine lưu
  riêng **thời gian nhận** trong PostgreSQL. Tra cứu bằng cách mở dashboard
  **Sự cố gốc và vùng ảnh hưởng** (`/d/moni-incidents/`), xuất CSV bằng
  **Inspect → Data** (lịch sử từng alert lẻ cũng có sẵn trong chuỗi `ALERTS`
  của Prometheus).
- `dashboard` là đường dẫn tương đối của Grafana: ghép sau địa chỉ Grafana của
  lab, ví dụ `http://<VM1>:3000` + `/d/moni-host/?var-host=workload-vm2`. Không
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
  - Qua Internet công cộng (`path="public"`) tới `Caddy` HTTPS trên `EC2`: `/healthz` do Caddy tự trả lời `ok` (`service: cloud-ingress`, module `http_ingress`).
  - Grafana trên `VM1`: `http://grafana:3000/api/health` (`service: grafana`, ngoài DAG như `loki`). Probe dùng module riêng `http_grafana` (body phải có `"database": "ok"`, nên bắt được cả lỗi DB nội bộ của Grafana). Probe này hỏng thì Engine mở thẻ riêng "không khớp topology", không đánh dấu máy nào; kiểm `docker compose -f deploy/vm1-monitoring/compose.yaml ps grafana` và log `grafana`.
- **Tương quan trên DAG (`vpn-tunnel → cloud-workload → cloud-ingress`):**
  - `/healthz` lỗi nhưng `node-exporter` của `EC2` vẫn scrape được qua Tailscale → gốc **`cloud-ingress`** (Caddy). Kiểm `systemctl status caddy` trên `EC2`, log Caddy ở journald (`journalctl -u caddy`).
  - `/healthz` lỗi cùng `HostDown` của `cloud-workload` → gốc là **`cloud-workload`**, `cloud-ingress` thuộc `IMPACTED`.
  - `/healthz` vẫn đạt khi `VpnTunnelDown` → EC2 còn sống, chỉ đường Tailscale đứt; gốc **`vpn-tunnel`**.
- **Kiểm tra đầu tiên:** trên host đích chạy `docker compose ps`, xem log container tương ứng và `curl` tới URL trong nhãn `instance` từ `VM1`.
- **Hết cảnh báo:** khi probe mới thành công với `up = 1`.
- **Cơ sở tham số:** `for: 1m` — **Đ** — đặt tạm, chờ baseline/EVAL (baseline: đếm các đợt thất bại ngắn tự hết để chọn số lần liên tiếp). Topology `cloud-ingress` phụ thuộc `cloud-workload` — **S**: Caddy chạy trên chính EC2.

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
- **Trên thẻ:** dòng "Tín hiệu" ghi `ContainerHighMemory@<host>/<service Compose>`,
  ví dụ `ContainerHighMemory@workload-vm2/alloy` (L7), để biết container nào.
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
  Job `postgres` và `gpu` có mặt (L56): khi exporter treo mà container vẫn chạy,
  `pg_up` mất theo lần scrape và `GpuLost` chỉ xét khi `up{job="gpu"} == 1`, nên
  đây là tín hiệu duy nhất còn lại. Nhãn `service` của target (`postgres`,
  `gpu-sim`) đưa cảnh báo về đúng node `workload-db` / `gpu-0` thay vì cả host.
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

- **Quan sát:** Alertmanager không gửi được thông báo tới một kênh trong 5 phút gần nhất. Alertmanager 0.28.1 chỉ xuất nhãn `integration` và `reason`, **không có `receiver_name`** (đã kiểm `/metrics` trên VM1, L12b), nên Engine và deadman cùng là `integration="webhook"`, không tách được bằng metric. Vì vậy lỗi `webhook` bị im khi **nguyên nhân đã có cảnh báo** trong 10 phút gần nhất (L12, L12b):
  - `EngineDown` bắn hoặc `moni_engine_ready == 0`: Engine tắt, Alertmanager còn gửi lại một lúc sau khi Engine lên;
  - `probe_success{service="cloud-ingress"} == 0`: Caddy hỏng, đường public tới deadman mất (thẻ `cloud-ingress`, L10);
  - `VpnTunnelDown`: đường Tailscale tới deadman mất.

  Lỗi của kênh khác (`telegram`, …) luôn bắn. Điểm mù: deadman tự hỏng trong khi Engine, Caddy, VPN đều khoẻ thì rule bắn, nhưng trường hợp đó là lỗi gửi thật.
- **Đường báo:** chỉ `telegram-direct`, không qua Engine (`BYPASS_ALERTS` của Engine và Reconciler, không vào `EngineFailOpenRelay`), vì nó nói về chính đường gửi tới Engine.
- **Kiểm tra đầu tiên:** kiểm tra log `alertmanager`, trạng thái `webhook` (`/health`), sức khỏe PostgreSQL hoặc kết nối mạng/token Telegram.
- **Không kết luận:** sự cố đã được xử lý; người trực hoặc kho lịch sử có thể đang bị thiếu bản ghi.
- **Hết cảnh báo:** khi không còn lượt gửi thất bại trong cửa sổ 5 phút.
- **Cơ sở tham số:** `increase[5m] > 0` — **S**: bất kỳ lần gửi lỗi nào cũng là lỗi (ngưỡng 0). Cửa sổ loại trừ 10 phút sau `EngineDown` — **S**: dài hơn `repeat_interval` 5m của Alertmanager, đủ để các lượt gửi lại dồn ứ hết. `for: 2m` là **Đ** — đặt tạm, chờ baseline/EVAL.

## PrometheusTSDBNearCap

- **Quan sát:** tổng dung lượng blocks + WAL của Prometheus TSDB vượt 85% mức trần `5GB`.
- **Kiểm tra đầu tiên:** mở trang TSDB Status của Prometheus kiểm tra số series và cardinality của các nhãn; kiểm tra dung lượng đĩa còn lại trên VM1.
- **Không kết luận:** Prometheus đã ngừng ghi; TSDB sẽ tự cắt dữ liệu cũ sớm hơn 60 ngày khi chạm trần.
- **Hết cảnh báo:** khi dung lượng TSDB giảm xuống dưới 85% mức trần.
- **Cơ sở tham số:** `> 0.85` của 5 GiB — **S**: mẫu số lấy từ `--storage.tsdb.retention.size=5GB` trong compose VM1; 85 % chừa 0,75 GiB trước khi Prometheus tự xoá dữ liệu cũ. Tỉ lệ 85 % và `for: 5m` là **Đ** — đặt tạm, chờ baseline/EVAL.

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

## EngineTelegramSendFailing

- **Quan sát:** Engine gọi Telegram thất bại liên tục ít nhất 5 phút. Nhãn `reason`: `chat_migrated` (nhóm lên supergroup, chat ID đổi), `other` (Telegram từ chối: bot bị kick, token sai, chat không tồn tại), `network` (không có trả lời: timeout, DNS, mất kết nối), `rate_limited` (429). Từ chối thì chỉ cần bộ đếm tăng trong cửa sổ 10 phút; `network` và `rate_limited` thì phải có lỗi trong **mọi** cửa sổ 2 phút suốt 5 phút.
- **Đường báo:** `telegram-direct`, không qua Engine (`BYPASS_ALERTS`). Nếu chính kênh Telegram hỏng (cùng bot, cùng chat) thì tin này cũng không tới: khi đó hb-a ngừng ping (`moni-hb-a.sh` không ping khi rule này hoặc `AlertmanagerNotificationFailed` đang active) và healthchecks.io báo qua **bot riêng** của nó, kênh duy nhất không dùng chung bot và chat với Moni.
- **Kiểm tra đầu tiên:** log webhook trên `VM1`. Với `chat_migrated` có dòng ERROR `chat ID đã đổi thành <id>, cập nhật TELEGRAM_CHAT_ID`: sửa `TELEGRAM_CHAT_ID` trong `.env` của `VM1` và `/etc/moni-deadman/deadman.env` trên `EC2`, rồi restart webhook, alertmanager và deadman. Engine **không** tự đổi chat ID: quyết định đó thuộc người vận hành.
- **Gửi lại (L2):** theo từng sự cố, Telegram từ chối vĩnh viễn (400/401/403) thì Engine chờ 5 s, 10 s, 20 s … tối đa 300 s mới gọi lại; 429 thì chờ đúng `retry_after`; gửi được thì xoá bộ đếm. Những vòng bị bỏ qua vì đang chờ không tính là lỗi. **Cơ sở S:** lỗi vĩnh viễn không tự hết, gửi lại mỗi vòng 5 s chỉ dội Telegram và log (lab 11/12, sự cố #48: 45 lần gửi lỗi trong 4 phút); trần 300 s vẫn giữ bộ đếm lỗi tăng trong cửa sổ 10 phút của rule.
- **Không kết luận:** sự cố đã được báo; trong lúc rule này bắn, thẻ sự cố mới có thể không tới ai.
- **Hết cảnh báo:** từ chối: khi không còn lỗi mới trong 10 phút; mạng/429: khi 2 phút không còn lỗi.
- **Cơ sở tham số:** từ chối `increase[10m] > 0`, mạng/429 `increase[2m] > 0`, cả hai `for: 5m` — **S**. L1, lab 11/12: chat ID đổi, khoảng 30 phút không thẻ nào tới mà không có cảnh báo. Từ chối bị giãn tới 300 s (L2) nên cần cửa sổ 10 phút mới thấy liên tục. Lỗi mạng và 429 được gửi lại mỗi vòng, nên kênh mất mạng thật làm bộ đếm tăng trong mọi cửa sổ 2 phút. L15, lab 11/12 21:30: dựng lại VM1, có 5 lỗi `TimeoutError`/`URLError` trong 20 giây rồi mọi lần gửi đều được. Rule cũ (`increase[10m]` cho mọi lỗi) đã giữ cảnh báo bật tới khoảng 10 phút và làm hb-a ngừng ping vô cớ.

## EngineFailOpenRelay

- **Quan sát:** Engine ngừng được Prometheus thu thập (`up{job="webhook"} != 1`)
  **hoặc** tiến trình vẫn sống nhưng mất kết nối PostgreSQL
  (`moni_engine_ready{job="webhook"} == 0`) liên tục 1 phút. Mọi alert đang
  **firing** (không tính alert còn pending, `Watchdog` và `Engine*`) được Prometheus chuyển thẳng qua `telegram-direct`,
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


## LogShipperDown

- **Quan sát:** Prometheus không scrape được Alloy của một máy (`up{job="alloy"} == 0`)
  liên tục 2 phút trong khi `node-exporter` của chính máy đó vẫn trả lời (L58).
  `LogIngestionStopped` chỉ nhìn tổng cả 3 máy nên không thấy khi riêng một Alloy chết.
- **Kiểm tra đầu tiên:** trên máy đó chạy `docker compose ps alloy` và
  `docker compose logs --tail 50 alloy`; khởi động lại bằng `docker compose up -d alloy`.
- **Không kết luận:** dịch vụ đang lỗi. Chỉ log container và journald của máy này
  đang mất. Khi cả máy không với tới được (VPN đứt, máy tắt) cảnh báo này im, vì
  `HostDown` / `ExporterDown` đã nói điều đó.
- **Hết cảnh báo:** khi scrape Alloy thành công trở lại.
- **Cơ sở tham số:** `for: 2m` — **Đ** — đặt tạm: dài hơn một lần Alloy khởi động lại.

## MonitoringUplinkDown

- **Quan sát:** Blackbox trên VM1 không ping được cả hai resolver công khai
  (`job="uplink"`) liên tục 30 giây: VM1 không còn đường ra Internet (L62).
- **Kiểm tra đầu tiên:** trên VM1 `ip route`, ping tới resolver công khai, DNS; card
  mạng NAT/bridge của máy ảo và router phía nhà.
- **Không kết luận:** EC2, Caddy hay đường hầm hỏng. Chúng được quan sát qua đường này
  nên Engine đánh dấu UNKNOWN trong cùng thẻ gốc `vm1-uplink`. VM2 đi mạng nội bộ nên
  vẫn được giám sát; lỗi của VM2 lúc này vẫn là thẻ riêng. Thẻ Telegram chỉ tới được khi
  đường ra có lại (Engine gửi lại).
- **Hết cảnh báo:** khi một trong hai resolver trả lời lại.
- **Cơ sở tham số:** `for: 30s`, cần **cả hai** resolver chết — **S**: lab 16/12 14:04 VM1 mất Internet khoảng 8 phút sinh 6 sự cố gốc sai; một resolver chập chờn không phải mất đường ra.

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

## GpuLost

- **Quan sát:** một GPU có trong inventory (`moni:gpu_expected{host, gpu, service}`, sinh từ `gpu_count` của host có profile `gpu`, mặc định 1) không có series `DCGM_FI_DEV_GPU_TEMP{job="gpu"}`, trong khi exporter vẫn trả lời (`up{job="gpu"} == 1`), liên tục 1 phút. Cảnh báo giữ suốt thời gian GPU vắng (L3: bản cũ dùng cửa sổ 10 phút nên tự hết sau 10 phút dù GPU vẫn mất, sự cố #48). Trên lab là `gpu-sim` lỗi `lost` (XID 79 trong 60 giây rồi GPU biến mất); trên máy thật là GPU rớt khỏi bus PCIe.
- **Engine:** nhãn `service="gpu-<n>"` (gắn ở `metric_relabel_configs` của job `gpu`) đưa cảnh báo vào nút `gpu-0` của DAG (`depends_on: workload-vm2`). Gốc `gpu-0`, không có vùng ảnh hưởng; không đánh dấu cả `workload-vm2`.
- **Không kết luận:** exporter chết — khi đó `up{job="gpu"} == 0` và là việc của `ExporterDown`, rule này không bắn.
- **Kiểm tra đầu tiên:** XID gần nhất trên dashboard GPU, `nvidia-smi` và `dmesg` trên máy chủ GPU. Lab: `./demo.sh gpu-lost stop`.
- **Hết cảnh báo:** khi series GPU xuất hiện lại.
- **Cơ sở tham số:** so với inventory, `for: 1m` — **S**: inventory nói máy có bao nhiêu GPU (cùng cách với `moni:container_expected`), nên GPU vắng bao lâu thì cảnh báo bấy lâu; `for: 1m` (4 lần scrape) để không bắn vì một lần scrape hụt. Biểu thức chỉ dùng metric chuẩn của dcgm-exporter nên dùng được cho GPU thật; thêm GPU thì tăng `gpu_count`.

## GpuEccDoubleBit

- **Quan sát:** bộ đếm lỗi ECC kép `DCGM_FI_DEV_ECC_DBE_VOL_TOTAL` tăng trong 10 phút qua (`moni_state: anomaly`, critical). Lab: `gpu-sim` lỗi `ecc` (bộ đếm +1, XID 48).
- **Kiểm tra đầu tiên:** XID trên dashboard GPU; ngừng giao việc mới cho GPU đó.
- **Hết cảnh báo:** 10 phút sau lần tăng cuối (bộ đếm không bao giờ giảm, như phần cứng thật).
- **Cơ sở tham số:** `> 0`, `for: 0m` — **C**: lỗi ECC kép là lỗi bộ nhớ không sửa được; NVIDIA khuyến nghị cách ly GPU. Lưu ý: trong `default-counters.csv` của dcgm-exporter, dòng `DCGM_FI_DEV_ECC_DBE_VOL_TOTAL` bị comment; máy GPU thật phải bật nó trong file counters.

## GpuOverheat

- **Quan sát:** `DCGM_FI_DEV_GPU_TEMP{job="gpu"} > 85` liên tục 2 phút (`moni_state: anomaly`, warning). Lab: `gpu-sim` lỗi `fan` (nhiệt mục tiêu `max(95, bình thường + 30)` °C, leo dần qua 3–4 phút, SM clock giảm xuống 1000 MHz khi ≥ 87 °C). Mức sàn 95 °C (L9) — **S**: quạt hỏng thì GPU quá nhiệt ở mọi mức tải, kể cả lúc nghỉ; bản cũ chỉ +30 °C nên GPU nghỉ đứng ở khoảng 65 °C và không có thẻ.
- **Kiểm tra đầu tiên:** quạt, luồng gió, nhiệt độ phòng máy và SM clock trên dashboard GPU.
- **Hết cảnh báo:** khi nhiệt độ về dưới 85 °C.
- **Cơ sở tham số:** 85 °C, `for: 2m` — **Đ**: gần ngưỡng giảm xung của GPU datacenter; chờ baseline.

**Tên metric:** theo `default-counters.csv` của NVIDIA dcgm-exporter tới bản 4.8.x. Từ 4.9.0 NVIDIA đổi tên có hậu tố đơn vị (vd `DCGM_FI_DEV_GPU_TEMP_CELSIUS`); dùng exporter mới thì phải đổi tên trong `rules/gpu.yml` và dashboard GPU.

## WorkloadDatabaseDown

- **Quan sát:** `pg_up{job="postgres"} == 0` liên tục 1 phút trên `VM2`: `postgres-exporter` còn chạy nhưng không kết nối được PostgreSQL.
- **Engine:** gốc là **`workload-db`**; trong DAG không có nút nào phụ thuộc nó nên vùng ảnh hưởng rỗng.
- **Kiểm tra đầu tiên:** `docker compose -f deploy/vm2-workload/compose.yaml ps postgres postgres-exporter` và `docker compose -f deploy/vm2-workload/compose.yaml logs postgres`.
- **Hết cảnh báo:** khi PostgreSQL khởi động lại (`pg_up == 1`).
- **Cơ sở tham số:** `for: 1m` — **Đ** — đặt tạm, chờ baseline/EVAL (baseline: đếm các đợt thất bại ngắn tự hết để chọn số lần liên tiếp).

## CloudCpuStealHigh

- **Quan sát:** tỷ lệ `CPU steal` của máy Cloud (`mode="steal"`, `path="tailscale"`) vượt `10%` liên tục 3 phút (`moni_state: anomaly`).
- **Kiểm tra đầu tiên:** `CPUCreditBalance` trên AWS CloudWatch và mức tải nền trên EC2.
- **Hết cảnh báo:** khi `CPU steal` giảm xuống dưới `10%`.
- **Cơ sở tham số:** steal > 10 %, `for: 3m` — **Đ** — đặt tạm, chờ baseline/EVAL (baseline: steal của EC2 t4g).

## CloudVmStatusCheckFailed

- **Quan sát:** `aws_ec2_status_check_failed_maximum{job="cloud-api"} > 0` từ `cloudwatch-exporter` trên VM1 (`path="public_api"`) liên tục 1 phút.
- **Thu thập:** job `cloud-api` (`static_configs` `cloudwatch-exporter:9106`), `scrape_interval: 120s`, `scrape_timeout: 60s`. Khoá AWS chỉ nằm trong `deploy/vm1-monitoring/prometheus/secrets/aws_credentials` (IAM chỉ đọc), không qua biến môi trường. Exporter chết thì `ExporterDown` mở thẻ riêng (`service: cloudwatch-exporter`), không đánh dấu `cloud-workload`.
- **Kiểm tra đầu tiên:** trạng thái Instance/System Status Checks trong AWS EC2 Console (`ap-southeast-2`).
- **Hết cảnh báo:** khi AWS báo status check đạt (`0`).
- **Cơ sở tham số:** `> 0` — **C**: định nghĩa metric `StatusCheckFailed` của AWS EC2 (1 = kiểm tra trạng thái thất bại). `for: 1m` là **Đ** — đặt tạm, chờ baseline/EVAL. `scrape_interval: 120s` — **S**: EC2 basic monitoring về ở mức 1–5 phút nên 120 s đủ bắt; chi phí API khoảng 3 metric × 720 lần/ngày ≈ 0,02 USD/ngày (~0,65 USD/tháng). Số liệu CloudWatch trễ khoảng 10 phút so với thực tế (độ trễ của AWS) — **C**; exporter dùng giờ scrape làm timestamp (`set_timestamp: false`), nếu không mẫu nằm ngoài cửa sổ 5 phút của rule và rule không bao giờ bắn.

## CloudCpuCreditsLow

- **Quan sát:** `aws_ec2_cpucredit_balance_minimum{job="cloud-api"} < 20` liên tục 5 phút (`moni_state: anomaly`, `type: noise`).
- **Kiểm tra đầu tiên:** giảm tải CPU nền trên EC2 `t4g.micro` (`arm64`) hoặc cân nhắc nâng loại instance.
- **Hết cảnh báo:** khi quỹ CPU Credits tích lũy vượt lại ngưỡng `20`.
- **Cơ sở tham số:** < 20 credit, `for: 5m` — **Đ** — đặt tạm, chờ baseline/EVAL (baseline: tốc độ tiêu credit → số giờ còn lại). Số liệu CloudWatch trễ khoảng 10 phút so với thực tế (độ trễ của AWS) — **C**; exporter dùng giờ scrape làm timestamp (`set_timestamp: false`), nếu không mẫu nằm ngoài cửa sổ 5 phút của rule và rule không bao giờ bắn.

## HostOomKill

- **Quan sát:** bộ đếm `node_vmstat_oom_kill` của kernel tăng trong 10 phút gần nhất: kernel đã giết ít nhất một tiến trình vì hết bộ nhớ, của cả host hoặc của một cgroup (container chạm `mem_limit`).
- **Kiểm tra đầu tiên:** trên host chạy `sudo dmesg -T | grep -i -E 'killed process|oom'`. Dòng `oom-kill:` cho biết tên tiến trình và `oom_memcg` (cgroup của container nào). Sau đó `sudo docker ps -a` để xem container nào vừa khởi động lại.
- **Không kết luận:** OOM không có nghĩa dịch vụ đã chết. Kernel giết tiến trình chiếm nhiều nhất, có thể chỉ là một tiến trình phụ. Xem `ContainerDown` và `ContainerRestarting` để biết dịch vụ có bị ảnh hưởng hay không.
- **Hết cảnh báo:** 10 phút sau lần OOM cuối.
- **Cơ sở tham số:** `increase[10m] > 0`, `for: 0` — **S**: mỗi lần OOM đã là sự kiện thật (bộ đếm của kernel không tăng ngẫu nhiên), nên không cần chờ; cửa sổ 10 phút để người trực kịp thấy.

## ContainerRestarting

- **Quan sát:** một container Compose khởi động lại từ 3 lần trở lên trong 15 phút (`container_start_time_seconds` của cùng container đổi giá trị). Docker khởi động lại container theo restart policy, giữ nguyên ID, nên mỗi lần chết ngắn hơn 1 phút thì `ContainerDown` (cần vắng 60 giây và `for: 1m`) không thấy.
- **Kiểm tra đầu tiên:** `sudo docker ps -a` (cột STATUS, số lần restart), log của service trên dashboard `moni-logs` ngay trước mỗi lần chết, và `HostOomKill` cùng lúc (chết vì hết RAM).
- **Không kết luận:** container được tạo lại bằng `docker compose up` có ID mới, không tính là restart ở rule này.
- **Hết cảnh báo:** khi trong 15 phút gần nhất còn dưới 3 lần khởi động lại.
- **Cơ sở tham số:** `>= 3` trong `15m` — **Đ** — đặt tạm: 1–2 lần có thể là cập nhật hay bảo trì; chờ baseline.

## HostNetworkDegraded

- **Quan sát:** tỉ lệ kiểm tra ICMP thành công tới host trong 5 phút dưới 90%, nhưng host vẫn trả lời ít nhất một lần trong phút gần nhất. Mỗi lần kiểm tra là một gói echo, nên tỉ lệ này xấp xỉ tỉ lệ gói đến nơi.
- **Kiểm tra đầu tiên:** trên host `ip -s link` (cột errors, dropped), `tc qdisc show` (giới hạn hoặc `netem`); từ VM1 `ping -c 50` tới host để đo lại.
- **Không kết luận:** host mất hẳn (không trả lời suốt 1 phút) là `HostDown`, không phải rule này. Từ L30, một lần mất hẳn rồi hồi phục cũng không bật rule này: một lần mất chỉ làm trạng thái ping lật 2 lần, và mọi quãng 90 s mất hẳn trong 5 phút gần nhất đều loại cảnh báo (trước L30, cắt VPN 3 phút ngày 13/12 sinh báo giả #156 sau khi đường đã nối lại). Mất gói làm scrape chập chờn, nên có thể kèm `ExporterDown`/`ProbeScrapeFailed` ngắn: đó là hệ quả, gốc vẫn là mạng.
- **Hết cảnh báo:** khi tỉ lệ thành công trong 5 phút trở lại từ 90% trở lên.
- **Cơ sở tham số:** `< 90 %` trong `5m`, `for: 2m` — **Đ** — đặt tạm: lab bình thường đạt 100%; với 20 mẫu trong 5 phút, 2 gói mất đã là 90%. Chờ baseline. `changes >= 3` và quãng `90s` — **Đ** (L30): một lần mất hẳn lật đúng 2 lần; với mất gói ngẫu nhiên 25% xác suất có 6 lần trượt liên tiếp (90 s) trong 5 phút dưới 1%. Có test promtool cho cả ca mất gói ngẫu nhiên lẫn ca mất hẳn rồi hồi phục.

## TlsCertExpiringSoon

- **Quan sát:** chứng chỉ HTTPS của endpoint được probe (EC2 `/healthz`) còn dưới 14 ngày.
- **Kiểm tra đầu tiên:** trên EC2 `sudo journalctl -u caddy --since -2d | grep -i -E 'renew|acme|certificate'`. Lỗi thường gặp: DuckDNS không trỏ đúng IP, cổng 80/443 bị chặn ở security group, bị Let's Encrypt giới hạn số lần cấp.
- **Không kết luận:** probe HTTP thường (không TLS) không có series này, nên không có cảnh báo không có nghĩa mọi endpoint đều có chứng chỉ tốt.
- **Hết cảnh báo:** khi Caddy gia hạn xong và chứng chỉ mới còn từ 14 ngày trở lên.
- **Cơ sở tham số:** `< 14` ngày, `for: 10m` — **C**: Caddy gia hạn khi còn khoảng 1/3 thời hạn (`renewal_window_ratio` mặc định 0.3333 theo tài liệu directive `tls` của Caddy: khoảng 30 ngày với chứng chỉ 90 ngày), nên dưới 14 ngày là gia hạn đã thất bại nhiều lần.

## GpuThermalAnomaly

- **Quan sát:** nhiệt độ thực tế của GPU cao hơn giá trị kỳ vọng theo mô hình quán tính nhiệt bậc 1 (`FirstOrderResidualModel` trong `moni-ml`, học trực tuyến hằng số thời gian `tau` từ `DCGM_FI_DEV_GPU_UTIL`) trên `6 °C` và vượt `4` MAD z-score liên tục 30 giây. Nhãn `service="gpu-sim"` đưa cảnh báo về đúng nút DAG **`gpu-0`**.
- **Kiểm tra đầu tiên:** tốc độ quạt, luồng gió, SM clock và nhiệt độ GPU trên dashboard `moni-ml` và `moni-gpu`; phát hiện lỗi quạt kẹt ngay cả khi GPU đang rảnh (`~45 °C`, sớm hơn nhiều phút so với ngưỡng tĩnh `GpuOverheat > 85 °C`).
- **Không kết luận:** GPU đã dừng hoặc giảm xung nếu nhiệt độ tuyệt đối còn thấp; nếu sau đó xảy ra `GpuLost`, Engine tự động gắn cảnh báo này vào dòng **Dấu hiệu từ trước** (khối E3).
- **Hết cảnh báo:** khi phần dư nhiệt độ quay về dải nền theo mức tải.
- **Cơ sở tham số:** `z > 4`, phần dư `> 6 °C`, `for: 30s` — **Đ** — đặt tạm, kiểm chứng độ sớm (lead-time) và điểm NAB qua `src/ml/eval/`.

## HostCpuSeasonalAnomaly

- **Quan sát:** CPU trung bình 5 phút của host vượt đường nền chu kỳ Fourier 24 giờ (fit bằng Huber IRLS sau khi đã lọc bỏ các khung giờ thử nghiệm `test_window_ranges` của `demo.sh`) trên 15 điểm phần trăm và `> 3.5` MAD z-score liên tục 5 phút.
- **Kiểm tra đầu tiên:** chạy `top` hoặc `ps -eo pid,comm,%cpu --sort=-%cpu | head` trên host đích; đối chiếu dải băng nền 24h trên dashboard `moni-ml`.
- **Không kết luận:** dịch vụ trên host đã lỗi nếu các probe HTTP/DB vẫn đạt.
- **Hết cảnh báo:** khi CPU 5 phút trở lại trong dải băng chu kỳ của khung giờ hiện tại.
- **Cơ sở tham số:** `z > 3.5`, chênh `> 0.15`, `for: 5m` — **Đ** — đối chứng trực tiếp với `CpuUsageAnomaly` (z-score 6h) trên bộ đo NAB và Moni-NAB.

## DiskExhaustionForecast

- **Quan sát:** bộ dự báo kháng nhiễu hai cửa sổ `TheilSenForecaster` (`15m` và `3h`, kèm cổng đơn điệu phân vị độ dốc `p25 > 0` và mức sàn 30%) ước tính filesystem sẽ chạm 100% trong dưới 4 giờ (`14400 s`).
- **Kiểm tra đầu tiên:** trên host chạy `df -h` và tìm thư mục tăng dung lượng liên tục; đối chiếu đường ETA trên dashboard `moni-ml`.
- **Không kết luận:** đĩa đã đầy ngay lúc này; các đợt ghi rồi xóa file tạm ngắn hạn được bước kiểm tra đuôi lọc bỏ để tránh báo giả như `predict_linear` OLS.
- **Hết cảnh báo:** khi tốc độ tăng đĩa dừng lại hoặc dung lượng trống được giải phóng (`ETA` về `+Inf` hoặc `>= 4h`).
- **Cơ sở tham số:** `ETA < 14400 s` (4 giờ), sàn `30%`, `for: 2m` — **Đ** — đo sai số MAE/MedAE qua kịch bản `disk-full-slow` và `src/ml/eval/forecast_eval.py`.

## MemoryExhaustionForecast

- **Quan sát:** hồi quy tuyến tính 15 phút (predict_linear) dự báo tỷ lệ RAM đã dùng của host (đã qua mức sàn 50%) đang tăng đơn điệu và sẽ chạm ngưỡng cạn kiệt 95% trong dưới 2 giờ (`7200 s`).
- **Kiểm tra đầu tiên:** trên host chạy `free -h`, `ps -eo pid,comm,%mem --sort=-%mem | head` và `docker stats --no-stream` để cô lập tiến trình rò rỉ bộ nhớ trước khi chạm `HostHighMemory` (90%) hoặc `HostOomKill`.
- **Không kết luận:** đã xảy ra OOM kill ở thời điểm hiện tại.
- **Hết cảnh báo:** khi xu hướng tăng RAM chấm dứt (`ETA >= 7200 s` hoặc `+Inf`).
- **Cơ sở tham số:** `ETA < 7200 s` (2 giờ), sàn `50%`, `for: 2m` — **Đ** — đo độ sớm qua `src/ml/eval/lead_time.py`.

## ContainerMemoryExhaustionForecast

- **Quan sát:** working set của một container có `mem_limit` hữu hạn đang tăng bền vững (trên mức sàn 45% limit) và hồi quy tuyến tính 15 phút dự báo chạm `100% mem_limit` trong dưới 1 giờ (`3600 s`). Giữ nguyên nhãn `container_label_com_docker_compose_service` nên cảnh báo của `postgres` trỏ đúng về nút **`workload-db`** trên DAG.
- **Kiểm tra đầu tiên:** chạy `docker stats --no-stream` trên VM workload và xem log của container trên dashboard `moni-logs` để phát hiện rò rỉ bộ nhớ sớm trước khi container bị kernel giết OOM.
- **Không kết luận:** container đã dừng hoặc đã vượt `mem_limit`.
- **Hết cảnh báo:** khi working set ngừng tăng hoặc giảm xuống (`ETA >= 3600 s` hoặc `+Inf`).
- **Cơ sở tham số:** `ETA < 3600 s` (1 giờ), sàn `45%`, `for: 1m` — **Đ** — kiểm chứng độ sớm trên kịch bản rò rỉ RAM / `container-oom`.

## CloudCreditExhaustionForecast

- **Quan sát:** quỹ `CPUCreditBalance` của máy AWS EC2 dòng burstable `t4g.micro` (khi đã xuống dưới 80 credit) đang bị đốt âm liên tục theo ước lượng Theil-Sen và dự kiến chạm `0` trong dưới 2 giờ (`7200 s`). Mang nhãn `node="cloud-workload"` nên gắn đúng nút Cloud trên DAG.
- **Kiểm tra đầu tiên:** kiểm tra tiến trình ngốn CPU trên `cloud-workload` và theo dõi `CloudCpuStealHigh` trước khi máy bị AWS bóp xung nhịp về mức nền.
- **Không kết luận:** EC2 đã bị bóp xung ngay thời điểm báo; đây là dự báo sớm trước `CloudCpuCreditsLow (< 20)`.
- **Hết cảnh báo:** khi tải CPU trên EC2 giảm và tốc độ tích lũy credit dương trở lại.
- **Cơ sở tham số:** `ETA < 7200 s` (2 giờ), trần xét `< 80` credit, `for: 3m` — **Đ** — đặt tạm, chờ đo thực nghiệm trên lab Cloud.

## HttpLatencyAnomaly

- **Quan sát:** thời gian phản hồi `probe_duration_seconds{job="http"}` của endpoint được giám sát (`cloud-ingress` qua Caddy trên EC2 hoặc `grafana` trên VM1) vượt giá trị kỳ vọng của mô hình `FourierSeasonalModel` trên `80 ms` và lệch trên `4` MAD z-score liên tục 2 phút trong khi `probe_success == 1`.
- **Kiểm tra đầu tiên:** mở dashboard `moni-logs` và `moni-ml` theo `host` và `service` để đối chiếu độ trễ upstream, CPU/RAM và dòng log truy cập trước khi dịch vụ chuyển sang `ServiceHttpDown`.
- **Không kết luận:** endpoint đã ngừng phục vụ; nếu sau đó xảy ra `ServiceHttpDown` tại `cloud-ingress`, Engine gắn cảnh báo này làm **Dấu hiệu từ trước** (E3).
- **Hết cảnh báo:** khi độ trễ HTTP quay về dải băng kỳ vọng.
- **Cơ sở tham số:** `z > 4`, chênh `> 0.08 s`, `for: 2m` — **Đ** — kiểm chứng qua bộ đo `src/ml/eval/`.

## ServiceMultimodalAnomaly

- **Quan sát:** mô hình `MultimodalIsolationForest` (Bước 2 trong `moni-ml`) kết hợp 5 đặc trưng đồng bộ mỗi phút từ **Prometheus** (CPU host, RAM container/host hoặc độ trễ HTTP) và **Loki LogQL** (tốc độ dòng lỗi `error/fatal/5xx/auth-fail`, tỷ lệ lỗi trên tổng log, đột biến lưu lượng log của mọi dịch vụ trên VM1, VM2, EC2 — loại trừ `moni-chaos` và thiết bị mô phỏng `gpu-sim`) vượt `4.5` z-score liên tục 1 phút. Với các dịch vụ thuộc nút DAG (`postgres`/`postgres-exporter` → `workload-db`, `caddy` → `cloud-ingress`, `node-exporter`, `cadvisor`), nhãn `service` được gắn tự động; các dịch vụ cấp máy (`ssh`, `alloy`) quy về nút `host` mà không sinh cảnh báo lệch topology.
- **Kiểm tra đầu tiên:** mở dashboard `moni-logs` với `host` và `log_service` để đọc dòng lỗi vừa xuất hiện, đồng thời xem hai chỉ số phân rã `moni_ml_log_subspace_zscore` và `moni_ml_metric_subspace_zscore` trên dashboard `08 · Dự báo & Phát hiện Bất thường ML` để biết bất thường đến từ Log, Metric hay cả hai đồng thời.
- **Không kết luận:** dịch vụ đã sập (`DOWN`); đây là dấu hiệu suy giảm đa chiều sớm trước khi dịch vụ treo hoặc crash (Engine tự gắn vào **Dấu hiệu từ trước** E3 nếu dịch vụ sập trong 30 phút kế tiếp).
- **Hết cảnh báo:** khi tốc độ dòng lỗi trên Loki và áp lực tài nguyên trên Prometheus cùng hạ về vùng vận hành bình thường.
- **Cơ sở tham số:** `z > 4.5`, `err_rate >= 3 dòng/phút` hoặc đồng thời `log_z >= 1.8 & metric_z >= 1.8`, `for: 1m` — **Đ** — đối chứng trực tiếp Bước 2 (Metric + Log) với Bước 1 (chỉ Metric) và Mốc 0 trong `src/ml/eval/`.
