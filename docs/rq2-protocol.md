# RQ2 · Bản cam kết đo: Engine v2 so với Alertmanager cấu hình hoàn chỉnh (L30)

Tài liệu này viết **trước** khi code Engine v2. Commit đầu tiên chứa file này là **mốc cam kết**: giả thuyết, cấu hình đối chứng, kịch bản, đáp án và cách chấm dưới đây không được sửa sau khi đã thấy kết quả. Thay đổi nào cũng phải ghi ở mục 10 kèm lý do và ngày, và kết quả báo cáo phải nói rõ nó được đo theo bản nào.

## 1. Vì sao có bản này

Benchmark v1 ngày 13/12/2026 (`docs/benchmark.md`, báo cáo trực quan "Benchmark Moni 13/12") cho kết quả:

- 25/25 lần chạy sạch có gốc **cuối cùng** đúng.
- Trên bộ kịch bản một lỗi, Engine **chưa ít ồn hơn** Alertmanager cấu hình hoàn chỉnh. Ở ca cắt VPN, Alertmanager đối chứng gửi ít tin hơn, tin đầu đúng gốc, không báo sai.
- Hai điểm yếu của Engine v1:
  1. **Thẻ đầu sai gốc ở 10/10 sự cố cắt VPN.** `HostDown`/`ExporterDown` của EC2 tới trước `VpnTunnelDown`, Engine gửi thẻ với gốc tạm `cloud-workload` rồi mới dời sang `vpn-tunnel` (log: `dời gốc cloud-workload -> vpn-tunnel`).
  2. **Báo giả `HostNetworkDegraded` sau khi VPN nối lại** (sự cố #156). Đã sửa ở luật Prometheus dùng chung (L30), cả Alertmanager lẫn Engine đều hưởng.
- Alertmanager đối chứng **không gửi tin nào** cho mất GPU, disk đầy và 1/5 caddy chết, vì benchmark gỡ lỗi khoảng 8 s sau khi cảnh báo bật, nên cảnh báo hết trước `group_wait`. Đó là thiên lệch của cách đo; v2 giữ lỗi thêm 60 s.

Kết luận v1: để chứng minh Engine có giá trị, phải đo ở chỗ Alertmanager có **giới hạn cấu trúc**, không phải ở ca một lỗi.

## 2. Giới hạn cấu trúc của Alertmanager (v0.28.1)

| # | Giới hạn | Bằng chứng |
|---|---|---|
| W1 | Cảnh báo mới vào một nhóm đã gửi tin đầu phải chờ tới `group_interval` kế tiếp | Tài liệu cấu hình Alertmanager: cảnh báo lỡ `group_wait` được gửi ở `group_interval` kế tiếp; cảnh báo hết trước `group_wait` thì không có tin |
| W2 | Luật chặn che cả lỗi thật, kể cả **che bắc cầu** qua một cảnh báo đang bị chặn | Luật chặn chỉ so nhãn. Bằng chứng "máy còn sống" (`up == 1`) là trạng thái bình thường, không sinh cảnh báo, nên không dùng được trong luật. Mã nguồn `inhibit/inhibit.go` v0.28.1: `Inhibitor.run` đưa mọi cảnh báo khớp `source_matchers` vào bộ nhớ nguồn mà không kiểm cảnh báo đó có đang bị chặn hay silence; chỉ cảnh báo đã resolved bị bỏ khi so (`hasEqual`) |
| W3 | Không có thứ tự thời gian: không phân biệt dư chấn, dấu hiệu báo trước, bất thường độc lập | Luật chặn chỉ xét "nguồn đang bắn" lúc so |
| W4 | Không có trạng thái "không quan sát được" | Một cảnh báo chỉ có gửi hoặc bị chặn |

Phản biện đã lường trước: *"sao không viết `HostDown` = ping chết **và** node-exporter chết?"*. Làm vậy là đưa phần tương quan vào từng luật PromQL, mỗi cặp tín hiệu một luật, thêm máy thì thêm luật: đó chính là chi phí mà Engine thay bằng một sơ đồ phụ thuộc (DAG). Nhóm giữ `HostDown` theo cách làm chuẩn của blackbox exporter (ICMP).

## 3. Các nhánh được so

| Nhánh | Là gì | Cách đo |
|---|---|---|
| **A** | Alertmanager mặc định (chưa cấu hình): `group_by ['...']`, không chặn, mỗi cảnh báo một tin. **Chỉ là mốc sàn**, không phải đối thủ | Mô phỏng từ chuỗi cảnh báo đã ghi |
| **B1** | Alertmanager "gom theo máy", tối ưu **ít tin** (mục 4) | **Đo thật**: `alertmanager-baseline` chạy song song, ghi `am-sink` `/b1`; gửi Telegram nhóm riêng nếu có `TELEGRAM_CHAT_ID_BASELINE` |
| **B2** | Alertmanager "gom theo máy + tên cảnh báo", tối ưu **không trễ, không che** (mục 4) | **Đo thật**: `alertmanager-baseline-b2`, ghi `am-sink` `/b2` |
| **C v1** | Engine trước L31 | Chạy lại chuỗi `events` đã ghi, theo đúng `received_at` (không dùng bảng gộp `episodes`, để giữ độ lệch vài giây giữa tín hiệu) |
| **C v2** | Engine sau L31–L35 | Chạy thật trên lab |
| **C v2 − Ex** | Engine v2 tắt từng cải tiến (ablation) | Chạy lại chuỗi `events` |

**Đối thủ chính của Engine là B1 và B2** (Alertmanager đủ luật). A chỉ để trả lời câu "cấu hình Alertmanager có giúp gì không" (A so với B); câu chính của RQ2 là B so với C.

B1 và B2 cũng được mô phỏng trong `eval_rq2.py` để đối chiếu với số đo thật. Lệch nhau thì số đo thật là số dùng trong báo cáo.

## 4. Cấu hình Alertmanager đối chứng

Chung: `group_wait 30s`, `repeat_interval 4h`, `Watchdog` đi `blackhole`. File: `deploy/vm1-monitoring/alertmanager/baseline/alertmanager-baseline.yml` (B1), `alertmanager-baseline-b2.yml` (B2).

| | B1 "gom theo máy" | B2 "gom theo máy + tên cảnh báo" |
|---|---|---|
| `group_by` | `[host]` | `[host, alertname]` |
| `group_interval` | 5m | 1m |
| Đánh đổi | Ít tin; lỗi thứ hai cùng máy chờ tới 5 phút; luật 1 che mọi thứ cùng máy | Không trễ, không che bằng chứng dương; nhiều tin hơn |

**Luật chặn** (B1 có 9 luật; B2 giống B1 trừ luật 1):

| # | Nguồn | Đích | `equal` | Lý do | Kịch bản liên quan |
|---|---|---|---|---|---|
| 1 (B1) | `HostDown` | mọi `alertname!~"HostDown\|Watchdog"` | `host` | Máy chết thì mọi cảnh báo khác của máy là hệ quả | W2 (dự đoán B1 che lỗi thật) |
| 1 (B2) | `HostDown` | `ExporterDown\|TargetMissing\|ProbeScrapeFailed\|HostNetworkDegraded` | `host` | Chỉ che những gì cũng là "không thấy"; cảnh báo "thấy hỏng" vẫn gửi | W2 |
| 2 | `CloudVmStatusCheckFailed` | `host="cloud-workload"`, trừ chính nó | – | AWS xác nhận EC2 hỏng | – |
| 3 | `VpnTunnelDown` | `host="cloud-workload"`, `HostDown\|ExporterDown\|TargetMissing\|ProbeScrapeFailed` | – | Đứt VPN: mất quan sát, không phải EC2 hỏng | vpn-cut, W2 bắc cầu |
| 3b (L30) | `VpnTunnelDown` | `host="cloud-workload"`, `HostNetworkDegraded` | – | Ping chập chờn qua Tailscale lúc đứt VPN cũng là mất quan sát | vpn-cut |
| 4 | `WorkloadDatabaseDown` | `ContainerDown` của postgres | `host` | Container vắng là hệ quả | db-down |
| 5 | `ExporterDown{job="cadvisor"}` | `ContainerDown\|ContainerHighMemory\|ContainerRestarting` | `host` | Mất cAdvisor thì không kết luận gì về container | VM2 mất mạng |
| 6 | `GpuLost` | `GpuOverheat\|GpuEccDoubleBit` | `host` | GPU rơi khỏi bus thì nhiệt, ECC hết nghĩa | gpu báo trước |
| 7 | `severity="critical"` | `severity="warning"` | `alertname, host` | Mẫu trong tài liệu Alertmanager | – |
| 8 (L30) | `WorkloadDatabaseDown` | `ContainerRestarting\|ContainerHighMemory` của postgres | `host` | DB ngừng thì container khởi động lại hay ăn RAM là hệ quả | mem-high → db |

Luật Prometheus dùng chung đã sửa ở L30: `HostNetworkDegraded` chỉ bắn khi ping lật ít nhất 3 lần trong 5 phút và không có quãng 90 s mất hẳn (`docs/alerts.md#hostnetworkdegraded`).

**Dự đoán trước cho B1/B2**, khoá bằng test mô phỏng `tests/test_eval_rq2.py::PreRegisteredB1B2Tests`:

- W1: lỗi thứ hai cùng máy được B1 báo sau ≥ 300 s, B2 sau ≤ 75 s.
- W2 trực tiếp: ping chết + db chết → B1 không bao giờ báo `WorkloadDatabaseDown`, B2 có báo.
- W2 bắc cầu: cắt VPN + Caddy chết → B1 không báo `HostDown` lẫn `ServiceHttpDown` của EC2; B2 không báo `HostDown`, có báo `ServiceHttpDown`.
- Luật 3b và 8 tắt đúng cảnh báo đích ở cả B1 lẫn B2.

## 5. Engine v2 (thiết kế, cài đặt sau mốc này)

- **E0 đo:** `notification_log` ghi gốc, mức, ảnh thẻ và cờ đổ chuông cho mỗi lần gửi, sửa, trả lời.
- **E1 phân loại bằng chứng + nhiều góc nhìn:** tín hiệu "mất dấu" (`HostDown` ICMP, `ExporterDown`, `TargetMissing`, `ProbeScrapeFailed`) khác "thấy hỏng". Lúc nhận cảnh báo, Engine chụp ảnh bằng chứng từ **số liệu thô** (sức khoẻ kênh quan sát, các đường độc lập tới node và con cùng máy) và **ghi vào DB**; bộ tương quan vẫn là hàm thuần trên DB. Luật: còn đường thấy sống thì node không chết (UNKNOWN / "mất quan sát"), gốc quy về kênh quan sát nếu kênh đó chết; mọi đường chết ổn định ít nhất 2 lần lấy số liệu thì nâng node lên DOWN; bằng chứng lẫn lộn thì chờ tối đa 30 s trước thẻ đầu (chỉ với ca toàn tín hiệu mất dấu).
- **E2 mỗi gốc một thẻ, gửi ngay, hồi phục riêng.**
- **E3 bất thường theo thời gian + DAG:** dư chấn (node trong vùng của sự cố đang mở **hoặc đang hồi phục**, bắt đầu sau gốc) gắn vào thẻ cũ; báo trước (bất thường trên P bắt đầu **trước** sự cố có gốc là P hoặc con cháu P, trong cửa sổ) gắn dạng "dấu hiệu từ trước", không nói là nguyên nhân; còn lại ra thẻ riêng.
- **E4 tập gốc nhỏ nhất** giải thích mọi tín hiệu "thấy hỏng" và mọi node được E1 nâng lên DOWN, chỉ trên gốc chưa khoá.

Mỗi E có cờ bật/tắt để làm ablation.

## 6. Kịch bản và đáp án

Mỗi kịch bản ghép là một danh sách bước; mỗi bước gây một lỗi khi điều kiện kích hoạt thoả: **lệch giây cố định** từ bước đầu, hoặc **`after_firing(<cảnh báo>, +N s)`** (Prometheus đã thấy cảnh báo đó bắn, rồi chờ N s). Lý do: `GpuOverheat` cần khoảng 219 s để GPU giả lập vượt 85 °C (hằng số nhiệt 120 s, nguội khoảng 33 °C) cộng `for: 2m`; `HostHighMemory` có `for: 3m`. Sau khi mọi cảnh báo đích đã bắn, giữ lỗi thêm **60 s**, rồi gỡ theo thứ tự ngược.

### 6.1 Nhóm mới (chưa dùng để thiết kế Engine v2)

| Mã | Kịch bản | Bước | Đáp án đúng | Dự đoán B1 / B2 |
|---|---|---|---|---|
| `w1_db_gpu` | Hai lỗi "chết" cùng VM2 | db chết; +40 s mất GPU | gốc `workload-db`, `gpu-0`; 2 thẻ; thẻ 2 không chờ | B1 trễ thẻ 2 ≥ 300 s / B2 không trễ |
| `w1_db_disk` | Lỗi chết + bất thường cùng VM2 | db chết; +40 s disk đầy | `workload-db` + bất thường `workload-vm2` (disk); 2 thẻ | B1 trễ / B2 không |
| `w2_icmp_db` | Ping bị chặn + db chết | chặn ICMP từ VM1 tới VM2 (`icmp-drop.sh`, chỉ ICMP, tự gỡ sau 180 s; SSH không ảnh hưởng); +10 s db chết | gốc `workload-db` DOWN; `workload-vm2` "mất quan sát ping", **không** DOWN | B1 che db / B2 báo db |
| `w4_vpn_caddy` | Hai gốc qua hai đường | cắt VPN; +10 s Caddy chết | `vpn-tunnel` + `cloud-ingress`; `cloud-workload` UNKNOWN | B1 che Caddy (bắc cầu) / B2 báo Caddy |
| `w3_gpu_precursor` | Báo trước tự nhiên | quạt GPU hỏng; `after_firing(GpuOverheat, +30 s)` mất GPU | gốc `gpu-0`; `GpuOverheat` gắn là dấu hiệu từ trước trên cùng thẻ | B1, B2: luật 6 tắt `GpuOverheat` sau khi `GpuLost` bắn; không có liên kết thời gian |
| `w3_mem_db` | Báo trước ghép có chủ đích | RAM cao (mem-hog 480 s); `after_firing(HostHighMemory, +30 s)` db chết | gốc `workload-db`; `HostHighMemory` gắn **dạng dấu hiệu**, không gọi là nguyên nhân | B1 gộp chung tin theo máy (không phân biệt) / B2 hai tin rời |
| `w3_trap_netloss_db` | **Bẫy**: hai lỗi độc lập | mất gói 25% trên VM2 (420 s); cùng lúc db chết | **2 thẻ riêng**; mất gói không được gắn vào db (bắn **sau** db) | B1 gộp / B2 rời |
| `e4_vm2_isolated_caddy` | VM2 mất mạng + Caddy chết | `vm2-net-cut.sh` (mục 6.3); +20 s Caddy chết | 2 gốc: `workload-vm2` DOWN, `cloud-ingress` | B1 gom theo máy / B2 nhiều tin rời hơn |
| `storm` | Bão 4 lỗi trên 2 máy | mất GPU; +20 s db chết; +40 s Caddy chết; +60 s disk đầy | 4 gốc, 4 thẻ | B1 trễ các lỗi sau trên VM2 / B2 nhiều tin |

### 6.2 Nhóm cũ (đối chứng v1 → v2)

`disk_almost_full`, `db_outage`, `caddy_down`, `gpu_lost`, `vpn_tunnel_cut`, giữ lỗi thêm 60 s sau khi phát hiện. Đáp án như v1. Riêng `vpn_tunnel_cut`, v2 phải có **thẻ đầu** đúng gốc.

**Dư chấn:** không còn sinh trên lab sau khi sửa `HostNetworkDegraded`. Kiểm bằng cách cho Engine v2 chạy lại chuỗi `events` ngày 13/12 quanh sự cố #155/#156: v2 phải gắn cảnh báo bất thường vào sự cố VPN thay vì mở thẻ mới. Kèm test đơn vị.

`container-oom` **không** dùng cho báo trước: OOM giết tiến trình `dd`, Postgres vẫn chạy.

### 6.3 Script gây lỗi mới (an toàn)

- **`icmp-drop.sh`**: `iptables -I INPUT -s <IP VM1> -p icmp --icmp-type echo-request -j DROP` cho IP LAN và IP Tailscale của VM1, tiến trình canh tự gỡ sau 180 s. Chỉ ICMP; SSH (TCP 22) không ảnh hưởng.
- **`vm2-net-cut.sh`**: luật đầu tiên ở INPUT cho qua TCP 22 (SSH, kể cả kết nối đang có); chặn từ IP của VM1 (LAN và Tailscale) mọi ICMP echo và TCP khác cổng 22 ở INPUT; chặn TCP từ IP VM1 ở `DOCKER-USER` (cổng của cAdvisor, postgres-exporter, gpu-sim được Docker DNAT nên đi FORWARD, không qua INPUT). **Không** đặt `ESTABLISHED,RELATED -j ACCEPT` trước luật chặn, vì Prometheus giữ kết nối keep-alive. Tiến trình canh gỡ đúng các dòng đó sau 180 s. Phụ: log từ VM2 lên Loki gián đoạn 3 phút. Khi mạng đứt, các cảnh báo cần `up == 1` (`WorkloadDatabaseDown`, `ContainerDown`, `GpuLost`) không bắn; chỉ còn `ExporterDown` các job và `HostDown`, đều là tín hiệu mất dấu.

## 7. Cách chấm

Chấm theo **từng lỗi** (mỗi bước của kịch bản là một lỗi), không theo lần thử:

| Chỉ số | Định nghĩa |
|---|---|
| Phát hiện | Lỗi có xuất hiện trong ít nhất một tin của nhánh đó trong cửa sổ lần thử |
| Thời gian tới tin đầu đúng | Từ lúc gây lỗi tới tin đầu tiên **nhắc đúng gốc** của lỗi đó (B: tin chứa cảnh báo đích của lỗi; C: thẻ mà gốc lúc gửi hoặc sửa đúng là gốc mong đợi) |
| Tin đầu đúng gốc | Với C: gốc ghi trên thẻ **ở lần gửi đầu** (E0); với B: tin đầu có chứa cảnh báo đích |
| Bị che | Lỗi có trong đáp án nhưng không bao giờ được nhánh đó báo |
| Bị trộn | Hai lỗi khác gốc nằm chung một tin hoặc một thẻ |
| Báo "chết" sai | Một node được báo chết (B: cảnh báo `moni_state=down` của node đó; C: node DOWN trên thẻ) trong khi đáp án nói nó sống hoặc UNKNOWN |
| Độ chính xác / độ phủ của tập gốc | So tập gốc nhánh đó nêu với tập gốc đáp án |
| Số tin, số chuông | B: mỗi tin gửi là 1 chuông, tách tin firing và tin resolved. C: thẻ mới 1, sửa 0, tin trả lời khi nâng mức hoặc mở lại 1 |
| Gắn đúng dấu hiệu | Chỉ cho `w3_*`: dấu hiệu báo trước được gắn (hoặc không gắn, ở ca bẫy) đúng đáp án |

Báo cáo: trung vị và khoảng min–max theo từng kịch bản, bảng so B1 / B2 / C v1 / C v2 (kèm A làm mốc sàn), bảng ablation. **Ca C thua hoặc hoà cũng báo cáo đầy đủ.**

## 8. Quy trình chạy

1. Mốc: commit chứa file này, cấu hình B1/B2, luật `HostNetworkDegraded` mới và test dự đoán (L30). Chưa có dòng code Engine v2 nào.
2. Kiểm che bắc cầu trên lab bằng `amtool` với Alertmanager B1 (ba cảnh báo giả `VpnTunnelDown`, `HostDown{cloud-workload}`, `ServiceHttpDown{cloud-workload}`), lưu kết quả vào mục 10.
3. Cài Engine v2 (L31–L35), mỗi phần có test đỏ trước, chạy được trên Python 3.10.
4. `eval_benchmark` thêm kịch bản ghép (mục 6). Trước khi đưa lệnh chạy lab: chạy thử từng kịch bản trên dữ liệu giả, `demo.sh --dry-run`, Python 3.10.
5. Đêm 1: nhóm mới, mỗi kịch bản n=3. Đêm 2: nhóm cũ, n=5. Chạy trong `sudo -s`.
6. Lần thử bị loại khi công cụ đo lỗi (ghi `ERROR`) hoặc lab chưa sạch lúc bắt đầu (`dirty_start`); lần thử bị loại được chạy bù, và số lần loại được báo cáo kèm nguyên nhân.
7. Sau benchmark: L24 rồi baseline 24 giờ.

## 9. Giới hạn của phép đo

- Lab nhỏ (3 máy, khoảng 10 node trên DAG); n nhỏ (3–5 lần mỗi kịch bản). Kết quả là bằng chứng định tính có số liệu, không phải thống kê suy rộng.
- B1/B2 do chính nhóm viết. Giảm thiên lệch bằng cách: viết trước Engine v2, ghi lý do từng luật, dùng hai cấu hình đối nghịch thay vì một, và cho B được hưởng mọi sửa luật dùng chung.
- Engine v2 được thiết kế **sau** khi thấy kết quả v1. Giảm thiên lệch bằng nhóm kịch bản mới (mục 6.1) chưa dùng để thiết kế, và cam kết đáp án trước khi chạy.
- Ca `w3_mem_db` là ghép có chủ đích; Engine chỉ được nói "có dấu hiệu", không được nói nguyên nhân.
- Kịch bản gây lỗi bằng script: lỗi thật ngoài đời có thể lệch pha khác.

## 10. Nhật ký thay đổi

| Ngày | Thay đổi | Lý do |
|---|---|---|
| 14/12/2026 | Bản đầu tiên (mốc) | – |
| 14/12/2026 08:51 | **Kết quả kiểm mục 8 bước 2 trên lab (không đổi giả thuyết).** Bắn thẳng vào Alertmanager B1 ba cảnh báo giả `VpnTunnelDown{node="vpn-tunnel"}`, `HostDown{host="cloud-workload"}`, `ServiceHttpDown{host="cloud-workload",service="cloud-ingress"}`; sau 50 s `amtool alert query --inhibited`: `VpnTunnelDown` **active**, `HostDown` **suppressed**, `ServiceHttpDown` **suppressed**. `ServiceHttpDown` không khớp đích của luật 3 nên chỉ có thể bị luật 1 che, với nguồn là `HostDown` đang bị luật 3 chặn: **che bắc cầu xác nhận trên Alertmanager v0.28.1 thật**, khớp mã nguồn và dự đoán ở mục 4 | Ghi bằng chứng thực nghiệm cho W2 |
| 14/12/2026 08:56 | **Đối chiếu trên B2 (không đổi giả thuyết).** Cùng ba cảnh báo giả bắn vào B2: `VpnTunnelDown` active, `HostDown` suppressed, `ServiceHttpDown` **active**. `am-sink` ghi: B1 gửi một tin chỉ có `VpnTunnelDown`; B2 gửi hai tin, `VpnTunnelDown` và `ServiceHttpDown{cloud-ingress}`. Khớp dự đoán mục 4: B1 che Caddy bắc cầu, B2 không che | Bằng chứng đối chiếu W2 |
