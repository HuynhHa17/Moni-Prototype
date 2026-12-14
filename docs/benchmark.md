# Kế hoạch benchmark trên lab

`src/tools/eval_benchmark.py --mode live` chạy từng kịch bản qua `demo.sh` trên 3 máy thật và đọc kết quả từ lịch sử Engine (`episodes`, `incidents`, `notification_log`). Chế độ `replay` chỉ để CI kiểm logic: bảng và cột `mode` ghi `replay (mô phỏng, không phải số đo lab)`, không dùng làm số đo.

## Số lần thử

Một lần thử mất ít nhất 15 phút cộng thời gian phát hiện. Lần thử kế chỉ bắt đầu sau `resolved_at` của lần trước + `RECOVERY_HOLD` (900 s) + 30 s, vì lặp lại cùng tín hiệu trên cùng gốc trong thời gian giữ được gom thành flap vào sự cố cũ (ENG-10). Thực tế mỗi lần thử khoảng 20–35 phút: phát hiện, chờ sự cố đóng, giữ 15 phút, nghỉ. Vì vậy không chạy N=20 cho mọi kịch bản.

| Nhóm | Kịch bản | N |
|---|---|---|
| DOWN nhanh | vpn-cut, db-down, caddy-down, gpu-lost | 10 |
| Anomaly ngắn | gpu-overheat, gpu-ecc | 10 |
| Tài nguyên | cpu-high, disk-full | 5 |
| Anomaly dài (~15 phút mới bắn) | cpu-anomaly | 5 |

Tổng cộng 75 lần thử × khoảng 20–35 phút, tức khoảng 25–44 giờ (1–1,8 ngày) chạy tự động, chạy qua đêm được. N=10 chỉ đủ cho p50/p90 thô, nên báo cáo phải ghi rõ N kèm khoảng tin cậy. Làm tay: `vm2_host_outage` 3 lần (tắt nguồn VM2), cùng `exporter-down`, `engine-down`, tắt Prometheus và reboot máy (bảng dưới).

## Kết quả kỳ vọng của từng kịch bản

| Kịch bản | Cách tiêm | Kỳ vọng |
|---|---|---|
| cpu-high | `demo.sh cpu-high` | 1 thẻ 🟡 `anomaly:workload-vm2` (`HostHighCpu`) |
| cpu-anomaly | `demo.sh cpu-anomaly` | 1 thẻ 🟡 `anomaly:workload-vm2` (`CpuUsageAnomaly`). Cần nền 6 giờ đủ 720 mẫu và **không** có sự cố CPU nào khác (chạy trước cpu-high hoặc cách nó hơn 6 giờ 10 phút) |
| disk-full | `demo.sh disk-full` | 1 thẻ 🟡 `anomaly:workload-vm2` (`FilesystemAlmostFull`) |
| host-reboot | làm tay: reboot một máy | 1 thẻ 🟡 `HostRebooted` tại máy đó, không reo như CRITICAL |
| db-down | `demo.sh db-down` | 1 thẻ, gốc `workload-db`, vùng ảnh hưởng rỗng |
| exporter-down | `demo.sh exporter-down` | `ExporterDown` của `cadvisor` là `UNKNOWN`, không có thẻ DOWN |
| gpu-lost | `demo.sh gpu-lost` | 1 thẻ, gốc `gpu-0` (`GpuLost`) |
| gpu-overheat | `demo.sh gpu-overheat` | 1 thẻ 🟡 `anomaly:gpu-0` (`GpuOverheat`) |
| gpu-ecc | `demo.sh gpu-ecc` | 1 thẻ 🟠 `anomaly:gpu-0` (`GpuEccDoubleBit`, critical); còn bật 10 phút sau lỗi cuối vì bộ đếm ECC không giảm |
| vpn-cut | `demo.sh vpn-cut` | 1 thẻ warning, gốc `vpn-tunnel`; EC2 (`cloud-workload`) `UNKNOWN`, tín hiệu của nó không nâng mức thẻ; `/healthz` vẫn UP; deadman báo chỉ mất đường Tailscale |
| caddy-down | `demo.sh caddy-down` | 1 thẻ, gốc `cloud-ingress` |
| engine-down | `demo.sh engine-down` | `EngineDown` tới Telegram qua đường `telegram-direct`, không qua Engine |
| mem-high | `demo.sh mem-high` | 1 thẻ 🟡 `anomaly:workload-vm2` (`HostHighMemory`) sau khoảng 3–3,5 phút; tự trả RAM sau 5 phút. Log: dashboard Log, service `moni-chaos` (hoặc `journalctl -t moni-chaos` trên VM2) |
| container-oom | `demo.sh container-oom` | thẻ 🟡 `ContainerHighMemory@workload-vm2/postgres` sau khoảng 2–2,5 phút, rồi `HostOomKill` khi kernel giết tiến trình chiếm RAM (khoảng phút thứ 3,5); PostgreSQL vẫn chạy, không có `WorkloadDatabaseDown` |
| net-loss | `demo.sh net-loss` | 1 thẻ 🟡 `anomaly:workload-vm2` (`HostNetworkDegraded`) sau khoảng 2,5–3 phút; không có `HostDown`; tự gỡ mất gói sau 5 phút |
| prometheus-off | làm tay: `sudo docker compose --env-file .env -f deploy/vm1-monitoring/compose.yaml stop prometheus` trên VM1, khi không có sự cố đang mở | sau khoảng 7–8 phút (Watchdog còn trong Alertmanager ~4 phút, rồi `DEADMAN_SILENCE` 180 s): `deadman` trên EC2 báo "Lõi giám sát im lặng" (VM2 vẫn trả lời probe); healthchecks.io báo `hb-a` DOWN |

## Một lần thử đo gì

| Cột | Nguồn |
|---|---|
| `t0` | Lúc tiêm lỗi; với lỗi GPU là lúc `moni_gpu_sim_fault_active` = 1 |
| `alert_fired_at` | Mẫu firing đầu tiên của rule mục tiêu trong `ALERTS` |
| `engine_received_at` | `min(episodes.first_received_at)` của rule mục tiêu |
| `card_sent_at` | `min(notification_log.sent_at)` với `action='send' AND ok` |
| `t0_to_sent_s` | MTTD tới người trực = `card_sent_at − t0`, tách thành `t0→fired`, `fired→received`, `received→sent` |
| `mttr_s`, `close_s` | `recovering_since − t0` và `resolved_at − t0` |
| `moni_msgs_sent`, `moni_msgs_edited` | Số dòng `send` / `edit` thành công trong cửa sổ lần thử |
| `raw_alerts` | Số episode mới (trừ `Watchdog`) trong cửa sổ: số tin Alertmanager sẽ gửi nếu không có Engine |
| `joined_existing`, `reopened`, `dirty_start` | Episode nhập vào sự cố có sẵn; sự cố đóng rồi mở lại; lần thử bắt đầu khi lab chưa sạch |

Chỉ tính các sự cố tạo từ `t0 − 5 s`, hoặc có episode mới từ `t0 − 5 s`. Nếu DB lỗi, giá trị là `ERROR`: lần thử đó không tính vào tỉ lệ đúng, và bảng tổng kết ghi số lần lỗi đo. Công cụ không bao giờ điền giá trị kỳ vọng thay cho số đo.

Giữa hai lần thử, công cụ chờ qua `resolved_at` của lần trước + `RECOVERY_HOLD` + 30 s, và đến khi không còn sự cố mở, `ALERTS` chỉ còn `Watchdog`. Thời gian chờ tối thiểu là `--cooldown` (mặc định 300 s), tối đa 45 phút. Quá 45 phút thì lần sau vẫn chạy và được ghi `dirty_start=1`.

## Tách sự cố thử nghiệm

Mỗi lần thử ghi một dòng `test_windows` (do benchmark hoặc `demo.sh start|stop` ghi). View `incidents_labeled` gắn `is_test` cho sự cố có `t0` trong `[started_at − 30 s, coalesce(ended_at, started_at + 2 h) + 900 s]`. Dashboard *Sự cố gốc* lọc theo biến **Loại sự cố**. `extract_baseline.py` loại các cửa sổ này khỏi baseline.

## Chạy

```bash
python3 src/tools/eval_benchmark.py --mode live --env-file .env \
  --scenarios db_outage --n 10 --cooldown 300 \
  --csv-out evidence/bench/db_outage.csv --md-out evidence/bench/db_outage.md
```

Chạy dài (qua đêm) trên VM1: chạy bằng root trong `tmux` (root cần `Host vm2`/`Host ec2` trong `/root/.ssh/config`) và ghi toàn bộ output ra file, để còn traceback dù màn hình mất (L25):

```bash
tmux new -s bench
sudo python3 src/tools/eval_benchmark.py --mode live --n 5 --scenarios <danh sách> \
  --vm2-ssh vm2 --ec2-ssh ec2 --prom-url http://<VM1>:9090 --env-file .env \
  --csv-out ~/bench.csv --md-out ~/bench.md 2>&1 | tee -a ~/bench.log
```

Mỗi lần thử in hai dòng `[TRIAL]` (bắt đầu, xong) và CSV được ghi lại ngay sau mỗi lần thử; một lần thử lỗi bất ngờ được ghi thành dòng `ERROR` rồi chạy tiếp (L25).

Trong lúc benchmark, thẻ Telegram vẫn được gửi bình thường. Muốn đỡ ồn thì tắt thông báo của nhóm trên điện thoại.

## RQ2: so với Alertmanager cấu hình hoàn chỉnh (L26)

> **L30:** bản cam kết đo cho Engine v2 (giả thuyết, cấu hình đối chứng B1/B2, kịch bản nhiều lỗi, đáp án, cách chấm) nằm ở `docs/rq2-protocol.md`. Phần dưới đây mô tả công cụ và kết quả v1.

Engine phải hơn một Alertmanager **được cấu hình tốt**, không chỉ hơn Alertmanager thô. `src/tools/eval_rq2.py` cho cùng các cảnh báo thật của mỗi lần thử benchmark (bảng `episodes`) chạy qua ba cấu hình:

| | Cấu hình | Nguồn |
|---|---|---|
| A | Alertmanager thô: `group_by ['...']`, không inhibit (mỗi cảnh báo một tin) | mô phỏng |
| B | Alertmanager hoàn chỉnh: `group_by [host]`, `group_wait 30s`, `group_interval 5m`, 7 `inhibit_rules` | `deploy/vm1-monitoring/alertmanager/baseline/alertmanager-baseline.yml`, mô phỏng |
| C | Moni Engine | thẻ thật trong `notification_log` |

**L28: B đo thật.** Từ L28, cấu hình B chạy thật trên VM1 (service `alertmanager-baseline`), song song với Alertmanager chính: Prometheus gửi mọi cảnh báo cho cả hai. Receiver duy nhất của B là `am-sink`, chỉ ghi mỗi tin vào `/data/am-baseline.jsonl`, không gửi Telegram cho ai. `eval_rq2.py` in thêm bảng "B thật so với B mô phỏng"; hai cột khớp nhau thì mô hình mô phỏng đáng tin, lệch thì số thật là số dùng trong báo cáo.

Kiểm nhanh sau khi bật (một cảnh báo giả, nhãn `moni_test`, tự hết sau 2 phút):

```bash
sudo docker compose --env-file .env -f deploy/vm1-monitoring/compose.yaml exec -T alertmanager-baseline \
  amtool alert add moni_test_l28 host=smoke-test moni_test=1 --end=$(date -u -d '+2 min' +%Y-%m-%dT%H:%M:%SZ) \
  --alertmanager.url=http://127.0.0.1:9093
sleep 45
sudo docker compose --env-file .env -f deploy/vm1-monitoring/compose.yaml exec -T am-sink tail -n 2 /data/am-baseline.jsonl
```

Phải thấy một dòng có `"alertname": "moni_test_l28"`. Cảnh báo này đi thẳng vào B, không qua Prometheus, Engine hay Telegram.

B được viết công bằng: mỗi kịch bản đã kiểm đều có luật chặn tương ứng, dùng cùng hiểu biết về lab mà nhóm dùng để vẽ DAG. Mô hình B theo đúng ngữ nghĩa trong tài liệu Alertmanager (matcher neo hai đầu, nhãn vắng bằng chuỗi rỗng, chỉ chặn khi cảnh báo nguồn đang bắn và nhãn `equal` bằng nhau, một tin mỗi `group_interval` khi tập cảnh báo đổi) và có test riêng (`tests/test_eval_rq2.py`). Đây là mô hình, không phải chạy Alertmanager thật.

Chạy trên VM1 sau một đợt benchmark (cần `python3-yaml`):

```bash
sudo python3 src/tools/eval_rq2.py --run-id <run_id của benchmark> --env-file .env \
  --json-out ~/rq2-episodes.json --md-out ~/rq2.md
python3 src/tools/eval_rq2.py --from-json ~/rq2-episodes.json   # chạy lại offline từ dữ liệu đã xuất
```

Bảng ra: số cảnh báo, số tin của A, B, số thẻ (và lần sửa thẻ) của C, tin đầu tiên có chứa tín hiệu gốc không (A, B) hay thẻ chỉ đúng gốc không (C), và số cảnh báo DOWN sai mà người trực nhận (A, B).
