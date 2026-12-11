# Kế hoạch benchmark trên lab

`src/tools/eval_benchmark.py --mode live` chạy từng kịch bản qua `demo.sh` trên 3 máy thật và đọc kết quả từ lịch sử Engine (`episodes`, `incidents`, `notification_log`). Chế độ `replay` chỉ để CI kiểm logic: bảng và cột `mode` ghi `replay (mô phỏng, không phải số đo lab)`, không dùng làm số đo.

## Số lần thử

Một lần thử mất ít nhất 15 phút cộng thời gian phát hiện. Lần thử kế chỉ bắt đầu sau `resolved_at` của lần trước + `RECOVERY_HOLD` (900 s) + 30 s, vì lặp lại cùng tín hiệu trên cùng gốc trong thời gian giữ được gom thành flap vào sự cố cũ (ENG-10). Thực tế mỗi lần thử khoảng 20–35 phút: phát hiện, chờ sự cố đóng, giữ 15 phút, nghỉ. Vì vậy không chạy N=20 cho mọi kịch bản.

| Nhóm | Kịch bản | N |
|---|---|---|
| DOWN nhanh | vpn-cut, db-down, payment-down, caddy-down, exporter-down, gpu-lost | 10 |
| SLO / anomaly ngắn | payment-fault, catalog-slow, gpu-overheat, gpu-ecc | 10 |
| Tài nguyên | cpu-high, disk-full | 5 |
| Anomaly dài (~15 phút mới bắn) | cpu-anomaly, traffic-drop | 5 |

Tổng cộng 120 lần thử × khoảng 20–35 phút, tức khoảng 40–70 giờ (1,7–2,9 ngày) chạy tự động, chạy qua đêm được. N=10 chỉ đủ cho p50/p90 thô, nên báo cáo phải ghi rõ N kèm khoảng tin cậy. `vm2_host_outage` làm tay 3 lần (tắt nguồn VM2).

## Một lần thử đo gì

| Cột | Nguồn |
|---|---|
| `t0` | Lúc tiêm lỗi; với lỗi ứng dụng/GPU là lúc `app_fault_active` / `moni_gpu_sim_fault_active` = 1 |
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

Trong lúc benchmark, thẻ Telegram vẫn được gửi bình thường. Muốn đỡ ồn thì tắt thông báo của nhóm trên điện thoại.
