# Backlog (ý tưởng chưa làm — luật L2)

Chỉ lấy ra làm khi đã qua freeze và có ticket theo mẫu.

| Ý tưởng | Vì sao chưa làm | Điều kiện để làm |
|---|---|---|
| Backup `moni_history` trên VM1 + `BackupStale` (BAK-02, BAK-03; script cũ lấy từ git history `deploy/vm2-workload/backup/pg_backup.sh`) | Để sau theo quyết định 11/12 | Sau freeze |
| Diễn tập khôi phục `moni_history` (BAK-04) | Không thuộc lõi; tránh rủi ro dữ liệu trong đợt đo | Sau benchmark, đã có 3 bản lưu |
| Chỉ reo chuông cho critical (E2 cũ) | Thay đổi cách báo, chưa có số liệu cho thấy cần | Sau EVAL, nếu số tin warning/ngày cao |
| Nút "Tôi xử lý" (ack), đo MTTA | Benchmark tự động không có người bấm | Sau freeze, khi có trực thật |
| Ghi chú nguyên nhân khi đóng sự cố | Ngoài phạm vi đo | Sau freeze |
| Leo thang khi chưa ai nhận | Lab chỉ một nhóm trực | Không làm trong đề tài |
| ML (Isolation Forest, shadow mode) | Cần dữ liệu baseline + EVAL trước | Sau EVAL-A/B |
| Kênh báo dự phòng (vd Discord) + rule khi gửi Telegram lỗi | Không thuộc phạm vi chốt | Sau freeze |
| Chế độ thử nghiệm trong Engine (gửi im khi đang thử) | Thay bằng bảng `test_windows` + view, không đổi logic Engine (L0) | Chỉ khi bảng cửa sổ không đủ |
| GPU thứ 2, rule XID riêng | 1 GPU + 3 rule đủ chứng minh (L0) | Khi có GPU thật |
| Bỏ logic Buffering/TTL không còn rule dùng | Đụng lõi Engine ngay trước freeze, rủi ro hơn lợi | Sau freeze |
