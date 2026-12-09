# Thư mục Bằng chứng Thực nghiệm (`evidence/`)

Thư mục này lưu trữ các kết quả đo đạc thực nghiệm phục vụ nghiệm thu đề tài `N4.7`:
- Ảnh chụp thẻ cảnh báo Telegram và đồ thị Grafana từ đợt **Smoke Test** & **Demo** (đã che tên nhóm chat cá nhân).
- Bảng CSV & tổng kết từ đợt đo **`--mode live` (`N = 20`)**, diễn tập **`pg_restore` RTO**, và đối chứng **`z-score` trên bộ dữ liệu NAB**.

## Quy tắc an toàn thông tin bắt buộc trước khi commit (được CI quét tự động)

Theo yêu cầu bảo mật của đề cương `N4.7`, **mọi file văn bản/CSV/Markdown đưa vào `evidence/` tuyệt đối không được chứa**:
1. Địa chỉ IP LAN cá nhân (`192.168.x.x`, `10.x.x.x`) hoặc IP Tailscale thật của nhóm (chỉ dùng tên node logic như `workload-vm2`, `cloud-workload`, `monitoring-vm1` hoặc IP tài liệu RFC 5737 `192.0.2.x` / `100.64.0.x`).
2. Tên miền động thật (`*.duckdns.org`) — thay bằng `cloud.example.com` nếu cần trích dẫn URL.
3. Token bot Telegram, khóa AWS (`AKIA...`), mật khẩu CSDL, Bearer token hoặc `chat_id` nhóm Telegram thật.
4. Trên ảnh chụp màn hình Telegram/Grafana: che tên nhóm chat và thanh địa chỉ chứa IP/tên miền thật trước khi lưu vào `evidence/`.
