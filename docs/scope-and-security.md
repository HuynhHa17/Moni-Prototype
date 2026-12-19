# Phạm vi, credential và rủi ro (L19)

Moni là prototype cho đề N4.7, chạy trong **môi trường lab kiểm soát**. Tài liệu này nói rõ hệ thống chạm vào những gì, dùng credential nào, và giới hạn rủi ro ra sao. Đề yêu cầu hai điều: không dùng credential sản xuất, và không kết nối nền tảng quản trị trung tâm dữ liệu thật khi chưa có phân quyền và phê duyệt an toàn thông tin.

## 1. Phạm vi

| Thành phần | Thật hay giả lập | Ghi chú |
|---|---|---|
| VM1 (lõi giám sát), VM2 (máy chủ on-prem) | Thật, máy ảo VirtualBox trên máy cá nhân của nhóm | Không nằm trong mạng của VNPT hay của trường |
| EC2 t4g.micro (`ap-southeast-2`) | Thật, tài khoản AWS riêng của nhóm | Chỉ chạy Caddy, deadman, node-exporter, Alloy |
| GPU `gpu-0` | **Giả lập** (`gpu-sim`) | Giữ đúng tên metric của NVIDIA dcgm-exporter để thay bằng exporter thật mà không phải sửa rule |
| Lỗi trong các kịch bản | **Giả lập** có kiểm soát (`demo.sh`) | Mỗi lần thử ghi `test_windows`, sự cố mang nhãn `is_test` |
| Telegram, healthchecks.io | Thật, tài khoản riêng của nhóm | Nhóm chat chỉ có thành viên nhóm |

**Cố ý không kết nối:**
- nền tảng quản trị trung tâm dữ liệu (DCIM), BMC/IPMI/Redfish của máy chủ vật lý;
- vCenter, hypervisor, PDU, UPS, cảm biến môi trường phòng máy;
- mạng, hệ thống giám sát hay bất kỳ tài khoản nào của VNPT hoặc của trường.

Lý do: những hệ thống này cần phân quyền và **phê duyệt an toàn thông tin** của đơn vị sở hữu, và một prototype không được thử lỗi trên hạ tầng đang phục vụ người dùng thật. Khi có phê duyệt, chỗ thay vào đã sẵn: thêm exporter thật (dcgm-exporter, ipmi-exporter, snmp-exporter) vào `prometheus.yml` và khai báo node trong `topology` của inventory. Rule, Engine và dashboard không phải sửa.

## 2. Credential

Mọi credential đều **riêng cho lab**, không có credential sản xuất. Không giá trị nào nằm trong repo: các file chứa chúng đều có trong `.gitignore`, và `tests/test_repo_hygiene.py` quét repo tìm token, IP và tên miền thật.

| Credential | Nơi lưu | Quyền / phạm vi | Ai đọc được |
|---|---|---|---|
| Khoá AWS (`aws_credentials`) | VM1 `deploy/vm1-monitoring/prometheus/secrets/aws_credentials`, mount thành secret của `cloudwatch-exporter` | IAM user riêng, **chỉ đọc** metric: `cloudwatch:GetMetricData`, `GetMetricStatistics`, `ListMetrics`. Không tạo, sửa hay xoá được tài nguyên AWS | root, container exporter |
| Token bot Telegram (`telegram_bot_token`) | VM1 `deploy/vm1-monitoring/alertmanager/telegram_bot_token` (Alertmanager và Engine đọc dạng file secret); EC2 `/etc/moni-deadman/telegram_bot_token` | Chỉ gửi tin vào nhóm lab. Đã thay mới sau khi lộ trong lúc làm (11/12) | root, container Alertmanager và Engine, dịch vụ deadman |
| Token deadman (`DEADMAN_TOKEN_FILE`) | EC2 `/etc/moni-deadman/token`, VM1 `deploy/vm1-monitoring/alertmanager/deadman_token` | Chỉ để Alertmanager gửi nhịp `POST /ping`; Caddy chặn mọi method khác và body quá 16 KB | root |
| URL ping healthchecks (`hb-url`, `hb-b.curl`) | VM1 `/etc/moni-hb/hb-a.curl`, EC2 `/etc/moni-deadman/hb-b.curl` (0600) | Chỉ báo "còn sống" cho một check | root |
| `GPU_FAULT_TOKEN` | VM1 `.env` (0600) | Chỉ cho phép `POST /fault` vào `gpu-sim`; `demo.sh` truyền qua file header 0600, không đặt trên dòng lệnh | root, chủ repo |
| `POSTGRES_PASSWORD` (Engine), `GRAFANA_PG_PASSWORD` | VM1 `.env` (0600) | Grafana và `moni-ml` dùng vai trò `grafana_ro`: **chỉ đọc**, phiên mặc định read-only (`statement_timeout=5s`), không `COPY ... PROGRAM` | root, chủ repo, container Grafana và `moni-ml` |
| `WORKLOAD_PG_PASSWORD`, `WORKLOAD_PG_EXPORTER_PASSWORD` | VM2 `.env` (0600) | Exporter dùng vai trò `exporter` chỉ có `pg_monitor`, tối đa 2 kết nối | root, chủ repo |
| `GF_SECURITY_ADMIN_PASSWORD` | VM1 `.env` (0600) | Quản trị Grafana; Grafana chỉ nghe trên địa chỉ lab | root, chủ repo |
| SSH key `moni_lab` | VM1 `~/.ssh` của chủ repo | Khoá dùng cho VM2 và EC2 với ràng buộc `from=` IP Tailscale của VM1; trên VM2, sudo không mật khẩu chỉ cho `docker`, `tc`, `disktest.sh` và `netcut.sh` (L36, chỉ thêm/xoá chain riêng `MONI_NETCUT_*`, luôn cho qua tcp/22, tự gỡ sau tối đa 600 s) | chủ repo, root của VM1 |

**Khi một credential bị lộ:** thu hồi ngay tại nơi cấp (BotFather, IAM, healthchecks.io), tạo cái mới, ghi vào đúng file trên máy rồi restart dịch vụ đọc nó. Không dán credential vào chat, ảnh chụp màn hình hay issue.

## 3. Rủi ro và cách giới hạn

| Rủi ro | Giới hạn |
|---|---|
| EC2 mở ra Internet | Caddy chỉ phục vụ trang tĩnh, `/healthz` (do Caddy tự trả lời) và `POST /ping` có token, giới hạn 16 KB; không proxy node-exporter hay dịch vụ nào khác. VM1 đọc số liệu của EC2 qua Tailscale, không qua Internet |
| Kịch bản lỗi làm hỏng máy thật | Mọi lỗi chỉ chạm lab: đĩa đầy dùng loopback 256 MiB riêng, mất gói (`net-loss`) và cắt VPN tự gỡ sau thời hạn, `mem-high` chừa lại 6% RAM, `container-oom` chỉ làm trong `mem_limit` của container Postgres lab |
| Thành viên nhóm có quyền quá rộng | Tài khoản thành viên không có `sudo` hay nhóm `docker`; chỉ chạy được `sudo moni-demo` (danh sách kịch bản cố định) và `sudo moni-ps`; không đọc được `.env` hay token |
| Sự cố thử nghiệm lẫn vào số liệu thật | `test_windows` và view `incidents_labeled`; kịch bản chạy qua `demo.sh` luôn được gắn nhãn |
| Hệ thống giám sát hỏng mà không ai biết | Watchdog → deadman qua 2 đường; healthchecks.io (`hb-a`, `hb-b`) báo qua kênh riêng khi cả Telegram cũng hỏng |
| Tốn chi phí AWS ngoài ý muốn | Chỉ một EC2 t4g.micro; CloudWatch exporter lấy ít metric, chu kỳ 120 giây |
