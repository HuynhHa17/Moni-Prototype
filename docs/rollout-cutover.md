# Quy trình Cắt chuyển Triển khai (Rollout) & Quay lui (Rollback)

Tài liệu này quy định thứ tự triển khai chuẩn trên 3 máy (`VM2`, `EC2`, `VM1`) và 2 repository (`HuynhHa17/items-api`, `HuynhHa17/Moni-Prototype`), cùng quy trình quay lui an toàn không làm mất dữ liệu.

---

## 1. Lưu ý về "Cắt chuyển sạch" (Clean Cutover)

Việc chuyển đổi từ dịch vụ mẫu cũ (`podinfo`) sang ứng dụng tách repo độc lập (`items-api`) và đảo chiều DAG (`moni-nginx → items-api → workload-db`) là một đợt **cắt chuyển sạch (clean cutover)**:
- **Chuỗi thời gian Prometheus (TSDB):** Các metric dưới `job="podinfo"` cũ ngừng ghi và bắt đầu chuỗi mới dưới `job="items-api"`. Các recording rule SLO (`slo:http_*`) và baseline bất thường 6h (`anomaly:http_*`) sẽ tích lũy lại từ thời điểm cắt chuyển trên `traffic-gen`.
- **Phiên bản đồ thị phụ thuộc (`dag_version`):** `render_targets.py` sinh mã băm `dag_version` mới vào `.runtime/dag.json`. Engine tự động lưu bản chụp mới vào bảng `dag_snapshots` trong PostgreSQL mà không ảnh hưởng các sự cố lịch sử đã đóng.
- **Giới hạn RPO sao lưu:** Container `pg-backup` trên `VM2` chạy `pg_dump -Fc` mỗi `24 giờ` (giữ `7` bản gần nhất, kiểm chứng bằng `pg_restore --list`). Do đó **RPO tối đa là 24 giờ**, được canh gác bởi cảnh báo `BackupStale` ở ngưỡng `26 giờ`.

---

## 2. Thứ tự triển khai 5 bước (Zero-Breakage Order)

Luôn nâng cấp **đối tượng bị giám sát trước, mặt phẳng giám sát sau** để tránh nổ cảnh báo giả trong lúc chuyển giao:

### Bước 1 — Xuất bản & Xác nhận Image `items-api:v1.0.1`
Xác nhận GitHub Actions bên repo `HuynhHa17/items-api` đã đẩy thành công image đa kiến trúc (`linux/amd64,linux/arm64`) lên GHCR kèm mã băm bất biến (`digest`):
```text
ghcr.io/huynhha17/items-api:v1.0.1@sha256:d971db41fe779c2898b24e04b9d698684a14a23af1694fbecd84b38779e5d853
```

### Bước 2 — Cập nhật `VM2` (On-Prem Workload)
Trên `VM2`, đặt `WORKLOAD_APP_BIND_IP=<IP_LAN_HOẶC_TAILSCALE_CỦA_VM2>` trong `.env` (để `VM1` gọi được `:9898/livez`, `:9898/readyz`, `:9797/metrics` và `:9187/metrics` mà không phơi cổng ra `0.0.0.0`), sau đó cập nhật stack (tuyệt đối **không** dùng `down -v`):
```bash
cd ~/Moni-Prototype
git pull origin main
sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml pull
sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml up -d --remove-orphans
```

### Bước 3 — Cập nhật `EC2` (Cloud Edge Service)
Trên `EC2`, đặt `CLOUD_TAILSCALE_IP=<IP_TAILSCALE_CỦA_EC2>` trong `.env`, kéo image `items-api` (chạy chế độ `STORAGE_BACKEND=memory`, `read_only: true`) và nạp lại `Caddyfile`:
```bash
cd ~/Moni-Prototype
git pull origin main
sudo docker compose --env-file .env -f deploy/ec2-cloud/compose.yaml pull
sudo docker compose --env-file .env -f deploy/ec2-cloud/compose.yaml up -d --remove-orphans
# Cập nhật /etc/caddy/Caddyfile theo mẫu deploy/ec2-cloud/Caddyfile (chỉ proxy cổng 9898 và /ping 9097)
sudo systemctl reload caddy
```

### Bước 4 — Cập nhật `VM1` (Monitoring, DAG & Traffic Generator)
Trên `VM1`, cập nhật `inventory.yml` theo cấu trúc mới của `deploy/inventories/inventory.example.yml` (gồm 4 probe tách biệt trên `VM2` và nhánh `cloud-workload`), đặt `TRAFFIC_TARGETS` trong `.env`, biên dịch lại targets + `dag.json` và khởi động lại stack giám sát:
```bash
cd ~/Moni-Prototype
git pull origin main
python3 src/tools/render_targets.py --inventory-file inventory.yml
sudo docker compose --env-file .env -f deploy/vm1-monitoring/compose.yaml up -d --build \
  --force-recreate prometheus alertmanager webhook traffic-gen
```

### Bước 5 — Kiểm tra sau triển khai
```bash
# 1. Kiểm tra /livez và /readyz trực tiếp trên VM2 từ VM1
curl -fsS http://<VM2_BIND_IP>:9898/livez
curl -fsS http://<VM2_BIND_IP>:9898/readyz

# 2. Kiểm tra probe công khai trên EC2 qua Caddy HTTPS
curl -fsS https://<CLOUD_DOMAIN>/readyz

# 3. Kiểm tra metric pg-backup đã xuất qua node-exporter trên VM2
curl -fsS http://<VM2_IP>:9100/metrics | grep moni_pg_backup_last_status

# 4. Kiểm tra sức khỏe Engine và phiên bản DAG trên VM1
sudo docker compose --env-file .env -f deploy/vm1-monitoring/compose.yaml logs --tail=15 webhook traffic-gen
```

---

## 3. Quy trình Quay lui (Rollback) An toàn

Khi phát hiện lỗi ở phiên bản mới, thực hiện quay lui theo **chiều ngược lại** mà không xóa bất kỳ Docker volume nào (`postgres-data`, `prometheus-data`, `workload-pg-data`, `workload-pg-backups`):

1. **Quay lui phiên bản Image ứng dụng (nếu lỗi do bản cập nhật `items-api`):**
   - Sửa tag và `@sha256:...` của `items-api` trong `deploy/vm2-workload/compose.yaml` và `deploy/ec2-cloud/compose.yaml` về bản ổn định trước đó, chạy lại `docker compose up -d` trên `VM2` và `EC2`.
2. **Quay lui cấu hình Giám sát / Luật / DAG trên `Moni-Prototype`:**
   ```bash
   git revert --no-edit <COMMIT_SHA>
   # Trên VM1:
   python3 src/tools/render_targets.py --inventory-file inventory.yml
   sudo docker compose --env-file .env -f deploy/vm1-monitoring/compose.yaml up -d --build \
     --force-recreate prometheus alertmanager webhook
   ```
3. **Khôi phục CSDL từ bản sao lưu `pg_dump` (nếu dữ liệu ứng dụng bị hỏng):**
   ```bash
   # Liệt kê bản backup mới nhất trong volume workload-pg-backups trên VM2
   sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml exec -T pg-backup \
     sh -c 'ls -1t /backups/*.dump | head -n 1'
   # Khôi phục nguyên tử bằng pg_restore --clean --if-exists
   sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml exec -T pg-backup \
     sh -c 'pg_restore -h postgres -U "$POSTGRES_USER" -d "$POSTGRES_DB" --clean --if-exists "$(ls -1t /backups/*.dump | head -n 1)"'
   ```
