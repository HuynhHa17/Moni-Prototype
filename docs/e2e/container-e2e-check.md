# Kiểm thử ContainerDown trên hai VM (TST-12)

Mục tiêu: dừng một container được khai báo trong `expected_containers`, xác
nhận chỉ service đó báo `ContainerDown` khi cAdvisor vẫn scrape được, sau đó
khôi phục container và xác nhận alert resolve. Thử riêng trường hợp mất scrape
cAdvisor để bảo đảm không suy diễn thành container dừng.

## Điều kiện trước

- VM1 chạy monitoring stack; VM2 chạy workload. Hai VM dùng cùng phiên bản repo
  đã review.
- `inventory.yml` trên VM1 có `expected_containers` với nhãn project/service
  đã kiểm tra trên VM2. Không commit file lab hoặc IP.
- Trên VM1, `up{job="cadvisor",host="workload-vm2"} == 1`; container kỳ vọng
  đang có `container_last_seen` mới; chưa có `ContainerDown`.
- Ghi commit riêng trên mỗi VM. Nếu chưa thực hiện, để kết quả `NOT_RUN`.

Trên **cả VM1 và VM2**, từ thư mục repo:

```bash
git rev-parse --short HEAD
date -u
```

Trên **VM2**, kiểm tra services trước khi thử:

```bash
cd ~/Moni-Prototype
sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml ps
curl -fsS http://127.0.0.1:8081/healthz
```

Trên **VM1**, mở Prometheus tại `http://127.0.0.1:9090/graph` và kiểm tra:

```promql
up{job="cadvisor",host="workload-vm2"}
moni:container_expected{host="workload-vm2"}
container_last_seen{job="cadvisor",host="workload-vm2",name!=""}
ALERTS{alertname="ContainerDown",alertstate="firing"}
```

Ghi lại nhãn project/service và giá trị `container_last_seen`. Đặc biệt, xác
nhận giá trị metric là timestamp theo giây và đo thời gian cAdvisor còn giữ
series sau khi container dừng; `60s` trong rule là ngưỡng ban đầu, không thay
thế phép đo trên lab.

## TC-CTN-STOP — Dừng rồi khôi phục một container

Ví dụ dưới đây dùng Nginx. Dừng đúng một service trên **VM2**:

```bash
cd ~/Moni-Prototype
date -u
sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml stop nginx
```

Theo dõi trên **VM1**:

```promql
up{job="cadvisor",host="workload-vm2"}
container_last_seen{
  job="cadvisor",
  host="workload-vm2",
  container_label_com_docker_compose_project="moni-workload",
  container_label_com_docker_compose_service="nginx",
  name!=""
} > time() - 60
ALERTS{alertname="ContainerDown",alertstate="firing"}
```

Kỳ vọng:

- `up` của cAdvisor vẫn `1`.
- Sau cửa sổ freshness 60 giây và `for: 1m`, `ContainerDown` firing cho
  `workload-vm2` + project/service `moni-workload/nginx`; không gán lỗi cho
  service khác hoặc host khác.
- Có thể đồng thời xuất hiện `ServiceHttpDown` vì Nginx cũng là endpoint HTTP;
  đó là tín hiệu riêng, không phải ContainerDown giả.
- Ghi thời điểm metric hết mới, pending/firing, `startsAt` và thời điểm webhook
  nhận alert. Thời gian webhook còn phụ thuộc `group_wait` của Alertmanager.

Khôi phục Nginx trên **VM2**:

```bash
date -u
sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml start nginx
sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml ps nginx
```

Trên VM1, xác nhận `container_last_seen` mới xuất hiện, alert hết firing và
Alertmanager gửi resolved cùng episode. Xem lịch sử bằng cách mở dashboard
**Sự cố gốc và vùng ảnh hưởng** (`/d/moni-incidents/`), xuất CSV bằng
**Inspect → Data**.

## TC-CTN-RESTART — Recreate nhanh không đổi đối tượng alert

Chỉ chạy sau khi TC-CTN-STOP đã resolve. Trên **VM2**:

```bash
date -u
sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml restart nginx
```

Trên **VM1**, theo dõi `container_last_seen` và `ALERTS`. Kỳ vọng container mới
được nhận diện bằng cùng host/project/service dù tên hoặc ID đã đổi; nếu nó
trở lại trước freshness + `for`, không phát sinh `ContainerDown`. Ghi lại tên
metric trước/sau để xác nhận cAdvisor thực tế xuất series như dự kiến.

## TC-CTN-SCRAPE — Mất scrape không bị coi là container dừng

Chỉ chạy sau khi container đã healthy và không còn `ContainerDown`. Trên
**VM2**, dừng riêng cAdvisor:

```bash
date -u
sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml stop cadvisor
```

Trên **VM1**, đợi ít nhất thời gian `for` của `ExporterDown`, rồi kiểm tra:

```promql
up{job="cadvisor",host="workload-vm2"}
ALERTS{alertname="ContainerDown",alertstate="firing"}
ALERTS{alertname="ExporterDown",alertstate="firing",job="cadvisor"}
```

Kỳ vọng: `up` cAdvisor bằng `0`, `ExporterDown` có thể firing, nhưng không có
`ContainerDown` mới vì không đủ dữ liệu để kết luận trạng thái container.
Khôi phục ngay trên **VM2**:

```bash
sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml start cadvisor
sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml ps
```

Trên VM1 xác nhận `up` trở lại `1`; đợi cAdvisor thu lại metric trước khi kết
luận container nào đang chạy.

## Biên bản

```text
Mã TC:             TC-CTN-STOP | TC-CTN-RESTART | TC-CTN-SCRAPE
Ngày, người chạy:
Commit VM1 / VM2:
Lab:                VM1 monitoring, VM2 workload-vm2
Container:           host / project / service; không ghi ID làm định danh rule
Freshness / for:     60s / 1m (điều chỉnh nếu phép đo lab yêu cầu)

Trước:              up cAdvisor, container_last_seen, alert
Gây lỗi / timestamp:
Trong:               query, pending/firing, startsAt, webhook/history
Khôi phục / timestamp:
Sau:                 metric mới, resolved/endsAt, cùng episode hay không
Cache cAdvisor:      thời gian quan sát thực tế sau stop
Kết quả:             PASS | FAIL | NOT_RUN
Ghi chú:
```

Chưa chạy trên hai VM thì giữ `NOT_RUN`; kết quả promtool chỉ xác nhận rule trên
dữ liệu mô phỏng, không thay thế biên bản end-to-end.
