# Kiểm thử ContainerHighMemory trên hai VM (TST-15)

CTN-02 dùng service thử riêng có hard limit rõ ràng. Mục tiêu là đưa working
set qua ngưỡng cảnh báo nhưng giữ dưới hard limit; không làm cạn RAM host và
không xem OOM là kết quả thành công. Ngưỡng `70%` trong `2m` là provisional,
để hiệu chỉnh sau với baseline BSL-01.

## 1. Điều kiện trước

- VM1 là monitoring, VM2 là workload; cùng phiên bản repo đã review.
- Prometheus rule `ContainerHighMemory` và workload service `memory-test` đã
  triển khai.
- `up{job="cadvisor",host="workload-vm2"} = 1`.
- Trên VM2, `free -h` và `docker stats --no-stream` cho thấy đủ RAM dự phòng;
  nếu host đang chịu áp lực bộ nhớ thì không chạy bài thử.
- Ghi commit và UTC trên **cả hai VM**:

```bash
cd ~/Moni-Prototype
git rev-parse --short HEAD
date -u '+%Y-%m-%dT%H:%M:%SZ'
```

## 2. Bật test container trên VM2

Chỉ bật profile kiểm thử; không cần restart toàn bộ workload:

```bash
cd ~/Moni-Prototype
sudo docker compose --env-file .env --profile ctn-test \
  -f deploy/vm2-workload/compose.yaml config -q
sudo docker compose --env-file .env --profile ctn-test \
  -f deploy/vm2-workload/compose.yaml up -d memory-test
sudo docker compose --env-file .env --profile ctn-test \
  -f deploy/vm2-workload/compose.yaml ps memory-test
```

Kiểm tra hard limit 256 MiB đã được Docker áp dụng:

```bash
CID=$(sudo docker compose --env-file .env --profile ctn-test \
  -f deploy/vm2-workload/compose.yaml ps -q memory-test)
sudo docker inspect "$CID" --format 'memory={{.HostConfig.Memory}} memory_swap={{.HostConfig.MemorySwap}} oom_killed={{.State.OOMKilled}} restarts={{.RestartCount}}'
sudo docker stats --no-stream "$CID"
```

`memory` và `memory_swap` cần là `268435456` byte (256 MiB). Nếu giá trị là
0, không đúng mong đợi, hoặc container restart/OOM trước khi thử thì dừng và
kiểm tra cấu hình.

## 3. Xác minh metrics trên VM1

Trên Prometheus tại `http://<VM1_IP>:9090/graph`, kiểm tra:

```promql
up{job="cadvisor",host="workload-vm2"}
container_memory_working_set_bytes{
  job="cadvisor",
  host="workload-vm2",
  container_label_com_docker_compose_project="moni-workload",
  container_label_com_docker_compose_service="memory-test",
  name!=""
}
container_spec_memory_limit_bytes{
  job="cadvisor",
  host="workload-vm2",
  container_label_com_docker_compose_project="moni-workload",
  container_label_com_docker_compose_service="memory-test",
  name!=""
}
ALERTS{alertname="ContainerHighMemory",alertstate="firing"}
```

`up` phải bằng `1`. Working-set và limit phải có cùng nhãn container; limit
phải tương ứng 256 MiB theo `docker inspect`. Nếu metric limit thiếu, bằng 0
hoặc là sentinel unlimited, không diễn giải việc alert vắng mặt là RAM bình
thường. Ghi baseline cùng thời điểm.

## 4. Ca sustained high — script tự kết thúc

Trên **VM2**, bắt đầu ở mức tối đa 180 MiB cấp phát và giữ trong 240 giây sau
khi đạt mức đó:

```bash
cd ~/Moni-Prototype
date -u '+%Y-%m-%dT%H:%M:%SZ'
sudo docker compose --env-file .env --profile ctn-test \
  -f deploy/vm2-workload/compose.yaml exec -d memory-test \
  python3 /opt/moni-scripts/container-memory-load.py \
  --target-mib 180 --duration-seconds 240
```

Script tăng dần theo bước 16 MiB, chạm các trang bộ nhớ để tạo working set
thực, giữ mức tải trong thời gian chỉ định rồi tự giải phóng và thoát. Tổng
thời gian ramp + hold không quá 10 phút; giới hạn script là 192 MiB, trong
khi container hard limit là 256 MiB.

Trên **VM1**, theo dõi phần trăm và alert:

```promql
100 *
container_memory_working_set_bytes{
  job="cadvisor",
  host="workload-vm2",
  container_label_com_docker_compose_project="moni-workload",
  container_label_com_docker_compose_service="memory-test",
  name!=""
}
/
container_spec_memory_limit_bytes{
  job="cadvisor",
  host="workload-vm2",
  container_label_com_docker_compose_project="moni-workload",
  container_label_com_docker_compose_service="memory-test",
  name!=""
}
```

Kỳ vọng: working set vượt `70%` limit đủ `for: 2m` thì `ContainerHighMemory`
firing, trong khi cAdvisor vẫn Up và memory usage vẫn thấp đáng kể hơn hard
limit. Ghi giá trị phần trăm thực tế, thời điểm pending/firing, `startsAt` và
thời điểm webhook nhận. Nếu working set thấp hơn ngưỡng, không nâng tải tùy
tiện; kiểm tra metric, limit và baseline trước.

## 5. Ca spike ngắn

Chờ ca sustained tự kết thúc và metric trở về baseline. Sau đó trên VM2 chạy:

```bash
sudo docker compose --env-file .env --profile ctn-test \
  -f deploy/vm2-workload/compose.yaml exec -d memory-test \
  python3 /opt/moni-scripts/container-memory-load.py \
  --target-mib 180 --duration-seconds 45
```

Ramp + hold ngắn hơn `for: 2m`. Kỳ vọng: không có alert `firing`; alert có
thể vào `pending` tùy thời gian ramp, rồi bị xóa khi script dừng và working set
trở xuống. Ghi query và thời gian thực tế.

## 6. Dừng sớm an toàn

Script lưu PID trong `/tmp` của container để có thể gửi SIGINT, giải phóng bộ
nhớ và thoát khi cần. Trên **VM2**:

```bash
sudo docker compose --env-file .env --profile ctn-test \
  -f deploy/vm2-workload/compose.yaml exec -T memory-test \
  sh -c 'kill -INT "$(cat /tmp/container-memory-load.pid)"'
```

Lệnh exec có thể trả exit code `130` vì script đã nhận SIGINT; đó là kết quả
dừng có chủ đích. Nếu không có PID file thì không có tiến trình tải đang chạy
hoặc tiến trình đã kết thúc. Xác nhận `docker stats --no-stream` giảm trước
khi chạy ca khác.

## 7. Ca mất scrape cAdvisor

Chỉ làm sau khi script đã kết thúc và memory-test đang ở baseline. Trên VM2
dừng riêng cAdvisor:

```bash
date -u '+%Y-%m-%dT%H:%M:%SZ'
sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml stop cadvisor
```

Trên VM1 xác nhận `up{job="cadvisor",host="workload-vm2"} = 0` và
`ContainerHighMemory` không firing mới từ dữ liệu không còn scrape được.
Khôi phục ngay trên **VM2**:

```bash
sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml start cadvisor
```

Chờ cAdvisor Up và thu metric mới trước khi kết luận RAM container bình thường.

## 8. Phục hồi, OOM và biên bản

Sau khi script kết thúc, trên VM2:

```bash
sudo docker stats --no-stream
CID=$(sudo docker compose --env-file .env --profile ctn-test \
  -f deploy/vm2-workload/compose.yaml ps -q memory-test)
sudo docker inspect "$CID" --format 'oom_killed={{.State.OOMKilled}} restarts={{.RestartCount}}'
```

Trên VM1 xác nhận working set dưới threshold, alert resolved, và history ghi
firing/resolved cùng episode. Nếu `oom_killed=true`, container restart, hoặc
host bị thiếu RAM, ghi đúng hiện tượng và đánh dấu ca thử threshold là `FAIL`;
không xem OOM là đã xác nhận `ContainerHighMemory`.

```text
Mã TC:             TC-CTN-MEM
Ngày, người chạy:
Commit VM1 / VM2:
Lab:                VM1 monitoring, VM2 workload-vm2
Hard limit:         256 MiB (docker inspect)
Ngưỡng / for:       70% / 2m (provisional)

Trước:              RAM host, docker stats, up cAdvisor, working set / limit
Tải:                target, duration, UTC; sustained / spike
Trong:               query, pending/firing, startsAt, webhook receive
Sau:                 working set, resolved/endsAt, cùng episode hay không
OOM / restart:       trạng thái inspect trước/sau
Kết quả:             PASS | FAIL | NOT_RUN
Ghi chú:
```

Nếu chưa chạy thật trên hai VM, để `NOT_RUN`. Test promtool chỉ xác nhận logic
trên chuỗi giả lập, không thay thế nghiệm thu end-to-end.
