# Tài Liệu Thiết Kế Hệ Thống & Thuật Toán Cốt Lõi (Bản Đóng Băng v12 — Dễ Đọc)

> **Lưu ý cập nhật kiến trúc (ADR-06, 09/12/2026 — `CLN-01 → CLN-07`):** Toàn bộ mô hình toán học ở Mục 5 (DAG, cổng `ALL / ANY / K_OF_N`, logic 3 giá trị, 4 mức vùng ảnh hưởng, phép thử phản thực tế `but-for`), cơ chế `Watermark` theo nhánh ở Mục 3.2 và thẻ Telegram `editMessageText` ở Mục 3.1 giữ nguyên 100%. Riêng các phần công cụ có sẵn đã làm được (chống nhấp nháy bằng `keep_firing_for`, Fail-Open bằng rule `EngineFailOpenRelay`, tính `ttl_seconds` trong rule, công tắc người chết `src/agents/deadman.py` trên EC2 và tra cứu lịch sử qua Grafana) đã được chuyển giao theo [architecture.md](../architecture.md) và [architecture-decision.md](../architecture-decision.md).

Tài liệu này giải thích từ bức tranh tổng thể đến chi tiết cách hoạt động của **Moni-Prototype**. Mọi quy tắc, bảng tra và công thức đã chốt đều được giữ nguyên 100% độ chính xác để lập trình ngay, nhưng được diễn giải lại mạch lạc kèm ví dụ thực tế để dễ đọc và dễ trình bày trước hội đồng.

---

## Mở Đầu: Tại Sao Phải Nâng Cấp Hệ Thống `Moni`?

Ở phiên bản nền tảng ban đầu (trên 2 máy ảo `monitoring-vm1` và `workload-vm2`), **Moni-Prototype** đã làm tốt nhiệm vụ giám sát cơ bản cho từng máy chủ Linux và container: thu thập chỉ số hệ điều hành, đặt ngưỡng cảnh báo tĩnh, phân biệt mất dữ liệu với bình thường (`no-data ≠ healthy`) và ghi nhận từng đợt cảnh báo đơn lẻ (`episodes`) vào PostgreSQL.

Tuy nhiên, khi đặt hệ thống vào bối cảnh vận hành thực tế có cả **phòng máy Data Center** lẫn **nhánh Cloud**, kiến trúc cũ bộc lộ **5 hạn chế lớn buộc phải nâng cấp**:

1. **Vượt qua giới hạn "chỉ cài đặt và cấu hình công cụ có sẵn":** Ở bản cũ, toàn bộ việc phát hiện và chặn cảnh báo đều phụ thuộc vào file cấu hình YAML sẵn có của `Prometheus` và `Alertmanager`, còn dịch vụ `webhook` mới chỉ nhận gì ghi nấy vào CSDL. Nếu giữ nguyên như vậy thì hệ thống mới dừng ở mức tích hợp công cụ mã nguồn mở, thiếu phần thuật toán và cơ chế do chính nhóm nghiên cứu phát triển.
2. **Cách giám sát máy chủ thường không áp dụng được cho Data Center và Cloud:** Bản cũ coi mọi mục tiêu đều giống một máy Linux đơn lẻ. Nó chưa giải quyết được đặc thù của **Data Center** (nơi có bộ lưu điện UPS chạy pin cầm cự, nguồn kép dự phòng `2N`, và chip phần cứng BMC vẫn báo được lỗi nguồn/nhiệt độ ngay cả khi hệ điều hành đã sập) cũng như đặc thù của **Cloud** (nơi tài nguyên bị giới hạn ngầm bởi `CPU Credit`/`IOPS` của nhà cung cấp, API trả số liệu chậm `1–5 phút`, và đứt hầm VPN dễ làm tưởng nhầm máy Cloud bị chết).
3. **Bão cảnh báo dư thừa và điểm mù khi "tin ngọn đến trước, tin gốc đến sau":** Bản cũ lưu từng cảnh báo thành từng dòng `episode` rời rạc. Khi sập 1 thiết bị nguồn ở tầng dưới kéo theo hàng loạt máy chủ, container và web ở trên lỗi theo, người trực nhận hàng chục tin nhắn rời rạc. Tệ hơn, vì kiểm tra web (`15 giây`) luôn phát hiện lỗi nhanh hơn hỏi nguồn `SNMP` (`60 giây`) hay `AWS CloudWatch API` (`1–5 phút`), luật chặn tĩnh `inhibit_rules` của Alertmanager không kịp chặn các tin báo ngọn đã lỡ bắn đi trước đó.
4. **Chưa xác định được Phạm vi ảnh hưởng (`Blast Radius`) theo mức độ dự phòng:** Bản cũ chỉ báo được *"cái gì đã chết"*, chưa trả lời được cho người vận hành biết *"lỗi này làm những dịch vụ nào đã sập hẳn (`Impacted`), máy nào vẫn chạy nhưng đã mất nhánh nguồn dự phòng (`Degraded`), và máy nào sắp sập sau bao nhiêu phút pin nữa (`At-Risk`)?"*.
5. **Chưa có cơ chế tự bảo vệ khi chính hệ thống giám sát gặp sự cố:** Ở bản cũ, toàn bộ thành phần giám sát nằm gói gọn trên `VM1` trong cùng phòng lab. Nếu `VM1` mất điện, đứt mạng phòng máy hoặc sập PostgreSQL nội bộ, cả hệ thống rơi vào im lặng hoàn toàn mà người trực không nhận được bất kỳ báo động nào.

### Tóm tắt 3 mảnh ghép nâng cấp do nhóm tự phát triển

Để giải quyết trọn vẹn 5 hạn chế trên mà không cần tốn công xây dựng giao diện Web riêng (vẫn tận dụng Grafana và Telegram), nhóm nâng cấp hệ thống bằng **3 thành phần cốt lõi**:
- **Trình biên dịch sơ đồ phụ thuộc (`render_targets.py`):** Đọc file `inventory.yml` để dựng mô hình phụ thuộc đa tầng (từ nguồn điện DC, máy chủ, container, dịch vụ web tới đường hầm VPN Cloud), tự kiểm tra lỗi khai báo vòng lặp và đóng dấu mã phiên bản (`dag_version`).
- **Bộ xử lý tương quan & tính vùng ảnh hưởng (`Correlation & Blast Radius Engine` nâng cấp từ `webhook` trên `VM1`):** Gom các cảnh báo rời rạc về đúng thủ phạm gốc kể cả khi tin gốc tới muộn, tự sửa lại tin nhắn Telegram tại chỗ (`editMessageText`), tính toán vùng ảnh hưởng 4 mức, tự chuyển sang đường gửi thô khẩn cấp (`Fail-Open`) nếu sập CSDL và tự khôi phục trạng thái sau khi khởi động lại.
- **Trạm canh độc lập ngoài miền lỗi (`deadman` & Probe HTTPS Công cộng trên AWS EC2):** Đặt tách biệt hoàn toàn khỏi phòng máy để báo động ngay khi `VM1` hoặc cả mạng phòng lab sập, đồng thời làm điểm đối chứng giúp phân biệt tức thời giữa *"đứt hầm VPN"* với *"sập máy ảo Cloud"*.

---

## 1. Giám Sát Máy Chủ Thường, Data Center và Cloud Khác Nhau Thế Nào?

| Điểm khác biệt | Máy chủ thường (`Host`) | **Data Center (`Phòng máy / IDC`)** | **Cloud (`AWS EC2`)** |
| :--- | :--- | :--- | :--- |
| **Cách lấy số liệu** | **Đi chung đường với hệ điều hành (In-Band):** Cài phần mềm (`node-exporter`, `cAdvisor`) bên trong máy. Máy treo hoặc tắt nguồn là mất sạch thông tin (`up = 0`). | **Có đường quản trị riêng (Out-of-Band):** Đọc thẳng chip phần cứng **BMC qua Redfish** (vẫn sống nhờ nguồn chờ dù máy đã tắt/treo) và đọc **UPS/PDU qua SNMP** (biết mất điện lưới, % pin còn lại). | **Hỏi qua API nhà cung cấp:** Không chạm được phần cứng vật lý; phải gọi `AWS CloudWatch API` (`path=public_api`) kết hợp kiểm tra HTTPS công cộng qua `Caddy` (`path=public`) và trạm canh `deadman` trên EC2. |
| **Giới hạn ngầm** | Có bao nhiêu CPU/RAM/Đĩa thì hệ điều hành thấy hết. | Phụ thuộc nhiệt độ tủ Rack và công suất tải của thanh nguồn PDU. | **Bị bóp băng thông ảo hóa:** Trong máy thấy CPU/Đĩa vẫn rảnh, nhưng ứng dụng bị đơ do hết điểm tín dụng **`CPU Credits`** (dòng máy burstable `t3.micro` / `t4g.micro` với `CPUCreditBalance`) hoặc chạm trần `IOPS` của gói thuê. |
| **Kiểu dự phòng** | Đơn lẻ (Sống hoặc Chết). | **Dự phòng nhiều nhánh (`2N`, ví dụ 2 bộ nguồn PSU) & Chạy cầm cự bằng pin UPS.** | **Khác vị trí vật lý** với phòng máy, nối về qua đường hầm **VPN (`Tailscale`)**. |
| **Độ trễ & Điểm mù** | Nhanh và đều (`15 giây/lần`). | Hỏi SNMP/Redfish chậm hơn (`30–60 giây/lần`). | **API Cloud trễ `1–5 phút`** làm đảo lộn thứ tự cảnh báo; **đứt VPN làm mù số liệu nội bộ dù máy Cloud vẫn đang sống**. |

---

## 2. Kiến Trúc Triển Khai Tổng Thể

- **Khối chuyển đổi giao thức (`Exporters`):** Vì Prometheus không tự nói chuyện được với SNMP, Redfish, HTTP Probe hay AWS CloudWatch API, khối `Exporters` đứng giữa làm nhiệm vụ phiên dịch.
- **Thực tế triển khai trên gói miễn phí của AWS EC2 (1 máy ảo `t3.micro` / `t4g.micro`, khóa `CpuCredits = standard`):**
  - Hạn mức Free Tier 750 giờ/tháng cho phép vận hành 1 máy EC2 chạy đồng thời `items-api` (`memory` mode) sau `Caddy` HTTPS và tiến trình `src/agents/deadman.py`.
  - **Hệ quả thực tế được xử lý rạch ròi theo đường quan sát (`path`):**
    - Nếu chỉ **đứt VPN (`Tailscale`)**: các kênh `path=tailscale` bị mù (`UNKNOWN`), nhưng probe HTTPS công cộng qua `Caddy` (`path=public`) vẫn trả `200 OK` nên `Engine` chỉ mở đúng 1 sự cố gốc `vpn-tunnel` và không báo sập Cloud oan.
    - Nếu **cả máy `EC2` sập thật** (kể cả khi đang đứt VPN): probe HTTPS công cộng (`path=public`) hoặc cảnh báo `CloudVmStatusCheckFailed` từ `AWS CloudWatch` (`path=public_api`) giữ nguyên trạng thái `DOWN` độc lập với hầm VPN, giúp `Engine` quy thuộc chính xác gốc `cloud-workload`.

```mermaid
flowchart TB
    subgraph VM1["On-Prem: monitoring-vm1"]
        COMP["DAG Compiler (render_targets.py)"]
        PROM["Prometheus (Lọc nhiễu từng chuỗi)"]
        EXPS["Exporters (SNMP / Redfish / Blackbox / CloudWatch)"]
        AM["Alertmanager (Vận chuyển thuần túy)"]
        ENG["Correlation & Blast Radius Engine"]
        PG[("PostgreSQL 16")]
        GRAF["Grafana"]
    end

    subgraph CLOUD["Miền Lỗi Độc Lập Trên Cloud: AWS EC2 (t3.micro / t4g.micro)"]
        SENTINEL["deadman.py + Caddy HTTPS (Canh nhịp Watchdog & Probe ngược VM2)"]
        AZ_VM["Cloud Workload (path=tailscale)"]
        AZ_API["AWS CloudWatch API (path=public_api)"]
    end

    subgraph TARGETS["Phòng Lab On-Prem: Máy Chủ & DC Giả Lập"]
        UPS["UPS / PDU A & B (SNMP)"]
        BMC["Server BMC (Redfish OOB)"]
        VM2["workload-vm2 (OS / Container / HTTP)"]
    end

    subgraph CHANNELS["Kênh Nhận Cảnh Báo"]
        TG["Telegram Bot API (Kênh chính)"]
        DISC["Discord / Email (Dự phòng khác nền tảng)"]
    end

    %% Nội bộ VM1
    COMP -. "Targets + Rules" .-> PROM
    COMP -. "Sơ đồ DAG (dag_version)" .-> ENG
    PROM --> EXPS
    PROM --> AM
    PROM -- "Scrape /metrics" --> ENG
    ENG -- "Hỏi HTTP API (tính TTL)" --> PROM
    ENG <-->|"Đọc / Ghi"| PG
    PROM --> GRAF
    PG --> GRAF

    %% Thu thập số liệu
    EXPS -- "SNMP Poll" --> UPS
    EXPS -- "Redfish Poll" --> BMC
    EXPS -- "HTTP / ICMP Probe" --> VM2
    EXPS -- "HTTPS Pull (path=public_api)" --> AZ_API
    PROM -- "Scrape Node / cAdvisor / App" --> VM2
    PROM -- "VPN Scrape (path=tailscale)" --> AZ_VM

    %% Luồng cảnh báo & Nhịp tim 2 chặng
    AM -- "Alerts + Watchdog" --> ENG
    AM -- "Watchdog stage=am (tailscale + public)" --> SENTINEL
    ENG -- "Watchdog stage=engine + GET /status (public)" --> SENTINEL

    %% Kiểm tra chéo từ Sentinel
    SENTINEL -- "Kiểm tra nội bộ" --> AZ_VM
    SENTINEL -. "VPN Scrape AM" .-> AM
    SENTINEL -. "VPN Scrape Engine" .-> ENG
    SENTINEL -. "VPN Probe VM2" .-> VM2

    %% Gửi thông báo ra ngoài
    AM -- "Đi vòng: EngineDown / EngineLagging" --> TG
    ENG -- "Gửi mới / Sửa tin / Fail-Open" --> TG
    SENTINEL -- "Gửi đồng thời (xem chung khi TG sống)" --> TG
    SENTINEL -- "Gửi đồng thời (dự phòng khi TG sập)" --> DISC
```

### Lịch sử tiến hóa: Từ bảng 9 dòng Sentinel (v12 ban đầu) sang `deadman.py` tinh gọn trên AWS EC2 (ADR-06)

`VM1` gửi nhịp tim (`Watchdog`) mỗi phút 1 lần lên `Sentinel` theo **2 đường mạng** (`tailscale` VPN và `public` HTTPS) ở **2 chặng** (từ `Alertmanager` gửi thẳng là `stage=am`, và đi xuyên qua `Engine` rồi mới gửi là `stage=engine`), cộng thêm phép kiểm tra từ `Sentinel` về `VM2` qua VPN:

- Một đường nhịp tim bị coi là **mất (`✗`)** nếu quá **`3 phút` (`180 giây`)** không có tin mới.
- `Sentinel` dò bảng dưới đây **từ dòng 1 xuống dòng 9**, gặp dòng đầu tiên khớp là kết luận ngay:

| Dòng | `am-tailscale` | `am-public` | `engine-tailscale` | `engine-public` | `Probe VM2 (VPN)` | Ý nghĩa thực tế | Mức báo |
| :---: | :---: | :---: | :---: | :---: | :---: | :--- | :---: |
| 1 | ✓ | ✓ | ✓ | ✓ | ✓ sống | Mọi thứ bình thường | – |
| 2 | ✓ | ✓ | ✓ | ✓ | **✗ chết** | **Không báo từ Sentinel** *(vì `VM1` vẫn khỏe và đã tự báo lỗi `VM2` rồi)* | – |
| 3 | `am = ✗` | nhưng | `engine = ✓` | *(cùng đường)* | * | **`HeartbeatPathMismatch`:** Đường gửi trực tiếp từ `AM -> Sentinel` bị lỗi cấu hình/sai token | `warning` |
| 4 | ✓ | ✓ | ✗ | ✗ | * | **Engine bị treo/chết, AM vẫn sống** *(chốt chặn dự phòng, đặt chờ `5m` để không trùng với đường vòng của AM)* | `warning` |
| 5 | ✗ | ✓ | ✗ | ✓ | * | **Đứt hầm VPN (`Tailscale`)**, nhưng `VM1` vẫn sống qua Internet | `warning` |
| 6 | ✓ | ✗ | ✓ | ✗ | ✓ sống | **Lỗi cổng `public` / tường lửa NSG** *(thường do mạng nhà vừa đổi IP WAN động)* | `warning` |
| 7 | ✗ | ✗ | ✗ | ✗ | **✓ sống** | **Chỉ riêng máy giám sát `VM1` chết** (`VM2` và mạng phòng lab vẫn sống) | `critical` |
| 8 | ✗ | ✗ | ✗ | ✗ | **✗ chết** | **Sập cả phòng lab On-Prem** *(mất điện hoặc đứt cáp quang Internet)* | `critical` |
| 9 | *Tất cả* | *trường hợp* | *còn lại* | *(trong 32 kiểu)* | * | **`SentinelUnclassified`:** Báo kèm mã 5 bit thô để không bao giờ im lặng bỏ sót | `warning` |

### Cấu hình `alertmanager.yml` cần lưu ý khi code

> [!WARNING]
> **Hai lỗi cấu hình rất dễ mắc:**
> 1. Phải viết **2 đoạn `Watchdog` nối tiếp nhau** (đoạn 1 gửi lên `sentinel` có `continue: true`, đoạn 2 gửi vào `engine`). Nếu thiếu đoạn 2, Alertmanager gửi xong cho `sentinel` là dừng luôn, `engine` sẽ không bao giờ nhận được nhịp `Watchdog`.
> 2. Chỗ `receiver: engine` bắt buộc ghi `send_resolved: true` để khi hết lỗi, `Engine` biết mà đóng sự cố.

```yaml
route:
  receiver: engine
  group_by: ['...']        # Tắt gom nhóm ở Alertmanager để Engine toàn quyền xử lý
  group_wait: 0s
  group_interval: 30s
  repeat_interval: 5m      # Định kỳ gửi nhắc lại mỗi 5 phút để Engine tự đồng bộ
  routes:
    - matchers:
        - alertname="Watchdog"
      receiver: sentinel
      group_wait: 0s
      repeat_interval: 1m
      continue: true
    - matchers:
        - alertname="Watchdog"
      receiver: engine
      group_wait: 0s
      repeat_interval: 1m
    - matchers:
        - alertname=~"EngineDown|EngineLagging|EngineFailOpen"
      receiver: telegram-direct
      group_wait: 0s
      repeat_interval: 5m

receivers:
  - name: engine
    webhook_configs:
      - url: http://webhook:8080/alerts
        send_resolved: true

  - name: sentinel
    webhook_configs:
      - url: http://<cloud-tailscale-ip>:9095/heartbeat?path=tailscale&stage=am
        send_resolved: false
      - url: https://cloud.example.com/heartbeat?path=public&stage=am
        send_resolved: false
        http_config:
          authorization:
            type: Bearer
            credentials_file: /etc/alertmanager/sentinel_token
```

---

## 3. Bên Trong `Engine` Hoạt Động Thế Nào?

Luồng xử lý đi qua **5 bước nối tiếp nhau**:

```mermaid
flowchart LR
    AM_IN["Alertmanager (Cảnh báo + Watchdog + /api/v2/alerts)"]
    DAG_IN["File DAG JSON (dag_version)"]
    PROM_API["Prometheus HTTP API (Pin UPS / CPU Credit)"]

    subgraph ENGINE["Correlation & Blast Radius Engine"]
        ING["1. Ingest (Nhận & Lọc trùng)"]
        CORR["2. Correlator & Blast Radius (Tìm gốc & Vùng ảnh hưởng)"]
        TTLF["3. TTL Forecaster (Ước tính thời gian cạn)"]
        FLAP["4. Flap Dampener (Chống nhấp nháy)"]
        NOTIF["5. Notifier (Gửi/Sửa tin & Hạn chế tốc độ)"]
        FO["Đường thoát khẩn Fail-Open (Không chạm DB)"]

        ING --> CORR --> TTLF --> FLAP --> NOTIF
        ING -. "Lỗi DB / Code" .-> FO
        CORR -. "Lỗi DB / Code" .-> FO
        NOTIF -. "Lỗi DB" .-> FO
    end

    PG_DB[("PostgreSQL: incidents, episodes, dag_snapshots, notifications")]
    WAL[("Nhật ký WAL dự phòng trên đĩa (đã thay bằng EngineFailOpenRelay ở ADR-06)")]
    TG_OUT["Telegram Bot API"]
    SENT_OUT["Trạm canh Cloud / deadman trên AWS EC2"]

    AM_IN -- "Đẩy Webhook & Đồng bộ lúc bật máy" --> ING
    DAG_IN --> CORR
    PROM_API --> TTLF

    CORR <-->|"Đọc / Ghi"| PG_DB
    NOTIF <-->|"Đọc / Ghi"| PG_DB
    FO --> WAL
    WAL -. "Khi DB sống lại: đọc lại & sửa tin bằng editMessageText" .-> ING

    NOTIF -- "sendMessage / editMessageText" --> TG_OUT
    FO -- "Bắn tin thô [FAIL-OPEN]" --> TG_OUT
    CORR <-->|"GET /status (public)"| SENT_OUT
    NOTIF -- "Chuyển tiếp Watchdog" --> SENT_OUT
```

### 3.1. Sửa tin nhắn tại chỗ, Chống nghẽn Telegram (`429`) & Đường thoát khẩn khi sập DB

1. **Cách gom sự cố mà không bắt người trực phải chờ (`Gửi ngay + Sửa tin`):**
   - Ngay khi cảnh báo đầu tiên nổ (ví dụ dịch vụ `items-api` báo lỗi ở giây 30), `Notifier` **gửi tin lên Telegram ngay lập tức** và lưu mã tin nhắn `message_id` vào bảng `notifications` trong PostgreSQL:
     ```sql
     CREATE TABLE IF NOT EXISTS notifications (
         incident_id     BIGINT      NOT NULL REFERENCES incidents(id),
         channel         TEXT        NOT NULL,
         message_id      TEXT        NOT NULL,
         last_sent_hash  TEXT        NOT NULL,
         updated_at      TIMESTAMPTZ NOT NULL,
         PRIMARY KEY (incident_id, channel)
     );
     ```
   - Vài chục giây sau, khi cảnh báo gốc từ tầng dưới (như `UPS mất điện`) gửi về tới, `Engine` gom tất cả vào chung 1 sự cố rồi gọi lệnh `editMessageText` của Telegram để **viết lại chính tin nhắn cũ** thành bản tổng hợp đầy đủ. Cột `last_sent_hash` lưu mã băm nội dung đã gửi: nếu lần sau nội dung y hệt thì không gọi sửa nữa (vì Telegram sẽ báo lỗi nếu sửa tin không có gì thay đổi). Nếu mức độ nghiêm trọng tăng từ `warning` lên `critical`, `Notifier` gửi thêm 1 tin `reply` ngắn để điện thoại rung chuông báo động.
2. **Chống bị Telegram khóa tạm thời (`HTTP 429`):**
   - Telegram chỉ cho gửi khoảng `1 tin/giây` vào một cuộc trò chuyện và `20 tin/phút` vào nhóm (tính cả lệnh sửa tin). `Notifier` đặt bộ điều tiết **Token Bucket** theo từng `chat_id`, gom các thay đổi dồn dập trong **`3–5 giây`** của cùng một sự cố thành 1 lần sửa duy nhất, và tự xếp hàng chờ đúng số giây `retry_after` nếu gặp mã `429`.
3. **Khi thành phần phụ thuộc gặp lỗi:**
   - **Nếu không hỏi được Prometheus lúc tính thời gian pin (`TTL Forecaster` lỗi):** Không coi là sập Engine; vẫn báo `AT_RISK` bình thường nhưng ghi thời gian còn lại là `TTL = ?`.
   - **Nếu PostgreSQL sập (thiết kế v12 ban đầu → cập nhật tại ADR-06):** Ở bản thiết kế v12 ban đầu, các bước cần DB rẽ sang đường thoát khẩn không chạm PostgreSQL, bắn tin thô `[FAIL-OPEN]` ra Telegram và ghi nhật ký WAL cục bộ kèm `message_id` để nâng cấp tin khi DB sống lại. Tại `ADR-06 (CLN-02)`, cơ chế này được tinh gọn: batch lỗi DB trả HTTP 500 để Alertmanager gửi lại, còn khi Engine ngừng hoạt động thì rule `EngineFailOpenRelay` của Prometheus tự chuyển cảnh báo đang firing qua route `telegram-direct`.
   - **Khi `Engine` vừa khởi động lại:** Tự gọi `GET /api/v2/alerts` của Alertmanager để lấy các cảnh báo đang cháy mà nó bỏ lỡ lúc tắt máy; với các cảnh báo đã tắt trong lúc nó chết, kiểm tra lại `up == 1` trên Prometheus rồi mới đóng (nếu mất số liệu thì chuyển sang `UNKNOWN`, giữ đúng nguyên tắc *mất dữ liệu không có nghĩa là đã khỏe*).

### 3.2. Cơ chế "Mốc thời gian an toàn" (`Watermark`) để biết khi nào chốt sổ sự cố

- **Vấn đề thực tế:** Vì SNMP trễ `90 giây` còn AWS CloudWatch API trễ tới `5 phút`, làm sao `Engine` biết *"đã đợi đủ lâu để chắc chắn không còn cảnh báo gốc nào tới muộn nữa"*?
- **Cách tính đơn giản:**
  1. Mỗi nguồn $s$ được gắn độ trễ tối đa $L_s$ (`Prometheus nội bộ`: $30\text{s}$, `SNMP/Redfish`: $90\text{s}$, `AWS CloudWatch`: $300\text{s}$). Mốc an toàn của nguồn $s$ là:
     $$W_s(t) = (\text{thời gian sự kiện mới nhất nhận từ } s) - L_s$$
     Nếu nguồn đó đang êm ả không có lỗi nào nhưng vẫn sống khỏe (`Watchdog` chạy và `up == 1`), ta lấy $W_s(t) = t_{\text{hiện tại}} - L_s$. Riêng `AWS CloudWatch` lấy theo mốc thời gian của điểm số liệu mới nhất trả về từ API.
  2. Với mỗi sự cố $I$ bắt đầu lúc $t_0(I)$, ta **chỉ xét tập các nguồn $\mathcal{S}(I)$ có liên quan đến nhánh hạ tầng của sự cố đó** (nhờ vậy sự cố dưới phòng máy chỉ chờ tối đa `90 giây` của SNMP chứ không bao giờ bị vạ lây `5 phút` của CloudWatch!):
     $$W(I, t) = \min_{s \in \mathcal{S}(I)} W_s(t)$$
     - Khi $W(I, t) \ge t_0(I)$: **Chốt nguyên nhân gốc**.
     - Khi $W(I, t) \ge t_0(I) + (\text{tổng propagation\_delay lớn nhất trong nhánh})$: **Chốt toàn bộ danh sách ảnh hưởng**.
  3. **Trần chờ tối đa chống kẹt:** Nếu một nguồn đang đứt kết nối (`up == 0`) làm $W_s$ đứng im quá $T_{\max} = 2 \cdot \max_{s \in \mathcal{S}(I)} L_s$ (tối đa `10 phút`), hệ thống tự động chốt sổ kèm cờ `stabilized_by_timeout = true`.
  4. **Canh chừng bản thân Engine bị đơ (`EngineLagging`):** Mỗi phút `Watchdog` đi qua sẽ đẩy biến `engine_last_processed_timestamp_seconds` lên; nếu biến này đứng im quá 5 phút dù tiến trình vẫn sống thì báo động ngay:
     ```promql
     (time() - engine_last_processed_timestamp_seconds) > 300 and up{job="correlation-engine"} == 1
     ```

---

## 4. Phân Chia Chống Nhiễu Không Chồng Trễ & Thời Gian Phát Hiện (`MTTD`)

Để cảnh báo không bị ngâm qua nhiều lớp chờ, mỗi tầng chỉ lọc đúng 1 kiểu nhiễu:
- **Tầng 1 (Prometheus):** Lọc gai ngắn và dao động sát vạch ngưỡng của *từng chỉ số riêng lẻ* bằng ngưỡng bật cao hơn ngưỡng tắt (**Hysteresis**, ví dụ CPU > 85% mới bật, hạ xuống < 75% mới tắt) và cửa sổ `N-of-K`.
- **Tầng 2 (Alertmanager):** Chuyển phát ngay lập tức (`group_wait: 0s`, tắt `inhibit_rules`, cộng thêm **`0 giây`** trễ).
- **Tầng 3 (Engine):** Gom các cảnh báo liên quan và khóa nhấp nháy (**Flap**: đóng/mở từ lần thứ 3 trong 10 phút mới gom thành `[FLAPPING]`). Nhờ gửi ngay từ tin đầu tiên nên cộng thêm **`< 1 giây`** trễ.

| Sự cố gốc nằm ở đâu? | Thời gian chờ lấy mẫu nguồn | Thời gian đánh giá rule + `for` | Qua AM + Engine | Tổng thời gian phát hiện (`MTTD`) |
| :--- | :---: | :---: | :---: | :---: |
| **Trong máy chủ / Container / Web (`In-Band`)** | `0 – 15s` | `30 – 75s` | `< 1s` | **`30 – 90 giây`** |
| **Nguồn UPS / PDU / BMC phòng máy (`SNMP / Redfish`)** | `0 – 60s` | `30 – 75s` | `< 1s` | **`30 – 135 giây`** |
| **Đứt hầm VPN *(kiểm tra qua `Sentinel /status`)*** | `0 – 15s` | `30 – 60s` | `< 2s` | **`30 – 77 giây`** |
| **Hết Quota Cloud / Sập máy Cloud đơn lẻ (`AWS CloudWatch API`)** | `60 – 300s` | `15 – 45s` | `< 1s` | **`75 – 345 giây`** |

---

## 5. Cách Tính Vùng Ảnh Hưởng (`Blast Radius`) & Quy Thuộc Nguyên Nhân Gốc

Phần này là quy tắc chính xác để viết hàm `evaluate()` và `attribute()` trong code.

### 5.1. Hai nguyên tắc nền tảng về Sơ đồ phụ thuộc (DAG)

1. **Kiểm tra vòng lặp và gắn mã phiên bản (`dag_version`):** Khi đọc `inventory.yml`, trình biên dịch chạy thuật toán sắp xếp tô-pô **Kahn**. Nếu khai báo nhầm thành vòng tròn (A phụ thuộc B, B lại phụ thuộc A) thì báo lỗi dừng ngay. Sơ đồ hợp lệ được băm SHA-256 lấy 12 ký tự đầu làm mã `dag_version` lưu kèm vào mỗi sự cố.
2. **Tách riêng "Cạnh vận hành" và "Cạnh quan sát" (`vpn-tunnel`):**
   - **Cạnh vận hành** (như `ups-a -> pdu-a -> server`): quyết định thiết bị có chạy được hay không. Mỗi thiết bị có cổng yêu cầu tối thiểu $q(v)$ trên tổng số $n(v)$ cha vận hành phải còn cấp nguồn:
     - Cổng `ALL`: cần đủ cả $n$ cha ($q = n$).
     - Cổng `ANY`: chỉ cần 1 cha còn sống ($q = 1$).
     - Cổng `K_OF_N(k)`: cần ít nhất $k$ cha còn sống ($q = k$, ví dụ server 2 nguồn cần `1-of-2`).
   - **Cạnh quan sát** (như đường hầm **`vpn-tunnel -> target`** khai báo trong `inventory.yml`): **không được tính vào $n(v)$ hay $q(v)$ của cổng vận hành**, vì đứt VPN chỉ làm mù số liệu từ xa chứ không làm tắt máy đích! Nó chỉ quyết định kênh đo nào của thiết bị còn dùng được: nếu kênh đo đi qua đường VPN đang đứt thì kênh đó mất dữ liệu; khi **mọi** kênh đo trực tiếp của một thiết bị đều mất dữ liệu thì kết quả quan sát trực tiếp của nó mới là `obs(v) = UNKNOWN`.
   - Trạng thái trực tiếp của bản thân đỉnh `vpn-tunnel` được xác định như sau: `obs(vpn-tunnel) = DOWN` khi 100% target `path=tailscale` đều `up == 0` trong `60s` nhưng `Sentinel /status` qua đường `public` vẫn trả lời; `UP` khi còn ít nhất 1 target `path=tailscale` có `up == 1`; và `UNKNOWN` khi mất liên lạc cả hai đường.

### 5.2. Ba bước tính trạng thái cho từng thiết bị (duyệt từ tầng trên xuống tầng dưới)

Tại mỗi thiết bị $v$, ta tính lần lượt **Bước A $\to$ Bước B $\to$ Bước C**:

#### Bước A — Nhìn lên các cha vận hành để suy diễn $\text{inf}(v)$
- Nếu $v$ là **thiết bị đầu nguồn** không phụ thuộc cha vận hành nào ($n(v) = 0$, như `ups-a`, `ups-b`, `vpn-tunnel`, `cloud-workload`): mặc định $\text{inf}(v) = \{\text{HEALTHY}\}$.
- Nếu $v$ có $n(v) > 0$ cha vận hành, đếm:
  - $d(v)$: số cha đang `DOWN` (đã sập).
  - $u(v)$: số cha đang `UNKNOWN` (không rõ sống chết).
  - $B(v)$: các cha đang chạy cầm cự `BUFFERING` (như đang xả pin), sắp xếp thời gian sống còn lại từ nhỏ đến lớn: $t_{(1)} \le t_{(2)} \le \dots \le t_{(|B(v)|)}$.
  - $h_{\text{now}}(v) = n(v) - d(v) - u(v)$: số cha hiện vẫn đang cấp dịch vụ (gồm cả cha khỏe hẳn và cha đang chạy pin).
  - $h_{\text{steady}}(v) = h_{\text{now}}(v) - |B(v)|$: số cha khỏe bền vững.

  Xét 4 điều kiện sau để đưa nhãn vào $\text{inf}(v)$ (nếu không trúng điều kiện nào thì $\text{inf}(v) = \{\text{HEALTHY}\}$):
  1. **`IMPACTED` (Đã sập theo cha):** $h_{\text{now}}(v) + u(v) < q(v)$ *(kể cả các cha chưa rõ có sống hết cũng không đủ ngưỡng $q$)*.
  2. **`UNKNOWN` (Chưa rõ do vướng cha mất tín hiệu):** $h_{\text{now}}(v) < q(v) \le h_{\text{now}}(v) + u(v)$.
  3. **`DEGRADED` (Mất dự phòng):** $q(v) \le h_{\text{now}}(v) < n(v)$ **và** $d(v) \ge 1$ *(phải có ít nhất 1 cha xác nhận hỏng thật; nếu $d(v) = 0, u(v) > 0$ thì chỉ gắn cờ phụ `redundancy_unverified = true` chứ không tính vào `DEGRADED`)*.
  4. **`AT_RISK(TTL_inf)` (Sắp sập theo thời gian đếm ngược):**
     - *Ví dụ dễ hiểu:* Server `1-of-2` cắm vào 2 UPS đang cùng xả pin còn `10 phút` và `30 phút`. Phải đợi cái thứ 2 tắt (ở phút `30`) thì server mới sập!
     - *Công thức tổng quát:* Đặt $j = h_{\text{now}}(v) - q(v) + 1$ (số cha đang chạy tạm phải rụng thì mới mất đủ $q$). Khi $h_{\text{now}}(v) \ge q(v)$ và $j \le |B(v)|$ (tức $h_{\text{steady}}(v) < q(v)$), thiết bị thuộc `AT_RISK` với thời gian còn lại là phần tử thứ $j$: **$\text{TTL}_{\text{inf}} = t_{(j)}$**.

#### Bước B — Ghép kết quả đo trực tiếp $\text{obs}(v)$ với suy diễn $\text{inf}(v)$ ra kết luận cuối $C(v)$

| Đo trực tiếp tại thiết bị $\text{obs}(v)$ | Suy diễn từ cha $\text{inf}(v)$ | Kết luận lớp cuối $C(v)$ | Giải thích dễ hiểu |
| :--- | :--- | :--- | :--- |
| `DOWN` | *Bất kỳ* | `{IMPACTED}` | Đo thấy chết thật thì chắc chắn là `IMPACTED`. |
| `BUFFERING(ttl)` | *Bất kỳ* | `{AT_RISK(min(ttl, TTL_inf))}` *(giữ thêm `DEGRADED` nếu có trong $\text{inf}$)* | Đang xả pin cầm cự (không bật cờ sai sơ đồ vì UPS sinh ra để chạy khi mất điện). |
| `UP` | Chứa `IMPACTED` | `{HEALTHY}` + cờ **`topology_mismatch = true`** | Cha báo sập hết mà con vẫn sống nhăn → phát hiện `inventory.yml` vẽ sai dây nguồn! |
| `UP` | Chứa `UNKNOWN` | `{HEALTHY}` | Biết chắc nó đang sống (nhờ kênh khác như `Sentinel`) thì thắng sự nghi ngờ. |
| `UP` | `DEGRADED` / `AT_RISK` | Giữ nguyên $\text{inf}(v)$ | Máy vẫn đang chạy `UP`, nhưng thực sự đã mất 1 nguồn dự phòng hoặc đang ăn điện ắc-quy. |
| `UP` | `HEALTHY` | `{HEALTHY}` | Bình thường hoàn toàn. |
| `UNKNOWN` *(mất hết kênh đo)* | Chứa `IMPACTED` | `{IMPACTED}` | Mất kết nối đo, mà nguồn nuôi nó cũng xác nhận sập rồi → kết luận sập. |
| `UNKNOWN` *(mất hết kênh đo)* | *Còn lại* | `{UNKNOWN}` $\cup (\text{inf}(v) \cap \{\text{DEGRADED}, \text{AT\_RISK}\})$ | Không đo được và cũng không đủ cơ sở kết luận đã sập. |
| `NONE` *(nhóm logic không có đầu đo, hoặc node phụ khi xét giả định)* | *Bất kỳ* | Giữ nguyên $\text{inf}(v)$ | Đi hoàn toàn theo suy diễn từ các cha. |

#### Bước C — Thiết bị cha $u$ truyền trạng thái gì xuống cho con $v$?

| Kết luận $C(u)$ của cha | Truyền xuống cạnh vận hành $(u \to v)$ |
| :--- | :--- |
| `HEALTHY`, `DEGRADED`, `redundancy_unverified` | `HEALTHY` *(cha mất dự phòng nhưng vẫn đang cấp điện/dịch vụ bình thường cho con)* |
| `AT_RISK(TTL)` *(ưu tiên hơn `DEGRADED` nếu cha mang cả 2 nhãn)* | `BUFFERING(TTL + propagation_delay)` |
| `UNKNOWN` | `UNKNOWN` |
| `IMPACTED` | `DOWN` |

### 5.3. Khi nhiều lỗi nổ cùng lúc, làm sao biết hậu quả nào thuộc về thủ phạm gốc nào?

Giả sử cùng một lúc `ups-b` bị hỏng (`DOWN`) và `ups-a` đang xả pin (`BUFFERING`). Server nguồn kép `dc01-srv01` lúc này vừa bị mất dự phòng (`DEGRADED`), vừa có nguy cơ sập khi hết pin (`AT_RISK`). Ta chia về từng sự cố trong thời gian $O(|R| \cdot (|V| + |E|))$ bằng **phép thử giả định ("Nếu không có lỗi gốc này thì sao?")**:

1. **Tìm các thủ phạm gốc $R$:** Một thiết bị $r$ là gốc nếu bản thân nó đo thấy khác bình thường ($\text{obs}(r) \notin \{\text{UP}, \text{NONE}\}$), trong khi các cha vận hành của nó hoàn toàn khỏe mạnh ($\text{inf}(r) = \{\text{HEALTHY}\}$).
2. **Thử bỏ từng gốc $r$ để gán hậu quả (`But-For`):**
   Với mỗi gốc $r \in R$, ta chạy lại phép tính với giả định **riêng gốc $r$ được sửa lành ($\text{obs}_{-r}(r) := \text{UP}$)**, các gốc khác giữ nguyên lỗi thật, còn **mọi thiết bị trung gian không phải gốc ($v \notin R$) được đặt $\text{obs}_{-r}(v) := \text{NONE}$** (để chúng tự tính lại theo suy diễn, tránh sinh cờ `topology_mismatch` giả). Gọi kết quả giả định đó là $C_{-r}(v)$:
   - Nếu ở hiện thực $v$ mang nhãn lỗi $c \in C(v)$, mà khi giả sử $r$ khỏe lại thì $v$ **hết bị nhãn $c$** ($c \notin C_{-r}(v)$), thì $(v, c)$ thuộc vùng ảnh hưởng $I(r)$ của sự cố $r$! *(Lưu ý: không đưa chính $r$ vào danh sách ảnh hưởng $I(r)$, tức $v \ne r$).*
   - *Áp vào ví dụ:* Nếu `ups-b` lành thì server không còn `DEGRADED` và cũng không còn `AT_RISK` (vì đã có nhánh B khỏe vĩnh viễn). Nếu `ups-a` lành thì server hết `AT_RISK`. Vậy `(dc01-srv01, AT_RISK)` được ghi nhận hợp lý vào cả hai sự cố!
3. **Trường hợp 2 cha cùng làm sập cổng `ALL`:** Nếu một thiết bị cổng `ALL` có cả 2 cha cùng độc lập `DOWN` (sửa riêng 1 cha nó vẫn `IMPACTED`, nên không lọt vào bước 2 của cha nào), ta gán $(v, c)$ đó cho tất cả các gốc $r \in R$ là tổ tiên của $v$.

---

## 6. Cách Dựng Môi Trường Chấm Điểm Thực Nghiệm Công Bằng

```mermaid
flowchart LR
    subgraph INPUTS["Nguồn Dữ Liệu Đầu Vào"]
        SCEN["Kịch bản lỗi có đáp án (alerts + mocks + perturb + t0 + expected)"]
        VERIF["Trình kiểm tra đáp án độc lập đối chiếu công thức Mục 5"]
        DAG_SNAP[("Bảng dag_snapshots (dag_version)")]
        PG_HIST[("Bảng events lịch sử thật (Không có đáp án -> chỉ tính ANR%)")]
    end

    HARNESS["Bộ Phát Lại & Tạo Nhiễu (Dời giờ t0+offset, gửi lặp endsAt, chung seed)"]
    MOCK_DEPS["Giả lập phụ thuộc ngoài (Mock Prometheus CSV & Mock Sentinel /status)"]

    subgraph ARMS["Các Nhánh Chạy Độc Lập (Container riêng, Schema DB riêng, Đồng hồ 1x)"]
        BASE["Đối chứng: Alertmanager riêng (gom nhóm + inhibit_rules viết tối đa)"]
        PROP["Đề xuất: Moni Engine đầy đủ"]
        ABL["4 nhánh cắt bỏ: (-Watermark) | (-Logic 3 giá trị) | (-Flap) | (-Sentinel)"]
    end

    SINK["Hộp Thu Thông Báo (Mock Telegram: Giả lập lỗi 429, tách theo run_id + arm)"]
    COMP_KPI["Bộ Chấm Điểm 6 KPI (Chạy >= 3 seeds, lấy trung bình ± độ lệch chuẩn)"]

    SCEN -- "Đối chiếu công thức Mục 5" --> VERIF
    VERIF -- "Đáp án chuẩn đã kiểm chứng" --> COMP_KPI
    SCEN -- "alerts + nhiễu + seed" --> HARNESS
    SCEN -- "mocks" --> MOCK_DEPS
    PG_HIST -. "Sự kiện thật" .-> HARNESS

    HARNESS -- "Cùng luồng cảnh báo + gửi lặp định kỳ" --> BASE
    HARNESS -- "Cùng luồng cảnh báo + gửi lặp định kỳ" --> PROP
    HARNESS -- "Cùng luồng cảnh báo + gửi lặp định kỳ" --> ABL
    HARNESS -- "Tắt/bật đột ngột lúc crash_engine_at" --> PROP

    MOCK_DEPS <-->|"Đọc pin UPS & /status giả lập"| PROP
    MOCK_DEPS <-->|"Đọc pin UPS & /status giả lập"| ABL

    DAG_SNAP -. "Viết inhibit_rules từ cùng sơ đồ" .-> BASE
    DAG_SNAP -. "dag_version" .-> PROP
    DAG_SNAP -. "dag_version" .-> ABL

    BASE -- "Gắn run_id + arm" --> SINK
    PROP -- "Gắn run_id + arm" --> SINK
    ABL -- "Gắn run_id + arm" --> SINK

    SINK -- "Nhật ký gửi / sửa tin" --> COMP_KPI
```

### 6.1. Bảy nguyên tắc để hội đồng không bắt bẻ được kết quả đo

1. **Giả lập kín và kiểm tra đáp án độc lập:** Lúc chạy đánh giá, Engine không gọi Prometheus thật hay Cloud thật mà dùng dữ liệu giả lập tất định để kết quả lặp lại giống hệt 100%. Mọi kịch bản mẫu đều được trình kiểm tra độc lập đối chiếu xem đáp án `expected` có đúng với công thức Mục 5 không trước khi đem đi chấm:
   ```json
   {"scenario": "ups-b-down+ups-a-battery+vpn-split",
    "t0": "2026-12-10T09:00:00Z",
    "mocks": {
      "ups_a_ttl_seconds": 600
    },
    "perturb": {"lag": {"source=oob": "90s"}, "reorder_window": "30s", "dup_rate": 0.1, "seed": 42},
    "crash_engine_at": "+90s",
    "expected": {
      "incidents": [
        {"root_cause": "ups-b", "impacted": ["pdu-b"], "degraded": ["dc01-srv01"], "at_risk": ["dc01-srv01"], "unknown": []},
        {"root_cause": "ups-a", "impacted": [], "degraded": [], "at_risk": ["pdu-a", "dc01-srv01"], "unknown": []},
        {"root_cause": "vpn-tunnel", "impacted": [], "degraded": [], "at_risk": [], "unknown": []}
      ]
    }}
   ```
2. **Không gán nhãn mò cho dữ liệu lịch sử thật:** Bảng `events` thu từ vận hành thật chỉ dùng để đo tỷ lệ giảm tin nhắn (`ANR %`), không dùng để tính độ chính xác `F1`.
3. **Giả lập đúng cách Prometheus gửi nhắc lại (`endsAt`):** `Harness` dời toàn bộ mốc giờ của kịch bản về thời điểm chạy hiện tại (`now_t0 + offset`), gửi nhắc lại các cảnh báo đang cháy mỗi `15–30 giây` kèm hạn `endsAt = now + 2m`, và chỉ gửi `endsAt = now` khi hết lỗi thật (nếu chỉ gửi 1 lần, Alertmanager đối chứng sẽ tự hiểu nhầm là hết lỗi sau vài phút).
4. **Chạy đồng hồ thật `1x` & Đối chứng mạnh nhất có thể:** Trong code `Engine`, đồng hồ được truyền từ ngoài vào để chạy tua nhanh khi `unittest`. Riêng lúc lấy số liệu báo cáo thì chạy **thời gian thực `1x`** cho tất cả các nhánh (`5–15 phút/kịch bản`), và nhánh `Baseline` (`Alertmanager`) được viết `inhibit_rules` tốt hết mức có thể từ cùng phiên bản sơ đồ `dag_version`.
5. **Cùng độ nhiễu và có giả lập nghẽn Telegram (`429`):** Mọi nhánh nhận cùng một luồng cảnh báo đã chèn trễ/đảo thứ tự/nhân bản theo chung `seed`, gửi vào `Mock Telegram` có giới hạn tốc độ y như Telegram thật (`1 tin/s`, `20 tin/phút`).
6. **Cô lập hoàn toàn các nhánh & Ghi lại CPU/RAM máy chạy test:** Mỗi nhánh chạy container riêng, schema PostgreSQL riêng (`eval_<run_id>_<arm>`) và đường dẫn nhận tin gắn sẵn `(run_id, arm)`. Trong suốt lúc chạy, `Harness` ghi lại **CPU và RAM** của máy chạy test để chứng minh thời gian phát hiện không bị chậm do các nhánh giành tài nguyên của nhau.
7. **Thử nghiệm bật/tắt từng tính năng (`Ablation Study`, chạy $\ge 3$ lần với `seed` khác nhau):** So sánh bản đầy đủ với 4 bản cắt bớt từng phần: **(1) Bỏ Watermark**, **(2) Bỏ Logic 3 giá trị** *(coi `UNKNOWN` là `DOWN`)*, **(3) Bỏ chống nhấp nháy Flap**, và **(4) Bỏ hỏi `Sentinel /status`**.

### 6.2. Sáu chỉ số đo lường chính thức trong báo cáo

| Chỉ số | Cách tính dễ hiểu & chặt chẽ | Cách trình bày |
| :--- | :--- | :--- |
| **1. Thời gian phát hiện (`MTTD`)** | • **`MTTD tìm đúng gốc`:** Thời điểm tấm thẻ trên `Mock Telegram` (tính cả tin gửi mới hoặc lần sửa tin `editMessageText`) lần đầu tiên chỉ đúng `root_cause` trừ đi `t0` *(với Baseline là tin đầu tiên chứa cảnh báo gốc trừ đi `t0`)*.<br>• **`MTTD báo động đầu tiên`:** Thời điểm tin đầu tiên của sự cố tới tay người trực trừ đi `t0`. | Báo cáo mức trung vị **`p50`** và **`p95`** (giây) cho từng nhóm nguồn. |
| **2. Tỷ lệ giảm tin nhắn rác (`ANR %`)** | $1 - \frac{\text{Tổng số tin gây rung chuông}}{\text{Tổng số đợt cảnh báo gốc duy nhất (fingerprint, starts\_at)}}$. Tin gây rung chuông gồm `sendMessage` mới + tin `reply` tăng mức khẩn + tin thô `[FAIL-OPEN]`. Lệnh sửa êm `editMessageText` được đếm ở cột riêng. | Phần trăm (`trung bình ± độ lệch chuẩn`). |
| **3. Tìm gốc khi mạng/API bị trễ (`Lag-RCA`)** | Ở các mức chèn trễ `0s / 30s / 2m / 5m`, đo **Tỷ lệ tìm đủ các gốc thật (`Root Recall`)** và **Số sự cố báo thừa (`Spurious Incidents` / `Precision`)** tại 2 thời điểm: *(1) ngay tin đầu tiên* và *(2) sau khi Watermark chốt sổ* (kèm tỷ lệ chốt do hết giờ `stabilized_by_timeout`). | Biểu đồ đường theo mức độ trễ. |
| **4. Độ chính xác vùng ảnh hưởng (`Blast Radius F1`)** | Gom kết quả thành danh sách các bộ ba **`(thủ phạm gốc, thiết bị bị ảnh hưởng, mức ảnh hưởng)`** (không tính chính thủ phạm gốc), rồi tính điểm **F1 cho từng mức** (`Impacted`, `Degraded`, `At-Risk`, `Unknown`) và lấy trung bình **`Macro-F1`**. | `Baseline` chỉ so được ở mức `Impacted`; 3 mức còn lại so giữa bản đầy đủ và 4 nhánh cắt bỏ. |
| **5. Sai số dự báo thời gian cạn (`TTL MAE`)** | Chênh lệch trung bình giữa số phút còn lại do `TTL Forecaster` báo so với lúc cạn pin / đầy đĩa thật sự trong kịch bản. | Phút/giây (`trung bình ± độ lệch chuẩn`) ở các mốc còn `30m / 15m / 5m`. |
| **6. Khả năng tự hồi phục khi sập (`Crash Recovery`)** | Thời gian từ lúc bật lại `Engine` tới khi `Reconciler` đồng bộ xong cảnh báo đang mở từ Alertmanager (`/api/v2/alerts`) và kiểm tra chéo `up == 1` trên Prometheus, kèm **số tin bị mất** và **số tin bị gửi trùng**. | Số giây hồi phục + cặp `(tin mất, tin trùng)` *(mục tiêu: `0` và `0`)*. |

---

## 7. Nguồn Tham Khảo & Phân Định Kết Quả Tự Nghiên Cứu Của Nhóm

Để hội đồng và người đọc thấy rõ cơ sở khoa học cũng như ranh giới minh bạch giữa **kiến thức kế thừa** và **đóng góp do nhóm tự nghiên cứu phát triển**, từng thành phần trong tài liệu này được đối chiếu trực tiếp dưới đây.

### 7.1. Bảng đối chiếu: Kế thừa từ đâu vs. Nhóm tự nghiên cứu ra gì?

| Hạng mục trong hệ thống | Ý tưởng kế thừa & Nguồn tham khảo | Điểm hạn chế nếu áp dụng nguyên xi | **Kết quả do nhóm tự nghiên cứu & phát triển mới** |
| :--- | :--- | :--- | :--- |
| **1. Tương quan theo đồ thị phụ thuộc & dự phòng `k-of-n`** *(Mục 5.1, 5.2)* | • Đồ thị sự kiện viễn thông NOC của Yemini và cs. `[1]`<br>• Đồ thị mẫu nhân quả theo tô-pô của **MetaRCA (2026)** `[2]`<br>• Chuẩn phần cứng **DMTF Redfish** & **RFC 1628 (UPS-MIB)** `[3]` | Các mô hình cơ bản thường giả định quan hệ cha–con nhị phân đơn giản, chưa kết hợp đồng thời cổng dự phòng nguồn kép (`1-of-2`) với thời gian cầm cự pin và điểm mù mạng. | • Tách rạch ròi **cạnh vận hành** và **cạnh quan sát (`vpn-tunnel`)** để đứt VPN không làm sai lệch cổng dự phòng.<br>• Đưa ra **công thức thống kê thứ tự $\text{TTL}(v) = t_{(h_{\text{now}} - q + 1)}$** tính chính xác thời gian cầm cự cho mọi cổng `ALL / ANY / k-of-n`.<br>• Tự động phát hiện khai báo sai dây nguồn trong `inventory.yml` nhờ cờ **`topology_mismatch`**. |
| **2. Logic 3 giá trị (`UP / DOWN / UNKNOWN`) tách trạng thái quan sát** *(Mục 5.1, 5.2)* | • Logic 3 giá trị mạnh của Kleene ($K_3$) `[4]`<br>• Tư tưởng nhận biết suy giảm đường ống thu thập của **When GPUs Fail Quietly (2026)** `[5]` | Hệ thống giám sát phổ thông hay gộp mất kết nối (`up == 0`) thành `DOWN` (gây báo giả khi đứt VPN) hoặc bỏ qua làm tự đóng sự cố giả. | • Thiết kế **Bảng hợp nhất 9 trường hợp `obs(v) × inf(v)`** đóng kín toàn bộ tổ hợp trạng thái giữa đo trực tiếp và suy diễn từ cha.<br>• Định nghĩa đủ 4 lớp vùng ảnh hưởng (`Impacted`, `Unknown`, `Degraded` có điều kiện $d \ge 1$, `At-Risk`). |
| **3. Watermark theo nhánh sự cố & Gửi ngay + Sửa tin tại chỗ** *(Mục 3.1, 3.2)* | • Mô hình `Event-Time Watermark` xử lý dữ liệu đến trễ của Google Dataflow (Akidau và cs.) `[6]` | Watermark chuẩn giữ kết quả trong bộ đệm chờ nguồn chậm nhất toàn hệ thống (nếu chờ `AWS CloudWatch API` 5 phút mới báo động thì quá chậm cho vận hành). | • Thu hẹp thành **Watermark cục bộ chỉ tính trên nhánh tổ tiên liên quan $\mathcal{S}(I)$** (để độ trễ 5 phút của Cloud không giữ chân sự cố 90 giây dưới phòng máy), kèm trần chống kẹt `stabilized_by_timeout`.<br>• Kết hợp chiến lược **Gửi ngay (`0s` buffer) + Sửa thẻ qua `editMessageText`**: vừa giữ nguyên tốc độ báo động đầu tiên, vừa gom gọn thành 1 thẻ sự cố khi tin gốc đến muộn. |
| **4. Quy thuộc đa sự cố xảy ra đồng thời** *(Mục 5.3)* | • Lý thuyết nhân quả phản thực tế (*But-For Counterfactuals* & *Actual Causality*) của Pearl / Halpern–Pearl `[7]` | Chưa được cụ thể hóa thành thuật toán chạy trực tiếp trên sơ đồ phụ thuộc hạ tầng có nhiều lỗi chồng lấp và triệu chứng cảm ứng ở nút trung gian. | • Xây dựng thuật toán quy thuộc tất định độ phức tạp $O(|R| \cdot (|V| + |E|))$ đặt $\text{obs}_{-r}(r) := \text{UP}$ và $\text{obs}_{-r}(v) := \text{NONE}$ cho mọi $v \notin R$, kèm quy tắc xử lý **thừa nguyên nhân** khi 2 nguồn cổng `ALL` cùng sập. |
| **5. Giảm cảnh báo dư thừa đa tầng không cộng dồn độ trễ** *(Mục 4)* | • Luật kiên trì cửa sổ trượt `N-of-K` và thời gian hồi của **Falcon (2026)** `[8]`<br>• Nguyên tắc cảnh báo trong Google SRE `[9]` | Nếu bật chồng lọc nhiễu ở cả Prometheus, Alertmanager và Engine thì thời gian phát hiện bị đội lên trên 10 phút. | • Phân quyền chống nhiễu 3 tầng **không chồng trễ** (Prometheus lọc nội chuỗi bằng Hysteresis 2 ngưỡng + `N-of-K`; Alertmanager thuần vận chuyển `0s`; Engine gom liên chuỗi & khóa `Flap`). |
| **6. Tự giám sát ngoài miền lỗi & Tự hồi phục sau sự cố** *(Mục 2, 3)* | • Mẫu thiết kế *Dead-man's switch (Watchdog)* trong Google SRE `[9]` | Watchdog đặt cùng miền lỗi với `VM1` sẽ im lặng theo khi sập máy giám sát; còn nếu Engine chết mà không có đường vòng thì mất toàn bộ cảnh báo. | • Triển khai công tắc người chết `src/agents/deadman.py` trên EC2 ngoài miền lỗi nhận nhịp `Watchdog` từ Alertmanager (`CLN-03`), kết hợp cạnh quan sát `observed_via: vpn-tunnel` suy ra `UNKNOWN` khi đứt VPN.<br>• Triển khai đường vòng Fail-Open bằng rule `EngineFailOpenRelay` qua `telegram-direct` khi Engine chết (`CLN-02`) và `Reconciler` đồng bộ lại trạng thái khi Engine sống dậy. |

### 7.2. Danh mục tài liệu tham khảo chính

- **`[1]`** S. A. Yemini, S. Kliger, E. Mozes, Y. Yemini, and D. Ohsie, *"High Speed and Robust Event Correlation,"* IEEE Communications Magazine, vol. 34, no. 5, pp. 82–90, 1996. *(Nền tảng mô hình lan truyền lỗi và tương quan sự kiện trong trung tâm điều hành mạng NOC).*
- **`[2]`** Nghiên cứu **MetaRCA**, *"Generalizable Root Cause Analysis via Meta Causal Graph,"* ACM FSE 2026 (`arXiv:2603.02032`). *(Cơ sở ý tưởng tái sử dụng mẫu quan hệ nhân quả kết hợp tô-pô thời gian thực).*
- **`[3]`** **DMTF Redfish Specification (`DSP0266`)** & **IETF RFC 1628 (`UPS-MIB`)**. *(Chuẩn công nghiệp giám sát phần cứng ngoài băng BMC và bộ lưu điện UPS/PDU trong Data Center).*
- **`[4]`** S. C. Kleene, *Introduction to Metamathematics*, Van Nostrand, 1952. *(Cơ sở toán học của hệ Logic 3 giá trị mạnh xử lý trạng thái chưa xác định `UNKNOWN`).*
- **`[5]`** Nghiên cứu *"When GPUs Fail Quietly: Observability-Aware Early Warning,"* 2026 (`arXiv:2603.28781`). *(Cơ sở tách tín hiệu suy giảm/mất mát của chính đường ống thu thập thành trạng thái quan sát độc lập).*
- **`[6]`** T. Akidau et al., *"The Dataflow Model: A Practical Approach to Balancing Correctness, Latency, and Cost in Massive-Scale, Unbounded, Out-of-Order Data Processing,"* Proceedings of the VLDB Endowment, vol. 8, no. 12, 2015. *(Cơ sở lý thuyết của cơ chế `Watermark` cho luồng sự kiện đến trễ và lệch thứ tự).*
- **`[7]`** J. Pearl, *Causality: Models, Reasoning, and Inference* (2nd ed., Cambridge University Press, 2009) & J. Y. Halpern, *Actual Causality* (MIT Press, 2016). *(Cơ sở của phép kiểm định nhân quả phản thực tế `but-for` và hiện tượng thừa nguyên nhân).*
- **`[8]`** Nghiên cứu **Falcon**, *"From Noisy Telemetry to Actionable Warnings,"* ByteDance, 2026 (`arXiv:2609.34473`). *(Cơ sở áp dụng cửa sổ kiên trì `N-of-K` và cơ chế chống dao động cảnh báo trên dữ liệu thực tế nhiều nhiễu).*
- **`[9]`** B. Beyer, C. Jones, J. Petoff, and N. R. Murphy, *Site Reliability Engineering: How Google Runs Production Systems*, O'Reilly Media, 2016; cùng khảo sát phân loại công cụ của Omarbekova và cs. (*Frontiers in Computer Science*, 2026). *(Cơ sở lựa chọn bộ công cụ thu thập nền, nguyên tắc `Watchdog` ngoài miền lỗi và ngân sách độ trễ).*

---

## 8. Bốn Bước Bắt Tay Vào Code Ngay

1. **Bước 1 (`dag.py`):** Đọc `inventory.yml`, tách rõ cạnh vận hành với cạnh quan sát (`vpn-tunnel`), kiểm tra vòng lặp bằng thuật toán Kahn và tạo mã phiên bản `dag_version`.
2. **Bước 2 (`evaluate` & `attribute`):** Viết hàm tính lớp cuối $C(v)$ theo 3 bước A–B–C (Mục 5.2) và hàm quy thuộc thủ phạm gốc theo phép thử giả định (Mục 5.3).
3. **Bước 3 (Viết Test tự động):**
   - Viết `unittest` đầu tiên bằng đúng kịch bản JSONL mẫu ở Mục 6.1.
   - Viết kiểm thử tính chất (`property tests`) cho 3 quy luật luôn đúng: *(a) cha tệ đi thì con không thể khỏe lên*, *(b) thủ phạm gốc không tự nằm trong danh sách nạn nhân của chính nó ($v \ne r$)*, và *(c) mọi thiết bị gặp vấn đề mà không phải gốc đều phải tìm được ít nhất 1 thủ phạm gốc chịu trách nhiệm*.
4. **Bước 4 (Đối chiếu đáp án độc lập):** Giao cho một thành viên khác trong nhóm đọc trực tiếp Mục 5 của tài liệu này để kiểm chứng độc lập đáp án các kịch bản đa gốc, sau đó chạy đối chiếu kết quả với `src/engine/tests/test_correlator.py`.
